"""Read-only cluster telemetry from the configured Prometheus server."""
import asyncio
import math
import os
import time
from typing import Optional

import httpx
from fastapi import HTTPException, Query

GPU = {"util": "GPU_UTIL", "used": "FB_USED", "free": "FB_FREE",
       "temperature": "GPU_TEMP", "power": "POWER_USAGE"}
HOST = {"total": "node_memory_MemTotal_bytes", "available": "node_memory_MemAvailable_bytes",
        "disk": "node_filesystem_size_bytes", "disk_free": "node_filesystem_avail_bytes"}
UNITS = {"util": "%", "used": "GiB", "temperature": "°C", "power": "W",
         "cpu": "%", "memory": "%", "rx": "MiB/s", "tx": "MiB/s"}
UP = 'up{job=~"gpu-exporter|node-exporter",node!=""}'
RATES = {
    "cpu": '100 * (1 - avg by(node)(rate(node_cpu_seconds_total{job="node-exporter",mode="idle"}[5m])))',
    "cores": 'count by(node)(node_cpu_seconds_total{job="node-exporter",mode="idle"})',
    "memory": '100 * (1 - node_memory_MemAvailable_bytes{job="node-exporter"} / node_memory_MemTotal_bytes{job="node-exporter"})',
}
for key, direction in (("rx", "receive"), ("tx", "transmit")):
    RATES[key] = ('sum by(node)(rate(node_network_' + direction +
                  '_bytes_total{job="node-exporter",device=~"eno.*"}[5m])) / 1048576')


def tagged(expr, key):
    return f'label_replace({expr},"field","{key}","node",".*")'


# Preserve target timestamps explicitly. Instant vector results otherwise carry evaluation time.
SNAPSHOT = " or ".join([
    UP, tagged(f"timestamp({UP})", "sample"),
    *(tagged(f'DCGM_FI_DEV_{name}{{job="gpu-exporter"}}', key) for key, name in GPU.items()),
    *(tagged(name + ('{job="node-exporter",mountpoint="/"}' if key.startswith("disk")
                     else '{job="node-exporter"}'), key) for key, name in HOST.items()),
    *(tagged(expr, key) for key, expr in RATES.items())
])


def history_expr(metric, node, uuid):
    job = "gpu-exporter" if metric in GPU else "node-exporter"
    if uuid and (not node or metric not in GPU):
        raise HTTPException(422, "单卡查询需要节点和 GPU 指标")
    if metric in GPU:
        match = 'job="gpu-exporter"' + (f',UUID="{uuid}"' if uuid else "")
        agg = {"temperature": "max", "util": "avg"}.get(metric, "sum")
        expr = f"{agg} by(node)(DCGM_FI_DEV_{GPU[metric]}" + "{" + match + "})"
        if metric == "used":
            expr += " / 1024"
    else:
        expr = RATES[metric]
    target = 'up{job="' + job + '"' + (f',node="{node}"' if node else "") + "}"
    return f"({expr}) and on(node) ({target} == 1) and on(node) (time() - timestamp({target}) <= 20)"


def number(raw):
    n = float(raw)
    return n if math.isfinite(n) and 0 <= n < 9e18 else None


def aggregate(cards, key, fn=sum):
    values = [c[key] for c in cards]
    return fn(values) if values and None not in values else None


def snapshot(rows, now, inventory):
    raw = {}
    for row in rows:
        labels = row["metric"]
        node = labels.get("node")
        if not node:
            continue
        data = raw.setdefault(node, {"targets": {}, "cards": {}, "host": {}})
        val = number(row["value"][1])
        name = labels.get("__name__")
        field = labels.get("field")
        if name == "up" or field == "sample":
            target = data["targets"].setdefault(labels["job"], {})
            target[field or "up"] = val
            data["ip"] = labels.get("node_ip")
        elif field in GPU and labels.get("UUID"):
            card = data["cards"].setdefault(labels["UUID"], dict.fromkeys(GPU))
            card.update(uuid=labels["UUID"], index=int(labels["gpu"]), model=labels["modelName"],
                        driver=labels.get("DCGM_FI_DRIVER_VERSION"))
            if val is not None and field in ("used", "free"):
                val /= 1024
            card[field] = val
        elif field:
            data["host"][field] = val

    if not any(data["targets"] for data in raw.values()):
        raise HTTPException(503, "Prometheus 未返回带 node 标签的采集目标")
    nodes = []
    for name in sorted(set(raw) | inventory.keys()):
        data = raw.get(name, {})
        targets = data.get("targets", {})
        for job in ("gpu-exporter", "node-exporter"):
            target = targets.setdefault(job, {})
            if not target.get("sample") or target.get("up") is None:
                state = "unknown"
            elif now - target["sample"] > 20:
                state = "stale"
            else:
                state = "up" if target["up"] else "down"
            target["state"] = state
        host = data.get("host", {}) if targets["node-exporter"]["state"] == "up" else {}
        cards = []
        if targets["gpu-exporter"]["state"] == "up":
            cards = sorted(data.get("cards", {}).values(), key=lambda c: c["index"])
        seen = inventory.setdefault(name, set())
        seen.update(c["uuid"] for c in cards)
        complete = (bool(cards) and len(cards) == len(seen)
                    and all(c[k] is not None for c in cards for k in GPU)
                    and all(host.get(k) is not None for k in (*HOST, *RATES)))
        nodes.append(dict(node=name, ip=data.get("ip"), targets=targets, host=host,
                          cards=cards, expected=len(seen), complete=complete))
    cards = [c for n in nodes for c in n["cards"]]
    summary = dict(count=len(cards), online=sum(all(t["state"] == "up" for t in n["targets"].values())
                                               for n in nodes),
                   util=aggregate(cards, "util", lambda v: sum(v) / len(v)),
                   temperature=aggregate(cards, "temperature", max),
                   **{k: aggregate(cards, k) for k in ("power", "used", "free")})
    return dict(status="healthy" if all(n["complete"] for n in nodes) else "partial",
                timestamp=now, summary=summary, nodes=nodes)


async def query(path, **params):
    base = os.getenv("HETERO_PROMETHEUS_URL", "http://127.0.0.1:19090").rstrip("/")
    try:
        async with httpx.AsyncClient(trust_env=False, timeout=6) as client:
            res = await client.get(f"{base}/api/v1/{path}", params=params)
            res.raise_for_status()
            body = res.json()
            if body.get("status") != "success":
                raise HTTPException(503, "Prometheus 查询异常")
            return body["data"]["result"]
    except (httpx.HTTPError, ValueError, KeyError) as exc:
        raise HTTPException(503, "Prometheus 查询失败，请检查监控服务与 SSH 转发") from exc


def install_cluster(app):
    cache = None
    inventory = {}
    lock = asyncio.Lock()

    @app.get("/api/cluster/overview")
    async def overview():
        nonlocal cache
        async with lock:
            now = time.time()
            if cache is None or now - cache["timestamp"] >= 5:
                rows = await query("query", query=SNAPSHOT, time=now)
                cache = snapshot(rows, now, inventory)
            return cache

    app.state.cluster_overview = overview

    @app.get("/api/cluster/health")
    async def health():
        data = await overview()
        return dict(status=data["status"], timestamp=data["timestamp"],
                    targets={n["node"]: n["targets"] for n in data["nodes"]})

    @app.get("/api/cluster/history")
    async def history(metric: str, start: int = Query(ge=0), end: int = Query(ge=0),
                      node: Optional[str] = Query(None, pattern=r"^[a-zA-Z0-9_.:-]{1,128}$"),
                      uuid: Optional[str] = Query(None, pattern=r"^GPU-[a-fA-F0-9-]{1,64}$")):
        if metric not in UNITS or not 0 < end - start <= 604800:
            raise HTTPException(422, "请选择支持的指标和 7 天以内的时间段")
        step = max(5, math.ceil((end - start) / 600))
        rows = await query("query_range", query=history_expr(metric, node, uuid),
                           start=start, end=end, step=step)
        series = []
        for row in rows:
            values = {int(t): number(v) for t, v in row["values"]}
            points = [[t, values.get(t)] for t in range(start, end + 1, step)]
            series.append(dict(node=row["metric"]["node"], points=points))
        return dict(metric=metric, unit=UNITS[metric], step=step, series=series)
