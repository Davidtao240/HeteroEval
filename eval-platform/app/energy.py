"""Optional, single-process collection of closed deployment windows."""
import asyncio
import json
import logging
import os
import sqlite3
import time
import zlib
from contextlib import closing
from . import energy_policy as ep, energy_store as store
from .energy_store import connect

from fastapi import HTTPException

from . import energy_metrics as em, resource_metrics as metrics
from .perf_plan import pct

log = logging.getLogger(__name__)
SCHEMA = """
CREATE TABLE IF NOT EXISTS energy_units(
 uid TEXT PRIMARY KEY, jid TEXT NOT NULL, a INTEGER NOT NULL, b INTEGER,
 snapshot TEXT NOT NULL, ledger TEXT, state TEXT NOT NULL,
 due REAL, tries INTEGER DEFAULT 0, result TEXT, samples BLOB);
CREATE INDEX IF NOT EXISTS energy_jobs ON energy_units(jid,a);
CREATE INDEX IF NOT EXISTS energy_queue ON energy_units(state,due);
CREATE TRIGGER IF NOT EXISTS energy_cleanup AFTER DELETE ON {parent}
 BEGIN DELETE FROM energy_units WHERE jid=OLD.{key}; END;
UPDATE energy_units SET state='interrupted' WHERE state='recording';
"""


def initialize(path, kind, enabled):
    with closing(sqlite3.connect(path)) as c:
        if enabled:
            parent, key = ("eval_jobs", "job_id") if kind == "eval" else ("perf_jobs", "id")
            c.executescript(SCHEMA.format(parent=parent, key=key))
            store.migrate(c, kind)
        elif (
            c.execute("SELECT 1 FROM sqlite_master WHERE name='energy_units'").fetchone()
            and not c.execute("SELECT 1 FROM sqlite_master WHERE name='energy_schema'").fetchone()
        ):
            store.migrate(c, kind)
        return bool(
            c.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='energy_units'").fetchone()
        )


def open_unit(c, jid, uid, start, snapshot):
    c.execute(
        """INSERT OR IGNORE INTO energy_units(uid,jid,a,snapshot,state)
              VALUES(?,?,?,?,'recording')""",
        (uid, jid, metrics.ms(start), json.dumps(dict(snapshot, algorithm=em.VERSION))),
    )


def seal(c, jid, uid, start, end, snapshot, ledger, clock_bad):
    if snapshot.get("policy", {}).get("enabled") is False:
        return
    open_unit(c, jid, uid, start, snapshot)
    a, b = metrics.ms(start), metrics.ms(end)
    state = "queued"
    if clock_bad or b <= a:
        state = "clock_uncertain"
    elif not snapshot["devices"] or snapshot.get("model_changed"):
        state = "unbound"
    c.execute(
        """UPDATE energy_units SET a=?,b=?,ledger=?,state=?,due=?
               WHERE uid=? AND state='recording'""",
        (a, b, json.dumps(ledger), state, end + 70, uid),
    )


def summarize(rows, complete):
    accepted = [r for r in rows if r["status"] == "ok"]
    usage = [r["tokens"] for r in accepted if r.get("tokens") is not None]
    return dict(
        sent=len(rows),
        success=len(accepted),
        usage_n=len(usage),
        complete=complete,
        output_tokens=sum(usage) if accepted and len(usage) == len(accepted) else None,
        truncated=sum(r.get("finish") == "length" for r in accepted),
        ttft_p95_ms=pct([r["ttft"] for r in accepted if r.get("ttft") is not None], 0.95),
    )


def eval_unit(c, trace, close, reason):
    from .energy_cost import freeze

    if not close:
        freeze(c, trace.energy_snapshot)
        open_unit(c, trace.jid, trace.sid, trace.start, trace.energy_snapshot)
        return
    attempts = trace.energy_attempts
    complete = (
        reason == "completed"
        and len(attempts) == trace.counts["attempted"]
        and all("end" in r for r in attempts)
    )
    ledger = dict(summarize(attempts, complete), attempts=attempts, end_reason=reason)
    ledger["slo"] = ep.score(attempts, trace.energy_snapshot["policy"], trace.end - trace.start)
    ledger.update(
        target=trace.energy_snapshot["target"],
        peak=trace.peak,
        input_verified=ledger["slo"]["input_tokens"]["n"] == ledger["success"],
    )
    seal(
        c,
        trace.jid,
        trace.sid,
        trace.start,
        trace.end,
        trace.energy_snapshot,
        ledger,
        trace.clock_bad or abs(trace.end - trace.start - (trace.end_mono - trace.mono)) > 2,
    )


def freeze_perf(db, endpoint):
    from .resource_store import binding

    with db._connect() as c:
        cfg = binding(c, endpoint)
    valid = cfg["validity"] == "valid" and cfg["enabled"] and cfg.get("route_mode") != "dynamic"
    return dict(
        devices=cfg.get("devices", []) if valid else [],
        endpoint_id=endpoint["id"],
        model=endpoint["model_name"],
        precision=endpoint["precision"],
        revision=cfg["revision"],
        source_id=db.resource_source,
        step_s=metrics.STEP,
        route_mode=cfg.get("route_mode"),
        deployment_ref=cfg.get("deployment_ref"),
        strategy=cfg.get("strategy"),
        engine=cfg.get("engine"),
        clock_before=getattr(db, "energy_clock", None),
    )


def perf_unit(c, run, report):
    uid = report["attempt"]
    rows = [r for r in run.rows if not r["warm"]]
    if not rows:
        return
    start = min(r["utc"] for r in rows)
    end = max(r["end_utc"] for r in rows)
    anchors = [r["utc"] - r["start"] for r in rows] + [r["end_utc"] - r["end"] for r in rows]
    ledger = dict(
        summarize(rows, not report["partial"]),
        stage=report["stage"],
        round=report["round"],
        target=report["target"],
        target_input=report.get("target_input"),
    )
    for r in rows:
        r["e2e"] = r["latency"]
    # The synthetic long-input generator includes the stage in its seed.
    ledger["manifest"] = ep.digest(
        [sorted((r["idx"], r["sample"]) for r in rows), report["stage"] if run.plan.input_lengths else None]
    )
    ledger.update(
        slo=ep.score(rows, run.energy_snapshot.get("policy", {}), end - start),
        peak=report.get("peak", 0),
        input_verified=report.get("input_verified", all(r.get("input_tokens") is not None for r in rows)),
        drain_s=report.get("drain_s"),
        warmup=run.plan.stage.warmup_count,
        warmup_start=run.energy_snapshot.get("warmup_start"),
        drain_start=(start + report["pressure_s"]) if "pressure_s" in report else None,
    )
    seal(c, run.job["id"], uid, start, end, run.energy_snapshot, ledger, max(anchors) - min(anchors) > 2)


async def clock_check():
    before = time.time()
    _, remote = await metrics.query("time()")
    after = time.time()
    offset = float(remote) - (before + after) / 2
    rtt = after - before
    if not (rtt >= 0 and abs(offset) + rtt / 2 <= min(2, metrics.STEP)):
        raise metrics.CollectionError("clock_uncertain")
    return dict(at=after, rtt_s=rtt, offset_s=offset)


async def collect(item, source):
    snap = json.loads(item["snapshot"])
    if snap["source_id"] != source or snap["algorithm"] != em.VERSION or snap["step_s"] != metrics.STEP:
        raise metrics.CollectionError("source_changed")
    clock = await clock_check()
    devices = snap["devices"]
    a, b = item["a"], item["b"]
    if b - a > 86400000:
        raise metrics.CollectionError("window_too_large")
    nodes = sorted({d["node"] for d in devices})
    rows = []

    queries = 0

    async def block(node, l, r):
        nonlocal queries
        data = await metrics.window(node, l, r, em.FIELDS)
        queries += 1
        if sum(len(x["values"]) for x in data) > 50000:
            if r - l <= 60000:
                raise metrics.CollectionError("query_limit")
            mid = (l + r) // 2
            await block(node, l, mid)
            await block(node, mid, r)
        else:
            rows.extend(data)

    async def fetch(left, right):
        for node in nodes:
            for l in range(left, right, 900000):
                await block(node, l, min(l + 900000, right))

    await fetch(a - 600000, a)
    pre = em.normalize(devices, rows)
    steps = em.scrape_steps(rows, a)
    step = min(steps.values(), default=metrics.STEP * 1000)
    if step <= 0:
        raise metrics.CollectionError("invalid_period")
    u = max(em.cadence(f, a, step) or 30000 for f in pre.values())
    guard = 2 * u + 2 * step
    if guard > 300000:
        raise metrics.CollectionError("low_resolution")
    if b + guard >= time.time() * 1000:
        raise metrics.CollectionError("waiting_for_tail")
    await fetch(a, b + guard + 1)

    def compute():
        frames = em.normalize(devices, rows)
        calibration = ep.registry().get("calibration", {}).get(source, {})
        before = snap.get("clock_before")
        limits = calibration.get("limits_w", {})
        verified = bool(
            before
            and 0 <= a - before["at"] * 1000 <= 90000
            and calibration.get("units") == ["mJ", "W"]
            and calibration.get("from_ms", 0) <= a < b <= calibration.get("to_ms", 0)
            and len(steps) == len(nodes)
            and all(abs(x - calibration.get("step_s", 0) * 1000) <= 100 for x in steps.values())
            and all(limits.get(k, 0) > 0 for k in frames)
        )
        if verified:
            for uid, f in frames.items():
                ce, pe = em.edges(f, step, em.cadence(f, a, step) or 30000, set())
                if any(max(p, q) > limits[uid] * 1.15 for x, y, p, q in ce + pe if x < b and y > a):
                    raise metrics.CollectionError("power_limit_exceeded")
        result = em.measure(frames, a, b, step, verified=verified)
        result.update(
            source="prometheus",
            step_ms=step,
            query_count=queries,
            calibrated=verified,
            calibration_hash=ep.digest(calibration) if verified else None,
        )
        if item.get("tries", 3) < 3 and any(not f or f[-1][0] < b for f in frames.values()):
            raise metrics.CollectionError("tail_incomplete")
        result["clock"] = clock
        result["targets"] = sorted({r["metric"]["instance"] for r in rows})
        return result, zlib.compress(json.dumps(frames).encode())

    return await asyncio.to_thread(compute)


def lab02(path, row):
    s = json.loads(row["snapshot"])
    step = s.get("lab02_interval")
    if not step or {d["node"] for d in s["devices"]} != {"lab02"}:
        return None
    a, b = row["a"], row["b"]
    frames = {d["uuid"]: [] for d in s["devices"]}
    with closing(connect(path)) as c:
        for (data,) in c.execute(
            "SELECT data FROM perf_gpu_samples WHERE id=? ORDER BY rowid", (row["jid"],)
        ):
            sample = json.loads(data)
            t = metrics.ms(sample.get("at") or sample["received"])
            if t < a - step * 2000 or t > b + step * 2000:
                continue
            if abs(sample.get("skew_ms", 0)) > 2000:
                return None
            cards = {d["uuid"]: d for d in sample["cards"]}
            for d in s["devices"]:
                card = cards.get(d["uuid"])
                if card and card["index"] != d["gpu_index"]:
                    return None
                p = card.get("watts") if card else None
                f = frames[d["uuid"]]
                if f and t == f[-1][0]:
                    continue
                if f and t < f[-1][0]:
                    return None
                f.append((t, None, p if p is not None and 0 <= p < 10000 else None))
    m = em.measure(frames, a, b, step * 1000)
    if not m["covered_ms"]:
        return None
    m.update(source="lab02_stored", step_ms=step * 1000)
    m["reasons"].append("fallback_telemetry")
    return m, zlib.compress(json.dumps(frames).encode())


async def process(path, source):
    row = await asyncio.to_thread(store.claim, path)
    if not row:
        return False
    heartbeat = asyncio.create_task(store.renew(path, row))
    try:
        try:
            result, blob = await collect(row, source)
            if not result["coverage_all"]:
                alt = await asyncio.to_thread(lab02, path, row)
                if alt:
                    result, blob = alt
        except Exception as exc:
            code = str(exc) if isinstance(exc, metrics.CollectionError) else "collection_failed"
            alt = None
            if code in ("monitor_unavailable", "invalid_response") and row["tries"] >= 3:
                alt = await asyncio.to_thread(lab02, path, row)
            if not alt:
                return await asyncio.to_thread(store.publish, path, row, code=code)
            result, blob = alt
        return await asyncio.to_thread(store.publish, path, row, result, blob)
    finally:
        heartbeat.cancel()
        await asyncio.gather(heartbeat, return_exceptions=True)


async def worker(paths, db):
    last = cleanup = 0
    while True:
        if time.time() - last >= 60:
            last = time.time()
            try:
                db.energy_clock = await clock_check()
            except Exception:
                db.energy_clock = None
        if time.time() - cleanup >= 3600:
            cleanup = time.time()
            for path in paths:
                try:
                    with store.transaction(path) as c:
                        store.expire(c)
                except sqlite3.Error:
                    log.warning("Energy retention deferred")
        for path in paths:
            try:
                await process(path, db.resource_source)
            except Exception:
                log.error("Energy worker could not process queue")
        await asyncio.sleep(5)


def conflicts(paths, unit):
    if not unit["b"] or unit["b"] <= unit["a"] or not unit["snapshot"]["devices"]:
        return []
    ids = {d["uuid"] for d in unit["snapshot"]["devices"]}
    overlaps = []
    for kind, path in paths.items():
        with closing(connect(path)) as c:
            for row in c.execute(
                """SELECT uid,jid,a,b,snapshot FROM energy_units
                        WHERE a<? AND (b IS NULL OR (b>a AND b>?)) AND uid!=?""",
                (unit["b"], unit["a"], unit["uid"]),
            ):
                common = ids.intersection(d["uuid"] for d in json.loads(row["snapshot"])["devices"])
                if common:
                    overlaps.append(
                        dict(
                            kind=kind,
                            job_id=row["jid"],
                            unit_id=row["uid"],
                            cards=len(common),
                            duration_ms=min(unit["b"], row["b"] or unit["b"]) - max(unit["a"], row["a"]),
                            open_end=row["b"] is None,
                        )
                    )
    return overlaps


def read(paths, kind, jid, revision=None, remember=False):
    from .energy_cost import enrich

    units = []
    if kind in paths:
        path = paths[kind]
        with closing(connect(path)) as c:
            if revision:
                saved = c.execute(
                    "SELECT payload FROM energy_history WHERE jid=? AND revision=?", (jid, revision)
                ).fetchone()
                if not saved:
                    raise HTTPException(409, "revision_conflict")
                old = json.loads(saved[0])
                current = read(paths, kind, jid)
                old["superseded"] = current["energy_revision"] != revision
                if old["superseded"]:
                    for u in old["units"]:
                        u.update(recommendation=False, revoked=True)
                    old["decisions"] = []
                return old
            for row in c.execute(
                """SELECT uid,jid,a,b,state,snapshot,ledger,result,active,generation,evidence,error,
                                 samples IS NOT NULL AS replay FROM energy_units WHERE jid=? ORDER BY a,uid""",
                (jid,),
            ):
                item = dict(row)
                for key in ("snapshot", "ledger", "result"):
                    item[key] = json.loads(item[key] or "{}")
                s = item["snapshot"]
                p = s.get("policy", {})
                a, b = item["a"], item["b"]
                ref = item["evidence"] or p.get("scope_ref")
                rec = ep.proof(ref, s, a, b)
                quality = ep.proof(p.get("quality_report_ref"), s, a, b, "quality")
                overlaps = conflicts(paths, item)
                ledger = item["ledger"]
                ledger.pop("attempts", None)
                unit = dict(
                    unit_id=item["uid"],
                    window=dict(a_ms=a, b_ms=b),
                    state=item["state"],
                    active_revision=item["active"],
                    generation=item["generation"],
                    error=item["error"],
                    replay_available=bool(item["replay"]),
                    deployment_hash=ep.deployment(s),
                    snapshot=s,
                    evidence=dict(ref=ref, valid=bool(rec), digest=ep.digest(rec)),
                    boundary="gpu_board",
                    scope="deployment" if s["devices"] else "unknown",
                    sharing="shared" if any(not o["open_end"] for o in overlaps) else "unknown",
                    overlaps=overlaps,
                    requests=ledger,
                    measurement=item["result"],
                    unit_ratio=None,
                    reference_ratio=None,
                    recommendation=False,
                )
                if item["error"] in (
                    "identity_conflict",
                    "source_changed",
                    "clock_uncertain",
                    "target_conflict",
                    "power_limit_exceeded",
                ):
                    rec = {}
                    unit["evidence"]["valid"] = False
                ep.decide(unit, rec, quality)
                enrich(unit)
                unit["description"] = describe(unit, len(units) + 1)
                units.append(unit)
    groups = {}
    for u in units:
        groups.setdefault(u["requests"].get("target_input"), []).append(u)
    decisions = (
        [dict(ep.select(group), target_input=size) for size, group in groups.items()]
        if kind == "perf"
        else []
    )
    if kind == "perf" and units:
        with closing(connect(paths[kind])) as c:
            parent = c.execute("SELECT data FROM perf_jobs WHERE id=?", (jid,)).fetchone()
        if not parent or json.loads(parent[0]).get("state") != "completed":
            for decision in decisions:
                decision["recommended"] = None
                for g in decision["candidates"]:
                    g["reasons"].append("job_incomplete")
        for decision in decisions:
            for u in groups[decision["target_input"]]:
                g = next(g for g in decision["candidates"] if u["unit_id"] in g["units"])
                u["group"] = g
                u["eligibility"]["reasons"] = g["reasons"]
    for decision in decisions:
        for u in units:
            if (
                decision["recommended"] is not None
                and u["requests"].get("target_input") == decision["target_input"]
                and u["requests"].get("target") == decision["recommended"]
                and not u["blocked_by"]
            ):
                u["eligibility"]["recommendation"] = u["recommendation"] = True
    rev = ep.digest([kind, jid, units, decisions])
    data = dict(
        kind=kind,
        job_id=jid,
        state="recorded" if units else "not_recorded",
        units=units,
        energy_revision=rev,
        summary=ep.aggregate(units),
        decisions=decisions,
    )
    if kind == "eval" and units:
        with closing(connect(paths[kind])) as c:
            gap = c.execute(
                "SELECT history_gap FROM eval_resource_history WHERE job_id=?", (jid,)
            ).fetchone()
            count = c.execute(
                "SELECT count(*) FROM eval_resource_segments WHERE job_id=?", (jid,)
            ).fetchone()[0]
            if (gap and gap[0]) or count > len(units):
                data.update(summary={}, history_gap=True)
                rev = data["energy_revision"] = ep.digest([rev, "history_gap"])
    if units and remember and not any(u["state"] == "recording" for u in units):
        with closing(connect(path)) as c:
            c.execute(
                """INSERT OR IGNORE INTO energy_history SELECT ?,?,? WHERE EXISTS
            (SELECT 1 FROM energy_units WHERE jid=?)""",
                (jid, rev, json.dumps(data), jid),
            )
    return data


STATUS = {
    "unavailable": "无法计量",
    "estimated": "估算",
    "valid": "有效",
    "partial": "仅部分时段",
    "collecting": "采集中",
    "recording": "记录中",
    "queued": "等待监控数据",
    "unbound": "无可核实的设备绑定",
    "interrupted": "执行中断",
    "clock_uncertain": "时钟异常",
}
REASONS = {
    "low_resolution": "窗口过短或采样分辨率不足",
    "no_common_time": "无全卡共同数据",
    "sensor_disagreement": "两路测量偏差较大",
    "clock_uncertain": "无法对时",
    "monitor_unavailable": "监控未连接",
    "source_changed": "监控来源已变更",
    "identity_conflict": "设备身份不符",
    "target_conflict": "采集目标冲突",
    "counter_reset": "累计读数重置",
    "sample_conflict": "采样重复或乱序",
    "unverified_clock_or_limits": "缺少事前对时或功率上限核验",
    "unknown_period": "刷新周期待核实",
    "missing_samples": "存在缺测",
    "waiting_for_tail": "等待窗口尾部数据",
    "gap": "采样间隔过长",
    "counter_stale_or_missing": "计数器未刷新或缺失",
    "boundary_interpolated": "边界采用插值",
    "counter_gap": "累计读数不连续",
}


def describe(unit, i):
    m, req = unit["measurement"], unit["requests"]
    name = (
        f"执行段 {i}" if "stage" not in req else f"档位 {req['stage']} · 第 {req['round']} 轮 · 并发 {req['target']}"
    )
    state = unit["state"]
    quality = m.get("quality") if state == "published" else state
    parts = [name, STATUS.get(quality, "待核实")]
    energy = m.get("observed_energy_j")
    if energy is not None:
        parts.extend(
            [
                "计数器差分" if m["method"] == "counter_delta" else "功率积分",
                f"已观测 {energy/3600:.4f} Wh",
                f"平均 {m['power_avg_w']:.1f} W",
            ]
        )
    if "coverage_all" in m:
        parts.append(f"共同覆盖 {m['coverage_all']:.2%}")
    if req:
        parts.append(f"成功 {req['success']}/{req['sent']}" if "sent" in req else "请求记录不完整")
        tokens = req.get("output_tokens")
        parts.append(f"输出 {tokens} Token" if tokens is not None else "输出量未核实")
        if not req.get("complete"):
            parts.append("执行未完成")
    if unit["scope"] == "deployment":
        parts.append("存在同卡窗口重叠" if unit["sharing"] == "shared" else "独占情况未知")
    parts.extend(REASONS[r] for r in m.get("reasons", []) if r in REASONS)
    for key, title in [("unit_ratio", "单位能耗"), ("reference_ratio", "仅供参考")]:
        rates = unit.get(key)
        if rates:
            parts.append(
                f"{title} {rates['j_per_token']:.4f} J/token · {rates['kwh_per_million']:.4f} kWh/百万 Token"
            )
    good = req.get("slo", {}).get("goodput")
    if good is not None:
        parts.append(f"达标吞吐 {good:.4f} 请求/s")
    if unit.get("cost"):
        parts.append(f"GPU 电费 {unit['cost']['amount']} {unit['cost']['currency']}")
    return " · ".join(parts)


def report(paths, kind, jid, revision=None):
    try:
        data = read(paths, kind, jid)
        if revision and data["energy_revision"] != revision:
            raise HTTPException(409, "energy_changed")
        units = data["units"]
    except HTTPException:
        raise
    except Exception:
        log.error("Energy report unavailable for %s", jid)
        return ["GPU 能耗暂不可用"]
    lines = [describe(unit, i) for i, unit in enumerate(units, 1)]
    for group in data["decisions"]:
        outcome = (
            "差异不足，建议复测"
            if group["uncertain"]
            else f"推荐并发 {group['recommended']}"
            if group["recommended"]
            else "暂无合格档位"
        )
        lines.append(f"能效建议 · 输入 {group['target_input'] or '默认'} · {outcome}")
    return ["GPU 候选设备窗口观测（仅板卡，不代表任务独占能耗）", *lines] if lines else []


def install(app, db, perf):
    enabled = os.getenv("HETERO_ENERGY_ENABLED", "0") == "1"
    paths = {}
    active = []
    db.energy_paths = paths
    for kind, path, owner in [("eval", db.db_path, db), ("perf", perf.path, perf)]:
        owner.energy_enabled = False
        allow = enabled and (kind == "perf" or db.resources_enabled)
        try:
            if initialize(path, kind, allow):
                paths[kind] = path
                owner.energy_enabled = allow
                if allow:
                    active.append(path)
        except sqlite3.Error:
            log.error("Energy schema unavailable for %s", kind)
    if active:

        @app.on_event("startup")
        async def start():
            app.state.energy_worker = asyncio.create_task(worker(active, db))

        @app.on_event("shutdown")
        async def stop():
            app.state.energy_worker.cancel()
            await asyncio.gather(app.state.energy_worker, return_exceptions=True)

    from .energy_api import install_api

    install_api(app, db, perf, paths, active)
