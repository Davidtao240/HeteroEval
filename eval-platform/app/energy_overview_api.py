"""Inventory, raw live readings and request coalescing for the energy center."""
import asyncio
import json
import time
from typing import Optional
from contextlib import closing

from fastapi import HTTPException, Request
from fastapi.responses import JSONResponse

from . import energy_metrics as em, energy_policy, energy_store, resource_metrics as metrics
from .energy_series import distinct_rows
from .energy_overview import DAY, WINDOWS, first_hour, history, now_ms, priced, valid_window


def bound_devices(path):
    with closing(energy_store.connect(path)) as c:
        rows = c.execute(
            "SELECT config FROM endpoint_resource_bindings "
            "WHERE enabled=1 AND invalid_reason IS NULL"
        )
        return [d for row in rows for d in json.loads(row[0]).get("devices", [])]


def scope_for(trend, bound, probe, node):
    known = {}
    conflicts = set()
    slots = {}
    trusted = {d["uuid"] for d in bound}
    trusted.update(d["uuid"] for d in probe if d.get("counter") or d.get("power"))
    inventory = bound + probe + list(trend.inventory.values()) + trend.discovered
    nodes = set(trend.nodes)
    for d in inventory:
        uid = d["uuid"]
        nodes.add(d["node"])
        card = {k: d[k] for k in ("uuid", "node", "gpu_index", "model")}
        slot = (card["node"], card["gpu_index"])
        other = slots.setdefault(slot, uid)
        prior = known.setdefault(uid, card)
        if other != uid or prior != card:
            conflicts.update((other, uid))
        if not metrics.CARD.fullmatch(uid):
            conflicts.add(uid)
    selected = {node} if node else nodes
    devices = [known[k] for k in sorted(known) if known[k]["node"] in selected]
    reasons = []
    if any(d["uuid"] in conflicts and d["node"] in selected for d in inventory):
        reasons.append("uuid_conflict")
    certain = (
        devices
        and not reasons
        and all(d["uuid"] in trusted for d in devices)
        and all(sum(d["node"] == n for d in devices) >= max(1, trend.nodes.get(n, 0)) for n in selected)
    )
    if not certain:
        reasons.append("inventory_unknown")
    return (
        sorted(nodes),
        (
            [d for d in devices if d["uuid"] not in conflicts],
            len(devices) if certain else None,
            reasons,
            node,
        ),
    )


async def live(trend, nodes, scope, resolutions):
    devices, expected, issues, node = scope
    now = now_ms()
    reasons = set(issues)
    samples = []

    async def read(name):
        cards = [d for d in devices if d["node"] == name]
        age = max([60000] + [resolutions.get(d["uuid"], 0) * 2000 for d in cards])
        rows = await metrics.window(name, now - max(300000, int(age)), now + 1, (em.POWER,))
        rows = distinct_rows(rows)
        up = [point for row in rows if row["metric"]["__name__"] == "up" for point in row["values"]]
        if up and float(max(up, key=lambda point: point[0])[1]) != 1:
            return
        for d in cards:
            uid = d["uuid"]
            try:
                frame = em.normalize([d], rows)[uid]
            except metrics.CollectionError as exc:
                reasons.add("invalid_sample" if str(exc) == "sample_conflict" else "uuid_conflict")
                continue
            limit = max(60000, resolutions.get(uid, 0) * 2000)
            for t, _, watts in reversed(frame):
                if now - t > limit:
                    reasons.add("stale_sample")
                    break
                if watts is None or t > now or not metrics.valid("power", watts):
                    reasons.add("invalid_sample")
                    continue
                samples.append((t, watts))
                break

    await asyncio.gather(*(read(n) for n in sorted({d["node"] for d in devices})))
    if len(samples) < len(devices):
        reasons.add("missing_gpu")
    if not samples:
        reasons.add("no_samples")
    return dict(
        as_of_ms=now,
        source=trend.source,
        nodes=nodes,
        node=node,
        expected_cards=expected,
        observed_cards=len(samples),
        latest_ms=max((t for t, _ in samples), default=None),
        power_w=sum(p for _, p in samples) if samples else None,
        quality="unavailable" if not samples else "valid" if len(samples) == expected else "partial",
        reasons=sorted(reasons),
    )


def install_overview(router, trend, db, active, advanced, last, fail):
    jobs = trend.overview_jobs
    discovery = None
    pending_discovery = False

    def params(request, historical=False):
        if not active:
            fail("disabled", 503)
        q = request.query_params
        allowed = {"node"}
        if historical:
            allowed.update(("range", "from_ms", "to_ms"))
        if set(q) - allowed or len(q.multi_items()) != len(q):
            fail("invalid_query", 422)
        if "node" in q and not metrics.NODE.fullmatch(q["node"]):
            fail("invalid_node", 422)
        return q

    async def discover():
        try:
            await trend.devices()
            return True
        except (HTTPException, metrics.CollectionError):
            return False

    async def inventory(node):
        nonlocal discovery, pending_discovery
        bound = await asyncio.to_thread(bound_devices, db.db_path) if db.resources_enabled else []
        if discovery is None or (discovery.done() and not pending_discovery):
            discovery = asyncio.create_task(discover())
            pending_discovery = True
        available = await asyncio.shield(discovery)
        pending_discovery = False
        if not available and not trend.inventory and not last and not bound:
            fail("monitor_unavailable", 503)
        nodes, scope = scope_for(trend, bound, last.get("cards", []), node)
        if node is not None and node not in nodes:
            fail("invalid_node", 422)
        return nodes, scope

    @router.get("/overview/live")
    async def current(request: Request, node: Optional[str] = None):
        params(request)
        nodes, scope = await inventory(node)
        resolutions = {d["uuid"]: d.get("resolution_s") or 0 for d in last.get("cards", [])}
        try:
            return await live(trend, nodes, scope, resolutions)
        except metrics.CollectionError:
            fail("monitor_unavailable", 503)

    async def compute(scope, kind, a, b, calibration):
        try:
            earliest = None
            if b - a >= 2 * DAY and scope[0]:
                # Optional presence check only. Never use coarse samples for energy.
                try:
                    earliest = await first_hour(a, b)
                except metrics.CollectionError:
                    pass
            return await history(trend, scope, kind, a, b, calibration, earliest=earliest)
        except metrics.CollectionError:
            return "monitor_unavailable"
        except Exception:
            return "trend_unavailable"

    # Validate raw values here so missing, repeated and malformed fields use the same error envelope.
    parameters = [
        {"name": name, "in": "query", "required": True, "schema": {"type": field_type}}
        for name, field_type in (("range", "string"), ("from_ms", "integer"), ("to_ms", "integer"))
    ]

    @router.get("/overview/history", openapi_extra={"parameters": parameters})
    async def historical(request: Request, node: Optional[str] = None):
        q = params(request, True)
        kind = q.get("range")
        if kind not in WINDOWS and kind not in ("today", "month"):
            fail("invalid_range", 422)
        if kind in ("7d", "30d", "month") and not advanced:
            fail("advanced_disabled", 503)
        raw = [q.get(k, "") for k in ("from_ms", "to_ms")]
        if any(not s.isascii() or not s.isdigit() or len(s) > 15 for s in raw):
            fail("invalid_window", 422)
        a, b = map(int, raw)
        if not valid_window(kind, a, b):
            fail("invalid_window", 422)
        try:
            _, scope = await asyncio.wait_for(inventory(node), 1.0)
        except asyncio.TimeoutError:
            key = energy_policy.digest([trend.source, q.get("node"), kind, a, b])
            return JSONResponse(dict(query_id=key, retry_after_s=2), status_code=202)
        calibration = energy_policy.registry().get("calibration", {}).get(trend.source, {})
        clock = getattr(db, "energy_clock", None)
        if not clock or not 0 <= a - clock["at"] * 1000 <= 90000:
            calibration = dict(calibration, clock_unverified=True)
        key = energy_policy.digest(
            ["overview-v1", trend.source, em.VERSION, scope, kind, a, b, WINDOWS.get(kind), calibration]
        )
        now = time.monotonic()
        for k, job in list(jobs.items()):
            if now - job["finished"] > 30:
                del jobs[k]
        if key not in jobs:
            if trend.queue_full() or len(jobs) >= 128:
                fail("trend_queue_full", 429)
            task = asyncio.create_task(compute(scope, kind, a, b, calibration))
            job = jobs[key] = dict(task=task, finished=float("inf"))
            task.add_done_callback(lambda _: job.update(finished=time.monotonic()))
        task = jobs[key]["task"]
        if not task.done():
            return JSONResponse(dict(query_id=key, retry_after_s=2), status_code=202)
        result = task.result()
        if isinstance(result, str):
            del jobs[key]
            fail(result, 503)
        return await asyncio.to_thread(priced, trend.path, result)
