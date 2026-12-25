"""Bounded, additive GPU board statistics for the overview."""
import asyncio
import time
from contextlib import closing
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP

from . import energy_cost, energy_metrics as em, energy_policy, energy_store, resource_metrics
from .energy_series import cache, frame_step

HOUR = 3600000
DAY = 24 * HOUR
BEIJING = timezone(timedelta(hours=8))
WINDOWS = {
    "1h": (HOUR, 300000),
    "24h": (DAY, HOUR // 2),
    "7d": (7 * DAY, 6 * HOUR),
    "30d": (30 * DAY, DAY),
}


def now_ms():
    return int(time.time() * 1000)


def midnight(t, month=False):
    dt = datetime.fromtimestamp(t / 1000, BEIJING)
    return (
        int(
            dt.replace(
                day=1 if month else dt.day, hour=0, minute=0, second=0, microsecond=0
            ).timestamp()
        )
        * 1000
    )


def valid_window(kind, a, b):
    if not 0 < a < b <= now_ms() + 2000 or b - a > 31 * DAY:
        return False
    if kind in WINDOWS:
        return b - a == WINDOWS[kind][0]
    return a == midnight(b, kind == "month")


def monthly_cost(rows, a, b, kwh):
    latest = {}
    for row in rows:
        if row["from_ms"] < b and row["to_ms"] > a:
            latest.setdefault(row["name"], row)  # settings orders newest first
    if not latest:
        return None, "missing_tariff"
    if len(latest) != 1:
        return None, "ambiguous_tariff"
    t = next(iter(latest.values()))
    if t["from_ms"] > a or t["to_ms"] < b:
        return None, "tariff_gap"
    price = Decimal(t["price"])
    amount = (Decimal(str(kwh)) * price).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    return (
        dict(
            currency=t["currency"],
            amount=str(amount),
            price=format(price, ".8f"),
            tariff_ref=t["name"],
            version=t["version"],
        ),
        None,
    )


def priced(path, result):
    if result["range"] != "month":
        return dict(result, cost=None, cost_reason="not_month")
    if result["quality"] in ("unavailable", "partial"):
        return dict(result, cost=None, cost_reason="insufficient_coverage")
    with closing(energy_store.connect(path)) as c:
        cost, reason = monthly_cost(
            energy_cost.settings(c, "tariff"), result["from_ms"], result["to_ms"], result["energy_kwh"]
        )
    return dict(result, cost=cost, cost_reason=reason)


def measure_part(frames, a, b, cuts, calibration, window_ms=None):
    steps = [frame_step(f) for f in frames.values()]
    edges = []
    limits = calibration.get("limits_w", {})
    calibrated = (
        calibration.get("units") == ["mJ", "W"]
        and calibration.get("from_ms", 0) <= a < b <= calibration.get("to_ms", 0)
        and all(limits.get(uid, 0) > 0 for uid in frames)
    )
    verified = (
        calibrated
        and not calibration.get("clock_unverified")
        and all(abs(s - calibration.get("step_s", 0) * 1000) <= 100 for s in steps)
    )
    m = em.measure(frames, a, b, max(steps), steps=steps, selected=edges, verified=verified)
    reasons = set()
    if "counter_reset" in m["reasons"]:
        reasons.add("counter_reset")
    if m["method"] == "power_integral" and m["covered_ms"]:
        reasons.add("power_fallback")
    if any(c["covered_ms"] for c in m["cards"]) and any(not c["covered_ms"] for c in m["cards"]):
        reasons.add("missing_gpu")
    if m["covered_ms"] < b - a:
        reasons.add("sampling_gap")
    if calibrated and any(
        max(p, q) > limits[uid] * 1.15
        for uid, line in zip(frames, edges)
        for x, y, p, q in line
        if x < b and y > a
    ):
        reasons.add("invalid_sample")
        edges = []
    if "low_resolution" in m["reasons"]:
        period = m["resolution_s"] * 1000
        if (window_ms or b - a) < period or 2 * (period + max(steps)) > 300000:
            reasons.add("short_window")
            edges = []
        else:
            # A short fragment at midnight or an hour boundary belongs to a longer request.
            m["quality"] = "estimated"
    parts = []
    for l, r in zip(cuts, cuts[1:]):
        if not edges:
            duration, joules = 0, [0] * len(frames)
        elif len(cuts) == 2 and m["observed_energy_j"] is not None:
            duration = m["covered_ms"]
            joules = [c["common_j"] for c in m["cards"]] if duration else [0] * len(frames)
        else:
            duration, joules, _ = em.integrate(edges, l, r)
        parts.append((l, duration, joules))
    return parts, sorted(reasons), m["quality"] == "estimated"


def groups(devices, energies, field, complete):
    grouped = {}
    total = sum(energies)
    for d, value in zip(devices, energies):
        key = d[field] or "未知型号"
        g = grouped.setdefault(key, dict(key=key, cards=0, joules=0))
        g["cards"] += 1
        g["joules"] += value
    for g in grouped.values():
        j = g.pop("joules")
        g.update(energy_kwh=j / 3600000, share=j / total if complete and total else None)
    return sorted(grouped.values(), key=lambda g: (-g["energy_kwh"] if complete else 0, g["key"]))


async def read_part(trend, devices, a, b, cuts, calibration, window_ms):
    stable = b - a == HOUR and len(cuts) == 2 and b + 300000 <= now_ms()
    if stable:
        key = energy_policy.digest(
            ["overview-hour-v1", trend.source, em.VERSION, devices, a, b, calibration]
        )
        saved = await asyncio.to_thread(cache, trend.path, key)
        if saved:
            return saved
    try:
        frames = await trend.blocks(devices, a, b, overview=True)
    except resource_metrics.CollectionError as exc:
        if str(exc) in ("identity_conflict", "target_conflict", "sample_conflict"):
            reason = "invalid_sample" if str(exc) == "sample_conflict" else "uuid_conflict"
            return [], [reason], False
        raise
    result = await asyncio.to_thread(measure_part, frames, a, b, cuts, calibration, window_ms)
    if stable and result[0][0][1] == HOUR:
        await asyncio.to_thread(cache, trend.path, key, result)
    return result


async def day_parts(trend, devices, start, end, origin, width, calibration, window_ms):
    # Reuse complete calendar days for the cards. Rolling cuts are exact, never prorated.
    stable = end - start == DAY and end + 300000 <= now_ms() and not width
    if stable:
        key = energy_policy.digest(
            ["overview-day-v1", trend.source, em.VERSION, devices, start, end, width, calibration]
        )
        saved = await asyncio.to_thread(cache, trend.path, key)
        if saved:
            return saved
    parts, reasons, estimated = [], set(), False
    a = start
    while a < end:
        b = min(end, (a // HOUR + 1) * HOUR)
        cuts = [a]
        if width:
            cuts.extend(range(origin + ((a - origin) // width + 1) * width, b, width))
        cuts.append(b)
        # Serialize a single hour so short queries can run between monthly chunks.
        async with trend.lock:
            data, issues, approx = await read_part(trend, devices, a, b, cuts, calibration, window_ms)
        parts.extend(data)
        reasons.update(issues)
        estimated |= approx
        a = b
    result = parts, sorted(reasons), estimated
    if stable and sum(p[1] for p in parts) == DAY:
        await asyncio.to_thread(cache, trend.path, key, result)
    return result


async def first_hour(a, b):
    # Prometheus evaluates the subquery at UTC hour boundaries. The first
    # nonempty bucket can contain samples anywhere in the preceding hour.
    span = b - a + HOUR
    rows = await resource_metrics.query(
        f'count_over_time(up{{job="gpu-exporter"}}[1h])[{span}ms:1h]', b
    )
    times = [resource_metrics.ms(t) for row in rows for t, value in row["values"] if float(value) > 0]
    return max(a, min(times) - HOUR) if times else a


async def history(trend, scope, kind, a, b, calibration, *, earliest=None):
    devices, expected, reasons, node = scope
    reasons = set(reasons)
    width = WINDOWS[kind][1] if kind in WINDOWS else 0
    buckets = {l: [0, 0] for l in range(a, b, width or b - a)}
    energies = [0.0] * len(devices)
    estimated = False
    start = a
    if earliest is not None and earliest > a:
        # Retain the original denominator and all empty display buckets.
        start = earliest
        reasons.add("sampling_gap")
    while devices and start < b and "uuid_conflict" not in scope[2]:
        end = min(midnight(start) + DAY, b)
        parts, issues, approx = await day_parts(
            trend, devices, start, end, a, width, calibration, b - a
        )
        reasons.update(issues)
        estimated |= approx
        for l, duration, joules in parts:
            bucket = buckets[a + (l - a) // width * width if width else a]
            bucket[0] += duration
            bucket[1] += sum(joules)
            for i, value in enumerate(joules):
                energies[i] += value
        start = end
    covered = sum(t for t, _ in buckets.values())
    total = sum(j for _, j in buckets.values())
    complete = covered == b - a and expected == len(devices)
    if not covered:
        quality = "unavailable"
        reasons.add("no_samples")
    elif not complete:
        quality = "partial"
    else:
        quality = "estimated" if estimated else "valid"
    points = []
    cumulative = 0
    if width:
        for l, (duration, j) in buckets.items():
            cumulative += j
            points.append(
                dict(
                    from_ms=l,
                    to_ms=l + width,
                    coverage=duration / width,
                    avg_power_w=j * 1000 / duration if duration else None,
                    energy_kwh=j / 3600000 if duration else None,
                    cumulative_kwh=cumulative / 3600000 if duration else None,
                )
            )
    created = now_ms()
    return dict(
        source=trend.source,
        node=node,
        range=kind,
        from_ms=a,
        to_ms=b,
        created_ms=created,
        provisional=b + 300000 > created,
        expected_cards=expected,
        quality=quality,
        reasons=sorted(reasons),
        covered_ms=covered,
        coverage=covered / (b - a),
        energy_kwh=total / 3600000 if covered else None,
        avg_power_w=total * 1000 / covered if covered else None,
        points=points,
        by_node=groups(devices, energies, "node", complete) if width and covered else [],
        by_model=groups(devices, energies, "model", complete) if width and covered else [],
    )
