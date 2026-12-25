"""GPU board energy. UTC milliseconds throughout, joules after integration."""
from decimal import Decimal, InvalidOperation
from statistics import median

from .resource_metrics import CARD, CollectionError, ms

COUNTER = "DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION"
POWER = "DCGM_FI_DEV_POWER_USAGE"
FIELDS = (COUNTER, POWER)
VERSION = "energy-v1"


def normalize(devices, rows):
    """Join only samples from the same scrape target. Never join by GPU index alone."""
    cards = {d["uuid"]: d for d in devices}
    if len(cards) != len(devices) or not cards or not all(CARD.fullmatch(u) for u in cards):
        raise CollectionError("invalid_binding")
    targets, data = {}, {}
    for row in rows:
        labels = row["metric"]
        node, instance = labels["node"], labels.get("instance")
        name = labels["__name__"]
        uid = None if name == "up" else labels.get("UUID")
        if name != "up" and uid not in cards:
            continue
        if (
            labels.get("job") != "gpu-exporter"
            or not instance
            or targets.setdefault(node, instance) != instance
        ):
            raise CollectionError("target_conflict")
        if uid:
            card = cards[uid]
            if (node, labels.get("gpu"), labels.get("modelName")) != (
                card["node"],
                str(card["gpu_index"]),
                card["model"],
            ):
                raise CollectionError("identity_conflict")
        points = data.setdefault((node, uid, name), {})
        for timestamp, raw in row["values"]:
            t = ms(timestamp)
            if points and t < next(reversed(points)):
                raise CollectionError("sample_conflict")
            try:
                value = Decimal(raw)
            except InvalidOperation:
                value = Decimal("NaN")
            if t in points:
                if value.is_finite() and points[t] is not None and Decimal(str(points[t])) == value:
                    continue
                raise CollectionError("sample_conflict")
            if not value.is_finite() or value < 0 or value >= 2 ** 63 - 1024:
                points[t] = None
            elif name == COUNTER:
                points[t] = int(value) if value == int(value) else None
            else:
                points[t] = float(value)
    frames = {}
    for uid, d in cards.items():
        node = d["node"]
        up, c, p = (
            data.get((node, key, field), {}) for key, field in [(None, "up"), (uid, COUNTER), (uid, POWER)]
        )
        frames[uid] = [
            (t, c.get(t), p.get(t)) if up.get(t) == 1 else (t, None, None)
            for t in sorted(up.keys() | c.keys() | p.keys())
        ]
    return frames


def scrape_steps(rows, a):
    result = {}
    for row in rows:
        if row["metric"]["__name__"] != "up":
            continue
        times = [ms(t) for t, v in row["values"] if v == "1" and ms(t) < a]
        distances = [r - l for l, r in zip(times, times[1:]) if r > l]
        if len(distances) >= 5:
            result[row["metric"]["node"]] = round(median(distances))
    return result


def cadence(points, a, step):
    """Infer a conservative update interval only from a continuous pre-run sequence."""
    changes = []
    prev = last = None
    for t, c, _ in points:
        if t >= a:
            break
        if c is None or prev is None or t - last > 1.5 * step or c < prev:
            changes = []
        elif c > prev:
            changes.append(t)
        prev, last = c, t
    if len(changes) < 6 or a - changes[-1] > 2 * (changes[-1] - changes[-2]) + step:
        return None
    return int(median(y - x for x, y in zip(changes, changes[1:])))


def edges(points, step, resolution, issues):
    """Each edge stores start, end and two endpoint watts. C implies constant watts."""
    counters, powers = [], []
    anchor = prev_c = prev_p = last = None
    for t, c, p in points:
        if last is not None and t - last > 1.5 * step:
            prev_c = prev_p = anchor = None
            issues.add("gap")
        if p is not None and prev_p is not None:
            powers.append((last, t, prev_p, p))
        if c is None or prev_c is None or c < prev_c:
            if c is not None and prev_c is not None:
                issues.add("counter_reset")
            anchor = None
        elif c > prev_c:
            if anchor is not None:
                dt = t - anchor
                if dt <= 2 * resolution + step:
                    watts = (c - prev_c) / dt
                    counters.append((anchor, t, watts, watts))
                else:
                    issues.add("counter_gap")
            anchor = t
        last, prev_c, prev_p = t, c, p
    if not counters:
        issues.add("counter_stale_or_missing")
    return counters, powers


def integrate(series, a, b, segments=None):
    """Multi-way intersection. Integrate all channels over exactly the same intervals."""
    iters = [iter(s) for s in series]
    live = [next(it, None) for it in iters]
    sums = [0.0] * len(series)
    duration = 0
    peak = None
    while live and None not in live:
        end = min(e[1] for e in live)
        l = max(a, max(e[0] for e in live))
        r = min(b, end)
        if r > l:
            duration += r - l
            left = right = 0.0
            for i, (x, y, p, q) in enumerate(live):
                slope = (q - p) / (y - x)
                pl, pr = p + slope * (l - x), p + slope * (r - x)
                sums[i] += (pl + pr) * (r - l) / 2000
                left += pl
                right += pr
            if segments is not None:
                segments.append((l, r, left, right))
            peak = max(peak or 0, left, right)
        if end >= b:
            break
        for i, edge in enumerate(live):
            if edge[1] == end:
                live[i] = next(iters[i], None)
    return duration, sums, peak


def measure(frames, a, b, step=5000, *, verified=False, steps=None, selected=None):
    duration = b - a
    if duration <= 0 or not frames:
        raise CollectionError("invalid_window")
    issues = set()
    intervals = steps or [step] * len(frames)
    periods = [cadence(f, a, s) for f, s in zip(frames.values(), intervals)]
    if None in periods:
        issues.add("unknown_period")
    u = max(x or 30000 for x in periods)
    if not verified:
        issues.add("unverified_clock_or_limits")
    ce, pe = zip(*(edges(f, s, u0 or 30000, issues)
                   for f, s, u0 in zip(frames.values(), intervals, periods)))
    ct, cs, _ = integrate(ce, a, b)
    pt, ps, peak = integrate(pe, a, b)
    use_c = ct >= pt
    covered, values, chosen = (ct, cs, ce) if use_c else (pt, ps, pe)
    if selected is not None:
        selected.extend(chosen)
    card_times = [integrate([line], a, b)[0] for line in chosen]
    counts, fractions = [], []
    for line in ce:
        parts = [(x, y) for x, y, _, _ in line if x < b and y > a]
        counts.append(len(parts))
        fractions.append(sum(min(b, y) - max(a, x) for x, y in parts if x < a or y > b) / duration)
    if max(fractions) > 0:
        issues.add("boundary_interpolated")
    paired, energies, _ = integrate(ce + pe, a, b)
    cj, pj = sum(energies[: len(ce)]), sum(energies[len(ce) :])
    deviation = abs(cj - pj) / pj if paired >= 0.95 * duration and pj > 0 else None
    per_card = [
        abs(c - p) / p if paired >= 0.95 * duration and p > 0 else None
        for c, p in zip(energies[: len(ce)], energies[len(ce) :])
    ]
    worst = max(x or 0 for x in [deviation, *per_card])
    if worst > 0.05:
        issues.add("sensor_disagreement")
    if paired and not pj:
        issues.add("zero_power")
    if not covered or duration < u or 2 * u + 2 * step > 300000:
        quality = "unavailable"
        issues.add("no_common_time" if not covered else "low_resolution")
    elif covered < duration:
        quality = "partial"
        issues.add("missing_samples")
    elif (
        not verified
        or None in periods
        or not use_c
        or duration < 10 * u
        or min(counts) < 10
        or max(fractions) > 0.2
        or worst > 0.1
        or "zero_power" in issues
    ):
        quality = "estimated"
    else:
        quality = "valid"
    observed = sum(values) if quality != "unavailable" else None
    total = observed if covered == duration else None
    return dict(
        algorithm=VERSION,
        calibrated=verified,
        step_ms=step,
        quality=quality,
        method="counter_delta" if use_c else "power_integral",
        resolution_s=u / 1000,
        coverage_all=covered / duration,
        coverage_card=sum(card_times) / (duration * len(frames)),
        covered_ms=covered,
        counter_ms=ct,
        power_ms=pt,
        paired_ms=paired,
        paired_counter_j=cj if paired else None,
        paired_power_j=pj if paired else None,
        deviation=deviation,
        min_edges=min(counts),
        boundary_fraction=max(fractions),
        reasons=sorted(issues),
        cards=[
            dict(
                uuid=k,
                covered_ms=t,
                common_j=j if observed is not None else None,
                paired_deviation=dev,
                reasons=["missing_card"] if not t else ["sample_gap"] if t < duration else [],
            )
            for k, t, j, dev in zip(frames, card_times, values, per_card)
        ],
        observed_energy_j=observed,
        energy_j=total,
        energy_wh=total / 3600 if total is not None else None,
        power_avg_w=observed * 1000 / covered if observed is not None else None,
        power_peak_w=peak,
    )


def ratios(measurement, tokens, seconds, *, complete, sharing, scope):
    """No client supplied evidence. Reference and attributed figures stay separate."""
    energy = measurement.get("energy_j")
    if (
        not complete
        or type(tokens) is not int
        or tokens <= 0
        or energy is None
        or energy <= 0
        or sharing == "shared"
        or seconds < 3 * measurement["resolution_s"]
    ):
        return {}
    formal = (
        scope == "deployment_complete" or (scope == "exclusive" and sharing == "exclusive")
    ) and measurement["quality"] == "valid"
    if (
        not formal
        and scope != "deployment_complete"
        and not (scope == "exclusive" and sharing == "exclusive")
    ):
        return {}
    return {
        "unit_ratio"
        if formal
        else "reference_ratio": dict(
            j_per_token=energy / tokens,
            tokens_per_j=tokens / energy,
            kwh_per_million=energy / tokens / 3.6,
            tokens_per_s=tokens / seconds,
        )
    }
