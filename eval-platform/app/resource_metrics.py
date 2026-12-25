"""Read original DCGM samples. Coverage buckets never replace raw values."""
import asyncio
import math
import os
import re
import time
from collections import defaultdict
from decimal import Decimal, ROUND_CEILING

import httpx

from .cluster import GPU

STEP = 5
VERSION = "raw-v1"
FIELDS = {"DCGM_FI_DEV_" + v: k for k, v in GPU.items()}
KEYS = ("power", "util", "used", "used_pct", "temperature")
NODE = re.compile(r"[a-zA-Z0-9_.:-]{1,128}")
CARD = re.compile(r"GPU-[a-fA-F0-9-]{1,64}")


class CollectionError(Exception):
    pass


def ms(t):
    return int((Decimal(str(t)) * 1000).to_integral_value(rounding=ROUND_CEILING))


async def query(expr, at=None):
    params = {"query": expr}
    if at is not None:
        params["time"] = f"{at // 1000}.{at % 1000:03d}"
    url = os.getenv("HETERO_PROMETHEUS_URL", "http://127.0.0.1:19090").rstrip("/")
    try:
        async with httpx.AsyncClient(timeout=6, trust_env=False) as client:
            response = await client.get(url + "/api/v1/query", params=params)
            response.raise_for_status()
            body = response.json()
            kind = "scalar" if at is None else "matrix"
            if body.get("warnings") or body["status"] != "success" or body["data"]["resultType"] != kind:
                raise CollectionError("invalid_response")
            return body["data"]["result"]
    except (httpx.HTTPError, KeyError, ValueError, TypeError) as exc:
        raise CollectionError("monitor_unavailable") from exc


async def window(node, left, right, fields=FIELDS):
    if not NODE.fullmatch(node):
        raise CollectionError("invalid_node")
    names = "|".join(["up", *fields])
    expr = '{job="gpu-exporter",node="' + node + '",__name__=~"' + names + '"}'
    return await query(f"{expr}[{right-left}ms]", right - 1)


def samples(rows, left, right):
    targets = {r["metric"].get("instance") for r in rows}
    if len(targets) > 1:
        raise CollectionError("target_conflict")
    frames = defaultdict(dict)
    for row in rows:
        labels = row["metric"]
        name = labels["__name__"]
        key = ("", "up") if name == "up" else (labels.get("UUID"), FIELDS[name])
        for t, raw in row["values"]:
            stamp = ms(t)
            if left <= stamp < right:
                frame = frames[stamp]
                entry = (float(raw), labels.get("modelName"), labels.get("gpu"))
                frame[key] = entry if key not in frame or frame[key] == entry else None
    return frames


async def inventory(groups):
    """Validate only explicitly selected devices against the newest scrape."""
    now = ms(time.time())
    devices = []
    for node in sorted({g.node for g in groups}):
        left = now - 2 * STEP * 1000
        frames = samples(await window(node, left, now), left, now)
        frame = frames.get(max(frames, default=0), {})
        if not frame.get(("", "up")) or frame["", "up"][0] != 1:
            raise CollectionError("target_down")
        for g in groups:
            if node != g.node:
                continue
            for uid in g.uuids:
                item = frame.get((uid, "util"))
                if not item or not item[1] or not str(item[2]).isdigit():
                    raise ValueError("设备不在当前采集清单中")
                devices.append(
                    dict(node=node, uuid=uid, model=item[1], gpu_index=int(item[2]), replica=g.replica)
                )
    return devices


def valid(key, value):
    if not math.isfinite(value) or value < 0:
        return False
    return value <= {"temperature": 150, "util": 100, "power": 10000, "used": 2 ** 24, "free": 2 ** 24}[key]


def accumulate(stats, key, value, stamp, uid=None):
    row = stats.setdefault(key, dict(count=0, total=0, peak=value, at=stamp, uuid=uid))
    row["count"] += 1
    row["total"] += value
    if value > row["peak"]:
        row.update(peak=value, at=stamp, uuid=uid)


def combine(stats, other):
    for key, row in other.items():
        if key not in stats:
            stats[key] = row.copy()
        else:
            item = stats[key]
            item["count"] += row["count"]
            item["total"] += row["total"]
            if row["peak"] > item["peak"]:
                item.update(peak=row["peak"], at=row["at"], uuid=row["uuid"])


def summary(stats):
    out = {}
    for key, unit in (
        ("util", "pct"),
        ("used", "gib"),
        ("used_pct", "pct"),
        ("power", "w"),
        ("spread", "pp"),
    ):
        base = "used" if key == "used_pct" else ("util_spread" if key == "spread" else key)
        row = stats.get(key)
        out[f"{base}_avg_{unit}"] = row["total"] / row["count"] if row else None
        out[f"{base}_peak_{unit}"] = row["peak"] if row else None
    temp = stats.get("temperature")
    out.update(
        temp_max_c=temp["peak"] if temp else None,
        hottest_uuid=temp and temp["uuid"],
        hottest_at=temp and temp["at"] / 1000,
        spread_at=stats["spread"]["at"] / 1000 if "spread" in stats else None,
    )
    return out


class Statistics:
    def __init__(self, devices, start, end, step=STEP):
        self.models = {d["uuid"]: d["model"] for d in devices}
        self.ids = sorted(self.models)
        self.start, self.end, self.step = ms(start), ms(end), step * 1000
        self.periods = (self.end - self.start) // self.step
        self.width = self.step * max(1, math.ceil((self.end - self.start) / self.step / 600))
        self.stats = defaultdict(dict)
        self.series = defaultdict(dict)
        self.masks = {key: {} for key in KEYS}
        self.errors = defaultdict(int)

    def point(self, uid, key, value, stamp, origin=None):
        accumulate(self.stats[uid], key, value, stamp, origin)
        bucket = (stamp - self.start) // self.width
        entry = self.series[uid + ":" + key].setdefault(bucket, [0, 0, value, value, set()])
        entry[0] += value
        entry[1] += 1
        entry[2] = min(entry[2], value)
        entry[3] = max(entry[3], value)
        entry[4].add((stamp - self.start) // self.step)

    def consume(self, frames):
        for stamp, frame in sorted(frames.items()):
            if not frame.get(("", "up")) or frame["", "up"][0] != 1:
                self.errors["target_down"] += 1
                continue
            readings = defaultdict(dict)
            for uid in self.ids:
                for k in GPU:
                    item = frame.get((uid, k))
                    if not item or not valid(k, item[0]):
                        self.errors["missing_or_invalid"] += 1
                        continue
                    if item[1] != self.models[uid]:
                        raise CollectionError("identity_conflict")
                    readings[k][uid] = item[0] / 1024 if k in ("used", "free") else item[0]
                used, free = readings["used"].get(uid), readings["free"].get(uid)
                if used is not None and free is not None and used + free > 0:
                    readings["used_pct"][uid] = 100 * used / (used + free)
            for k in KEYS:
                values = readings[k]
                mask = 0
                for i, uid in enumerate(self.ids):
                    if uid in values:
                        mask |= 1 << i
                        self.point(uid, k, values[uid], stamp, uid)
                if mask:
                    self.masks[k][str(stamp - self.start)] = mask
                if k == "temperature" and values:
                    hottest = max(values, key=values.get)
                    self.point("", k, values[hottest], stamp, hottest)
                elif len(values) == len(self.ids):
                    total = sum(values.values())
                    if k == "util":
                        self.point("", "spread", max(values.values()) - min(values.values()), stamp)
                        total /= len(values)
                    elif k == "used_pct":
                        total = (
                            100
                            * sum(readings["used"].values())
                            / (sum(readings["used"].values()) + sum(readings["free"].values()))
                        )
                    self.point("", k, total, stamp)

    def finish(self):
        coverage = {}
        full = (1 << len(self.ids)) - 1
        for key, stamps in self.masks.items():
            seen = [0] * self.periods
            complete = set()
            for offset, mask in stamps.items():
                b = int(offset) // self.step
                if b < self.periods:
                    seen[b] |= mask
                    if mask == full:
                        complete.add(b)
            longest = gap = 0
            for i in range(self.periods):
                gap = 0 if i in complete else gap + 1
                longest = max(longest, gap)
            coverage[key] = dict(
                valid_points=sum(bin(m).count("1") for m in seen),
                expected_points=self.periods * len(self.ids),
                complete_buckets=len(complete),
                expected_buckets=self.periods,
                max_gap_s=longest * self.step / 1000,
                missing=[u for i, u in enumerate(self.ids) if any(not m & (1 << i) for m in seen)],
                samples=self.stats[""].get(key, {}).get("count", 0),
            )
        curves = {}
        for key, buckets in self.series.items():
            points = []
            for b, (total, n, low, high, seen) in sorted(buckets.items()):
                l = self.start + b * self.width
                r = min(l + self.width, self.end)
                expected = (r - l) // self.step
                valid_periods = sum(i < self.periods for i in seen)
                points.append(
                    dict(
                        start=l / 1000,
                        end=r / 1000,
                        mean=total / n,
                        low=low,
                        high=high,
                        count=n,
                        expected=expected,
                        gap=valid_periods < expected,
                    )
                )
            curves[key] = points
        return dict(
            stats=self.stats,
            masks=self.masks,
            coverage=coverage,
            errors=self.errors,
            tail_s=(self.end - self.start) % self.step / 1000,
            width=self.width / 1000,
            series=curves,
        )


async def collect(snap, start, end):
    t = time.time()
    clock = float((await query("time()"))[1])
    now = time.time()
    if now - t > 5 or abs(clock - (now + t) / 2) > 5:
        raise CollectionError("clock_uncertain")
    result = {}
    for node in sorted({d["node"] for d in snap["devices"]}):
        stats = Statistics([d for d in snap["devices"] if d["node"] == node], start, end, snap["step_s"])
        target = None
        for left in range(stats.start, stats.end, 3600000):
            right = min(stats.end, left + 3600000)
            try:
                rows = await window(node, left, right)
            except CollectionError as exc:
                stats.errors[str(exc)] += 1
                continue
            if rows:
                instance = rows[0]["metric"].get("instance")
                if target and target != instance:
                    raise CollectionError("target_conflict")
                target = instance
            frames = samples(rows, left, right)
            await asyncio.to_thread(stats.consume, frames)
        result[node] = await asyncio.to_thread(stats.finish)
    return result
