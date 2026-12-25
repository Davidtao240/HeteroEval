"""Historical board curves and an isolated bounded trend cache."""
import asyncio, json, time, zlib
from contextlib import closing
from statistics import median
from fastapi import HTTPException
from fastapi.responses import JSONResponse
from . import energy_metrics as em, resource_metrics as metrics
from .energy_policy import digest
from .energy_store import connect

METRICS = {"power_w": "W", "cumulative_wh": "Wh", "interval_wh": "Wh", "coverage": "%"}
BLOCK = 900000


def thin(points, limit):
    if len(points) <= limit:
        return points
    if limit < 4:
        return points[:limit]
    # Keep extrema of each bucket and explicit gaps. Drop data rather than bridge a gap.
    keep = [points[0]]
    n = (limit - 2) // 2
    for i in range(n):
        part = points[1 + i * (len(points) - 2) // n : 1 + (i + 1) * (len(points) - 2) // n]
        if any(y is None for _, y in part):
            keep.append(next(x for x in part if x[1] is None))
        else:
            keep.extend(
                sorted({tuple(min(part, key=lambda x: x[1])), tuple(max(part, key=lambda x: x[1]))})
            )
    return keep + [points[-1]]


def curves(frames, a, b, m, limit=600):
    step = m.get("step_ms", 5000)
    methods = [em.edges(f, step, em.cadence(f, a, step) or 30000, set()) for f in frames.values()]
    series = {}
    for idx in {1, 0 if m["method"] == "counter_delta" else 1}:
        segments = []
        em.integrate([x[idx] for x in methods], a, b, segments)
        series[idx] = segments
    power = []
    prev = None
    for l, r, p, q in series[1]:
        if l != prev:
            if prev is not None:
                power.append([prev, None])
            power.append([l, p])
        power.append([r, q])
        prev = r
    cumulative = []
    intervals = []
    coverage = []
    prev = a
    total = 0
    for l, r, p, q in series[0 if m["method"] == "counter_delta" else 1]:
        if l != prev:
            coverage.append([prev, 0])
            cumulative.append([prev, None])
            intervals.append([prev, None])
            total = 0
        if not total:
            cumulative.append([l, 0])
        inc = (p + q) * (r - l) / 7200000
        total += inc
        cumulative.append([r, total])
        intervals.append([r, inc])
        coverage.append([l, 100])
        prev = r
    if prev < b:
        coverage.append([prev, 0])
    return {k: thin(v, limit) for k, v in zip(METRICS, [power, cumulative, intervals, coverage])}


def series(unit, frames, node, uuid, limit):
    a, b = unit["window"]["a_ms"], unit["window"]["b_ms"]
    chosen = {
        d["uuid"]: frames[d["uuid"]]
        for d in unit["snapshot"]["devices"]
        if (not node or d["node"] == node) and (not uuid or uuid == d["uuid"])
    }
    if not chosen:
        raise HTTPException(422, "invalid_device")
    m = unit["measurement"]
    return dict(
        curves=curves(chosen, a, b, m, limit),
        units=METRICS,
        source=m.get("source"),
        method=m["method"],
        summary=em.measure(chosen, a, b, m.get("step_ms", 5000), verified=m.get("calibrated", False)),
    )


def cache(path, key, data=None):
    with closing(connect(path)) as c:
        if data is None:
            row = c.execute("SELECT data FROM energy_cache WHERE key=?", (key,)).fetchone()
            return json.loads(zlib.decompress(row[0])) if row else None
        blob = zlib.compress(json.dumps(data).encode())
        c.execute("INSERT OR REPLACE INTO energy_cache VALUES(?,?,?)", (key, time.time(), blob))
        if c.execute("SELECT sum(length(data)) FROM energy_cache").fetchone()[0] > 128 * 1024 ** 2:
            c.execute(
                "DELETE FROM energy_cache WHERE key IN (SELECT key FROM energy_cache ORDER BY created LIMIT 64)"
            )


def distinct_rows(rows):
    """Merge duplicate series in timestamp order; normalize still rejects conflicting values."""
    merged = {}
    for row in rows:
        labels = row["metric"]
        key = tuple(sorted(labels.items()))
        if key not in merged:
            merged[key] = row
        else:
            points = merged[key]["values"] + row["values"]
            merged[key] = dict(metric=labels, values=sorted(points, key=lambda p: p[0]))
    return list(merged.values())


def continuous(frame, a, b):
    if len(frame) < 2:
        return False
    step = frame_step(frame)
    return (frame[0][0] - a <= step and b - frame[-1][0] <= step
            and all(c is not None or p is not None for _, c, p in frame)
            and all(y[0] - x[0] <= 1.5 * step for x, y in zip(frame, frame[1:])))


def frame_step(frame):
    gaps = [y[0] - x[0] for x, y in zip(frame, frame[1:])]
    return round(median(gaps)) if len(gaps) >= 5 else 5000


class Trends:
    def __init__(self, app, path, source):
        self.app, self.path, self.source = app, path, source
        self.jobs = {}
        self._lock = None
        self.overview_jobs = {}
        self.inventory = {}
        self.at = 0
        self.nodes = {}
        self.discovered = []

    @property
    def lock(self):
        if self._lock is None:
            self._lock = asyncio.Lock()
        return self._lock

    def queue_full(self):
        return (sum(not task.done() for _, task in self.jobs.values())
                + sum(not job["task"].done() for job in self.overview_jobs.values())) >= 20

    async def devices(self):
        if time.time() - self.at > 30:
            overview = await self.app.state.cluster_overview()
            self.discovered = []
            for node in overview["nodes"]:
                self.nodes[node["node"]] = node.get("expected", 0)
                for d in node["cards"]:
                    self.inventory[d["uuid"]] = dict(
                        uuid=d["uuid"], node=node["node"], gpu_index=d["index"], model=d["model"]
                    )
                    self.discovered.append(self.inventory[d["uuid"]])
            self.at = time.time()
        return list(self.inventory.values())

    async def probe(self):
        devices = await self.devices()
        out = []
        now = int(time.time() * 1000)
        for node in sorted({d["node"] for d in devices}):
            cards = [d for d in devices if d["node"] == node]
            rows = await metrics.window(node, now - 600000, now, em.FIELDS)
            frames = em.normalize(cards, rows)
            step = em.scrape_steps(rows, now).get(node)
            for d in cards:
                f = frames[d["uuid"]]
                u = em.cadence(f, now, step or 5000)
                out.append(
                    dict(
                        d,
                        scrape_s=step / 1000 if step else None,
                        counter=any(c is not None for _, c, p in f),
                        power=any(p is not None for _, c, p in f),
                        resolution_s=u / 1000 if u else None,
                        minimum_s=u / 100 if u else None,
                    )
                )
        return dict(checked_at=now, cards=out)

    async def blocks(self, devices, a, b, *, overview=False):
        frames = {d["uuid"]: [] for d in devices}
        start = a - 600000
        end = min(int(time.time() * 1000), b + 300001)
        now = time.time()
        blocks = []
        for l in range(start // BLOCK * BLOCK, end, BLOCK):
            r = min(l + BLOCK, end)
            key = digest([self.source, em.VERSION, devices, l, l + BLOCK])
            if overview:
                key = digest(["overview-v1", key])
            blocks.append((l, r, key, await asyncio.to_thread(cache, self.path, key)))

        # A cold overview hour needs several adjacent blocks. Fetch the missing
        # run once per node, then split it back into the same 15-minute cache.
        nodes = sorted({d["node"] for d in devices})
        until = 0
        for i, (l, r, key, block) in enumerate(blocks):
            if block is None:
                if i >= until:
                    until = i + 1
                    if overview:
                        while until < len(blocks) and blocks[until][3] is None:
                            until += 1
                    right = blocks[until - 1][1]
                    rows = []
                    if overview:
                        for offset in range(0, len(nodes), 3):
                            batch = await asyncio.gather(*(
                                metrics.window(n, l, right, em.FIELDS) for n in nodes[offset:offset + 3]
                            ))
                            for result in batch:
                                rows.extend(result)
                        for row in rows:
                            labels = row["metric"]
                            if labels["__name__"] != "up" and labels.get("UUID") not in frames:
                                raise metrics.CollectionError("identity_conflict")
                        rows = distinct_rows(rows)
                    else:
                        for node in nodes:
                            rows.extend(await metrics.window(node, l, right, em.FIELDS))
                    raw = await asyncio.to_thread(em.normalize, devices, rows)
                block = {uid: [x for x in values if l <= x[0] < r] for uid, values in raw.items()}
                complete = all(block.values())
                if overview:
                    complete = all(continuous(f, l, r) for f in block.values())
                if r == l + BLOCK and r < now * 1000 - 300000 and complete:
                    await asyncio.to_thread(cache, self.path, key, block)
            for k, v in block.items():
                frames[k].extend(x for x in v if start <= x[0] < end)
        return frames

    async def calculate(self, devices, a, b, daily):
        async with self.lock:
            data = []
            for start in range(a, b, 86400000):
                end = min(b, start + 86400000)
                key = digest(["day", self.source, em.VERSION, devices, start, end])
                summary = await asyncio.to_thread(cache, self.path, key) if daily else None
                if not summary:
                    f = await self.blocks(devices, start, end)
                    m = await asyncio.to_thread(em.measure, f, start, end)
                    summary = dict(
                        from_ms=start,
                        to_ms=end,
                        measurement=m,
                        source=self.source,
                        provisional=end + 300000 > time.time() * 1000,
                        created=time.time(),
                    )
                    if not daily:
                        summary["curves"] = await asyncio.to_thread(curves, f, start, end, m)
                    elif not summary["provisional"] and m["coverage_all"] == 1:
                        await asyncio.to_thread(cache, self.path, key, summary)
                data.append(summary)
            return dict(days=data) if daily else data[0]

    async def request(self, node, uuid, a, b, daily=False):
        now = time.time()
        if not 0 < a < b <= now * 1000 + 2000 or b - a > 86400000 * (7 if daily else 1):
            raise HTTPException(422, "invalid_window")
        devices = sorted(
            [
                d
                for d in await self.devices()
                if (not node or d["node"] == node) and (not uuid or d["uuid"] in uuid)
            ],
            key=lambda d: d["uuid"],
        )
        if not 1 <= len(devices) <= 24 or (uuid and len(devices) != len(uuid)):
            raise HTTPException(422, "invalid_device")
        key = digest([devices, a, b, daily])
        for k, (created, task) in list(self.jobs.items()):
            if k != key and task.done() and now - created > 30:
                del self.jobs[k]
        if key not in self.jobs:
            if len(self.jobs) >= 20 or self.queue_full():
                raise HTTPException(429, "trend_queue_full")
            self.jobs[key] = (now, asyncio.create_task(self.calculate(devices, a, b, daily)))
        _, task = self.jobs[key]
        if not task.done():
            return JSONResponse(dict(query_id=key, retry_after_s=2), status_code=202)
        try:
            return task.result()
        except Exception:
            self.jobs.pop(key, None)
            raise HTTPException(503, "trend_unavailable")
