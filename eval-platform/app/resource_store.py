"""Durable GPU observations for a single HeteroEval runner."""
import asyncio
import json
import logging
import time
import uuid
from contextlib import asynccontextmanager, contextmanager

from . import energy, resource_metrics as metrics

log = logging.getLogger(__name__)
SCHEMA = """
CREATE TABLE IF NOT EXISTS endpoint_resource_bindings(
 endpoint_id TEXT PRIMARY KEY REFERENCES endpoints(id) ON DELETE CASCADE,
 revision INTEGER NOT NULL, enabled INTEGER NOT NULL, confirmed_at REAL,
 endpoint_updated_at REAL, config TEXT NOT NULL, invalid_reason TEXT);
CREATE TABLE IF NOT EXISTS eval_resource_history(
 job_id TEXT PRIMARY KEY REFERENCES eval_jobs(job_id) ON DELETE CASCADE,
 history_gap INTEGER NOT NULL DEFAULT 0, open_segment_id TEXT, gap_reason TEXT);
CREATE TABLE IF NOT EXISTS eval_resource_segments(
 segment_id TEXT PRIMARY KEY, job_id TEXT NOT NULL REFERENCES eval_jobs(job_id) ON DELETE CASCADE,
 seq INTEGER NOT NULL, started_at REAL NOT NULL, ended_at REAL, end_reason TEXT,
 snapshot_json TEXT NOT NULL, scope TEXT NOT NULL, sharing TEXT DEFAULT 'unknown',
 evidence_json TEXT DEFAULT '{}',request_counts_json TEXT DEFAULT '{}',state TEXT NOT NULL,
 attempts INTEGER DEFAULT 0,next_try_at REAL,lease_until REAL,lease_token TEXT,
 generation INTEGER DEFAULT 1,error_code TEXT,published_version INTEGER,
 UNIQUE(job_id,seq),CHECK(ended_at IS NULL OR ended_at>started_at));
CREATE INDEX IF NOT EXISTS resource_queue ON eval_resource_segments(state,next_try_at);
CREATE INDEX IF NOT EXISTS resource_windows ON eval_resource_segments(job_id,started_at);
CREATE TABLE IF NOT EXISTS eval_resource_devices(
 segment_id TEXT REFERENCES eval_resource_segments(segment_id) ON DELETE CASCADE,
 uuid TEXT,node TEXT,gpu_index INTEGER,model TEXT,replica TEXT,membership TEXT DEFAULT 'candidate',
 PRIMARY KEY(segment_id,uuid));
CREATE INDEX IF NOT EXISTS resource_uuid ON eval_resource_devices(uuid,segment_id);
CREATE TABLE IF NOT EXISTS eval_resource_reports(
 segment_id TEXT REFERENCES eval_resource_segments(segment_id) ON DELETE CASCADE,
 version INTEGER, algorithm TEXT, computed_at REAL,source_id TEXT,step_s INTEGER,
 quality_json TEXT,summary_json TEXT,series_json TEXT,PRIMARY KEY(segment_id,version));
"""


def dump(obj):
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


@contextmanager
def optional_write(conn, job_id):
    conn.execute("SAVEPOINT trace")
    try:
        yield
    except Exception:
        conn.execute("ROLLBACK TO trace")
        log.error("Resource metadata unavailable for %s", job_id)
    finally:
        conn.execute("RELEASE trace")


def initialize(conn):
    conn.executescript(SCHEMA)
    conn.execute(
        """UPDATE eval_resource_history SET history_gap=1,open_segment_id=NULL,
        gap_reason='interrupted' WHERE open_segment_id IS NOT NULL"""
    )
    conn.execute(
        """UPDATE eval_resource_segments SET state='interrupted',error_code='interrupted',
        end_reason='interrupted' WHERE state='recording'"""
    )


def binding(conn, endpoint):
    row = conn.execute(
        "SELECT * FROM endpoint_resource_bindings WHERE endpoint_id=?", (endpoint["id"],)
    ).fetchone()
    base = dict(
        endpoint_updated_at=endpoint["updated_at"], revision=0, enabled=False, groups=[], validity="unbound"
    )
    if row:
        base.update(
            json.loads(row["config"]),
            revision=row["revision"],
            enabled=bool(row["enabled"]),
            confirmed_at=row["confirmed_at"],
            validity=row["invalid_reason"] or ("valid" if row["enabled"] else "unbound"),
        )
    return base


def overlap(conn, sid):
    rows = conn.execute(
        """SELECT DISTINCT b.segment_id,b.ended_at FROM eval_resource_segments a
        JOIN eval_resource_devices x ON x.segment_id=a.segment_id
        JOIN eval_resource_devices y ON x.uuid=y.uuid
        JOIN eval_resource_segments b ON b.segment_id=y.segment_id
        WHERE a.segment_id=? AND a.job_id<>b.job_id AND b.state!='interrupted'
        AND a.started_at<coalesce(b.ended_at,?) AND b.started_at<coalesce(a.ended_at,?)""",
        (sid, time.time(), time.time()),
    ).fetchall()
    if rows:
        conn.executemany(
            "UPDATE eval_resource_segments SET sharing='possible' WHERE segment_id=?",
            [(sid,)] + [(r[0],) for r in rows],
        )


class Trace:
    def __init__(self, db, job, endpoint, config):
        self.db, self.jid, self.sid = db, job["job_id"], uuid.uuid4().hex
        self.gap = job.get("started_at") is not None
        self.start = self.end = self.first_write = None
        self.clock_bad = False
        self.energy_attempts = [] if db.energy_enabled else None
        self.counts = dict(attempted=0, opened=0, completed=0)
        devices = (
            config.get("devices", []) if config["enabled"] and config.get("route_mode") != "dynamic" else []
        )
        self.snapshot = dict(
            endpoint_id=endpoint["id"],
            model=endpoint["model_name"],
            precision=endpoint["precision"],
            revision=config["revision"],
            devices=devices,
            source_id=db.resource_source,
            step_s=metrics.STEP,
            algorithm=metrics.VERSION,
            model_changed=endpoint["model_name"] != job["model_name"],
        )
        if config["enabled"]:
            for name in ("engine", "strategy", "deployment_ref", "confirmed_at", "route_mode"):
                self.snapshot[name] = config.get(name)
        self.scope = "deployment" if devices else "unknown"
        self.peak = self.inflight = 0
        params = job.get("sampling_params") or {}
        policy = params.get("energy_policy") or {}
        if not policy.get("enabled", True):
            self.energy_attempts = None
        if self.energy_attempts is not None:
            self.energy_snapshot = dict(self.snapshot, policy=policy, target=params.get("concurrency", 2),
                clock_before=getattr(db, "energy_clock", None),
                workload_hash=energy.ep.digest([job.get("dataset_sha256"), job.get("prompt_hash"),
                    job.get("thinking_mode"), {k:v for k,v in params.items() if k not in ("energy_policy","concurrency")}]))

    def mark(self, c):
        c.execute(
            """INSERT INTO eval_resource_history(job_id,history_gap,open_segment_id)
          VALUES(?,?,?) ON CONFLICT(job_id) DO UPDATE SET
          history_gap=MAX(history_gap,open_segment_id IS NOT NULL),open_segment_id=excluded.open_segment_id""",
            (self.jid, self.gap, self.sid),
        )

    @asynccontextmanager
    async def attempt(self, sample_id):
        if self.start is None:
            self.start, self.mono = time.time(), time.monotonic()
            self.first_write = asyncio.create_task(asyncio.to_thread(self.write, False, None))
        self.counts["attempted"] += 1
        attempt = None
        if self.energy_attempts is not None:
            attempt = dict(sample_id=sample_id, seq=self.counts["attempted"], start=time.time(), status="failed")
            self.energy_attempts.append(attempt)
            self.inflight += 1
            self.peak = max(self.peak, self.inflight)
        try:
            yield attempt
        finally:
            self.end = time.time()
            self.end_mono = time.monotonic()
            if attempt is not None:
                self.inflight -= 1
                attempt["end"] = self.end
                attempt["e2e"] = (self.end - attempt["start"]) * 1000
            self.clock_bad |= (
                self.end <= self.start
                or abs(self.end - self.start - (time.monotonic() - self.mono)) > metrics.STEP
            )

    def write(self, close, reason):
        try:
            with self.db._lock, self.db._connect() as c:
                c.execute("BEGIN IMMEDIATE")
                if not c.execute(
                    "SELECT 1 FROM eval_resource_history WHERE job_id=? AND open_segment_id=?",
                    (self.jid, self.sid),
                ).fetchone():
                    return
                if self.start is not None:
                    inserted = c.execute(
                        """INSERT INTO eval_resource_segments
                       (segment_id,job_id,seq,started_at,snapshot_json,scope,state)
                       SELECT ?,?,COALESCE(MAX(seq),0)+1,?,?,?,'recording'
                       FROM eval_resource_segments WHERE job_id=? ON CONFLICT(segment_id) DO NOTHING""",
                        (self.sid, self.jid, self.start, dump(self.snapshot), self.scope, self.jid),
                    )
                    if inserted.rowcount:
                        c.executemany(
                            """INSERT INTO eval_resource_devices
                            (segment_id,uuid,node,gpu_index,model,replica) VALUES(?,?,?,?,?,?)""",
                            [
                                (self.sid, d["uuid"], d["node"], d["gpu_index"], d["model"], d["replica"])
                                for d in self.snapshot["devices"]
                            ],
                        )
                    if close:
                        state, code = "queued", None
                        if self.clock_bad or not self.end:
                            state, code = "unavailable", "clock_uncertain"
                        elif self.scope == "unknown":
                            state, code = "unbound", "unbound"
                        elif not self.counts["opened"]:
                            state, code = "unavailable", "no_successful_stream"
                        elif self.end - self.start < metrics.STEP:
                            state, code = "unavailable", "too_short"
                        c.execute(
                            """UPDATE eval_resource_segments SET state=?,ended_at=?,end_reason=?,
                          request_counts_json=?,error_code=?,next_try_at=? WHERE segment_id=? AND state='recording'""",
                            (
                                state,
                                None if self.clock_bad else self.end,
                                reason,
                                dump(self.counts),
                                code,
                                time.time() + 2 * metrics.STEP,
                                self.sid,
                            ),
                        )
                    overlap(c, self.sid)
                    if self.energy_attempts is not None:
                        with optional_write(c, self.jid):
                            energy.eval_unit(c, self, close, reason)
                if close:
                    c.execute(
                        "UPDATE eval_resource_history SET open_segment_id=NULL WHERE job_id=?", (self.jid,)
                    )
        except Exception:
            log.error("Cannot persist resource window for %s", self.jid)

    async def finish(self, reason):
        if self.first_write:
            await asyncio.shield(self.first_write)
        await asyncio.to_thread(self.write, True, reason)


def improves(new, old):
    changed = False
    for node, info in old.items():
        if node not in new:
            return False
        for metric, old_points in info["masks"].items():
            points = new[node]["masks"][metric]
            if any(points.get(k, 0) & v != v for k, v in old_points.items()):
                return False
            changed |= points != old_points
        if any(v > info["errors"].get(k, 0) for k, v in new[node]["errors"].items()):
            return False
        changed |= info["errors"] != new[node]["errors"]
    return changed


def prepare(result):
    if not result or not any(any(item["masks"].values()) for item in result.values()):
        return None
    complete = all(
        not item["errors"]
        and all(v["complete_buckets"] == v["expected_buckets"] for v in item["coverage"].values())
        for item in result.values()
    )
    quality = {n: {k: d[k] for k in ("coverage", "errors", "tail_s", "masks")} for n, d in result.items()}
    summaries = {
        n: {k: d[k] for k in ("coverage", "errors", "tail_s", "stats", "width")} for n, d in result.items()
    }
    curves = {n: d["series"] for n, d in result.items()}
    return ("ready" if complete else "partial", quality, dump(quality), dump(summaries), dump(curves))


class Worker:
    def __init__(self, db):
        self.db = db

    def claim(self):
        now = time.time()
        with self.db._lock, self.db._connect() as c:
            c.execute("BEGIN IMMEDIATE")
            row = c.execute(
                """SELECT * FROM eval_resource_segments WHERE
                (state IN ('queued','retry_wait') AND next_try_at<=?) OR (state='collecting' AND lease_until<=?)
                ORDER BY next_try_at LIMIT 1""",
                (now, now),
            ).fetchone()
            if not row:
                return
            if row["attempts"] >= 3:
                c.execute(
                    """UPDATE eval_resource_segments SET state=CASE WHEN published_version IS NULL
                    THEN 'unavailable' ELSE 'partial' END,error_code='expired',lease_token=NULL WHERE segment_id=?""",
                    (row["segment_id"],),
                )
                return
            token = uuid.uuid4().hex
            c.execute(
                """UPDATE eval_resource_segments SET lease_token=?,lease_until=?,state='collecting',
                     attempts=attempts+1 WHERE segment_id=? AND generation=? AND state=?""",
                (token, now + 90, row["segment_id"], row["generation"], row["state"]),
            )
            return dict(row, lease_token=token, attempts=row["attempts"] + 1)

    def commit(self, row, prepared, error=None, renew=False):
        now = time.time()
        sid = row["segment_id"]
        with self.db._lock, self.db._connect() as c:
            if not c.execute(
                """UPDATE eval_resource_segments SET lease_until=? WHERE segment_id=?
                AND generation=? AND lease_token=? AND state='collecting' AND lease_until>?""",
                (now + 90, sid, row["generation"], row["lease_token"], now),
            ).rowcount:
                return False
            if renew:
                return True
            ver = row["published_version"]
            snap = json.loads(row["snapshot_json"])
            if prepared and ver:
                old = c.execute(
                    "SELECT quality_json FROM eval_resource_reports WHERE segment_id=? AND version=?",
                    (sid, ver),
                ).fetchone()
                if not improves(prepared[1], json.loads(old[0])):
                    prepared, error = None, "no_improvement"
            if prepared:
                state, _, quality, summary, curves = prepared
                ver = (ver or 0) + 1
                c.execute(
                    "INSERT INTO eval_resource_reports VALUES(?,?,?,?,?,?,?,?,?)",
                    (
                        sid,
                        ver,
                        snap["algorithm"],
                        now,
                        snap["source_id"],
                        snap["step_s"],
                        quality,
                        summary,
                        curves,
                    ),
                )
                c.execute(
                    "DELETE FROM eval_resource_reports WHERE segment_id=? AND version<?", (sid, ver - 1)
                )
                if state == "partial":
                    error = "missing_points"
            else:
                state = "partial" if ver else "unavailable"
                error = error or "no_samples"
            delay = 0
            if (
                state != "ready"
                and row["attempts"] < 3
                and error
                not in ("source_changed", "identity_conflict", "target_conflict", "clock_uncertain")
            ):
                state = "retry_wait"
                delay = (30, 120)[row["attempts"] - 1]
            c.execute(
                """UPDATE eval_resource_segments SET state=?,error_code=?,published_version=?,
                lease_token=NULL,lease_until=NULL,next_try_at=? WHERE segment_id=?""",
                (state, error, ver, now + delay, sid),
            )
            return True

    async def execute(self, row):
        snap = json.loads(row["snapshot_json"])
        if snap["source_id"] != self.db.resource_source or snap["algorithm"] != metrics.VERSION:
            return await asyncio.to_thread(self.commit, row, None, "source_changed")
        task = asyncio.create_task(metrics.collect(snap, row["started_at"], row["ended_at"]))
        try:
            while not (await asyncio.wait([task], timeout=30))[0]:
                if not await asyncio.to_thread(self.commit, row, None, renew=True):
                    return
            prepared = await asyncio.to_thread(prepare, task.result())
            await asyncio.to_thread(self.commit, row, prepared)
        except metrics.CollectionError as exc:
            await asyncio.to_thread(self.commit, row, None, str(exc))
        except Exception:
            log.error("Resource collection failed for %s", row["segment_id"])
            await asyncio.to_thread(self.commit, row, None, "collection_failed")
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    async def run(self):
        while True:
            try:
                row = await asyncio.to_thread(self.claim)
                if row:
                    await self.execute(row)
                    continue
            except Exception:
                log.error("GPU collector iteration failed")
            await asyncio.sleep(2)
