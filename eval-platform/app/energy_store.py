"""SQLite delivery, immutable input revisions, history and retention."""
import asyncio, json, os, sqlite3, time, uuid, zlib, hashlib
from contextlib import closing, contextmanager
from .energy_policy import digest

DDL = """
CREATE TABLE IF NOT EXISTS energy_schema(version INTEGER PRIMARY KEY);
INSERT OR IGNORE INTO energy_schema VALUES(2);
CREATE TABLE IF NOT EXISTS energy_reports(
 uid TEXT REFERENCES energy_units(uid) ON DELETE CASCADE, rev INTEGER, signature TEXT, created REAL,
 result TEXT, samples BLOB, PRIMARY KEY(uid,rev), UNIQUE(uid,signature));
CREATE TABLE IF NOT EXISTS energy_events(
 seq INTEGER PRIMARY KEY,uid TEXT REFERENCES energy_units(uid) ON DELETE CASCADE,
 at REAL, event TEXT, code TEXT, duration REAL);
CREATE TABLE IF NOT EXISTS energy_history(
 jid TEXT, revision TEXT, payload TEXT, PRIMARY KEY(jid,revision));
CREATE TABLE IF NOT EXISTS energy_actions(
 key TEXT PRIMARY KEY,uid TEXT REFERENCES energy_units(uid) ON DELETE CASCADE, signature TEXT, answer TEXT);
CREATE TABLE IF NOT EXISTS energy_settings(kind TEXT,name TEXT,version INTEGER,data TEXT,
 PRIMARY KEY(kind,name,version));
CREATE TABLE IF NOT EXISTS energy_cache(key TEXT PRIMARY KEY, created REAL,data BLOB);
CREATE TRIGGER IF NOT EXISTS energy_history_cleanup AFTER DELETE ON energy_units
 BEGIN DELETE FROM energy_history WHERE jid=OLD.jid;
 DELETE FROM energy_reports WHERE uid=OLD.uid;
 DELETE FROM energy_events WHERE uid=OLD.uid;
 DELETE FROM energy_actions WHERE uid=OLD.uid; END;
"""
COLS = dict(
    generation="INTEGER DEFAULT 1",
    lease="TEXT",
    until_ts="REAL",
    active="INTEGER DEFAULT 0",
    evidence="TEXT",
    error="TEXT",
    last_duration="REAL",
    anchor="TEXT",
)


def migrate(c, kind):
    c.executescript(DDL)
    with c:
        cols = {r[1] for r in c.execute("PRAGMA table_info(energy_units)")}
        for name, typ in COLS.items():
            if name not in cols:
                c.execute(f"ALTER TABLE energy_units ADD COLUMN {name} {typ}")
        if kind == "eval":
            c.execute(
                """CREATE TRIGGER IF NOT EXISTS energy_segment_cleanup AFTER DELETE ON eval_resource_segments
             BEGIN DELETE FROM energy_units WHERE uid=OLD.segment_id; END"""
            )
        c.execute("CREATE INDEX IF NOT EXISTS energy_window ON energy_units(a,b)")


def connect(path):
    c = sqlite3.connect(path, timeout=2, isolation_level=None)
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA foreign_keys=ON")
    return c


@contextmanager
def transaction(path):
    with closing(connect(path)) as c, c:
        c.execute("BEGIN IMMEDIATE")
        yield c


def event(c, uid, action, code="", duration=None):
    c.execute(
        "INSERT INTO energy_events(uid,at,event,code,duration) VALUES(?,?,?,?,?)",
        (uid, time.time(), action, code, duration),
    )


def budget():
    return int(os.getenv("HETERO_ENERGY_MAX_BYTES", 2 * 1024 ** 3))


def used(c):
    return sum(
        c.execute("SELECT coalesce(sum(length(samples)),0) FROM " + table).fetchone()[0]
        for table in ("energy_units", "energy_reports")
    )


def expire(c):
    cutoff = time.time() - 30 * 86400
    c.execute("UPDATE energy_reports SET samples=NULL WHERE samples IS NOT NULL AND created<?", (cutoff,))
    c.execute(
        """UPDATE energy_units SET samples=NULL WHERE samples IS NOT NULL AND
        (uid,active) IN (SELECT uid,rev FROM energy_reports WHERE created<?)""",
        (cutoff,),
    )


def claim(path):
    now = time.time()
    with transaction(path) as c:
        item = c.execute(
            """SELECT uid,jid,a,b,snapshot,tries,generation,active,state,anchor FROM energy_units
         WHERE (state='queued' AND due<=?) OR (state='collecting' AND until_ts<=?)
         ORDER BY due LIMIT 1""",
            (now, now),
        ).fetchone()
        if not item:
            return None
        token = uuid.uuid4().hex
        c.execute(
            "UPDATE energy_units SET state='collecting',lease=?,until_ts=? WHERE uid=?",
            (token, now + 90, item["uid"]),
        )
        event(c, item["uid"], "recovered" if item["state"] == "collecting" else "claimed")
        return dict(item, lease=token, started=now)


async def renew(path, row):
    while True:
        await asyncio.sleep(30)
        with closing(connect(path)) as c:
            now = time.time()
            if not c.execute(
                "UPDATE energy_units SET until_ts=? WHERE uid=? AND lease=? AND until_ts>?",
                (now + 90, row["uid"], row["lease"], now),
            ).rowcount:
                return


def rank(m):
    return ({"valid": 3, "estimated": 2, "partial": 1}.get(m.get("quality"), 0), m.get("coverage_all", 0))


def publish(path, row, result=None, blob=None, code=None):
    uid = row["uid"]
    now = time.time()
    duration = now - row["started"]
    signature = digest(
        [
            row["snapshot"],
            row["a"],
            row["b"],
            hashlib.sha256(blob or b"").hexdigest(),
            {k: v for k, v in (result or {}).items() if k not in ("clock", "query_count")},
        ]
    )
    encoded = json.dumps(result, allow_nan=False)
    with transaction(path) as c:
        now = time.time()
        write_start = time.perf_counter()
        current = c.execute(
            """SELECT result,active FROM energy_units WHERE uid=? AND state='collecting'
        AND generation=? AND lease=? AND until_ts>? AND active=? AND snapshot=?""",
            (uid, row["generation"], row["lease"], now, row["active"], row["snapshot"]),
        ).fetchone()
        if not current:
            return False
        old = json.loads(current["result"] or "{}")
        rev = current["active"]
        tries = row["tries"]
        state = "published"
        due = None
        if not code:
            existing = c.execute(
                "SELECT rev FROM energy_reports WHERE uid=? AND signature=?", (uid, signature)
            ).fetchone()
            if rev and rank(result) < rank(old):
                code = "quality_regression"
            elif existing:
                if existing[0] != rev:
                    code = "older_input"
            elif used(c) + 2 * len(blob) > budget():
                code = "storage_limit"
            else:
                rev += 1
                c.execute(
                    "INSERT INTO energy_reports VALUES(?,?,?,?,?,?)",
                    (uid, rev, signature, now, encoded, blob),
                )
                c.execute(
                    "UPDATE energy_units SET result=?,samples=?,active=? WHERE uid=?",
                    (encoded, blob, rev, uid),
                )
        if code:
            if code == "waiting_for_tail":
                state, due = "queued", now + 30
            elif (
                code
                in (
                    "monitor_unavailable",
                    "clock_uncertain",
                    "invalid_response",
                    "collection_failed",
                    "tail_incomplete",
                )
                and tries < 3
            ):
                state, due = "queued", now + (15, 60, 180)[tries]
                tries += 1
            elif not rev:
                state = "unavailable"
                c.execute(
                    "UPDATE energy_units SET result=? WHERE uid=?",
                    (json.dumps(dict(quality="unavailable", reasons=[code])), uid),
                )
        c.execute(
            """UPDATE energy_units SET state=?,due=?,tries=?,lease=NULL,until_ts=NULL,
              last_duration=?,error=? WHERE uid=?""",
            (state, due, tries, duration, code, uid),
        )
        event(c, uid, state, code, duration)
        event(c, uid, "write", duration=time.perf_counter() - write_start)
    return True


def load_frames(path, uid, rev):
    with closing(connect(path)) as c:
        row = c.execute("SELECT samples FROM energy_reports WHERE uid=? AND rev=?", (uid, rev)).fetchone()
        if not row and rev == 0:
            row = c.execute("SELECT samples FROM energy_units WHERE uid=? AND active=0", (uid,)).fetchone()
    return json.loads(zlib.decompress(row[0])) if row and row[0] else None


def requests(c, kind, row, ledger):
    if kind == "eval":
        return ledger.get("attempts", [])
    return [
        dict(r, e2e=r.get("latency"))
        for (data,) in c.execute(
            "SELECT data FROM perf_requests WHERE id=? AND attempt=? ORDER BY rowid",
            (row["jid"], row["uid"]),
        )
        if not (r := json.loads(data)).get("warm")
    ]


def operations(path):
    with closing(connect(path)) as c:
        rows = c.execute("SELECT state,due,tries,error,last_duration,result FROM energy_units")
        states, errors, qualities = {}, {}, {}
        queries = oldest = 0
        durations = []
        warn = []
        for r in rows:
            state = r["state"]
            states[state] = states.get(state, 0) + 1
            m = json.loads(r["result"] or "{}")
            queries += m.get("query_count", 0)
            if m:
                k = m["quality"]
                qualities[k] = qualities.get(k, 0) + 1
            if state == "queued":
                oldest = max(oldest, time.time() - r["due"])
            if r["last_duration"] is not None:
                durations.append(r["last_duration"])
            if r["error"]:
                k = r["error"]
                errors[k] = errors.get(k, 0) + 1
                if r["tries"] >= 3 or k == "storage_limit":
                    warn.append(k)
        size = used(c)
        if size >= 0.8 * budget():
            warn.append("storage_high")
        return dict(
            states=states,
            queue=states.get("queued", 0),
            oldest_s=oldest,
            errors=errors,
            quality=qualities,
            warnings=sorted(set(warn)),
            storage_bytes=size,
            budget_bytes=budget(),
            queries=queries,
            recovered=c.execute("SELECT count(*) FROM energy_events WHERE event='recovered'").fetchone()[0],
            write_ms=c.execute(
                "SELECT 1000*avg(duration) FROM energy_events WHERE event='write'"
            ).fetchone()[0],
            storage_growth_24h=c.execute(
                "SELECT coalesce(sum(length(samples)),0) FROM energy_reports WHERE created>?",
                (time.time() - 86400,),
            ).fetchone()[0],
            last_duration_s=durations[-1] if durations else None,
        )
