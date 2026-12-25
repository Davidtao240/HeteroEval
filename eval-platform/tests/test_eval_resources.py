import asyncio

import httpx
import pytest
from fastapi.testclient import TestClient

from app import resource_metrics as m
from app.main import create_app
from app.resource_store import Trace, Worker, prepare, binding
from app.resources import read

EID = "demo-test"
BASE = "/api/endpoints/" + EID + "/resource-binding"
JOB = "/api/eval/jobs"
EP = dict(
    id=EID,
    name="Demo",
    base_url="http://127.0.0.1:9998/v1",
    model_name="test",
    hardware_tag="P40",
    precision="Q4",
    via_gateway=False,
)
CARDS = [
    dict(uuid="GPU-" + uid, node="lab01", gpu_index=i, model="P40", replica="r1")
    for i, uid in enumerate("ab")
]


def run(coro):
    return asyncio.get_event_loop().run_until_complete(coro)


def frame(a=100, b=200, used=(10, 5), temp=(45, 47)):
    f = {("", "up"): (1, None, None)}
    for i, d in enumerate(CARDS):
        for name, v in dict(
            util=0, power=(a, b)[i], temperature=temp[i], used=used[i] * 1024, free=(24 - used[i]) * 1024
        ).items():
            if v is not None:
                f[d["uuid"], name] = (v, "P40", str(i))
    return f


def fixture_report(missing=False):
    stats = m.Statistics(CARDS, 100, 115)
    stats.consume(
        {
            100000: frame(),
            105000: frame(150, 150, (6, 12)),
            110000: frame(120, None if missing else 180, (8, 9)),
        }
    )
    return {"lab01": stats.finish()}


@pytest.fixture
def app(tmp_path, monkeypatch):
    monkeypatch.setenv("HETERO_EVAL_RESOURCES_ENABLED", "1")

    async def inventory(groups):
        return CARDS

    monkeypatch.setattr(m, "inventory", inventory)
    a = create_app(tmp_path / "resources.db")
    a.state.db.upsert_endpoint(EP)
    return a


@pytest.fixture
def client(app):
    c = TestClient(app)
    cfg = c.get(BASE).json()
    r = c.put(
        BASE,
        json=dict(
            revision=0,
            enabled=True,
            endpoint_updated_at=cfg["endpoint_updated_at"],
            groups=[dict(node="lab01", replica="r1", uuids=["GPU-a", "GPU-b"])],
        ),
    )
    assert r.status_code == 200
    return c


def new_job(app, c):
    runner = app.state.runner
    old = runner.start_job_background
    runner.start_job_background = lambda _: None
    try:
        result = c.post(JOB, json=dict(name="demo", endpoint_id=EID, sample_limit=1))
        assert result.status_code == 200, result.text
        return result.json()["job"]["job_id"]
    finally:
        runner.start_job_background = old


def segment(db, jid, t=100, duration=15, close=True):
    ep = db.get_endpoint(EID)
    with db._connect() as conn:
        tr = Trace(db, db.get_job(jid), ep, binding(conn, ep))
    db.update_job_status(jid, "running", started_at=t, trace=tr)
    tr.start, tr.end = t, t + duration
    tr.counts.update(attempted=1, opened=1, completed=1)
    tr.write(close, "completed")
    if close:
        db.update_job_status(jid, "completed", finished_at=tr.end)
    return tr.sid


def take(db):
    with db._connect() as c:
        c.execute("UPDATE eval_resource_segments SET next_try_at=0 WHERE state IN ('queued','retry_wait')")
    return Worker(db).claim()


def test_sample_stats():
    d = fixture_report(True)["lab01"]
    s = m.summary(d["stats"][""])
    assert s["power_avg_w"] == s["power_peak_w"] == 300
    assert s["used_peak_gib"] == 18
    assert s["util_avg_pct"] == 0
    assert s["temp_max_c"] == 47
    c = d["coverage"]["power"]
    assert (c["valid_points"], c["expected_points"], c["complete_buckets"], c["expected_buckets"]) == (
        5,
        6,
        2,
        3,
    )


def test_jitter_and_gaps():
    stats = m.Statistics(CARDS, 0, 10.1)
    stats.consume(
        {10: frame(300, 300), 4999: frame(100, 100), 5010: frame(None, 100), 5020: frame(100, None)}
    )
    d = stats.finish()
    assert d["tail_s"] == 0.1
    assert d["coverage"]["power"]["complete_buckets"] == 1
    assert d["coverage"]["power"]["expected_buckets"] == 2
    assert d["stats"][""]["power"]["count"] == 2
    assert m.summary(d["stats"][""])["power_avg_w"] == 400
    assert m.summary(d["stats"][""])["power_peak_w"] == 600


def test_raw_boundary():
    rows = [
        {"metric": {"instance": "a", "__name__": "up"}, "values": [[1.0, "1"], [1.005, "1"], [1.010, "0"]]}
    ]
    assert list(m.samples(rows, 1000, 1005)) == [1000]
    assert list(m.samples(rows, 1005, 1010)) == [1005]
    assert m.ms(1.00001) == 1001
    assert not m.valid("temperature", 2 ** 63)
    assert not m.valid("power", float("nan"))


def test_binding_conflicts(app, client):
    cfg = client.get(BASE).json()
    args = dict(revision=1, enabled=True, endpoint_updated_at=cfg["endpoint_updated_at"])
    assert (
        client.put(
            BASE, json=dict(args, groups=[dict(node="lab01", replica="r", uuids=["GPU-a"] * 2)])
        ).status_code
        == 422
    )
    app.state.db.upsert_endpoint(dict(EP, notes="changed"))
    assert client.get(BASE).json()["enabled"]
    assert client.put(BASE, json=dict(args, enabled=False)).status_code == 409
    app.state.db.upsert_endpoint(dict(EP, model_name="new"))
    assert not client.get(BASE).json()["enabled"]


def test_publish_retry_lease_and_revision(app, client):
    db = app.state.db
    jid = new_job(app, client)
    url = JOB + "/" + jid + "/resources"
    assert client.get(url).json()["state"] == "not_recorded"
    sid = segment(db, jid)
    old = take(db)
    with db._connect() as c:
        c.execute("UPDATE eval_resource_segments SET lease_until=0")
    row = take(db)
    worker = Worker(db)
    assert not worker.commit(old, prepare(fixture_report()))
    worker.commit(row, prepare(fixture_report(True)))
    worker.commit(take(db), None, "no_samples")
    before = client.get(url).json()
    assert before["quality"] == "partial" and before["can_retry"]
    for _ in range(2):
        assert client.post(url + "/retry", json=dict(segment_id=sid)).json()["generation"] == 2
    worker.commit(take(db), prepare(fixture_report()))
    data = client.get(url).json()
    assert data["quality"] == "complete"
    assert data["groups"][0]["summary"]["power_peak_w"] == 300
    report = JOB + "/" + jid + "/report"
    assert client.get(report, params={"resource_revision": before["resource_revision"]}).status_code == 409
    assert data["resource_revision"] in client.get(report).text
    args = dict(segment_id=sid, node="lab01", metric="power")
    assert client.get(url + "/series", params=args).json()["points"][0]["mean"] == 300
    assert client.get(url + "/series", params=dict(args, uuid="GPU-c")).status_code == 422
    assert db.delete_job(jid)
    with db._connect() as c:
        assert c.execute("SELECT count(*) FROM eval_resource_reports").fetchone()[0] == 0


def test_resume_overlap_and_recovery(app, client):
    db = app.state.db
    a, b = new_job(app, client), new_job(app, client)
    segment(db, a, 100, 30)
    segment(db, b, 130, 10)
    assert read(db, a)["groups"][0]["sharing"] == "unknown"
    segment(db, a, 190, 20)
    segment(db, b, 200, 30)
    data = read(db, a)
    assert data["active_seconds"] == 50 and data["elapsed_seconds"] == 110
    assert "overlap" in data["warnings"] and "overlap" in read(db, b)["warnings"]
    segment(db, a, 250, 10, False)
    db2 = create_app(db.db_path).state.db
    assert read(db2, a)["segments"][-1]["state"] == "interrupted"
    assert "history_gap" in read(db2, a)["warnings"]


@pytest.mark.parametrize("mode", ["retry", "denied", "pause"])
def test_stream_boundaries(app, client, monkeypatch, mode):
    jid = new_job(app, client)
    runner = app.state.runner

    async def exercise():
        entered = asyncio.Event()
        calls = []

        async def send(request):
            # Windows wall time can advance in 15.6 ms increments.
            await asyncio.sleep(0.06)
            entered.set()
            calls.append(1)
            if mode == "pause":
                await asyncio.sleep(20)
            if mode == "denied":
                return httpx.Response(401)
            if len(calls) == 1:
                return httpx.Response(400, text="stream_options")
            return httpx.Response(
                200, text='data: {"choices":[{"delta":{"content":"1464"}}]}\n\ndata: [DONE]\n\n'
            )

        original = httpx.AsyncClient
        monkeypatch.setattr(
            httpx, "AsyncClient", lambda **kw: original(transport=httpx.MockTransport(send), **kw)
        )
        runner.start_job_background(jid)
        await asyncio.wait_for(entered.wait(), 2)
        if mode == "pause":
            await runner.pause_job(jid)
        else:
            await runner._active_tasks[jid]

    run(exercise())
    data = read(app.state.db, jid)
    assert len(data["segments"]) == 1
    s = data["segments"][0]
    assert s["end"] >= s["start"]
    if mode == "retry":
        assert s["counts"] == dict(attempted=2, opened=1, completed=1)
        assert s["error"] == "too_short"
    if mode == "denied":
        assert s["error"] == "no_successful_stream"
    if mode == "pause":
        assert s["end_reason"] == "cancelled"


def test_failed_collection_does_not_change_scores(app, client, monkeypatch):
    db = app.state.db
    jid = new_job(app, client)
    segment(db, jid)
    before = db.get_job(jid)

    async def offline(*args):
        raise m.CollectionError("monitor_unavailable")

    monkeypatch.setattr(m, "collect", offline)
    for _ in range(3):
        run(Worker(db).execute(take(db)))
    assert db.get_job(jid) == before
    assert read(db, jid)["state"] == "unavailable"
    assert read(db, jid)["can_retry"]


def test_disabled_history(app, client):
    db = app.state.db
    jid = new_job(app, client)
    segment(db, jid)
    db.update_job_status(jid, "running", started_at=130)
    assert "history_gap" in read(db, jid)["warnings"]


def test_source_change(app, client):
    db = app.state.db
    jid = new_job(app, client)
    segment(db, jid)
    db.resource_source = "other"
    run(Worker(db).execute(take(db)))
    assert read(db, jid)["segments"][0]["error"] == "source_changed"


def test_coverage_cannot_shift_missing_samples():
    from app.resource_store import improves

    old = prepare(fixture_report(True))[1]
    new = prepare(fixture_report(True))[1]
    new["lab01"]["masks"]["power"]["10000"] = 2
    assert not improves(new, old)


def test_constant_power_and_card_identity():
    devices = [dict(uuid=str(i), model="P40") for i in range(8)]
    stats = m.Statistics(devices, 0, 3600)
    points = {("", "up"): (1, None, None)}
    points.update({(str(i), "power"): (50, "P40", str(7 - i)) for i in range(8)})
    stats.consume({i * 5000: points for i in range(720)})
    result = stats.finish()
    assert m.summary(result["stats"][""])["power_avg_w"] == 400
    assert len(result["series"][":power"]) <= 600
    points["0", "power"] = (50, "Unknown", "1")
    with pytest.raises(m.CollectionError):
        stats.consume({0: points})


def test_raw_query_preserves_fractional_edges(monkeypatch):
    calls = []

    async def capture(expr, at):
        calls.append((expr, at))
        return []

    monkeypatch.setattr(m, "query", capture)
    run(m.window("lab01", 1001, 6001))
    run(m.window("lab01", 6001, 8002))
    assert [(expr.split("}")[1], at) for expr, at in calls] == [("[5000ms]", 6000), ("[2001ms]", 8001)]


def test_inventory_needs_latest_scrape(monkeypatch):
    from app.resources import Group

    async def only_old_card(node, left, right):
        return [
            {"metric": {"__name__": "up", "instance": "local"}, "values": [[(right - 1) / 1000, "1"]]},
            {
                "metric": {
                    "__name__": "DCGM_FI_DEV_GPU_UTIL",
                    "instance": "local",
                    "UUID": "GPU-a",
                    "modelName": "P40",
                    "gpu": "0",
                },
                "values": [[(right - 5001) / 1000, "0"]],
            },
        ]

    monkeypatch.setattr(m, "window", only_old_card)
    with pytest.raises(ValueError):
        run(m.inventory([Group(node="lab01", replica="r1", uuids=["GPU-a"])]))


def test_report_survives_telemetry_failure(app, client, monkeypatch):
    from app import resources

    jid = new_job(app, client)
    url = JOB + "/" + jid + "/report"
    original = client.get(url).text
    assert "硬件资源分析" not in original

    def broken(*args):
        raise ValueError("broken telemetry")

    monkeypatch.setattr(resources, "read", broken)
    response = client.get(url)
    assert response.status_code == 200 and response.text.startswith(original)
    assert "硬件数据暂不可用" in response.text


def test_unknown_route_records_time_only(app, client):
    cfg = client.get(BASE).json()
    assert (
        client.put(
            BASE,
            json=dict(
                revision=1,
                enabled=True,
                route_mode="dynamic",
                endpoint_updated_at=cfg["endpoint_updated_at"],
            ),
        ).status_code
        == 200
    )
    jid = new_job(app, client)
    segment(app.state.db, jid)
    report = read(app.state.db, jid)
    assert report["state"] == "unbound" and not report["groups"] and report["active_seconds"] == 15


def test_late_commit_cannot_restore_deleted_job(app, client):
    db = app.state.db
    jid = new_job(app, client)
    segment(db, jid)
    row = take(db)
    assert db.delete_job(jid)
    assert not Worker(db).commit(row, prepare(fixture_report()))
    assert client.get(JOB + "/" + jid + "/resources").status_code == 404


def test_rebind_never_rewrites_history(app, client):
    db = app.state.db
    jid = new_job(app, client)
    segment(db, jid)
    db.upsert_endpoint(dict(EP, model_name="changed"))
    segment(db, jid, 120)
    report = read(db, jid)
    assert [s["snapshot"]["model"] for s in report["segments"]] == ["test", "changed"]
    assert report["segments"][1]["scope"] == "unknown"
    assert "model_changed" in report["warnings"]


def test_delete_endpoint_keeps_history_and_clears_local_secrets(app, client):
    db, runner = app.state.db, app.state.runner
    jid = new_job(app, client)
    segment(db, jid)
    snapshot = read(db, jid)["segments"][0]["snapshot"]
    ep = db.upsert_endpoint(EP, api_key_to_save="saved")
    runner.set_runtime_api_key(EID, "temporary")
    url = f"/api/endpoints/{EID}"
    assert client.delete(url, params={"updated_at": 0}).status_code == 409
    assert db.has_saved_api_key(EID)
    assert client.delete(url, params={"updated_at": ep["updated_at"]}).status_code == 200
    assert client.delete(url).status_code == 404
    assert db.get_endpoint(EID) is None
    assert db.get_job(jid)["status"] == "completed"
    assert read(db, jid)["segments"][0]["snapshot"] == snapshot
    assert client.get(f"{JOB}/{jid}/report").status_code == 200
    recreated = db.upsert_endpoint(EP)
    assert not runner.endpoint_key_status(recreated)["has_key"]
    assert client.get(BASE).json()["revision"] == 0


def test_delete_endpoint_guards_live_work_and_paused_resume(app, client):
    db = app.state.db
    jid = new_job(app, client)
    url = f"/api/endpoints/{EID}"
    assert client.delete(url).status_code == 409
    db.update_job_status(jid, "running")
    assert client.delete(url).status_code == 409
    db.update_job_status(jid, "paused")
    db.create_judge_run(dict(judge_id="judge", job_a_id=jid, job_b_id=jid,
                             judge_endpoint_id=EID, judge_model="test"))
    assert client.delete(url).status_code == 409
    db.update_judge_status("judge", "completed")
    perf = app.state.perf
    perf.sql.execute("INSERT INTO perf_leases VALUES (?, 'test', 1)", (perf.group(EID),))
    assert client.delete(url).status_code == 409
    perf.sql.execute("DELETE FROM perf_leases WHERE id='test'")
    assert client.delete(url).status_code == 200
    assert client.post(f"{JOB}/{jid}/resume").status_code == 409
    assert db.get_job(jid)["status"] == "paused"
    assert db.get_judge_run("judge")["status"] == "completed"


def test_deleted_defaults_stay_deleted_on_restart(app, client):
    endpoints = client.get("/api/endpoints").json()["endpoints"]
    assert len(endpoints) > 1
    for ep in endpoints:
        assert client.delete("/api/endpoints/" + ep["id"]).status_code == 200
    assert create_app(app.state.db.db_path).state.db.list_endpoints() == []
