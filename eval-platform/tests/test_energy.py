"""Synthetic DCGM measurements and local-only evaluation/performance acceptance."""
import asyncio
import json
import time
import zlib

import httpx
import pytest
from fastapi.testclient import TestClient

from app import energy, energy_metrics as em, resource_metrics as metrics
from app.main import create_app
from test_eval_resources import BASE, CARDS, EID, EP, JOB, new_job, run
from test_perf import EID as PERF_ID, PLAN, Stream, start, finish


def points(watts=150):
    return [(t, (t // 30000 + 30) * 30000 * watts, watts) for t in range(-600000, 700001, 5000)]


def test_eight_cards_and_eligibility():
    result = em.measure({i: points() for i in range(8)}, 0, 600000, verified=True)
    assert result["quality"] == "valid"
    assert result["resolution_s"] == 30 and result["min_edges"] == 20
    assert result["energy_j"] == 720000 and result["energy_wh"] == 200
    assert result["power_peak_w"] == result["power_avg_w"] == 1200
    args = dict(complete=True, sharing="exclusive", scope="exclusive")
    ratios = em.ratios(result, 90000, 600, **args)["unit_ratio"]
    assert ratios == pytest.approx(
        dict(tokens_per_s=150, j_per_token=8, tokens_per_j=0.125, kwh_per_million=8 / 3.6)
    )
    for change in [dict(complete=False), dict(sharing="shared"), dict(scope="deployment")]:
        assert em.ratios(result, 90000, 600, **{**args, **change}) == {}
    assert not em.ratios(result, None, 600, **args)


def test_boundaries_and_synchronous_peak():
    edges = [(0, 4000, 100, 200), (4000, 10000, 200, 100)]
    assert em.integrate([edges], 2000, 7000) == (5000, [875], 200)
    assert em.integrate([edges, [(0, 4000, 200, 100), (4000, 10000, 100, 200)]], 0, 10000)[2] == 300
    c, _ = em.edges(points(100), 5000, 30000, set())
    assert sum(em.integrate([c], l, r)[1][0] for l, r in [(0, 10001), (10001, 30000)]) == pytest.approx(
        3000
    )
    assert em.measure({"a": points()}, 0, 15000)["observed_energy_j"] is None
    short = em.measure({"a": points()}, 0, 81620)
    assert short["quality"] == "estimated" and short["energy_j"] == pytest.approx(12243)
    assert not em.ratios(short, 100, 81.62, complete=True, sharing="exclusive", scope="exclusive")


def test_shared_interval_and_no_extrapolation():
    full = [(t, None, p) for t, _, p in points(100)]
    broken = [(t, None, None if 40000 < t < 60000 else p) for t, _, p in full]
    r = em.measure({i: full if i else broken for i in range(8)}, 0, 100000)
    assert r["quality"] == "partial" and r["coverage_card"] == 0.975 and r["coverage_all"] == 0.8
    assert r["observed_energy_j"] == 64000 and r["energy_j"] is None
    assert em.measure({"a": full, "b": []}, 0, 100000)["observed_energy_j"] is None


def test_reset_and_failed_scrape():
    f = points()
    r = em.measure({"a": [(t, c if t < 300000 else c - 150000000, p) for t, c, p in f]}, 0, 600000)
    assert r["quality"] == "estimated" and r["method"] == "power_integral"
    assert "counter_reset" in r["reasons"] and r["energy_j"] == 90000
    broken = [(t, None, None) if t == 315000 else (t, c, p) for t, c, p in f]
    r = em.measure({"a": broken}, 0, 600000)
    assert r["counter_ms"] < 600000 and r["power_ms"] == 590000 and r["energy_j"] is None


def matrix(left, right):
    labels = dict(node="lab01", job="gpu-exporter", instance="local")
    times = range((left + 4999) // 5000 * 5000, right, 5000)
    rows = [dict(metric=dict(labels, __name__="up"), values=[[t / 1000, "1"] for t in times])]
    for card in CARDS:
        for field in em.FIELDS:
            data = [[t / 1000, str(t // 30000 * 4500000 if field == em.COUNTER else 150)] for t in times]
            rows.append(
                dict(
                    metric=dict(
                        labels,
                        __name__=field,
                        gpu=str(card["gpu_index"]),
                        UUID=card["uuid"],
                        modelName="P40",
                    ),
                    values=data,
                )
            )
    return rows


def test_bad_samples_and_identity():
    rows = matrix(0, 60000)
    rows[0]["values"][1][1] = "0"
    rows[1]["values"][2][1] = "9223372036854775794"
    rows[2]["values"][2][1] = "NaN"
    assert em.normalize(CARDS, rows)["GPU-a"][1:3] == [(5000, None, None), (10000, None, None)]
    with pytest.raises(metrics.CollectionError, match="sample_conflict"):
        em.normalize(CARDS, rows + rows)
    rows[2]["metric"]["gpu"] = "3"
    with pytest.raises(metrics.CollectionError, match="identity_conflict"):
        em.normalize(CARDS, rows)


@pytest.fixture
def enabled(tmp_path, monkeypatch):
    monkeypatch.setenv("HETERO_ENERGY_ENABLED", "1")
    monkeypatch.setenv("HETERO_EVAL_RESOURCES_ENABLED", "1")
    app = create_app(tmp_path / "eval.db")
    db = app.state.db
    db.upsert_endpoint(EP)
    c = TestClient(app)

    async def inventory(groups):
        return CARDS

    monkeypatch.setattr(metrics, "inventory", inventory)
    cfg = c.get(BASE).json()
    res = c.put(
        BASE,
        json=dict(
            revision=0,
            enabled=True,
            endpoint_updated_at=cfg["endpoint_updated_at"],
            groups=[dict(node="lab01", replica="r1", uuids=["GPU-a", "GPU-b"])],
        ),
    )
    assert res.status_code == 200
    return app, c


def test_offline_publish_overlap_and_cleanup(enabled, monkeypatch):
    app, c = enabled
    db = app.state.db
    jid = new_job(app, c)
    path = "/api/energy/jobs/eval/" + jid
    assert c.get(path).json()["state"] == "not_recorded"
    snap = energy.freeze_perf(db, db.get_endpoint(EID))
    with db._connect() as conn:
        energy.seal(conn, jid, "e1", 900, 1500, snap, dict(complete=True, output_tokens=90000), False)

    async def query(expr, at=None):
        assert expr == "time()"
        return [time.time(), str(time.time())]

    async def window(node, left, right, fields):
        assert node == "lab01" and fields == em.FIELDS and right - left <= 900000
        return matrix(left, right)

    monkeypatch.setattr(metrics, "query", query)
    monkeypatch.setattr(metrics, "window", window)
    assert run(energy.process(db.db_path, db.resource_source))
    assert not run(energy.process(db.db_path, db.resource_source))
    perf = app.state.perf
    energy.seal(perf.sql, "p", "a", 1500, 1520, snap, {}, False)
    unit = c.get(path).json()["units"][0]
    assert unit["sharing"] == "unknown" and unit["unit_ratio"] is None
    assert unit["measurement"]["energy_j"] == 180000
    assert unit["measurement"]["quality"] == "estimated"
    with db._connect() as conn:
        raw = conn.execute("SELECT samples FROM energy_units").fetchone()[0]
        assert len(json.loads(zlib.decompress(raw))["GPU-a"]) > 240
    energy.seal(perf.sql, "p", "b", 1480, 1500, snap, {}, False)
    unit = c.get(path).json()["units"][0]
    assert unit["sharing"] == "shared" and unit["overlaps"][0]["duration_ms"] == 20000
    assert "50.0000 Wh" in c.get(f"{JOB}/{jid}/report").text
    db.update_job_status(jid, "completed", finished_at=1500)
    assert db.delete_job(jid)
    assert c.get(path).status_code == 404
    assert not energy.read(db.energy_paths, "eval", jid)["units"]


def test_eval_retry_does_not_duplicate_tokens(enabled, monkeypatch):
    app, c = enabled
    jid = new_job(app, c)

    async def send(request):
        await asyncio.sleep(0.035)
        if b"stream_options" in request.content:
            return httpx.Response(400, text="stream_options")
        return httpx.Response(200, stream=Stream())

    original = httpx.AsyncClient
    monkeypatch.setattr(
        httpx, "AsyncClient", lambda **kw: original(transport=httpx.MockTransport(send), **kw)
    )

    async def exercise():
        runner = app.state.runner
        runner.start_job_background(jid)
        await runner._active_tasks[jid]

    run(exercise())
    r = c.get("/api/energy/jobs/eval/" + jid).json()["units"][0]
    assert r["state"] == "queued"
    ledger = r["requests"]
    assert (ledger["sent"], ledger["success"], ledger["output_tokens"]) == (2, 1, 4)
    assert "attempts" not in ledger and "abc" not in json.dumps(ledger)


def test_perf_excludes_warmup_and_preserves_snapshot(enabled):
    app, c = enabled
    perf = app.state.perf
    perf.transport = httpx.MockTransport(lambda req: httpx.Response(200, stream=Stream()))
    c.post(
        "/api/endpoints",
        json=dict(
            id=PERF_ID,
            name="local",
            base_url="http://example.invalid/v1",
            model_name="test",
            runtime_api_key="DO_NOT_EXPORT",
        ),
    )
    with TestClient(app) as live:
        url = start(
            live, dict(PLAN, levels=[1], rounds=1, stage=dict(count=5, warmup_count=2, cooldown_s=0))
        )
        assert finish(live, url)["job"]["state"] == "completed"
    jid = url.split("/")[-1]
    response = c.get("/api/energy/jobs/perf/" + jid)
    assert "DO_NOT_EXPORT" not in response.text
    unit = response.json()["units"][0]
    assert unit["state"] == "unbound"
    assert unit["requests"]["sent"] == 5 and unit["requests"]["output_tokens"] == 20
    rows = [x for x in perf.rows("requests", jid) if not x["warm"]]
    assert unit["window"] == dict(a_ms=metrics.ms(rows[0]["utc"]), b_ms=metrics.ms(rows[-1]["end_utc"]))
    assert "GPU 候选设备" in c.get(url + "/report.html").text
    assert c.delete(url, params={"confirm": jid}).status_code == 200
    assert not perf.sql.execute("SELECT 1 FROM energy_units").fetchone()
