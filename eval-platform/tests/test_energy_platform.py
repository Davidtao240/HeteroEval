"""Acceptance checks with synthetic board samples and no live model traffic."""
import copy, io, json, time, zipfile, zlib
import pytest
from app import energy as e, energy_store as st, energy_policy as ep, energy_cost as cost
from app.energy_export import replay
from app.energy_series import curves, thin
from test_energy import enabled, points, matrix
from test_eval_resources import run, new_job, EID, CARDS

REQ = dict(ttft_ms=100, tpot_ms=50, e2e_ms=1000)
STAGE = dict(success_rate_min=0.99, accuracy_min=0.8, throughput_min=1, p95_ttft_ms=110)
POLICY = dict(slo=dict(request=REQ, stage=STAGE))
A = 900000
B = 1500000


def fixture_rows():
    return [
        dict(status="ok", ttft=80, tpot=30, e2e=500, tokens=30, input_tokens=50, passed=True)
        for _ in range(100)
    ]


def test_slo_and_failure_denominators():
    rows = fixture_rows()
    rows[-1] = dict(status="cancelled")
    for r in rows[:9]:
        r["ttft"] = 105
    stats = ep.score(rows, POLICY, 600)
    assert stats["goodput"] == 0.15 and stats["success_rate"] == 0.99 and stats["ttft"]["p95"] == 105
    rows[0]["tpot"] = None
    assert ep.score(rows, POLICY, 600)["good"] is None
    for r in rows:
        r.update(tpot=20, finish="length")
    assert ep.score(rows, POLICY, 600)["goodput"] == 0
    assert ep.score(rows, {}, 600)["goodput"] is None


def observation():
    frames = {d["uuid"]: [[t + A, c, p] for t, c, p in points()] for d in CARDS}
    m = e.em.measure(frames, A, B, verified=True)
    return m, zlib.compress(json.dumps(frames).encode())


def registered(s):
    return dict(
        role="scope",
        scope="exclusive",
        reviewer="tester",
        source="scheduler",
        route_verified=True,
        traffic_verified=True,
        expires_ms=round(time.time() * 1000) + 600000,
        from_ms=A,
        to_ms=B,
        deployment=ep.deployment(s),
        uuids=[d["uuid"] for d in CARDS],
        weights="w",
        engine="test",
        tokenizer="t",
        cache="cold",
        power_limit=250,
        output_definition="completion",
        arrival="closed",
    )


@pytest.fixture
def published(enabled, monkeypatch, tmp_path):
    app, c = enabled
    db = app.state.db
    jid = new_job(app, c)
    snap = e.freeze_perf(db, db.get_endpoint(EID))
    snap.update(policy=POLICY, strategy="replica", rounds=3, workload_hash="test")
    registry = tmp_path / "trusted.json"
    registry.write_text(json.dumps({"verified": registered(snap)}))
    monkeypatch.setenv("HETERO_ENERGY_REGISTRY", str(registry))
    rows = fixture_rows()
    ledger = dict(
        e.summarize(rows, True),
        attempts=rows,
        slo=ep.score(rows, POLICY, 600),
        target=2,
        peak=2,
        round=1,
        input_verified=True,
    )
    with db._connect() as conn:
        e.seal(conn, jid, "window", 900, 1500, snap, ledger, False)
    assert st.publish(db.db_path, st.claim(db.db_path), *observation())
    return c, db, "/api/energy/jobs/eval/" + jid, registry


def test_proof_revocation_and_series(published):
    c, db, path, reg = published
    j = c.get(path).json()
    assert j["units"][0]["unit_ratio"] is None
    url = path + "/units/window/evidence"
    assert c.post(url, json=dict(scope_ref="bad", energy_revision=j["energy_revision"])).status_code == 422
    ok = c.post(
        url,
        json=dict(scope_ref="verified", energy_revision=j["energy_revision"]),
        headers={"origin": "http://testserver"},
    )
    assert ok.status_code == 200, ok.text
    rev = ok.json()["energy_revision"]
    assert ok.json()["summary"]["j_per_token"] == 60
    q = dict(unit_id="window", metric="power_w", energy_revision=rev, limit=20)
    data = c.get(path + "/series", params=q).json()
    assert len(data["points"]) <= 20 and data["summary"]["energy_wh"] == 50
    assert c.get(path + "/series", params=dict(q, uuid="GPU-zzz")).status_code == 422
    assert c.get(path + "/units/wrong").status_code == 404
    reg.write_text("{}")
    assert c.get(path + "/series", params=q).status_code == 409
    assert c.get(path, params=dict(energy_revision=rev)).json()["superseded"]
    assert c.get(path).json()["units"][0]["unit_ratio"] is None


def test_repeat_retry_and_no_downgrade(published):
    c, db, path, _ = published
    rev = c.get(path).json()["energy_revision"]
    p = dict(unit_id="window", energy_revision=rev, reason="verify")
    hdr = {"Idempotency-Key": "test"}
    assert c.post(path + "/retry", json=p, headers=dict(hdr, origin="https://bad.test")).status_code == 403
    for _ in range(2):
        assert c.post(path + "/retry", json=p, headers=hdr).status_code == 202
    assert c.post(path + "/retry", json=dict(p, reason="bad"), headers=hdr).status_code == 409
    lease = st.claim(db.db_path)
    assert not st.claim(db.db_path)
    with db._connect() as conn:
        conn.execute("UPDATE energy_units SET until_ts=0")
    other = st.claim(db.db_path)
    assert not st.publish(db.db_path, lease, *observation())
    m, b = observation()
    m["quality"] = "partial"
    assert st.publish(db.db_path, other, m, b)
    u = c.get(path).json()["units"][0]
    assert u["active_revision"] == 1 and u["measurement"]["quality"] == "valid"
    assert u["error"] == "quality_regression"
    assert st.operations(db.db_path)["recovered"] == 1


def test_export_and_tamper(published):
    c, db, path, _ = published
    rev = c.get(path).json()["energy_revision"]
    url = path + "/export?energy_revision=" + rev
    with zipfile.ZipFile(io.BytesIO(c.get(url).content)) as z:
        payload = b"".join(z.read(k) for k in z.namelist())
        for secret in (b"GPU-a", b"lab01", b"127.0.0.1", b"Authorization", b"endpoint_id"):
            assert secret not in payload
    buf = io.BytesIO(c.get(url + "&evidence=true").content)
    assert replay(buf) == 1
    tampered = io.BytesIO()
    with zipfile.ZipFile(buf) as z, zipfile.ZipFile(tampered, "w") as out:
        for k in z.namelist():
            out.writestr(k, z.read(k) + (b"x" if k == "report.md" else b""))
    with pytest.raises(ValueError, match="hash_mismatch"):
        replay(tampered)
    with db._connect() as conn:
        conn.execute("UPDATE energy_reports SET created=0")
        st.expire(conn)
    assert not c.get(path).json()["units"][0]["replay_available"]
    assert c.get(url + "&evidence=true").status_code == 409


def test_recommendation_and_currency(published):
    c, db, path, _ = published
    rev = c.get(path).json()["energy_revision"]
    unit = c.post(
        path + "/units/window/evidence", json=dict(scope_ref="verified", energy_revision=rev)
    ).json()["units"][0]
    assert not unit["blocked_by"]
    groups = []
    for target, rate in [(1, 1), (2, 1.05)]:
        for n in range(3):
            u = copy.deepcopy(unit)
            u["requests"]["round"] = n + 1
            u["conditions"]["concurrency"] = target
            u["unit_ratio"]["j_per_token"] = rate
            groups.append(u)
    assert ep.select(groups)["uncertain"]
    for x in groups[3:]:
        x["unit_ratio"]["j_per_token"] = 1.2
    assert ep.select(groups)["recommended"] == 1
    groups[0]["conditions"]["tokenizer"] = "other"
    assert not ep.select(groups)["recommended"]
    t = dict(name="lab", currency="CNY", price="0.8", version=1, from_ms=A, to_ms=B)
    assert cost.cost(unit, t)["amount"] == "0.04"
    assert not cost.cost(unit, dict(t, to_ms=B - 1))
    assert float(cost.cost(unit, dict(t, price=0))["amount"]) == 0
    unit["snapshot"]["baseline"] = dict(
        deployment=unit["deployment_hash"], to_ms=A, expires_ms=B, idle_w=400
    )
    cost.enrich(unit)
    assert unit["incremental_j"] == -60000 and unit["baseline_error"] == "negative_increment"


def test_advanced_controls(tmp_path, monkeypatch):
    from app.main import create_app
    from fastapi.testclient import TestClient

    monkeypatch.setenv("HETERO_ENERGY_ENABLED", "1")
    monkeypatch.setenv("HETERO_EVAL_RESOURCES_ENABLED", "1")
    monkeypatch.setenv("HETERO_ENERGY_ADVANCED", "1")
    c = TestClient(create_app(tmp_path / "control.db"))
    data = dict(
        name="test",
        expected_version=0,
        price="0.80",
        currency="CNY",
        timezone="Asia/Shanghai",
        from_ms=A,
        to_ms=B,
        source="test",
    )
    url = "/api/energy/tariffs"
    assert c.post(url, json=data).status_code == 200
    assert c.post(url, json=data).status_code == 409
    assert c.post(url, json=dict(data, expected_version=1, price="-1")).status_code == 422
    assert c.post(url, json=dict(data, expected_version=1, price=0)).json()["version"] == 2
    assert len(c.get(url).json()) == 2
    assert c.get("/api/energy/capabilities").json()["advanced"]
    assert c.get("/api/energy/operations").json()["eval"]["storage_bytes"] == 0


def test_breaks_and_limits():
    f = {"gpu": [(t, None, p if t < 300000 or t >= 340000 else None) for t, c, p in points()]}
    m = e.em.measure(f, 0, 600000)
    lines = curves(f, 0, 600000, m, 15)
    assert all(len(line) <= 15 for line in lines.values())
    assert any(v is None for t, v in lines["cumulative_wh"])
    assert thin([[0, 1], [2, 3]], 1) == [[0, 1]]
