"""Offline contract, metering, fault and latency checks for the GPU overview."""
import asyncio
import json
import time
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from app import energy_metrics as em, energy_overview as ov, energy_overview_api as api
from app import energy_policy, resource_metrics as metrics
from app.main import create_app

SAMPLE = json.loads((Path(__file__).parents[1] / "docs/energy-center.example.json").read_text())
Q = SAMPLE["request"]
A, B = Q["from_ms"], Q["to_ms"]
ROOT = "/api/energy/overview/"
HISTORY = ROOT + "history"
LIVE = ROOT + "live"
CARDS = [dict(node="demo-" + x, gpu_index=0, uuid="GPU-" + x, model="Demo GPU") for x in "ab"]
CAL = dict(
    units=["mJ", "W"], from_ms=0, to_ms=B + ov.DAY, step_s=5, limits_w={d["uuid"]: 300 for d in CARDS}
)


def matrix(name, left, right, fields):
    index = int(name == "demo-b")
    d = CARDS[index]
    rows = []
    for field in ("up", *fields):
        labels = dict(node=name, job="gpu-exporter", instance=name, __name__=field)
        if field != "up":
            labels.update(UUID=d["uuid"], gpu="0", modelName=d["model"])
        watts = 100 * (1 + index)
        values = [
            [
                t / 1000,
                str(1 if field == "up" else watts * (t - A + ov.DAY) if field == em.COUNTER else watts),
            ]
            for t in range((left + 4999) // 5000 * 5000, right, 5000)
        ]
        rows.append(dict(metric=labels, values=values))
    return rows


@pytest.fixture
def rig(tmp_path, monkeypatch):
    for flag in ("ENERGY_ENABLED", "ENERGY_ADVANCED", "EVAL_RESOURCES_ENABLED"):
        monkeypatch.setenv("HETERO_" + flag, "1")
    monkeypatch.setenv("HETERO_RESOURCE_SOURCE", "demo")
    monkeypatch.setenv("HETERO_PROMETHEUS_URL", "http://127.0.0.1:1")
    app = create_app(tmp_path / "test.db")
    state = SimpleNamespace(calls=0, fail=False, missing=set(), delay=0, stale=False, zero=False)

    async def inventory():
        return dict(nodes=[dict(node=d["node"], expected=1, cards=[dict(d, index=0)]) for d in CARDS])

    async def window(name, left, right, fields):
        state.calls += 1
        if state.fail:
            raise metrics.CollectionError("monitor_unavailable")
        if name in state.missing:
            return []
        if fields == (em.POWER,):
            stamp = B - (61000 if state.stale else 1000)
            rows = matrix(name, B, B + 1, fields)
            for row in rows:
                row["values"][0][0] = stamp / 1000
            if state.zero:
                rows[1]["values"][0][1] = "0"
            return rows
        await asyncio.sleep(state.delay)
        return matrix(name, left, right, fields)

    async def no_skip(a, b):
        return a

    monkeypatch.setattr(api, "first_hour", no_skip)
    monkeypatch.setattr(app.state, "cluster_overview", inventory)
    monkeypatch.setattr(metrics, "window", window)
    monkeypatch.setattr(api, "now_ms", lambda: B)
    monkeypatch.setattr(ov, "now_ms", lambda: B + 600000)
    monkeypatch.setattr(energy_policy, "registry", lambda: {"calibration": {"demo": CAL}})
    with TestClient(app) as client:
        app.state.db.energy_clock = dict(at=A / 1000)
        state.client = client
        yield state


def probe(rig):
    assert rig.client.get("/api/energy/capabilities?refresh=true").status_code == 200


def poll(client, q=Q):
    for _ in range(300):
        r = client.get(HISTORY, params=q)
        if r.status_code != 202:
            return r
        time.sleep(0.01)
    pytest.fail("unfinished query")


def equal(actual, expected):
    if isinstance(expected, dict):
        assert actual.keys() == expected.keys()
        for k in expected:
            equal(actual[k], expected[k])
    elif isinstance(expected, list):
        assert len(actual) == len(expected)
        for x, y in zip(actual, expected):
            equal(x, y)
    elif type(expected) is float:
        assert actual == pytest.approx(expected, abs=1e-6)
    else:
        assert type(actual) is type(expected) or type(expected) is int and type(actual) is float
        assert actual == expected


def test_sample_and_scope(rig):
    c = rig.client
    unknown = c.get(LIVE).json()
    assert unknown["expected_cards"] is None and unknown["quality"] == "partial"
    probe(rig)
    equal(c.get(LIVE).json(), SAMPLE["live"])
    before = rig.calls
    r = c.get(HISTORY, params=Q)
    assert r.status_code == 202 and r.json().keys() == SAMPLE["pending"].keys()
    equal(poll(c).json(), SAMPLE["history"])
    assert rig.calls - before == len(CARDS)  # one cold read per node
    one = poll(c, dict(Q, node="demo-a")).json()
    assert one["energy_kwh"] == 0.1 and one["expected_cards"] == 1
    assert c.get(LIVE + "?node=demo-b").json()["power_w"] == 200


def test_live_faults(rig):
    probe(rig)
    rig.missing.add("demo-b")
    data = rig.client.get(LIVE).json()
    assert data["power_w"] == 100 and data["quality"] == "partial"
    rig.stale = True
    data = rig.client.get(LIVE).json()
    assert data["power_w"] is None and "stale_sample" in data["reasons"]
    rig.stale = False
    rig.zero = True
    assert rig.client.get(LIVE).json()["power_w"] == 0
    rig.fail = True
    r = rig.client.get(LIVE)
    assert r.status_code == 503 and r.json() == SAMPLE["error"]


def test_identity():
    trend = SimpleNamespace(nodes={}, inventory={}, discovered=CARDS + CARDS)
    assert api.scope_for(trend, CARDS, [], None)[1][1] == 2
    trend.discovered.append(dict(CARDS[0], node="other"))
    scope = api.scope_for(trend, CARDS, [], None)[1]
    assert len(scope[0]) == 1 and "uuid_conflict" in scope[2]
    assert api.scope_for(trend, CARDS, [], "demo-b")[1][1] == 1


@pytest.mark.parametrize(
    "url",
    [
        LIVE + "?node=",
        LIVE + "?node=no",
        LIVE + "?node=a&node=a",
        LIVE + "?extra=y",
        HISTORY + "?range=1h",
        HISTORY + "?range=2h",
        HISTORY + "?range=today&from_ms=1&to_ms=2",
    ],
)
def test_reject(rig, url):
    assert rig.client.get(url).status_code == 422
    assert rig.client.get(LIVE, headers={"host": "remote"}).status_code == 403


def test_queue_and_live(rig):
    probe(rig)
    rig.delay = 0.15
    c = rig.client
    q = dict(Q, range="30d", from_ms=B - 30 * ov.DAY)
    pending = c.get(HISTORY, params=q).json()
    assert c.get(HISTORY, params=q).json() == pending
    for i in range(1, 20):
        assert c.get(HISTORY, params=dict(q, from_ms=q["from_ms"] - i, to_ms=B - i)).status_code == 202
    assert c.get(HISTORY, params=Q).status_code == 429
    t = time.perf_counter()
    assert c.get(LIVE).json()["power_w"] == 300
    elapsed = time.perf_counter() - t
    print("live during queued 30d (ms)", elapsed * 1000)
    assert elapsed < 0.5


def test_retry(rig):
    rig.fail = True
    assert poll(rig.client).status_code == 503
    rig.fail = False
    assert poll(rig.client).json()["energy_kwh"] == 0.3


def test_missing_card(rig):
    probe(rig)
    rig.missing.add("demo-b")
    result = poll(rig.client).json()
    assert result["quality"] == "unavailable" and result["energy_kwh"] is None
    assert not result["by_node"] and not result["by_model"]
    assert all(p["cumulative_kwh"] is None for p in result["points"])


def test_latency(rig):
    probe(rig)
    cold, warm = [], []
    for i in range(10):
        q = dict(Q, from_ms=A - i * 5000, to_ms=B - i * 5000)
        start = time.perf_counter()
        assert rig.client.get(HISTORY, params=q).status_code == 202
        cold.append((time.perf_counter() - start) * 1000)
        assert poll(rig.client, q).json()["energy_kwh"] == 0.3
    calls = rig.calls
    for i in range(10):
        start = time.perf_counter()
        assert rig.client.get(HISTORY, params=Q).status_code == 200
        warm.append((time.perf_counter() - start) * 1000)
    print("cold 202 / warm 200 ms", cold, warm, "new upstream calls", rig.calls - calls)
    assert rig.calls == calls and max(cold + warm) < 2000


@pytest.mark.parametrize("kind", list(ov.WINDOWS))
def test_windows(kind):
    width, step = ov.WINDOWS[kind]
    assert ov.valid_window(kind, B - width, B)
    assert not ov.valid_window(kind, B - width + 1, B)
    assert width // step == {"1h": 12, "24h": 48, "7d": 28, "30d": 30}[kind]


@pytest.mark.parametrize("day", ["2024-02-29", "2025-01-01", "2025-12-31", "2025-04-30"])
def test_calendar(day):
    start = int(datetime.fromisoformat(day).replace(tzinfo=ov.BEIJING).timestamp() * 1000)
    assert ov.valid_window("today", start, start + 1)
    assert not ov.valid_window("today", start, start)
    assert not ov.valid_window("today", start, start + ov.DAY)
    first = start - (int(day[-2:]) - 1) * ov.DAY
    assert ov.valid_window("month", first, start + ov.DAY - 1)


def test_integration():
    frames = {"GPU-a": [(t, None, t / 1000) for t in range(0, 65000, 5000)]}
    parts, issues, estimated = ov.measure_part(frames, 0, 60000, [0, 30500, 60000], {})
    assert sum(p[2][0] for p in parts) == 1800 and estimated and "power_fallback" in issues
    frames["GPU-b"] = [(t, None, 100) for t in range(0, 70000, 10000) if t != 30000]
    parts, issues, _ = ov.measure_part(frames, 0, 60000, [0, 60000], {})
    assert parts[0][1:] == (40000, [1200, 4000]) and "sampling_gap" in issues
    frames = {"GPU-a": [(t, t % 30000, 100) for t in range(0, 65000, 5000)]}
    parts, issues, _ = ov.measure_part(frames, 0, 60000, [0, 60000], {})
    assert parts[0][2] == [6000] and "counter_reset" in issues


def test_disjoint_coverage_and_unverified_clock():
    frames = {
        "GPU-a": [(t, None, 100) for t in range(0, 30001, 5000)],
        "GPU-b": [(t, None, 200) for t in range(30000, 60001, 5000)],
    }
    parts, issues, _ = ov.measure_part(frames, 0, 60000, [0, 60000], {})
    assert parts[0][1] == 0 and "sampling_gap" in issues
    frames = {"GPU-a": [(t, 100 * (t + 60000), 100) for t in range(-60000, 65000, 5000)]}
    _, _, estimated = ov.measure_part(frames, 0, 60000, [0, 60000], dict(CAL, clock_unverified=True))
    assert estimated


def test_partial_and_zero_shares():
    assert all(g["share"] is None for g in ov.groups(CARDS, [0, 0], "node", True))
    groups = ov.groups(CARDS, [10, 20], "node", False)
    assert groups[0]["key"] == "demo-a" and all(g["share"] is None for g in groups)


def test_tariffs():
    t = dict(name="lab", currency="CNY", price="0.80", version=1, from_ms=A, to_ms=B)
    assert ov.monthly_cost([], A, B, 0.3)[1] == "missing_tariff"
    assert ov.monthly_cost([t], A - 1, B, 0.3)[1] == "tariff_gap"
    assert ov.monthly_cost([t, dict(t, name="usd", currency="USD")], A, B, 0.3)[1] == "ambiguous_tariff"
    assert ov.monthly_cost([dict(t, version=2, price="0"), t], A, B, 0.3)[0]["amount"] == "0.00"
    assert ov.monthly_cost([t], A, B, 0.30625)[0]["amount"] == "0.25"
    assert ov.priced(None, {"range": "month", "quality": "partial"})["cost"] is None


def test_late_boundary_and_duplicate_rows():
    frames = {"GPU-a": [(t, None, 100) for t in range(-60000, 15000, 5000)]}
    tiny, issues, _ = ov.measure_part(frames, 0, 5000, [0, 5000], {})
    assert not tiny[0][1] and "short_window" in issues
    tail, _, _ = ov.measure_part(frames, 0, 5000, [0, 5000], {}, ov.HOUR)
    assert tail[0][1:] == (5000, [500])
    rows = matrix("demo-a", A, A + 20000, em.FIELDS)
    assert em.normalize(CARDS[:1], api.distinct_rows(rows + rows)) == em.normalize(CARDS[:1], rows)


def test_month_and_zero_tariff(rig):
    probe(rig)
    q = dict(Q, range="month")
    assert ov.midnight(B, True) == A
    c = rig.client
    result = poll(c, q).json()
    assert not result["points"] and result["cost_reason"] == "missing_tariff"
    tariff = dict(
        name="lab",
        currency="CNY",
        price="0.8",
        timezone="Asia/Shanghai",
        from_ms=A,
        to_ms=B,
        source="fixture",
        expected_version=0,
    )
    assert c.post("/api/energy/tariffs", json=tariff).status_code == 200
    calls = rig.calls
    assert poll(c, q).json()["cost"]["amount"] == "0.24"
    tariff.update(expected_version=1, price="0")
    assert c.post("/api/energy/tariffs", json=tariff).status_code == 200
    cost = poll(c, q).json()["cost"]
    assert cost["version"] == 2 and cost["amount"] == "0.00" and rig.calls == calls


def test_long_windows_and_day_reuse(tmp_path, monkeypatch):
    monkeypatch.setenv("HETERO_ENERGY_ENABLED", "1")
    monkeypatch.setenv("HETERO_EVAL_RESOURCES_ENABLED", "1")
    path = tmp_path / "long.db"
    create_app(path)
    trend = SimpleNamespace(path=path, source="synthetic", lock=asyncio.Lock())
    reads = []

    async def blocks(devices, a, b, overview):
        reads.append((a, b))
        assert b - a <= ov.HOUR
        return {d["uuid"]: [] for d in devices}

    def measured(frames, a, b, cuts, calibration, window_ms):
        return [(l, r - l, [(r - l) * 0.1 for _ in frames]) for l, r in zip(cuts, cuts[1:])], [], False

    trend.blocks = blocks
    monkeypatch.setattr(ov, "measure_part", measured)
    monkeypatch.setattr(ov, "now_ms", lambda: B + 32 * ov.DAY)

    async def run():
        scope = CARDS, 2, [], None
        for kind in ("30d", "7d", "24h"):
            span, width = ov.WINDOWS[kind]
            end = A + 30 * ov.DAY + 5000
            data = await ov.history(trend, scope, kind, end - span, end, {})
            assert data["covered_ms"] == span and len(data["points"]) == span // width
            assert data["energy_kwh"] == pytest.approx(0.2 * span / ov.HOUR)
            assert data["points"][-1]["cumulative_kwh"] == data["energy_kwh"]
            assert all(p["coverage"] == 1 for p in data["points"])
        for _ in range(2):
            reads.clear()
            data = await ov.history(trend, scope, "month", A, A + 31 * ov.DAY - 1, {})
            assert data["covered_ms"] == 31 * ov.DAY - 1
        assert len(reads) == 1
        reads.clear()
        await ov.history(trend, (CARDS[:1], 1, [], None), "today", A, B, {})
        assert reads == [(A, B)]

    asyncio.get_event_loop().run_until_complete(run())


def test_switches(tmp_path, monkeypatch):
    monkeypatch.setenv("HETERO_ENERGY_ADVANCED", "0")
    monkeypatch.setenv("HETERO_ENERGY_ENABLED", "1")
    c = TestClient(create_app(tmp_path / "simple.db"))
    assert c.get(HISTORY, params=dict(Q, range="month")).json()["detail"]["code"] == "advanced_disabled"
    monkeypatch.setenv("HETERO_ENERGY_ENABLED", "0")
    c = TestClient(create_app(tmp_path / "off.db"))
    assert c.get(LIVE).json()["detail"]["code"] == "disabled"


def test_perf_only_overview(tmp_path, monkeypatch):
    monkeypatch.setenv("HETERO_ENERGY_ENABLED", "1")
    monkeypatch.setenv("HETERO_ENERGY_ADVANCED", "1")
    monkeypatch.setenv("HETERO_EVAL_RESOURCES_ENABLED", "0")
    app = create_app(tmp_path / "perf-only.db")

    async def inventory():
        return {"nodes": [dict(node=d["node"], expected=1, cards=[dict(d, index=0)]) for d in CARDS]}

    async def window(*args):
        return matrix(*args)

    monkeypatch.setattr(app.state, "cluster_overview", inventory)
    monkeypatch.setattr(metrics, "window", window)
    monkeypatch.setattr(ov, "now_ms", lambda: B + 600000)
    with TestClient(app) as client:
        assert client.get("/api/energy/tariffs").json() == []
        probe(SimpleNamespace(client=client))
        assert poll(client).json()["energy_kwh"] == pytest.approx(0.3)


def test_short_query_can_finish_during_month(rig):
    probe(rig)
    rig.delay = 0.01
    q = dict(Q, range="30d", from_ms=B - 30 * ov.DAY)
    assert rig.client.get(HISTORY, params=q).status_code == 202
    assert poll(rig.client).json()["energy_kwh"] == pytest.approx(0.3)
    assert rig.client.get(HISTORY, params=q).status_code == 202


def test_missing_history_prefix_stays_uncovered(rig, monkeypatch):
    async def presence(expr, at):
        assert "count_over_time" in expr and at == B
        return [{"values": [[B / 1000, "12"]]}]

    monkeypatch.setattr(metrics, "query", presence)
    monkeypatch.setattr(api, "first_hour", ov.first_hour)
    probe(rig)
    data = poll(rig.client, dict(Q, range="30d", from_ms=B - 30 * ov.DAY)).json()
    assert data["covered_ms"] == ov.HOUR
    assert data["coverage"] == pytest.approx(1 / 720)
    assert "sampling_gap" in data["reasons"] and "missing_gpu" not in data["reasons"]
    assert data["points"][0]["energy_kwh"] is None
    assert data["points"][-1]["energy_kwh"] == pytest.approx(0.3)
    assert data["quality"] == "partial"
    assert all(row["share"] is None for row in data["by_node"])
