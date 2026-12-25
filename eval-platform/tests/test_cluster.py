import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app import cluster


def samples():
    rows = []
    def add(value, **labels):
        rows.append({"metric": dict(node="lab01", **labels), "value": [100, str(value)]})
    for job in ("gpu-exporter", "node-exporter"):
        add(1, job=job, __name__="up", node_ip="192.0.2.10")
        add(99, job=job, field="sample")
    for key in [*cluster.HOST, *cluster.RATES]:
        add(10, field=key)
    for i in range(2):
        for key, value in dict(util=50*i, used=1024, free=2048, temperature=40+i, power=60).items():
            add(value, field=key, UUID=f"GPU-{i}", gpu=str(i), modelName="Tesla P40")
    return rows


def test_snapshot_units_and_missing():
    rows, inventory = samples(), {}
    result = cluster.snapshot(rows, 100, inventory)
    assert result["status"] == "healthy"
    assert result["summary"] == dict(count=2, online=1, util=25, temperature=41, power=120, used=2, free=4)
    assert result["nodes"][0]["cards"][0]["util"] == 0
    rows.pop()
    result = cluster.snapshot(rows, 100, inventory)
    assert result["status"] == "partial"
    assert result["summary"]["power"] is None
    rows = [r for r in rows if r["metric"].get("UUID") != "GPU-1"]
    result = cluster.snapshot(rows, 100, inventory)
    assert result["status"] == "partial"
    assert result["nodes"][0]["expected"] == 2


@pytest.mark.parametrize("stamp,flag,expected", [(99,0,"down"), (70,1,"stale"), (0,1,"unknown")])
def test_target_failures(stamp, flag, expected):
    rows = samples()
    rows[0]["value"][1] = str(flag)
    rows[1]["value"][1] = str(stamp)
    data = cluster.snapshot(rows, 100, {})
    node = data["nodes"][0]
    assert node["targets"]["gpu-exporter"]["state"] == expected
    assert node["cards"] == [] and node["host"]["cores"] == 10
    assert data["summary"]["util"] is None and data["summary"]["online"] == 0


def test_history_contract(monkeypatch):
    async def fake(path, **params):
        assert path == "query_range"
        assert 'UUID="GPU-1"' in params["query"] and 'node="lab01"' in params["query"]
        return [{"metric": {"node": "lab01"}, "values": [[10,"0"],[20,"NaN"],[25,"2"]]}]
    monkeypatch.setattr(cluster, "query", fake)
    app = FastAPI()
    cluster.install_cluster(app)
    client = TestClient(app)
    params = dict(metric="used", node="lab01", uuid="GPU-1", start=10, end=25)
    path = "/api/cluster/history"
    res = client.get(path, params=params).json()
    assert res["unit"] == "GiB"
    assert res["series"][0]["points"] == [[10,0],[15,None],[20,None],[25,2]]
    for invalid in [dict(node='a"}'), dict(metric="cpu"), dict(metric="up"), dict(end=700000),
                    dict(start=26), dict(uuid='GPU-1"')]:
        assert client.get(path, params={**params, **invalid}).status_code == 422


def test_cache_outage_recovery(monkeypatch):
    clock = [100]
    calls = []
    async def get(self, url, **kw):
        calls.append(url)
        if clock[0] == 106:
            raise httpx.ConnectError("connection refused")
        return httpx.Response(200, request=httpx.Request("GET", url),
                              json={"status":"success", "data":{"result":samples()}})
    monkeypatch.setattr(httpx.AsyncClient, "get", get)
    monkeypatch.setattr(cluster, "time", type("Clock", (), {"time":lambda:clock[0]}))
    app = FastAPI()
    cluster.install_cluster(app)
    client = TestClient(app)
    path = "/api/cluster/overview"
    assert client.get(path).json()["status"] == "healthy"
    assert client.get("/api/cluster/health").json()["status"] == "healthy"
    assert len(calls) == 1
    clock[0] = 106
    assert client.get(path).status_code == 503
    clock[0] = 111
    assert client.get(path).json()["status"] == "healthy"
