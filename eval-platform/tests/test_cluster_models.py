from types import SimpleNamespace

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.cluster_models import install_deployments, model_ids


@pytest.mark.parametrize("payload,expected", [
    ({"data": []}, ("empty", [])),
    ({"data": [{"id": "/models/Q4"}, {"id": "Q4"}, {"id": " B "}]}, ("verified", ["Q4", "B"])),
    ({"data": [{"id": None}]}, ("invalid", [])),
    ({}, ("invalid", [])),
])
def test_service_model_ids(payload, expected):
    assert model_ids(payload) == expected


def test_model_probes_scoped_cached_and_isolated(monkeypatch):
    calls = []
    clock = [100]
    endpoint = "qwen4-35b-p40-lab02-moe"
    base = "http://127.0.0.1:19024/v1"
    runner = SimpleNamespace(
        db=SimpleNamespace(get_endpoint=lambda eid: {"base_url":base}, get_saved_api_key=lambda eid:"private"),
        _runtime_api_keys={endpoint:"local-key"})
    async def get(self, url, headers):
        calls.append(url)
        if url == base + "/models":
            assert headers == {"Authorization":"Bearer local-key"}
            if clock[0] > 100:
                raise httpx.ReadTimeout("timeout")
            return httpx.Response(200, json={"data":[{"id":"new-model"}]})
        assert headers == {}
        if ":19022/" in url:
            return httpx.Response(401)
        return httpx.Response(200, content=b"bad")

    monkeypatch.setattr(httpx.AsyncClient, "get", get)
    monkeypatch.setattr("app.cluster_models.time", SimpleNamespace(time=lambda:clock[0]))
    app = FastAPI()
    install_deployments(app, runner)
    client = TestClient(app)
    path = "/api/cluster/deployments"
    res = client.get(path)
    assert "local-key" not in res.text and "private" not in res.text
    data = res.json()["nodes"]
    assert data["lab02"]["models"] == ["new-model"]
    assert data["lab02"]["record"] == "Qwen4-35B-A3B-Q4_K_M"
    assert data["lab01"]["status"] == "auth"
    assert data["lab5090"]["status"] == "invalid"
    client.get(path)
    assert len(calls) == 3
    clock[0] += 30
    after = client.get(path).json()["nodes"]["lab02"]
    assert after["status"] == "unavailable" and not after["models"]
