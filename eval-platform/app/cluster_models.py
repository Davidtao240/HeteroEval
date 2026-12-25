"""Read-only model identities for the configured local SSH forwards."""
import asyncio
import time

import httpx

LAB02_MOE = "qwen4-35b-p40-lab02-moe"

# node -> local port, credential binding, last operator-reported deployment
BINDINGS = {
    "lab01": (19022, "qwen35-35b-p40-lab01", "Qwen4-35B-A3B"),
    "lab02": (19024, LAB02_MOE, "Qwen4-35B-A3B-Q4_K_M"),
    "lab5090": (19020, "qwen4-35b-5090", "Qwen4-35B-A3B-FP8"),
}


def model_ids(payload):
    rows = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(rows, list):
        return "invalid", []
    names = []
    for item in rows:
        value = item.get("id") if isinstance(item, dict) else None
        if isinstance(value, str):
            name = value.strip().replace("\\", "/").rstrip("/").split("/")[-1].strip()
            if name and name not in names:
                names.append(name)
    if names:
        return "verified", names
    return ("invalid" if rows else "empty"), []


async def inspect_service(client, runner, port, endpoint_id, record):
    base = f"http://127.0.0.1:{port}/v1"
    result = dict(record=record, models=[], status="unavailable")
    headers = {}
    endpoint = runner.db.get_endpoint(endpoint_id)
    if endpoint and endpoint["base_url"].rstrip("/") == base:
        # Do not forward the runner's global fallback key to a monitoring target.
        try:
            key = runner._runtime_api_keys.get(endpoint_id) or runner.db.get_saved_api_key(endpoint_id)
        except ValueError:
            return dict(result, status="auth")
        if key:
            headers["Authorization"] = f"Bearer {key}"
    try:
        response = await asyncio.wait_for(client.get(base + "/models", headers=headers), 3)
        if response.status_code in (401, 403):
            return dict(result, status="auth")
        if response.status_code == 200:
            result["status"], result["models"] = model_ids(response.json())
    except (httpx.HTTPError, asyncio.TimeoutError):
        return result
    except ValueError:
        return dict(result, status="invalid")
    return result


def install_deployments(app, runner):
    cache = None
    lock = asyncio.Lock()

    @app.get("/api/cluster/deployments")
    async def deployments():
        nonlocal cache
        async with lock:
            now = time.time()
            if cache is None or now - cache["timestamp"] >= 30:
                async with httpx.AsyncClient(trust_env=False, follow_redirects=False, timeout=3) as client:
                    results = await asyncio.gather(*(inspect_service(client, runner, *binding)
                                                     for binding in BINDINGS.values()))
                cache = {"timestamp": now, "nodes": dict(zip(BINDINGS, results))}
            return cache
