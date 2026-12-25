from __future__ import annotations

import json
import sqlite3
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import httpx
import pytest
from fastapi.testclient import TestClient

from app import datasets, parser, runner
from app.db import EvalDB
from app.main import create_app
from scripts.fetch_benchmarks import standardize


@pytest.mark.parametrize("output,reference,complete,expected", [
    (r"<think>\boxed{D}</think> Answer: C \boxed{B}", "b", True, (True, "B", "")),
    ("Reasoning.\nFinal Answer: C", "D", True, (False, "C", "wrong_answer")),
    ("Reasoning.\nD.", "D", True, (True, "D", "")),
    (r"<think>Maybe \boxed{B}", "B", True, (False, None, "extraction_failed")),
    (r"\boxed{B}", "B", False, (False, "B", "stream_incomplete")),
])
def test_grade_mcq(output, reference, complete, expected):
    assert parser.grade_mcq(output, reference, complete) == expected


def test_validate_and_upload_jsonl(tmp_path, monkeypatch):
    monkeypatch.setattr(datasets, "DATASETS_DIR", tmp_path / "datasets")
    with TestClient(create_app(tmp_path / "upload.db")) as client:
        listing = client.get("/api/datasets").json()
        science = next(d for d in listing["datasets"] if d["name"] == "gpqa_science_core")
        assert science["task_type"] == "mcq" and science["count"] == 12 and len(science["sha256"]) == 64
        assert datasets.load_dataset("math_reasoning_core")["sha256"] == "c1113639eb31d1ea"
        assert any(p["name"] == "mcq_cot_choice" for p in listing["prompt_templates"])

        rows = [{"sample_id": "x/1", "question": "Select B", "category": "test",
                 "choices": ["zero", "one", "two", "three"], "answer": "b"}]
        payload = {"filename": "my-science.jsonl", "content": json.dumps(rows[0])}
        result = client.post("/api/datasets/upload", json=payload)
        assert result.status_code == 201
        loaded = datasets.load_dataset("my-science")
        assert loaded["sha256"] == result.json()["dataset"]["sha256"]
        assert loaded["samples"][0]["choices"]["B"] == "one"
        assert any(d["name"] == "my-science" for d in client.get("/api/datasets").json()["datasets"])
        assert client.post("/api/datasets/upload", json=payload).status_code == 409
        assert client.post("/api/datasets/upload", json={**payload, "filename": "../unsafe.jsonl"}).status_code == 400
        assert client.post("/api/datasets/upload", json={**payload, "filename": "bad.jsonl", "content": "[1]"}).status_code == 400
        for name, field, value in [("math", "answer", 0), ("code", "test_code", "assert solution() == 0")]:
            meta = datasets.save_dataset(f"{name}.jsonl", json.dumps({"question": "q", field: value}))
            assert meta["task_type"] == name
        with pytest.raises(ValueError, match="same task type"):
            datasets.parse_jsonl("mixed", json.dumps(rows[0]) + '\n{"question":"q","answer":3}')


def test_legacy_database_migration_preserves_original_columns(tmp_path):
    path = tmp_path / "legacy.db"
    with sqlite3.connect(path) as db:
        db.executescript("""
        CREATE TABLE endpoints (
            id TEXT PRIMARY KEY, name TEXT, base_url TEXT, model_name TEXT, hardware_tag TEXT,
            precision TEXT, api_key_env TEXT, via_gateway INTEGER, notes TEXT, updated_at REAL
        );
        CREATE TABLE eval_jobs (
            job_id TEXT PRIMARY KEY, status TEXT, finished_at REAL, error_message TEXT,
            stream_incomplete_count INTEGER, sampling_params_json TEXT, accuracy REAL
        );
        CREATE TABLE eval_results (
            job_id TEXT, sample_id TEXT, status TEXT, error_type TEXT, raw_output TEXT,
            stream_complete INTEGER, ttft_ms REAL, PRIMARY KEY(job_id,sample_id)
        );
        INSERT INTO eval_jobs VALUES ('old','completed',10,'',0,'{}',0.8);
        INSERT INTO eval_results VALUES ('old','q1','completed','','original output',1,300);
        """)
    store = EvalDB(path)
    assert store.get_job("old")["accuracy"] == 0.8
    assert store.get_job("old")["usage_coverage"] == 0
    assert store.get_job("old")["median_tpot_ms"] is None
    sample = store.get_job_results("old")[0]
    assert sample["tpot_ms"] is None
    assert sample["raw_output"] == "original output"
    assert sample["token_source"] == "estimated"
    assert sample["human_label"] == sample["human_note"] == ""
    assert EvalDB(path).get_job_results("old") == [sample]


def wait_completed(client, job_url):
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        result = client.get(job_url).json()
        if result["job"]["status"] in ("completed", "paused", "failed"):
            assert result["job"]["status"] == "completed", result
            return result
        time.sleep(0.04)
    pytest.fail("job did not complete")


def test_stream_tpot_excludes_trailing_events_and_uses_reported_tokens(tmp_path, monkeypatch):
    monkeypatch.setattr(datasets, "DATASETS_DIR", tmp_path / "datasets")
    clock = 0.0
    monkeypatch.setattr(runner, "time", SimpleNamespace(time=time.time, perf_counter=lambda: clock))
    app = create_app(tmp_path / "tpot.db")

    class TimedStream(httpx.AsyncByteStream):
        def __init__(self, step_ms, tokens):
            self.step_ms = step_ms
            self.tokens = tokens

        async def __aiter__(self):
            nonlocal clock
            clock += 0.5
            yield b'data: {"choices":[{"delta":{"reasoning_content":"thinking"}}]}\n\n'
            clock += self.step_ms / 1000
            yield b'data: {"choices":[{"delta":{"content":"B"}}]}\n\n'
            clock += 1
            if self.tokens is not None:
                usage = {"choices": [], "usage": {"completion_tokens": self.tokens}}
                yield f"data: {json.dumps(usage)}\n\n".encode()
            yield b"data: [DONE]\n\n"

    cases = {"slow": (120, 4), "fast": (60, 4), "missing": (90, None), "single": (90, 1)}

    async def respond(request):
        question = json.loads(request.content)["messages"][1]["content"]
        case = next(label for label in cases if f"Case {label}" in question)
        return httpx.Response(200, stream=TimedStream(*cases[case]))

    async_client = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: async_client(transport=httpx.MockTransport(respond), **kwargs))
    with TestClient(app) as client:
        dataset = "\n".join(json.dumps({"sample_id": label, "question": f"Case {label}",
                                       "choices": ["a", "b", "c", "d"], "answer": "B"}) for label in cases)
        assert client.post("/api/datasets/upload", json={"filename": "tpot.jsonl", "content": dataset}).status_code == 201
        created = client.post("/api/eval/jobs", json={"name": "TPOT", "dataset_name": "tpot",
                              "endpoint_id": "qwen3-14b-a100-tp2", "concurrency": 1})
        job_id = created.json()["job"]["job_id"]
        url = f"/api/eval/jobs/{job_id}"
        detail = wait_completed(client, url)
        values = {row["sample_id"]: row["tpot_ms"] for row in detail["results"]}
        assert values == {"slow": pytest.approx(40), "fast": pytest.approx(20), "missing": None, "single": None}
        job = client.get("/api/eval/jobs").json()["jobs"][0]
        assert job["median_tpot_ms"] == pytest.approx(30)
        assert job["p95_tpot_ms"] == pytest.approx(40)
        assert job["tpot_samples"] == 2
        assert "`30.0 ms/token` / `40.0 ms/token`" in client.get(url + "/report").text


def test_mcq_usage_fallback_and_human_review_end_to_end(tmp_path, monkeypatch):
    monkeypatch.setattr(datasets, "DATASETS_DIR", tmp_path / "datasets")
    app = create_app(tmp_path / "api.db")
    calls = []

    async def respond(request):
        payload = json.loads(request.content)
        calls.append(payload)
        question = payload["messages"][1]["content"]
        if "first" in question and "stream_options" in payload:
            return httpx.Response(400, json={"error": "unsupported stream_options.include_usage"})
        events = [{"choices": [{"delta": {"content": r"\boxed{B}"}}]}]
        if "second" in question:
            events.append({"choices": [], "usage": {"completion_tokens": 0}})
        return httpx.Response(200, content="".join("data: " + json.dumps(event) + "\n\n" for event in events) + "data: [DONE]\n\n")

    real_client = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: real_client(transport=httpx.MockTransport(respond), **kwargs))
    with TestClient(app) as client:
        content = "\n".join(
            json.dumps({"sample_id": f"mock/{i}", "question": q, "category": "Physics",
                        "choices": ["zero", "one", "two", "three"], "answer": "B"})
            for i, q in enumerate(("first", "second"))
        )
        assert client.post("/api/datasets/upload", json={"filename": "science.jsonl", "content": content}).status_code == 201
        endpoint = {"id": "mock-ep", "name": "Mock endpoint", "model_name": "mock", "base_url": "http://mock/v1",
                    "cost_currency": "CNY", "cost_per_1m_tokens": 2.5}
        saved = client.post("/api/endpoints", json=endpoint).json()["endpoint"]
        assert saved["cost_per_1m_tokens"] == 2.5 and saved["cost_currency"] == "CNY"
        no_cost = {k: v for k, v in endpoint.items() if not k.startswith("cost_")}
        assert client.post("/api/endpoints", json=no_cost).json()["endpoint"]["cost_per_1m_tokens"] == 2.5
        assert client.post("/api/endpoints", json={**endpoint, "cost_per_1m_tokens": -1}).status_code == 422

        payload = {"name": "Science", "endpoint_id": "mock-ep", "dataset_name": "science", "concurrency": 1}
        created = client.post("/api/eval/jobs", json=payload)
        assert created.status_code == 200
        job_id = created.json()["job"]["job_id"]
        url = f"/api/eval/jobs/{job_id}"
        detail = wait_completed(client, url)
        assert detail["job"]["prompt_template"] == "mcq_cot_choice"
        assert detail["job"]["usage_coverage"] == 0.5
        first, second = detail["results"]
        assert first["token_source"] == "estimated"
        assert second["token_source"] == "usage" and second["output_tokens"] == 0
        assert "B. one" in first["question"] and "B. one" in calls[0]["messages"][1]["content"]
        assert len(calls) == 3 and [c.get("stream_options") for c in calls] == [
            {"include_usage": True}, None, {"include_usage": True},
        ]
        assert client.post(url + "/samples/mock%2F0/human-review",
                           json={"human_label": "pass", "human_note": "checked"}).status_code == 200
        assert client.post(url + "/samples/mock%2F1/human-review", json={"human_label": "uncertain"}).status_code == 200
        assert client.post(url + "/samples/missing/human-review", json={"human_label": "fail"}).status_code == 404
        stats = client.get(url + "/breakdown").json()
        assert stats["categories"] == [{"category": "Physics", "total": 2, "completed": 2,
                                        "failed": 0, "passed": 2, "accuracy": 1.0}]
        assert stats["human_rule_agreement"] == {"reviewed": 2, "uncertain": 1, "comparable": 1,
                                                 "agreed": 1, "agreement_rate": 1.0}
        assert client.get(url).json()["results"][0]["human_note"] == "checked"
        assert "50.0%" in client.get(url + "/report").text
        assert "50.0%" in client.get("/api/eval/compare/report", params={"job_a": job_id, "job_b": job_id}).text


def test_three_way_agreement_requires_reviews_on_both_answers(tmp_path):
    db = EvalDB(tmp_path / "review.db")
    for job_id, passed in (("a", True), ("b", False)):
        db.create_job({"job_id": job_id, "name": job_id, "endpoint_id": "x", "model_name": "m",
                       "hardware_tag": "h", "precision": "p", "dataset_name": "d", "dataset_version": "1",
                       "dataset_sha256": "hash", "task_type": "math", "prompt_template": "math_cot_boxed",
                       "prompt_hash": "test", "sampling_params": {}}, [{"sample_id": "q", "question": "q", "answer": "1"}])
        db.save_sample_result(job_id, "q", {"status": "completed", "rule_passed": passed})
    db.create_judge_run({"judge_id": "j", "job_a_id": "a", "job_b_id": "b", "judge_endpoint_id": "x",
                         "judge_model": "m", "total_pairs": 1})
    db.save_judge_pair("j", {"sample_id": "q", "final_winner": "A"})
    db.update_judge_status("j", "completed")
    db.save_human_review("a", "q", "pass", "")
    assert db.get_job_breakdown("a")["three_way_agreement"] == []
    db.save_human_review("b", "q", "fail", "")
    assert db.get_job_breakdown("a")["three_way_agreement"][0]["agreement_rate"] == 1.0
    db.save_human_review("b", "q", "pass", "")
    assert db.get_job_breakdown("a")["three_way_agreement"][0]["agreement_rate"] == 0.0


def test_docker_sandbox_flags_and_unavailable_without_host_fallback(monkeypatch):
    monkeypatch.setattr(parser.shutil, "which", lambda _: "docker")
    runs = []

    def run(args, **kwargs):
        runs.append(args)
        assert "assert f() == 4" in kwargs["input"]
        return subprocess.CompletedProcess(args, 0, "__ALL_TESTS_PASSED__", "")

    monkeypatch.setattr(parser.subprocess, "run", run)
    code = "def f(): return 4"
    assert parser.grade_code_sandbox(code, "assert f() == 4", sandbox_mode="docker")[0]
    args = runs[0]
    for option, value in (("--network", "none"), ("--cpus", "1"), ("--memory", "256m")):
        assert args[args.index(option) + 1] == value
    assert "--rm" in args
    monkeypatch.setattr(parser.shutil, "which", lambda _: None)
    assert parser.grade_code_sandbox(code, "assert f() == 4", sandbox_mode="docker")[2] == "sandbox_unavailable"
    assert len(runs) == 1


def test_benchmark_artifacts_convert_to_standard_jsonl():
    aime = standardize("aime2024", [{"id": 60, "problem": "q", "answer": "004"}])[0]
    assert aime["answer"] == "004"
    gpqa = standardize("gpqa_diamond", [{"Question": "q", "Correct Answer": "right",
                       **{f"Incorrect Answer {i}": f"wrong{i}" for i in range(1, 4)}}])[0]
    assert gpqa["choices"][gpqa["answer"]] == "right"
    human = standardize("humaneval", [{"task_id": "HumanEval/0", "entry_point": "solve",
                        "prompt": "def solve(): ...", "test": "def check(candidate): assert candidate() == 1"}])[0]
    assert human["test_code"].endswith("check(solve)\n")


def test_saved_endpoint_keys_survive_restart_and_authenticate_evaluation(tmp_path, monkeypatch):
    path = tmp_path / "credentials.db"
    endpoint = {"id": "saved-a100", "name": "A100", "base_url": "http://model.test/v1",
                "model_name": "qwen3-14b", "via_gateway": False}
    secret = "test-only-a100-persistent-secret"
    with TestClient(create_app(path)) as client:
        response = client.post("/api/endpoints", json={
            **endpoint, "runtime_api_key": secret, "persist_api_key": True,
        })
        assert response.status_code == 200
        assert response.json()["endpoint"]["has_saved_key"]
        assert secret not in response.text
        assert secret not in client.get("/api/endpoints").text
        # Editing metadata with the password left blank preserves the saved key.
        assert client.post("/api/endpoints", json={**endpoint, "name": "Renamed"}).status_code == 200

    with sqlite3.connect(path) as conn:
        ciphertext = conn.execute("SELECT encrypted_key FROM endpoint_credentials").fetchone()[0]
        assert secret.encode() not in ciphertext

    received = []

    def respond(request):
        received.append(request.headers.get("Authorization"))
        body = 'data: {"choices":[{"delta":{"content":"Answer: \\\\boxed{1464}"}}]}\n\ndata: [DONE]\n\n'
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=body)

    real_client = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: real_client(
        transport=httpx.MockTransport(respond), **kwargs
    ))
    restarted = create_app(path)
    with TestClient(restarted) as client:
        listing = client.get("/api/endpoints")
        saved = next(ep for ep in listing.json()["endpoints"] if ep["id"] == endpoint["id"])
        assert saved["has_key"] and saved["has_saved_key"] and not saved["has_temporary_key"]
        assert secret not in listing.text
        job = client.post("/api/eval/jobs", json={
            "name": "Restart authentication", "endpoint_id": endpoint["id"],
            "sample_limit": 1, "concurrency": 1,
        }).json()["job"]
        for _ in range(40):
            detail = client.get(f"/api/eval/jobs/{job['job_id']}").json()["job"]
            if detail["status"] == "completed":
                break
            time.sleep(0.05)
        assert detail["status"] == "completed"
        assert received == [f"Bearer {secret}"]


def test_temporary_override_rotation_and_endpoint_isolation(tmp_path, monkeypatch):
    monkeypatch.delenv("HETERO_BENCH_API_KEY", raising=False)
    path = tmp_path / "rotation.db"
    endpoint = {"id": "a100", "name": "A100", "base_url": "http://model.test/v1", "model_name": "qwen3"}
    rtx = {**endpoint, "id": "rtx", "name": "RTX"}
    ephemeral = {**endpoint, "id": "ephemeral", "name": "Temporary"}
    app = create_app(path)
    with TestClient(app) as client:
        for ep, key in ((endpoint, "saved-a100"), (rtx, "saved-rtx")):
            assert client.post("/api/endpoints", json={
                **ep, "runtime_api_key": key, "persist_api_key": True,
            }).status_code == 200
        client.post("/api/endpoints", json={**endpoint, "runtime_api_key": "temporary-override"})
        assert app.state.runner.resolve_api_key(endpoint) == "temporary-override"
        assert app.state.db.get_saved_api_key("a100") == "saved-a100"
        client.post("/api/endpoints", json={**ephemeral, "runtime_api_key": "temporary-only"})
        assert app.state.runner.resolve_api_key(ephemeral) == "temporary-only"

    restarted = create_app(path)
    assert restarted.state.runner.resolve_api_key(endpoint) == "saved-a100"
    assert restarted.state.runner.resolve_api_key(ephemeral) == ""
    with TestClient(restarted) as client:
        client.post("/api/endpoints", json={**endpoint, "runtime_api_key": "old-override"})
        rotated = client.post("/api/endpoints", json={
            **endpoint, "runtime_api_key": "rotated-a100", "persist_api_key": True,
        })
        assert rotated.status_code == 200
        assert not rotated.json()["endpoint"]["has_temporary_key"]
        assert restarted.state.runner.resolve_api_key(endpoint) == "rotated-a100"
    recovered = create_app(path)
    assert recovered.state.runner.resolve_api_key(endpoint) == "rotated-a100"
    assert recovered.state.runner.resolve_api_key(rtx) == "saved-rtx"


def test_missing_encryption_key_reports_error_and_rolls_back_edits(tmp_path):
    path = tmp_path / "missing.db"
    endpoint = {"id": "saved", "name": "Original", "base_url": "http://model.test/v1", "model_name": "qwen3"}
    app = create_app(path)
    with TestClient(app) as client:
        client.post("/api/endpoints", json={
            **endpoint, "runtime_api_key": "original-secret", "persist_api_key": True,
        })
        key_file = app.state.db.credential_key_path
        master_key = key_file.read_bytes()
        key_file.unlink()
        listing = client.get("/api/endpoints")
        assert listing.status_code == 200
        saved = next(ep for ep in listing.json()["endpoints"] if ep["id"] == "saved")
        assert saved["has_saved_key"] and not saved["has_key"] and saved["key_error"]
        job = client.post("/api/eval/jobs", json={
            "name": "Missing credential", "endpoint_id": "saved", "sample_limit": 1,
        }).json()["job"]
        for _ in range(40):
            result = client.get(f"/api/eval/jobs/{job['job_id']}").json()["job"]
            if result["status"] == "paused":
                break
            time.sleep(0.05)
        assert result["status"] == "paused" and result["error_message"]
        failed = client.post("/api/endpoints", json={
            **endpoint, "name": "Should roll back", "runtime_api_key": "replacement", "persist_api_key": True,
        })
        assert failed.status_code == 400
        assert app.state.db.get_endpoint("saved")["name"] == "Original"
        assert not key_file.exists()
        key_file.write_bytes(master_key)
        assert app.state.runner.resolve_api_key(endpoint) == "original-secret"


def test_concurrent_credential_saves_share_one_encryption_key(tmp_path):
    path = tmp_path / "concurrent.db"
    stores = [EvalDB(path), EvalDB(path)]

    def save(index):
        endpoint = {"id": f"ep-{index}", "name": f"Model {index}",
                    "base_url": "http://model.test/v1", "model_name": "model"}
        stores[index % 2].upsert_endpoint(endpoint, api_key_to_save=f"secret-{index}")

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(save, range(8)))
    recovered = EvalDB(path)
    for index in range(8):
        assert recovered.get_saved_api_key(f"ep-{index}") == f"secret-{index}"
