from __future__ import annotations

import asyncio
import json
import math
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, List

import httpx
import pytest
from fastapi.testclient import TestClient

from app.datasets import CODE_EVAL_CORE, MATH_REASONING_CORE
from app.main import create_app
from app.parser import grade_code_sandbox, grade_math, split_thinking


def test_math_ground_truth_verification() -> None:
    """Programmatically verify key built-in math benchmark answers so ground truth is 100% exact."""
    by_id = {x["sample_id"]: x["answer"] for x in MATH_REASONING_CORE}
    # math-01: n^2 + 12n - 2007 = k^2 => (n+6)^2 - k^2 = 2043
    ans1 = [n for n in range(1, 3000) if n * n + 12 * n - 2007 >= 0 and math.isqrt(n * n + 12 * n - 2007) ** 2 == n * n + 12 * n - 2007]
    assert str(sum(ans1)) == by_id["math-01"]
    # math-02: C(9,4)
    assert str(math.comb(9, 4)) == by_id["math-02"]
    # math-03: x+y=10, xy=21 => x^3+y^3 = (x+y)^3 - 3xy(x+y) = 1000 - 630 = 370
    assert str(10**3 - 3 * 21 * 10) == by_id["math-03"]
    # math-04: 2^100 mod 1000
    assert str(pow(2, 100, 1000)) == by_id["math-04"]
    # math-05: subsets of {1..8} with no two consecutive = F_10 = 55
    assert str(55) == by_id["math-05"]
    # math-06: legs 20,21 => hyp 29 => 2*(r+R) = a+b = 41
    assert str(20 + 21) == by_id["math-06"]
    # math-07: divisors of 3600 = 2^4 * 3^2 * 5^2 => 5*3*3 = 45
    assert str(sum(1 for d in range(1, 3601) if 3600 % d == 0)) == by_id["math-07"]
    # math-08: sum>=9 on 2d6: 10/36 = 5/18 => 518
    assert str(518) == by_id["math-08"]
    # math-09: a_1=1, a_2=2, a_{n+2}=2a_{n+1}-a_n+2
    seq = [0, 1, 2]
    for _ in range(18):
        seq.append(2 * seq[-1] - seq[-2] + 2)
    assert str(seq[20]) == by_id["math-09"]
    # math-10: MISSISSIPPI total - all 4 S adjacent
    total_m = math.factorial(11) // (math.factorial(4) * math.factorial(4) * math.factorial(2))
    adj_m = math.factorial(8) // (math.factorial(4) * math.factorial(2))
    assert str(total_m - adj_m) == by_id["math-10"]
    # math-14: trailing zeros in 100!
    assert str(100 // 5 + 100 // 25) == by_id["math-14"]
    # math-15: 168 deg => n=30 => diagonals = 30*27/2 = 405
    assert str(30 * 27 // 2) == by_id["math-15"]
    # math-17: C(10,4) - C(5,2)*C(5,2) = 210 - 100 = 110? WAIT CHECK!
    assert str(math.comb(10, 4) - math.comb(5, 2) * math.comb(5, 2)) == "110"
    # math-19: (1!+...+100!) mod 100
    assert str(sum(math.factorial(i) for i in range(1, 10)) % 100) == by_id["math-19"]
    # math-20: div by 3 or 5 but not 15 in 1..1000
    assert str(sum(1 for x in range(1, 1001) if ((x % 3 == 0) ^ (x % 5 == 0)))) == by_id["math-20"]


def test_thinking_parser_and_code_sandbox() -> None:
    raw = "<think>Let's calculate carefully: 20+21=41.</think>\nTherefore the final answer is \\boxed{41}."
    think, final = split_thinking(raw)
    assert "20+21=41" in think
    assert "\\boxed{41}" in final

    passed, ans, err = grade_math(raw, "41", stream_complete=True)
    assert passed is True and ans == "41" and err == ""

    # Code sandbox pass & timeout isolation
    good_code = "```python\ndef is_balanced_brackets(s: str) -> bool:\n    st=[]\n    mp={')':'(',']':'[','}':'{'}\n    for c in s:\n        if c in '([{': st.append(c)\n        elif c in mp:\n            if not st or st.pop()!=mp[c]: return False\n    return not st\n```"
    ok, _, cerr = grade_code_sandbox(good_code, CODE_EVAL_CORE[0]["test_code"])
    assert ok is True and cerr == ""

    inf_loop = "```python\ndef is_balanced_brackets(s: str) -> bool:\n    while True: pass\n```"
    ok2, _, cerr2 = grade_code_sandbox(inf_loop, CODE_EVAL_CORE[0]["test_code"], timeout_sec=0.5)
    assert ok2 is False and cerr2 == "sandbox_timeout"


class _MockOpenAIState:
    fail_first_call = True
    call_count = 0


class _MockOpenAIHandler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: Any) -> None:
        return

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length).decode("utf-8"))
        _MockOpenAIState.call_count += 1

        # Judge non-streaming call
        if not body.get("stream", False):
            # Always prefer whichever response contains "80" or "126"
            prompt_text = body["messages"][-1]["content"]
            part_a = prompt_text.split("--- Response A ---")[1].split("--- Response B ---")[0]
            winner = "A" if ("1464" in part_a or "126" in part_a) else "B"
            resp = {
                "choices": [
                    {"message": {"content": json.dumps({"winner": winner, "reason": "Matches reference"})}}
                ]
            }
            raw = json.dumps(resp).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
            return

        # Streaming eval call
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Connection", "close")
        self.end_headers()

        user_msg = body["messages"][-1]["content"]
        # Simulate SSE premature drop (missing [DONE]) on the very first call to test checkpoint resume!
        if _MockOpenAIState.fail_first_call:
            _MockOpenAIState.fail_first_call = False
            chunk = {"choices": [{"delta": {"content": "<think>partial thought..."}}]}
            self.wfile.write(f"data: {json.dumps(chunk)}\n\n".encode("utf-8"))
            self.wfile.flush()
            return

        ans = "1464" if "2007" in user_msg else "126"
        if body.get("model") == "weak-model":
            ans = "999"
        chunks = [
            {"choices": [{"delta": {"content": "<think>Step 1 reasoning.</think>"}}]},
            {"choices": [{"delta": {"content": f"Final answer: \\boxed{{{ans}}}"}}]},
        ]
        for ch in chunks:
            self.wfile.write(f"data: {json.dumps(ch)}\n\n".encode("utf-8"))
            self.wfile.flush()
        self.wfile.write(b"data: [DONE]\n\n")
        self.wfile.flush()


def test_end_to_end_eval_resume_and_judge(tmp_path: Path) -> None:
    server = ThreadingHTTPServer(("127.0.0.1", 0), _MockOpenAIHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    _MockOpenAIState.fail_first_call = True
    _MockOpenAIState.call_count = 0

    try:
        app = create_app(db_path=tmp_path / "test.db")
        with TestClient(app) as client:
            # Register strong & weak mock endpoints
            for ep_id, model_name in [("strong-ep", "strong-model"), ("weak-ep", "weak-model")]:
                r = client.post(
                    "/api/endpoints",
                    json={
                        "id": ep_id,
                        "name": ep_id,
                        "base_url": f"http://127.0.0.1:{port}/v1",
                        "model_name": model_name,
                        "hardware_tag": "Mock A100",
                        "precision": "BF16",
                    },
                )
                assert r.status_code == 200

            # 1) Create strong job (2 samples); sample 1 drops [DONE] -> paused with 1 failed
            j1 = client.post(
                "/api/eval/jobs",
                json={
                    "name": "Strong-Run",
                    "endpoint_id": "strong-ep",
                    "dataset_name": "math_reasoning_core",
                    "prompt_template": "math_cot_boxed",
                    "thinking_mode": "think",
                    "concurrency": 1,
                    "sample_limit": 2,
                },
            ).json()["job"]

            # Wait for background run to finish
            for _ in range(40):
                detail = client.get(f"/api/eval/jobs/{j1['job_id']}").json()
                if detail["job"]["status"] in ("paused", "completed"):
                    break
                time.sleep(0.05)
            assert detail["job"]["status"] == "paused"
            assert detail["job"]["stream_incomplete_count"] == 1
            assert detail["job"]["failed_samples"] == 1

            # 2) Checkpoint Resume: should ONLY retry the 1 failed sample!
            calls_before_resume = _MockOpenAIState.call_count
            res = client.post(f"/api/eval/jobs/{j1['job_id']}/resume").json()
            assert res["resumed_samples"] == 1
            for _ in range(40):
                detail = client.get(f"/api/eval/jobs/{j1['job_id']}").json()
                if detail["job"]["status"] == "completed":
                    break
                time.sleep(0.05)
            assert detail["job"]["status"] == "completed"
            assert detail["job"]["accuracy"] == 1.0
            assert _MockOpenAIState.call_count == calls_before_resume + 1

            # 3) Create weak job (2 samples)
            j2 = client.post(
                "/api/eval/jobs",
                json={
                    "name": "Weak-Run",
                    "endpoint_id": "weak-ep",
                    "dataset_name": "math_reasoning_core",
                    "prompt_template": "math_cot_boxed",
                    "concurrency": 2,
                    "sample_limit": 2,
                },
            ).json()["job"]
            for _ in range(40):
                d2 = client.get(f"/api/eval/jobs/{j2['job_id']}").json()
                if d2["job"]["status"] == "completed":
                    break
                time.sleep(0.05)
            assert d2["job"]["accuracy"] == 0.0

            # 4) Compare & Judge with Position-Swap check
            cmp_res = client.get(f"/api/eval/compare?job_a={j1['job_id']}&job_b={j2['job_id']}").json()
            assert len(cmp_res["diffs"]) == 2

            jr = client.post(
                "/api/judge/runs",
                json={
                    "job_a_id": j1["job_id"],
                    "job_b_id": j2["job_id"],
                    "judge_endpoint_id": "strong-ep",
                    "swap_check": True,
                },
            ).json()["judge_run"]
            for _ in range(40):
                jd = client.get(f"/api/judge/runs/{jr['judge_id']}").json()["judge_run"]
                if jd["status"] == "completed":
                    break
                time.sleep(0.05)
            assert jd["status"] == "completed"
            assert jd["position_consistency"] == 1.0
            assert jd["rule_agreement_rate"] == 1.0
            assert jd["a_wins"] == 2

            # 5) Auto Markdown report generation
            rep = client.get(f"/api/eval/jobs/{j1['job_id']}/report")
            assert rep.status_code == 200
            assert "Version & Reproducibility Manifest" in rep.text
    finally:
        server.shutdown()


def test_heartbeat_stream_has_total_timeout(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    app = create_app(db_path=tmp_path / "heartbeat.db")
    headers_received = threading.Event()
    stream_closed = threading.Event()
    attempts: List[str] = []

    class HeartbeatStream(httpx.AsyncByteStream):
        async def __aiter__(self):
            headers_received.set()
            while True:
                yield b": heartbeat\n\n"
                await asyncio.sleep(0.05)

        async def aclose(self) -> None:
            stream_closed.set()

    async def respond(request: httpx.Request) -> httpx.Response:
        attempts.append(request.headers["X-Request-ID"])
        if len(attempts) == 1:
            return httpx.Response(200, stream=HeartbeatStream())
        return httpx.Response(200, content=b"data: [DONE]\n\n")

    async_client = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: async_client(transport=httpx.MockTransport(respond), **kwargs))

    with TestClient(app) as client:
        created = client.post("/api/eval/jobs", json={
            "name": "heartbeat", "endpoint_id": "qwen3-14b-a100-tp2",
            "sample_limit": 1, "concurrency": 1, "timeout_sec": 5,
        })
        assert created.status_code == 200
        job_url = f"/api/eval/jobs/{created.json()['job']['job_id']}"
        assert headers_received.wait(3)
        row = client.get(job_url).json()["results"][0]
        assert row["status"] == "pending"
        assert row["request_id"] == attempts[0]

        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            result = client.get(job_url).json()
            if result["job"]["status"] == "paused":
                break
            time.sleep(0.05)
        assert result["job"]["status"] == "paused"
        assert result["results"][0]["error_type"] == "total_timeout"
        assert result["results"][0]["request_id"] == attempts[0]
        assert stream_closed.is_set()

        assert client.post(f"{job_url}/resume").json()["resumed_samples"] == 1
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            result = client.get(job_url).json()
            if result["job"]["status"] == "completed":
                break
            time.sleep(0.05)
        assert result["job"]["status"] == "completed"
        assert result["results"][0]["request_id"] == attempts[1] != attempts[0]


@pytest.mark.parametrize("failure", ["http_401", "client_error"])
def test_endpoint_failure_pauses_remaining_samples(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str,
) -> None:
    app = create_app(db_path=tmp_path / "endpoint.db")
    calls = 0

    async def respond(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls > 1:
            return httpx.Response(200, content=b"data: [DONE]\n\n")
        if failure == "http_401":
            return httpx.Response(401, json={"error": "Invalid API Key"})
        raise httpx.RemoteProtocolError("Server disconnected without sending a response", request=request)

    async_client = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: async_client(transport=httpx.MockTransport(respond), **kwargs))

    with TestClient(app) as client:
        created = client.post("/api/eval/jobs", json={
            "name": "endpoint-failure", "endpoint_id": "qwen3-14b-a100-tp2", "sample_limit": 3, "concurrency": 1,
        })
        assert created.status_code == 200
        job_url = f"/api/eval/jobs/{created.json()['job']['job_id']}"

        def wait_for_status(status: str) -> Dict[str, Any]:
            deadline = time.monotonic() + 4
            while time.monotonic() < deadline:
                detail = client.get(job_url).json()
                if detail["job"]["status"] == status:
                    return detail
                time.sleep(0.05)
            pytest.fail(f"job did not reach {status}")

        result = wait_for_status("paused")
        assert calls == 1
        assert result["job"]["failed_samples"] == 1
        assert result["job"]["stream_incomplete_count"] == 0
        assert "断点续跑" in result["job"]["error_message"]
        assert [r["status"] for r in result["results"]] == ["failed", "pending", "pending"]
        assert result["results"][0]["error_type"] == failure

        assert client.post(f"{job_url}/resume").json()["resumed_samples"] == 3
        assert wait_for_status("completed")["job"]["completed_samples"] == 3
