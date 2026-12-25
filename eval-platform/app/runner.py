from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import time
import uuid
from typing import Any, Dict, List, Optional, Tuple

import httpx

from .datasets import get_prompt_template
from .db import EvalDB
from .resource_store import Trace, binding
from .parser import estimate_tokens, grade_code_sandbox, grade_math, grade_mcq, split_thinking

logger = logging.getLogger(__name__)


class EvalRunner:
    """Async evaluation queue with SSE telemetry, checkpoint resume, and position-swap LLM-as-a-Judge."""

    def __init__(
        self,
        db: EvalDB,
        gateway_metrics_url: str = "http://127.0.0.1:8083/metrics",
        scheduler_gpus_url: str = "http://127.0.0.1:8090/api/gpus",
        endpoint_concurrency: int = 2,
        endpoint_limits: Optional[Dict[str, int]] = None,
    ) -> None:
        if type(endpoint_concurrency) is not int or endpoint_concurrency < 1:
            raise ValueError("endpoint_concurrency must be a positive integer")
        self.db = db
        self.gateway_metrics_url = gateway_metrics_url
        self.scheduler_gpus_url = scheduler_gpus_url
        self._endpoint_concurrency = endpoint_concurrency
        self._endpoint_limits = dict(endpoint_limits or {})
        if any(type(n) is not int or not 1 <= n <= 16 for n in self._endpoint_limits.values()):
            raise ValueError("endpoint limits must be integers between 1 and 16")
        self._endpoint_slots: Dict[str, asyncio.Semaphore] = {}
        self._runtime_api_keys: Dict[str, str] = {}
        self._active_tasks: Dict[str, asyncio.Task[Any]] = {}
        self._queue_lock = asyncio.Lock()

    def endpoint_limit(self, endpoint_id: str) -> int:
        return self._endpoint_limits.get(endpoint_id, self._endpoint_concurrency)

    def _get_endpoint_slots(self, endpoint_id: str) -> asyncio.Semaphore:
        if endpoint_id not in self._endpoint_slots:
            limit = self.endpoint_limit(endpoint_id)
            self._endpoint_slots[endpoint_id] = asyncio.Semaphore(limit)
        return self._endpoint_slots[endpoint_id]

    def set_runtime_api_key(self, endpoint_id: str, api_key: str) -> None:
        if api_key.strip():
            self._runtime_api_keys[endpoint_id] = api_key.strip()

    def clear_runtime_api_key(self, endpoint_id: str) -> None:
        self._runtime_api_keys.pop(endpoint_id, None)

    def endpoint_key_status(self, endpoint: Dict[str, Any]) -> Dict[str, Any]:
        status = {
            "has_saved_key": self.db.has_saved_api_key(endpoint["id"]),
            "has_temporary_key": endpoint["id"] in self._runtime_api_keys,
        }
        try:
            status["has_key"] = bool(self.resolve_api_key(endpoint))
        except ValueError as exc:
            status["has_key"] = False
            status["key_error"] = str(exc)
        return status

    def resolve_api_key(self, endpoint: Dict[str, Any]) -> str:
        ep_id = endpoint["id"]
        if ep_id in self._runtime_api_keys:
            return self._runtime_api_keys[ep_id]
        saved_key = self.db.get_saved_api_key(ep_id)
        if saved_key:
            return saved_key
        env_name = (endpoint.get("api_key_env") or "").strip()
        if env_name and os.environ.get(env_name):
            return os.environ[env_name].strip()
        return os.environ.get("HETERO_BENCH_API_KEY", "").strip()

    def start_job_background(self, job_id: str) -> None:
        existing = self._active_tasks.get(job_id)
        if existing and not existing.done():
            return
        task = asyncio.create_task(self.run_job(job_id))
        self._active_tasks[job_id] = task

    def start_judge_background(self, judge_id: str) -> None:
        existing = self._active_tasks.get(judge_id)
        if existing and not existing.done():
            return
        task = asyncio.create_task(self.run_judge(judge_id))
        self._active_tasks[judge_id] = task

    def _require_job(self, job_id: str) -> Dict[str, Any]:
        job = self.db.get_job(job_id)
        if job is None:
            raise KeyError(job_id)
        return job

    def _job_is_active(self, job_id: str) -> bool:
        task = self._active_tasks.get(job_id)
        return task is not None and not task.done()

    async def pause_job(self, job_id: str) -> Dict[str, Any]:
        async with self._queue_lock:
            job = self._require_job(job_id)
            if job["status"] not in ("pending", "running", "paused"):
                raise ValueError("Only pending or running jobs can be paused")

            task = self._active_tasks.get(job_id)
            if job["status"] != "paused":
                self.db.update_job_status(
                    job_id, "paused", finished_at=time.time(), error_message="Paused by user; click Resume"
                )
                if task is not None and not task.done():
                    task.cancel()
            if task is not None and not task.done():
                await asyncio.shield(asyncio.gather(task, return_exceptions=True))
            return self._require_job(job_id)

    async def resume_job(self, job_id: str) -> Tuple[Dict[str, Any], int]:
        async with self._queue_lock:
            job = self._require_job(job_id)
            if job["status"] == "running" or self._job_is_active(job_id):
                raise ValueError("Job is already running")
            pending = self.db.get_pending_or_failed_samples(job_id)
            if pending:
                if not self.db.get_endpoint(job["endpoint_id"]):
                    raise ValueError(f"原端点已删除，请先恢复端点 {job['endpoint_id']} 再续跑。")
                self.db.update_job_status(job_id, "pending", error_message="")
                self.start_job_background(job_id)
                job = self._require_job(job_id)
            elif job["status"] == "paused":
                self.db.update_job_status(job_id, "completed", finished_at=time.time(), error_message="")
                job = self._require_job(job_id)
            return job, len(pending)

    async def delete_endpoint(self, endpoint_id: str, updated_at: Optional[float]) -> bool:
        async with self._queue_lock:
            if not self.db.delete_endpoint(endpoint_id, updated_at):
                return False
            self.clear_runtime_api_key(endpoint_id)
            return True

    async def delete_job(self, job_id: str) -> None:
        async with self._queue_lock:
            self._require_job(job_id)
            if self._job_is_active(job_id) or not self.db.delete_job(job_id):
                raise ValueError("Pause the job before deleting it")
            self._active_tasks.pop(job_id, None)

    async def run_job(self, job_id: str) -> None:
        """Execute pending/failed samples for a job (naturally supports checkpoint & resume)."""
        job = self.db.get_job(job_id)
        if not job:
            return
        trace = None
        if self.db.resources_enabled is True:
            try:
                with self.db._lock, self.db._connect() as conn:
                    conn.execute("BEGIN")
                    endpoint = conn.execute("SELECT * FROM endpoints WHERE id=?", (job["endpoint_id"],)).fetchone()
                    if endpoint:
                        endpoint = dict(endpoint)
                        trace = Trace(self.db, job, endpoint, binding(conn, endpoint))
            except Exception:
                logger.error("Resource binding unavailable for %s", job_id)
                endpoint = self.db.get_endpoint(job["endpoint_id"])
        else:
            endpoint = self.db.get_endpoint(job["endpoint_id"])
        if not endpoint:
            self.db.update_job_status(job_id, "failed", finished_at=time.time(), error_message="Endpoint not found")
            return

        pending = self.db.get_pending_or_failed_samples(job_id)
        if not pending:
            self.db.update_job_status(job_id, "completed", finished_at=time.time())
            return

        try:
            self.resolve_api_key(endpoint)
        except ValueError as exc:
            self.db.update_job_status(job_id, "paused", finished_at=time.time(), error_message=str(exc))
            return

        self.db.update_job_status(job_id, "running", started_at=time.time(), error_message="", trace=trace)
        job["_trace"] = trace
        reason = "failed"
        try:
            reason = await self._run_samples(job_id, job, endpoint, pending)
        except asyncio.CancelledError:
            reason = "cancelled"
            raise
        finally:
            if trace:
                await trace.finish(reason)

    async def _run_samples(self, job_id, job, endpoint, pending):
        params = job.get("sampling_params") or {}
        concurrency = max(1, min(16, int(params.get("concurrency", 2))))
        timeout_sec = float(params.get("timeout_sec", 180.0))
        tpl = get_prompt_template(job["prompt_template"])
        job_slots = asyncio.Semaphore(concurrency)
        endpoint_slots = self._get_endpoint_slots(endpoint["id"])
        endpoint_failure: Optional[str] = None

        async with httpx.AsyncClient(timeout=httpx.Timeout(timeout_sec, connect=15.0), trust_env=False) as client:
            async def _worker(sample: Dict[str, Any]) -> None:
                nonlocal endpoint_failure
                async with job_slots, endpoint_slots:
                    if endpoint_failure is not None:
                        return
                    failure = await self._eval_single_sample(client, job, endpoint, tpl, sample, timeout_sec)
                    if failure is not None and endpoint_failure is None:
                        endpoint_failure = failure

            # Wait for every worker to close its stream and release its slot on cancellation.
            results = await asyncio.gather(*(_worker(s) for s in pending), return_exceptions=True)
            for result in results:
                if isinstance(result, BaseException):
                    raise result

        refreshed = self.db.get_job(job_id)
        if not refreshed:
            return
        final_status = "completed" if refreshed["failed_samples"] == 0 else "paused"
        err_msg = endpoint_failure or (
            f"{refreshed['failed_samples']} sample(s) failed; click Resume to retry."
            if refreshed["failed_samples"] else ""
        )
        self.db.update_job_status(job_id, final_status, finished_at=time.time(), error_message=err_msg)
        return final_status

    async def _eval_single_sample(
        self,
        client: httpx.AsyncClient,
        job: Dict[str, Any],
        endpoint: Dict[str, Any],
        tpl: Dict[str, str],
        sample: Dict[str, Any],
        timeout_sec: float,
    ) -> Optional[str]:
        params = job.get("sampling_params") or {}
        thinking_mode = job.get("thinking_mode", "default")
        user_content = tpl["user"].format(question=sample["question"])
        if thinking_mode == "think":
            user_content = f"{user_content}\n/think"
        elif thinking_mode == "no_think":
            user_content = f"{user_content}\n/no_think"

        messages = [
            {"role": "system", "content": tpl["system"]},
            {"role": "user", "content": user_content},
        ]
        payload: Dict[str, Any] = {
            "model": endpoint["model_name"],
            "messages": messages,
            "temperature": float(params.get("temperature", 0.0)),
            "top_p": float(params.get("top_p", 1.0)),
            "max_tokens": int(params.get("max_tokens", 1024)),
            "stream": True,
            "stream_options": {"include_usage": True},
        }
        if params.get("seed") is not None:
            payload["seed"] = int(params["seed"])
        if thinking_mode in ("think", "no_think"):
            payload["chat_template_kwargs"] = {"enable_thinking": thinking_mode == "think"}

        req_id = f"eval-{job['job_id'][:8]}-{sample['sample_id']}-{uuid.uuid4().hex[:6]}"
        headers = {
            "Content-Type": "application/json",
            "X-Request-ID": req_id,
        }
        api_key = self.resolve_api_key(endpoint)
        if api_key:
            headers["Authorization"] = f"Bearer {api_key}"

        url = f"{endpoint['base_url'].rstrip('/')}/chat/completions"
        self.db.save_sample_result(
            job["job_id"], sample["sample_id"], {"status": "pending", "request_id": req_id}
        )
        logger.info(
            "Dispatching evaluation sample request_id=%s job_id=%s endpoint_id=%s timeout_sec=%s",
            req_id, job["job_id"], endpoint["id"], timeout_sec,
        )
        start_t = time.perf_counter()
        first_token_t: Optional[float] = None
        last_token_t: Optional[float] = None
        chunks: List[str] = []
        reasoning_chunks: List[str] = []
        http_headers_received = False
        stream_complete = False
        usage_tokens: Optional[int] = None

        trace = job.get("_trace")

        accepted_attempt = None
        finish_reason = None
        energy_input = visible_t = None

        async def read_stream() -> Optional[Tuple[int, str]]:
            nonlocal accepted_attempt
            if not trace:
                return await consume_stream()
            async with trace.attempt(sample["sample_id"]) as attempt:
                accepted_attempt = attempt
                return await consume_stream()

        async def consume_stream() -> Optional[Tuple[int, str]]:
            nonlocal first_token_t, last_token_t, http_headers_received, stream_complete, usage_tokens, finish_reason
            nonlocal energy_input, visible_t
            async with client.stream("POST", url, json=payload, headers=headers) as resp:
                http_headers_received = True
                if trace and 200 <= resp.status_code < 300:
                    trace.counts["opened"] += 1
                if resp.status_code != 200:
                    body = (await resp.aread()).decode("utf-8", errors="replace")
                    return resp.status_code, body

                async for line in resp.aiter_lines():
                    line = line.strip()
                    if not line or not line.startswith("data:"):
                        continue
                    data_str = line[len("data:") :].strip()
                    if data_str == "[DONE]":
                        stream_complete = True
                        if trace:
                            trace.counts["completed"] += 1
                        break
                    try:
                        event = json.loads(data_str)
                    except json.JSONDecodeError:
                        continue
                    if isinstance(event.get("usage"), dict):
                        incoming = event["usage"].get("prompt_tokens")
                        if type(incoming) is int and incoming >= 0:
                            energy_input = incoming
                        reported = event["usage"].get("completion_tokens")
                        if type(reported) is int and reported >= 0:
                            usage_tokens = reported
                    choices = event.get("choices") or []
                    if not choices:
                        continue
                    finish_reason = choices[0].get("finish_reason") or finish_reason
                    delta = choices[0].get("delta") or {}
                    rc = delta.get("reasoning_content")
                    content = delta.get("content")
                    if rc or content:
                        last_token_t = time.perf_counter()
                        if first_token_t is None:
                            first_token_t = last_token_t
                    if rc:
                        reasoning_chunks.append(str(rc))
                    if content:
                        visible_t = visible_t or last_token_t
                        chunks.append(str(content))
            return None

        async def request_stream() -> Optional[Tuple[int, str]]:
            nonlocal http_headers_received
            error = await read_stream()
            if error is not None and error[0] == 400 and "stream_options" in error[1].lower():
                logger.info("Retrying without stream_options request_id=%s", req_id)
                payload.pop("stream_options")
                http_headers_received = False
                return await read_stream()
            return error

        def save_failure(error_type: str, raw_output: str) -> None:
            latency_ms = (time.perf_counter() - start_t) * 1000.0
            self.db.save_sample_result(
                job["job_id"],
                sample["sample_id"],
                {
                    "raw_output": raw_output,
                    "error_type": error_type,
                    "ttft_ms": round((first_token_t - start_t) * 1000.0, 2) if first_token_t is not None else 0.0,
                    "latency_ms": round(latency_ms, 2),
                    "stream_complete": False,
                    "request_id": req_id,
                    "status": "failed",
                },
            )

        try:
            # The HTTP client's read timeout resets whenever upstream sends bytes.
            stream_task = asyncio.create_task(request_stream())
            try:
                done, _ = await asyncio.wait((stream_task,), timeout=timeout_sec)
                if not done:
                    raise asyncio.TimeoutError
                http_error = stream_task.result()
            finally:
                if not stream_task.done():
                    stream_task.cancel()
                await asyncio.gather(stream_task, return_exceptions=True)
            if http_error is not None:
                status, body = http_error
                save_failure(f"http_{status}", f"[HTTP {status}] {body[:400]}")
                if status in (401, 403):
                    return f"端点鉴权失败（HTTP {status}）。核对该端点的 API Key 和权限后断点续跑。"
                return None

            end_t = time.perf_counter()
            latency_ms = (end_t - start_t) * 1000.0
            ttft_ms = ((first_token_t - start_t) * 1000.0) if first_token_t else latency_ms

            content_text = "".join(chunks)
            if reasoning_chunks:
                raw_output = f"<think>\n{''.join(reasoning_chunks)}\n</think>\n{content_text}"
            else:
                raw_output = content_text

            think_content, final_answer = split_thinking(raw_output)
            think_tokens = estimate_tokens(think_content) if think_content else 0
            token_source = "usage" if usage_tokens is not None else "estimated"
            output_tokens = usage_tokens if usage_tokens is not None else estimate_tokens(raw_output)
            decode_sec = max(0.001, (end_t - (first_token_t or start_t)))
            tps = output_tokens / decode_sec if output_tokens > 0 else 0.0

            if job["task_type"] == "math":
                passed, extracted, err_type = grade_math(
                    raw_output, sample["reference_answer"], stream_complete=stream_complete
                )
            elif job["task_type"] == "mcq":
                passed, extracted, err_type = grade_mcq(
                    raw_output, sample["reference_answer"], stream_complete=stream_complete
                )
            elif stream_complete:
                sandbox_mode = params.get("sandbox_mode", "docker" if job.get("dataset_version") == "custom-jsonl" else "subprocess")
                passed, extracted, err_type = await asyncio.to_thread(
                    grade_code_sandbox, raw_output, sample["reference_answer"], sandbox_mode=sandbox_mode
                )
            else:
                passed, extracted, err_type = False, None, "stream_incomplete"

            sample_status = "completed" if stream_complete and err_type != "sandbox_unavailable" else "failed"
            tpot_ms = None
            if (
                sample_status == "completed"
                and usage_tokens is not None and usage_tokens > 1
                and first_token_t is not None and last_token_t is not None
                and last_token_t > first_token_t
            ):
                tpot_ms = (last_token_t - first_token_t) * 1000.0 / (usage_tokens - 1)
            self.db.save_sample_result(
                job["job_id"],
                sample["sample_id"],
                {
                    "raw_output": raw_output,
                    "think_content": think_content,
                    "final_answer": final_answer,
                    "extracted_answer": extracted or "",
                    "rule_passed": passed,
                    "error_type": err_type if stream_complete else "stream_incomplete",
                    "ttft_ms": round(ttft_ms, 2),
                    "tpot_ms": tpot_ms,
                    "latency_ms": round(latency_ms, 2),
                    "output_tokens": output_tokens,
                    "token_source": token_source,
                    "think_tokens": think_tokens,
                    "tps": round(tps, 2),
                    "stream_complete": stream_complete,
                    "request_id": req_id,
                    "status": sample_status,
                },
            )
            if accepted_attempt is not None and sample_status == "completed":
                accepted_attempt.update(status="ok", tokens=usage_tokens, finish=finish_reason,
                                        passed=passed, input_tokens=energy_input,
                                        visible=(visible_t-start_t)*1000 if visible_t else None,
                                        ttft=ttft_ms if first_token_t is not None else None, tpot=tpot_ms)
            if err_type == "sandbox_unavailable":
                return "Docker 沙箱不可用。请启动 Docker 并准备本地 Python 镜像后续跑。"
        except asyncio.TimeoutError:
            save_failure("total_timeout", f"[TOTAL TIMEOUT after {timeout_sec:g}s]")
        except httpx.TimeoutException:
            save_failure("timeout", "[TIMEOUT]")
        except (httpx.ConnectError, httpx.RemoteProtocolError, httpx.ReadError) as exc:
            save_failure("client_error", f"[ERROR] {type(exc).__name__}: {exc}")
            if not http_headers_received:
                return f"{endpoint['base_url']} 未返回 HTTP 响应。恢复端点或端口转发后断点续跑。"
        except Exception as exc:
            save_failure("client_error", f"[ERROR] {type(exc).__name__}: {exc}")
        return None

    # --- LLM-as-a-Judge with Position-Swap Bias Check ---
    async def run_judge(self, judge_id: str) -> None:
        run = self.db.get_judge_run(judge_id)
        if not run:
            return
        judge_ep = self.db.get_endpoint(run["judge_endpoint_id"])
        if not judge_ep:
            self.db.update_judge_status(judge_id, "failed", finished_at=time.time(), error_message="Judge endpoint not found")
            return

        try:
            self.resolve_api_key(judge_ep)
        except ValueError as exc:
            self.db.update_judge_status(judge_id, "failed", finished_at=time.time(), error_message=str(exc))
            return

        res_a = {r["sample_id"]: r for r in self.db.get_job_results(run["job_a_id"])}
        res_b = {r["sample_id"]: r for r in self.db.get_job_results(run["job_b_id"])}
        common_ids = sorted(set(res_a.keys()) & set(res_b.keys()))
        if not common_ids:
            self.db.update_judge_status(judge_id, "failed", finished_at=time.time(), error_message="No overlapping samples")
            return

        self.db.update_judge_status(judge_id, "running", error_message="")
        swap_check = bool(run["swap_check"])
        sem = asyncio.Semaphore(2)

        async with httpx.AsyncClient(timeout=httpx.Timeout(120.0, connect=15.0), trust_env=False) as client:
            async def _judge_one(sid: str) -> None:
                async with sem:
                    ra, rb = res_a[sid], res_b[sid]
                    fwd_win, fwd_reason = await self._call_judge_pair(
                        client, judge_ep, ra["question"], ra["reference_answer"], ra["final_answer"] or ra["raw_output"], rb["final_answer"] or rb["raw_output"]
                    )
                    if swap_check:
                        rev_raw_win, rev_reason = await self._call_judge_pair(
                            client, judge_ep, ra["question"], ra["reference_answer"], rb["final_answer"] or rb["raw_output"], ra["final_answer"] or ra["raw_output"]
                        )
                        # Map swapped judgment back to original A/B frame
                        rev_mapped = {"A": "B", "B": "A", "TIE": "TIE"}.get(rev_raw_win, "TIE")
                        consistent = fwd_win == rev_mapped
                        final_win = fwd_win if consistent else "TIE"
                    else:
                        rev_mapped = fwd_win
                        rev_reason = "(swap check disabled)"
                        consistent = True
                        final_win = fwd_win

                    pa, pb = bool(ra["rule_passed"]), bool(rb["rule_passed"])
                    if pa and not pb:
                        rule_diff = "A_ONLY"
                        rule_agreed: Optional[int] = 1 if final_win == "A" else 0
                    elif pb and not pa:
                        rule_diff = "B_ONLY"
                        rule_agreed = 1 if final_win == "B" else 0
                    elif pa and pb:
                        rule_diff = "BOTH_PASS"
                        rule_agreed = None
                    else:
                        rule_diff = "BOTH_FAIL"
                        rule_agreed = None

                    self.db.save_judge_pair(
                        judge_id,
                        {
                            "sample_id": sid,
                            "forward_winner": fwd_win,
                            "reverse_winner": rev_mapped,
                            "final_winner": final_win,
                            "consistent": consistent,
                            "rule_diff": rule_diff,
                            "rule_agreed": rule_agreed,
                            "forward_reason": fwd_reason,
                            "reverse_reason": rev_reason,
                        },
                    )

            await asyncio.gather(*(_judge_one(sid) for sid in common_ids))

        self.db.update_judge_status(judge_id, "completed", finished_at=time.time())

    async def _call_judge_pair(
        self,
        client: httpx.AsyncClient,
        judge_ep: Dict[str, Any],
        question: str,
        reference: str,
        ans_first: str,
        ans_second: str,
    ) -> Tuple[str, str]:
        system_prompt = (
            "You are a strict, impartial LLM evaluation judge. Compare Response A and Response B against "
            "the Problem and Reference Answer. Prioritize mathematical/logical correctness over verbosity. "
            "Respond strictly in JSON: {\"winner\": \"A\" | \"B\" | \"TIE\", \"reason\": \"short explanation\"}."
        )
        user_prompt = (
            f"Problem:\n{question}\n\n"
            f"Reference Answer / Tests:\n{reference[:600]}\n\n"
            f"--- Response A ---\n{ans_first[:1800]}\n\n"
            f"--- Response B ---\n{ans_second[:1800]}\n\n"
            "Return JSON with keys winner (A, B, or TIE) and reason."
        )
        payload = {
            "model": judge_ep["model_name"],
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
            "temperature": 0.0,
            "max_tokens": 256,
            "stream": False,
        }
        headers = {"Content-Type": "application/json"}
        api_key = self.resolve_api_key(judge_ep)
        if api_key:
            headers["Authorization"] = f"Bearer {api_key}"

        url = f"{judge_ep['base_url'].rstrip('/')}/chat/completions"
        try:
            async with self._get_endpoint_slots(judge_ep["id"]):
                resp = await client.post(url, json=payload, headers=headers)
            if resp.status_code != 200:
                return "TIE", f"Judge HTTP {resp.status_code}"
            data = resp.json()
            text = (data.get("choices") or [{}])[0].get("message", {}).get("content", "")
            return _parse_judge_verdict(text)
        except Exception as exc:
            return "TIE", f"Judge error: {exc}"

    async def probe_infra(self) -> Dict[str, Any]:
        """Probe live HeteroAI Go Gateway (/metrics) and Go GPU Scheduler (/api/gpus)."""
        result: Dict[str, Any] = {
            "gateway": {"online": False, "url": self.gateway_metrics_url, "outcomes": {}},
            "scheduler": {"online": False, "url": self.scheduler_gpus_url, "gpus": []},
        }
        async with httpx.AsyncClient(timeout=2.5, trust_env=False) as client:
            try:
                r = await client.get(self.gateway_metrics_url)
                if r.status_code == 200:
                    outcomes: Dict[str, int] = {}
                    for line in r.text.splitlines():
                        m = re.match(r'hetero_gateway_requests_total\{outcome="([^"]+)"\}\s+(\d+)', line.strip())
                        if m:
                            outcomes[m.group(1)] = int(m.group(2))
                    result["gateway"] = {"online": True, "url": self.gateway_metrics_url, "outcomes": outcomes}
            except Exception:
                pass

            try:
                r = await client.get(self.scheduler_gpus_url)
                if r.status_code == 200:
                    data = r.json()
                    gpus = data.get("gpus", data) if isinstance(data, dict) else data
                    result["scheduler"] = {"online": True, "url": self.scheduler_gpus_url, "gpus": gpus}
            except Exception:
                pass
        return result


def _parse_judge_verdict(text: str) -> Tuple[str, str]:
    _, cleaned = split_thinking(text)
    target = cleaned or text
    # Try JSON extraction first
    m = re.search(r"\{.*\}", target, re.DOTALL)
    if m:
        try:
            obj = json.loads(m.group(0))
            w = str(obj.get("winner", "TIE")).strip().upper()
            if w in ("A", "B", "TIE"):
                return w, str(obj.get("reason", ""))[:300]
        except json.JSONDecodeError:
            pass
    # Regex fallback
    m2 = re.search(r'"?winner"?\s*[:=]\s*"?(A|B|TIE)"?', target, re.IGNORECASE)
    if m2:
        return m2.group(1).upper(), target[:250]
    return "TIE", target[:250]
