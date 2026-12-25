import asyncio
import json
import random
import time
import uuid
from collections import deque
from time import perf_counter

import httpx

from .datasets import format_question
from .parser import grade_math, grade_mcq, split_thinking
from .perf_plan import stats
from .perf_gpu import TelemetrySession


def messages(plan, source, i, warm, size=None, stage=0):
    w, g = plan.workload, plan.generation
    if warm:
        return "warm", "", [{"role": "user", "content": "Reply OK"}]
    if w.kind == "synthetic":
        # Reproducible approximate input, never assume this is the true tokenizer.
        words = "sea sun red lake road cat dog star rain snow wind tree".split()
        length = size or w.input_tokens
        k = int(w.shared_prefix*length)
        content = random.Random(g.seed).choices(words, k=k)
        seed=f"{g.seed}:{stage}:{i}" if size else g.seed+i+1
        content.extend(random.Random(seed).choices(words, k=length-k))
        return str(i), "", [{"role":"user", "content":" ".join(content)+"\nSummarize the sequence in detail."}]
    ds, template = source
    row = ds["samples"][i % ds["count"]]
    question = template["user"].format(question=format_question(row))
    if g.thinking_mode != "default":
        question += "\n/"+g.thinking_mode
    return row["sample_id"], str(row.get("answer","")), [
        {"role":"system","content":template["system"]}, {"role":"user","content":question}]


async def stream(client, endpoint, key, plan, msg, r, clock):
    g = plan.generation
    payload = dict(model=endpoint["model_name"], messages=msg, stream=True,
                   stream_options={"include_usage":True}, temperature=g.temperature,
                   seed=g.seed, top_p=g.top_p, max_tokens=8 if r["warm"] else g.max_tokens)
    if g.thinking_mode != "default":
        payload["chat_template_kwargs"] = {"enable_thinking":g.thinking_mode == "think"}
    headers = {"X-Request-ID":r["request_id"]}
    if key:
        headers["Authorization"] = "Bearer "+key
    parts = []
    r["status"] = "incomplete"
    async with client.stream("POST", endpoint["base_url"].rstrip("/")+"/chat/completions",
                             headers=headers, json=payload) as resp:
        r["http"] = resp.status_code
        if resp.status_code != 200:
            r["status"] = "http_"+str(resp.status_code)
            return ""
        async for line in resp.aiter_lines():
            if not line.startswith("data:"):
                continue
            data = line[5:].strip()
            if data == "[DONE]":
                r["status"] = "ok" if "first" in r else "empty"
                break
            event = json.loads(data)
            if "error" in event:
                r["status"] = "upstream_error"
                break
            usage = event.get("usage") or {}
            for k, field in (("completion_tokens","tokens"), ("prompt_tokens","input_tokens")):
                if type(usage.get(k)) is int and usage[k] >= 0:
                    r[field] = usage[k]
            for choice in event.get("choices") or []:
                if choice.get("finish_reason"):
                    r["finish"] = choice["finish_reason"]
                delta = choice.get("delta") or {}
                if delta.get("content") or delta.get("reasoning_content"):
                    t = clock()
                    r.setdefault("first",t)
                    r["last"] = t
                    if delta.get("content"):
                        r.setdefault("body",t)
                        parts.append(delta["content"])
    return "".join(parts)


def timings(r, end):
    r["end"] = end
    r["latency"] = (end-r["start"])*1000
    if "body" in r:
        r["visible"] = (r["body"]-r["start"])*1000
    if "first" in r:
        r["ttft"] = (r["first"]-r["start"])*1000
        span = r["last"]-r["first"]
        if span > 0 and (r.get("tokens") or 0) > 1:
            r["tpot"] = 1000*span/(r["tokens"]-1)
            r["tps"] = 1000/r["tpot"]


class Run:
    def __init__(self, center, job, plan, endpoint, key, source):
        self.center, self.job, self.plan = center, job, plan
        self.endpoint, self.key, self.source = endpoint, key, source
        self.energy_snapshot = None
        self.halt = asyncio.Event()
        self.permit = asyncio.Event()
        self.permit.set()
        self.telemetry=TelemetrySession(self) if plan.telemetry.source else None
        self.done = asyncio.Event()
        self.workers = set()
        self.recent = deque(maxlen=100)
        self.live = dict(active=0, phase="starting")
        self.rows = []
        self.epoch = None
        self.started = perf_counter()
        self.reason = ""
        self.result = ""
        self.block = ""

    def elapsed(self):
        return self.job["used_s"] + perf_counter()-self.started

    def stop(self, result, reason, cancel=False):
        if self.result in ("stopped","protected","failed"):
            return
        self.result, self.reason = result, reason
        self.permit.set()
        self.halt.set()
        self.job["state"] = "pausing" if result=="paused" else "stopping"
        self.center.save(self.job, reason)
        if cancel:
            for task in self.workers:
                if task != asyncio.current_task():
                    task.cancel()

    def budget(self):
        b = self.plan.budget
        if self.plan.window_end and time.time() >= self.plan.window_end:
            self.stop("protected", "维护窗口结束", True)
        elif self.elapsed() >= b.max_runtime_s or self.job["spent"] >= b.max_requests:
            self.stop("budget","运行预算已用完")
        elif b.max_output_tokens and self.job["tokens"] >= b.max_output_tokens:
            self.stop("budget","累计输出量达到软上限")
        return self.halt.is_set()

    def protect(self, r):
        status = r["status"]
        if status == "cancelled":
            return
        self.recent.append(status)
        if status in ("http_401","http_403","http_404") or (r["warm"] and status!="ok"):
            self.stop("protected","鉴权、路由或预热失败 "+status, True)
        tail = list(self.recent)[-3:]
        if len(tail)==3 and (all(s.startswith("http_5") for s in tail)
                             or len(set(tail))==1 and status in ("timeout","connect")):
            self.stop("protected","连续三次服务异常 "+status, True)
        if len(self.recent)==100 and 100-self.recent.count("ok") > self.plan.failure_limit_pct:
            self.block = "失败率超过阈值，禁止升档"

    async def request(self, client, i, warm):
        ready = perf_counter()
        size=self.live.get("target_input")
        sid, answer, msg = messages(self.plan,self.source,i,warm,size,self.live["stage"])
        if self.budget():
            return
        if self.epoch is None:
            self.epoch = perf_counter()
            self.live["started_at"] = time.time()
        clock = lambda: perf_counter()-self.epoch
        r = dict(request_id=uuid.uuid4().hex, sample=sid, idx=i, warm=warm,
                 utc=time.time(), start=clock(), wait_ms=(perf_counter()-ready)*1000,
                 status="unknown", tokens=None)
        if size:
            r.update(target_input=None if warm else size,target=self.live["target"],round=self.live["round"])
        self.live["active"] += 1
        self.job["spent"] += 1
        self.center.record(self,r)
        body = ""
        try:
            body = await asyncio.wait_for(stream(client,self.endpoint,self.key,self.plan,msg,r,clock),
                                          self.plan.generation.timeout_s)
        except asyncio.CancelledError:
            r["status"]="cancelled"
            raise
        except (httpx.TimeoutException, asyncio.TimeoutError):
            r["status"]="timeout"
        except httpx.HTTPError:
            r["status"]="incomplete" if "http" in r else "connect"
        except (ValueError, TypeError, AttributeError):
            r["status"]="protocol"
        finally:
            self.live["active"] -= 1
            timings(r,clock())
            if self.energy_snapshot is not None:
                r["end_utc"] = time.time()
            self.job["tokens"] += r["tokens"] or 0
            if not warm and body and self.source and self.plan.workload.grade and r["status"]=="ok":
                grader = {"math":grade_math,"mcq":grade_mcq}.get(self.source[0]["task_type"])
                if grader:
                    r["passed"]=grader(split_thinking(body)[1], answer)[0]
            if size and not warm and r["status"]!="cancelled":
                actual=r.get("input_tokens")
                issue=""
                if r["status"]!="ok":
                    issue="长输入请求失败 "+r["status"]
                elif actual is None:
                    issue="缺少服务端 prompt_tokens"
                elif actual+self.plan.generation.max_tokens>self.plan.deployment.context_per_slot:
                    issue="实测输入与预留输出超过每槽上下文"
                elif abs(actual-size)*100>size*self.plan.input_tolerance_pct:
                    issue=f"输入超差，目标 {size}，实测 {actual}"
                r["input_verified"]=not issue
                if issue:
                    self.stop("protected",issue,True)
            self.center.record(self,r)
            if not warm:
                self.rows.append(r)
            self.protect(r)

    async def batch(self, client, target, warm):
        s = self.plan.stage
        count = s.warmup_count if warm else s.count if s.end_by=="requests" else None
        self.epoch = None
        self.live.update(phase="warmup" if warm else "running", started_at=None)
        cursor = 0
        async def worker():
            nonlocal cursor
            while not self.halt.is_set():
                if not self.permit.is_set():
                    await asyncio.sleep(.25)
                    continue
                if count is not None and cursor>=count:
                    break
                if count is None and self.epoch and perf_counter()-self.epoch>=s.seconds:
                    break
                i = cursor
                cursor += 1
                await self.request(client,i,warm)
            if not self.halt.is_set() and self.live["active"]:
                self.live["phase"]="draining"
        self.workers = {asyncio.create_task(worker()) for _ in range(target)}
        try:
            await asyncio.gather(*self.workers)
        finally:
            for task in self.workers:
                task.cancel()
            await asyncio.gather(*self.workers,return_exceptions=True)
            self.workers.clear()

    def metrics(self):
        rows = self.rows
        now = time.time()
        report = stats(rows,self.live.get("target",1),now)
        finish = self.live.get("started_at")
        if finish:
            span = now-finish
            recent = [r for r in rows if r["status"]=="ok" and r["end"]>=span-30]
            if recent and all(r["tokens"] is not None for r in recent) and span>0:
                report["recent_tps"]=sum(r["tokens"] for r in recent)/min(30,span)
        return report

    async def execute(self):
        p = self.plan
        s = p.stage
        cells=p.cells()
        levels=cells*p.rounds
        async with httpx.AsyncClient(timeout=httpx.Timeout(p.generation.timeout_s,connect=min(15,p.generation.timeout_s)),
                                      trust_env=False, transport=self.center.transport) as client:
            for index in range(self.job["cursor"],len(levels)):
                if self.budget():
                    return
                size,target = levels[index]
                if size:
                    self.live.update(target_input=size)
                self.rows = []
                if self.energy_snapshot is not None:
                    self.energy_snapshot["clock_before"]=getattr(self.center.db,"energy_clock",None)
                    self.energy_snapshot["warmup_start"]=time.time() if s.warmup_count else None
                self.live.update(target=target, stage=index+1, round=index//len(cells)+1,
                                 attempt=uuid.uuid4().hex[:12])
                self.center.save(self.job, "开始档位 "+str(index+1))
                try:
                    if s.warmup_count:
                        await self.batch(client,1,True)
                    if not self.halt.is_set():
                        await self.batch(client,target,False)
                finally:
                    report = stats(self.rows,target,time.time(),s.seconds if s.end_by=="time" else None)
                    partial = self.halt.is_set() or (s.end_by=="requests" and len(self.rows)!=s.count)
                    if not partial and s.end_by=="time":
                        report["drain_s"]=max(0,report["seconds"]-s.seconds)
                        report["pressure_s"]=s.seconds
                        if report["avg_active"]<target*.9:
                            self.center.save(self.job,"平均在途低于目标的 90%，检查请求供给及排空时间")
                    if size:
                        lengths=[r["input_tokens"] for r in self.rows if r.get("input_tokens") is not None]
                        report.update(input_min=min(lengths,default=None),input_max=max(lengths,default=None),
                                      input_verified=not partial and all(r.get("input_verified") for r in self.rows))
                    self.center.stage(self,dict(self.live,**report,partial=partial))
                if partial:
                    return
                self.job["cursor"] = index+1
                if report["ttft_n"]>=20 and report["ttft_p95"]>p.ttft_limit_ms:
                    self.center.save(self.job,"首字 P95 超过设定值")
                if index+1<len(levels):
                    if self.block:
                        self.stop("paused",self.block)
                        return
                    self.live["phase"]="cooldown"
                    self.center.save(self.job,"档间冷却")
                    if s.cooldown_s:
                        try:
                            await asyncio.wait_for(self.halt.wait(),s.cooldown_s)
                        except asyncio.TimeoutError:
                            pass

    async def run(self):
        try:
            if self.telemetry:
                await self.telemetry.execute()
            else:
                await self.execute()
        except asyncio.CancelledError:
            if not self.result:
                self.result="interrupted"
        except Exception as exc:
            self.result, self.reason = "failed",type(exc).__name__
        finally:
            self.done.set()
            self.job.update(state=self.result or "completed",used_s=self.elapsed(),ended=time.time())
            self.center.finish(self)
