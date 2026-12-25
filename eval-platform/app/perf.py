"""Local performance center. One executor per application process."""
import asyncio
import csv
import io
import json
import os
import shutil
import sqlite3
import time
import uuid
import zipfile
from urllib.parse import urlsplit

import httpx
from fastapi import APIRouter, HTTPException, Request, Response
from fastapi.responses import HTMLResponse, PlainTextResponse, StreamingResponse

from . import energy
from .resource_store import optional_write
from .cluster_models import LAB02_MOE
from .datasets import compute_sha256, get_prompt_template, load_dataset
from .perf_engine import Run, stream
from .perf_plan import Plan
from .perf_report import build_report
from .perf_gpu import LAB02, Guard


def fail(status, message):
    raise HTTPException(status, message)


async def probe_error(transport,ep,key,plan):
    r=dict(request_id=uuid.uuid4().hex,warm=True)
    async with httpx.AsyncClient(transport=transport,trust_env=False,timeout=30) as client:
        try:
            await asyncio.wait_for(stream(client,ep,key,plan,[{"role":"user","content":"OK"}],r,time.perf_counter),60)
        except asyncio.TimeoutError:
            return "探测总耗时超过 60 秒"
        except httpx.ConnectTimeout:
            return "连接模型端点超时（30 秒）"
        except httpx.ReadTimeout:
            return "模型响应超时（连续 30 秒未收到数据）"
        except httpx.TimeoutException:
            return "HTTP 请求超时（30 秒）"
        except httpx.ConnectError:
            return "连接模型端点失败，请检查端口和转发"
        except httpx.HTTPError as exc:
            return f"HTTP 传输失败（{type(exc).__name__}）"
        except ValueError:
            return "流式响应解析失败，请检查返回的数据格式"
    if r["status"]=="ok":
        return None
    if r["http"] in (401,403):
        return f'鉴权失败（HTTP {r["http"]}），请核对端点 API Key 和权限'
    if r["http"]!=200:
        return f'模型端点返回 HTTP {r["http"]}'
    return {"incomplete":"流式响应缺少 [DONE] 结束标记","empty":"模型未返回有效内容",
            "upstream_error":"模型在流式响应中返回错误"}[r["status"]]


def encode(obj):
    return json.dumps(obj,ensure_ascii=False,separators=(",",":"))


def csv_data(rows):
    buf = io.StringIO()
    fields = dict.fromkeys(k for row in rows for k in row)
    writer = csv.DictWriter(buf,fieldnames=list(fields))
    writer.writeheader()
    for row in rows:
        writer.writerow({k:"'"+v if isinstance(v,str) and v.lstrip().startswith(("=","+","-","@")) else v
                         for k,v in row.items()})
    return buf.getvalue().encode("utf-8-sig")


class Center:
    def __init__(self, runner):
        self.runner = runner
        self.db = runner.db
        self.transport = None
        self.gpu = LAB02()
        self.runs = {}
        self.path = self.db.db_path.with_name("performance.db")
        self.sql = sqlite3.connect(self.path, isolation_level=None, check_same_thread=False)
        self.sql.executescript("""
        PRAGMA journal_mode=WAL;
        PRAGMA synchronous=NORMAL;
        CREATE TABLE IF NOT EXISTS perf_jobs(id TEXT PRIMARY KEY, data TEXT);
        CREATE TABLE IF NOT EXISTS perf_leases(resource TEXT PRIMARY KEY, id TEXT UNIQUE, pid INTEGER);
        CREATE TABLE IF NOT EXISTS perf_events(seq INTEGER PRIMARY KEY, id TEXT, data TEXT);
        CREATE TABLE IF NOT EXISTS perf_stages(id TEXT, attempt TEXT PRIMARY KEY, data TEXT);
        CREATE TABLE IF NOT EXISTS perf_requests(id TEXT, attempt TEXT, rid TEXT PRIMARY KEY, data TEXT);
        CREATE INDEX IF NOT EXISTS req_job ON perf_requests(id,attempt);
        CREATE INDEX IF NOT EXISTS event_job ON perf_events(id,seq);
        CREATE TABLE IF NOT EXISTS perf_ticks(id TEXT, data TEXT);
        CREATE INDEX IF NOT EXISTS tick_job ON perf_ticks(id);
        CREATE TABLE IF NOT EXISTS perf_gpu_samples(id TEXT, data TEXT);
        CREATE INDEX IF NOT EXISTS gpu_job ON perf_gpu_samples(id);
        CREATE TABLE IF NOT EXISTS perf_service_samples(id TEXT, data TEXT);
        CREATE INDEX IF NOT EXISTS service_job ON perf_service_samples(id);
        PRAGMA user_version=2;
        """)
        for jid,pid in self.sql.execute("SELECT id,pid FROM perf_leases").fetchall():
            if not self.owner_alive(pid):
                j = self.get(jid)
                j.update(state="interrupted",ended=time.time(),pending_check=True)
                self.save(j,"异常中断，确认服务排空后再续跑")
                self.sql.execute("DELETE FROM perf_leases WHERE id=?",(jid,))

    @staticmethod
    def owner_alive(pid):
        if os.name=="nt":
            import ctypes
            kernel = ctypes.WinDLL("kernel32",use_last_error=True)
            kernel.OpenProcess.restype = ctypes.c_void_p
            handle = kernel.OpenProcess(0x1000,False,pid)
            if handle:
                kernel.CloseHandle(ctypes.c_void_p(handle))
                return True
            return ctypes.get_last_error()==5
        try:
            os.kill(pid,0)
            return True
        except ProcessLookupError:
            return False

    def get(self,jid):
        row = self.sql.execute("SELECT data FROM perf_jobs WHERE id=?",(jid,)).fetchone()
        if not row:
            fail(404,"找不到该压测任务")
        return json.loads(row[0])

    def save(self,j,message=""):
        j["updated"]=time.time()
        self.sql.execute("INSERT OR REPLACE INTO perf_jobs VALUES(?,?)",(j["id"],encode(j)))
        if message:
            self.insert("events",j["id"],dict(time=j["updated"],state=j["state"],message=message))

    def insert(self,table,jid,data):
        self.sql.execute(f"INSERT INTO perf_{table}(id,data) VALUES(?,?)",(jid,encode(data)))

    def rows(self,table,jid,limit=-1,offset=0,attempt=""):
        cond,params = (" AND attempt=?",[jid,attempt]) if attempt else ("",[jid])
        return [json.loads(r[0]) for r in self.sql.execute(
            f"SELECT data FROM perf_{table} WHERE id=?{cond} ORDER BY rowid LIMIT ? OFFSET ?",
            (*params,limit,offset))]

    def record(self,run,r):
        r.update(attempt=run.live["attempt"],stage=run.live["stage"])
        self.sql.execute("INSERT OR REPLACE INTO perf_requests VALUES(?,?,?,?)",
                         (run.job["id"],r["attempt"],r["request_id"],encode(r)))
        if r["status"]=="unknown":
            self.save(run.job)
            if run.energy_snapshot is not None and not r["warm"] and r["idx"]==0:
                with optional_write(self.sql,run.job["id"]):
                    energy.open_unit(self.sql,run.job["id"],r["attempt"],r["utc"],run.energy_snapshot)

    def stage(self,run,report):
        if run.telemetry:
            agg=run.telemetry.stage_agg.get(report["attempt"])
            if agg:
                report["gpu"]=agg.summary(report["tokens"] if report["throughput"] else None)
        run.job["summary"]=report
        self.sql.execute("INSERT INTO perf_stages VALUES(?,?,?)",
                         (run.job["id"],report["attempt"],encode(report)))
        if run.energy_snapshot is not None:
            with optional_write(self.sql,run.job["id"]):
                energy.perf_unit(self.sql,run,report)

    def finish(self,run):
        j = run.job
        self.runs.pop(j["id"],None)
        if run.result in ("protected","stopped","failed","interrupted"):
            j["pending_check"]=True
        self.save(j,run.reason or j["state"])
        self.sql.execute("DELETE FROM perf_leases WHERE id=?",(j["id"],))

    async def monitor(self,run):
        while not run.done.is_set():
            if run.plan.window_end and time.time()>=run.plan.window_end:
                run.stop("protected","维护窗口结束",True)
            elif not run.halt.is_set() and run.elapsed()>=run.plan.budget.max_runtime_s:
                run.stop("budget","达到运行预算，停止补充请求")
            try:
                live = dict(run.live,at=time.time(),**run.metrics())
                self.insert("ticks",run.job["id"],live)
            except sqlite3.Error:
                run.halt.set()
                run.result,run.reason="failed","压测记录写入异常"
                for task in run.workers:
                    task.cancel()
                return
            try:
                await asyncio.wait_for(run.done.wait(),1)
            except asyncio.TimeoutError:
                pass

    def group(self,eid):
        ep = self.db.get_endpoint(eid)
        if eid in ("qwen38-27b-p40-lab02","qwen38-27b-p40-lab02-lab") or (ep and ep["base_url"].rstrip("/") in ("http://127.0.0.1:19023/v1","http://127.0.0.1:19024/v1")):
            return "lab02"
        return compute_sha256(ep["base_url"].rstrip("/")) if ep else eid

    def guard(self,eid):
        if self.sql.execute("SELECT id FROM perf_leases WHERE resource=?",(self.group(eid),)).fetchone():
            fail(409,"同组压测正在运行，请先停止并确认排空")

    def free(self,eid):
        self.guard(eid)
        for row in self.db.list_jobs()+self.db.list_judge_runs():
            if row["status"] in ("pending","running") and self.group(row.get("endpoint_id") or row["judge_endpoint_id"])==self.group(eid):
                fail(409,"同组评估或裁判任务正在运行")

    def caps(self,eid):
        ep=self.db.get_endpoint(eid)
        if not ep:
            fail(404,"请先注册模型端点")
        normal=self.runner.endpoint_limit(eid)
        override=json.loads(os.environ.get("HETERO_PERF_LIMITS","{}")).get(eid,8 if eid==LAB02_MOE else normal)
        return dict(normal=normal,limit=min(int(override),32),resource=self.group(eid),
                    has_key=self.runner.endpoint_key_status(ep)["has_key"],model=ep["model_name"],
                    hardware=ep["hardware_tag"],precision=ep["precision"],
                    route_hash=compute_sha256(ep["base_url"]),gateway=bool(ep["via_gateway"]))

    def preview(self,p):
        caps=self.caps(p.endpoint_id)
        if max(p.levels)>caps["limit"]:
            fail(422,f"目标 {max(p.levels)} 路超过端点上限 {caps['limit']}，请调整并发")
        w,s = p.workload,p.stage
        source=None
        if w.kind=="dataset":
            try:
                ds,tpl = load_dataset(w.dataset_id),get_prompt_template(w.template_id)
            except (ValueError,KeyError):
                fail(422,"数据集或模板不存在")
            if ds["task_type"]!=tpl["task_type"]:
                fail(422,"模板与数据集类型不匹配")
            if not w.cycle and s.count>ds["count"]:
                fail(422,"题量不足，请减少数量或开启循环")
            source=(ds,tpl)
            caps.update(dataset_hash=ds["sha256"],template_hash=tpl["hash"],version=ds["version"])
        stages = len(p.cells())*p.rounds
        count = s.count*stages if s.end_by=="requests" else None
        warm = s.warmup_count*stages
        if (count or 1)+warm>p.budget.max_requests:
            fail(422,"预热和正式请求超过预算")
        minimum = (s.seconds*stages if not count else 0) + (stages-1)*s.cooldown_s
        if minimum>=p.budget.max_runtime_s:
            fail(422,"运行预算不足以完成发压和冷却")
        d=p.deployment
        slots=d.dp*d.parallel if d.dp and d.parallel else None
        notes=["单端点闭环发压，预检不保证模型可用","共享服务须先确认无业务冲突"]
        if count and s.count<5*max(p.levels):
            notes.append("题量不足最高并发的 5 倍，尾段影响较大")
        if w.kind=="synthetic":
            notes.append("输入长度为近似值，以实际 usage 为准")
        extra={}
        if p.input_lengths:
            extra=dict(cells=p.cells(),target_tokens=sum(p.input_lengths)*len(p.levels)*s.count*p.rounds,
                       peak_batch=p.input_lengths[-1]*max(p.levels))
            notes.append(f"按服务端 prompt_tokens 校验，容差 ±{p.input_tolerance_pct}%。缺失、超差、请求失败或超过登记上下文即停止。")
            notes.append("每槽上下文由用户填写，包含模板和输出，请为实际分词偏差留出空间。")
        if slots and slots<max(p.levels):
            notes.append(f"最高档可能排队或被拒绝 {max(p.levels)-slots} 路")
        if p.telemetry.source:
            if caps["resource"]!="lab02":
                fail(422,"LAB02 采集源只能关联对应的端点")
            if minimum+60>=p.budget.max_runtime_s:
                fail(422,"请为基线与恢复采样保留 60 秒")
            notes.append("GPU 采集含前后各 30 秒，保护 "+("已要求" if p.telemetry.required else "仅观察"))
        else:
            notes.append("未开启硬件保护")
        if self.energy_enabled and (not p.energy_policy or p.energy_policy.enabled):
            notes.append("GPU 能耗按正式档位计量，排除预热。按 30 秒刷新估算，少于 90 秒不出单位能耗，正式比较建议每档至少 300 秒。")
            if p.budget.max_runtime_s < stages*300:
                notes.append("当前运行预算可能无法覆盖正式能效比较，平台不会自动加压。")
        caps["metric_version"]="perf-v1"
        return dict(caps=caps,slots=slots,stages=stages,count=count,warm=warm,notes=notes,
                    hash=compute_sha256([p.fingerprint_data(),caps]),min_seconds=minimum,**extra,
                    disk_mib=shutil.disk_usage(self.path.parent).free//1048576),source

    def snapshot(self,jid):
        j=self.get(jid)
        run=self.runs.get(jid)
        live=dict(run.live,**run.metrics()) if run else {}
        gpu=None
        if run and run.telemetry:
            t=run.telemetry
            gpu=dict(latest=t.latest,summary=t.agg.summary(),history=t.history[-120:])
        elif j.get("gpu"):
            gpu=dict(summary=j["gpu"])
        return dict(job=j,live=live,gpu=gpu,stages=self.rows("stages",jid),events=self.rows("events",jid)[-30:])

    def reports(self,jid):
        job=self.get(jid)
        # Older summaries lack device capacity. Recover it by GPU UUID from stored samples.
        totals={}
        wanted={c["uuid"] for c in (job.get("gpu") or {}).get("cards",[])}
        if wanted:
            for row in self.sql.execute("SELECT data FROM perf_gpu_samples WHERE id=? ORDER BY rowid",(jid,)):
                for card in json.loads(row[0])["cards"]:
                    if card.get("total"):
                        totals[card["uuid"]]=card["total"]
                if wanted.issubset(totals):
                    break
        lines=energy.report(self.db.energy_paths,"perf",jid)
        return build_report(job,self.rows("stages",jid),self.rows("events",jid),totals,lines)

    def report(self,jid):
        return self.reports(jid)[0]

    def export(self,jid):
        buf=io.BytesIO()
        with zipfile.ZipFile(buf,"w",zipfile.ZIP_DEFLATED) as z:
            markdown,html=self.reports(jid)
            z.writestr("report.md",markdown)
            z.writestr("report.html",html)
            z.writestr("config.json",json.dumps(self.get(jid)["config"],ensure_ascii=False,indent=2))
            for table in self.tables:
                rows=self.rows(table,jid)
                if table=="gpu_samples":
                    rows=[dict(card,received=b["received"],phase=b["phase"],attempt=b["attempt"],action=b["action"])
                          for b in rows for card in b["cards"] or [{}]]
                z.writestr(table+".csv",csv_data(rows))
        return Response(buf.getvalue(),media_type="application/zip",
                        headers={"Content-Disposition":f'attachment; filename="{jid}.zip"'})

    tables=("requests","events","stages","ticks","gpu_samples","service_samples")


def install(app,runner):
    center = Center(runner)
    app.state.perf = center
    api=APIRouter(prefix="/api/perf")

    @api.get("/sources")
    async def sources():
        return [{"id":"lab02","label":"LAB02 · 8 × P40 · SSH 只读"}]

    @api.post("/sources/lab02/check")
    async def sample():
        batch=await center.gpu.sample()
        if not batch:
            fail(503,"无法采集，请检查 LAB02 SSH 身份、网络和驱动")
        return batch

    @app.middleware("http")
    async def admission(request:Request,call_next):
        if request.url.path.startswith("/api/perf/") and request.method!="GET":
            origin=request.headers.get("origin")
            if origin and urlsplit(origin).netloc!=request.headers.get("host"):
                return PlainTextResponse("来源不匹配",403)
        return await call_next(request)

    @api.get("/capabilities")
    async def capabilities(endpoint_id:str):
        return center.caps(endpoint_id)

    @api.post("/plans/preview")
    async def preview(p:Plan):
        return center.preview(p)[0]

    @api.get("/jobs")
    async def jobs():
        return [json.loads(r[0]) for r in center.sql.execute("SELECT data FROM perf_jobs ORDER BY rowid DESC")]

    @api.post("/jobs",status_code=201)
    async def create(p:Plan):
        energy.ep.validate_refs(p.energy_policy)
        j=dict(id="perf-"+uuid.uuid4().hex[:12],state="draft",created=time.time(),config=p.model_dump(exclude={"energy_policy"} if p.energy_policy is None else set()),
               preview=center.preview(p)[0],cursor=0,spent=0,tokens=0,used_s=0,version=1)
        center.save(j,"保存草稿")
        return j

    @api.patch("/jobs/{jid}")
    async def edit(jid:str,p:Plan):
        energy.ep.validate_refs(p.energy_policy)
        j=center.get(jid)
        if j["spent"] or j["state"] not in ("draft","ready"):
            fail(409,"已启动任务请复制配置")
        j.update(config=p.model_dump(exclude={"energy_policy"} if p.energy_policy is None else set()),preview=center.preview(p)[0],state="draft",version=j["version"]+1)
        center.save(j,"更新草稿")
        return j

    @api.get("/jobs/{jid}")
    @api.get("/jobs/{jid}/snapshot")
    async def detail(jid:str):
        return center.snapshot(jid)

    @api.delete("/jobs/{jid}")
    async def delete(jid:str,confirm:str):
        j=center.get(jid)
        if confirm!=jid or j["state"] in ("running","pausing","stopping","paused","interrupted"):
            fail(409,"仅允许确认删除草稿或已结束任务")
        with center.sql:
            center.sql.execute("BEGIN IMMEDIATE")
            if "perf" in center.db.energy_paths:
                center.sql.execute("DELETE FROM energy_units WHERE jid=?",(jid,))
            for table in (*center.tables,"jobs"):
                center.sql.execute(f"DELETE FROM perf_{table} WHERE id=?",(jid,))
        return dict(deleted=jid)

    @api.get("/jobs/{jid}/events")
    async def events(jid:str):
        center.get(jid)
        async def snapshots():
            while True:
                snapshot=center.snapshot(jid)
                yield f"id: {time.time_ns()}\ndata: {encode(snapshot)}\n\n"
                if jid not in center.runs:
                    break
                await asyncio.sleep(1)
        return StreamingResponse(snapshots(),media_type="text/event-stream")

    @api.get("/jobs/{jid}/{kind}")
    async def records(jid:str,kind:str,limit:int=200,offset:int=0,attempt:str=""):
        center.get(jid)
        if kind=="report.html":
            _,html=await asyncio.to_thread(center.reports,jid)
            return HTMLResponse(html)
        if kind=="report":
            return PlainTextResponse(await asyncio.to_thread(center.report,jid),media_type="text/markdown")
        if kind=="export":
            return await asyncio.to_thread(center.export,jid)
        if kind=="resources":
            kind="gpu_samples"
        if kind not in center.tables:
            fail(404,"记录类型不存在")
        return center.rows(kind,jid,min(1000,max(1,limit)),max(0,offset),attempt if kind=="requests" else "")

    @api.post("/jobs/{jid}/{op}")
    async def control(jid:str,op:str,version:int,probe:bool=False,drained:bool=False):
        j=center.get(jid)
        if version!=j["version"]:
            fail(409,"快照版本已变化")
        run=center.runs.get(jid)
        if op in ("stop","pause"):
            if run:
                run.stop("paused" if op=="pause" else "stopped","用户"+op,op=="stop")
            elif op=="stop" and j["state"] in ("paused","interrupted","ready"):
                j.update(state="stopped")
                center.save(j,"用户停止")
            return center.get(jid)
        if run and op=="start":
            return j
        if op not in ("preflight","start","resume"):
            fail(404,"操作不存在")
        if j["state"] not in ("draft","ready","paused","interrupted"):
            fail(409,"当前任务状态不允许启动")
        if j.get("pending_check") and not drained:
            fail(409,"需先确认服务端已排空")
        p=Plan(**j["config"])
        center.free(p.endpoint_id)
        info,source=center.preview(p)
        if info["hash"]!=j["preview"]["hash"]:
            fail(409,"配置或端点变化，请复制并重新核对")
        if p.window_end and p.window_end<=time.time():
            fail(409,"维护窗口已结束")
        if max(p.levels)>info["caps"]["normal"] and not p.window_end:
            fail(422,"超出默认并发需填写维护截止时间")
        if max(p.levels)>info["caps"]["normal"] and not p.telemetry.required:
            fail(422,"超过普通上限前请开启必需采集")
        if p.input_lengths:
            remaining=info["stages"]-j["cursor"]
            needed=remaining*(p.stage.count+p.stage.warmup_count)
            if j["spent"]+needed+int(probe and op!="start")>p.budget.max_requests:
                fail(409,"剩余预算不足，请取消探测或调整请求上限")
        ep=center.db.get_endpoint(p.endpoint_id)
        try:
            key=runner.resolve_api_key(ep)
        except ValueError:
            fail(409,"端点密钥不可用")
        if op!="start":
            if j["spent"]>=p.budget.max_requests or j["used_s"]>=p.budget.max_runtime_s:
                fail(409,"预算已用尽，请复制为新的任务")
            if probe and j["state"]!="draft":
                fail(409,"单次探测仅适用于未预检的草稿")
            if p.telemetry.required:
                batch=await center.gpu.sample()
                action,message=Guard(p.telemetry).evaluate(batch,time.time())
                if action!="ok":
                    fail(503,message)
                if center.get(jid)["updated"]!=j["updated"]:
                    fail(409,"任务已变化")
                center.free(p.endpoint_id)
            if probe:
                if j["spent"]>=p.budget.max_requests:
                    fail(409,"无探测预算")
                j["spent"]+=1
                center.save(j,"明确授权的单次探测")
                error=await probe_error(center.transport,ep,key,p)
                if error:
                    message="单次探测失败："+error
                    center.insert("events",jid,dict(time=time.time(),state=j["state"],message=message))
                    fail(503,message)
                if center.get(jid)["updated"]!=j["updated"]:
                    fail(409,"任务已变化")
            j.update(state="ready",valid_until=time.time()+600,pending_check=False,version=version+1)
            center.save(j,"预检通过，等待确认启动")
            return j
        if j["state"]!="ready" or time.time()>j["valid_until"]:
            fail(409,"请重新预检")
        try:
            center.sql.execute("INSERT INTO perf_leases VALUES(?,?,?)",(info["caps"]["resource"],jid,os.getpid()))
        except sqlite3.IntegrityError:
            fail(409,"资源已占用")
        j.update(state="running",started=time.time())
        center.save(j,"启动")
        run=Run(center,j,p,ep,key,source)
        if center.energy_enabled and (not p.energy_policy or p.energy_policy.enabled):
            try:
                from .energy_cost import freeze
                snap=energy.freeze_perf(center.db,ep)
                snap.update(policy=p.energy_policy.model_dump() if p.energy_policy else {}, rounds=p.rounds,levels=p.levels,
                    strategy=p.deployment.model_dump() if p.deployment.tp else snap["strategy"],
                    lab02_interval=p.telemetry.interval_s if p.telemetry.source else None,
                    workload_hash=energy.ep.digest([p.workload.model_dump(),p.generation.model_dump(),
                        info["caps"].get("dataset_hash"),info["caps"].get("template_hash"),p.stage.model_dump()]))
                with center.db._connect() as c:
                    freeze(c,snap)
                run.energy_snapshot=snap
            except Exception:
                energy.log.error("Energy binding unavailable for %s",jid)
        center.runs[jid]=run
        run.task=asyncio.create_task(run.run())
        run.monitor=asyncio.create_task(center.monitor(run))
        return j

    app.include_router(api)
    return center
