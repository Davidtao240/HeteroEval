"""Read-only GPU monitoring and pressure-test safety interlocks."""
import asyncio
import json
import os
import re
import shlex
import subprocess
import time
from collections import defaultdict
from pathlib import Path


class LAB02:
    def __init__(self):
        self.proc=None
        self.lock=asyncio.Lock()
        self.close_handle=None

    def close(self):
        if self.proc:
            proc,self.proc=self.proc,None
            proc.stdin.close()
            if proc.poll() is None:
                proc.terminate()

    def read(self):
        if os.name=="nt":
            from multiprocessing.connection import Client
            try:
                with Client(r"\\.\pipe\HeteroEval-LAB02-Sensors",family="AF_PIPE") as client:
                    if not client.poll(8):
                        raise TimeoutError
                    return json.loads(client.recv_bytes(65536))
            except FileNotFoundError:
                if not os.getenv("HETERO_LAB02_SSH"):
                    raise
        if self.proc is None or self.proc.poll() is not None:
            target=os.getenv("HETERO_LAB02_SSH","")
            if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.@-]*",target):
                raise ValueError("Invalid SSH host alias")
            script=Path(__file__).with_name("perf_collect.py").read_text(encoding="utf8")
            self.proc=subprocess.Popen(["ssh","-T","-o","BatchMode=yes","-o","ConnectTimeout=6",
                "-o","StrictHostKeyChecking=yes","-o","ClearAllForwardings=yes",
                "-o","ServerAliveInterval=5",target,"python3 -u -c "+shlex.quote(script)],
                stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,
                creationflags=getattr(subprocess,"CREATE_NO_WINDOW",0))
        proc=self.proc
        proc.stdin.write(b"sample\n")
        proc.stdin.flush()
        return json.loads(proc.stdout.readline())

    async def sample(self):
        async with self.lock:
            if self.close_handle:
                self.close_handle.cancel()
            try:
                before=time.time()
                batch=await asyncio.wait_for(asyncio.to_thread(self.read),10)
                now=time.time()
                if "received" not in batch:
                    batch.update(received=now,skew_ms=round(1000*(batch["at"]-(before+now)/2)),
                                 round_trip_ms=round((now-before)*1000))
                if now-batch["received"]>8:
                    return None
                return batch
            except (OSError,EOFError,ValueError,asyncio.TimeoutError):
                self.close()
                return None
            finally:
                self.close_handle=asyncio.get_running_loop().call_later(12,self.close)


class Guard:
    def __init__(self,settings):
        self.cfg=settings
        self.ids=set()
        self.counts=defaultdict(int)
        self.missing_since=None
        self.gaps=0

    def evaluate(self,batch,now):
        c=self.cfg
        cards=batch["cards"] if batch else []
        selected=[x for x in cards if x["index"] in c.indices]
        ids={x["uuid"] for x in selected}
        if batch and batch.get("oom"):
            return "stop","服务端报告 OOM"
        complete=(len(ids)==len(c.indices) and {x["index"] for x in selected}==set(c.indices)
                  and all(x.get("free") is not None and (not c.temp_c or x.get("temp") is not None)
                          for x in selected))
        if complete and not self.ids:
            self.ids=ids
        if not complete or ids!=self.ids:
            self.counts.clear()
            self.gaps+=1
            if self.missing_since is None:
                self.missing_since=now-c.interval_s
            if c.required:
                if now-self.missing_since>=15:
                    return "stop","必需采集源缺失 15 秒"
                if self.gaps>=3:
                    return "hold","连续三个周期缺卡，暂停补充请求"
            return "warn","GPU 数据不完整或设备变化"
        self.gaps=0
        self.missing_since=None
        action=("ok","")
        for x in selected:
            for k,limit,hit,amount,level in (
                ("free",c.stop_mib,x["free"]<c.stop_mib,2,"stop"),
                ("free",c.warn_mib,x["free"]<c.warn_mib,3,"block"),
                ("temp",c.temp_c,c.temp_c and x["temp"]>=c.temp_c,3,"stop")):
                key=(x["uuid"],k,limit)
                self.counts[key]=self.counts[key]+1 if hit else 0
                if self.counts[key]>=amount:
                    message=f"GPU {x['index']} {k}={x[k]}，阈值 {limit}，连续 {amount} 次"
                    if level=="stop":
                        return level,message
                    action=(level,message)
        return action


class Aggregate:
    def __init__(self,cfg):
        self.cfg=cfg
        self.cards={}
        self.total_peak=None
        self.batches=self.complete=0
        self.first=self.last=None
        self.prev={}
        self.power_seconds=0
        self.joules=0

    def add(self,batch):
        self.batches+=1
        now=batch["received"]
        if self.first is None:
            self.first=now
        self.last=now
        cards=[x for x in batch["cards"] if x["index"] in self.cfg.indices]
        if {x["index"] for x in cards}==set(self.cfg.indices) and all(x.get("used") is not None for x in cards):
            self.complete+=1
            self.total_peak=max(self.total_peak or 0,sum(x["used"] for x in cards))
        for x in cards:
            uid=x["uuid"]
            d=self.cards.setdefault(uid,dict(uuid=uid,count=0))
            d.update(index=x["index"])
            d["count"]+=1
            for field,op in (("used",max),("free",min),("temp",max),("watts",max),("util",max)):
                value=x.get(field)
                if value is None:
                    continue
                if field not in d or op(d[field],value)!=d[field]:
                    d[field],d[field+"_at"]=value,now
                d[field+"_sum"]=d.get(field+"_sum",0)+value
                d[field+"_n"]=d.get(field+"_n",0)+1
                d[field+"_avg"]=d[field+"_sum"]/d[field+"_n"]
            power=x.get("watts")
            if uid in self.prev:
                t,w=self.prev[uid]
                delta=now-t
                d["max_gap"]=max(d.get("max_gap",0),delta)
                if 0<delta<=2*self.cfg.interval_s and w is not None and power is not None:
                    self.joules+=delta*(power+w)/2
                    self.power_seconds+=delta
            self.prev[uid]=now,power

    def summary(self,tokens=None):
        span=(self.last or 0)-(self.first or 0)
        coverage=self.power_seconds/(span*len(self.cfg.indices)) if span>0 else 0
        wh=self.joules/3600
        expected=max(self.batches,round(span/self.cfg.interval_s)+1)
        return dict(cards=list(self.cards.values()),peak_mib=self.total_peak,expected=expected,
                    complete=self.complete,coverage=self.complete/expected,energy_wh=wh if self.power_seconds else None,
                    power_coverage=coverage,wh_per_1k=wh*1000/tokens if tokens and coverage>=.95 else None)


class TelemetrySession:
    def __init__(self,run):
        self.run=run
        self.center=run.center
        self.cfg=run.plan.telemetry
        self.guard=Guard(self.cfg)
        self.agg=Aggregate(self.cfg)
        self.latest={}
        self.status=""
        self.phase="baseline"
        self.first=asyncio.Event()
        self.history=[]
        self.stage_agg={}

    async def sample_loop(self):
        run=self.run
        c=self.cfg
        deadline=time.monotonic()
        while True:
            batch=await self.center.gpu.sample()
            phase=run.live["phase"] if self.phase=="test" else self.phase
            now=time.time()
            action,msg=self.guard.evaluate(batch,now)
            batch=batch or dict(received=now,cards=[],services=[])
            batch.update(phase=phase,attempt=run.live.get("attempt"),action=action)
            self.latest=batch
            self.agg.add(batch)
            if phase in ("running","draining"):
                a=self.stage_agg.setdefault(batch["attempt"],Aggregate(c))
                a.add(batch)
            self.center.insert("gpu_samples",run.job["id"],batch)
            for item in batch["services"]:
                self.center.insert("service_samples",run.job["id"],dict(item,at=now,phase=phase,attempt=batch["attempt"]))
            self.history.append(dict(t=now,used=max((x.get("used") or 0 for x in batch["cards"]),default=None),
                                     util=max((x.get("util") or 0 for x in batch["cards"]),default=None)))
            self.history=self.history[-900:]
            if self.status!=action and msg:
                self.center.save(run.job,msg)
            self.status=action
            self.first.set()
            if action=="stop":
                run.stop("protected",msg,True)
                return
            if action=="block":
                run.block=msg
            if action=="hold":
                run.permit.clear()
            if action=="ok" and not run.permit.is_set():
                run.stop("paused","监控恢复，确认后重新预检")
                return
            deadline+=c.interval_s
            await asyncio.sleep(max(0,deadline-time.monotonic()))

    async def watch(self):
        try:
            await self.sample_loop()
        except Exception as exc:
            self.run.stop("protected","监控异常 "+type(exc).__name__,True)
            self.first.set()

    async def wait(self,seconds):
        try:
            await asyncio.wait_for(self.run.halt.wait(),seconds)
        except asyncio.TimeoutError:
            pass

    async def execute(self):
        run=self.run
        task=asyncio.create_task(self.watch())
        try:
            run.live["phase"]="baseline"
            await self.first.wait()
            if self.cfg.required and self.status!="ok":
                run.stop("protected","基线监控未通过",True)
            await self.wait(30)
            if run.block or not run.permit.is_set():
                run.stop("paused","监控预警，暂不发压")
            if not run.halt.is_set():
                self.phase="test"
                await run.execute()
            self.phase=run.live["phase"]="recovery"
            await self.wait(30)
        finally:
            task.cancel()
            await asyncio.gather(task,return_exceptions=True)
            run.job["gpu"]=self.agg.summary()
