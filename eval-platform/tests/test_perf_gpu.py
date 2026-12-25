import asyncio
import time
from types import SimpleNamespace

import pytest
from app.perf_plan import Telemetry
from app.perf_gpu import Aggregate, Guard, TelemetrySession
from test_perf import client, start, finish, PLAN

CFG = Telemetry(source="lab02",warn_mib=2048,stop_mib=1024,temp_c=80)
def sample(t,usage=(1000,)*8):
    return dict(at=t,received=t,services=[],cards=[
        dict(index=i,uuid="card"+str(i),used=n,free=23040-n,temp=60,util=70,watts=100)
        for i,n in enumerate(usage)])


def test_aggregate():
    a=Aggregate(CFG)
    a.add(sample(0,[2000]+[1000]*7))
    a.add(sample(1,[1000]*7+[2000]))
    a.add(sample(2,[5000]*7))
    s=a.summary(1000)
    assert s["peak_mib"]==9000 and s["coverage"]==2/3
    assert s["cards"][0]["used"]==5000
    assert s["wh_per_1k"] is None
    assert s["energy_wh"]==pytest.approx(1500/3600)


def test_protect():
    g=Guard(CFG)
    b=sample(0)
    assert g.evaluate(b,0)[0]=="ok"
    b["cards"].reverse()
    assert g.evaluate(b,1)[0]=="ok"
    b["cards"][2]["free"]=1300
    assert [g.evaluate(b,t)[0] for t in range(3)]==["ok","ok","block"]
    b["cards"][2]["free"]=800
    assert g.evaluate(b,5)[0]=="block"
    assert g.evaluate(b,6)[0]=="stop"
    assert g.evaluate({"oom":True,"cards":[]},7)[0]=="stop"
    b=sample(0)
    b["cards"][0]["temp"]=81
    assert [g.evaluate(b,t)[0] for t in range(3)]==["ok","ok","stop"]


def test_loss():
    g=Guard(CFG)
    assert [g.evaluate(None,t)[0] for t in (1,2,3,15)]==["warn","warn","hold","stop"]
    b=sample(0)
    assert g.evaluate(b,16)[0]=="ok"
    b["cards"][0]["uuid"]="replaced"
    assert g.evaluate(b,17)[0]=="warn"


def test_monitor_stops(client,monkeypatch):
    samples=[]
    async def read():
        b=sample(time.time())
        if len(samples)>0:
            b["cards"][0]["free"]=800
        samples.append(b)
        return b
    client.app.state.perf.gpu.sample=read
    d=finish(client,start(client,dict(PLAN,telemetry=CFG.model_dump())))
    assert d["job"]["state"]=="protected"
    assert d["job"]["spent"]==0
    assert d["gpu"]["summary"]["complete"]==2


def test_monitor_collects(client,monkeypatch):
    async def read():
        return sample(time.time())
    async def short_wait(self,seconds):
        await asyncio.sleep(.01)
    monkeypatch.setattr(TelemetrySession,"wait",short_wait)
    client.app.state.perf.gpu.sample=read
    url=start(client,dict(PLAN,telemetry=CFG.model_dump()))
    d=finish(client,url)
    assert d["job"]["state"]=="completed"
    assert client.get(url+"/resources").json()
    assert client.get(url+"/export").content[:2]==b"PK"


def test_eight_hours():
    a=Aggregate(CFG)
    for i in range(28800):
        a.add(sample(i))
    s=a.summary(1000)
    assert s["coverage"]==1 and s["power_coverage"]==1
    assert s["wh_per_1k"]==pytest.approx(800*28799/3600)
