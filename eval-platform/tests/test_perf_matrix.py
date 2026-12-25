import asyncio
import csv
import io
import json
import time
import zipfile

import httpx
import pytest

from app.datasets import compute_sha256
from app.perf_report import build_report
from test_perf import PLAN, client, finish, start
from test_perf_gpu import CFG, sample


MATRIX=dict(PLAN,mode="matrix",levels=[1,2],input_lengths=[64,128],rounds=2,
            deployment=dict(context_per_slot=4096),workload=dict(kind="synthetic",grade=False),
            input_tolerance_pct=0,stage=dict(count=2,cooldown_s=0,warmup_count=1))
CONTEXT=dict(MATRIX,mode="context",levels=[2],rounds=1)


class SyntheticStream(httpx.AsyncByteStream):
    def __init__(self,tokens):
        self.tokens=tokens

    async def __aiter__(self):
        yield b'data: {"choices":[{"delta":{"content":"a"}}]}\n\n'
        await asyncio.sleep(.012)
        event=dict(choices=[dict(delta=dict(content="b"),finish_reason="stop")],
                   usage=dict(prompt_tokens=self.tokens,completion_tokens=2))
        yield ("data: "+json.dumps(event)+"\n\ndata: [DONE]\n\n").encode()


def simulate(client,measure=lambda n:n):
    seen=[]
    def respond(req):
        text=json.loads(req.content)["messages"][0]["content"]
        size=len(text.splitlines()[0].split())
        seen.append(size)
        return httpx.Response(200,stream=SyntheticStream(measure(size)))
    client.app.state.perf.transport=httpx.MockTransport(respond)
    return seen


@pytest.mark.parametrize("plan",[CONTEXT,MATRIX])
def test_long_time_defaults(plan):
    from app.perf_plan import Plan
    new=Plan.model_validate(dict(plan,generation={},budget={}))
    assert (new.generation.timeout_s,new.budget.max_runtime_s)==(1200,3600)
    old=Plan.model_validate(dict(plan,generation=dict(timeout_s=600),budget=dict(max_runtime_s=7200)))
    assert (old.generation.timeout_s,old.budget.max_runtime_s)==(600,7200)


def test_long_request_timeout(client):
    plan=dict(CONTEXT,generation=dict(timeout_s=1200))
    assert client.post("/api/perf/plans/preview",json=plan).status_code==200
    saved=client.post("/api/perf/jobs",json=plan)
    assert saved.status_code==201
    job=client.get("/api/perf/jobs/"+saved.json()["id"]).json()["job"]
    assert job["config"]["generation"]["timeout_s"]==1200
    assert job["config"]["budget"]["max_runtime_s"]==3600
    plan["generation"]["timeout_s"]=1201
    assert client.post("/api/perf/plans/preview",json=plan).status_code==422


def test_matrix_preview(client):
    p=dict(MATRIX,input_lengths=[4096,16384,32768,65536,131072],levels=[1,2,4,6],
           deployment=dict(context_per_slot=262144),stage=dict(count=6),rounds=1)
    data=client.post("/api/perf/plans/preview",json=p).json()
    assert (data["stages"],data["count"],data["warm"],data["peak_batch"])==(20,120,20,786432)
    assert data["target_tokens"]==sum(p["input_lengths"])*4*6
    assert data["cells"][4]==[16384,1]


@pytest.mark.parametrize("change",[
    dict(input_lengths=[64]),dict(input_lengths=[128,64]),dict(input_lengths=[64,64]),
    dict(input_lengths=[32,1025]),dict(levels=[1]),dict(mode="context"),dict(mode="fixed"),
    dict(deployment={}),dict(workload=dict(kind="dataset")),dict(input_tolerance_pct=11),
    dict(stage=dict(end_by="time")),dict(budget=dict(max_requests=23))])
def test_matrix_boundaries(client,change):
    assert client.post("/api/perf/plans/preview",json=dict(MATRIX,**change)).status_code==422


@pytest.mark.parametrize("plan",[CONTEXT,MATRIX])
def test_length_run(client,plan):
    seen=simulate(client)
    url=start(client,plan)
    data=finish(client,url)
    assert data["job"]["state"]=="completed",data["events"]
    rows=data["stages"]
    cells=[(n,c,r+1) for r in range(plan["rounds"]) for n in plan["input_lengths"] for c in plan["levels"]]
    assert [(r["target_input"],r["target"],r["round"]) for r in rows]==cells
    assert seen==[v for n,c,r in cells for v in (2,n,n)]
    assert all(r["input_min"]==r["input_max"]==r["target_input"] and r["input_verified"] for r in rows)
    assert all(r["peak"]==r["target"] for r in rows)
    with zipfile.ZipFile(io.BytesIO(client.get(url+"/export").content)) as bundle:
        assert "background:rgba" in bundle.read("report.html").decode()
        assert "连续通过至 128" in bundle.read("report.md").decode()
        records=list(csv.DictReader(io.StringIO(bundle.read("requests.csv").decode("utf-8-sig"))))
        assert len(records)==len(cells)*3
        assert all(r["target_input"]==r["input_tokens"] for r in records if r["warm"]=="False")
    if plan["mode"]=="matrix":
        for r in rows:
            r["throughput"]=100 if (r["target_input"],r["target"]) in [(64,2),(128,1)] else 30
            r["ttft_p95"]=100
        report,_=build_report(data["job"],rows,[],{})
        assert "| 64 | 2 路 | 100.00" in report and "| 128 | 1 路 | 100.00" in report


@pytest.mark.parametrize("value,reason",[(None,"缺少"),(65,"超差"),(2000,"预留")])
def test_bad_input_stops_escalation(client,value,reason):
    seen=simulate(client,lambda n:value)
    data=finish(client,start(client,CONTEXT))
    assert data["job"]["state"]=="protected"
    assert data["stages"][0]["partial"] and not data["stages"][0]["input_verified"]
    assert reason in data["events"][-1]["message"]
    assert 128 not in seen


def test_old_draft_fingerprint(client):
    job=client.post("/api/perf/jobs",json=PLAN).json()
    job["config"].pop("input_lengths")
    job["config"].pop("input_tolerance_pct")
    assert compute_sha256([job["config"],job["preview"]["caps"]])==job["preview"]["hash"]
    client.app.state.perf.save(job)
    assert client.post("/api/perf/jobs/"+job["id"]+"/preflight?version=1").status_code==200


def test_matrix_resume(client):
    seen=simulate(client)
    plan=dict(MATRIX,rounds=1,stage=dict(count=2,warmup_count=0,cooldown_s=1))
    url=start(client,plan)
    for _ in range(100):
        if client.get(url).json()["live"].get("phase")=="cooldown":
            break
        time.sleep(.01)
    assert client.post(url+"/pause?version=2").status_code==200
    assert finish(client,url)["job"]["cursor"]==1
    assert client.post(url+"/resume?version=2").status_code==200
    assert client.post(url+"/start?version=3").status_code==200
    data=finish(client,url)
    assert data["job"]["state"]=="completed"
    assert [r["stage"] for r in data["stages"]]==[1,2,3,4]
    assert seen==[64]*4+[128]*4


def test_matrix_low_memory(client):
    seen=simulate(client)
    checks=[]
    async def read():
        b=sample(time.time())
        if checks:
            b["cards"][2]["free"]=500
        checks.append(b)
        return b
    client.app.state.perf.gpu.sample=read
    url=start(client,dict(MATRIX,telemetry=CFG.model_dump()))
    assert finish(client,url)["job"]["state"]=="protected"
    assert not seen
    assert "不给出并发建议" in client.get(url+"/report").text


def test_full_size_matrix(client):
    seen=simulate(client)
    plan=dict(MATRIX,levels=[1,2,4,6],input_lengths=[4096,16384,32768,65536,131072],
              deployment=dict(context_per_slot=262144),stage=dict(count=6,cooldown_s=0),rounds=1)
    data=finish(client,start(client,plan))
    assert data["job"]["state"]=="completed"
    assert len(seen)==140
    assert [r["input_min"] for r in data["stages"]]==[n for n in plan["input_lengths"] for _ in plan["levels"]]
