import asyncio
import io
import json
import time
import zipfile

import httpx
import pytest
from fastapi.testclient import TestClient

from app.main import create_app
from app.perf_engine import timings
from app.perf_plan import stats
from app.perf_report import group_results

EID = "qwen38-27b-p40-lab02-lab"
PLAN = dict(name="test",endpoint_id=EID,levels=[1,2,4],rounds=2,
            stage=dict(count=20,cooldown_s=0))


class Stream(httpx.AsyncByteStream):
    async def __aiter__(self):
        yield b'data: {"choices":[{"delta":{"role":"assistant"}}]}\n\n'
        yield b'data: {"choices":[{"delta":{"content":"abc"}}]}\n\n'
        await asyncio.sleep(.012)
        yield b'data: {"choices":[{"delta":{"content":"123"},"finish_reason":"stop"}],"usage":{"completion_tokens":4}}\n\n'
        yield b'data: [DONE]\n\n'


@pytest.fixture
def client(tmp_path):
    app=create_app(tmp_path/"test.db")
    center=app.state.perf
    center.transport=httpx.MockTransport(lambda request:httpx.Response(200,stream=Stream()))
    with TestClient(app) as c:
        c.post("/api/endpoints",json=dict(id=EID,name="local",base_url="http://example.invalid/v1",model_name="test",runtime_api_key="DO_NOT_EXPORT"))
        yield c


def test_lab02_moe_caps(client,monkeypatch):
    monkeypatch.delenv("HETERO_PERF_LIMITS",raising=False)
    eid="qwen4-35b-p40-lab02-moe"
    res=client.post("/api/endpoints",json=dict(id=eid,name="MoE",base_url="http://127.0.0.1:19024/v1",
                                                model_name="Qwen4-35B-A3B-Q4_K_M"))
    assert res.status_code==200
    caps=client.get("/api/perf/capabilities",params={"endpoint_id":eid}).json()
    assert (caps["normal"],caps["limit"],caps["resource"])==(6,8,"lab02")
    assert client.get("/api/perf/capabilities",params={"endpoint_id":EID}).json()["normal"]==8


def start(c,p=PLAN):
    res=c.post("/api/perf/jobs",json=p)
    assert res.status_code==201,res.text
    url="/api/perf/jobs/"+res.json()["id"]
    r=c.post(url+"/preflight?version=1")
    assert r.status_code==200,r.text
    r=c.post(url+"/start?version=2")
    assert r.status_code==200,r.text
    return url


def finish(c,url):
    for _ in range(400):
        d=c.get(url).json()
        if d["job"]["state"] not in ("running","pausing","stopping"):
            return d
        time.sleep(.025)
    raise AssertionError("run timeout")


def test_single_probe(client):
    jid=client.post("/api/perf/jobs",json=PLAN).json()["id"]
    url="/api/perf/jobs/"+jid
    res=client.post(url+"/preflight?version=1&probe=true")
    assert res.status_code==200,res.text
    job=res.json()
    assert (job["state"],job["spent"],job["cursor"])==("ready",1,0)
    assert not client.get(url+"/requests").json()


@pytest.mark.parametrize("result,reason",[
    (httpx.ConnectError("DO_NOT_EXPORT"),"连接模型端点失败"),
    (httpx.ConnectTimeout("timeout"),"连接模型端点超时"),
    (httpx.ReadTimeout("timeout"),"模型响应超时"),
    (asyncio.TimeoutError(),"总耗时超过 60 秒"),
    (httpx.RemoteProtocolError("DO_NOT_EXPORT"),"HTTP 传输失败"),
    (401,"鉴权失败（HTTP 401）"),(403,"鉴权失败（HTTP 403）"),(502,"模型端点返回 HTTP 502"),
    ("data: DO_NOT_EXPORT","解析失败"),
    ('data: {"error":"DO_NOT_EXPORT"}',"流式响应中返回错误"),
    ("data: [DONE]","未返回有效内容"),
    ('data: {"choices":[]}',"缺少 [DONE]"),
])
def test_probe_failure_log(client,result,reason):
    def respond(req):
        assert req.extensions["timeout"]["read"]==30
        if isinstance(result,Exception):
            raise result
        if isinstance(result,int):
            return httpx.Response(result,text="DO_NOT_EXPORT")
        return httpx.Response(200,text=result+"\n\n")

    client.app.state.perf.transport=httpx.MockTransport(respond)
    url="/api/perf/jobs/"+client.post("/api/perf/jobs",json=PLAN).json()["id"]
    res=client.post(url+"/preflight?version=1&probe=true")
    assert res.status_code==503 and reason in res.json()["detail"]
    data=client.get(url).json()
    assert data["events"][-1]["message"]==res.json()["detail"]
    assert "DO_NOT_EXPORT" not in str(data["events"])
    assert data["job"]["state"]=="draft" and data["job"]["spent"]==1


def test_steps(client):
    c=client
    assert c.post("/api/perf/plans/preview",json=dict(PLAN,levels=[16])).status_code==422
    url=start(c)
    assert c.post("/api/eval/jobs",json={"name":"blocked","endpoint_id":EID}).status_code==409
    data=finish(c,url)
    assert data["job"]["state"]=="completed",data["events"]
    assert [s["peak"] for s in data["stages"]]==[1,2,4]*2
    assert data["job"]["spent"]==126
    rows=c.get(url+"/requests").json()
    assert len(rows)==126 and all(r["status"]=="ok" and r["tpot"]>0 for r in rows)
    with zipfile.ZipFile(io.BytesIO(c.get(url+"/export").content)) as z:
        assert all(b"DO_NOT_EXPORT" not in z.read(name) for name in z.namelist())
        assert len(z.read("requests.csv").splitlines())==127
        assert z.read("report.md")==c.get(url+"/report").content
        assert z.read("report.html")==c.get(url+"/report.html").content
        assert z.read("report.html").count(b"<article>")==4
        assert "没有可用的 GPU 采样" in z.read("report.md").decode()
        assert json.loads(z.read("config.json"))["rounds"]==2


def test_report_uses_historical_samples(client):
    url=start(client,dict(PLAN,name="<script>test</script>",levels=[1],rounds=1))
    job=finish(client,url)["job"]
    center=client.app.state.perf
    cards=[dict(uuid=str(i),index=i,used=18867 if i in [0,4] else 17731,count=1) for i in range(8)]
    job["gpu"]=dict(cards=cards,peak_mib=144120)
    center.save(job)
    assert "峰值占比" in client.get(url+"/report").text
    center.insert("gpu_samples",job["id"],dict(cards=[dict(c,total=23040) for c in cards]))
    for kind in ("report","report.html"):
        report=client.get(url+"/"+kind).text
        assert "81.89%" in report and "78.19%" in report
        assert "<script>" not in report
    job["state"]="interrupted"
    center.save(job)
    assert "不给出部署建议" in client.get(url+"/report").text


def test_report_recommendation():
    plan=dict(rounds=2,ttft_limit_ms=5000)
    row=dict(target=6,peak=6,success=20,sent=20,ttft_p95=2641,throughput=155,partial=False)
    group,=group_results([row,dict(row,throughput=153)],plan)
    assert group["throughput"]==154 and group["eligible"]
    for patch in [dict(partial=True),dict(peak=5),dict(ttft_p95=22962),dict(success=19),dict(throughput=None)]:
        group,=group_results([row,dict(row,**patch)],plan)
        assert not group["eligible"]


def test_metrics():
    r=dict(first=1,last=3,start=0,tokens=101)
    timings(r,3.2)
    assert [r[k] for k in ("ttft","tpot","tps","latency")]==[1000,20,50,3200]
    rows=[dict(start=0,end=5,status="ok",tokens=x) for x in (100,200)]
    assert stats(rows,2,5)["throughput"]==60
    rows[0]["tokens"]=None
    assert stats(rows,2,5)["throughput"] is None


@pytest.mark.parametrize("code",[401,503,429])
def test_failures(client,code):
    client.app.state.perf.transport=httpx.MockTransport(lambda request:httpx.Response(code))
    d=finish(client,start(client,dict(PLAN,levels=[1],rounds=1,stage=dict(count=4,warmup_count=0))))
    assert d["job"]["spent"]=={401:1,503:3,429:4}[code]
    assert d["job"]["state"]==("completed" if code==429 else "protected")


def test_pause_stop(client):
    url=start(client)
    client.post(url+"/pause?version=2")
    d=finish(client,url)
    assert d["job"]["state"]=="paused"
    assert client.post(url+"/resume?version=2").status_code==200
    client.post(url+"/start?version=3")
    client.post(url+"/stop?version=3")
    assert finish(client,url)["job"]["state"]=="stopped"


def test_eight_inflight_and_six_busy(client):
    busy = asyncio.Semaphore(6)
    counts = [0,0]
    peak = [0,0]

    async def upstream(request):
        counts[0]+=1
        peak[0]=max(counts[0],peak[0])
        async with busy:
            counts[1]+=1
            peak[1]=max(counts[1],peak[1])
            await asyncio.sleep(.08)
            counts[1]-=1
        counts[0]-=1
        return httpx.Response(200,stream=Stream())

    client.app.state.perf.transport=httpx.MockTransport(upstream)
    d=finish(client,start(client,dict(PLAN,levels=[8],rounds=1,stage=dict(count=8,warmup_count=0))))
    assert peak==[8,6]
    assert d["stages"][0]["peak"]==8


def test_timed_budget_and_incomplete(client):
    client.app.state.perf.transport=httpx.MockTransport(lambda request:httpx.Response(200,text="data: {}\n"))
    p=dict(PLAN,mode="sustained",levels=[2],rounds=1,stage=dict(end_by="time",seconds=30,warmup_count=0),
           workload=dict(cycle=True),budget=dict(max_requests=6))
    d=finish(client,start(client,p))
    assert d["job"]["state"]=="budget"
    assert d["stages"][0]["errors"]=={"incomplete":6}


def test_budget_and_version(client):
    c=client
    p=dict(PLAN,budget={"max_requests":100})
    assert c.post("/api/perf/plans/preview",json=p).status_code==422
    p=dict(PLAN,levels=[1],rounds=1)
    data=c.post("/api/perf/jobs",json=p).json()
    url="/api/perf/jobs/"+data["id"]
    assert c.post(url+"/start?version=1").status_code==409
    assert c.post(url+"/preflight?version=1").status_code==200
    assert c.post(url+"/start?version=1").status_code==409
    assert c.post(url+"/start?version=2").status_code==200
    assert c.post(url+"/start?version=2").status_code==200
    assert finish(c,url)["job"]["spent"]==21
    assert c.delete(url+"?confirm=wrong").status_code==409
    assert c.delete(url+"?confirm="+data["id"]).status_code==200
    assert c.get(url).status_code==404


def test_missing_usage_protocol_and_error(client):
    for body,error in [(b"data: not-json\n\n","protocol"),(b"data: [DONE]\n\n","empty"),
                       (b'data: {"choices":[{"delta":{"content":"text"}}]}\n',"incomplete")]:
        client.app.state.perf.transport=httpx.MockTransport(lambda request:httpx.Response(200,content=body))
        job=finish(client,start(client,dict(PLAN,levels=[1],rounds=1,stage=dict(warmup_count=0,count=1))))
        assert job["stages"][0]["errors"]=={error:1}
    for ntok in (1,None,20):
        r=dict(start=0,first=.3,last=.3,tokens=ntok)
        timings(r,1)
        assert "tpot" not in r


def test_timeout_and_isolation(client):
    def timeout(request):
        raise httpx.ReadTimeout("simulation")
    client.app.state.perf.transport=httpx.MockTransport(timeout)
    p=dict(PLAN,levels=[1],rounds=1,stage=dict(warmup_count=0,count=5))
    d=finish(client,start(client,p))
    assert d["job"]["state"]=="protected" and d["job"]["spent"]==3
    assert client.get("/api/eval/jobs").json()["jobs"]==[]
    assert client.post("/api/perf/jobs",json=PLAN,headers={"Origin":"https://other.invalid"}).status_code==403
