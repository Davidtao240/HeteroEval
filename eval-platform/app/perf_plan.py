"""Pressure plans and metrics. All relative times are measured in seconds."""
from collections import Counter
from .energy_policy import Policy
from math import ceil
from statistics import median
from typing import Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, PositiveInt, model_validator


class Config(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False, str_strip_whitespace=True, validate_default=True)


class Stage(Config):
    end_by: Literal["requests", "time"] = "requests"
    count: int = Field(20, ge=1, le=100000)
    seconds: int = Field(180, ge=30, le=28800)
    warmup_count: int = Field(1, ge=0, le=20)
    cooldown_s: int = Field(15, ge=0, le=600)


class Workload(Config):
    kind: Literal["dataset", "synthetic"] = "dataset"
    dataset_id: str = "math_reasoning_core"
    template_id: str = "math_cot_boxed"
    cycle: bool = False
    grade: bool = True
    input_tokens: int = Field(1024, ge=32, le=262144)
    shared_prefix: float = Field(0, ge=0, le=1)


class Generation(Config):
    thinking_mode: Literal["default", "no_think", "think"] = "no_think"
    temperature: float = Field(0, ge=0, le=2)
    seed: int = 42
    top_p: float = Field(1, gt=0, le=1)
    max_tokens: int = Field(3072, ge=1, le=262144)
    timeout_s: float = Field(180, ge=5, le=1200)


class Budget(Config):
    max_requests: PositiveInt = 1000
    max_runtime_s: PositiveInt = 3600
    max_output_tokens: Optional[PositiveInt] = None


class Deployment(Config):
    dp: Optional[PositiveInt] = None
    tp: Optional[PositiveInt] = None
    parallel: Optional[PositiveInt] = None
    mtp_max: Optional[int] = Field(None, ge=0)
    context_per_slot: Optional[PositiveInt] = None
    source: Literal["historical", "manual", "unknown"] = "unknown"
    label: str = Field("", max_length=120)


class Telemetry(Config):
    source: Optional[Literal["lab02"]] = None
    indices: list[int] = Field(default_factory=lambda: list(range(8)))
    warn_mib: int = Field(0,ge=0)
    stop_mib: int = Field(0,ge=0)
    temp_c: Optional[int] = Field(None,ge=1,le=100)
    required: bool = False
    interval_s: Literal[1, 2, 5] = 1

    @model_validator(mode="after")
    def validate_source(self):
        if not self.indices or len(set(self.indices))!=len(self.indices) or not set(self.indices)<=set(range(8)):
            raise ValueError("请选择有效 GPU")
        if self.warn_mib or self.stop_mib or self.temp_c:
            self.required=True
        if self.required and not self.source:
            raise ValueError("保护策略需要选择采集源")
        if self.warn_mib and self.stop_mib>=self.warn_mib:
            raise ValueError("预警余量应高于停止余量")
        return self


class Plan(Config):
    energy_policy: Optional[Policy] = None
    name: str = Field(min_length=1, max_length=80)
    endpoint_id: str
    deployment: Deployment = Deployment()
    mode: Literal["fixed", "staircase", "sustained", "context", "matrix"] = "staircase"
    input_lengths: list[int] = Field(default_factory=list, max_length=32)
    input_tolerance_pct: int = Field(5, ge=0, le=10)
    levels: list[PositiveInt] = Field(min_length=1, max_length=32)
    stage: Stage = Stage()
    rounds: int = Field(1, ge=1, le=10)
    workload: Workload = Workload()
    generation: Generation = Generation()
    budget: Budget = Budget()
    telemetry: Telemetry = Telemetry()
    protection_profile: Literal["client_default"] = "client_default"
    window_end: Optional[float] = None
    ttft_limit_ms: PositiveInt = 5000
    failure_limit_pct: float = Field(1, ge=0, le=100)

    def cells(self):
        return [(size,level) for size in self.input_lengths or [None] for level in self.levels]

    def fingerprint_data(self):
        data=self.model_dump()
        if self.energy_policy is None:
            data.pop("energy_policy")
        if not self.input_lengths:
            data.pop("input_lengths")
            data.pop("input_tolerance_pct")
        return data

    @model_validator(mode="after")
    def validate_plan(self):
        if self.levels != sorted(set(self.levels)) or max(self.levels) > 32:
            raise ValueError("并发需严格递增且不超过 32")
        if self.mode in ("context","matrix"):
            if "timeout_s" not in self.generation.model_fields_set:
                self.generation.timeout_s=1200.0
            sizes=self.input_lengths
            if len(sizes)<2 or sizes!=sorted(set(sizes)) or sizes[0]<32 or sizes[-1]>262144:
                raise ValueError("输入长度需为至少两个严格递增的整数，范围 32–262144")
            if (self.mode=="context") != (len(self.levels)==1):
                raise ValueError("上下文阶梯只接受一个并发值，矩阵至少需要两个")
            if self.workload.kind!="synthetic" or self.stage.end_by!="requests":
                raise ValueError("长度实验仅支持合成文本与固定请求数")
            if not self.deployment.context_per_slot:
                raise ValueError("请先填写已确认的每槽上下文")
        elif self.input_lengths:
            raise ValueError("当前模式不支持输入长度序列")
        elif self.mode != "staircase" and len(self.levels) != 1:
            raise ValueError("固定和持续模式只接受一个并发值")
        timed = self.stage.end_by == "time"
        if (self.mode == "sustained" and not timed) or (self.mode == "fixed" and timed):
            raise ValueError("结束方式与模式不匹配")
        if not timed and self.stage.count < max(self.levels):
            raise ValueError("每档数量不能低于并发")
        if timed and self.workload.kind == "dataset" and not self.workload.cycle:
            raise ValueError("定时任务请开启循环")
        ctx = self.deployment.context_per_slot
        inputs = self.workload.input_tokens if self.workload.kind == "synthetic" else 1
        if self.input_lengths:
            inputs=self.input_lengths[-1]
        if ctx and inputs + self.generation.max_tokens > ctx:
            raise ValueError("输入和预留输出超过每槽长度")
        return self


def pct(values, p):
    return sorted(values)[ceil(len(values)*p)-1] if values else None


def stats(rows, target, now, timed=None):
    done = [r for r in rows if r["status"] == "ok"]
    errors = Counter(r["status"] for r in rows if r["status"] != "ok")
    failed = len(rows) - len(done) - errors["cancelled"] - errors["unknown"]
    n = len(done)
    usage = [r["tokens"] for r in done if r.get("tokens") is not None]
    total = sum(usage)
    span = max((r["end"] for r in rows), default=0)
    data = dict(sent=len(rows), success=n, failed=failed, errors=dict(errors),
                success_pct=100*n/(n+failed) if n+failed else None,
                tokens=total, usage_n=len(usage), seconds=span,
                throughput=total/span if span and n and n == len(usage) else None,
                rps=n/span if span else None)
    if timed and timed*.8 >= 30:
        stable = [r for r in done if timed*.1 <= r["end"] < timed*.9]
        if stable and all(r["tokens"] is not None for r in stable):
            data["steady_tok_s"] = sum(r["tokens"] for r in stable)/(timed*.8)
    for key in ("ttft", "visible", "tpot", "tps", "latency", "wait_ms", "input_tokens", "tokens"):
        a = [r[key] for r in done if r.get(key) is not None]
        data.update({key+"_n": len(a), key+"_avg": sum(a)/len(a) if a else None,
                     key+"_p50": median(a) if a else None, key+"_p95": pct(a, .95),
                     key+"_p99": pct(a, .99) if len(a) >= 100 else None})
    data["graded"] = sum(r.get("passed") is not None for r in done)
    data["passed"] = sum(bool(r.get("passed")) for r in done)
    data["finish_n"] = sum(bool(r.get("finish")) for r in done)
    data["cut"] = sum(r.get("finish") == "length" for r in done)
    events = sorted((r[k], d) for r in rows for k,d in (("start",1),("end",-1)))
    active = peak = 0
    area = full = last = 0.
    for t, change in events:
        area += active*(t-last)
        if active == target:
            full += t-last
        active += change
        peak = max(peak,active)
        last = t
    return dict(data, peak=peak, avg_active=area/span if span else 0,
                full_pct=full*100/span if span else 0, measured_at=now)
