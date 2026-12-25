"""Frozen service objectives, attribution, and like-for-like selection."""
import hashlib
import json
import os
import time
from pathlib import Path
from statistics import mean, median
from typing import Literal, Optional
from pydantic import BaseModel, ConfigDict, Field, PositiveFloat, NonNegativeFloat, constr

from .energy_metrics import ratios

Ref = constr(pattern=r"^[a-zA-Z0-9_.-]{1,96}$")
Axis = Literal["concurrency", "hardware", "precision", "strategy", "engine"]


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


class RequestGoals(Strict):
    ttft_ms: Optional[PositiveFloat] = None
    tpot_ms: Optional[PositiveFloat] = None
    e2e_ms: Optional[PositiveFloat] = None
    require_pass: bool = False
    allow_length: bool = False


class StageGoals(Strict):
    p95_ttft_ms: Optional[PositiveFloat] = None
    p95_tpot_ms: Optional[PositiveFloat] = None
    success_rate_min: Optional[float] = Field(None, ge=0, le=1)
    accuracy_min: Optional[float] = Field(None, ge=0, le=1)
    throughput_min: Optional[NonNegativeFloat] = None


class SLO(Strict):
    request: RequestGoals = RequestGoals()
    stage: StageGoals = StageGoals()


class Policy(Strict):
    enabled: bool = True
    scope_ref: Optional[Ref] = None
    quality_report_ref: Optional[Ref] = None
    comparison_axis: Axis = "concurrency"
    slo: SLO = SLO()
    baseline_ref: Optional[Ref] = None
    tariff_ref: Optional[Ref] = None


def digest(value):
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    ).hexdigest()


def registry():
    # One administrator-selected file. API arguments are lookup keys only.
    path = os.getenv("HETERO_ENERGY_REGISTRY")
    if path:
        try:
            records = json.loads(Path(path).read_text(encoding="utf-8"))
            if isinstance(records, dict):
                return records
        except (OSError, ValueError):
            pass
    return {}


def validate_refs(policy):
    if not policy:
        return
    from fastapi import HTTPException

    for key, role in [(policy.scope_ref, "scope"), (policy.quality_report_ref, "quality")]:
        if key:
            r = registry().get(key, {})
            if r.get("role") != role or r.get("expires_ms", 0) <= time.time() * 1000:
                raise HTTPException(422, "invalid_evidence")


def deployment(s):
    return digest(
        {
            k: s.get(k)
            for k in (
                "devices",
                "revision",
                "endpoint_id",
                "model",
                "precision",
                "source_id",
                "deployment_ref",
                "strategy",
                "engine",
                "route_mode",
            )
        }
    )


def proof(ref, s, a, b, role="scope"):
    rec = registry().get(ref)
    if not isinstance(rec, dict) or not b or b <= a:
        return {}
    try:
        if (
            rec["role"] == role
            and rec["deployment"] == deployment(s)
            and rec["reviewer"]
            and rec["source"]
            and rec["from_ms"] <= a < b <= rec["to_ms"]
            and rec["expires_ms"] > time.time() * 1000
            and sorted(rec["uuids"]) == sorted(x["uuid"] for x in s["devices"])
            and s["devices"]
            and rec.get("route_verified") is True
            and rec.get("traffic_verified") is True
        ):
            return rec
    except (KeyError, TypeError):
        pass
    return {}


def score(rows, policy, seconds):
    from .perf_plan import pct

    req = policy.get("slo", {}).get("request", {})
    stage = policy.get("slo", {}).get("stage", {})
    successful = [r for r in rows if r["status"] == "ok"]
    graded = [r["passed"] for r in successful if type(r.get("passed")) is bool]
    checks = {k: req[k + "_ms"] for k in ("ttft", "tpot", "e2e") if req.get(k + "_ms") is not None}
    good = []
    missing = 0
    for r in successful:
        if any(r.get(k) is None for k in checks) or (req.get("require_pass") and r.get("passed") is None):
            missing += 1
        elif (
            (r.get("finish") != "length" or req.get("allow_length"))
            and (not req.get("require_pass") or r.get("passed"))
            and all(r[k] <= v for k, v in checks.items())
        ):
            good.append(r)
    known = bool(checks or req.get("require_pass")) and not missing and seconds > 0
    n = len(successful)
    info = dict(
        sent=len(rows),
        success=n,
        success_rate=n / len(rows) if rows else None,
        missing=missing,
        good=len(good) if known else None,
        goodput=len(good) / seconds if known else None,
        good_tokens_s=sum(r["tokens"] for r in good) / seconds
        if known and all(r.get("tokens") is not None for r in good)
        else None,
        accuracy=mean(graded) if n and len(graded) == n else None,
    )
    for key in ("ttft", "tpot", "e2e", "input_tokens", "tokens", "visible"):
        values = [r[key] for r in successful if r.get(key) is not None]
        info[key] = dict(
            n=len(values),
            missing_rate=1 - len(values) / n if n else None,
            mean=mean(values) if values else None,
            p95=pct(values, 0.95),
        )
    info["throughput"] = (
        sum(r["tokens"] for r in successful) / seconds
        if seconds > 0 and n and info["tokens"]["n"] == n
        else None
    )
    return info


def decide(unit, rec, quality):
    s = unit["snapshot"]
    policy = s.get("policy", {})
    stage = policy.get("slo", {}).get("stage", {})
    m = unit["measurement"]
    r = unit["requests"]
    stats = r.get("slo", {})
    a, b = unit["window"]["a_ms"], unit["window"]["b_ms"]
    d = ((b or a) - a) / 1000
    reasons = []
    if rec and not unit["overlaps"] and rec.get("scope") in ("exclusive", "deployment_complete"):
        unit["scope"] = rec["scope"]
        unit["sharing"] = "exclusive" if rec["scope"] == "exclusive" else "unknown"
    else:
        reasons.append("shared_load" if unit["overlaps"] else "unverified_attribution")
    if m.get("quality") != "valid":
        reasons.append("measurement")
    if not r.get("output_tokens") or not r.get("success") or r.get("usage_n") != r.get("success"):
        reasons.append("usage_missing")
    if not r.get("complete"):
        reasons.append("incomplete")
    if unit["state"] != "published":
        reasons.append("not_published")
    rates = ratios(
        m,
        r.get("output_tokens"),
        d,
        complete=r.get("complete") and "usage_missing" not in reasons,
        sharing=unit["sharing"],
        scope=unit["scope"],
    )
    unit.update(rates)
    if not unit.get("unit_ratio"):
        reasons.append("ratio_unavailable")
    for key in ("unit_ratio", "reference_ratio"):
        if unit.get(key):
            e = m["energy_j"]
            g = stats.get("good")
            unit[key].update(
                wh_per_thousand=unit[key]["kwh_per_million"],
                j_per_request=e / r["success"],
                j_per_good=e / g if g else None,
                good_per_j=g / e if g is not None else None,
            )
    if stats.get("good") is None or any(
        stage.get(k) is None for k in ("success_rate_min", "accuracy_min", "throughput_min")
    ):
        reasons.append("slo_unverified")
    if r.get("success", 0) < 100:
        reasons.append("small_sample")
    if (r.get("peak") or 0) < (r.get("target") or 1):
        reasons.append("target_not_reached")
    if not r.get("input_verified"):
        reasons.append("input_unverified")
    accuracy = stats.get("accuracy")
    if accuracy is None and quality and quality.get("workload") == s.get("workload_hash"):
        accuracy = quality.get("accuracy")
    if accuracy is None:
        reasons.append("quality_missing")
    for k, v in stage.items():
        if v is None:
            continue
        if k.startswith("p95_"):
            dist = stats.get(k.split("_")[1], {})
            if dist.get("p95") is None or dist["p95"] > v or dist["missing_rate"]:
                reasons.append(k)
        else:
            x = accuracy if k == "accuracy_min" else stats.get(k[:-4])
            if x is None or x < v:
                reasons.append(k)
    unit.update(
        blocked_by=reasons,
        eligibility=dict(
            unit_ratio=bool(unit.get("unit_ratio")),
            round_eligible=not reasons,
            recommendation=False,
            reasons=list(reasons),
        ),
    )
    unit["conditions"] = dict(
        hardware=sorted(x["model"] for x in s["devices"]),
        precision=s.get("precision"),
        strategy=s.get("strategy"),
        concurrency=r.get("target"),
        model=s.get("model"),
        workload=s.get("workload_hash"),
        manifest=r.get("manifest", s.get("workload_hash")),
        context=r.get("target_input") or "dataset",
        slo=policy.get("slo"),
        algorithm=m.get("algorithm"),
        source_method=m.get("method"),
        boundary=unit["boundary"],
        resolution=m.get("resolution_s"),
        **{
            k: rec.get(k)
            for k in (
                "weights",
                "tokenizer",
                "engine",
                "cache",
                "power_limit",
                "output_definition",
                "arrival",
            )
        }
    )


def differences(units, axis):
    ref = units[0]["conditions"]
    bad = set()
    for u in units:
        for k, v in ref.items():
            other = u["conditions"].get(k)
            if v in (None, "", [], {}) or other in (None, "", [], {}) or (k != axis and v != other):
                bad.add(k)
        for k in ("input_tokens", "tokens"):
            for field in ("mean", "p95"):
                x, y = [x["requests"].get("slo", {}).get(k, {}).get(field) for x in (units[0], u)]
                if x is None or y is None or abs(x - y) > 0.05 * x:
                    bad.add(k)
    return sorted(bad)


def select(units, axis="concurrency"):
    groups = {}
    for u in units:
        key = digest(u["conditions"].get(axis))
        groups.setdefault(key, []).append(u)
    diff = differences(units, axis) if units else []
    out = []
    for group in groups.values():
        reasons = set(diff)
        rounds = [u["requests"].get("round") for u in group]
        expected = max(u["snapshot"].get("rounds", 1) for u in group)
        if expected < 3 or sorted(x or 0 for x in rounds) != list(range(1, expected + 1)):
            reasons.add("insufficient_rounds")
        for u in group:
            reasons.update(u["blocked_by"])
        if set(group[0]["snapshot"].get("levels", [])) - {u["requests"].get("target") for u in units}:
            reasons.add("missing_stage")
        rates = [u["unit_ratio"]["j_per_token"] for u in group if u.get("unit_ratio")]
        tps = [u["requests"].get("slo", {}).get("throughput") for u in group]
        full = len(rates) == len(group)
        out.append(
            dict(
                value=group[0]["conditions"].get(axis),
                units=[u["unit_id"] for u in group],
                reasons=sorted(reasons),
                minimum=min(rates) if full else None,
                maximum=max(rates) if full else None,
                median=median(rates) if full else None,
                throughput=median(tps) if all(tps) else None,
                weighted=sum(u["measurement"]["energy_j"] for u in group)
                / sum(u["requests"]["output_tokens"] for u in group)
                if full
                else None,
            )
        )
    valid = sorted((g for g in out if not g["reasons"]), key=lambda g: g["median"])
    near = bool(
        len(valid) > 1
        and any(
            g["median"] <= 1.05 * valid[0]["median"] or g["minimum"] <= valid[0]["maximum"]
            for g in valid[1:]
        )
    )
    speed = [g for g in out if g["throughput"]]
    efficient = [g for g in out if g["median"] and "insufficient_rounds" not in g["reasons"]]
    return dict(
        axis=axis,
        differences=diff,
        candidates=out,
        uncertain=near,
        max_throughput=max(speed, key=lambda x: x["throughput"])["value"] if speed and not diff else None,
        lowest_energy=min(efficient, key=lambda x: x["median"])["value"]
        if efficient and not diff and not near
        else None,
        recommended=valid[0]["value"] if valid and not near else None,
    )


def aggregate(units):
    if not units:
        return {}
    ordered = sorted(units, key=lambda u: u["window"]["a_ms"])
    if any(not u["window"]["b_ms"] for u in ordered) or any(
        x["window"]["b_ms"] > y["window"]["a_ms"] for x, y in zip(ordered, ordered[1:])
    ):
        return {}
    if len({digest([deployment(u["snapshot"]), u["conditions"]]) for u in units}) > 1:
        return {}
    if any(u["measurement"].get("energy_j") is None for u in units):
        return {}
    total = sum(u["measurement"]["energy_j"] for u in units)
    seconds = sum(u["window"]["b_ms"] - u["window"]["a_ms"] for u in units) / 1000
    tokens = sum(u["requests"].get("output_tokens") or 0 for u in units)
    return dict(
        energy_j=total,
        energy_wh=total / 3600,
        seconds=seconds,
        j_per_token=total / tokens if tokens and all(u.get("unit_ratio") for u in units) else None,
    )
