"""Versioned, explicitly scoped GPU electricity scenarios."""
import json, os
from decimal import Decimal
from typing import Optional
from pydantic import Field, model_validator
from fastapi import HTTPException
from .energy_policy import Strict, Ref, deployment
from .energy_store import transaction


class Version(Strict):
    name: Ref
    expected_version: int = Field(ge=0)


class Tariff(Version):
    currency: str = Field(pattern="^[A-Z]{3}$")
    price: Decimal = Field(ge=0, max_digits=16, decimal_places=8)
    timezone: str = Field(pattern=r"^(Asia/Shanghai|UTC|[+-](?:0[0-9]|1[0-4]):[0-5][0-9])$")
    from_ms: int = Field(ge=0)
    to_ms: int = Field(gt=0)
    source: str = Field(min_length=1, max_length=100)

    @model_validator(mode="after")
    def ordered(self):
        if self.to_ms <= self.from_ms:
            raise ValueError("empty_window")
        return self


class Baseline(Version):
    endpoint_id: str = Field(min_length=1, max_length=128)
    evidence_ref: Ref
    from_ms: int = Field(gt=0)
    to_ms: int = Field(gt=0)


def settings(c, kind):
    return [
        json.loads(r[0])
        for r in c.execute(
            "SELECT data FROM energy_settings WHERE kind=? ORDER BY name,version DESC", (kind,)
        )
    ]


def put(path, kind, obj, extra=None):
    with transaction(path) as c:
        rows = settings(c, kind)
        version = max([r["version"] for r in rows if r["name"] == obj.name] or [0])
        if version != obj.expected_version:
            raise HTTPException(409, "version_conflict")
        data = dict(
            obj.model_dump(mode="json", exclude={"expected_version"}), version=version + 1, **(extra or {})
        )
        c.execute(
            "INSERT INTO energy_settings VALUES(?,?,?,?)", (kind, obj.name, version + 1, json.dumps(data))
        )
        return data


def freeze(c, s):
    if os.getenv("HETERO_ENERGY_ADVANCED") != "1":
        return
    for key in ("tariff", "baseline"):
        name = s["policy"].get(key + "_ref")
        if name:
            s[key] = next((r for r in settings(c, key) if r["name"] == name), None)


def cost(unit, t):
    e = unit["measurement"].get("energy_j")
    a, b = unit["window"]["a_ms"], unit["window"]["b_ms"]
    if e is None or not t or not b or not t["from_ms"] <= a < b <= t["to_ms"]:
        return None
    v = Decimal(str(e)) * Decimal(t["price"]) / Decimal(3600000)
    tokens = unit["requests"].get("output_tokens")
    return dict(
        amount=str(v),
        currency=t["currency"],
        name=t["name"],
        version=t["version"],
        per_million=str(v * 1000000 / tokens) if unit.get("unit_ratio") and tokens else None,
        scope=unit["scope"],
    )


def enrich(unit):
    s = unit["snapshot"]
    unit["cost"] = cost(unit, s.get("tariff"))
    base = s.get("baseline")
    if not base:
        return
    a, b = unit["window"]["a_ms"], unit["window"]["b_ms"]
    e = unit["measurement"].get("energy_j")
    if base["deployment"] != deployment(s) or not b or not base["to_ms"] <= a < b <= base["expires_ms"]:
        unit["baseline_error"] = "baseline_mismatch"
    elif e is not None and unit["sharing"] != "shared":
        delta = e - base["idle_w"] * (b - a) / 1000
        unit["incremental_j"] = delta
        if delta < 0:
            unit["baseline_error"] = "negative_increment"
