"""Loopback-only energy API. Identifiers select local records, never files or remote URLs."""
import asyncio, json, os, time, sqlite3
from contextlib import closing
from typing import Optional, Literal
from fastapi import APIRouter, Depends, Request, Response, HTTPException, Header, Query
from fastapi.responses import JSONResponse
from pydantic import Field
from . import energy as e, energy_policy as ep, energy_store as st, energy_cost as cost
from .energy_series import series, Trends, METRICS
from .energy_export import bundle
from .energy_overview_api import install_overview

Kind = Literal["eval", "perf"]


class Preview(ep.Strict):
    endpoint_id: str
    seconds: Optional[float] = Field(None, gt=0, le=86400)
    energy_policy: ep.Policy = ep.Policy()
    job_id: Optional[str] = None


class Retry(ep.Strict):
    unit_id: str
    energy_revision: str
    reason: str = Field(min_length=1, max_length=200)


class Evidence(ep.Strict):
    energy_revision: str
    scope_ref: ep.Ref


class Unit(ep.Strict):
    kind: Kind
    job_id: str
    unit_id: str
    energy_revision: str


class Compare(ep.Strict):
    units: list[Unit] = Field(min_length=2, max_length=4)
    axis: ep.Axis
    baseline_index: int = Field(ge=0, le=3)


class Scenario(Unit):
    tariff_ref: ep.Ref
    version: int = Field(gt=0)


def fail(code, status=409):
    raise HTTPException(status, dict(code=code, message=code, retryable=status in (503, 429)))


def local(request: Request):
    host = request.url.hostname
    if (
        not request.client
        or request.client.host not in ("127.0.0.1", "::1", "testclient")
        or host not in ("127.0.0.1", "::1", "localhost", "testserver")
    ):
        fail("local_only", 403)
    if request.method == "POST":
        origin = request.headers.get("origin")
        if (
            (origin and origin != str(request.url.replace(path="", query="")).rstrip("/"))
            or request.headers.get("sec-fetch-site", "same-origin") not in ("same-origin", "none")
            or request.headers.get("content-type", "").split(";")[0] != "application/json"
        ):
            fail("invalid_origin", 403)


def install_api(app, db, perf, paths, active):
    router = APIRouter(prefix="/api/energy", dependencies=[Depends(local)])
    advanced = os.getenv("HETERO_ENERGY_ADVANCED") == "1" and bool(active)
    # A perf-only installation may not have energy tables in the evaluation database.
    settings_path = paths.get("eval", paths.get("perf", db.db_path))
    trend = Trends(app, settings_path, db.resource_source)
    last = {}
    install_overview(router, trend, db, active, advanced, last, fail)

    def check(kind, jid, revision=None, save=False):
        if kind == "eval" and not db.get_job(jid):
            fail("job_not_found", 404)
        if kind == "perf":
            perf.get(jid)
        data = e.read(paths, kind, jid, remember=save)
        if revision and revision != data["energy_revision"]:
            fail("revision_conflict")
        if kind not in paths and not data["units"]:
            data["state"] = "disabled"
        data.update(enabled=paths.get(kind) in active, advanced=advanced)
        return data

    def one(data, uid):
        for u in data["units"]:
            if u["unit_id"] == uid:
                return u
        fail("unit_not_found", 404)

    def endpoint(eid):
        target = db.get_endpoint(eid)
        if not target:
            fail("endpoint_not_found", 404)
        return e.freeze_perf(db, target)

    def require_advanced():
        if not advanced:
            fail("advanced_disabled", 503)

    @router.get("/capabilities")
    async def capabilities(refresh: bool = False):
        if refresh and active:
            try:
                last.update(await trend.probe())
            except (e.metrics.CollectionError, HTTPException):
                fail("monitor_unavailable", 503)
        return dict(
            enabled=bool(active),
            advanced=advanced,
            eval=db.energy_enabled,
            perf=perf.energy_enabled,
            source=db.resource_source,
            step_s=e.metrics.STEP,
            metrics=METRICS,
            algorithm=e.em.VERSION,
            clock=getattr(db, "energy_clock", None),
            **last
        )

    @router.get("/operations")
    def operations():
        return {kind: st.operations(path) for kind, path in paths.items()}

    @router.post("/preview")
    def preview(p: Preview):
        ep.validate_refs(p.energy_policy)
        s = endpoint(p.endpoint_id)
        selected = {d["uuid"] for d in s["devices"]}
        periods = {x["uuid"]: x["resolution_s"] for x in last.get("cards", []) if x["uuid"] in selected}
        u = max([periods.get(k) or 30 for k in selected] or [30])
        warnings = []
        if not selected:
            warnings.append("unbound")
        if not selected or any(not periods.get(k) for k in selected):
            warnings.append("unknown_period")
        if p.seconds is None or p.seconds < 10 * u:
            warnings.append("short_window")
        if p.job_id:
            job = perf.get(p.job_id)
            if job["config"]["endpoint_id"] != p.endpoint_id:
                fail("endpoint_changed")
            if job["preview"]["stages"] * 10 * u > job["config"]["budget"]["max_runtime_s"]:
                warnings.append("budget")
        return dict(
            devices=s["devices"],
            deployment=ep.deployment(s),
            resolution_s=u,
            minimum_s=10 * u,
            ratio_minimum_s=3 * u,
            warnings=warnings,
            excludes=["warmup", "cooldown", "preflight"],
        )

    @router.get("/jobs")
    def jobs():
        result = []
        for kind, path in paths.items():
            with closing(st.connect(path)) as c:
                for row in c.execute(
                    "SELECT jid,count(*) AS units,max(a) AS latest FROM energy_units GROUP BY jid ORDER BY latest DESC LIMIT 200"
                ):
                    result.append(dict(row, kind=kind))
        return sorted(result, key=lambda x: -x["latest"])

    @router.get("/jobs/{kind}/{jid}")
    def job(kind: Kind, jid: str, energy_revision: Optional[str] = None):
        data = check(kind, jid, save=True)
        if energy_revision and data["energy_revision"] != energy_revision:
            return e.read(paths, kind, jid, energy_revision)
        return data

    @router.get("/jobs/{kind}/{jid}/units/{uid}")
    def detail(kind: Kind, jid: str, uid: str, energy_revision: Optional[str] = None):
        return one(check(kind, jid, energy_revision), uid)

    @router.get("/jobs/{kind}/{jid}/units/{uid}/evidence")
    def evidence(kind: Kind, jid: str, uid: str):
        u = detail(kind, jid, uid)
        with closing(st.connect(paths[kind])) as c:
            events = [
                dict(r)
                for r in c.execute(
                    "SELECT event,at,code,duration FROM energy_events WHERE uid=? ORDER BY seq DESC LIMIT 40",
                    (uid,),
                )
            ]
            versions = [
                dict(r)
                for r in c.execute("SELECT rev,signature,created FROM energy_reports WHERE uid=?", (uid,))
            ]
        return dict(u["evidence"], events=events, versions=versions, deployment=u["deployment_hash"])

    @router.post("/jobs/{kind}/{jid}/units/{uid}/evidence")
    def attach(kind: Kind, jid: str, uid: str, p: Evidence):
        if paths.get(kind) not in active:
            fail("disabled", 503)
        u = detail(kind, jid, uid, p.energy_revision)
        w = u["window"]
        if not ep.proof(p.scope_ref, u["snapshot"], w["a_ms"], w["b_ms"]):
            fail("invalid_evidence", 422)
        with st.transaction(paths[kind]) as c:
            if not c.execute(
                """UPDATE energy_units SET evidence=?,generation=generation+1 WHERE uid=? AND jid=?
                 AND generation=? AND active=? AND state='published'""",
                (p.scope_ref, uid, jid, u["generation"], u["active_revision"]),
            ).rowcount:
                fail("revision_conflict")
            st.event(c, uid, "evidence")
        return check(kind, jid, save=True)

    @router.post("/jobs/{kind}/{jid}/retry", status_code=202)
    def retry(kind: Kind, jid: str, p: Retry, idempotency_key: str = Header(min_length=1, max_length=128)):
        if paths.get(kind) not in active:
            fail("disabled", 503)
        key = ep.digest(idempotency_key)
        sig = ep.digest([jid, p.model_dump()])
        with st.transaction(paths[kind]) as c:
            old = c.execute("SELECT signature,answer FROM energy_actions WHERE key=?", (key,)).fetchone()
            if old:
                if sig != old[0]:
                    fail("idempotency_conflict")
                return json.loads(old[1])
            u = detail(kind, jid, p.unit_id, p.energy_revision)
            if (
                u["state"] not in ("published", "unavailable")
                or u["snapshot"]["source_id"] != db.resource_source
                or u["error"]
                in (
                    "identity_conflict",
                    "source_changed",
                    "clock_uncertain",
                    "power_limit_exceeded",
                    "target_conflict",
                )
                or (u["active_revision"] and not u["replay_available"])
            ):
                fail("retry_not_allowed")
            if not c.execute(
                """UPDATE energy_units SET state='queued',due=?,tries=0,generation=generation+1,
             error=NULL WHERE uid=? AND jid=? AND generation=? AND active=?""",
                (time.time(), p.unit_id, jid, u["generation"], u["active_revision"]),
            ).rowcount:
                fail("revision_conflict")
            answer = dict(generation=u["generation"] + 1, state="queued")
            c.execute(
                "INSERT INTO energy_actions VALUES(?,?,?,?)", (key, p.unit_id, sig, json.dumps(answer))
            )
            st.event(c, p.unit_id, "manual_retry", ep.digest(p.reason))
            return answer

    @router.get("/jobs/{kind}/{jid}/series")
    def curves(
        kind: Kind,
        jid: str,
        unit_id: str,
        metric: str,
        energy_revision: str,
        node: Optional[str] = None,
        uuid: Optional[str] = None,
        limit: int = Query(600, ge=1, le=600),
    ):
        if metric not in METRICS:
            fail("invalid_metric", 422)
        u = detail(kind, jid, unit_id, energy_revision)
        frames = st.load_frames(paths[kind], unit_id, u["active_revision"])
        if not frames:
            fail("evidence_expired")
        data = series(u, frames, node, uuid, limit)
        return dict(data, metric=metric, points=data["curves"][metric], unit=METRICS[metric])

    @router.get("/jobs/{kind}/{jid}/export")
    def export(kind: Kind, jid: str, energy_revision: str, evidence: bool = False):
        data = check(kind, jid, energy_revision)
        if not data["units"]:
            fail("not_recorded")
        try:
            payload = bundle(paths[kind], data, evidence)
        except ValueError as err:
            fail(str(err))
        check(kind, jid, energy_revision)
        return Response(
            payload,
            media_type="application/zip",
            headers={"Content-Disposition": 'attachment; filename="energy-report.zip"'},
        )

    @router.get("/trend")
    async def history(
        from_ms: int,
        to_ms: int,
        node: Optional[str] = None,
        uuid: Optional[list[str]] = Query(None),
        metric: str = "power_w",
        daily: bool = False,
    ):
        if not db.energy_enabled:
            fail("disabled", 503)
        if daily:
            require_advanced()
        if metric not in METRICS:
            fail("invalid_metric", 422)
        result = await trend.request(node, uuid, from_ms, to_ms, daily)
        if isinstance(result, dict) and not daily:
            return dict(result, points=result["curves"][metric], unit=METRICS[metric])
        return result

    @router.post("/compare")
    def compare(p: Compare):
        require_advanced()
        if p.baseline_index >= len(p.units) or len(
            set((r.kind, r.job_id, r.unit_id) for r in p.units)
        ) != len(p.units):
            fail("invalid_group", 422)
        units = [detail(x.kind, x.job_id, x.unit_id, x.energy_revision) for x in p.units]
        base = units[p.baseline_index]
        diff = ep.differences([base] + units, p.axis)
        eligible = not diff and all(
            u.get("group") and not u["group"]["reasons"] and u["unit_ratio"] for u in units
        )
        rates = [u["group"]["median"] for u in units] if eligible else []
        near = False
        if eligible:
            best = units[rates.index(min(rates))]
            near = any(
                u is not best
                and (
                    u["group"]["median"] <= min(rates) * 1.05
                    or u["group"]["minimum"] <= best["group"]["maximum"]
                )
                for u in units
            )
        return dict(
            differences=diff,
            comparable=eligible,
            uncertain=near,
            observations=[
                dict(
                    unit_id=u["unit_id"],
                    ratio=u["unit_ratio"],
                    group=u.get("group"),
                    reasons=u["eligibility"]["reasons"],
                    saving=1 - rates[i] / rates[p.baseline_index] if eligible and not near else None,
                )
                for i, u in enumerate(units)
            ],
            winner=rates.index(min(rates)) if eligible and not near else None,
        )

    @router.get("/tariffs")
    def tariffs(at_ms: Optional[int] = None):
        require_advanced()
        with closing(st.connect(settings_path)) as c:
            return [
                r for r in cost.settings(c, "tariff") if at_ms is None or r["from_ms"] <= at_ms < r["to_ms"]
            ]

    @router.post("/tariffs")
    def tariff(p: cost.Tariff):
        require_advanced()
        return cost.put(settings_path, "tariff", p)

    @router.get("/baselines")
    def baselines(endpoint_id: Optional[str] = None):
        require_advanced()
        with closing(st.connect(settings_path)) as c:
            return [
                r
                for r in cost.settings(c, "baseline")
                if not endpoint_id or r["endpoint_id"] == endpoint_id
            ]

    @router.post("/baselines")
    async def baseline(p: cost.Baseline):
        require_advanced()
        s = endpoint(p.endpoint_id)
        a, b = p.from_ms, p.to_ms
        rec = ep.proof(p.evidence_ref, s, a, b, "idle")
        if (
            not rec
            or rec.get("silent") is not True
            or rec.get("loaded") is not True
            or rec.get("scope") != "exclusive"
        ):
            fail("invalid_idle_evidence", 422)
        if not 0 < b - a <= 86400000 or b > time.time() * 1000 - 70000:
            fail("invalid_window", 422)
        if e.conflicts(paths, dict(snapshot=s, a=a, b=b, uid="")):
            fail("shared_load")
        frames = await trend.blocks(s["devices"], a, b)
        m = e.em.measure(frames, a, b, verified=rec.get("calibrated") is True)
        if m["quality"] != "valid" or not m["power_avg_w"]:
            fail("baseline_quality")
        means = []
        for i in range(3):
            part = e.em.measure(frames, a + (b - a) * i // 3, a + (b - a) * (i + 1) // 3)
            means.append(part["power_avg_w"])
            if part["coverage_all"] != 1 or not means[-1] or abs(means[-1] / m["power_avg_w"] - 1) > 0.05:
                fail("unstable_baseline")
        return cost.put(
            settings_path,
            "baseline",
            p,
            dict(
                idle_w=m["power_avg_w"],
                means=means,
                deployment=ep.deployment(s),
                expires_ms=min(b + 86400000, rec["expires_ms"]),
            ),
        )

    @router.post("/cost/preview")
    def scenario(p: Scenario):
        require_advanced()
        u = detail(p.kind, p.job_id, p.unit_id, p.energy_revision)
        t = next((t for t in tariffs() if t["name"] == p.tariff_ref and t["version"] == p.version), None)
        if not t:
            fail("missing_tariff", 404)
        return dict(cost=cost.cost(u, t), scenario=True)

    @app.on_event("shutdown")
    async def stop_trends():
        tasks = [task for _, task in trend.jobs.values()]
        tasks.extend(job["task"] for job in trend.overview_jobs.values())
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    app.include_router(router)
