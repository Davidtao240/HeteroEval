"""Endpoint bindings, resource snapshots and report rendering."""
import asyncio
import hashlib
import html
import json
import logging
import time
from datetime import datetime, timezone, timedelta
from typing import Literal, Optional

from fastapi import HTTPException
from pydantic import BaseModel, Field, ConfigDict

from . import resource_metrics as metrics
from .resource_store import Worker, binding, dump

log = logging.getLogger(__name__)
ACTIVE = ("recording", "queued", "collecting", "retry_wait")
RETRY_BLOCKED = (
    "too_short",
    "no_successful_stream",
    "clock_uncertain",
    "target_conflict",
    "identity_conflict",
)


class Group(BaseModel):
    model_config = ConfigDict(extra="forbid")
    node: str = Field(pattern=r"^[a-zA-Z0-9_.:-]{1,128}$")
    replica: str = Field(min_length=1, max_length=64)
    uuids: list[str] = Field(min_length=1, max_length=128)


class Binding(BaseModel):
    model_config = ConfigDict(extra="forbid")
    enabled: bool
    revision: int = Field(ge=0)
    endpoint_updated_at: float
    route_mode: Literal["static", "replicas", "dynamic"] = "static"
    groups: list[Group] = Field(default_factory=list, max_length=64)
    engine: Optional[str] = Field(None, max_length=64)
    strategy: Optional[str] = Field(None, max_length=128)
    deployment_ref: Optional[str] = Field(None, max_length=128)


class Retry(BaseModel):
    segment_id: str


def get_binding(c, eid):
    ep = c.execute("SELECT * FROM endpoints WHERE id=?", (eid,)).fetchone()
    if not ep:
        raise HTTPException(404, "端点不存在")
    return binding(c, ep)


def check_revision(c, eid, request):
    old = get_binding(c, eid)
    if request.revision != old["revision"] or request.endpoint_updated_at != old["endpoint_updated_at"]:
        raise HTTPException(409, "端点或绑定已更新，请重新加载后核对")


async def save_binding(db, eid, request):
    with db._connect() as c:
        check_revision(c, eid, request)
    config = {}
    if request.enabled:
        groups = request.groups
        ids = [uid for group in groups for uid in group.uuids]
        if (
            (request.route_mode == "dynamic") == bool(groups)
            or len(ids) != len(set(ids))
            or len({(g.node, g.replica) for g in groups}) != len(groups)
            or any(not metrics.CARD.fullmatch(uid) for uid in ids)
        ):
            raise HTTPException(422, "检查设备分组、UUID 和路由模式")
        config = request.model_dump(exclude={"enabled", "revision", "endpoint_updated_at"})
        try:
            config["devices"] = await metrics.inventory(groups)
        except metrics.CollectionError:
            raise HTTPException(503, "无法核实最新 GPU 清单，请检查监控转发")
        except ValueError as exc:
            raise HTTPException(422, str(exc))
    with db._lock, db._connect() as c:
        c.execute("BEGIN IMMEDIATE")
        check_revision(c, eid, request)
        c.execute(
            """INSERT INTO endpoint_resource_bindings VALUES(?,?,?,?,?,?,NULL)
          ON CONFLICT(endpoint_id) DO UPDATE SET revision=excluded.revision,
          enabled=excluded.enabled,confirmed_at=excluded.confirmed_at,config=excluded.config,
          endpoint_updated_at=excluded.endpoint_updated_at,invalid_reason=NULL""",
            (
                eid,
                request.revision + 1,
                request.enabled,
                time.time(),
                request.endpoint_updated_at,
                dump(config),
            ),
        )
        return get_binding(c, eid)


def retryable(row):
    return row["state"] in ("partial", "unavailable") and row["error_code"] not in RETRY_BLOCKED


def merge_coverage(out, info):
    for k, v in info.items():
        item = out.setdefault(k, dict(missing=[], max_gap_s=0))
        item["missing"] = sorted(set(item["missing"] + v["missing"]))
        item["max_gap_s"] = max(item["max_gap_s"], v["max_gap_s"])
        for field in ("samples", "complete_buckets", "expected_buckets", "valid_points", "expected_points"):
            item[field] = item.get(field, 0) + v[field]


def read_resources(c, jid, enabled):
    if not c.execute("SELECT 1 FROM eval_jobs WHERE job_id=?", (jid,)).fetchone():
        raise HTTPException(404, "任务不存在")
    hist = c.execute("SELECT * FROM eval_resource_history WHERE job_id=?", (jid,)).fetchone()
    rows = c.execute(
        """SELECT s.*,r.summary_json,r.computed_at FROM eval_resource_segments s
        LEFT JOIN eval_resource_reports r ON s.segment_id=r.segment_id AND s.published_version=r.version
        WHERE s.job_id=? ORDER BY s.seq""",
        (jid,),
    ).fetchall()
    segments, groups, warnings = [], {}, set()
    if hist and hist["history_gap"]:
        warnings.add("history_gap")
    if hist and hist["open_segment_id"] and not any(r["state"] == "recording" for r in rows):
        warnings.add("unsealed")
    ranges = []
    for row in rows:
        sid = row["segment_id"]
        snap = json.loads(row["snapshot_json"])
        counts = json.loads(row["request_counts_json"])
        segment = dict(
            segment_id=sid,
            start=row["started_at"],
            end=row["ended_at"],
            state=row["state"],
            version=row["published_version"],
            generation=row["generation"],
            attempts=row["attempts"],
            error=row["error_code"],
            end_reason=row["end_reason"],
            scope=row["scope"],
            sharing=row["sharing"],
            snapshot=snap,
            counts=counts,
            can_retry=enabled and retryable(row),
            nodes={},
        )
        segments.append(segment)
        if row["ended_at"]:
            ranges.append((row["started_at"], row["ended_at"]))
        if snap["model_changed"]:
            warnings.add("model_changed")
        if counts.get("attempted", 0) > counts.get("completed", 0):
            warnings.add("incomplete_attempts")
        if row["sharing"] == "possible":
            warnings.add("overlap")
            segment["overlaps"] = [
                dict(x)
                for x in c.execute(
                    """SELECT DISTINCT a.uuid,b.job_id,b.started_at,b.ended_at
                FROM eval_resource_devices a JOIN eval_resource_devices d ON a.uuid=d.uuid
                JOIN eval_resource_segments b ON b.segment_id=d.segment_id
                WHERE a.segment_id=? AND b.job_id<>? AND b.state!='interrupted'
                AND b.started_at<coalesce(?,1e20) AND coalesce(b.ended_at,1e20)>?
                ORDER BY b.started_at,b.job_id,a.uuid""",
                    (sid, jid, row["ended_at"], row["started_at"]),
                )
            ]
        data = json.loads(row["summary_json"] or "{}")
        for node in sorted({d["node"] for d in snap["devices"]}):
            cards = [d for d in snap["devices"] if d["node"] == node]
            key = (
                snap["source_id"],
                snap["endpoint_id"],
                snap["revision"],
                snap["model"],
                snap["precision"],
                node,
                tuple(sorted((d["uuid"], d["replica"]) for d in cards)),
                row["scope"],
                snap["algorithm"],
                snap["step_s"],
            )
            group = groups.setdefault(
                key,
                dict(
                    node=node,
                    scope=row["scope"],
                    sharing="unknown",
                    candidate_uuids=[d["uuid"] for d in cards],
                    confirmed_uuids=[],
                    devices=cards,
                    segment_ids=[],
                    model=snap["model"],
                    revision=snap["revision"],
                    coverage={},
                    stats={},
                    per_card={},
                ),
            )
            group["segment_ids"].append(sid)
            if row["sharing"] == "possible":
                group["sharing"] = "possible"
            if node not in data:
                group["missing_segments"] = True
                continue
            info = data[node]
            segment["nodes"][node] = dict(
                summary=metrics.summary(info["stats"].get("", {})),
                coverage=info["coverage"],
                errors=info["errors"],
                tail_s=info["tail_s"],
                width=info["width"],
            )
            merge_coverage(group["coverage"], info["coverage"])
            for uid, stats in info["stats"].items():
                metrics.combine(group["per_card"].setdefault(uid, {}) if uid else group["stats"], stats)
    for g in groups.values():
        g["summary"] = metrics.summary(g.pop("stats"))
        g["per_card"] = {uid: metrics.summary(stats) for uid, stats in g["per_card"].items()}
        if any(r["complete_buckets"] < 3 for r in g["coverage"].values()):
            warnings.add("few_samples")
    states = [s["state"] for s in segments]
    quality = "unavailable"
    if any(s["version"] for s in segments):
        quality = (
            "complete"
            if all(s == "ready" for s in states)
            and not warnings.intersection({"history_gap", "unsealed", "model_changed"})
            else "partial"
        )
    state = next((s for s in ACTIVE if s in states), None)
    if not state:
        state = (
            "not_recorded"
            if not states
            else "ready"
            if quality == "complete"
            else "partial"
            if quality == "partial"
            else states[0]
            if len(set(states)) == 1
            else "unavailable"
        )
    active = 0
    last = 0
    for a, b in sorted(ranges):
        active += max(0, b - max(a, last))
        last = max(last, b)
    result = dict(
        job_id=jid,
        state=state,
        quality=quality,
        segments=segments,
        groups=list(groups.values()),
        active_seconds=active,
        elapsed_seconds=last - min(a for a, b in ranges) if ranges else 0,
        computed_at=max((r["computed_at"] for r in rows if r["computed_at"]), default=None),
        warnings=sorted(warnings),
        can_retry=any(s["can_retry"] for s in segments),
    )
    result["resource_revision"] = hashlib.sha256(dump(result).encode()).hexdigest()[:20]
    return result


def read(db, jid, revision=None, curve=None):
    with db._connect() as c:
        c.execute("BEGIN")
        result = read_resources(c, jid, db.resources_enabled)
        if revision and revision != result["resource_revision"]:
            raise HTTPException(409, "resource_changed")
        if not curve:
            return result
        sid, node, key, uid = curve
        segment = next((s for s in result["segments"] if s["segment_id"] == sid), None)
        if not segment or node not in segment["nodes"]:
            raise HTTPException(404, "执行段或节点无数据")
        if uid and not any(d["uuid"] == uid and d["node"] == node for d in segment["snapshot"]["devices"]):
            raise HTTPException(422, "设备不属于本次执行")
        units = {
            "power": "W",
            "used": "GiB",
            "used_pct": "%",
            "temperature": "℃",
            "util": "%",
            "spread": "pp",
        }
        if key not in units:
            raise HTTPException(422, "不支持该指标")
        raw = c.execute(
            "SELECT series_json FROM eval_resource_reports WHERE segment_id=? AND version=?",
            (sid, segment["version"]),
        ).fetchone()[0]
        points = json.loads(raw)[node].get(uid + ":" + key, [])
        return dict(
            unit=units[key],
            points=points,
            width=segment["nodes"][node]["width"],
            resource_revision=result["resource_revision"],
        )


def markdown(result):
    def clean(value):
        return (
            html.escape(str(value or "—"))
            .replace("|", "／")
            .replace("\n", " ")
            .replace("\r", " ")
            .replace("`", "'")
        )

    def date(t):
        return (
            datetime.fromtimestamp(t, timezone(timedelta(hours=8))).strftime("%Y-%m-%d %H:%M:%S")
            if t
            else "—"
        )

    def fmt(v):
        return "—" if v is None else f"{v:.2f}"

    if not result["segments"] and not result["warnings"]:
        return ""
    translations = {
        "ready": "已采集",
        "complete": "完整",
        "partial": "部分缺测",
        "unavailable": "暂无数据",
        "unbound": "未绑定固定设备",
        "unsealed": "执行段未关闭",
        "interrupted": "执行中断",
        "history_gap": "仅覆盖部分执行历史",
        "model_changed": "实际模型发生变化",
        "incomplete_attempts": "存在未完成的请求尝试",
        "overlap": "可能与其他任务共享",
        "few_samples": "有效样本不足",
        "queued": "等待采集",
        "recording": "记录中",
        "collecting": "采集中",
        "retry_wait": "等待重试",
        "missing_points": "监控缺测",
        "too_short": "执行不足一个周期",
        "no_successful_stream": "无成功响应流",
    }
    lines = [
        "",
        "## 硬件资源分析",
        "",
        f"执行窗口合计 {result['active_seconds']:.2f} 秒 · 覆盖{translations[result['quality']]} · 快照 {result['resource_revision']}",
        "",
        "以下为部署范围观测，实际命中显卡和独占情况未知。时间为北京时间。",
        "",
    ]
    if result["warnings"]:
        lines.append("提示 · " + "、".join(translations.get(w, w) for w in result["warnings"]))
    for i, s in enumerate(result["segments"], 1):
        snap = s["snapshot"]
        lines.extend(
            [
                "",
                f"### 执行段 {i} · {translations.get(s['state'], s['state'])} {translations.get(s['error'],s['error'] or '')}",
                f"{date(s['start'])} 至 {date(s['end'])} · {clean(snap['model'])} · {clean(snap['precision'])} · {clean(snap.get('engine'))} · {clean(snap.get('strategy'))}",
                f"来源 {clean(snap['source_id'])} · 绑定 v{snap['revision']} · 采集版本 {s['version'] or '—'} · {snap['algorithm']}",
                f"请求尝试 {s['counts'].get('attempted',0)} 次 · 完整响应 {s['counts'].get('completed',0)} 次 · 采样周期 {snap['step_s']} 秒",
            ]
        )
    for g in result["groups"]:
        v = g["summary"]
        lines.extend(
            [
                "",
                f"### {clean(g['node'])} · {len(g['devices'])} 卡 · 绑定 v{g['revision']} · "
                + ("可能共享" if g["sharing"] == "possible" else "共享未知"),
                "",
                "| 指标 | 采样均值 | 观测峰值 | 完整周期 |",
                "|---|---:|---:|---:|",
            ]
        )
        for name, key, avg, peak in (
            ("功率 W", "power", "power_avg_w", "power_peak_w"),
            ("利用率 %", "util", "util_avg_pct", "util_peak_pct"),
            ("显存 GiB", "used", "used_avg_gib", "used_peak_gib"),
            ("显存占比 %", "used_pct", "used_avg_pct", "used_peak_pct"),
            ("温度 ℃", "temperature", "", "temp_max_c"),
            ("负载差 百分点", "util", "util_spread_avg_pp", "util_spread_peak_pp"),
        ):
            cov = g["coverage"].get(key)
            ratio = f"{cov['complete_buckets']}/{cov['expected_buckets']}" if cov else "—"
            lines.append(f"| {name} | {fmt(v.get(avg))} | {fmt(v[peak])} | {ratio} |")
        if g.get("missing_segments"):
            lines.append("\n仅汇总已采集段，分母未含无报告段。")
        lines.append("\n候选设备")
        for d in g["devices"]:
            lines.append(
                f"- GPU {d['gpu_index']} · {clean(d['model'])} · {clean(d['uuid'])} · {clean(d['replica'])}"
            )
    return "\n".join(lines) + "\n"


def install_resources(app, db):
    if db.resources_enabled:

        @app.on_event("startup")
        async def start():
            app.state.resource_worker = asyncio.create_task(Worker(db).run())

        @app.on_event("shutdown")
        async def stop():
            app.state.resource_worker.cancel()
            await asyncio.gather(app.state.resource_worker, return_exceptions=True)

    @app.get("/api/endpoints/{eid}/resource-binding")
    def current(eid: str):
        with db._connect() as c:
            c.execute("BEGIN")
            return dict(get_binding(c, eid), feature_enabled=db.resources_enabled)

    @app.put("/api/endpoints/{eid}/resource-binding")
    async def save(eid: str, request: Binding):
        if not db.resources_enabled:
            raise HTTPException(409, "硬件采集尚未启用")
        return await save_binding(db, eid, request)

    @app.get("/api/eval/jobs/{jid}/resources")
    def resources(jid: str):
        return read(db, jid)

    @app.get("/api/eval/jobs/{jid}/resources/series")
    def series(
        jid: str,
        segment_id: str,
        node: str,
        metric: str,
        uuid: str = "",
        resource_revision: Optional[str] = None,
    ):
        return read(db, jid, resource_revision, (segment_id, node, metric, uuid))

    @app.post("/api/eval/jobs/{jid}/resources/retry", status_code=202)
    def retry(jid: str, req: Retry):
        with db._lock, db._connect() as c:
            c.execute("BEGIN IMMEDIATE")
            row = c.execute(
                "SELECT * FROM eval_resource_segments WHERE job_id=? AND segment_id=?",
                (jid, req.segment_id),
            ).fetchone()
            if not row:
                raise HTTPException(404, "执行段不存在")
            if not db.resources_enabled:
                raise HTTPException(409, "采集未启用")
            if row["state"] in ACTIVE[1:]:
                return dict(state=row["state"], generation=row["generation"])
            if not retryable(row):
                raise HTTPException(409, "该执行段不支持补采")
            c.execute(
                """UPDATE eval_resource_segments SET state='queued',generation=generation+1,
                attempts=0,error_code=NULL,next_try_at=? WHERE segment_id=?""",
                (time.time(), req.segment_id),
            )
            return dict(state="queued", generation=row["generation"] + 1)
