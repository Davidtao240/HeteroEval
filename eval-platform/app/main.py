from __future__ import annotations

import json
import os
import uuid
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, PlainTextResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .datasets import PROMPT_TEMPLATES, compute_sha256, get_prompt_template, list_datasets, load_dataset, save_dataset
from .db import EvalDB
from .report import generate_compare_report, generate_job_report
from .runner import EvalRunner
from .perf import install
from .cluster import install_cluster
from . import energy, resources
from .cluster_models import LAB02_MOE, install_deployments

STATIC_DIR = Path(__file__).resolve().parent.parent / "static"


class EndpointUpsertRequest(BaseModel):
    id: str = Field(..., min_length=2, max_length=64)
    name: str = Field(..., min_length=2, max_length=120)
    base_url: str = Field(..., min_length=5)
    model_name: str = Field(..., min_length=1)
    hardware_tag: str = Field(default="A100-40GB")
    precision: str = Field(default="BF16")
    api_key_env: str = Field(default="")
    via_gateway: bool = Field(default=True)
    notes: str = Field(default="")
    cost_per_1m_tokens: Optional[float] = Field(default=None, ge=0, allow_inf_nan=False)
    cost_currency: Optional[Literal["USD", "CNY"]] = None
    runtime_api_key: Optional[str] = Field(default=None, description="API Key; saved encrypted when persist_api_key is true")
    persist_api_key: bool = Field(default=False, description="Encrypt the supplied API Key and save it locally")


class CreateJobRequest(BaseModel):
    energy_policy: Optional[energy.ep.Policy] = None
    name: str = Field(..., min_length=2, max_length=120)
    endpoint_id: str
    dataset_name: str = Field(default="math_reasoning_core")
    prompt_template: Optional[str] = None
    thinking_mode: str = Field(default="default", pattern="^(default|think|no_think)$")
    temperature: float = Field(default=0.0, ge=0.0, le=2.0)
    top_p: float = Field(default=1.0, gt=0.0, le=1.0)
    max_tokens: int = Field(default=1024, ge=32, le=16384)
    seed: Optional[int] = Field(default=42)
    concurrency: int = Field(default=2, ge=1, le=16)
    timeout_sec: float = Field(default=180.0, ge=5.0, le=600.0)
    sample_limit: Optional[int] = Field(default=None, ge=1, le=500)
    runtime_api_key: Optional[str] = Field(default=None)
    sandbox_mode: Optional[Literal["subprocess", "docker"]] = None


class DatasetUploadRequest(BaseModel):
    filename: str = Field(min_length=7, max_length=126)
    content: str = Field(min_length=1, max_length=4_000_000)


class HumanReviewRequest(BaseModel):
    human_label: Literal["", "pass", "fail", "uncertain"] = ""
    human_note: str = Field(default="", max_length=4000)


class CreateJudgeRequest(BaseModel):
    job_a_id: str
    job_b_id: str
    judge_endpoint_id: str
    swap_check: bool = Field(default=True)
    runtime_api_key: Optional[str] = Field(default=None)


class ImportSampleItem(BaseModel):
    sample_id: str
    category: str = ""
    question: str = ""
    reference_answer: str = ""
    raw_output: str = ""
    extracted_answer: str = ""
    rule_passed: bool = False
    error_type: str = ""
    ttft_ms: float = 0.0
    latency_ms: float = 0.0
    output_tokens: int = 0
    tps: float = 0.0


class ImportJobRequest(BaseModel):
    name: str
    model_name: str
    hardware_tag: str = "Local GPU"
    precision: str = "4bit"
    dataset_name: str = "humaneval_plus"
    dataset_version: str = "v0.1.9"
    task_type: str = "code"
    prompt_template: str = "humaneval_imported"
    sampling_params: Dict[str, Any] = Field(default_factory=lambda: {"temperature": 0.0})
    samples: List[ImportSampleItem]


def create_app(db_path: Optional[Path] = None) -> FastAPI:
    app = FastAPI(
        title="HeteroEval · LLM Evaluation Platform",
        description="Visual multi-model LLM evaluation platform with SSE telemetry, checkpoint resume, and position-swap LLM-as-a-Judge.",
        version="1.0.0",
    )
    db = EvalDB(db_path=db_path)
    runner = EvalRunner(db=db, endpoint_limits={"qwen38-27b-p40-lab02-lab": 8, LAB02_MOE: 6})
    app.state.db = db
    app.state.runner = runner
    perf = install(app, runner)
    install_cluster(app)
    resources.install_resources(app, db)
    energy.install(app, db, perf)
    install_deployments(app, runner)

    if STATIC_DIR.exists():
        app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

    @app.get("/", include_in_schema=False)
    async def index() -> FileResponse:
        index_path = STATIC_DIR / "index.html"
        if not index_path.exists():
            raise HTTPException(status_code=404, detail="Dashboard UI not found")
        return FileResponse(str(index_path))

    @app.get("/api/health")
    async def health() -> Dict[str, Any]:
        return {"status": "ok", "db": str(db.db_path)}

    @app.get("/api/infra/status")
    async def infra_status() -> Dict[str, Any]:
        return await runner.probe_infra()

    @app.get("/api/datasets")
    async def api_list_datasets() -> Dict[str, Any]:
        return {
            "datasets": list_datasets(),
            "prompt_templates": [get_prompt_template(k) for k in PROMPT_TEMPLATES],
        }

    @app.post("/api/datasets/upload", status_code=201)
    async def api_upload_dataset(req: DatasetUploadRequest) -> Dict[str, Any]:
        try:
            return {"dataset": save_dataset(req.filename, req.content)}
        except FileExistsError as exc:
            raise HTTPException(status_code=409, detail="Dataset name already exists. Use a new name to preserve its version.") from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/api/endpoints")
    async def api_list_endpoints() -> Dict[str, Any]:
        eps = db.list_endpoints()
        for ep in eps:
            ep.update(runner.endpoint_key_status(ep))
            ep["resources_enabled"] = db.resources_enabled
            ep["concurrency_limit"] = runner.endpoint_limit(ep["id"])
        return {"endpoints": eps}

    @app.post("/api/endpoints")
    async def api_upsert_endpoint(req: EndpointUpsertRequest) -> Dict[str, Any]:
        key = (req.runtime_api_key or "").strip()
        try:
            saved = db.upsert_endpoint(
                req.model_dump(exclude={"runtime_api_key", "persist_api_key"}),
                api_key_to_save=key if key and req.persist_api_key else None,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if key:
            if req.persist_api_key:
                runner.clear_runtime_api_key(saved["id"])
            else:
                runner.set_runtime_api_key(saved["id"], key)
        saved.update(runner.endpoint_key_status(saved))
        return {"endpoint": saved}

    @app.delete("/api/endpoints/{endpoint_id:path}")
    async def api_delete_endpoint(endpoint_id: str, updated_at: Optional[float] = None) -> Dict[str, Any]:
        perf.guard(endpoint_id)
        try:
            deleted = await runner.delete_endpoint(endpoint_id, updated_at)
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        if not deleted:
            raise HTTPException(status_code=404, detail="端点不存在或已删除。")
        return {"endpoint_id": endpoint_id, "deleted": True}

    @app.get("/api/eval/jobs")
    async def api_list_jobs() -> Dict[str, Any]:
        jobs = db.list_jobs()
        try:
            with db._connect() as conn:
                latest = {r["job_id"]: r for r in conn.execute("""
                    SELECT job_id,state,snapshot_json FROM eval_resource_segments
                    JOIN (SELECT job_id, MAX(seq) AS seq FROM eval_resource_segments GROUP BY job_id)
                    USING(job_id,seq)""")}
                energy_latest = {}
                if "eval" in db.energy_paths:
                    energy_latest = dict(conn.execute("SELECT jid,state FROM energy_units ORDER BY a"))
            for job in jobs:
                if job["job_id"] in energy_latest:
                    job["energy_state"] = energy_latest[job["job_id"]]
                row = latest.get(job["job_id"])
                if row:
                    job["resource_state"] = row["state"]
                    cards = json.loads(row["snapshot_json"])["devices"]
                    job["resource_nodes"] = sorted({d["node"] for d in cards})
        except Exception:
            resources.log.error("Resource summaries unavailable")
        return {"jobs": jobs}

    @app.post("/api/eval/jobs")
    async def api_create_job(req: CreateJobRequest) -> Dict[str, Any]:
        energy.ep.validate_refs(req.energy_policy)
        perf.guard(req.endpoint_id)
        endpoint = db.get_endpoint(req.endpoint_id)
        if not endpoint:
            raise HTTPException(status_code=404, detail=f"Endpoint '{req.endpoint_id}' not found")
        if req.runtime_api_key:
            runner.set_runtime_api_key(endpoint["id"], req.runtime_api_key)

        try:
            ds = load_dataset(req.dataset_name, limit=req.sample_limit)
            default_template = {"math": "math_cot_boxed", "mcq": "mcq_cot_choice", "code": "code_python_clean"}
            tpl = get_prompt_template(req.prompt_template or default_template[ds["task_type"]])
            if tpl["task_type"] != ds["task_type"]:
                raise ValueError("Prompt template must match the dataset task type.")
            if ds["task_type"] == "code" and ds["version"] == "custom-jsonl" and req.sandbox_mode == "subprocess":
                raise ValueError("Imported code benchmarks require Docker mode.")
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc))

        job_id = f"eval-{uuid.uuid4().hex[:10]}"
        job_spec = {
            "job_id": job_id,
            "name": req.name,
            "endpoint_id": endpoint["id"],
            "model_name": endpoint["model_name"],
            "hardware_tag": endpoint["hardware_tag"],
            "precision": endpoint["precision"],
            "dataset_name": ds["name"],
            "dataset_version": ds["version"],
            "dataset_sha256": ds["sha256"],
            "task_type": ds["task_type"],
            "prompt_template": tpl["name"],
            "prompt_hash": tpl["hash"],
            "thinking_mode": req.thinking_mode,
            "sampling_params": {
                **({"energy_policy": req.energy_policy.model_dump()} if req.energy_policy else {}),
                "temperature": req.temperature,
                "top_p": req.top_p,
                "max_tokens": req.max_tokens,
                "seed": req.seed,
                "concurrency": req.concurrency,
                "timeout_sec": req.timeout_sec,
                **({"sandbox_mode": req.sandbox_mode or ("docker" if ds["version"] == "custom-jsonl" else "subprocess")}
                   if ds["task_type"] == "code" else {}),
            },
        }
        created = db.create_job(job_spec, ds["samples"])
        runner.start_job_background(job_id)
        return {"job": created}

    @app.get("/api/eval/jobs/{job_id}")
    async def api_get_job(job_id: str) -> Dict[str, Any]:
        job = db.get_job(job_id)
        if not job:
            raise HTTPException(status_code=404, detail="Job not found")
        return {"job": job, "results": db.get_job_results(job_id)}

    @app.get("/api/eval/jobs/{job_id}/breakdown")
    async def api_job_breakdown(job_id: str) -> Dict[str, Any]:
        if not db.get_job(job_id):
            raise HTTPException(status_code=404, detail="Job not found")
        return db.get_job_breakdown(job_id)

    @app.post("/api/eval/jobs/{job_id}/samples/{sample_id:path}/human-review")
    async def api_human_review(job_id: str, sample_id: str, req: HumanReviewRequest) -> Dict[str, Any]:
        if not db.save_human_review(job_id, sample_id, req.human_label, req.human_note):
            raise HTTPException(status_code=404, detail="Sample not found")
        return {"sample_id": sample_id, **req.model_dump(), **db.get_job_breakdown(job_id)}

    @app.post("/api/eval/jobs/{job_id}/resume")
    async def api_resume_job(job_id: str) -> Dict[str, Any]:
        job = db.get_job(job_id)
        if job:
            perf.guard(job["endpoint_id"])
        try:
            job, count = await runner.resume_job(job_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail="Job not found") from exc
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        message = f"Resumed {count} pending/failed sample(s)" if count else "All samples already completed"
        return {"job": job, "resumed_samples": count, "message": message}

    @app.post("/api/eval/jobs/{job_id}/pause")
    async def api_pause_job(job_id: str) -> Dict[str, Any]:
        try:
            job = await runner.pause_job(job_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail="Job not found") from exc
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return {"job": job}

    @app.delete("/api/eval/jobs/{job_id}")
    async def api_delete_job(job_id: str) -> Dict[str, Any]:
        try:
            await runner.delete_job(job_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail="Job not found") from exc
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return {"job_id": job_id, "deleted": True}

    @app.post("/api/eval/jobs/import")
    async def api_import_job(req: ImportJobRequest) -> Dict[str, Any]:
        if not req.samples:
            raise HTTPException(status_code=400, detail="samples cannot be empty")
        job_id = f"imp-{uuid.uuid4().hex[:10]}"
        sample_dicts = [s.model_dump() for s in req.samples]
        job = db.import_completed_job(
            {
                "job_id": job_id,
                "name": req.name,
                "endpoint_id": "imported",
                "model_name": req.model_name,
                "hardware_tag": req.hardware_tag,
                "precision": req.precision,
                "dataset_name": req.dataset_name,
                "dataset_version": req.dataset_version,
                "dataset_sha256": compute_sha256(sample_dicts),
                "task_type": req.task_type,
                "prompt_template": req.prompt_template,
                "prompt_hash": compute_sha256(req.prompt_template),
                "sampling_params": req.sampling_params,
            },
            sample_dicts,
        )
        return {"job": job}

    @app.get("/api/eval/compare")
    async def api_compare_jobs(
        job_a: str = Query(...),
        job_b: str = Query(...),
    ) -> Dict[str, Any]:
        ja = db.get_job(job_a)
        jb = db.get_job(job_b)
        if not ja or not jb:
            raise HTTPException(status_code=404, detail="One or both jobs not found")
        ra = {r["sample_id"]: r for r in db.get_job_results(job_a)}
        rb = {r["sample_id"]: r for r in db.get_job_results(job_b)}
        common = sorted(set(ra.keys()) & set(rb.keys()))
        diffs: List[Dict[str, Any]] = []
        for sid in common:
            a, b = ra[sid], rb[sid]
            pa, pb = bool(a["rule_passed"]), bool(b["rule_passed"])
            if pa == pb:
                diff_status = "both_pass" if pa else "both_fail"
            elif (not pa) and pb:
                diff_status = "b_improved"
            else:
                diff_status = "b_regressed"
            diffs.append(
                {
                    "sample_id": sid,
                    "category": a.get("category", ""),
                    "question": a["question"],
                    "reference_answer": a["reference_answer"],
                    "diff_status": diff_status,
                    "a_passed": pa,
                    "b_passed": pb,
                    "a_extracted": a.get("extracted_answer", ""),
                    "b_extracted": b.get("extracted_answer", ""),
                    "a_output": a.get("final_answer") or a.get("raw_output", ""),
                    "b_output": b.get("final_answer") or b.get("raw_output", ""),
                    "a_think_tokens": a.get("think_tokens", 0),
                    "b_think_tokens": b.get("think_tokens", 0),
                    "a_ttft_ms": a.get("ttft_ms", 0.0),
                    "b_ttft_ms": b.get("ttft_ms", 0.0),
                    "a_tps": a.get("tps", 0.0),
                    "b_tps": b.get("tps", 0.0),
                }
            )
        return {"job_a": ja, "job_b": jb, "diffs": diffs}

    @app.get("/api/eval/jobs/{job_id}/report")
    def api_job_report(job_id: str, resource_revision: Optional[str] = None, energy_revision: Optional[str] = None) -> PlainTextResponse:
        job = db.get_job(job_id)
        if not job:
            raise HTTPException(status_code=404, detail="Job not found")
        md = generate_job_report(job, db.get_job_results(job_id))
        try:
            md += resources.markdown(resources.read(db, job_id, resource_revision))
        except HTTPException:
            raise
        except Exception:
            resources.log.error("Hardware report unavailable for %s", job_id)
            md += "\n\n硬件数据暂不可用。\n"
        lines = energy.report(db.energy_paths, "eval", job_id, energy_revision)
        if lines:
            md += "\n\n## " + "\n\n".join(lines) + "\n"
        return PlainTextResponse(md, media_type="text/markdown; charset=utf-8")

    @app.get("/api/eval/compare/report")
    async def api_compare_report(
        job_a: str = Query(...),
        job_b: str = Query(...),
        judge_id: Optional[str] = Query(default=None),
    ) -> PlainTextResponse:
        cmp_data = await api_compare_jobs(job_a=job_a, job_b=job_b)
        jrun = db.get_judge_run(judge_id) if judge_id else None
        md = generate_compare_report(cmp_data["job_a"], cmp_data["job_b"], cmp_data["diffs"], judge_run=jrun)
        return PlainTextResponse(md, media_type="text/markdown; charset=utf-8")

    # --- LLM-as-a-Judge Routes ---
    @app.get("/api/judge/runs")
    async def api_list_judge_runs() -> Dict[str, Any]:
        return {"judge_runs": db.list_judge_runs()}

    @app.post("/api/judge/runs")
    async def api_create_judge_run(req: CreateJudgeRequest) -> Dict[str, Any]:
        perf.guard(req.judge_endpoint_id)
        ja = db.get_job(req.job_a_id)
        jb = db.get_job(req.job_b_id)
        ep = db.get_endpoint(req.judge_endpoint_id)
        if not ja or not jb:
            raise HTTPException(status_code=404, detail="job_a or job_b not found")
        if not ep:
            raise HTTPException(status_code=404, detail="Judge endpoint not found")
        if req.runtime_api_key:
            runner.set_runtime_api_key(ep["id"], req.runtime_api_key)

        ra = {r["sample_id"] for r in db.get_job_results(req.job_a_id)}
        rb = {r["sample_id"] for r in db.get_job_results(req.job_b_id)}
        common_cnt = len(ra & rb)
        if common_cnt == 0:
            raise HTTPException(status_code=400, detail="Jobs have no overlapping samples to judge")

        judge_id = f"judge-{uuid.uuid4().hex[:10]}"
        created = db.create_judge_run(
            {
                "judge_id": judge_id,
                "job_a_id": req.job_a_id,
                "job_b_id": req.job_b_id,
                "judge_endpoint_id": ep["id"],
                "judge_model": ep["model_name"],
                "swap_check": req.swap_check,
                "total_pairs": common_cnt,
            }
        )
        runner.start_judge_background(judge_id)
        return {"judge_run": created}

    @app.get("/api/judge/runs/{judge_id}")
    async def api_get_judge_run(judge_id: str) -> Dict[str, Any]:
        run = db.get_judge_run(judge_id)
        if not run:
            raise HTTPException(status_code=404, detail="Judge run not found")
        return {"judge_run": run, "pairs": db.get_judge_pairs(judge_id)}

    return app


app = create_app(Path(os.environ["HETEROEVAL_DB_PATH"]) if os.environ.get("HETEROEVAL_DB_PATH") else None)
