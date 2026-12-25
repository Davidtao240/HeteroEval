from __future__ import annotations

import json
import math
import os
import sqlite3
import threading
import time
from pathlib import Path
from statistics import median
from typing import Any, Dict, List, Optional

from cryptography.fernet import Fernet, InvalidToken

from .datasets import format_question
from . import resource_store

DEFAULT_DB_PATH = Path(__file__).resolve().parent.parent / "data" / "heteroeval.db"


class EvalDB:
    """Thread-safe SQLite store for endpoints, versioned eval jobs, checkpointed sample results, and judge runs."""

    def __init__(self, db_path: Optional[Path] = None) -> None:
        self.db_path = Path(db_path) if db_path else DEFAULT_DB_PATH
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._init_schema()
        self._migrate_schema()
        self._recover_interrupted_runs()
        self.resources_enabled = os.getenv("HETERO_EVAL_RESOURCES_ENABLED", "0") == "1"
        self.energy_enabled = False
        self.resource_source = os.getenv("HETERO_RESOURCE_SOURCE", "lab01-prometheus")
        with self._connect() as conn:
            resource_store.initialize(conn)

    def _migrate_schema(self) -> None:
        migrations = {
            "eval_results": {
                "token_source": "TEXT NOT NULL DEFAULT 'estimated'",
                "tpot_ms": "REAL",
                "human_label": "TEXT NOT NULL DEFAULT ''",
                "human_note": "TEXT NOT NULL DEFAULT ''",
            },
            "eval_jobs": {
                "usage_coverage": "REAL NOT NULL DEFAULT 0.0",
                "median_tpot_ms": "REAL",
                "p95_tpot_ms": "REAL",
                "tpot_samples": "INTEGER NOT NULL DEFAULT 0",
            },
            "endpoints": {
                "cost_per_1m_tokens": "REAL NOT NULL DEFAULT 0.0",
                "cost_currency": "TEXT NOT NULL DEFAULT 'USD'",
            },
        }
        with self._lock, self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            for table, definitions in migrations.items():
                existing = {row["name"] for row in conn.execute(f"PRAGMA table_info({table})")}
                for column, definition in definitions.items():
                    if column not in existing:
                        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")

    def _recover_interrupted_runs(self) -> None:
        now = time.time()
        with self._lock, self._connect() as conn:
            conn.execute(
                "UPDATE eval_jobs SET status = 'paused', finished_at = ?, error_message = ? WHERE status = 'running'",
                (now, "Interrupted by server restart; click Resume"),
            )
            conn.execute(
                "UPDATE judge_runs SET status = 'failed', finished_at = ?, error_message = ? WHERE status = 'running'",
                (now, "Interrupted by server restart"),
            )
            conn.execute(
                """
                UPDATE eval_jobs SET stream_incomplete_count = (
                    SELECT COUNT(*) FROM eval_results
                    WHERE eval_results.job_id = eval_jobs.job_id
                      AND status = 'failed' AND stream_complete = 0
                      AND (error_type = 'stream_incomplete' OR ttft_ms > 0)
                )
                WHERE stream_incomplete_count > 0
                """
            )

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=30.0, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        return conn

    def _init_schema(self) -> None:
        with self._lock, self._connect() as conn:
            # Seed only on first creation, even if the user later removes every endpoint.
            first_setup = not conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='endpoints'"
            ).fetchone()
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS endpoints (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    base_url TEXT NOT NULL,
                    model_name TEXT NOT NULL,
                    hardware_tag TEXT NOT NULL,
                    precision TEXT NOT NULL DEFAULT 'BF16',
                    api_key_env TEXT NOT NULL DEFAULT '',
                    via_gateway INTEGER NOT NULL DEFAULT 1,
                    notes TEXT NOT NULL DEFAULT '',
                    updated_at REAL NOT NULL
                );

                CREATE TABLE IF NOT EXISTS endpoint_credentials (
                    endpoint_id TEXT PRIMARY KEY REFERENCES endpoints(id) ON DELETE CASCADE,
                    encrypted_key BLOB NOT NULL
                );

                CREATE TABLE IF NOT EXISTS eval_jobs (
                    job_id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    endpoint_id TEXT NOT NULL,
                    model_name TEXT NOT NULL,
                    hardware_tag TEXT NOT NULL,
                    precision TEXT NOT NULL,
                    dataset_name TEXT NOT NULL,
                    dataset_version TEXT NOT NULL,
                    dataset_sha256 TEXT NOT NULL,
                    task_type TEXT NOT NULL,
                    prompt_template TEXT NOT NULL,
                    prompt_hash TEXT NOT NULL,
                    thinking_mode TEXT NOT NULL DEFAULT 'default',
                    sampling_params_json TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'pending',
                    total_samples INTEGER NOT NULL DEFAULT 0,
                    completed_samples INTEGER NOT NULL DEFAULT 0,
                    failed_samples INTEGER NOT NULL DEFAULT 0,
                    passed_samples INTEGER NOT NULL DEFAULT 0,
                    accuracy REAL NOT NULL DEFAULT 0.0,
                    avg_ttft_ms REAL NOT NULL DEFAULT 0.0,
                    p95_ttft_ms REAL NOT NULL DEFAULT 0.0,
                    avg_latency_ms REAL NOT NULL DEFAULT 0.0,
                    avg_tps REAL NOT NULL DEFAULT 0.0,
                    avg_think_tokens REAL NOT NULL DEFAULT 0.0,
                    stream_incomplete_count INTEGER NOT NULL DEFAULT 0,
                    created_at REAL NOT NULL,
                    started_at REAL,
                    finished_at REAL,
                    error_message TEXT NOT NULL DEFAULT ''
                );

                CREATE TABLE IF NOT EXISTS eval_results (
                    job_id TEXT NOT NULL,
                    sample_id TEXT NOT NULL,
                    category TEXT NOT NULL DEFAULT '',
                    question TEXT NOT NULL,
                    reference_answer TEXT NOT NULL,
                    raw_output TEXT NOT NULL DEFAULT '',
                    think_content TEXT NOT NULL DEFAULT '',
                    final_answer TEXT NOT NULL DEFAULT '',
                    extracted_answer TEXT NOT NULL DEFAULT '',
                    rule_passed INTEGER NOT NULL DEFAULT 0,
                    error_type TEXT NOT NULL DEFAULT '',
                    ttft_ms REAL NOT NULL DEFAULT 0.0,
                    latency_ms REAL NOT NULL DEFAULT 0.0,
                    output_tokens INTEGER NOT NULL DEFAULT 0,
                    think_tokens INTEGER NOT NULL DEFAULT 0,
                    tps REAL NOT NULL DEFAULT 0.0,
                    stream_complete INTEGER NOT NULL DEFAULT 0,
                    request_id TEXT NOT NULL DEFAULT '',
                    status TEXT NOT NULL DEFAULT 'pending',
                    updated_at REAL NOT NULL,
                    PRIMARY KEY (job_id, sample_id),
                    FOREIGN KEY (job_id) REFERENCES eval_jobs(job_id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS judge_runs (
                    judge_id TEXT PRIMARY KEY,
                    job_a_id TEXT NOT NULL,
                    job_b_id TEXT NOT NULL,
                    judge_endpoint_id TEXT NOT NULL,
                    judge_model TEXT NOT NULL,
                    swap_check INTEGER NOT NULL DEFAULT 1,
                    status TEXT NOT NULL DEFAULT 'pending',
                    total_pairs INTEGER NOT NULL DEFAULT 0,
                    completed_pairs INTEGER NOT NULL DEFAULT 0,
                    a_wins INTEGER NOT NULL DEFAULT 0,
                    b_wins INTEGER NOT NULL DEFAULT 0,
                    ties INTEGER NOT NULL DEFAULT 0,
                    inconsistent_pairs INTEGER NOT NULL DEFAULT 0,
                    position_consistency REAL NOT NULL DEFAULT 0.0,
                    rule_agreement_pairs INTEGER NOT NULL DEFAULT 0,
                    rule_agreement_matched INTEGER NOT NULL DEFAULT 0,
                    rule_agreement_rate REAL NOT NULL DEFAULT 0.0,
                    created_at REAL NOT NULL,
                    finished_at REAL,
                    error_message TEXT NOT NULL DEFAULT ''
                );

                CREATE TABLE IF NOT EXISTS judge_pair_results (
                    judge_id TEXT NOT NULL,
                    sample_id TEXT NOT NULL,
                    forward_winner TEXT NOT NULL DEFAULT '',
                    reverse_winner TEXT NOT NULL DEFAULT '',
                    final_winner TEXT NOT NULL DEFAULT '',
                    consistent INTEGER NOT NULL DEFAULT 0,
                    rule_diff TEXT NOT NULL DEFAULT '',
                    rule_agreed INTEGER,
                    forward_reason TEXT NOT NULL DEFAULT '',
                    reverse_reason TEXT NOT NULL DEFAULT '',
                    updated_at REAL NOT NULL,
                    PRIMARY KEY (judge_id, sample_id),
                    FOREIGN KEY (judge_id) REFERENCES judge_runs(judge_id) ON DELETE CASCADE
                );
                """
            )

            if first_setup:
                self._seed_default_endpoints(conn)

    def _seed_default_endpoints(self, conn: sqlite3.Connection) -> None:
        now = time.time()
        defaults = [
            (
                "qwen3-14b-a100-tp2",
                "Qwen3-14B (Dual A100 TP=2 via Go Gateway)",
                "http://127.0.0.1:8083/v1",
                "qwen3",
                "2x A100-40GB (TP=2)",
                "BF16",
                "HETERO_XINFERENCE_API_KEY",
                1,
                "A100 GPU 0+1 via Xinference 19010 & local Go Gateway 8083",
                now,
            ),
            (
                "qwen25-7b-rtx",
                "Qwen2.5-7B-Instruct (TITAN RTX via Go Gateway)",
                "http://127.0.0.1:8083/v1",
                "qwen2.5-instruct",
                "1x TITAN RTX 24GB",
                "FP16",
                "HETERO_XINFERENCE_API_KEY",
                1,
                "TITAN RTX GPU 2 via Xinference 19010 & local Go Gateway 8083",
                now,
            ),
            (
                "glm-5090-p40",
                "GLM Cluster (5090 + P40 Read-Only API)",
                "http://127.0.0.1:9999/v1",
                "glm-4",
                "8x RTX 5090 + 16x P40 Cluster",
                "Cluster API",
                "HETERO_GLM_API_KEY",
                0,
                "Lab 24-GPU cluster OpenAI-compatible API (also used as cross-family Judge)",
                now,
            ),
        ]
        conn.executemany(
            """
            INSERT OR IGNORE INTO endpoints
            (id, name, base_url, model_name, hardware_tag, precision, api_key_env, via_gateway, notes, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            defaults,
        )

    # --- Endpoints ---
    @property
    def credential_key_path(self) -> Path:
        return self.db_path.with_name(self.db_path.name + ".key")

    def _credential_cipher(self, create: bool = False) -> Fernet:
        try:
            if create and not self.credential_key_path.exists():
                descriptor = os.open(
                    str(self.credential_key_path), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600
                )
                with os.fdopen(descriptor, "wb") as key_file:
                    key_file.write(Fernet.generate_key())
                    key_file.flush()
                    os.fsync(key_file.fileno())
            return Fernet(self.credential_key_path.read_bytes())
        except (OSError, ValueError) as exc:
            raise ValueError("无法读取端点加密密钥文件，请恢复与数据库配套的 .key 文件。") from exc

    def has_saved_api_key(self, endpoint_id: str) -> bool:
        with self._lock, self._connect() as conn:
            return conn.execute(
                "SELECT 1 FROM endpoint_credentials WHERE endpoint_id = ?", (endpoint_id,)
            ).fetchone() is not None

    def _save_endpoint_api_key(self, conn: sqlite3.Connection, endpoint_id: str, api_key: str) -> None:
        if not api_key.strip():
            raise ValueError("API Key 不能为空。")
        has_credentials = conn.execute("SELECT 1 FROM endpoint_credentials LIMIT 1").fetchone()
        cipher = self._credential_cipher(create=not has_credentials)
        payload = json.dumps([endpoint_id, api_key.strip()]).encode("utf-8")
        conn.execute(
            "INSERT INTO endpoint_credentials (endpoint_id, encrypted_key) VALUES (?, ?) "
            "ON CONFLICT(endpoint_id) DO UPDATE SET encrypted_key=excluded.encrypted_key",
            (endpoint_id, cipher.encrypt(payload)),
        )

    def get_saved_api_key(self, endpoint_id: str) -> str:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT encrypted_key FROM endpoint_credentials WHERE endpoint_id = ?", (endpoint_id,)
            ).fetchone()
            if row is None:
                return ""
            try:
                saved_id, api_key = json.loads(self._credential_cipher().decrypt(row["encrypted_key"]))
                if saved_id != endpoint_id:
                    raise ValueError("Credential endpoint mismatch")
                return api_key
            except (InvalidToken, ValueError) as exc:
                raise ValueError("无法解密端点 API Key，请恢复与数据库配套的 .key 文件。") from exc

    def list_endpoints(self) -> List[Dict[str, Any]]:
        with self._lock, self._connect() as conn:
            rows = conn.execute("SELECT * FROM endpoints ORDER BY id").fetchall()
            return [dict(r) for r in rows]

    def get_endpoint(self, endpoint_id: str) -> Optional[Dict[str, Any]]:
        with self._lock, self._connect() as conn:
            row = conn.execute("SELECT * FROM endpoints WHERE id = ?", (endpoint_id,)).fetchone()
            return dict(row) if row else None

    def delete_endpoint(self, endpoint_id: str, updated_at: Optional[float]) -> bool:
        with self._lock, self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT updated_at FROM endpoints WHERE id=?", (endpoint_id,)).fetchone()
            if not row:
                return False
            if updated_at is not None and row["updated_at"] != updated_at:
                raise ValueError("端点配置已更新，请刷新后重新确认。")
            if conn.execute(
                """SELECT 1 FROM eval_jobs WHERE endpoint_id=? AND status IN ('pending','running')
                   UNION ALL
                   SELECT 1 FROM judge_runs WHERE judge_endpoint_id=? AND status IN ('pending','running')
                   LIMIT 1""",
                (endpoint_id, endpoint_id),
            ).fetchone():
                raise ValueError("该端点有等待中或运行中的评估或裁判任务，请先暂停评估或等待任务完成。")
            # Foreign keys remove only local credentials and the current binding.
            conn.execute("DELETE FROM endpoints WHERE id=?", (endpoint_id,))
            return True

    def upsert_endpoint(self, ep: Dict[str, Any], api_key_to_save: Optional[str] = None) -> Dict[str, Any]:
        now = time.time()
        with self._lock, self._connect() as conn:
            # Keep endpoint edits and encrypted credentials in one transaction.
            conn.execute("BEGIN IMMEDIATE")
            previous = conn.execute("SELECT * FROM endpoints WHERE id=?", (ep["id"],)).fetchone()
            conn.execute(
                """
                INSERT INTO endpoints
                (id, name, base_url, model_name, hardware_tag, precision, api_key_env, via_gateway, notes, updated_at,
                 cost_per_1m_tokens, cost_currency)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, COALESCE(?, 0.0), COALESCE(?, 'USD'))
                ON CONFLICT(id) DO UPDATE SET
                    name=excluded.name,
                    base_url=excluded.base_url,
                    model_name=excluded.model_name,
                    hardware_tag=excluded.hardware_tag,
                    precision=excluded.precision,
                    api_key_env=excluded.api_key_env,
                    via_gateway=excluded.via_gateway,
                    notes=excluded.notes,
                    updated_at=excluded.updated_at,
                    cost_per_1m_tokens=COALESCE(?, endpoints.cost_per_1m_tokens),
                    cost_currency=COALESCE(?, endpoints.cost_currency)
                """,
                (
                    ep["id"],
                    ep["name"],
                    ep["base_url"].rstrip("/"),
                    ep["model_name"],
                    ep.get("hardware_tag", "Unknown GPU"),
                    ep.get("precision", "BF16"),
                    ep.get("api_key_env", ""),
                    1 if ep.get("via_gateway", False) else 0,
                    ep.get("notes", ""),
                    now,
                    ep.get("cost_per_1m_tokens"),
                    ep.get("cost_currency"),
                    ep.get("cost_per_1m_tokens"),
                    ep.get("cost_currency"),
                ),
            )
            if previous:
                current = conn.execute("SELECT * FROM endpoints WHERE id=?", (ep["id"],)).fetchone()
                if any(previous[k] != current[k] for k in ("base_url", "model_name", "via_gateway", "precision")):
                    conn.execute("""UPDATE endpoint_resource_bindings SET enabled=0,
                        revision=revision+1, invalid_reason='endpoint_changed' WHERE endpoint_id=?""", (ep["id"],))
            if api_key_to_save is not None:
                self._save_endpoint_api_key(conn, ep["id"], api_key_to_save)
        return self.get_endpoint(ep["id"])  # type: ignore[return-value]

    # --- Eval Jobs & Checkpointed Results ---
    def create_job(self, job: Dict[str, Any], samples: List[Dict[str, Any]]) -> Dict[str, Any]:
        now = time.time()
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT INTO eval_jobs (
                    job_id, name, endpoint_id, model_name, hardware_tag, precision,
                    dataset_name, dataset_version, dataset_sha256, task_type,
                    prompt_template, prompt_hash, thinking_mode, sampling_params_json,
                    status, total_samples, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?)
                """,
                (
                    job["job_id"],
                    job["name"],
                    job["endpoint_id"],
                    job["model_name"],
                    job["hardware_tag"],
                    job["precision"],
                    job["dataset_name"],
                    job["dataset_version"],
                    job["dataset_sha256"],
                    job["task_type"],
                    job["prompt_template"],
                    job["prompt_hash"],
                    job.get("thinking_mode", "default"),
                    json.dumps(job["sampling_params"], ensure_ascii=False, sort_keys=True),
                    len(samples),
                    now,
                ),
            )
            for s in samples:
                ref = s.get("test_code", "") if job["task_type"] == "code" else s.get("answer")
                conn.execute(
                    """
                    INSERT INTO eval_results (
                        job_id, sample_id, category, question, reference_answer, status, updated_at
                    ) VALUES (?, ?, ?, ?, ?, 'pending', ?)
                    """,
                    (
                        job["job_id"],
                        s["sample_id"],
                        s.get("category", ""),
                        format_question(s),
                        str(ref),
                        now,
                    ),
                )
        return self.get_job(job["job_id"])  # type: ignore[return-value]

    def list_jobs(self) -> List[Dict[str, Any]]:
        with self._lock, self._connect() as conn:
            rows = conn.execute("SELECT * FROM eval_jobs ORDER BY created_at DESC").fetchall()
            return [self._hydrate_job(dict(r)) for r in rows]

    def get_job(self, job_id: str) -> Optional[Dict[str, Any]]:
        with self._lock, self._connect() as conn:
            row = conn.execute("SELECT * FROM eval_jobs WHERE job_id = ?", (job_id,)).fetchone()
            return self._hydrate_job(dict(row)) if row else None

    def delete_job(self, job_id: str) -> bool:
        with self._lock, self._connect() as conn:
            cursor = conn.execute(
                "DELETE FROM eval_jobs WHERE job_id = ? AND status IN ('paused', 'failed', 'completed')",
                (job_id,),
            )
            return cursor.rowcount == 1

    def get_job_results(self, job_id: str) -> List[Dict[str, Any]]:
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM eval_results WHERE job_id = ? ORDER BY sample_id",
                (job_id,),
            ).fetchall()
            return [dict(r) for r in rows]

    def save_human_review(self, job_id: str, sample_id: str, label: str, note: str) -> bool:
        with self._lock, self._connect() as conn:
            return conn.execute(
                "UPDATE eval_results SET human_label = ?, human_note = ? WHERE job_id = ? AND sample_id = ?",
                (label, note, job_id, sample_id),
            ).rowcount == 1

    def get_job_breakdown(self, job_id: str) -> Dict[str, Any]:
        with self._lock, self._connect() as conn:
            categories = conn.execute(
                """
                SELECT COALESCE(NULLIF(category, ''), 'Uncategorized') AS category, COUNT(*) AS total,
                       SUM(status = 'completed') AS completed, SUM(status = 'failed') AS failed,
                       SUM(status = 'completed' AND rule_passed = 1) AS passed
                FROM eval_results WHERE job_id = ? GROUP BY 1 ORDER BY 1
                """, (job_id,),
            ).fetchall()
            review = conn.execute(
                """
                SELECT COUNT(CASE WHEN human_label != '' OR human_note != '' THEN 1 END) AS reviewed,
                       COUNT(CASE WHEN human_label = 'uncertain' THEN 1 END) AS uncertain,
                       COUNT(CASE WHEN status = 'completed' AND human_label IN ('pass','fail') THEN 1 END) AS comparable,
                       COUNT(CASE WHEN status = 'completed' AND
                            ((human_label = 'pass' AND rule_passed = 1) OR
                             (human_label = 'fail' AND rule_passed = 0)) THEN 1 END) AS agreed
                FROM eval_results WHERE job_id = ?
                """, (job_id,),
            ).fetchone()
            judge_rows = conn.execute(
                """
                SELECT j.judge_id, j.job_a_id, j.job_b_id, p.final_winner, a.human_label AS human_a,
                       b.human_label AS human_b, a.rule_passed AS rule_a, b.rule_passed AS rule_b
                FROM judge_runs j JOIN judge_pair_results p USING (judge_id)
                JOIN eval_results a ON a.job_id = j.job_a_id AND a.sample_id = p.sample_id
                JOIN eval_results b ON b.job_id = j.job_b_id AND b.sample_id = p.sample_id
                WHERE (j.job_a_id = ? OR j.job_b_id = ?)
                  AND j.status = 'completed' AND p.final_winner IN ('A','B','TIE')
                  AND a.status = 'completed' AND b.status = 'completed'
                  AND a.human_label IN ('pass','fail') AND b.human_label IN ('pass','fail')
                  AND a.question = b.question AND a.reference_answer = b.reference_answer
                  AND p.forward_reason NOT LIKE 'Judge HTTP %' AND p.forward_reason NOT LIKE 'Judge error:%'
                  AND p.reverse_reason NOT LIKE 'Judge HTTP %' AND p.reverse_reason NOT LIKE 'Judge error:%'
                ORDER BY j.created_at DESC, j.judge_id
                """, (job_id, job_id),
            ).fetchall()
        human_rule = dict(review)
        human_rule["agreement_rate"] = review["agreed"] / review["comparable"] if review["comparable"] else None
        by_judge: Dict[str, Dict[str, Any]] = {}
        for row in judge_rows:
            human = ("TIE" if row["human_a"] == row["human_b"] else "A" if row["human_a"] == "pass" else "B")
            rule = ("TIE" if row["rule_a"] == row["rule_b"] else "A" if row["rule_a"] else "B")
            stats = by_judge.setdefault(row["judge_id"], {
                "judge_id": row["judge_id"], "job_a_id": row["job_a_id"], "job_b_id": row["job_b_id"],
                "comparable": 0, "agreed": 0,
            })
            stats["comparable"] += 1
            stats["agreed"] += int(human == rule == row["final_winner"])
        for stats in by_judge.values():
            stats["agreement_rate"] = stats["agreed"] / stats["comparable"]
        return {
            "categories": [dict(row, accuracy=row["passed"] / row["total"]) for row in categories],
            "human_rule_agreement": human_rule,
            "three_way_agreement": list(by_judge.values()),
        }

    def get_pending_or_failed_samples(self, job_id: str) -> List[Dict[str, Any]]:
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM eval_results WHERE job_id = ? AND status != 'completed' ORDER BY sample_id",
                (job_id,),
            ).fetchall()
            return [dict(r) for r in rows]

    def update_job_status(
        self,
        job_id: str,
        status: str,
        started_at: Optional[float] = None,
        finished_at: Optional[float] = None,
        error_message: Optional[str] = None,
        trace=None,
    ) -> None:
        with self._lock, self._connect() as conn:
            fields = ["status = ?"]
            vals: List[Any] = [status]
            if started_at is not None:
                fields.append("started_at = COALESCE(started_at, ?)")
                vals.append(started_at)
            if finished_at is not None:
                fields.append("finished_at = ?")
                vals.append(finished_at)
            elif status in ("pending", "running"):
                fields.append("finished_at = NULL")
            if error_message is not None:
                fields.append("error_message = ?")
                vals.append(error_message)
            vals.append(job_id)
            conn.execute(f"UPDATE eval_jobs SET {', '.join(fields)} WHERE job_id = ?", vals)
            if status == "running":
                with resource_store.optional_write(conn, job_id):
                    if trace:
                        trace.mark(conn)
                    else:
                        conn.execute("""UPDATE eval_resource_history SET history_gap=1,
                            gap_reason='not_recorded' WHERE job_id=?""", (job_id,))

    def save_sample_result(self, job_id: str, sample_id: str, data: Dict[str, Any]) -> None:
        now = time.time()
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                UPDATE eval_results SET
                    raw_output = ?,
                    think_content = ?,
                    final_answer = ?,
                    extracted_answer = ?,
                    rule_passed = ?,
                    error_type = ?,
                    ttft_ms = ?,
                    tpot_ms = ?,
                    latency_ms = ?,
                    output_tokens = ?,
                    token_source = ?,
                    think_tokens = ?,
                    tps = ?,
                    stream_complete = ?,
                    request_id = ?,
                    status = ?,
                    updated_at = ?
                WHERE job_id = ? AND sample_id = ?
                """,
                (
                    data.get("raw_output", ""),
                    data.get("think_content", ""),
                    data.get("final_answer", ""),
                    data.get("extracted_answer", "") or "",
                    1 if data.get("rule_passed") else 0,
                    data.get("error_type", ""),
                    float(data.get("ttft_ms", 0.0)),
                    data.get("tpot_ms"),
                    float(data.get("latency_ms", 0.0)),
                    int(data.get("output_tokens", 0)),
                    data.get("token_source", "estimated"),
                    int(data.get("think_tokens", 0)),
                    float(data.get("tps", 0.0)),
                    1 if data.get("stream_complete") else 0,
                    data.get("request_id", ""),
                    data.get("status", "completed"),
                    now,
                    job_id,
                    sample_id,
                ),
            )
        self.recompute_job_metrics(job_id)

    def recompute_job_metrics(self, job_id: str) -> None:
        with self._lock, self._connect() as conn:
            rows = conn.execute("SELECT * FROM eval_results WHERE job_id = ?", (job_id,)).fetchall()
            if not rows:
                return
            total = len(rows)
            completed = [r for r in rows if r["status"] == "completed"]
            failed = [r for r in rows if r["status"] == "failed"]
            passed = [r for r in completed if r["rule_passed"] == 1]
            done_rows = completed + failed

            ttfts = sorted(r["ttft_ms"] for r in done_rows if r["ttft_ms"] > 0)
            tpots = sorted(r["tpot_ms"] for r in completed if r["tpot_ms"] is not None)
            latencies = [r["latency_ms"] for r in done_rows if r["latency_ms"] > 0]
            tps_vals = [r["tps"] for r in completed if r["tps"] > 0]
            think_vals = [r["think_tokens"] for r in completed]
            incomplete_cnt = sum(
                1 for r in failed if not r["stream_complete"] and (r["error_type"] == "stream_incomplete" or r["ttft_ms"] > 0)
            )

            accuracy = (len(passed) / total) if total else 0.0
            avg_ttft = (sum(ttfts) / len(ttfts)) if ttfts else 0.0
            p95_ttft = ttfts[min(len(ttfts) - 1, int(len(ttfts) * 0.95))] if ttfts else 0.0
            avg_lat = (sum(latencies) / len(latencies)) if latencies else 0.0
            avg_tps = (sum(tps_vals) / len(tps_vals)) if tps_vals else 0.0
            avg_think = (sum(think_vals) / len(think_vals)) if think_vals else 0.0
            usage_coverage = sum(row["token_source"] == "usage" for row in completed) / len(completed) if completed else 0.0

            conn.execute(
                """
                UPDATE eval_jobs SET
                    total_samples = ?,
                    completed_samples = ?,
                    failed_samples = ?,
                    passed_samples = ?,
                    accuracy = ?,
                    avg_ttft_ms = ?,
                    p95_ttft_ms = ?,
                    median_tpot_ms = ?,
                    p95_tpot_ms = ?,
                    tpot_samples = ?,
                    avg_latency_ms = ?,
                    avg_tps = ?,
                    avg_think_tokens = ?,
                    stream_incomplete_count = ?,
                    usage_coverage = ?
                WHERE job_id = ?
                """,
                (
                    total,
                    len(completed),
                    len(failed),
                    len(passed),
                    round(accuracy, 4),
                    round(avg_ttft, 2),
                    round(p95_ttft, 2),
                    median(tpots) if tpots else None,
                    tpots[math.ceil(len(tpots) * 0.95) - 1] if tpots else None,
                    len(tpots),
                    round(avg_lat, 2),
                    round(avg_tps, 2),
                    round(avg_think, 1),
                    incomplete_cnt,
                    usage_coverage,
                    job_id,
                ),
            )

    def import_completed_job(
        self,
        job: Dict[str, Any],
        sample_rows: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """Import historical benchmark results (e.g., existing HumanEval/EvalPlus runs) into versioned DB."""
        now = time.time()
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT INTO eval_jobs (
                    job_id, name, endpoint_id, model_name, hardware_tag, precision,
                    dataset_name, dataset_version, dataset_sha256, task_type,
                    prompt_template, prompt_hash, thinking_mode, sampling_params_json,
                    status, total_samples, created_at, started_at, finished_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'completed', ?, ?, ?, ?)
                """,
                (
                    job["job_id"],
                    job["name"],
                    job.get("endpoint_id", "imported"),
                    job["model_name"],
                    job.get("hardware_tag", "Local Imported"),
                    job.get("precision", "4bit"),
                    job["dataset_name"],
                    job.get("dataset_version", "imported"),
                    job["dataset_sha256"],
                    job.get("task_type", "code"),
                    job.get("prompt_template", "imported"),
                    job.get("prompt_hash", "imported"),
                    job.get("thinking_mode", "default"),
                    json.dumps(job.get("sampling_params", {}), ensure_ascii=False, sort_keys=True),
                    len(sample_rows),
                    now,
                    now,
                    now,
                ),
            )
            for row in sample_rows:
                conn.execute(
                    """
                    INSERT INTO eval_results (
                        job_id, sample_id, category, question, reference_answer,
                        raw_output, think_content, final_answer, extracted_answer,
                        rule_passed, error_type, ttft_ms, latency_ms, output_tokens,
                        think_tokens, tps, stream_complete, request_id, status, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'completed', ?)
                    """,
                    (
                        job["job_id"],
                        row["sample_id"],
                        row.get("category", ""),
                        row.get("question", ""),
                        row.get("reference_answer", ""),
                        row.get("raw_output", ""),
                        row.get("think_content", ""),
                        row.get("final_answer", ""),
                        row.get("extracted_answer", ""),
                        1 if row.get("rule_passed") else 0,
                        row.get("error_type", ""),
                        float(row.get("ttft_ms", 0.0)),
                        float(row.get("latency_ms", 0.0)),
                        int(row.get("output_tokens", 0)),
                        int(row.get("think_tokens", 0)),
                        float(row.get("tps", 0.0)),
                        1 if row.get("stream_complete", True) else 0,
                        row.get("request_id", ""),
                        now,
                    ),
                )
        self.recompute_job_metrics(job["job_id"])
        return self.get_job(job["job_id"])  # type: ignore[return-value]

    # --- LLM-as-a-Judge Runs ---
    def create_judge_run(self, run: Dict[str, Any]) -> Dict[str, Any]:
        now = time.time()
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT INTO judge_runs (
                    judge_id, job_a_id, job_b_id, judge_endpoint_id, judge_model,
                    swap_check, status, total_pairs, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, 'pending', ?, ?)
                """,
                (
                    run["judge_id"],
                    run["job_a_id"],
                    run["job_b_id"],
                    run["judge_endpoint_id"],
                    run["judge_model"],
                    1 if run.get("swap_check", True) else 0,
                    int(run.get("total_pairs", 0)),
                    now,
                ),
            )
        return self.get_judge_run(run["judge_id"])  # type: ignore[return-value]

    def save_judge_pair(self, judge_id: str, pair: Dict[str, Any]) -> None:
        now = time.time()
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO judge_pair_results (
                    judge_id, sample_id, forward_winner, reverse_winner, final_winner,
                    consistent, rule_diff, rule_agreed, forward_reason, reverse_reason, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    judge_id,
                    pair["sample_id"],
                    pair.get("forward_winner", ""),
                    pair.get("reverse_winner", ""),
                    pair.get("final_winner", ""),
                    1 if pair.get("consistent") else 0,
                    pair.get("rule_diff", ""),
                    pair.get("rule_agreed"),
                    pair.get("forward_reason", ""),
                    pair.get("reverse_reason", ""),
                    now,
                ),
            )
        self.recompute_judge_metrics(judge_id)

    def recompute_judge_metrics(self, judge_id: str) -> None:
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM judge_pair_results WHERE judge_id = ?", (judge_id,)
            ).fetchall()
            completed = len(rows)
            a_wins = sum(1 for r in rows if r["final_winner"] == "A")
            b_wins = sum(1 for r in rows if r["final_winner"] == "B")
            ties = sum(1 for r in rows if r["final_winner"] == "TIE")
            inconsistent = sum(1 for r in rows if r["consistent"] == 0)
            consistency = ((completed - inconsistent) / completed) if completed else 0.0

            rule_checked = [r for r in rows if r["rule_agreed"] is not None]
            rule_matched = sum(1 for r in rule_checked if r["rule_agreed"] == 1)
            rule_rate = (rule_matched / len(rule_checked)) if rule_checked else 0.0

            conn.execute(
                """
                UPDATE judge_runs SET
                    completed_pairs = ?,
                    a_wins = ?,
                    b_wins = ?,
                    ties = ?,
                    inconsistent_pairs = ?,
                    position_consistency = ?,
                    rule_agreement_pairs = ?,
                    rule_agreement_matched = ?,
                    rule_agreement_rate = ?
                WHERE judge_id = ?
                """,
                (
                    completed,
                    a_wins,
                    b_wins,
                    ties,
                    inconsistent,
                    round(consistency, 4),
                    len(rule_checked),
                    rule_matched,
                    round(rule_rate, 4),
                    judge_id,
                ),
            )

    def update_judge_status(
        self,
        judge_id: str,
        status: str,
        finished_at: Optional[float] = None,
        error_message: Optional[str] = None,
    ) -> None:
        with self._lock, self._connect() as conn:
            fields = ["status = ?"]
            vals: List[Any] = [status]
            if finished_at is not None:
                fields.append("finished_at = ?")
                vals.append(finished_at)
            if error_message is not None:
                fields.append("error_message = ?")
                vals.append(error_message)
            vals.append(judge_id)
            conn.execute(f"UPDATE judge_runs SET {', '.join(fields)} WHERE judge_id = ?", vals)

    def list_judge_runs(self) -> List[Dict[str, Any]]:
        with self._lock, self._connect() as conn:
            rows = conn.execute("SELECT * FROM judge_runs ORDER BY created_at DESC").fetchall()
            return [dict(r) for r in rows]

    def get_judge_run(self, judge_id: str) -> Optional[Dict[str, Any]]:
        with self._lock, self._connect() as conn:
            row = conn.execute("SELECT * FROM judge_runs WHERE judge_id = ?", (judge_id,)).fetchone()
            return dict(row) if row else None

    def get_judge_pairs(self, judge_id: str) -> List[Dict[str, Any]]:
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM judge_pair_results WHERE judge_id = ? ORDER BY sample_id",
                (judge_id,),
            ).fetchall()
            return [dict(r) for r in rows]

    @staticmethod
    def _hydrate_job(row: Dict[str, Any]) -> Dict[str, Any]:
        try:
            row["sampling_params"] = json.loads(row.get("sampling_params_json") or "{}")
        except json.JSONDecodeError:
            row["sampling_params"] = {}
        return row
