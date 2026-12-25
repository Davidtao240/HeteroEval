from __future__ import annotations

import datetime as dt
from collections import Counter
from typing import Any, Dict, List, Optional


def _fmt_ts(ts: Optional[float]) -> str:
    if not ts:
        return "-"
    return dt.datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S")


def _fmt_tpot(value: Optional[float], signed: bool = False) -> str:
    if value is None:
        return "—"
    number = f"{value:+.1f}" if signed else f"{value:.1f}"
    return f"`{number} ms/token`"


def generate_job_report(job: Dict[str, Any], results: List[Dict[str, Any]]) -> str:
    """Generate a reproducible Markdown evaluation report for a single job."""
    err_counts = Counter(r["error_type"] for r in results if r.get("error_type"))
    badcases = [r for r in results if not r.get("rule_passed")][:8]
    params = job.get("sampling_params") or {}

    lines = [
        f"# HeteroEval 模型评估报告 · {job['name']}",
        "",
        f"- **任务 ID**：`{job['job_id']}`",
        f"- **生成时间**：{_fmt_ts(job.get('finished_at') or job.get('created_at'))}",
        f"- **任务状态**：`{job['status']}`（已完成 `{job['completed_samples']}/{job['total_samples']}`，失败 `{job['failed_samples']}`）",
        "",
        "## 1. 可复现版本快照（Version & Reproducibility Manifest）",
        "",
        "| 配置项 | 取值 |",
        "|---|---|",
        f"| 模型名称 | `{job['model_name']}`（端点 `{job['endpoint_id']}`） |",
        f"| 算力硬件与精度 | `{job['hardware_tag']}` / `{job['precision']}` |",
        f"| 评测数据集 | `{job['dataset_name']}`（版本 `{job['dataset_version']}`，SHA256 `{job['dataset_sha256']}`） |",
        f"| Prompt 模板 | `{job['prompt_template']}`（Hash `{job['prompt_hash']}`） |",
        f"| 思考模式（Thinking） | `{job.get('thinking_mode', 'default')}` |",
        f"| 采样与并发参数 | `temperature={params.get('temperature', 0)}`, `top_p={params.get('top_p', 1)}`, `max_tokens={params.get('max_tokens', 1024)}`, `concurrency={params.get('concurrency', 2)}` |",
        "",
        "## 2. Artificial Analysis 风格综合指标（质量 × 速度 × 稳定性）",
        "",
        "| 指标 | 实测结果 | 说明 |",
        "|---|---|---|",
        f"| **规则通过率（Accuracy / pass@1）** | **{job['accuracy'] * 100:.2f}%** ({job['passed_samples']}/{job['total_samples']}) | 确定性规则/沙箱单测核验 |",
        f"| **平均首字延迟（TTFT Avg）** | `{job['avg_ttft_ms']:.1f} ms` | 客户端收到首段文本耗时 |",
        f"| **尾延迟（TTFT P95）** | `{job['p95_ttft_ms']:.1f} ms` | 95 分位首字等待时间 |",
        f"| **TPOT 中位数 / P95** | {_fmt_tpot(job.get('median_tpot_ms'))} / {_fmt_tpot(job.get('p95_tpot_ms'))} | 有效样本 {job.get('tpot_samples', 0)}/{job['completed_samples']}。逐题按客户端首末输出片段的时间差除以服务端输出 token 数减 1 计算 |",
        f"| **平均输出吞吐（Output Speed）** | `{job['avg_tps']:.2f} tokens/s` | 按客户端流式计时，Token 用量可来自后端或文本估算 |",
        f"| **服务端 Token 用量覆盖率** | `{job.get('usage_coverage', 0.0):.1%}` | 已完成样本中使用服务端 completion_tokens 的占比，其余按文本估算 |",
        f"| **平均思考链长度（Think Tokens）** | `{job['avg_think_tokens']:.1f} tokens` | `<think>` 段平均消耗（非推理模型为 0） |",
        f"| **SSE 断流计数（Missing `[DONE]`）** | `{job['stream_incomplete_count']}` | 协议级完整度拦截 |",
        "",
        "## 3. 失败原因分布（Failure Taxonomy）",
        "",
    ]
    if err_counts:
        lines.append("| 失败类型 | 题数 |")
        lines.append("|---|---|")
        for k, v in err_counts.most_common():
            lines.append(f"| `{k}` | {v} |")
    else:
        lines.append("本次评估无失败样本（全部通过且无断流）。")

    lines.append("")
    lines.append("## 4. 典型 Badcase 抽样（最多 8 条）")
    lines.append("")
    if not badcases:
        lines.append("无失败样本。")
    else:
        for r in badcases:
            snippet = (r.get("final_answer") or r.get("raw_output") or "").replace("\n", " ")[:180]
            lines.append(
                f"- **`{r['sample_id']}`** (`{r.get('error_type') or 'failed'}` | TTFT `{r['ttft_ms']:.0f}ms` | ReqID `{r.get('request_id') or '-'}`)："
                f"标准答案 `{str(r['reference_answer'])[:40]}`，抽取结果 `{r.get('extracted_answer') or 'None'}`；输出摘录：`{snippet}`"
            )
    return "\n".join(lines) + "\n"


def generate_compare_report(
    job_a: Dict[str, Any],
    job_b: Dict[str, Any],
    diffs: List[Dict[str, Any]],
    judge_run: Optional[Dict[str, Any]] = None,
) -> str:
    """Generate an A/B & Ablation comparison report in Markdown."""
    acc_delta = (job_b["accuracy"] - job_a["accuracy"]) * 100.0
    ttft_delta = job_b["avg_ttft_ms"] - job_a["avg_ttft_ms"]
    tpot_a = job_a.get("median_tpot_ms")
    tpot_b = job_b.get("median_tpot_ms")
    tpot_delta = tpot_b - tpot_a if tpot_a is not None and tpot_b is not None else None
    tps_delta = job_b["avg_tps"] - job_a["avg_tps"]

    improved = [d for d in diffs if (not d["a_passed"]) and d["b_passed"]]
    regressed = [d for d in diffs if d["a_passed"] and (not d["b_passed"])]

    lines = [
        f"# HeteroEval A/B 对比与消融评估报告",
        "",
        f"- **基线 A**：`{job_a['name']}`（`{job_a['model_name']}` @ `{job_a['hardware_tag']}`，思考模式 `{job_a.get('thinking_mode')}`）",
        f"- **对照 B**：`{job_b['name']}`（`{job_b['model_name']}` @ `{job_b['hardware_tag']}`，思考模式 `{job_b.get('thinking_mode')}`）",
        f"- **数据集**：`{job_a['dataset_name']}`（SHA256 `{job_a['dataset_sha256']}`）",
        "",
        "## 1. 核心指标对比（A vs B）",
        "",
        "| 维度 | 基线 A | 对照 B | 变化（B - A） |",
        "|---|---|---|---|",
        f"| 准确率（Accuracy） | `{job_a['accuracy']*100:.2f}%` | `{job_b['accuracy']*100:.2f}%` | `{acc_delta:+.2f}%` |",
        f"| TTFT Avg | `{job_a['avg_ttft_ms']:.1f} ms` | `{job_b['avg_ttft_ms']:.1f} ms` | `{ttft_delta:+.1f} ms` |",
        f"| TPOT 中位数 | {_fmt_tpot(tpot_a)} | {_fmt_tpot(tpot_b)} | {_fmt_tpot(tpot_delta, signed=True)} |",
        f"| Output Speed | `{job_a['avg_tps']:.2f} tok/s` | `{job_b['avg_tps']:.2f} tok/s` | `{tps_delta:+.2f} tok/s` |",
        f"| 服务端 Token 用量覆盖率 | `{job_a.get('usage_coverage', 0.0):.1%}` | `{job_b.get('usage_coverage', 0.0):.1%}` | 分母为各组已完成样本，其余按文本估算 |",
        f"| 平均思考 Token | `{job_a['avg_think_tokens']:.1f}` | `{job_b['avg_think_tokens']:.1f}` | `{job_b['avg_think_tokens'] - job_a['avg_think_tokens']:+.1f}` |",
        f"| SSE 断流次数 | `{job_a['stream_incomplete_count']}` | `{job_b['stream_incomplete_count']}` | `{job_b['stream_incomplete_count'] - job_a['stream_incomplete_count']:+d}` |",
        "",
        f"## 2. 逐题变化摘要（共对比 {len(diffs)} 题）",
        "",
        f"- **B 相对 A 新增通过（Improved）**：`{len(improved)}` 题（{', '.join(d['sample_id'] for d in improved) or '无'}）",
        f"- **B 相对 A 发生退化（Regressed）**：`{len(regressed)}` 题（{', '.join(d['sample_id'] for d in regressed) or '无'}）",
    ]

    if judge_run:
        lines.extend(
            [
                "",
                "## 3. 跨家族 LLM-as-a-Judge 与位置交换消融（Position-Swap Check）",
                "",
                f"- **裁判模型**：`{judge_run['judge_model']}`（位置交换复核：`{'开启' if judge_run['swap_check'] else '关闭'}`）",
                f"- **胜负统计**：A 胜 `{judge_run['a_wins']}` / B 胜 `{judge_run['b_wins']}` / 平局或不一致 `{judge_run['ties']}`",
                f"- **位置一致率（Position Self-Consistency）**：**{judge_run['position_consistency']*100:.2f}%**（不一致题数：`{judge_run['inconsistent_pairs']}/{judge_run['completed_pairs']}`）",
                f"- **裁判与规则判分吻合率（Judge-Rule Agreement）**：**{judge_run['rule_agreement_rate']*100:.2f}%**（`{judge_run['rule_agreement_matched']}/{judge_run['rule_agreement_pairs']}` 题）",
            ]
        )

    return "\n".join(lines) + "\n"
