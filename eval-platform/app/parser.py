from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
import tempfile
import uuid
from typing import Optional, Tuple

THINK_BLOCK_RE = re.compile(r"<think>(.*?)</think>", re.DOTALL | re.IGNORECASE)
CODE_FENCE_RE = re.compile(r"```(?:python|py)?\s*\n(.*?)```", re.DOTALL | re.IGNORECASE)


def split_thinking(raw_output: str) -> Tuple[str, str]:
    """Separate <think>...</think> reasoning chain from final visible answer (Qwen3 / DeepSeek-R1)."""
    if not raw_output:
        return "", ""
    matches = THINK_BLOCK_RE.findall(raw_output)
    if matches:
        think_text = "\n".join(m.strip() for m in matches).strip()
        final_text = THINK_BLOCK_RE.sub("", raw_output).strip()
        return think_text, final_text
    # Handle truncated unclosed <think> block (e.g. hit max_tokens mid-thought)
    lower = raw_output.lower()
    if "<think>" in lower and "</think>" not in lower:
        idx = lower.find("<think>")
        return raw_output[idx + len("<think>") :].strip(), ""
    return "", raw_output.strip()


def estimate_tokens(text: str) -> int:
    """Lightweight token estimator when server usage is unavailable."""
    if not text:
        return 0
    # Rough heuristic: ~3.5 chars per token for mixed English/code/math, ~1.5 for CJK
    cjk = sum(1 for ch in text if "\u4e00" <= ch <= "\u9fff")
    other = len(text) - cjk
    return max(1, int(cjk * 0.7 + other / 3.5))


def _extract_last_boxed(text: str) -> Optional[str]:
    """Extract the last balanced \\boxed{...} expression."""
    marker = "\\boxed{"
    pos = text.rfind(marker)
    if pos == -1:
        return None
    start = pos + len(marker)
    depth = 1
    i = start
    while i < len(text) and depth > 0:
        if text[i] == "{":
            depth += 1
        elif text[i] == "}":
            depth -= 1
        i += 1
    if depth != 0:
        return None
    return text[start : i - 1].strip()


def normalize_math_answer(val: Optional[str]) -> Optional[str]:
    if val is None:
        return None
    cleaned = val.strip().replace(",", "").replace("$", "").replace(" ", "")
    # Strip leading zeros for pure integers (e.g. "023" -> "23", keep "0")
    if re.fullmatch(r"-?\d+", cleaned):
        return str(int(cleaned))
    # Handle simple integer written as float like "80.0"
    m = re.fullmatch(r"(-?\d+)\.0+", cleaned)
    if m:
        return str(int(m.group(1)))
    return cleaned.lower()


def extract_math_answer(final_text: str) -> Optional[str]:
    if not final_text:
        return None
    boxed = _extract_last_boxed(final_text)
    if boxed is not None:
        norm = normalize_math_answer(boxed)
        if norm:
            return norm

    # Fallback patterns: "Final Answer: 80", "答案是 80", "answer is 80"
    patterns = [
        r"(?:final\s+answer|the\s+answer|答案)\s*(?:is|为|是|:|：)\s*\$?(-?\d+(?:,\d{3})*(?:\.0+)?)\$?",
        r"=\s*(-?\d+(?:,\d{3})*)\s*\.?\s*$",
    ]
    for pat in patterns:
        matches = re.findall(pat, final_text, re.IGNORECASE | re.MULTILINE)
        if matches:
            return normalize_math_answer(matches[-1])

    # Last standalone integer in the final 200 characters
    tail = final_text[-200:]
    nums = re.findall(r"-?\d+", tail)
    if nums:
        return normalize_math_answer(nums[-1])
    return None


def grade_math(raw_output: str, reference_answer: str, stream_complete: bool = True) -> Tuple[bool, Optional[str], str]:
    """Return (passed, extracted_answer, error_type)."""
    _, final_text = split_thinking(raw_output)
    target = final_text if final_text else raw_output
    extracted = extract_math_answer(target)
    ref = normalize_math_answer(reference_answer)
    if extracted is None:
        return False, None, "stream_incomplete" if not stream_complete else "extraction_failed"
    if extracted == ref:
        return True, extracted, ""
    if not stream_complete:
        return False, extracted, "stream_incomplete"
    return False, extracted, "wrong_answer"


def extract_python_code(final_text: str) -> str:
    if not final_text:
        return ""
    blocks = CODE_FENCE_RE.findall(final_text)
    if blocks:
        return blocks[-1].strip()
    return final_text.strip()


def grade_mcq(raw_output: str, reference_answer: str, stream_complete: bool = True) -> Tuple[bool, Optional[str], str]:
    _, final = split_thinking(raw_output)
    boxes = re.findall(r"\\boxed\s*\{\s*([A-D])\s*\}", final, re.I)
    answers = re.findall(r"\banswer\s*[:：]\s*([A-D])\b", final, re.I)
    last_line = re.search(r"(?:^|\n)\s*([A-D])\s*[.)]?\s*\Z", final, re.I)
    extracted = (boxes or answers or ([last_line.group(1)] if last_line else []))
    answer = extracted[-1].upper() if extracted else None
    if not stream_complete:
        return False, answer, "stream_incomplete"
    if not answer:
        return False, None, "extraction_failed"
    passed = answer == reference_answer.strip().upper()
    return passed, answer, "" if passed else "wrong_answer"


def _run_docker_sandbox(script: str, timeout_sec: float) -> subprocess.CompletedProcess:
    docker = shutil.which("docker")
    if docker is None:
        raise FileNotFoundError("Docker executable is unavailable")
    image = os.environ.get("HETEROEVAL_SANDBOX_IMAGE", "python:3.9-slim")
    name = f"heteroeval-{uuid.uuid4().hex}"
    try:
        return subprocess.run(
            [docker, "run", "--rm", "--pull", "never", "-i", "--name", name,
             "--network", "none", "--cpus", "1", "--memory", "256m", "--read-only",
             "--pids-limit", "32", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
             "--user", "65534:65534", image, "timeout", "-k", "1s", f"{timeout_sec:g}s", "python", "-I", "-"],
            input=script, capture_output=True, encoding="utf-8", errors="replace", timeout=timeout_sec + 10,
        )
    except subprocess.TimeoutExpired:
        try:
            subprocess.run([docker, "rm", "-f", name], capture_output=True, timeout=5, check=False)
        except (OSError, subprocess.TimeoutExpired):
            pass
        raise


def grade_code_sandbox(
    raw_output: str,
    test_code: str,
    timeout_sec: float = 3.0,
    stream_complete: bool = True,
    sandbox_mode: str = "subprocess",
) -> Tuple[bool, str, str]:
    """Execute generated Python code against unit tests in an isolated subprocess with hard timeout."""
    _, final_text = split_thinking(raw_output)
    code = extract_python_code(final_text or raw_output)
    if not code:
        return False, "", "stream_incomplete" if not stream_complete else "extraction_failed"

    script = (
        "from typing import *\n"
        "import math, collections, heapq, itertools, functools, bisect\n\n"
        f"{code}\n\n"
        "# --- Evaluation Unit Tests ---\n"
        f"{test_code}\n"
        "print('__ALL_TESTS_PASSED__')\n"
    )
    tmp_path = ""
    try:
        if sandbox_mode == "docker":
            proc = _run_docker_sandbox(script, timeout_sec)
            if proc.returncode in (125, 126, 127):
                return False, code, "sandbox_unavailable"
            if proc.returncode in (124, 137):
                return False, code, "sandbox_timeout" if proc.returncode == 124 else "sandbox_resource_limit"
        elif sandbox_mode == "subprocess":
            with tempfile.NamedTemporaryFile("w", suffix=".py", delete=False, encoding="utf-8") as tf:
                tf.write(script)
                tmp_path = tf.name
            proc = subprocess.run(
                [sys.executable, "-I", tmp_path], capture_output=True, encoding="utf-8",
                errors="replace", timeout=timeout_sec,
            )
        else:
            raise ValueError(f"Unknown sandbox mode: {sandbox_mode}")
        if proc.returncode == 0 and "__ALL_TESTS_PASSED__" in proc.stdout:
            return True, code, ""
        stderr = (proc.stderr or proc.stdout or "").strip()
        if "AssertionError" in stderr:
            return False, code, "assertion_failed"
        if "SyntaxError" in stderr or "IndentationError" in stderr:
            return False, code, "syntax_error"
        return False, code, "runtime_error"
    except subprocess.TimeoutExpired:
        return False, code, "sandbox_timeout"
    except OSError:
        if sandbox_mode == "docker":
            return False, code, "sandbox_unavailable"
        raise
    finally:
        if tmp_path and os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass
