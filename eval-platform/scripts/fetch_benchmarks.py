"""Fetch upstream benchmark artifacts and convert them into HeteroEval JSONL."""
from __future__ import annotations

import argparse
import csv
import io
import json
import random
import re
import sys
from pathlib import Path
from typing import Any, Dict, List
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import urlopen

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app.datasets import save_dataset

OFFICIAL_HUB = "https://huggingface.co"
BENCHMARKS = {
    "aime2024": ("HuggingFaceH4/aime_2024", "data/train-00000-of-00001.parquet", 30),
    "gpqa_diamond": ("Idavidrein/gpqa", "gpqa_diamond.csv", 198),
    "humaneval": ("openai/openai_humaneval", "openai_humaneval/test-00000-of-00001.parquet", 164),
}


def fetch_rows(name: str, mirror: str) -> List[Dict[str, Any]]:
    repo, filename, _ = BENCHMARKS[name]
    if filename.endswith(".parquet"):
        try:
            import pyarrow.parquet as parquet
        except ImportError as exc:
            raise ValueError("Reading Parquet requires pyarrow. Install a version compatible with your Python interpreter and retry.") from exc
    if name == "gpqa_diamond" and mirror == OFFICIAL_HUB:
        try:
            from huggingface_hub import hf_hub_download
        except ImportError as exc:
            raise ValueError("GPQA Diamond is gated. Install huggingface_hub, accept the dataset terms on Hugging Face, and authenticate first.") from exc
        try:
            path = hf_hub_download(repo, filename, repo_type="dataset", endpoint=OFFICIAL_HUB, token=True)
        except Exception as exc:
            raise ValueError("GPQA Diamond download failed. Confirm access to Idavidrein/gpqa and run hf auth login, then retry.") from exc
        raw = Path(path).read_bytes()
    else:
        try:
            with urlopen(f"{mirror}/datasets/{repo}/resolve/main/{filename}", timeout=60) as response:
                raw = response.read()
        except HTTPError as exc:
            if name == "gpqa_diamond" and exc.code in (401, 403, 404):
                raise ValueError("This mirror could not serve GPQA Diamond. Use the official Hub with approved access and Hugging Face authentication.") from exc
            raise ValueError(f"Benchmark download failed with HTTP {exc.code}.") from exc
    if filename.endswith(".csv"):
        return list(csv.DictReader(io.StringIO(raw.decode("utf-8-sig"))))
    return parquet.read_table(io.BytesIO(raw)).to_pylist()


def standardize(name: str, rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    converted = []
    rng = random.Random(42)
    for index, row in enumerate(rows, 1):
        if name == "aime2024":
            converted.append({"sample_id": f"aime2024-{row['id']}", "category": "AIME",
                              "question": row["problem"], "answer": str(row["answer"])})
        elif name == "gpqa_diamond":
            choices = [(row["Correct Answer"], True)] + [(row[f"Incorrect Answer {i}"], False) for i in range(1, 4)]
            rng.shuffle(choices)
            options = {letter: option for letter, (option, _) in zip("ABCD", choices)}
            answer = next(letter for letter, (_, correct) in zip("ABCD", choices) if correct)
            converted.append({"sample_id": f"gpqa-diamond-{index:03d}",
                              "category": row.get("High-level domain") or "Science",
                              "question": row["Question"], "choices": options, "answer": answer})
        elif name == "humaneval":
            entry_point = row["entry_point"]
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", entry_point):
                raise ValueError("Invalid HumanEval entry_point.")
            converted.append({"sample_id": row["task_id"], "category": "Python", "question": row["prompt"],
                              "test_code": f"{row['test'].rstrip()}\n\ncheck({entry_point})\n"})
    return converted


def main() -> None:
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--benchmark", required=True, choices=BENCHMARKS)
    cli.add_argument("--mirror", default=OFFICIAL_HUB, help="HTTPS Hugging Face Hub or a compatible mirror")
    args = cli.parse_args()
    mirror = args.mirror.rstrip("/")
    url = urlsplit(mirror)
    if url.scheme != "https" or not url.hostname or url.username or url.query or url.fragment:
        cli.error("--mirror must be an HTTPS URL without credentials, a query or a fragment.")
    try:
        rows = fetch_rows(args.benchmark, mirror)
        expected = BENCHMARKS[args.benchmark][2]
        if len(rows) != expected:
            raise ValueError(f"Expected {expected} rows, got {len(rows)}.")
        content = "\n".join(json.dumps(row, ensure_ascii=False) for row in standardize(args.benchmark, rows))
        meta = save_dataset(f"{args.benchmark}.jsonl", content)
    except (OSError, URLError, ValueError, KeyError) as exc:
        cli.exit(1, f"Error: {exc}\n")
    print(f"datasets/{meta['name']}.jsonl: {meta['count']} questions, SHA256 {meta['sha256']}")


if __name__ == "__main__":
    main()
