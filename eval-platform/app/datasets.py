from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
from pathlib import Path
from typing import Any, Dict, List, Optional

DATASETS_DIR = Path(__file__).resolve().parent.parent / "datasets"

# Built-in verified competition-math benchmark (integer answers 0..9999, AIME style).
# Every answer is verified symbolically/programmatically in tests.
MATH_REASONING_CORE: List[Dict[str, Any]] = [
    {
        "sample_id": "math-01",
        "category": "number_theory",
        "question": "Find the sum of all positive integers n such that n^2 + 12n - 2007 is a perfect square.",
        "answer": "1464",
    },
    {
        "sample_id": "math-02",
        "category": "combinatorics",
        "question": "How many 4-digit positive integers have strictly increasing digits from left to right?",
        "answer": "126",
    },
    {
        "sample_id": "math-03",
        "category": "algebra",
        "question": "Let x and y be positive real numbers such that x + y = 10 and xy = 21. Find x^3 + y^3.",
        "answer": "370",
    },
    {
        "sample_id": "math-04",
        "category": "number_theory",
        "question": "Find the remainder when 2^100 is divided by 1000.",
        "answer": "376",
    },
    {
        "sample_id": "math-05",
        "category": "combinatorics",
        "question": "How many subsets of {1, 2, 3, 4, 5, 6, 7, 8} contain no two consecutive integers?",
        "answer": "55",
    },
    {
        "sample_id": "math-06",
        "category": "geometry",
        "question": "A right triangle has legs of length 20 and 21. Find the sum of the lengths of its inradius and circumradius, multiplied by 2.",
        "answer": "41",
    },
    {
        "sample_id": "math-07",
        "category": "number_theory",
        "question": "How many positive integer divisors does 3600 have?",
        "answer": "45",
    },
    {
        "sample_id": "math-08",
        "category": "probability",
        "question": "Two fair 6-sided dice are rolled. The probability that their sum is at least 9 is m/n in lowest terms. Find 100*m + n.",
        "answer": "518",
    },
    {
        "sample_id": "math-09",
        "category": "algebra",
        "question": "The sequence a_n satisfies a_1 = 1, a_2 = 2, and a_{n+2} = 2*a_{n+1} - a_n + 2 for all n >= 1. Find a_20.",
        "answer": "362",
    },
    {
        "sample_id": "math-10",
        "category": "combinatorics",
        "question": "How many distinct permutations of the letters in the word 'MISSISSIPPI' do NOT have all four S's adjacent?",
        "answer": "33810",
    },
    {
        "sample_id": "math-11",
        "category": "number_theory",
        "question": "Find the smallest positive integer n such that n leaves remainder 2 when divided by 3, remainder 3 when divided by 5, and remainder 2 when divided by 7.",
        "answer": "23",
    },
    {
        "sample_id": "math-12",
        "category": "algebra",
        "question": "If r and s are the roots of x^2 - 7x + 11 = 0, compute r^4 + s^4.",
        "answer": "487",
    },
    {
        "sample_id": "math-13",
        "category": "combinatorics",
        "question": "In how many ways can 10 identical balls be distributed into 4 distinct boxes so that each box gets at least 1 ball?",
        "answer": "84",
    },
    {
        "sample_id": "math-14",
        "category": "number_theory",
        "question": "How many trailing zeros does 100! have in base 10?",
        "answer": "24",
    },
    {
        "sample_id": "math-15",
        "category": "geometry",
        "question": "A regular polygon has interior angles each measuring 168 degrees. How many diagonals does this polygon have?",
        "answer": "405",
    },
    {
        "sample_id": "math-16",
        "category": "number_theory",
        "question": "Find the number of ordered pairs of positive integers (a, b) such that 1/a + 1/b = 1/12.",
        "answer": "15",
    },
    {
        "sample_id": "math-17",
        "category": "combinatorics",
        "question": "A lattice path starts at (0,0) and ends at (6,4) moving only right (+1,0) or up (0,+1). How many such paths avoid the point (3,2)?",
        "answer": "110",
    },
    {
        "sample_id": "math-18",
        "category": "algebra",
        "question": "Find the sum of all integers k such that the quadratic x^2 + kx + 18 = 0 has two integer roots.",
        "answer": "0",
    },
    {
        "sample_id": "math-19",
        "category": "number_theory",
        "question": "Find the remainder when 1! + 2! + 3! + ... + 100! is divided by 100.",
        "answer": "13",
    },
    {
        "sample_id": "math-20",
        "category": "combinatorics",
        "question": "How many integers from 1 to 1000 inclusive are divisible by 3 or 5, but NOT by 15?",
        "answer": "401",
    },
]

# Built-in Python code-generation benchmark (HumanEval/EvalPlus style with edge cases).
CODE_EVAL_CORE: List[Dict[str, Any]] = [
    {
        "sample_id": "code-01",
        "category": "string",
        "entry_point": "is_balanced_brackets",
        "question": (
            "Write a Python function `is_balanced_brackets(s: str) -> bool` that returns True "
            "if and only if all parentheses `()`, brackets `[]`, and braces `{}` in `s` are "
            "properly matched and nested. Ignore any other characters."
        ),
        "test_code": (
            "assert is_balanced_brackets('') is True\n"
            "assert is_balanced_brackets('a(b[c]{d})') is True\n"
            "assert is_balanced_brackets('([)]') is False\n"
            "assert is_balanced_brackets('(((') is False\n"
            "assert is_balanced_brackets(']') is False\n"
            "assert is_balanced_brackets('{[()()]}') is True\n"
        ),
    },
    {
        "sample_id": "code-02",
        "category": "array",
        "entry_point": "merge_intervals",
        "question": (
            "Write a Python function `merge_intervals(intervals: list[list[int]]) -> list[list[int]]` "
            "that merges all overlapping or touching intervals (e.g. [1,3] and [3,5] merge to [1,5]) "
            "and returns them sorted by start time. Return [] for empty input."
        ),
        "test_code": (
            "assert merge_intervals([]) == []\n"
            "assert merge_intervals([[1,3],[2,6],[8,10],[15,18]]) == [[1,6],[8,10],[15,18]]\n"
            "assert merge_intervals([[5,7],[1,3],[3,5]]) == [[1,7]]\n"
            "assert merge_intervals([[1,4],[2,3]]) == [[1,4]]\n"
            "assert merge_intervals([[-5,-1],[-2,2]]) == [[-5,2]]\n"
        ),
    },
    {
        "sample_id": "code-03",
        "category": "algorithm",
        "entry_point": "longest_unique_substring",
        "question": (
            "Write a Python function `longest_unique_substring(s: str) -> int` that returns the "
            "length of the longest substring of `s` without repeating characters."
        ),
        "test_code": (
            "assert longest_unique_substring('') == 0\n"
            "assert longest_unique_substring('abcabcbb') == 3\n"
            "assert longest_unique_substring('bbbbb') == 1\n"
            "assert longest_unique_substring('pwwkew') == 3\n"
            "assert longest_unique_substring('abba') == 2\n"
            "assert longest_unique_substring('dvdf') == 3\n"
        ),
    },
    {
        "sample_id": "code-04",
        "category": "math",
        "entry_point": "prime_factors",
        "question": (
            "Write a Python function `prime_factors(n: int) -> list[int]` that returns the prime "
            "factorization of integer `n` in non-decreasing order. Return [] for n <= 1."
        ),
        "test_code": (
            "assert prime_factors(0) == []\n"
            "assert prime_factors(1) == []\n"
            "assert prime_factors(-10) == []\n"
            "assert prime_factors(2) == [2]\n"
            "assert prime_factors(360) == [2, 2, 2, 3, 3, 5]\n"
            "assert prime_factors(997) == [997]\n"
        ),
    },
    {
        "sample_id": "code-05",
        "category": "data_structure",
        "entry_point": "lru_simulate",
        "question": (
            "Write a Python function `lru_simulate(capacity: int, ops: list[tuple]) -> list[int]` "
            "simulating an LRU cache. Each op is either `('get', key)` or `('put', key, value)`. "
            "Return the list of outputs for all `'get'` operations (-1 if key not present). "
            "Handle capacity <= 0 gracefully."
        ),
        "test_code": (
            "assert lru_simulate(2, [('put',1,1),('put',2,2),('get',1),('put',3,3),('get',2),('put',4,4),('get',1),('get',3),('get',4)]) == [1,-1,-1,3,4]\n"
            "assert lru_simulate(1, [('put',1,10),('put',1,20),('get',1),('put',2,30),('get',1),('get',2)]) == [20,-1,30]\n"
            "assert lru_simulate(0, [('put',1,1),('get',1)]) == [-1]\n"
        ),
    },
    {
        "sample_id": "code-06",
        "category": "algorithm",
        "entry_point": "kth_largest",
        "question": (
            "Write a Python function `kth_largest(nums: list[int], k: int) -> int` returning the "
            "k-th largest element in `nums` (1-indexed, counting duplicates, e.g., kth_largest([3,2,3,1,2,4,5,5,6], 4) == 4)."
        ),
        "test_code": (
            "assert kth_largest([3,2,1,5,6,4], 2) == 5\n"
            "assert kth_largest([3,2,3,1,2,4,5,5,6], 4) == 4\n"
            "assert kth_largest([-1,-2,-3], 1) == -1\n"
            "assert kth_largest([7], 1) == 7\n"
        ),
    },
    {
        "sample_id": "code-07",
        "category": "graph",
        "entry_point": "can_finish_courses",
        "question": (
            "Write a Python function `can_finish_courses(num_courses: int, prerequisites: list[list[int]]) -> bool` "
            "where pair [a, b] means you must take b before a. Return True if all courses can be finished (no cycle)."
        ),
        "test_code": (
            "assert can_finish_courses(2, [[1,0]]) is True\n"
            "assert can_finish_courses(2, [[1,0],[0,1]]) is False\n"
            "assert can_finish_courses(4, [[1,0],[2,1],[3,2]]) is True\n"
            "assert can_finish_courses(3, [[0,1],[1,2],[2,0]]) is False\n"
            "assert can_finish_courses(1, []) is True\n"
        ),
    },
    {
        "sample_id": "code-08",
        "category": "dp",
        "entry_point": "min_coins",
        "question": (
            "Write a Python function `min_coins(coins: list[int], amount: int) -> int` returning "
            "the fewest number of coins needed to make up `amount`, or -1 if impossible. "
            "Return 0 if amount == 0."
        ),
        "test_code": (
            "assert min_coins([1,2,5], 11) == 3\n"
            "assert min_coins([2], 3) == -1\n"
            "assert min_coins([1], 0) == 0\n"
            "assert min_coins([1,3,4], 6) == 2\n"
            "assert min_coins([], 5) == -1\n"
        ),
    },
]

GPQA_SCIENCE_CORE: List[Dict[str, Any]] = [
    {"sample_id": "science-01", "category": "Physics", "answer": "B",
     "question": "A spin-1/2 particle in the +x eigenstate evolves under H=(ℏω/2)σ_z for time π/(2ω). Which spin component is then certain to be positive?",
     "choices": {"A": "S_x", "B": "S_y", "C": "S_z", "D": "None of the three"}},
    {"sample_id": "science-02", "category": "Physics", "answer": "D",
     "question": "For a three-dimensional ideal nonrelativistic Fermi gas in the thermodynamic limit, at fixed density and T≪T_F, which expression is the leading shift μ(T)−E_F?",
     "choices": {"A": "+π²(k_BT)²/(12E_F)", "B": "−π²(k_BT)²/(6E_F)",
                 "C": "−k_BT ln 2", "D": "−π²(k_BT)²/(12E_F)"}},
    {"sample_id": "science-03", "category": "Physics", "answer": "A",
     "question": "A Schwarzschild black hole is perturbed by adding a small energy δE measured at infinity. At fixed normalization of the time-translation Killing vector, how does its horizon area change to first order, in G=c=1 units?",
     "choices": {"A": "δA=8πδE/κ, where κ is the original surface gravity",
                 "B": "δA=4πκδE", "C": "δA=δE/(8πκ)", "D": "δA vanishes at first order"}},
    {"sample_id": "science-04", "category": "Physics", "answer": "C",
     "question": "In a two-dimensional crystal, time reversal gives Ω(k)=−Ω(−k) for Berry curvature. If a nondegenerate isolated band is also invariant under inversion, which conclusion follows away from degeneracies?",
     "choices": {"A": "Only the Brillouin-zone integral must vanish", "B": "Ω(k) is a nonzero constant",
                 "C": "Ω(k) vanishes pointwise", "D": "Ω(k)=Ω(−k) is forbidden"}},
    {"sample_id": "science-05", "category": "Chemistry", "answer": "C",
     "question": "Two reactant conformers interconvert much faster than they form products. Relative to the same reference, their free energies are 0 and 3 kcal/mol, and local activation free energies are 20 and 15 kcal/mol respectively. Under Curtin–Hammett conditions with equal prefactors, which outcome holds?",
     "choices": {"A": "The major conformer dominates by a 3 kcal/mol advantage",
                 "B": "The minor conformer dominates by 5 kcal/mol",
                 "C": "The minor conformer dominates by a 2 kcal/mol transition-state advantage",
                 "D": "The two products form at equal rates"}},
    {"sample_id": "science-06", "category": "Chemistry", "answer": "A",
     "question": "For an octahedral d⁶ complex, take Δ_o as the e_g–t_2g splitting and P as the energy cost per electron pair. In the usual crystal-field model, what is E_low-spin−E_high-spin?",
     "choices": {"A": "−2Δ_o+2P", "B": "−Δ_o+P", "C": "−2Δ_o+3P", "D": "+2Δ_o−2P"}},
    {"sample_id": "science-07", "category": "Chemistry", "answer": "D",
     "question": "An outer-sphere electron transfer has fixed reorganization energy λ and electronic coupling. Marcus theory predicts that replacing ΔG°=−λ by ΔG°=−3λ changes the activation free energy by how much?",
     "choices": {"A": "−λ", "B": "0", "C": "+λ/4", "D": "+λ"}},
    {"sample_id": "science-08", "category": "Chemistry", "answer": "B",
     "question": "A thermal, concerted electrocyclic ring closure uses a 6π-electron triene. Which terminal rotation is allowed by orbital symmetry in its electronic ground state?",
     "choices": {"A": "Conrotatory only", "B": "Disrotatory only", "C": "Both equally allowed", "D": "Neither"}},
    {"sample_id": "science-09", "category": "Computer Science", "answer": "C",
     "question": "An execution under snapshot isolation lets two transactions read that both doctors are on call and each turn a different doctor off. Both commit. In the multiversion serialization graph, what enables the cycle?",
     "choices": {"A": "Two write-write edges", "B": "One write-read edge", "C": "Two read-write antidependency edges",
                 "D": "A cycle is impossible because the writes are disjoint"}},
    {"sample_id": "science-10", "category": "Computer Science", "answer": "B",
     "question": "A membership sketch hashes x and y independently into width w with one pairwise-independent hash, then repeats with d independent rows. For a stream containing only y once, what is the probability a Count-Min estimate falsely reports frequency 1 for x≠y?",
     "choices": {"A": "d/w", "B": "w⁻ᵈ", "C": "1−(1−1/w)ᵈ", "D": "1/w"}},
    {"sample_id": "science-11", "category": "Computer Science", "answer": "A",
     "question": "An SSA φ-function is inserted for a variable defined in one branch and in another branch before control rejoins. With no missing definitions, which graph structure is used by the classic SSA construction to find candidate merge sites?",
     "choices": {"A": "Iterated dominance frontier of the definition blocks", "B": "Postdominator tree leaves",
                 "C": "All back-edge sources", "D": "The immediate dominator of each definition"}},
    {"sample_id": "science-12", "category": "Computer Science", "answer": "D",
     "question": "A reversible Markov chain on two states has transition matrix [[1−p,p],[p,1−p]] for 0<p<1. Which expression gives its absolute spectral gap, including p>1/2?",
     "choices": {"A": "2p", "B": "1−2p", "C": "|1−2p|", "D": "1−|1−2p|"}},
]

BUILTIN_DATASETS = {
    "math_reasoning_core": ("math", MATH_REASONING_CORE, "20 AIME-style integer competition math problems."),
    "code_eval_core": ("code", CODE_EVAL_CORE, "8 HumanEval-style Python coding problems."),
    "gpqa_science_core": ("mcq", GPQA_SCIENCE_CORE, "12 original GPQA-style single-choice science questions. Separate from GPQA Diamond."),
}
DATASET_NAME_RE = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_-]{0,119}")
MCQ_LETTERS = "ABCD"


PROMPT_TEMPLATES: Dict[str, Dict[str, str]] = {
    "math_cot_boxed": {
        "task_type": "math",
        "description": "Step-by-step Chain-of-Thought math prompt requiring \\boxed{answer}",
        "system": (
            "You are an expert competition mathematician. Solve the problem carefully step by step. "
            "Put your final exact integer answer inside \\boxed{}."
        ),
        "user": "Problem:\n{question}\n\nSolve step by step and end with \\boxed{{your_integer_answer}}.",
    },
    "math_direct_boxed": {
        "task_type": "math",
        "description": "Concise direct-answer math prompt (for CoT ablation comparison)",
        "system": "You are a math solver. Give a concise solution and put the final integer inside \\boxed{}.",
        "user": "Problem: {question}\nOutput the final integer in \\boxed{{}} as concisely as possible.",
    },
    "code_python_clean": {
        "task_type": "code",
        "description": "Clean Python function generation prompt (HumanEval style)",
        "system": (
            "You are an expert Python engineer. Return only valid, self-contained Python code "
            "inside a single ```python ... ``` code block implementing the requested function."
        ),
        "user": "{question}\n\nProvide the complete Python implementation in a ```python``` block.",
    },
    "mcq_cot_choice": {
        "task_type": "mcq",
        "description": "Single-choice reasoning with a boxed A/B/C/D answer",
        "system": "Reason carefully step by step, choose one option, and box its letter.",
        "user": "Question:\n{question}\n\nExplain your reasoning and end with \\boxed{{X}}, where X is A, B, C, or D.",
    },
}


def compute_sha256(obj: Any) -> str:
    # Keep existing Math20 and prompt fingerprints stable.
    return full_sha256(obj)[:16]


def full_sha256(obj: Any) -> str:
    payload = json.dumps(obj, ensure_ascii=False, sort_keys=True).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def get_prompt_template(name: str) -> Dict[str, str]:
    if name not in PROMPT_TEMPLATES:
        raise ValueError(f"Unknown prompt template: {name}")
    tpl = dict(PROMPT_TEMPLATES[name])
    tpl["name"] = name
    tpl["hash"] = compute_sha256({"system": tpl["system"], "user": tpl["user"]})
    return tpl


def list_datasets() -> List[Dict[str, Any]]:
    names = list(BUILTIN_DATASETS)
    names.extend(path.stem for path in sorted(DATASETS_DIR.glob("*.jsonl")) if path.stem not in BUILTIN_DATASETS)
    items = []
    for name in names:
        try:
            meta = load_dataset(name)
        except (ValueError, OSError):
            continue
        meta.pop("samples")
        items.append(meta)
    return items


def load_dataset(name: str, limit: Optional[int] = None) -> Dict[str, Any]:
    if name in BUILTIN_DATASETS:
        task_type, source, description = BUILTIN_DATASETS[name]
        samples = [dict(row) for row in source]
        version = "v1.0"
    else:
        path = _dataset_path(name)
        if not path.is_file():
            raise ValueError(f"Dataset not found: {name}")
        samples = parse_jsonl(name, path.read_text(encoding="utf-8-sig"))
        task_type = _task_type(samples[0])
        description = f"JSONL dataset loaded from datasets/{path.name}."
        version = "custom-jsonl"
    digest = compute_sha256(samples) if name in ("math_reasoning_core", "code_eval_core") else full_sha256(samples)
    if limit is not None and limit > 0:
        samples = samples[:limit]
    return {"name": name, "version": version, "task_type": task_type, "description": description,
            "sha256": digest, "count": len(samples), "samples": samples}


def _dataset_path(name: str) -> Path:
    if not DATASET_NAME_RE.fullmatch(name):
        raise ValueError("Invalid dataset name. Use letters, numbers, hyphens or underscores.")
    path = DATASETS_DIR / f"{name}.jsonl"
    if path.is_symlink():
        raise ValueError("Dataset symlinks are not supported.")
    return path


def _task_type(row: Dict[str, Any]) -> str:
    if "choices" in row:
        return "mcq"
    return "code" if "test_code" in row else "math"


def format_question(sample: Dict[str, Any]) -> str:
    if "choices" not in sample:
        return sample["question"]
    return sample["question"] + "\n\n" + "\n".join(f"{key}. {sample['choices'][key]}" for key in MCQ_LETTERS)


def parse_jsonl(name: str, content: str) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    seen = set()
    for idx, line in enumerate(content.lstrip("\ufeff").split("\n"), 1):
        if not line.strip():
            continue
        try:
            item = json.loads(line)
            if not isinstance(item, dict):
                raise ValueError("each row must be a JSON object")
            for field in ("question", "category"):
                value = item.get(field, "" if field == "category" else None)
                if not isinstance(value, str) or (field == "question" and not value.strip()):
                    raise ValueError(f"{field} must be text" if field == "category" else "question must be nonempty text")
                item[field] = value
            sample_id = item.setdefault("sample_id", f"{name}-{idx:03d}")
            if (not isinstance(sample_id, str) or not re.fullmatch(r"[A-Za-z0-9._/-]{1,160}", sample_id)
                    or sample_id in seen):
                raise ValueError("sample_id must be unique and contain only ASCII letters, digits, . _ / or -")
            task_type = _task_type(item)
            if rows and task_type != _task_type(rows[0]):
                raise ValueError("all rows must have the same task type")
            if task_type == "mcq":
                choices = item["choices"]
                if isinstance(choices, list) and len(choices) == 4:
                    choices = dict(zip(MCQ_LETTERS, choices))
                if (not isinstance(choices, dict) or set(choices) != set(MCQ_LETTERS)
                        or not all(isinstance(value, str) and value.strip() for value in choices.values())):
                    raise ValueError("choices must contain four nonempty choices A, B, C and D")
                answer = item.get("answer")
                if not isinstance(answer, str) or answer.strip().upper() not in set(MCQ_LETTERS):
                    raise ValueError("MCQ answer must be A, B, C or D")
                item["choices"], item["answer"] = choices, answer.strip().upper()
            elif task_type == "code":
                if not isinstance(item["test_code"], str) or not item["test_code"].strip():
                    raise ValueError("test_code must be nonempty text")
            else:
                answer = item.get("answer")
                if type(answer) not in (str, int, float) or not str(answer).strip():
                    raise ValueError("math answer must be nonempty text or a number")
            seen.add(sample_id)
            rows.append(item)
        except ValueError as exc:
            raise ValueError(f"Line {idx}: {exc}") from exc
    if not rows:
        raise ValueError("Dataset is empty.")
    return rows


def save_dataset(filename: str, content: str) -> Dict[str, Any]:
    if not filename.endswith(".jsonl"):
        raise ValueError("Filename must end with .jsonl")
    name = filename[:-6]
    path = _dataset_path(name)
    if name in BUILTIN_DATASETS:
        raise FileExistsError("Dataset name is reserved.")
    rows = parse_jsonl(name, content)
    DATASETS_DIR.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=DATASETS_DIR, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            for row in rows:
                stream.write(json.dumps(row, ensure_ascii=False, allow_nan=False) + "\n")
            stream.close()
            os.link(temporary, path)
        finally:
            stream.close()
            temporary.unlink()
    return {"name": name, "count": len(rows), "task_type": _task_type(rows[0]), "sha256": full_sha256(rows)}
