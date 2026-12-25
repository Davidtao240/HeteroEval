"""Build an allowlisted, pseudonymous energy bundle. Never export model payloads."""
import csv, gzip, hashlib, io, json, math, zipfile
from contextlib import closing
from . import energy_store as store, energy_metrics as em

BASE = {"summary.json", "units.csv", "cards.csv", "quality.json", "slo.json", "report.md"}
EXTRA = {"samples.jsonl.gz", "requests.jsonl.gz"}
LIMIT = 128 * 1024 ** 2


def encode(data):
    return json.dumps(data, ensure_ascii=False, allow_nan=False, sort_keys=True).encode()


def csv_bytes(rows):
    out = io.StringIO()
    writer = csv.writer(out)
    for r in rows:
        writer.writerow(
            [
                ("'" + v if isinstance(v, str) and v.lstrip().startswith(("=", "+", "-", "@")) else v)
                for v in r
            ]
        )
    return out.getvalue().encode("utf-8-sig")


def bundle(path, job, evidence=False):
    files = {}
    ids = {}

    def alias(value, prefix):
        return ids.setdefault((prefix, value), prefix + str(len(ids) + 1))

    units = [
        [
            "unit",
            "from_ms",
            "to_ms",
            "Wh",
            "covered_ms",
            "output_tokens",
            "J_per_token",
            "quality",
            "sharing",
        ]
    ]
    cards = [["unit", "node", "gpu", "index", "model", "covered_ms", "common_j"]]
    summary = []
    raw = []
    requests = []
    lines = ["# GPU 板卡能耗", "", "仅对完整、可归属的窗口提供正式比率。", ""]
    for i, u in enumerate(job["units"], 1):
        name = "U" + str(i)
        m = u["measurement"]
        t = u["requests"]
        window = u["window"]
        rates = u["unit_ratio"] or {}
        quality = m.get("quality", u["state"])
        units.append(
            [
                name,
                window["a_ms"],
                window["b_ms"],
                m.get("energy_wh"),
                m.get("covered_ms"),
                t.get("output_tokens"),
                rates.get("j_per_token"),
                quality,
                u["sharing"],
            ]
        )
        details = {r["uuid"]: r for r in m.get("cards", [])}
        mapping = {}
        for d in u["snapshot"]["devices"]:
            uid = d["uuid"]
            mapping[uid] = alias(uid, "GPU")
            card = details.get(uid, {})
            cards.append(
                [
                    name,
                    alias(d["node"], "node"),
                    mapping[uid],
                    d["gpu_index"],
                    d["model"],
                    card.get("covered_ms"),
                    card.get("common_j"),
                ]
            )
        summary.append(
            dict(
                unit=name,
                revision=u["active_revision"],
                window=window,
                scope=u["scope"],
                sharing=u["sharing"],
                quality=quality,
                blocked_by=u["blocked_by"],
                measurement={k: v for k, v in m.items() if k not in ("targets", "cards", "clock")},
                requests=t,
                unit_ratio=u["unit_ratio"],
                reference_ratio=u["reference_ratio"],
                slo=u["snapshot"].get("policy", {}).get("slo", {}),
                incremental_j=u.get("incremental_j"),
                cost={k: v for k, v in (u.get("cost") or {}).items() if k != "name"},
            )
        )
        lines.extend([name + " · " + u["description"], ""])
        if evidence:
            frames = store.load_frames(path, u["unit_id"], u["active_revision"])
            if not frames:
                raise ValueError("evidence_expired")
            raw.append(encode(dict(unit=name, frames={mapping[k]: v for k, v in frames.items()})))
            with closing(store.connect(path)) as c:
                row = c.execute(
                    "SELECT uid,jid,ledger FROM energy_units WHERE uid=? AND jid=?",
                    (u["unit_id"], job["job_id"]),
                ).fetchone()
                if not row:
                    raise ValueError("revision_conflict")
                rr = store.requests(c, job["kind"], row, json.loads(row["ledger"]))
                if len(rr) != t.get("sent"):
                    raise ValueError("ledger_incomplete")
                for r in rr:
                    safe = {
                        k: v
                        for k, v in r.items()
                        if k
                        in (
                            "ttft",
                            "tpot",
                            "e2e",
                            "latency",
                            "start",
                            "end",
                            "utc",
                            "end_utc",
                            "input_tokens",
                            "tokens",
                            "passed",
                            "visible",
                        )
                        and type(v) in (int, float, bool)
                    }
                    requests.append(
                        encode(
                            dict(
                                safe,
                                unit=name,
                                status="ok" if r["status"] == "ok" else "failed",
                                finish="length" if r.get("finish") == "length" else "other",
                            )
                        )
                    )
    files.update(
        {
            "summary.json": encode(summary),
            "units.csv": csv_bytes(units),
            "cards.csv": csv_bytes(cards),
            "quality.json": encode([x["blocked_by"] for x in summary]),
            "slo.json": encode([x["requests"].get("slo") for x in summary]),
            "report.md": "\n".join(lines).encode(),
        }
    )
    if evidence:
        for name, rows in [("samples", raw), ("requests", requests)]:
            payload = b"\n".join(rows)
            if len(payload) > LIMIT:
                raise ValueError("export_limit")
            files[name + ".jsonl.gz"] = gzip.compress(payload, mtime=0)
    hashes = {k: hashlib.sha256(v).hexdigest() for k, v in files.items()}
    files["manifest.json"] = encode(
        dict(
            format=1,
            algorithm=em.VERSION,
            code="energy-2",
            kind=job["kind"],
            energy_revision=job["energy_revision"],
            replay_available=evidence,
            units=["ms", "mJ", "W", "J", "Wh"],
            files=hashes,
            instructions="python -m app.energy_export FILE.zip",
        )
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        for k, v in files.items():
            z.writestr(k, v)
    return buf.getvalue()


def replay(file):
    with zipfile.ZipFile(file) as z:
        names = z.namelist()
        if (
            set(names) != BASE | EXTRA | {"manifest.json"}
            or len(names) != len(set(names))
            or sum(x.file_size for x in z.infolist()) > LIMIT * 3
        ):
            raise ValueError("invalid_bundle")
        manifest = json.loads(z.read("manifest.json"))
        if manifest["algorithm"] != em.VERSION or manifest["format"] != 1:
            raise ValueError("version_mismatch")
        for k in BASE | EXTRA:
            if hashlib.sha256(z.read(k)).hexdigest() != manifest["files"][k]:
                raise ValueError("hash_mismatch")

        def load(k):
            with gzip.GzipFile(fileobj=io.BytesIO(z.read(k + ".jsonl.gz"))) as f:
                payload = f.read(LIMIT + 1)
                if len(payload) > LIMIT:
                    raise ValueError("size_limit")
                return [json.loads(r) for r in payload.splitlines()]

        data = load("samples")
        requests = load("requests")
        summary = json.loads(z.read("summary.json"))
        if not summary or len(data) != len(summary):
            raise ValueError("missing_samples")
        for row, s in zip(data, summary):
            if row["unit"] != s["unit"]:
                raise ValueError("identity_conflict")
            a, b = s["window"]["a_ms"], s["window"]["b_ms"]
            m = s["measurement"]
            check = em.measure(
                row["frames"], a, b, m.get("step_ms", 5000), verified=m.get("calibrated", False)
            )
            for key in ("observed_energy_j", "energy_j", "coverage_all", "method", "quality"):
                x, y = m[key], check[key]
                if x != y and not (
                    isinstance(x, (float, int))
                    and isinstance(y, (float, int))
                    and math.isclose(x, y, rel_tol=1e-6, abs_tol=1e-6)
                ):
                    raise ValueError("measurement_mismatch")
            from .energy_policy import score

            rows = [r for r in requests if r["unit"] == s["unit"]]
            if (
                s["requests"].get("slo")
                and score(rows, dict(slo=s["slo"]), (b - a) / 1000) != s["requests"]["slo"]
            ):
                raise ValueError("request_mismatch")
        return len(summary)


if __name__ == "__main__":
    import sys

    print("Verified units", replay(sys.argv[1]))
