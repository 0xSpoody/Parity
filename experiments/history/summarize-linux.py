"""Collect bounded evidence and compare independent database oracles."""
import base64
import json
import os
from pathlib import Path
import re
import sys

ENGINES = ("clickhouse", "timescale", "quest")
ARTIFACT_FILE = re.compile(r"[a-z0-9-]+\.(?:json|jsonl|txt|stderr|log|client\.txt)\Z")


def collect(source, destination):
    """Copy only candidate text outputs. Backups and data remain in scratch."""
    secret = os.environ["PARITY_HISTORY_LAB_PASSWORD"]
    auth = base64.b64encode(f"parity_history:{secret}".encode()).decode()
    for path in sorted(source.iterdir()):
        if not (path.is_file() and not path.is_symlink() and ARTIFACT_FILE.fullmatch(path.name)):
            continue
        limit = 2 * 1024 * 1024
        with path.open("rb") as stream:
            if path.stat().st_size > limit:
                prefix = stream.read(limit // 2).rsplit(b"\n", 1)[0]
                stream.seek(-limit // 2, os.SEEK_END)
                suffix = stream.read().split(b"\n", 1)[-1]
                data = prefix + b"\n[artifact truncated]\n" + suffix
            else:
                data = stream.read()
        sanitized = data.decode("utf-8", errors="replace")
        for value in (secret, auth):
            sanitized = sanitized.replace(value, "[redacted]")
        sanitized = re.sub(r"(?i)(authorization:\s*basic\s+)[a-z0-9+/=]+",
                           r"\1[redacted]", sanitized)
        (destination / path.name).write_text(sanitized, encoding="utf-8")
    # The original backup may be large and can include the ephemeral database role.
    for name in ("history.pgdump", "history.tar"):
        (source / name).unlink(missing_ok=True)


def read_rows(path):
    if path.is_file():
        with path.open(encoding="utf-8") as stream:
            for line in stream:
                try:
                    value = json.loads(line)
                    if isinstance(value, dict):
                        yield value
                except json.JSONDecodeError:
                    continue


def outcome(directory):
    entries = dict()
    cases = sorted(directory.glob("*.jsonl"))
    for path in cases:
        for record in read_rows(path):
            stage = record.get("stage")
            if stage not in ("load", "visible", "read", "chart", "concurrent_replay",
                             "row_oracle", "query_oracle", "compressed_partition_revision",
                             "wire_receipt_loss", "retention", "recovered_observation_prefix",
                             "chart_window_oracle", "unmerged_read_paths"):
                continue
            entries.setdefault(path.stem, []).append(record)
    status = next(read_rows(directory / "status.json"), {})
    for label in ("recovery", "backup", "restore", "interrupted", "crash"):
        data = next(read_rows(directory / f"{label}-summary.json"), None)
        if data:
            entries[label + "_summary"] = data
    return {"exit_code": status.get("exit_code"), "trials": entries}


def oracle(trials, name):
    entries = trials.get(name) or []
    if not entries or not entries[-1].get("verified"):
        return None
    rows = [(r["table"], r["expected_rows"], r["chunk_sha256"])
            for r in entries if r.get("stage") == "row_oracle"]
    if len(rows) != 2 or {r[0] for r in rows} != {"history_observations", "history_candles"}:
        return None
    return rows


def summarize(path):
    path.mkdir(parents=True, exist_ok=True)
    candidates = {engine: outcome(path / engine) for engine in ENGINES}
    matrix = {}
    for name in ("verify", "recovery", "restored"):
        outputs = [oracle(candidate["trials"], name) for candidate in candidates.values()]
        matrix[name] = ("not_run_or_incomplete" if any(o is None for o in outputs)
                        else "match" if outputs[0] == outputs[1] == outputs[2] else "mismatch")
    mode = next((line.split()[0].removeprefix("Mode=")
                 for line in (path / "environment.txt").read_text(encoding="utf-8").splitlines()
                 if line.startswith("Mode=")), None) if (path / "environment.txt").is_file() else None
    summary = {"source": "GitHub-hosted Linux lab", "mode": mode, "oracle_comparison": matrix,
               "dataset": next(read_rows(path / "dataset.json"), None), "candidates": candidates}
    (path / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    md = ["# Phase 3R GitHub-hosted Linux evidence", "",
          "| Candidate | Exit | Observations offered/s | Acknowledged/s | Verified after restart | Chart p99 after dispatch |",
          "| --- | --- | --- | --- | --- | --- |"]
    for engine, data in candidates.items():
        trials = data["trials"]
        load = next((r for r in trials.get("load", []) if r.get("stage") == "load"), {})
        chart = next(iter(trials.get("chart", [])), {})
        recovery = trials.get("recovery_summary", {})
        p99 = chart.get("after_dispatch_us", {}).get("p99")
        rate = load.get("acknowledged_inputs_per_second")
        md.append(f"| {engine} | {data['exit_code'] if data['exit_code'] is not None else '—'} | "
                  f"{load.get('offered_rate', '—')} | {f'{rate:,.0f}' if rate is not None else '—'} | "
                  f"{recovery.get('verified_rows', '—')} | {f'{p99 / 1000:.2f} ms' if p99 is not None else '—'} |")
    md += ["", *(f"- {name}: {value}" for name, value in matrix.items()), "",
           "Process recovery is measured separately from protocol acknowledgements and query visibility. This report does not establish power-loss durability or dedicated-server capacity."]
    (path / "summary.md").write_text("\n".join(md) + "\n", encoding="utf-8")
    if "mismatch" in matrix.values():
        raise SystemExit("Financial oracle mismatch between candidates")
    for name, candidate in candidates.items():
        if candidate["exit_code"] != 0:
            continue
        trials = candidate["trials"]
        required = ["verify", "recovery"]
        if mode in ("standard", "extended", "recovery"):
            required.append("restored")
            if not trials.get("interrupted_summary") or not trials.get("wire-receipt"):
                raise SystemExit(f"{name} reported success without both interruption receipts")
        if mode in ("extended", "recovery"):
            required.append("compressed-verify")
            if not trials.get("crash_summary"):
                raise SystemExit(f"{name} reported success without an active-writer crash receipt")
            for stage in ("crash-prefix", "compressed-correction", "retention"):
                if not any(row.get("verified") for row in trials.get(stage, [])):
                    raise SystemExit(f"{name} reported success without a verified {stage} probe")
        if mode in ("recovery", "query"):
            required_reads = ["chart-window-oracle"]
            if mode == "recovery" and name == "clickhouse":
                required_reads.append("unmerged-read-paths")
            if any(not any(row.get("verified") for row in trials.get(stage, [])) for stage in required_reads):
                raise SystemExit(f"{name} reported success without the required chart and replay reads")
        if mode == "query":
            required = ["verify"]
            for stage in ("chart-window-unbounded", "chart-window-bounded"):
                if not any(row.get("completed") == 200 and row.get("delivered_rows") == 200000
                           for row in trials.get(stage, [])):
                    raise SystemExit(f"{name} reported success without complete {stage} samples")
            if name == "timescale":
                required.append("compressed-verify")
                for stage in ("compressed-correction", "retention", "retained-chart"):
                    if not any(row.get("verified") for row in trials.get(stage, [])):
                        raise SystemExit(f"{name} reported success without a verified {stage} probe")
        if any(oracle(trials, stage) is None for stage in required):
            raise SystemExit(f"{name} reported success without all required oracles")


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "--collect":
        collect(Path(sys.argv[2]), Path(sys.argv[3]))
    else:
        summarize(Path(sys.argv[1]))
