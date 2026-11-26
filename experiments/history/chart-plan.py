"""Preserve a PostgreSQL EXPLAIN sample and emit comparable plan counters."""
import hashlib
import json
from pathlib import Path
import sys


def nodes(plan):
    yield plan
    for child in plan.get("Plans", []):
        yield from nodes(child)


variant, sample, directory = sys.argv[1:]
raw = sys.stdin.read()
explain = json.loads(raw)[0]
plan = explain["Plan"]
all_nodes = list(nodes(plan))
chunks = [node for node in all_nodes if node.get("Schema") == "_timescaledb_internal"
          or node.get("Relation Name", "").endswith("_chunk")]
indices = sorted({node["Index Name"] for node in all_nodes if "Index Name" in node})
if sample == "1":
    (Path(directory) / f"server-plan-{variant}.json").write_text(raw, encoding="utf-8")
print(json.dumps({
    "variant": variant,
    "sample": int(sample),
    "planning_ms": explain["Planning Time"],
    "execution_ms": explain["Execution Time"],
    "rows": plan["Actual Rows"],
    "shared_hits": plan["Shared Hit Blocks"],
    "shared_reads": plan["Shared Read Blocks"],
    "plan_nodes": len(all_nodes),
    "chunk_nodes": len(chunks),
    "executed_chunk_nodes": sum(node.get("Actual Loops", 0) > 0 for node in chunks),
    "subplans_removed": sum(node.get("Subplans Removed", 0) for node in all_nodes),
    "index_count": len(indices),
    "example_indexes": indices[:5],
    "plan_sha256": hashlib.sha256(raw.encode()).hexdigest(),
}))
