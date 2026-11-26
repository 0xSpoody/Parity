"""Inventory the initial Parity upload without printing secret values."""
import argparse
import collections
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess

ROOT = Path(__file__).resolve().parent.parent
GIT = ["git", "-c", f"safe.directory={ROOT.as_posix()}"]
SAFE_TOP = {".gitattributes", ".gitignore", "AGENTS.md", "Cargo.lock", "Cargo.toml", "README.md"}
SAFE_DIRS = {".github", "bootstrap", "docs", "experiments", "migrations", "protocol", "scripts", "src", "tests"}
SAFE_SUFFIX = {".bin", ".conf", ".csv", ".java", ".json", ".jsonl", ".kt", ".lock",
               ".md", ".proto", ".ps1", ".py", ".rs", ".sh", ".sql", ".toml", ".txt",
               ".xml", ".yaml", ".yml"}
FIXTURES = {
    "src/reference/nse-mii-header.csv",
    "protocol/gateway/correction.bin", "protocol/gateway/java-command.bin",
    "protocol/gateway/snapshot.bin",
    "tests/fixtures/synthetic-crosswalk.csv", "tests/fixtures/synthetic-investment.json",
    "tests/fixtures/synthetic-listed-markets.jsonl", "tests/fixtures/synthetic-nse-equity.csv",
    "tests/fixtures/synthetic-nse-sme.csv", "tests/fixtures/synthetic-reference.jsonl",
}
TEXT = SAFE_SUFFIX | {".env", ".ini", ".log", ".pem", ".key", ".properties", ".stderr"}
RULES = {
    "private-key": rb"-----BEGIN (?:[A-Z0-9 ]+ )?PRIVATE KEY-----",
    "access-token": rb"(?:github_pat_[\w]{22,}|gh[pousr]_[a-zA-Z0-9]{25,}|xox[baprs]-[A-Za-z0-9-]{15,}|(?:AKIA|ASIA)[0-9A-Z]{16})",
    "jwt": rb"eyJ[A-Za-z0-9_-]{7,}\.eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{20,}",
    "bearer": rb"(?i)\bauthorization\s*:\s*bearer\s+[a-z0-9_.=-]{28,}",
    "literal-password": rb"""(?im)^\s*(?:(?:pg|http)\.)?(?:password|passwd|api[_-]?key|access[_-]?token)\s*[:=]\s*['"]?[A-Za-z0-9+/=_-]{12,}['"]?\s*[,;]?\s*$""",
    "personal-email": rb"(?i)\b[A-Z0-9._%+-]+@(?:gmail|outlook|hotmail|yahoo|icloud|protonmail)\.com\b",
    "profile-path": rb"(?i)(?:[a-z]:[/\\]+users[/\\]+(?!(?:public|user(?:name)?|youruser|runneradmin)[/\\])[\w.-]+[/\\]|/(?:home|Users)/(?!(?:runner|user(?:name)?)/)[\w.-]+/)",
    "embedded-dsn": rb"(?i)postgres(?:ql)?://[^/\s:@{}$]+:[^/\s@{}$]+@",
}
RULES = {key: re.compile(value) for key, value in RULES.items()}


def git(*args):
    return subprocess.check_output([*GIT, *args], cwd=ROOT)


def git_paths(*args):
    return {entry.decode("utf-8") for entry in git(*args, "-z").split(b"\0") if entry}


def findings(data):
    if data.startswith((b"\xff\xfe", b"\xfe\xff")):
        data = data.decode("utf-16", errors="replace").encode()
    return [key for key, pattern in RULES.items() if pattern.search(data)]


def is_expected_file(rel):
    p = Path(rel)
    if len(p.parts) == 1:
        return rel in SAFE_TOP
    if p.parts[0] not in SAFE_DIRS or p.suffix.lower() not in SAFE_SUFFIX:
        return False
    if p.suffix.lower() in {".csv", ".bin", ".jsonl", ".json"}:
        return rel in FIXTURES
    return True


def objects():
    listing = git("cat-file", "--batch-all-objects",
                  "--batch-check=%(objectname) %(objecttype) %(objectsize)")
    metadata = [line.split() for line in listing.decode().splitlines()]
    blobs = [(obj, int(size)) for obj, kind, size in metadata if kind == "blob"]
    matches = []
    for oid, size in blobs:
        if size > 16 * 1024 * 1024:
            matches.append({"object": oid, "categories": ["large-blob"]})
            continue
        indicators = findings(git("cat-file", "blob", oid))
        if indicators:
            matches.append({"object": oid, "categories": indicators})
    return {"types": dict(collections.Counter(kind for _, kind, _ in metadata)),
            "blob_indicators": matches, "refs": git("for-each-ref", "--format=%(refname) %(objecttype)").decode().splitlines()}


def excluded_kind(path):
    p = Path(path)
    if p.parts[0] == "local-data":
        return "original_source"
    if "target" in p.parts or p.parts[0] == ".parity-test":
        if p.name in ("lab-key", ".pgpass", ".env") or p.suffix.lower() in {".pem", ".key", ".p12"}:
            return "test_credential_material"
        return "generated_benchmark_build_or_database"
    return "other_ignored_local_file"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--audit-dir", type=Path, default=ROOT / "target/phase-3r-gh/audit")
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--record-manifest", action="store_true",
                        help="Write the reviewed list after all checks pass. Never stage files.")
    parser.add_argument("--quick", action="store_true",
                        help="Check the proposed upload only. Skip repeating object and ignored content inventory.")
    args = parser.parse_args()
    args.audit_dir.mkdir(parents=True, exist_ok=True)
    tracked = git_paths("ls-files", "--cached")
    untracked = git_paths("ls-files", "--others", "--exclude-standard")
    ignored = git_paths("ls-files", "--others", "--ignored", "--exclude-standard")
    candidates = sorted(tracked | untracked)
    problems = []
    hashes = {}
    for rel in candidates:
        path = ROOT / rel
        parent_links = any(p.is_symlink() or p.is_junction() for p in path.relative_to(ROOT).parents
                           if p != Path(".") for p in [ROOT / p])
        if not is_expected_file(rel) or path.is_symlink() or parent_links or not path.is_file():
            problems.append((rel, ["unexpected-path-or-type"]))
            continue
        if path.stat().st_size > 2 * 1024 * 1024:
            problems.append((rel, ["oversized-file"]))
            continue
        data = path.read_bytes()
        alert = findings(data)
        # The scanner stores these patterns as source rather than literal credentials.
        if rel == "scripts/audit-initial-upload.py":
            alert = [item for item in alert if item != "private-key"]
        if b"\0" in data and not (rel in FIXTURES and path.suffix == ".bin"):
            alert.append("unexpected-binary")
        if alert:
            problems.append((rel, alert))
        hashes[rel] = hashlib.sha256(data).hexdigest()
    if (ROOT / "local-data").is_dir():
        for file in (ROOT / "local-data").rglob("*"):
            if file.is_file() and file.relative_to(ROOT).as_posix() not in ignored:
                problems.append((file.relative_to(ROOT).as_posix(), ["original-source-not-ignored"]))
    ignored_kind = collections.Counter()
    ignored_alerts = collections.Counter()
    bytes_class = collections.Counter()
    examined = 0
    for rel in sorted(ignored):
        path = ROOT / rel
        kind = excluded_kind(rel)
        ignored_kind[kind] += 1
        if args.quick:
            continue
        if not path.is_file() or path.is_symlink():
            continue
        size = path.stat().st_size
        bytes_class[kind] += size
        if path.suffix.lower() in TEXT and size <= 256 * 1024 and kind != "original_source":
            examined += 1
            ignored_alerts.update(findings(path.read_bytes()))
    snapshot = {"tracked": len(tracked), "commit_candidates": len(candidates),
                "candidate_problems": problems, "ignored_by_category": dict(ignored_kind),
                "ignored_bytes": dict(bytes_class), "ignored_small_texts_examined": examined,
                "ignored_indicator_counts": dict(ignored_alerts)}
    if not args.quick:
        snapshot["git_objects"] = objects()
    (args.audit_dir / "working-tree-sha256.json").write_text(json.dumps(hashes, indent=2) + "\n", encoding="utf-8")
    (args.audit_dir / "report.json").write_text(json.dumps(snapshot, indent=2) + "\n", encoding="utf-8")
    (args.audit_dir / "excluded-paths.txt").write_text("\n".join(sorted(ignored)) + "\n", encoding="utf-8")
    if problems:
        raise SystemExit(json.dumps(problems))
    paths = "\n".join(candidates) + "\n"
    if args.record_manifest:
        args.manifest.write_text(paths, encoding="utf-8", newline="\n")
    elif args.manifest.read_text(encoding="utf-8") != paths:
        raise SystemExit("Working-tree paths differ from the reviewed manifest")
    print(f"{len(candidates)} eligible paths. {len(ignored)} ignored paths. Audit reports are local.")


if __name__ == "__main__":
    main()
