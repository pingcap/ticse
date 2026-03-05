#!/usr/bin/env python3
"""Phase4: write tests + fix bugs in worktrees (reads Phase3 output)."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import textwrap
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

ROOT = Path(__file__).resolve().parents[2]
AGENT_DIR = ROOT / "agent" / "test"
LOG_DIR = AGENT_DIR / "phase4_logs"
DEFAULT_TMP_ROOT = Path.home() / "dev" / "cloud-storage-engine-worktrees" / "phase4-tmp"
DEFAULT_SHARED_TARGET = Path.home() / ".cache" / "cse-phase4-target"

GROUPS_PATH = AGENT_DIR / "phase3_groups.json"
DISCOVERY_PATH = AGENT_DIR / "kvengine-correctness-bug-discovery-phase2.md"

AI_CONFIG_ITEMS = [
    ".ai",
    ".claude",
    "CLAUDE.md",
    ".cursorrules",
    "AGENTS.md",
    ".codex",
    ".ralphy",
    ".sisyphus",
]

WORKTREE_LOCK = threading.Lock()
CHERRY_PICK_LOCK = threading.Lock()

REPORT_MAX_LINES_PER_PR = 20
REPORT_EVIDENCE_WIDTH = 92
CODEX_TIMEOUT_SEC = 600
CODEX_MAX_RETRIES = 1
# Max rounds of "codex writes/fixes test → compile → run" before giving up.
MAX_TEST_ITER = 3

TEST_ATTR_RE = re.compile(r"^\+\s*#\s*\[\s*(?:tokio::)?test[^\]]*\]")
FN_RE = re.compile(r"\bfn\s+([A-Za-z0-9_]+)")


@dataclass
class TestSpec:
    pkg: str
    test: str
    kind: str
    test_bin: Optional[str] = None
    path: Optional[str] = None

    def as_cmd_args(self) -> list[str]:
        args = ["-p", self.pkg]
        if self.test_bin:
            args += ["--test", self.test_bin]
        if self.test:
            args.append(self.test)
        return args


@dataclass
class Phase4Result:
    pr_number: int
    title: str
    group: str
    confidence: Any
    evidence: Any
    status: str
    proved_by_failure: bool
    repro_status: str
    failure_kind: str
    tests_run: list[dict]
    tests_added: list[dict]
    root_cause: str
    fix_summary: str
    code_evidence: list[str]
    test_commit_sha: Optional[str]
    commit_sha: Optional[str]
    notes: list[str]
    log_path: str
    issue_url: Optional[str] = None
    pr_url: Optional[str] = None


@dataclass
class CommandResult:
    returncode: int
    stdout: str
    stderr: str
    timeout: bool = False


@dataclass
class RunOutcome:
    ok: bool
    kind: str
    records: list[dict]
    failure_output: str = ""


STDOUT_LOCK = threading.Lock()


def log_line(log_file: Path, message: str) -> None:
    timestamp = time.strftime("%Y-%m-%d %H:%M:%S")
    log_file.parent.mkdir(parents=True, exist_ok=True)
    with log_file.open("a", encoding="utf-8") as handle:
        handle.write(f"[{timestamp}] {message}\n")


def log_progress(pr_number: int, message: str) -> None:
    timestamp = time.strftime("%Y-%m-%d %H:%M:%S")
    with STDOUT_LOCK:
        print(f"[{timestamp}] PR {pr_number}: {message}", flush=True)


def run_cmd(cmd: list[str], cwd: Path, log_file: Path, timeout: Optional[int] = None) -> CommandResult:
    log_line(log_file, f"$ {' '.join(cmd)}")
    try:
        completed = subprocess.run(
            cmd,
            cwd=cwd,
            text=True,
            capture_output=True,
            timeout=timeout,
            check=False,
        )
        stdout = completed.stdout or ""
        stderr = completed.stderr or ""
        if stdout:
            log_line(log_file, stdout.rstrip())
        if stderr:
            log_line(log_file, stderr.rstrip())
        return CommandResult(returncode=completed.returncode, stdout=stdout, stderr=stderr)
    except subprocess.TimeoutExpired as exc:
        stdout = exc.stdout or b""
        stderr = exc.stderr or b""
        if isinstance(stdout, bytes):
            stdout = stdout.decode("utf-8", errors="replace")
        if isinstance(stderr, bytes):
            stderr = stderr.decode("utf-8", errors="replace")
        if stdout:
            log_line(log_file, stdout.rstrip())
        if stderr:
            log_line(log_file, stderr.rstrip())
        log_line(log_file, f"Command timed out after {timeout}s")
        return CommandResult(returncode=124, stdout=stdout, stderr=stderr, timeout=True)



def run_codex(repo: Path, prompt: str, log_file: Path) -> bool:
    codex_path = shutil.which("codex")
    if not codex_path:
        log_line(log_file, "codex binary not found; skipping codex")
        return False
    cmd = [
        codex_path,
        "exec",
        "--sandbox",
        "danger-full-access",
        "--color",
        "never",
        "-C",
        str(repo),
    ]
    prompt_hash = hashlib.sha256(prompt.encode("utf-8")).hexdigest()[:12]
    for attempt in range(1 + CODEX_MAX_RETRIES):
        if attempt > 0:
            log_line(log_file, f"codex retry {attempt}/{CODEX_MAX_RETRIES}")
        log_line(log_file, f"$ {' '.join(cmd)}  # prompt={prompt_hash} len={len(prompt)}")
        try:
            completed = subprocess.run(
                cmd,
                cwd=repo,
                input=prompt,
                text=True,
                capture_output=True,
                timeout=CODEX_TIMEOUT_SEC,
                check=False,
            )
        except subprocess.TimeoutExpired:
            log_line(log_file, f"codex timed out after {CODEX_TIMEOUT_SEC}s")
            continue
        except Exception as exc:
            log_line(log_file, f"codex invocation failed: {exc}")
            continue
        if completed.stdout:
            log_line(log_file, completed.stdout.rstrip())
        if completed.stderr:
            log_line(log_file, completed.stderr.rstrip())
        if completed.returncode == 0:
            return True
        log_line(log_file, f"codex returned non-zero: {completed.returncode}")
    return False


def choose_input_path(explicit_path: Optional[str]) -> Path:
    if explicit_path:
        return Path(explicit_path)
    phase3b = AGENT_DIR / "phase3b.jsonl"
    if phase3b.exists():
        return phase3b
    phase3 = AGENT_DIR / "phase3.jsonl"
    if phase3.exists():
        return phase3
    raise FileNotFoundError(
        "Missing agent/test/phase3b.jsonl or agent/test/phase3.jsonl (Phase4 requires Phase3 output)"
    )


def load_jsonl(path: Path) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    raw = path.read_text(encoding="utf-8").splitlines()
    for idx, line in enumerate(raw, 1):
        line = line.strip()
        if not line:
            continue
        try:
            items.append(json.loads(line))
        except json.JSONDecodeError as exc:
            raise ValueError(f"Invalid JSON on line {idx} of {path}: {exc}") from exc
    return items


def filter_confirmed_suspects(items: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], int]:
    filtered: list[dict[str, Any]] = []
    skipped = 0
    for item in items:
        suspects = item.get("suspects") or []
        confirmed = [s for s in suspects if str(s.get("verdict") or "").lower() == "confirmed"]
        if not confirmed:
            skipped += 1
            continue
        item = dict(item)
        item["suspects"] = confirmed
        filtered.append(item)
    return filtered, skipped


def load_group_map() -> dict[str, list[str]]:
    if GROUPS_PATH.exists():
        data = json.loads(GROUPS_PATH.read_text(encoding="utf-8"))
        if isinstance(data, dict) and "groups" in data:
            data = data["groups"]
        if isinstance(data, dict):
            return {str(k): [str(p) for p in v] for k, v in data.items() if isinstance(v, list)}
    if DISCOVERY_PATH.exists():
        return parse_group_map_from_discovery(DISCOVERY_PATH)
    return {}


def normalize_path(path: str) -> str:
    cleaned = path.strip().rstrip(",")
    if ":" in cleaned:
        base, tail = cleaned.split(":", 1)
        if tail.isdigit():
            return base
    return cleaned


def parse_group_map_from_discovery(path: Path) -> dict[str, list[str]]:
    text = path.read_text(encoding="utf-8")
    groups: dict[str, list[str]] = {}
    current_gid = ""
    for raw_line in text.splitlines():
        line = raw_line.strip()
        m = re.match(r"^### Group ([A-Z]\d+):\s*(.+)$", line)
        if m:
            current_gid = m.group(1)
            groups.setdefault(current_gid, [])
            continue
        if not current_gid:
            continue
        for p in re.findall(r"`([^`]+)`", raw_line):
            if "/" not in p:
                continue
            groups[current_gid].append(normalize_path(p))
    for gid, paths in list(groups.items()):
        dedup: list[str] = []
        seen: set[str] = set()
        for p in paths:
            p = p.strip()
            if not p or p in seen:
                continue
            seen.add(p)
            dedup.append(p)
        groups[gid] = dedup
    return groups


def normalize_patterns(patterns: list[str]) -> list[str]:
    normalized: list[str] = []
    for pattern in patterns:
        if not pattern:
            continue
        pattern = pattern.replace("\\", "/")
        path = ROOT / pattern
        if path.exists() and path.is_dir():
            normalized.append(f"{pattern.rstrip('/')}/**/*")
        else:
            normalized.append(pattern)
    return normalized


def infer_group_patterns(group: str) -> list[str]:
    if not group:
        return []
    group = group.strip()
    candidates = [
        group,
        f"components/{group}",
        f"src/{group}",
        f"tests/{group}",
        f"cmd/{group}",
    ]
    for candidate_str in candidates:
        candidate = ROOT / candidate_str
        if candidate.exists():
            if candidate.is_dir():
                return [f"{candidate_str.rstrip('/')}/**/*"]
            return [candidate_str]
    return []


def path_allowed(rel_path: str, patterns: list[str]) -> bool:
    rel_path = rel_path.replace("\\", "/")
    candidate = Path(rel_path)
    for pattern in patterns:
        if candidate.match(pattern):
            return True
    return False


def collect_allowed_patterns(group: str, group_map: dict[str, list[str]]) -> list[str]:
    patterns = group_map.get(group) or infer_group_patterns(group)
    patterns = normalize_patterns(patterns)
    # Always allow failpoint integration tests
    patterns.append("tests/cloud_engine_failpoints/**/*")
    return sorted(set(patterns))


def verify_tests_in_source(repo: Path, tests: list[TestSpec]) -> set[str]:
    """Check which test function names exist in source files (not via git diff)."""
    found: set[str] = set()
    for spec in tests:
        if not spec.path:
            continue
        path = Path(spec.path)
        if not path.exists():
            continue
        try:
            content = path.read_text(encoding="utf-8")
        except OSError:
            continue
        if re.search(rf"\bfn\s+{re.escape(spec.test)}\b", content):
            found.add(spec.test)
    return found


def collect_allowed_files(patterns: list[str]) -> list[Path]:
    files: list[Path] = []
    for pattern in patterns:
        for path in ROOT.glob(pattern):
            if path.is_file():
                files.append(path)
    return files


def is_failpoint_path(path: Path) -> bool:
    return "tests/cloud_engine_failpoints" in path.as_posix()


def integration_bin_for_path(path: Path) -> str:
    if path.name == "mod.rs":
        return path.parent.name
    return path.stem


def find_crate_for_file(path: Path) -> str:
    current = path.parent
    while current != current.parent:
        cargo = current / "Cargo.toml"
        if cargo.exists():
            in_package = False
            for line in cargo.read_text(encoding="utf-8").splitlines():
                stripped = line.strip()
                if stripped.startswith("[package]"):
                    in_package = True
                    continue
                if stripped.startswith("[") and not stripped.startswith("[package]"):
                    in_package = False
                if in_package and stripped.startswith("name"):
                    match = re.search(r'"([^"]+)"', stripped)
                    if match:
                        return match.group(1)
        if current == ROOT:
            break
        current = current.parent
    return "tikv"


TEST_ATTR_SOURCE_RE = re.compile(r"^\s*#\s*\[\s*(?:tokio::)?test[^\]]*\]")


def detect_added_tests(repo: Path, rel_path: str) -> list[str]:
    abs_path = repo / rel_path
    # For untracked (new) files, git diff HEAD won't show them.
    # Check if the file is tracked; if not, scan the file content directly.
    tracked = subprocess.run(
        ["git", "ls-files", "--", rel_path],
        cwd=repo, text=True, capture_output=True, check=False,
    )
    if not (tracked.stdout or "").strip():
        # Untracked new file — scan all test functions in it.
        return _scan_tests_in_file(abs_path)

    # Tracked file — use git diff to find only newly added tests.
    result = subprocess.run(
        ["git", "diff", "-U0", "HEAD", "--", rel_path],
        cwd=repo,
        text=True,
        capture_output=True,
        check=False,
    )
    diff = result.stdout or ""
    names: list[str] = []
    pending = False
    for line in diff.splitlines():
        if TEST_ATTR_RE.match(line):
            pending = True
            continue
        if pending and line.startswith("+"):
            match = FN_RE.search(line)
            if match:
                names.append(match.group(1))
                pending = False
                continue
        if line.startswith("+") and "#[test]" in line:
            pending = True
    return names


def _scan_tests_in_file(path: Path) -> list[str]:
    """Scan a source file for all #[test] / #[tokio::test] function names."""
    if not path.exists():
        return []
    try:
        content = path.read_text(encoding="utf-8")
    except OSError:
        return []
    names: list[str] = []
    pending = False
    for line in content.splitlines():
        if TEST_ATTR_SOURCE_RE.match(line):
            pending = True
            continue
        if pending:
            match = FN_RE.search(line)
            if match:
                names.append(match.group(1))
                pending = False
    return names


def changed_files(repo: Path) -> list[str]:
    # Use git status to detect modified, staged, AND untracked files.
    result = subprocess.run(
        ["git", "status", "--porcelain"],
        cwd=repo,
        text=True,
        capture_output=True,
        check=False,
    )
    files: list[str] = []
    for line in (result.stdout or "").splitlines():
        if not line or len(line) < 4:
            continue
        path = line[3:].strip()
        if "->" in path:
            path = path.split("->", 1)[1].strip()
        if path and not path.startswith((".codex/", ".claude/", ".cargo/")):
            files.append(path)
    return files


def collect_new_tests(repo: Path, allowed_patterns: list[str], log_file: Path) -> list[TestSpec]:
    specs: list[TestSpec] = []
    seen: set[tuple[str, str, Optional[str]]] = set()
    for rel_path in changed_files(repo):
        if not rel_path.endswith(".rs"):
            continue
        if not path_allowed(rel_path, allowed_patterns) and not rel_path.startswith("tests/cloud_engine_failpoints/"):
            continue
        names = detect_added_tests(repo, rel_path)
        if not names:
            continue
        abs_path = (repo / rel_path).resolve()
        if is_failpoint_path(Path(rel_path)):
            pkg = "tests"
            test_bin = "cloud_engine_failpoints"
            kind = "failpoint"
        elif rel_path.startswith("tests/"):
            pkg = find_crate_for_file(repo / rel_path)
            test_bin = integration_bin_for_path(Path(rel_path))
            kind = "integration"
        else:
            pkg = find_crate_for_file(repo / rel_path)
            test_bin = None
            kind = "unit"
        for name in names:
            key = (pkg, name, test_bin)
            if key in seen:
                continue
            seen.add(key)
            specs.append(TestSpec(pkg=pkg, test=name, kind=kind, test_bin=test_bin, path=str(abs_path)))
    if not specs:
        log_line(log_file, "No new tests detected from git diff")
    return specs


def copy_ai_config(src_root: Path, dest_root: Path) -> None:
    for item in AI_CONFIG_ITEMS:
        src = src_root / item
        dest = dest_root / item
        if not src.exists():
            continue
        if src.is_dir():
            if dest.exists():
                continue
            shutil.copytree(src, dest)
        else:
            if dest.exists():
                continue
            shutil.copy2(src, dest)


def git_status_paths(repo: Path) -> list[str]:
    result = subprocess.run(
        ["git", "status", "--porcelain"],
        cwd=repo,
        text=True,
        capture_output=True,
        check=False,
    )
    paths: list[str] = []
    for line in (result.stdout or "").splitlines():
        if not line:
            continue
        path = line[3:].strip()
        if "->" in path:
            path = path.split("->", 1)[1].strip()
        if path:
            paths.append(path)
    return paths


def stage_allowed_changes(repo: Path, allowed_patterns: list[str], log_file: Path) -> list[str]:
    changed = git_status_paths(repo)
    staged: list[str] = []
    for path in changed:
        if path.startswith((".codex/", ".claude/", ".cargo/")):
            continue
        if path in {".codex", ".claude", "CLAUDE.md", "AGENTS.md"}:
            continue
        if path_allowed(path, allowed_patterns) or path.startswith("tests/cloud_engine_failpoints/"):
            staged.append(path)
    if staged:
        run_cmd(["git", "add", "--"] + staged, cwd=repo, log_file=log_file)
    return staged


def enforce_allowed_changes(repo: Path, allowed_patterns: list[str], log_file: Path) -> list[str]:
    changed = git_status_paths(repo)
    disallowed: list[str] = []
    for path in changed:
        if path.startswith((".codex/", ".claude/", ".cargo/")):
            continue
        if path in {".codex", ".claude", "CLAUDE.md", "AGENTS.md"}:
            continue
        if not (path_allowed(path, allowed_patterns) or path.startswith("tests/cloud_engine_failpoints/")):
            disallowed.append(path)
    if disallowed:
        log_line(log_file, f"Disallowed changes detected: {', '.join(disallowed)}")
    return disallowed


def _truncate(text: str, max_chars: int = 4000) -> str:
    """Keep last max_chars of text so codex sees the most relevant tail."""
    if len(text) <= max_chars:
        return text
    return "...[truncated]\n" + text[-max_chars:]


def run_tests(repo: Path, tests: list[TestSpec], log_file: Path) -> RunOutcome:
    test_records: list[dict] = []
    last_failure_output = ""
    for spec in tests:
        compile_cmd = ["./scripts/test"] + spec.as_cmd_args() + ["--no-run"]
        compile_result = run_cmd(compile_cmd, cwd=repo, log_file=log_file, timeout=900)
        record = {
            "pkg": spec.pkg,
            "test": spec.test,
            "kind": spec.kind,
            "test_bin": spec.test_bin,
            "path": spec.path,
            "compile_rc": compile_result.returncode,
        }
        test_records.append(record)
        if compile_result.returncode != 0:
            # Compile errors go to stderr.
            return RunOutcome(
                ok=False, kind="compile_error", records=test_records,
                failure_output=_truncate(compile_result.stderr + compile_result.stdout),
            )

        run_cmd_line = ["./scripts/test"] + spec.as_cmd_args()
        run_result = run_cmd(run_cmd_line, cwd=repo, log_file=log_file, timeout=300)
        record["run_rc"] = run_result.returncode
        record["timeout"] = run_result.timeout
        # Test output (assertions, panics) goes to stdout; stderr has warnings.
        combined = run_result.stdout + run_result.stderr
        if run_result.timeout:
            return RunOutcome(
                ok=False, kind="timeout", records=test_records,
                failure_output=_truncate(combined),
            )
        if run_result.returncode != 0:
            return RunOutcome(
                ok=False, kind="test_fail", records=test_records,
                failure_output=_truncate(combined),
            )
    return RunOutcome(ok=True, kind="pass", records=test_records)


def format_suspect_detail(s: dict[str, Any]) -> str:
    lines = [f"- {s.get('path','')}::{s.get('function','')}: {s.get('reason','')}".strip(": ")]
    if s.get("validation_reason"):
        lines.append(f"  Analysis: {s['validation_reason']}")
    if s.get("trigger_condition"):
        lines.append(f"  Trigger: {s['trigger_condition']}")
    if s.get("repro_plan"):
        lines.append(f"  Repro plan: {s['repro_plan']}")
    if s.get("expected_failure"):
        lines.append(f"  Expected failure: {s['expected_failure']}")
    return "\n".join(lines)


def build_codex_add_tests_prompt(pr: dict[str, Any], allowed_patterns: list[str]) -> str:
    suspects = pr.get("suspects") or []
    suspects_text = "\n".join(format_suspect_detail(s) for s in suspects) or "- (none)"
    hypothesis = pr.get("hypothesis") or ""
    invariants = pr.get("invariants") or []
    invariants_text = "\n".join(f"- {inv}" for inv in invariants) or "- (none)"
    strategy = pr.get("test_strategy") or ""
    group = extract_group(pr)
    return textwrap.dedent(
        f"""
        You are a storage engine development expert working on CSE Phase4 tests.

        PR: {pr.get('pr_number')} {pr.get('title')}
        Group: {group}
        Evidence: {pr.get('evidence')}
        Hypothesis: {hypothesis}
        Suspects:
        {suspects_text}
        Invariants:
        {invariants_text}
        Test strategy: {strategy}

        Task:
        - Add NEW tests that reproduce the bug (fail fast on current code).
        - Do NOT fix production code yet.
        - Tests must run <= 5s (runtime only; compile time excluded).
        - Use the repro plan and trigger condition above as your primary guide.
        - Use failpoints where the repro plan suggests them.

        CRITICAL - Write UNIT TESTS, not integration tests:
        - Prefer unit tests that directly construct the struct/object and call the buggy method.
        - Do NOT spin up a TiKV cluster, do NOT use test_cloud_server, do NOT use Cluster::new.
        - Create test data (files, buffers) in a tempdir. Call the function under test directly.
        - If the bug is in a struct method, construct the struct manually and invoke it.
        - Example: to test TxnChunkIterator panic on I/O error, construct a TxnChunk from
          a temp file and call iter.rewind() with a failpoint — no cluster needed.

        Test location rules:
        - Unit tests should be added inside existing engine source files (e.g., components/kvengine/src/...).
        - Only use tests/cloud_engine_failpoints/cases/ if a failpoint is absolutely required AND
          the test cannot be placed as a unit test in the source file.

        Constraints:
        - Do not fetch from GitHub or the network.
        - Only modify files that match these globs:
        {chr(10).join(f"  - {pattern}" for pattern in allowed_patterns)}
        """
    ).strip()


def build_codex_fix_prompt(pr: dict[str, Any], allowed_patterns: list[str], failure_excerpt: str) -> str:
    suspects = pr.get("suspects") or []
    suspects_text = "\n".join(
        f"- {s.get('path','')}::{s.get('function','')}: {s.get('reason','')}".strip(": ")
        for s in suspects
    ) or "- (none)"
    hypothesis = pr.get("hypothesis") or ""
    invariants = pr.get("invariants") or []
    invariants_text = "\n".join(f"- {inv}" for inv in invariants) or "- (none)"
    group = extract_group(pr)
    return textwrap.dedent(
        f"""
        You are a storage engine development expert fixing a CSE bug after a failing test.

        PR: {pr.get('pr_number')} {pr.get('title')}
        Group: {group}
        Evidence: {pr.get('evidence')}
        Hypothesis: {hypothesis}
        Suspects:
        {suspects_text}
        Invariants:
        {invariants_text}

        Task:
        - Fix the production code so the new tests pass.
        - Keep the new tests (do not remove).
        - Keep changes minimal and focused.

        Constraints:
        - Do not fetch from GitHub or the network.
        - Only modify files that match these globs:
        {chr(10).join(f"  - {pattern}" for pattern in allowed_patterns)}

        Failure excerpt:
        {failure_excerpt}
        """
    ).strip()


def _build_clippy_fix_prompt(allowed_patterns: list[str], clippy_errors: str) -> str:
    return textwrap.dedent(
        f"""
        Fix the clippy errors below. Keep changes minimal.

        Constraints:
        - Do not fetch from GitHub or the network.
        - Only modify files that match these globs:
        {chr(10).join(f"  - {pattern}" for pattern in allowed_patterns)}

        Clippy errors:
        {clippy_errors}
        """
    ).strip()


def wrap_lines(text: str, width: int, max_lines: int) -> list[str]:
    chunks: list[str] = []
    for raw in (text or "").splitlines():
        raw = raw.strip()
        if not raw:
            continue
        chunks.extend(textwrap.wrap(raw, width=width) or [raw])
    if not chunks:
        return []
    if len(chunks) > max_lines:
        chunks = chunks[:max_lines]
        chunks[-1] = chunks[-1][: max(0, width - 14)].rstrip() + " [truncated]"
    return chunks


def summarize_code_evidence(repo: Path, allowed_patterns: list[str]) -> list[str]:
    result = subprocess.run(
        ["git", "diff", "--name-only"],
        cwd=repo,
        text=True,
        capture_output=True,
        check=False,
    )
    files = [line.strip() for line in (result.stdout or "").splitlines() if line.strip()]
    evidence: list[str] = []
    for rel_path in files:
        if not (path_allowed(rel_path, allowed_patterns) or rel_path.startswith("tests/cloud_engine_failpoints/")):
            continue
        abs_path = (repo / rel_path).resolve()
        diff = subprocess.run(
            ["git", "diff", "-U0", "--", rel_path],
            cwd=repo,
            text=True,
            capture_output=True,
            check=False,
        ).stdout
        fn_match = None
        for line in diff.splitlines():
            if line.startswith("+"):
                m = FN_RE.search(line)
                if m:
                    fn_match = m.group(1)
                    break
        if fn_match:
            evidence.append(f"{abs_path}::{fn_match} (changed)")
        else:
            evidence.append(f"{abs_path} (changed)")
        if len(evidence) >= 3:
            break
    return evidence


def hash_record(record: dict[str, Any]) -> str:
    payload = json.dumps(record, sort_keys=True, ensure_ascii=True)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


def load_cache(path: Path) -> dict[int, dict[str, Any]]:
    cache: dict[int, dict[str, Any]] = {}
    if not path.exists():
        return cache
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        try:
            obj = json.loads(line)
        except Exception:
            continue
        pr_number = obj.get("pr_number")
        if isinstance(pr_number, int):
            cache[pr_number] = obj
    return cache


def append_cache(path: Path, obj: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(obj, ensure_ascii=True) + "\n")


PR_BASE_BRANCH = "dedicated"


def create_issue(
    repo: Path,
    title: str,
    evidence: str,
    root_cause: str,
    tests_added: list[dict],
    log_file: Path,
) -> Optional[str]:
    """Create a GitHub issue and return the issue URL."""
    test_names = ", ".join(t.get("test", "") for t in tests_added if t.get("test"))
    body = textwrap.dedent(f"""\
        ## Bug Report

        ### What version of TiKV are you using?
        Current HEAD (discovered by automated Phase4 analysis)

        ### Steps to reproduce
        Reproduced by automated test: `{test_names}`

        ### What did you expect?
        {root_cause}

        ### What did happened?
        {evidence}
    """).strip()
    result = subprocess.run(
        ["gh", "issue", "create", "--title", title, "--body", body, "--label", "type/bug"],
        cwd=repo,
        text=True,
        capture_output=True,
        check=False,
    )
    if result.returncode != 0:
        log_line(log_file, f"gh issue create failed: {result.stderr}")
        return None
    url = (result.stdout or "").strip()
    log_line(log_file, f"Created issue: {url}")
    return url


def create_pr(
    repo: Path,
    branch: str,
    title: str,
    evidence: str,
    issue_url: Optional[str],
    tests_added: list[dict],
    log_file: Path,
) -> Optional[str]:
    """Push branch and create a PR, return PR URL."""
    # Push the worktree branch to origin.
    push_result = subprocess.run(
        ["git", "push", "-u", "origin", branch],
        cwd=repo,
        text=True,
        capture_output=True,
        check=False,
    )
    if push_result.returncode != 0:
        log_line(log_file, f"git push failed: {push_result.stderr}")
        return None

    issue_ref = ""
    if issue_url:
        # Extract issue number from URL like https://github.com/owner/repo/issues/123
        parts = issue_url.rstrip("/").split("/")
        if parts and parts[-1].isdigit():
            issue_ref = f"close #{parts[-1]}"

    test_list = "\n".join(
        f"  - `{t.get('test', '')}` ({t.get('kind', '')})" for t in tests_added if t.get("test")
    )
    body = textwrap.dedent(f"""\
        ### What problem does this PR solve?
        Issue Number: {issue_ref}

        Problem Summary:
        {evidence}

        ### What is changed and how it works?
        Fix the bug identified by automated Phase4 analysis. Tests added to reproduce the issue before fix.

        ### Check List
        ***all must be checked or comment on why it is not checked***

        - [ ] Sync [feature docs](https://github.com/tidbcloud/cloud-storage-engine/tree/cloud-engine/doc/features)
        - [x] Tests (At least one of them must be included.)
        {test_list}
        - [x] Do not break backward compatibility
        - [ ] Do not have performance regression
    """).strip()
    result = subprocess.run(
        ["gh", "pr", "create", "--title", title, "--body", body,
         "--base", PR_BASE_BRANCH, "--head", branch],
        cwd=repo,
        text=True,
        capture_output=True,
        check=False,
    )
    if result.returncode != 0:
        log_line(log_file, f"gh pr create failed: {result.stderr}")
        return None
    url = (result.stdout or "").strip()
    log_line(log_file, f"Created PR: {url}")
    return url


def extract_group(pr: dict[str, Any]) -> str:
    """Extract group from PR record, handling both old (group) and new (groups) schema."""
    groups_raw = pr.get("groups") or pr.get("group") or pr.get("group_id") or "unknown"
    if isinstance(groups_raw, list):
        return groups_raw[0] if groups_raw else "unknown"
    return str(groups_raw).strip() or "unknown"


def process_pr(
    pr: dict[str, Any],
    group_map: dict[str, list[str]],
    tmp_root: Path,
    use_codex: bool,
    keep_worktrees: bool,
    cherry_pick: bool,
    cache: dict[int, dict[str, Any]],
    cache_path: Path,
    rebuild: bool,
) -> Phase4Result:
    pr_number = int(pr.get("pr_number") or pr.get("number") or 0)
    title = str(pr.get("title", "")).strip()
    group = extract_group(pr)
    evidence = pr.get("evidence", "")
    hypothesis = pr.get("hypothesis") or pr.get("root_cause") or ""
    confidence = pr.get("confidence", "")

    log_file = LOG_DIR / f"PR-{pr_number}.log"
    log_line(log_file, f"Starting PR {pr_number}: {title}")
    log_progress(pr_number, f"starting ({group})")

    cache_key = pr_number
    record_hash = hash_record(pr)
    cached = cache.get(cache_key)
    if cached and cached.get("input_hash") == record_hash and not rebuild:
        log_line(log_file, "Cache hit; skipping PR")
        return Phase4Result(
            pr_number=pr_number,
            title=title,
            group=group,
            confidence=cached.get("confidence", confidence),
            evidence=cached.get("evidence", evidence),
            status=cached.get("status", "needs_manual"),
            proved_by_failure=bool(cached.get("proved_by_failure", False)),
            repro_status=cached.get("repro_status", "unknown"),
            failure_kind=cached.get("failure_kind", ""),
            tests_run=cached.get("tests_run", []),
            tests_added=cached.get("tests_added", []),
            root_cause=cached.get("root_cause", ""),
            fix_summary=cached.get("fix_summary", ""),
            code_evidence=cached.get("code_evidence", []),
            test_commit_sha=cached.get("test_commit_sha"),
            commit_sha=cached.get("commit_sha"),
            notes=cached.get("notes", []),
            log_path=cached.get("log", str(log_file.relative_to(ROOT))),
        )

    patterns = collect_allowed_patterns(group, group_map)
    notes: list[str] = []

    if not patterns:
        notes.append("Missing group file mapping; manual intervention required.")
        return Phase4Result(
            pr_number=pr_number,
            title=title,
            group=group,
            confidence=confidence,
            evidence=evidence,
            status="needs_manual",
            proved_by_failure=False,
            repro_status="unknown",
            failure_kind="",
            tests_run=[],
            tests_added=[],
            root_cause=str(evidence) or "",
            fix_summary="",
            code_evidence=[],
            test_commit_sha=None,
            commit_sha=None,
            notes=notes,
            log_path=str(log_file.relative_to(ROOT)),
        )

    allowed_patterns = patterns

    branch_name = f"phase4-pr-{pr_number}-{int(time.time())}"
    worktree_path = tmp_root / f"pr-{pr_number}"

    with WORKTREE_LOCK:
        if worktree_path.exists():
            log_line(log_file, f"Removing stale worktree path: {worktree_path}")
            run_cmd(["git", "worktree", "remove", "--force", str(worktree_path)],
                    cwd=ROOT, log_file=log_file)
        add_result = run_cmd(
            ["git", "worktree", "add", str(worktree_path), "-b", branch_name],
            cwd=ROOT,
            log_file=log_file,
        )
        if add_result.returncode != 0:
            notes.append("Failed to create worktree; manual intervention required.")
            return Phase4Result(
                pr_number=pr_number,
                title=title,
                group=group,
                confidence=confidence,
                evidence=evidence,
                status="needs_manual",
                proved_by_failure=False,
                repro_status="unknown",
                failure_kind="",
                tests_run=[],
                tests_added=[],
                root_cause=str(evidence) or "",
                fix_summary="",
                code_evidence=[],
                test_commit_sha=None,
                commit_sha=None,
                notes=notes,
                log_path=str(log_file.relative_to(ROOT)),
            )

    copy_ai_config(ROOT, worktree_path)

    # All worktrees share one target dir for incremental compilation.
    shared_target = DEFAULT_SHARED_TARGET
    shared_target.mkdir(parents=True, exist_ok=True)
    cargo_config_dir = worktree_path / ".cargo"
    cargo_config_dir.mkdir(parents=True, exist_ok=True)
    cargo_config_file = cargo_config_dir / "config.toml"
    if not cargo_config_file.exists():
        cargo_config_file.write_text(
            f'[build]\ntarget-dir = "{shared_target}"\n', encoding="utf-8"
        )

    proved_by_failure = False
    status = "needs_manual"
    repro_status = "unknown"
    failure_kind = ""
    tests_added: list[TestSpec] = []
    test_records: list[dict] = []
    root_cause = str(hypothesis or evidence) or ""
    fix_summary = ""
    code_evidence: list[str] = []
    test_commit_sha: Optional[str] = None

    if not use_codex:
        notes.append("Codex disabled; cannot add tests automatically.")
    else:
        add_prompt = build_codex_add_tests_prompt(pr, allowed_patterns)
        log_line(log_file, "Invoking codex to add tests")
        log_progress(pr_number, "codex: writing tests")
        add_ok = run_codex(worktree_path, add_prompt, log_file)
        if not add_ok:
            notes.append("Codex failed to add tests.")
        else:
            disallowed = enforce_allowed_changes(worktree_path, allowed_patterns, log_file)
            if disallowed:
                run_cmd(["git", "restore", "--staged", "--worktree", "--"] + disallowed,
                        cwd=worktree_path, log_file=log_file)
                notes.append("Codex touched files outside group file set; manual fix required.")
            else:
                tests_added = collect_new_tests(worktree_path, allowed_patterns, log_file)

    def update_repro(outcome: RunOutcome) -> None:
        nonlocal repro_status, failure_kind, proved_by_failure
        failure_kind = outcome.kind
        if outcome.ok:
            repro_status = "no_repro"
            return
        if outcome.kind == "test_fail":
            repro_status = "reproduced"
            proved_by_failure = True
            return
        if outcome.kind in {"compile_error", "timeout"}:
            repro_status = "infra_fail"
            return
        repro_status = "unknown"

    last_test_failure = ""
    if tests_added:
        for test_iter in range(MAX_TEST_ITER):
            outcome = run_tests(worktree_path, tests_added, log_file)
            test_records = outcome.records
            update_repro(outcome)
            if outcome.ok:
                notes.append("New tests passed; bug not reproduced.")
                status = "needs_manual"
                break
            if outcome.kind == "test_fail":
                proved_by_failure = True
                last_test_failure = outcome.failure_output
                break
            # compile_error or timeout — ask codex to fix, then retry
            log_line(log_file, f"Test iter {test_iter+1}/{MAX_TEST_ITER}: {outcome.kind}, invoking codex to fix")
            fix_prompt = build_codex_fix_prompt(pr, allowed_patterns, outcome.failure_output)
            fix_ok = run_codex(worktree_path, fix_prompt, log_file)
            if not fix_ok:
                notes.append(f"Codex failed to fix {outcome.kind} on iter {test_iter+1}.")
                break
            # Re-detect tests in case codex renamed/moved them.
            tests_added = collect_new_tests(worktree_path, allowed_patterns, log_file)
            if not tests_added:
                notes.append("No tests found after codex fix; giving up.")
                break
        else:
            notes.append(f"Exhausted {MAX_TEST_ITER} test iterations without success.")
    else:
        repro_status = "no_tests"

    if proved_by_failure:
        staged = stage_allowed_changes(worktree_path, allowed_patterns, log_file)
        if not staged:
            notes.append("No staged changes after tests; cannot commit test reproduction.")
            status = "needs_manual"
        else:
            test_commit_message = f"phase4: add tests for PR {pr_number} {title}".strip()
            run_cmd(["git", "commit", "-m", test_commit_message], cwd=worktree_path, log_file=log_file)
            sha_result = subprocess.run(
                ["git", "rev-parse", "HEAD"],
                cwd=worktree_path,
                text=True,
                capture_output=True,
                check=False,
            )
            test_commit_sha = (sha_result.stdout or "").strip() or None
            if not test_commit_sha:
                notes.append("Failed to record test commit SHA.")

    commit_sha: Optional[str] = None
    if proved_by_failure and test_commit_sha:
        fix_prompt = build_codex_fix_prompt(pr, allowed_patterns, last_test_failure)
        log_line(log_file, "Invoking codex to fix bug")
        log_progress(pr_number, "codex: fixing bug")
        fix_ok = run_codex(worktree_path, fix_prompt, log_file)
        if not fix_ok:
            notes.append("Codex failed to fix bug.")
            status = "needs_manual"
        else:
            # Verify codex didn't delete the tests (check source files directly, not git diff).
            original_names = {t.test for t in tests_added}
            surviving_names = verify_tests_in_source(worktree_path, tests_added)
            if not original_names.issubset(surviving_names):
                removed = original_names - surviving_names
                notes.append(f"Codex removed/renamed test(s) during fix: {removed}; rejecting fix.")
                status = "needs_manual"
            else:
                outcome = run_tests(worktree_path, tests_added, log_file)
                test_records = outcome.records
                if outcome.ok:
                    status = "fixed"
                else:
                    notes.append(f"Tests still failing after fix: {outcome.kind}")
                    status = "needs_manual"

    if status == "fixed":
        # Run make format + make clippy before committing.
        # If clippy fails, ask codex to fix and retry once.
        fmt_result = run_cmd(["make", "format"], cwd=worktree_path, log_file=log_file, timeout=120)
        if fmt_result.returncode != 0:
            notes.append("make format failed; needs manual fix.")
            status = "needs_manual"
        else:
            for clippy_attempt in range(2):
                clippy_result = run_cmd(["make", "clippy"], cwd=worktree_path, log_file=log_file, timeout=600)
                if clippy_result.returncode == 0:
                    break
                if clippy_attempt == 0:
                    # First failure: ask codex to fix clippy errors, then retry.
                    clippy_errors = (clippy_result.stderr or "")[-3000:]
                    clippy_fix_prompt = _build_clippy_fix_prompt(allowed_patterns, clippy_errors)
                    log_line(log_file, "make clippy failed; invoking codex to fix clippy errors")
                    log_progress(pr_number, "codex: fixing clippy")
                    run_codex(worktree_path, clippy_fix_prompt, log_file)
                    run_cmd(["make", "format"], cwd=worktree_path, log_file=log_file, timeout=120)
                else:
                    notes.append("make clippy failed after codex retry; needs manual fix.")
                    status = "needs_manual"

    if status == "fixed":
        staged = stage_allowed_changes(worktree_path, allowed_patterns, log_file)
        if not staged:
            notes.append("No staged changes after fix; nothing to commit.")
            status = "needs_manual"
        else:
            code_evidence = summarize_code_evidence(worktree_path, allowed_patterns)
            commit_message = f"phase4: fix PR {pr_number} {title}".strip()
            run_cmd(["git", "commit", "-m", commit_message], cwd=worktree_path, log_file=log_file)
            sha_result = subprocess.run(
                ["git", "rev-parse", "HEAD"],
                cwd=worktree_path,
                text=True,
                capture_output=True,
                check=False,
            )
            commit_sha = (sha_result.stdout or "").strip() or None
            fix_summary = commit_message
            if commit_sha and cherry_pick:
                with CHERRY_PICK_LOCK:
                    cherry_tests = run_cmd(["git", "cherry-pick", test_commit_sha], cwd=ROOT, log_file=log_file)
                    if cherry_tests.returncode != 0:
                        run_cmd(["git", "cherry-pick", "--abort"], cwd=ROOT, log_file=log_file)
                        notes.append("Cherry-pick failed for test commit; manual resolution required.")
                        status = "needs_manual"
                    else:
                        cherry_fix = run_cmd(["git", "cherry-pick", commit_sha], cwd=ROOT, log_file=log_file)
                        if cherry_fix.returncode != 0:
                            run_cmd(["git", "cherry-pick", "--abort"], cwd=ROOT, log_file=log_file)
                            notes.append("Cherry-pick failed for fix commit; manual resolution required.")
                            status = "needs_manual"

    issue_url: Optional[str] = None
    pr_url: Optional[str] = None
    if status == "fixed" and commit_sha:
        log_progress(pr_number, "creating issue + PR")
        issue_title = f"[bug] {title}"
        issue_url = create_issue(
            worktree_path, issue_title, str(evidence), root_cause,
            [{"test": t.test, "kind": t.kind} for t in tests_added], log_file,
        )
        pr_title = f"fix: {title}"
        pr_url = create_pr(
            worktree_path, branch_name, pr_title, str(evidence),
            issue_url, [{"test": t.test, "kind": t.kind} for t in tests_added], log_file,
        )
        if pr_url:
            notes.append(f"PR created: {pr_url}")
        else:
            notes.append("Failed to create PR; manual push required.")

    if status == "fixed" and not keep_worktrees:
        # Success: clean up worktree.
        with WORKTREE_LOCK:
            run_cmd(["git", "worktree", "remove", "--force", str(worktree_path)],
                    cwd=ROOT, log_file=log_file)
            run_cmd(["git", "branch", "-D", branch_name], cwd=ROOT, log_file=log_file)
    elif status != "fixed":
        # Failed: keep worktree for manual inspection.
        log_line(log_file, f"Keeping worktree for manual inspection: {worktree_path}")

    tests_added_records = [
        {
            "pkg": t.pkg,
            "test": t.test,
            "kind": t.kind,
            "test_bin": t.test_bin,
            "path": t.path,
        }
        for t in tests_added
    ]

    result = Phase4Result(
        pr_number=pr_number,
        title=title,
        group=group,
        confidence=confidence,
        evidence=evidence,
        status=status,
        proved_by_failure=proved_by_failure,
        repro_status=repro_status,
        failure_kind=failure_kind,
        tests_run=test_records,
        tests_added=tests_added_records,
        root_cause=root_cause,
        fix_summary=fix_summary,
        code_evidence=code_evidence,
        test_commit_sha=test_commit_sha,
        commit_sha=commit_sha,
        notes=notes,
        log_path=str(log_file.relative_to(ROOT)),
        issue_url=issue_url,
        pr_url=pr_url,
    )

    cache_obj = {
        "pr_number": pr_number,
        "input_hash": record_hash,
        "title": title,
        "group": group,
        "confidence": confidence,
        "evidence": evidence,
        "status": status,
        "proved_by_failure": proved_by_failure,
        "repro_status": repro_status,
        "failure_kind": failure_kind,
        "tests_run": test_records,
        "tests_added": tests_added_records,
        "root_cause": root_cause,
        "fix_summary": fix_summary,
        "code_evidence": code_evidence,
        "test_commit_sha": test_commit_sha,
        "commit_sha": commit_sha,
        "notes": notes,
        "log": result.log_path,
        "issue_url": issue_url,
        "pr_url": pr_url,
        "created": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    append_cache(cache_path, cache_obj)
    cache[cache_key] = cache_obj

    log_progress(pr_number, f"done → status={status} repro={repro_status}")
    return result


def write_jsonl(path: Path, results: list[Phase4Result]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        for result in results:
            record = {
                "pr_number": result.pr_number,
                "title": result.title,
                "group": result.group,
                "evidence": result.evidence,
                "confidence": result.confidence,
                "status": result.status,
                "proved_by_failure": result.proved_by_failure,
                "repro_status": result.repro_status,
                "failure_kind": result.failure_kind,
                "tests_run": result.tests_run,
                "tests_added": result.tests_added,
                "root_cause": result.root_cause,
                "fix_summary": result.fix_summary,
                "code_evidence": result.code_evidence,
                "test_commit_sha": result.test_commit_sha,
                "commit_sha": result.commit_sha,
                "notes": result.notes,
                "log": result.log_path,
                "issue_url": result.issue_url,
                "pr_url": result.pr_url,
            }
            handle.write(json.dumps(record, ensure_ascii=True) + "\n")


def write_report(path: Path, input_path: Path, results: list[Phase4Result]) -> None:
    total = len(results)
    fixed = sum(1 for r in results if r.status == "fixed")
    manual = sum(1 for r in results if r.status == "needs_manual")
    reproduced = sum(1 for r in results if r.repro_status == "reproduced")
    no_repro = sum(1 for r in results if r.repro_status == "no_repro")
    infra_fail = sum(1 for r in results if r.repro_status == "infra_fail")
    no_tests = sum(1 for r in results if r.repro_status == "no_tests")

    lines = [
        "# Phase4 Report",
        f"Generated: {time.strftime('%Y-%m-%d %H:%M:%S')}",
        f"Input: {input_path}",
        "",
        "Summary",
        f"- total: {total}",
        f"- fixed: {fixed}",
        f"- needs_manual: {manual}",
        f"- reproduced: {reproduced}",
        f"- no_repro: {no_repro}",
        f"- infra_fail: {infra_fail}",
        f"- no_tests: {no_tests}",
        "",
        "Summary List",
    ]
    for result in results:
        evid = (result.root_cause or "")
        evid_short = (evid[:120] + "...") if len(evid) > 120 else evid
        lines.append(
            f"- PR {result.pr_number} [{result.group}] status={result.status} "
            f"repro_status={result.repro_status} proved_by_failure={result.proved_by_failure} "
            f"root_cause={evid_short}"
        )

    lines.append("")
    lines.append("Details")

    for result in results:
        section: list[str] = []
        section.append(f"PR {result.pr_number}: {result.title}")
        section.append(f"Status: {result.status}")
        section.append(f"Repro status: {result.repro_status} (failure_kind={result.failure_kind})")
        section.append(f"Proved by failure: {result.proved_by_failure}")
        if result.test_commit_sha:
            section.append(f"Test commit: {result.test_commit_sha}")
        if result.commit_sha:
            section.append(f"Commit: {result.commit_sha}")
        if result.issue_url:
            section.append(f"Issue: {result.issue_url}")
        if result.pr_url:
            section.append(f"PR: {result.pr_url}")
        if result.root_cause:
            section.append("Root cause:")
            for line in wrap_lines(result.root_cause, REPORT_EVIDENCE_WIDTH, 3):
                section.append(f"- {line}")
        if result.fix_summary:
            section.append(f"Fix summary: {result.fix_summary}")
        if result.tests_added:
            section.append("Tests added:")
            for test in result.tests_added:
                test_path = test.get("path") or ""
                test_name = test.get("test") or ""
                section.append(f"- {test_path}::{test_name}")
        if result.code_evidence:
            section.append("Code evidence:")
            for item in result.code_evidence:
                section.append(f"- {item}")
        if result.notes:
            section.append("Notes:")
            for note in wrap_lines("; ".join(result.notes), REPORT_EVIDENCE_WIDTH, 3):
                section.append(f"- {note}")
        if len(section) > REPORT_MAX_LINES_PER_PR:
            section = section[:REPORT_MAX_LINES_PER_PR]
        lines.extend(section)

    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def write_needs_manual(path: Path, results: list[Phase4Result]) -> None:
    lines = ["# Phase4 Needs Manual"]
    for result in results:
        if result.status != "needs_manual":
            continue
        note = "; ".join(result.notes) if result.notes else "manual action required"
        lines.append(f"- PR {result.pr_number}: {note}")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run Phase4 agent workflow")
    parser.add_argument("--input", help="Optional input JSONL path")
    parser.add_argument("--tmp-root", default=str(DEFAULT_TMP_ROOT), help="Temporary worktree root")
    parser.add_argument("--concurrency", type=int, default=1)
    parser.add_argument("--no-codex", action="store_true", help="Disable codex execution")
    parser.add_argument("--allow-unconfirmed", action="store_true", help="Allow unconfirmed suspects into Phase4")
    parser.add_argument("--keep-worktrees", action="store_true", help="Keep temp worktrees")
    parser.add_argument("--cherry-pick", action="store_true", help="Cherry-pick fixes to main worktree (off by default)")
    parser.add_argument("--rebuild", action="store_true", help="Ignore cache and rebuild")
    parser.add_argument("--test", nargs="?", const=2, type=int, help="process N PRs (default 2)")
    parser.add_argument("--mark-done", type=int, metavar="PR_NUMBER",
                        help="Mark a PR as already fixed (skip in future runs)")
    parser.add_argument("--pr", help="External PR URL/number for --mark-done")
    return parser.parse_args()


def _handle_mark_done(args) -> int:
    """Mark a source PR as already fixed so phase4 skips it."""
    pr_number = args.mark_done
    cache_path = AGENT_DIR / "phase4_cache.jsonl"
    input_path = choose_input_path(args.input)
    items = load_jsonl(input_path)
    pr_record = next((r for r in items if int(r.get("pr_number", 0)) == pr_number), None)
    input_hash = hash_record(pr_record) if pr_record else "manual"
    ext_pr = args.pr or ""
    cache_obj = {
        "pr_number": pr_number,
        "input_hash": input_hash,
        "title": (pr_record or {}).get("title", ""),
        "group": extract_group(pr_record or {}),
        "status": "fixed",
        "proved_by_failure": True,
        "repro_status": "reproduced",
        "notes": [f"Manually marked done. External PR: {ext_pr}" if ext_pr else "Manually marked done."],
        "pr_url": ext_pr,
        "created": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    append_cache(cache_path, cache_obj)
    print(f"Marked PR {pr_number} as done in cache (ext PR: {ext_pr or 'none'})")
    return 0


def main() -> int:
    args = parse_args()

    if args.mark_done:
        return _handle_mark_done(args)

    input_path = choose_input_path(args.input)
    group_map = load_group_map()

    items = load_jsonl(input_path)
    if not items:
        print(f"No entries found in {input_path}")
        return 1

    if args.test:
        items = items[: args.test]

    if not args.allow_unconfirmed:
        items, skipped = filter_confirmed_suspects(items)
        if skipped:
            print(f"Filtered out {skipped} PRs without confirmed suspects")

    if not items:
        print("No entries left after filtering")
        return 1

    tmp_root = Path(args.tmp_root)
    tmp_root.mkdir(parents=True, exist_ok=True)
    LOG_DIR.mkdir(parents=True, exist_ok=True)

    concurrency = max(1, min(args.concurrency, 5))
    use_codex = not args.no_codex

    cache_path = AGENT_DIR / "phase4_cache.jsonl"
    cache = {} if args.rebuild else load_cache(cache_path)

    results: list[Phase4Result] = []
    with ThreadPoolExecutor(max_workers=concurrency) as executor:
        futures = [
            executor.submit(
                process_pr,
                pr,
                group_map,
                tmp_root,
                use_codex,
                args.keep_worktrees,
                args.cherry_pick,
                cache,
                cache_path,
                args.rebuild,
            )
            for pr in items
        ]
        for future in futures:
            result = future.result()
            results.append(result)

    results.sort(key=lambda r: r.pr_number)

    write_jsonl(AGENT_DIR / "phase4.jsonl", results)
    write_report(AGENT_DIR / "phase4_report.md", input_path, results)
    write_needs_manual(AGENT_DIR / "phase4_needs_manual.md", results)

    return 0


if __name__ == "__main__":
    sys.exit(main())
