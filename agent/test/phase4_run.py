#!/usr/bin/env python3
"""Phase4: write tests + fix bugs in worktrees (reads Phase3 output)."""
from __future__ import annotations

import argparse
import hashlib
import json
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
CODEX_TIMEOUT_SEC = 180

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
    tests_run: list[dict]
    tests_added: list[dict]
    root_cause: str
    fix_summary: str
    code_evidence: list[str]
    test_commit_sha: Optional[str]
    commit_sha: Optional[str]
    notes: list[str]
    log_path: str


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


def log_line(log_file: Path, message: str) -> None:
    timestamp = time.strftime("%Y-%m-%d %H:%M:%S")
    log_file.parent.mkdir(parents=True, exist_ok=True)
    with log_file.open("a", encoding="utf-8") as handle:
        handle.write(f"[{timestamp}] {message}\n")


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
        stdout = exc.stdout or ""
        stderr = exc.stderr or ""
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
        return False
    except Exception as exc:
        log_line(log_file, f"codex invocation failed: {exc}")
        return False
    if completed.stdout:
        log_line(log_file, completed.stdout.rstrip())
    if completed.stderr:
        log_line(log_file, completed.stderr.rstrip())
    if completed.returncode != 0:
        log_line(log_file, f"codex returned non-zero: {completed.returncode}")
    return completed.returncode == 0


def choose_input_path(explicit_path: Optional[str]) -> Path:
    if explicit_path:
        return Path(explicit_path)
    phase3 = AGENT_DIR / "phase3.jsonl"
    if phase3.exists():
        return phase3
    raise FileNotFoundError("Missing agent/test/phase3.jsonl (Phase4 requires Phase3 output)")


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


def detect_added_tests(repo: Path, rel_path: str) -> list[str]:
    result = subprocess.run(
        ["git", "diff", "-U0", "--", rel_path],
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


def changed_files(repo: Path) -> list[str]:
    result = subprocess.run(
        ["git", "diff", "--name-only"],
        cwd=repo,
        text=True,
        capture_output=True,
        check=False,
    )
    files = [line.strip() for line in (result.stdout or "").splitlines() if line.strip()]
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
        if path.startswith(".codex/") or path.startswith(".claude/"):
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
        if path.startswith(".codex/") or path.startswith(".claude/"):
            continue
        if path in {".codex", ".claude", "CLAUDE.md", "AGENTS.md"}:
            continue
        if not (path_allowed(path, allowed_patterns) or path.startswith("tests/cloud_engine_failpoints/")):
            disallowed.append(path)
    if disallowed:
        log_line(log_file, f"Disallowed changes detected: {', '.join(disallowed)}")
    return disallowed


def run_tests(repo: Path, tests: list[TestSpec], log_file: Path) -> RunOutcome:
    test_records: list[dict] = []
    for spec in tests:
        compile_cmd = ["./scripts/test"] + spec.as_cmd_args() + ["--no-run"]
        compile_result = run_cmd(compile_cmd, cwd=repo, log_file=log_file)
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
            return RunOutcome(ok=False, kind="compile_error", records=test_records)

        run_cmd_line = ["./scripts/test"] + spec.as_cmd_args()
        run_result = run_cmd(run_cmd_line, cwd=repo, log_file=log_file, timeout=10)
        record["run_rc"] = run_result.returncode
        record["timeout"] = run_result.timeout
        if run_result.timeout:
            return RunOutcome(ok=False, kind="timeout", records=test_records)
        if run_result.returncode != 0:
            return RunOutcome(ok=False, kind="test_fail", records=test_records)
    return RunOutcome(ok=True, kind="pass", records=test_records)


def build_codex_add_tests_prompt(pr: dict[str, Any], allowed_patterns: list[str]) -> str:
    suspects = pr.get("suspects") or []
    suspects_text = "\n".join(
        f"- {s.get('path','')}::{s.get('function','')}: {s.get('reason','')}".strip(": ")
        for s in suspects
    ) or "- (none)"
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
        - Tests must run <= 10s (runtime only; compile time excluded).

        Test location rules:
        - Unit tests may be added inside existing engine source files.
        - Integration/failpoint tests must live under tests/cloud_engine_failpoints/cases.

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


def failure_excerpt(log_file: Path) -> str:
    try:
        content = log_file.read_text(encoding="utf-8")
    except OSError:
        return ""
    lines = content.splitlines()
    excerpt = "\n".join(lines[-30:])
    return excerpt or "(no output)"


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

    proved_by_failure = False
    status = "needs_manual"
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

    if tests_added:
        outcome = run_tests(worktree_path, tests_added, log_file)
        test_records = outcome.records
        if outcome.ok:
            notes.append("New tests passed; bug not reproduced.")
            status = "needs_manual"
        elif outcome.kind == "compile_error":
            fix_prompt = build_codex_fix_prompt(pr, allowed_patterns, failure_excerpt(log_file))
            log_line(log_file, "Invoking codex to fix compile error")
            fix_ok = run_codex(worktree_path, fix_prompt, log_file)
            if fix_ok:
                outcome = run_tests(worktree_path, tests_added, log_file)
                test_records = outcome.records
                if outcome.ok:
                    notes.append("Tests passed after compile fix; bug not reproduced.")
                    status = "needs_manual"
                elif outcome.kind == "test_fail":
                    proved_by_failure = True
                else:
                    notes.append(f"Tests still failing: {outcome.kind}")
            else:
                notes.append("Codex failed to fix compile error.")
        elif outcome.kind == "timeout":
            fix_prompt = build_codex_fix_prompt(pr, allowed_patterns, failure_excerpt(log_file))
            log_line(log_file, "Invoking codex to fix timeout")
            fix_ok = run_codex(worktree_path, fix_prompt, log_file)
            if fix_ok:
                outcome = run_tests(worktree_path, tests_added, log_file)
                test_records = outcome.records
                if outcome.ok:
                    notes.append("Tests passed after timeout fix; bug not reproduced.")
                    status = "needs_manual"
                elif outcome.kind == "test_fail":
                    proved_by_failure = True
                else:
                    notes.append(f"Tests still failing: {outcome.kind}")
            else:
                notes.append("Codex failed to fix timeout.")
        elif outcome.kind == "test_fail":
            proved_by_failure = True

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
        fix_prompt = build_codex_fix_prompt(pr, allowed_patterns, failure_excerpt(log_file))
        log_line(log_file, "Invoking codex to fix bug")
        fix_ok = run_codex(worktree_path, fix_prompt, log_file)
        if not fix_ok:
            notes.append("Codex failed to fix bug.")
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
            if commit_sha:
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

    if not keep_worktrees:
        with WORKTREE_LOCK:
            run_cmd(["git", "worktree", "remove", "--force", str(worktree_path)],
                    cwd=ROOT, log_file=log_file)
            run_cmd(["git", "branch", "-D", branch_name], cwd=ROOT, log_file=log_file)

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
        tests_run=test_records,
        tests_added=tests_added_records,
        root_cause=root_cause,
        fix_summary=fix_summary,
        code_evidence=code_evidence,
        test_commit_sha=test_commit_sha,
        commit_sha=commit_sha,
        notes=notes,
        log_path=str(log_file.relative_to(ROOT)),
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
        "tests_run": test_records,
        "tests_added": tests_added_records,
        "root_cause": root_cause,
        "fix_summary": fix_summary,
        "code_evidence": code_evidence,
        "test_commit_sha": test_commit_sha,
        "commit_sha": commit_sha,
        "notes": notes,
        "log": result.log_path,
        "created": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    append_cache(cache_path, cache_obj)
    cache[cache_key] = cache_obj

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
                "tests_run": result.tests_run,
                "tests_added": result.tests_added,
                "root_cause": result.root_cause,
                "fix_summary": result.fix_summary,
                "code_evidence": result.code_evidence,
                "test_commit_sha": result.test_commit_sha,
                "commit_sha": result.commit_sha,
                "notes": result.notes,
                "log": result.log_path,
            }
            handle.write(json.dumps(record, ensure_ascii=True) + "\n")


def write_report(path: Path, input_path: Path, results: list[Phase4Result]) -> None:
    total = len(results)
    fixed = sum(1 for r in results if r.status == "fixed")
    manual = sum(1 for r in results if r.status == "needs_manual")

    lines = [
        "# Phase4 Report",
        f"Generated: {time.strftime('%Y-%m-%d %H:%M:%S')}",
        f"Input: {input_path}",
        "",
        "Summary",
        f"- total: {total}",
        f"- fixed: {fixed}",
        f"- needs_manual: {manual}",
        "",
        "Summary List",
    ]
    for result in results:
        evid = (result.root_cause or "")
        evid_short = (evid[:120] + "...") if len(evid) > 120 else evid
        lines.append(
            f"- PR {result.pr_number} [{result.group}] status={result.status} proved_by_failure={result.proved_by_failure} root_cause={evid_short}"
        )

    lines.append("")
    lines.append("Details")

    for result in results:
        section: list[str] = []
        section.append(f"PR {result.pr_number}: {result.title}")
        section.append(f"Status: {result.status}")
        section.append(f"Proved by failure: {result.proved_by_failure}")
        if result.test_commit_sha:
            section.append(f"Test commit: {result.test_commit_sha}")
        if result.commit_sha:
            section.append(f"Commit: {result.commit_sha}")
        if result.root_cause:
            section.append("Root cause:")
            for line in wrap_lines(result.root_cause, REPORT_EVIDENCE_WIDTH, 3):
                section.append(f"- {line}")
        if result.fix_summary:
            section.append(f"Fix summary: {result.fix_summary}")
        if result.tests_added:
            section.append("Tests added:")
            for test in result.tests_added:
                path = test.get("path") or ""
                name = test.get("test") or ""
                section.append(f"- {path}::{name}")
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
    parser.add_argument("--concurrency", type=int, default=5)
    parser.add_argument("--no-codex", action="store_true", help="Disable codex execution")
    parser.add_argument("--keep-worktrees", action="store_true", help="Keep temp worktrees")
    parser.add_argument("--rebuild", action="store_true", help="Ignore cache and rebuild")
    parser.add_argument("--test", nargs="?", const=2, type=int, help="process N PRs (default 2)")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    input_path = choose_input_path(args.input)
    group_map = load_group_map()

    items = load_jsonl(input_path)
    if not items:
        print(f"No entries found in {input_path}")
        return 1

    if args.test:
        items = items[: args.test]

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
                cache,
                cache_path,
                args.rebuild,
            )
            for pr in items
        ]
        for future in futures:
            results.append(future.result())

    results.sort(key=lambda r: r.pr_number)

    write_jsonl(AGENT_DIR / "phase4.jsonl", results)
    write_report(AGENT_DIR / "phase4_report.md", input_path, results)
    write_needs_manual(AGENT_DIR / "phase4_needs_manual.md", results)

    return 0


if __name__ == "__main__":
    sys.exit(main())
