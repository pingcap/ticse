#!/usr/bin/env python3
from __future__ import annotations

import argparse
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
from typing import Any, Iterable, Optional

ROOT = Path(__file__).resolve().parents[2]
AGENT_DIR = ROOT / "agent" / "test"
LOG_DIR = AGENT_DIR / "phase3_logs"
DEFAULT_TMP_ROOT = Path.home() / "dev" / "cloud-storage-engine-worktrees" / "phase3-tmp"

GROUPS_PATH = AGENT_DIR / "phase3_groups.json"
TESTS_PATH = AGENT_DIR / "phase3_tests.json"

AI_CONFIG_ITEMS = [".codex", "CLAUDE.md", "AGENTS.md"]

WORKTREE_LOCK = threading.Lock()
CHERRY_PICK_LOCK = threading.Lock()


@dataclass
class TestSpec:
    pkg: str
    test: str
    kind: str = "unit"

    def as_cmd_args(self) -> list[str]:
        args = ["-p", self.pkg]
        if self.test:
            args.append(self.test)
        return args


@dataclass
class Phase3Result:
    pr_number: int
    title: str
    group: str
    verdict: str
    confidence: Any
    evidence: Any
    status: str
    proved_by_failure: bool
    tests_run: list[dict]
    commit_sha: Optional[str]
    notes: list[str]
    log_path: str


@dataclass
class CommandResult:
    returncode: int
    stdout: str
    stderr: str
    timeout: bool = False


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


def choose_input_path(explicit_path: Optional[str]) -> Path:
    if explicit_path:
        return Path(explicit_path)
    phase2 = AGENT_DIR / "phase2.jsonl"
    if phase2.exists():
        return phase2
    phase1 = AGENT_DIR / "phase1_pr_details.jsonl"
    if phase1.exists():
        return phase1
    raise FileNotFoundError("Missing agent/test/phase2.jsonl and agent/test/phase1_pr_details.jsonl")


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


def load_group_map(path: Path) -> dict[str, list[str]]:
    if not path.exists():
        return {}
    data = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(data, dict) and "groups" in data:
        data = data["groups"]
    if not isinstance(data, dict):
        raise ValueError("phase3_groups.json must be a JSON object mapping group -> list of globs")
    result: dict[str, list[str]] = {}
    for key, value in data.items():
        if isinstance(value, list):
            result[str(key)] = [str(item) for item in value]
    return result


def normalize_tests(raw: Any) -> list[TestSpec]:
    specs: list[TestSpec] = []
    if raw is None:
        return specs
    if isinstance(raw, dict):
        for kind, entries in raw.items():
            if not isinstance(entries, list):
                continue
            for entry in entries:
                if not isinstance(entry, dict):
                    continue
                pkg = str(entry.get("pkg", "")).strip()
                test = str(entry.get("test", "")).strip()
                if pkg:
                    specs.append(TestSpec(pkg=pkg, test=test, kind=str(kind)))
        return specs
    if isinstance(raw, list):
        for entry in raw:
            if not isinstance(entry, dict):
                continue
            pkg = str(entry.get("pkg", "")).strip()
            test = str(entry.get("test", "")).strip()
            kind = str(entry.get("kind", "unit"))
            if pkg:
                specs.append(TestSpec(pkg=pkg, test=test, kind=kind))
    return specs


def load_test_config(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError("phase3_tests.json must be a JSON object")
    return data


def guess_root_package_name() -> str:
    cargo = ROOT / "Cargo.toml"
    if not cargo.exists():
        return "tikv"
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
    return "tikv"


ROOT_PACKAGE = guess_root_package_name()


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
    return ROOT_PACKAGE


TEST_RE = re.compile(
    r"(?m)^\s*#\s*\[\s*(?:tokio::test|test)[^\]]*\]\s*\n\s*fn\s+([A-Za-z0-9_]+)")


def infer_tests_from_files(allowed_files: Iterable[Path]) -> list[TestSpec]:
    seen: set[tuple[str, str]] = set()
    specs: list[TestSpec] = []
    for path in allowed_files:
        if not path.is_file() or path.suffix != ".rs":
            continue
        try:
            content = path.read_text(encoding="utf-8")
        except OSError:
            continue
        matches = TEST_RE.findall(content)
        if not matches:
            continue
        crate = find_crate_for_file(path)
        kind = "failpoint" if "failpoint" in path.as_posix() else "unit"
        for test_name in matches:
            key = (crate, test_name)
            if key in seen:
                continue
            seen.add(key)
            specs.append(TestSpec(pkg=crate, test=test_name, kind=kind))
    return specs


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
    if group in {"/", "."}:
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


def collect_allowed_files(patterns: list[str]) -> list[Path]:
    files: list[Path] = []
    for pattern in patterns:
        for path in ROOT.glob(pattern):
            if path.is_file():
                files.append(path)
    return files


def derive_test_kinds(pr: dict[str, Any]) -> list[str]:
    title = str(pr.get("title", "")).lower()
    verdict = str(pr.get("verdict", "")).lower()
    evidence = str(pr.get("evidence", "")).lower()
    kinds = {"unit"}
    if "integration" in title or "integration" in verdict or "integration" in evidence:
        kinds.add("integration")
    if "failpoint" in title or "failpoint" in verdict or "failpoint" in evidence:
        kinds.add("failpoint")
    if "crash" in title or "panic" in title or "recovery" in title:
        kinds.add("failpoint")
    return sorted(kinds)


def tests_for_pr(pr: dict[str, Any], group: str, test_config: dict[str, Any], allowed_patterns: list[str]) -> list[TestSpec]:
    if "tests" in pr:
        return normalize_tests(pr.get("tests"))
    if "pkg" in pr and "test" in pr:
        return normalize_tests([
            {"pkg": pr.get("pkg"), "test": pr.get("test"), "kind": pr.get("kind", "unit")}
        ])
    group_tests = {}
    default_tests = {}
    if test_config:
        group_tests = test_config.get("groups", {})
        default_tests = test_config.get("default", {})
    if group and group_tests and group in group_tests:
        tests = normalize_tests(group_tests[group])
        if tests:
            return tests
    if default_tests:
        tests = normalize_tests(default_tests)
        if tests:
            return tests
    # Infer from allowed files
    allowed_files = collect_allowed_files(allowed_patterns)
    inferred = infer_tests_from_files(allowed_files)
    return inferred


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
        if path_allowed(path, allowed_patterns):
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
        if not path_allowed(path, allowed_patterns):
            disallowed.append(path)
    if disallowed:
        log_line(log_file, f"Disallowed changes detected: {', '.join(disallowed)}")
    return disallowed


def run_tests(repo: Path, tests: list[TestSpec], log_file: Path) -> tuple[bool, list[dict]]:
    test_records: list[dict] = []
    for spec in tests:
        compile_cmd = ["./scripts/test"] + spec.as_cmd_args() + ["--no-run"]
        compile_result = run_cmd(compile_cmd, cwd=repo, log_file=log_file)
        test_records.append(
            {
                "pkg": spec.pkg,
                "test": spec.test,
                "kind": spec.kind,
                "compile_rc": compile_result.returncode,
            }
        )
        if compile_result.returncode != 0:
            return False, test_records
        run_cmd_line = ["./scripts/test"] + spec.as_cmd_args()
        run_result = run_cmd(run_cmd_line, cwd=repo, log_file=log_file, timeout=10)
        test_records[-1]["run_rc"] = run_result.returncode
        test_records[-1]["timeout"] = run_result.timeout
        if run_result.returncode != 0:
            return False, test_records
    return True, test_records


def build_codex_prompt(pr: dict[str, Any], allowed_patterns: list[str], test_kinds: list[str],
                       test_plan: list[TestSpec], failure_excerpt: str) -> str:
    tests_text = "\n".join(
        f"- {spec.kind}: ./scripts/test -p {spec.pkg} {spec.test}".rstrip()
        for spec in test_plan
    ) or "- (no tests resolved; add at least one)"
    return textwrap.dedent(
        f"""
        You are Codex working on CSE Phase3 fixes.

        PR: {pr.get('pr_number')} {pr.get('title')}
        Group: {pr.get('group')}
        Verdict: {pr.get('verdict')}

        Constraints:
        - Do not fetch from GitHub or the network.
        - Only read/write files that match these globs:
        {chr(10).join(f"  - {pattern}" for pattern in allowed_patterns)}
        - Keep changes minimal and focused on the failure.
        - Add unit/integration/failpoint tests per rules. Required test kinds: {', '.join(test_kinds)}.
        - If a failpoint is necessary, add it and update tests accordingly.
        - Do not run tests; the harness will run them.

        Planned test commands:
        {tests_text}

        Failure excerpt:
        {failure_excerpt}
        """
    ).strip()


def run_codex(repo: Path, prompt: str, log_file: Path) -> bool:
    codex_path = shutil.which("codex")
    if not codex_path:
        log_line(log_file, "codex binary not found; skipping codex fix")
        return False
    cmd = [
        codex_path,
        "exec",
        "-a",
        "never",
        "-s",
        "danger-full-access",
        "--cd",
        str(repo),
        prompt,
    ]
    result = run_cmd(cmd, cwd=repo, log_file=log_file)
    return result.returncode == 0


def failure_excerpt(log_file: Path) -> str:
    try:
        content = log_file.read_text(encoding="utf-8")
    except OSError:
        return ""
    lines = content.splitlines()
    excerpt = "\n".join(lines[-30:])
    return excerpt or "(no output)"


def process_pr(
    pr: dict[str, Any],
    group_map: dict[str, list[str]],
    test_config: dict[str, Any],
    tmp_root: Path,
    use_codex: bool,
    keep_worktrees: bool,
) -> Phase3Result:
    pr_number = int(pr.get("pr_number", 0))
    title = str(pr.get("title", "")).strip()
    group = str(pr.get("group", "")).strip()
    verdict = pr.get("verdict", "")
    evidence = pr.get("evidence", "")
    confidence = pr.get("confidence", "")

    log_file = LOG_DIR / f"PR-{pr_number}.log"
    log_line(log_file, f"Starting PR {pr_number}: {title}")

    patterns = group_map.get(group) or infer_group_patterns(group)
    patterns = normalize_patterns(patterns)
    notes: list[str] = []

    if not patterns:
        notes.append("Missing group file mapping; manual intervention required.")
        return Phase3Result(
            pr_number=pr_number,
            title=title,
            group=group,
            verdict=verdict,
            confidence=confidence,
            evidence=evidence,
            status="needs_manual",
            proved_by_failure=False,
            tests_run=[],
            commit_sha=None,
            notes=notes,
            log_path=str(log_file.relative_to(ROOT)),
        )

    allowed_patterns = patterns
    tests = tests_for_pr(pr, group, test_config, allowed_patterns)
    if not tests:
        notes.append("No tests resolved; manual test plan required.")
        return Phase3Result(
            pr_number=pr_number,
            title=title,
            group=group,
            verdict=verdict,
            confidence=confidence,
            evidence=evidence,
            status="needs_manual",
            proved_by_failure=False,
            tests_run=[],
            commit_sha=None,
            notes=notes,
            log_path=str(log_file.relative_to(ROOT)),
        )

    branch_name = f"phase3-pr-{pr_number}"
    worktree_path = tmp_root / f"pr-{pr_number}"

    with WORKTREE_LOCK:
        if worktree_path.exists():
            notes.append(f"Worktree path already exists: {worktree_path}")
            return Phase3Result(
                pr_number=pr_number,
                title=title,
                group=group,
                verdict=verdict,
                confidence=confidence,
                evidence=evidence,
                status="needs_manual",
                proved_by_failure=False,
                tests_run=[],
                commit_sha=None,
                notes=notes,
                log_path=str(log_file.relative_to(ROOT)),
            )
        add_result = run_cmd(
            ["git", "worktree", "add", str(worktree_path), "-b", branch_name],
            cwd=ROOT,
            log_file=log_file,
        )
        if add_result.returncode != 0:
            notes.append("Failed to create worktree; manual intervention required.")
            return Phase3Result(
                pr_number=pr_number,
                title=title,
                group=group,
                verdict=verdict,
                confidence=confidence,
                evidence=evidence,
                status="needs_manual",
                proved_by_failure=False,
                tests_run=[],
                commit_sha=None,
                notes=notes,
                log_path=str(log_file.relative_to(ROOT)),
            )

    copy_ai_config(ROOT, worktree_path)

    proved_by_failure = False
    tests_ok, test_records = run_tests(worktree_path, tests, log_file)
    if not tests_ok:
        proved_by_failure = True

    if not tests_ok:
        if not use_codex:
            notes.append("Tests failed and codex disabled.")
            status = "needs_manual"
        else:
            test_kinds = derive_test_kinds(pr)
            prompt = build_codex_prompt(
                pr,
                allowed_patterns,
                test_kinds,
                tests,
                failure_excerpt(log_file),
            )
            log_line(log_file, "Invoking codex for fixes")
            codex_ok = run_codex(worktree_path, prompt, log_file)
            if not codex_ok:
                notes.append("Codex execution failed or returned non-zero.")
                status = "needs_manual"
            else:
                disallowed = enforce_allowed_changes(worktree_path, allowed_patterns, log_file)
                if disallowed:
                    run_cmd(["git", "restore", "--staged", "--worktree", "--"] + disallowed,
                            cwd=worktree_path, log_file=log_file)
                    notes.append("Codex touched files outside group file set; manual fix required.")
                    status = "needs_manual"
                else:
                    tests_ok, test_records = run_tests(worktree_path, tests, log_file)
                    if tests_ok:
                        status = "fixed"
                    else:
                        notes.append("Tests still failing after codex fix.")
                        status = "needs_manual"
    else:
        status = "pass"

    commit_sha: Optional[str] = None
    if status == "fixed":
        staged = stage_allowed_changes(worktree_path, allowed_patterns, log_file)
        if not staged:
            notes.append("No staged changes after fix; nothing to commit.")
            status = "needs_manual"
        else:
            commit_message = f"phase3: PR {pr_number} {title}".strip()
            run_cmd(["git", "commit", "-m", commit_message], cwd=worktree_path, log_file=log_file)
            sha_result = subprocess.run(
                ["git", "rev-parse", "HEAD"],
                cwd=worktree_path,
                text=True,
                capture_output=True,
                check=False,
            )
            commit_sha = (sha_result.stdout or "").strip() or None
            if commit_sha:
                with CHERRY_PICK_LOCK:
                    cherry = run_cmd(["git", "cherry-pick", commit_sha], cwd=ROOT, log_file=log_file)
                    if cherry.returncode != 0:
                        run_cmd(["git", "cherry-pick", "--abort"], cwd=ROOT, log_file=log_file)
                        notes.append("Cherry-pick failed; manual resolution required.")
                        status = "needs_manual"

    if not keep_worktrees:
        with WORKTREE_LOCK:
            run_cmd(["git", "worktree", "remove", "--force", str(worktree_path)],
                    cwd=ROOT, log_file=log_file)

    return Phase3Result(
        pr_number=pr_number,
        title=title,
        group=group,
        verdict=verdict,
        confidence=confidence,
        evidence=evidence,
        status=status,
        proved_by_failure=proved_by_failure,
        tests_run=test_records,
        commit_sha=commit_sha,
        notes=notes,
        log_path=str(log_file.relative_to(ROOT)),
    )


def write_jsonl(path: Path, results: list[Phase3Result]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        for result in results:
            record = {
                "pr_number": result.pr_number,
                "title": result.title,
                "group": result.group,
                "verdict": result.verdict,
                "evidence": result.evidence,
                "confidence": result.confidence,
                "status": result.status,
                "proved_by_failure": result.proved_by_failure,
                "tests_run": result.tests_run,
                "commit_sha": result.commit_sha,
                "notes": result.notes,
                "log": result.log_path,
            }
            handle.write(json.dumps(record, ensure_ascii=True) + "\n")


def write_report(path: Path, input_path: Path, results: list[Phase3Result]) -> None:
    total = len(results)
    fixed = sum(1 for r in results if r.status == "fixed")
    passed = sum(1 for r in results if r.status == "pass")
    manual = sum(1 for r in results if r.status == "needs_manual")

    lines = [
        "# Phase3 Report",
        f"Generated: {time.strftime('%Y-%m-%d %H:%M:%S')}",
        f"Input: {input_path}",
        "",
        "Summary",
        f"- total: {total}",
        f"- fixed: {fixed}",
        f"- pass: {passed}",
        f"- needs_manual: {manual}",
        "",
        "Details",
    ]
    for result in results:
        note = "; ".join(result.notes) if result.notes else ""
        commit_info = f"commit {result.commit_sha}" if result.commit_sha else ""
        detail = f"- PR {result.pr_number}: {result.status}"
        if commit_info:
            detail += f" ({commit_info})"
        if note:
            detail += f" - {note}"
        lines.append(detail)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def write_needs_manual(path: Path, results: list[Phase3Result]) -> None:
    lines = ["# Phase3 Needs Manual"]
    for result in results:
        if result.status != "needs_manual":
            continue
        note = "; ".join(result.notes) if result.notes else ""
        lines.append(f"- PR {result.pr_number}: {note or 'manual action required'}")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run Phase3 agent workflow")
    parser.add_argument("--input", help="Optional input JSONL path")
    parser.add_argument("--tmp-root", default=str(DEFAULT_TMP_ROOT), help="Temporary worktree root")
    parser.add_argument("--concurrency", type=int, default=5)
    parser.add_argument("--no-codex", action="store_true", help="Disable codex execution")
    parser.add_argument("--keep-worktrees", action="store_true", help="Keep temp worktrees")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    input_path = choose_input_path(args.input)
    group_map = load_group_map(GROUPS_PATH)
    test_config = load_test_config(TESTS_PATH)

    items = load_jsonl(input_path)
    if not items:
        print(f"No entries found in {input_path}")
        return 1

    tmp_root = Path(args.tmp_root)
    tmp_root.mkdir(parents=True, exist_ok=True)
    LOG_DIR.mkdir(parents=True, exist_ok=True)

    concurrency = max(1, min(args.concurrency, 5))
    use_codex = not args.no_codex

    results: list[Phase3Result] = []
    with ThreadPoolExecutor(max_workers=concurrency) as executor:
        futures = [
            executor.submit(
                process_pr,
                pr,
                group_map,
                test_config,
                tmp_root,
                use_codex,
                args.keep_worktrees,
            )
            for pr in items
        ]
        for future in futures:
            results.append(future.result())

    results.sort(key=lambda r: r.pr_number)

    write_jsonl(AGENT_DIR / "phase3.jsonl", results)
    write_report(AGENT_DIR / "phase3_report.md", input_path, results)
    write_needs_manual(AGENT_DIR / "phase3_needs_manual.md", results)

    return 0


if __name__ == "__main__":
    sys.exit(main())
