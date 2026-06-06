#!/usr/bin/env python3
"""
agentctl.py - Multi-agent workflow orchestrator for CSE testing.

Key improvements based on Manus Context Engineering principles:
1. Stable prompt prefix for KV-cache optimization
2. Goal recitation for attention manipulation
3. Failure history preservation for error learning
4. Robust verdict parsing
5. Complete role-backend mapping
6. PK escalation mechanism
7. Timeout support for LLM calls
8. Exponential backoff in loop mode
"""
from __future__ import annotations

import argparse
import json
import math
import os
import random
import re
import subprocess
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable

VERDICTS = {"PASS", "SHOULD_FIX", "MUST_FIX"}
DEFAULT_TIMEOUT_SEC = 600  # 10 minutes
MAX_BACKOFF_SEC = 300  # 5 minutes max backoff


def eprint(*args: object) -> None:
    print(*args, file=sys.stderr)


def die(msg: str, code: int = 2) -> None:
    eprint(msg)
    raise SystemExit(code)


def _now_run_id() -> str:
    """Generate run ID for logging purposes only (not included in prompts)."""
    ts = datetime.now().strftime("%Y%m%d-%H%M%S")
    suffix = f"{random.randint(0, 9999):04d}"
    return f"{ts}-{suffix}"


def _read_text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _append_log_line(message: str) -> None:
    log_path = Path("/tmp/agent-test.log")
    with log_path.open("a", encoding="utf-8") as f:
        f.write(message + "\n")


def _write_text_atomic(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(content, encoding="utf-8")
    tmp.replace(path)


def agent_root() -> Path:
    return Path(__file__).resolve().parent


def repo_root() -> Path:
    return agent_root().parent


def _load_json(path: Path, default: dict[str, Any]) -> dict[str, Any]:
    if not path.exists():
        return default
    return json.loads(_read_text(path))


def _save_json(path: Path, obj: dict[str, Any]) -> None:
    _write_text_atomic(path, json.dumps(obj, indent=2, ensure_ascii=False) + "\n")


def load_config() -> dict[str, Any]:
    cfg_path = agent_root() / "config.json"
    cfg = _load_json(
        cfg_path,
        {
            "version": 2,
            "repo_root": "..",
            "agent_root": ".",
            "policy": {
                "architect_backend": "codex",
                "investigator_backend": "codex",
                "test_owner_backend": "claude",
                "fixer_backend": "claude",
                "runner_backend": "claude",
                "skeptic_backend": "codex",
                "code_reviewer_backend": "codex",
                "review_backends": ["codex", "claude"],
                "pk_rounds": 1,
                "pk_escalate_on_diverge": True,
                "default_timeout_sec": DEFAULT_TIMEOUT_SEC,
            },
            "commands": {
                "codex": {
                    "exec": ["codex", "exec"],
                    "sandbox_architect": "workspace-write",
                    "sandbox_default": "read-only",
                    "extra_args": ["--color", "never"],
                },
                "claude": {
                    "cmd": ["claude", "-p", "--no-session-persistence"],
                    "permission_mode": "dontAsk",
                    "extra_args": ["--output-format", "text"],
                },
            },
        },
    )
    return cfg


def load_prd() -> dict[str, Any]:
    prd_path = agent_root() / "prd.json"
    return _load_json(prd_path, {"version": 1, "tasks": []})


def save_prd(prd: dict[str, Any]) -> None:
    prd_path = agent_root() / "prd.json"
    _save_json(prd_path, prd)


def _priority_key(p: str) -> int:
    return {"P0": 0, "P1": 1, "P2": 2, "P3": 3}.get(p, 9)


def iter_tasks_sorted(prd: dict[str, Any]) -> Iterable[dict[str, Any]]:
    tasks = list(prd.get("tasks", []))
    tasks.sort(key=lambda t: (_priority_key(t.get("priority", "P9")), t.get("id", "")))
    return tasks


def find_task(prd: dict[str, Any], task_id: str) -> dict[str, Any]:
    for t in prd.get("tasks", []):
        if t.get("id") == task_id:
            return t
    die(f"Task not found: {task_id}")


def prompt_path(role: str, backend: str) -> Path:
    name = f"{role}_{backend}.md"
    path = agent_root() / "prompts" / name
    if not path.exists():
        die(f"Missing prompt template: {path}")
    return path


def review_prompt_path(review_type: str) -> Path:
    """Get path for review prompt files (shared between codex and claude)."""
    name = f"{review_type}.md"
    path = agent_root() / "prompts" / name
    if not path.exists():
        die(f"Missing review prompt template: {path}")
    return path


def task_card_path(task: dict[str, Any]) -> Path:
    rel = task.get("task_card")
    if not rel:
        die("Task missing task_card")
    return agent_root() / rel


def agent_log_path(role: str) -> Path:
    return agent_root() / "work" / "agents" / f"{role}.md"


def _git_diff(repo: Path) -> str:
    res = subprocess.run(["git", "diff"], cwd=repo, text=True, capture_output=True)
    if res.returncode != 0:
        die(f"git diff failed: {res.stderr.strip()}")
    return res.stdout


def _git_status_porcelain(repo: Path) -> str:
    res = subprocess.run(["git", "status", "--porcelain"], cwd=repo, text=True, capture_output=True)
    if res.returncode != 0:
        die(f"git status failed: {res.stderr.strip()}")
    return res.stdout


def _changed_paths(repo: Path) -> list[str]:
    res = subprocess.run(["git", "diff", "--name-only"], cwd=repo, text=True, capture_output=True)
    if res.returncode != 0:
        die(f"git diff --name-only failed: {res.stderr.strip()}")
    return [line.strip() for line in res.stdout.splitlines() if line.strip()]


def _has_test_addition(repo: Path) -> bool:
    paths = _changed_paths(repo)
    if any(p.startswith("tests/cloud_engine_failpoints/") for p in paths):
        return True
    if any(p.startswith("tests/cloud_integrations/") for p in paths):
        return True
    diff = _git_diff(repo)
    if re.search(r"^\+\s*#\[test\]", diff, flags=re.M):
        return True
    return False


def _extract_error_summary(stderr: str, max_lines: int = 5) -> str:
    """Extract a brief error summary from stderr."""
    lines = stderr.strip().splitlines()
    if not lines:
        return "(no stderr)"
    # Take last N lines as they often contain the actual error
    relevant = lines[-max_lines:] if len(lines) > max_lines else lines
    return "\n".join(relevant)


@dataclass
class RunResult:
    backend: str
    role: str
    task_id: str
    run_id: str
    run_dir: Path
    stdout: str
    stderr: str
    exit_code: int


def _session_env(base: dict[str, str], session_dir: Path, backend: str) -> dict[str, str]:
    env = dict(base)
    if backend == "codex":
        # Don't override CODEX_HOME - codex needs ~/.codex/ for authentication
        # Codex handles session isolation internally via --output-last-message
        pass
    elif backend == "claude":
        env["XDG_CONFIG_HOME"] = str(session_dir / "config")
        env["XDG_STATE_HOME"] = str(session_dir / "state")
        env["XDG_CACHE_HOME"] = str(session_dir / "cache")
    return env


def run_codex(
    cfg: dict[str, Any],
    *,
    role: str,
    task_id: str,
    prompt: str,
    sandbox: str,
    timeout_sec: int | None = None,
) -> RunResult:
    run_id = _now_run_id()
    runs_root = agent_root() / "work" / "runs"
    run_dir = runs_root / f"{run_id}-{task_id}-{role}-codex"
    run_dir.mkdir(parents=True, exist_ok=True)

    session_dir = agent_root() / "work" / "sessions" / "codex" / role / run_id
    session_dir.mkdir(parents=True, exist_ok=True)

    codex_cfg = cfg["commands"]["codex"]
    cmd: list[str] = list(codex_cfg.get("exec", ["codex", "exec"]))
    cmd += ["--sandbox", sandbox]
    cmd += codex_cfg.get("extra_args", [])
    cmd += ["-C", str(repo_root())]
    cmd += ["--output-last-message", str(run_dir / "last_message.txt")]

    (run_dir / "cmd.json").write_text(json.dumps(cmd, indent=2) + "\n", encoding="utf-8")
    (run_dir / "prompt.txt").write_text(prompt, encoding="utf-8")

    timeout = timeout_sec or cfg.get("policy", {}).get("default_timeout_sec", DEFAULT_TIMEOUT_SEC)
    env = _session_env(os.environ, session_dir, "codex")

    try:
        res = subprocess.run(
            cmd,
            cwd=repo_root(),
            input=prompt,
            text=True,
            capture_output=True,
            env=env,
            timeout=timeout,
        )
        exit_code = res.returncode
        stdout = res.stdout
        stderr = res.stderr
    except subprocess.TimeoutExpired as e:
        exit_code = 124  # Standard timeout exit code
        stdout = e.stdout or ""
        stderr = f"TIMEOUT after {timeout}s\n{e.stderr or ''}"

    if stdout:
        _append_log_line(f"[{run_id}][{task_id}][{role}][stdout]")
        _append_log_line(stdout.rstrip("\n"))
    if stderr:
        _append_log_line(f"[{run_id}][{task_id}][{role}][stderr]")
        _append_log_line(stderr.rstrip("\n"))

    return RunResult(
        backend="codex",
        role=role,
        task_id=task_id,
        run_id=run_id,
        run_dir=run_dir,
        stdout=stdout,
        stderr=stderr,
        exit_code=exit_code,
    )


def run_claude(
    cfg: dict[str, Any],
    *,
    role: str,
    task_id: str,
    prompt: str,
    timeout_sec: int | None = None,
) -> RunResult:
    run_id = _now_run_id()
    runs_root = agent_root() / "work" / "runs"
    run_dir = runs_root / f"{run_id}-{task_id}-{role}-claude"
    run_dir.mkdir(parents=True, exist_ok=True)

    session_dir = agent_root() / "work" / "sessions" / "claude" / role / run_id
    session_dir.mkdir(parents=True, exist_ok=True)

    claude_cfg = cfg["commands"]["claude"]
    cmd: list[str] = list(claude_cfg.get("cmd", ["claude", "-p", "--no-session-persistence"]))

    perm_mode = claude_cfg.get("permission_mode")
    if perm_mode:
        cmd += ["--permission-mode", str(perm_mode)]

    cmd += claude_cfg.get("extra_args", [])
    cmd.append(prompt)

    (run_dir / "cmd.json").write_text(json.dumps(cmd, indent=2) + "\n", encoding="utf-8")
    (run_dir / "prompt.txt").write_text(prompt, encoding="utf-8")

    timeout = timeout_sec or cfg.get("policy", {}).get("default_timeout_sec", DEFAULT_TIMEOUT_SEC)
    env = _session_env(os.environ, session_dir, "claude")

    try:
        res = subprocess.run(
            cmd,
            cwd=repo_root(),
            text=True,
            capture_output=True,
            env=env,
            timeout=timeout,
        )
        exit_code = res.returncode
        stdout = res.stdout
        stderr = res.stderr
    except subprocess.TimeoutExpired as e:
        exit_code = 124
        stdout = e.stdout or ""
        stderr = f"TIMEOUT after {timeout}s\n{e.stderr or ''}"

    if stdout:
        _append_log_line(f"[{run_id}][{task_id}][{role}][stdout]")
        _append_log_line(stdout.rstrip("\n"))
    if stderr:
        _append_log_line(f"[{run_id}][{task_id}][{role}][stderr]")
        _append_log_line(stderr.rstrip("\n"))

    return RunResult(
        backend="claude",
        role=role,
        task_id=task_id,
        run_id=run_id,
        run_dir=run_dir,
        stdout=stdout,
        stderr=stderr,
        exit_code=exit_code,
    )


def _format_failure_history(task: dict[str, Any], max_entries: int = 3) -> str:
    """Format failure history for inclusion in prompts."""
    history = task.get("failure_history", [])
    if not history:
        return ""

    lines = ["\n## Previous Failures (learn from these, avoid repeating)"]
    for entry in history[-max_entries:]:
        lines.append(f"- Run: {entry.get('run_id', 'unknown')}")
        lines.append(f"  Error: {entry.get('error_summary', '(no summary)')}")
    return "\n".join(lines)


def compose_prompt(*, role: str, backend: str, task: dict[str, Any]) -> str:
    """
    Compose prompt with stable prefix for KV-cache optimization.

    Key principles (from Manus Context Engineering):
    1. Stable prefix: No dynamic timestamps/run_ids in prompt
    2. Goal recitation: Restate objectives at prompt end (recency bias)
    3. Failure history: Include past errors for learning
    """
    role_prompt = _read_text(prompt_path(role, backend))
    tc_path = task_card_path(task)
    tc = _read_text(tc_path) if tc_path.exists() else "(missing task card)"

    # Stable references (no dynamic run_id or timestamps)
    lines = [
        role_prompt.strip(),
        "\n---\n",
        f"Task: {task.get('id')} - {task.get('title')}",
        f"Priority: {task.get('priority', 'P2')}",
        "",
        "File locations (stable paths):",
        f"- Task card: tasks/{task.get('id')}.md",
        "- Knowledge index: work/knowledge-index.md",
        f"- Your agent log: work/agents/{role}.md",
        "",
        "---",
        "## Task Card Content",
        "",
        tc.strip(),
        "",
        "(End of task card)",
    ]

    # Include failure history if present (error learning)
    failure_section = _format_failure_history(task)
    if failure_section:
        lines.append(failure_section)

    # Goal recitation at the end (attention manipulation via recency bias)
    lines.extend([
        "",
        "---",
        "## Current Mission (recite before starting)",
        f"- Task ID: {task.get('id')}",
        f"- Objective: {task.get('title')}",
        f"- Your role: {role}",
        f"- Success criteria: See task card above",
        "",
        "Before you begin:",
        "1. Search knowledge-index.md for existing info on this topic",
        "2. Check if similar work was done before (rg in agent-test/)",
        "3. If proceeding: explain why existing info is insufficient",
        "",
        "When done: Update your agent log with new findings.",
    ])

    return "\n".join(lines)


def get_backend_for_role(cfg: dict[str, Any], role: str) -> str:
    """Get the configured backend for a role with complete mapping."""
    policy = cfg.get("policy", {})
    mapping = {
        # Core workflow roles
        "architect": policy.get("architect_backend", "codex"),
        "investigator": policy.get("investigator_backend", "codex"),
        "test_owner": policy.get("test_owner_backend", "claude"),
        "fixer": policy.get("fixer_backend", "claude"),
        "runner": policy.get("runner_backend", "claude"),
        "reviewer": policy.get("reviewer_backend", "codex"),
        # Legacy roles (for backward compatibility)
        "skeptic": policy.get("reviewer_backend", "codex"),
        "code_reviewer": policy.get("reviewer_backend", "codex"),
        # Dual review roles
        "review_codex": "codex",
        "review_claude": "claude",
        "pk_codex": "codex",
        "pk_claude": "claude",
    }
    return mapping.get(role, "codex")


def cmd_init(_: argparse.Namespace) -> int:
    ar = agent_root()
    for p in [
        ar / "prompts",
        ar / "doc" / "schemas",
        ar / "work" / "context-packs",
        ar / "work" / "runs",
        ar / "work" / "reviews",
        ar / "work" / "sessions",
        ar / "tasks",
        ar / "issues",
    ]:
        p.mkdir(parents=True, exist_ok=True)

    # Ensure prd.json exists
    prd_path = ar / "prd.json"
    if not prd_path.exists():
        save_prd({"version": 1, "tasks": []})

    eprint(f"Initialized agent-test at {ar}")
    return 0


def cmd_task_list(_: argparse.Namespace) -> int:
    prd = load_prd()
    tasks = list(iter_tasks_sorted(prd))
    if not tasks:
        print("(no tasks)")
        return 0

    for t in tasks:
        fail_count = len(t.get("failure_history", []))
        fail_indicator = f"[{fail_count}F]" if fail_count else ""
        print(
            f"{t.get('id'):10} {t.get('priority',''):2} {t.get('status',''):8} "
            f"{str(t.get('passes', False)):5} {t.get('role',''):12} "
            f"{fail_indicator:5} {t.get('title','')}"
        )
    return 0


def cmd_task_show(args: argparse.Namespace) -> int:
    prd = load_prd()
    t = find_task(prd, args.id)
    print(json.dumps(t, indent=2, ensure_ascii=False))
    return 0


def cmd_task_new(args: argparse.Namespace) -> int:
    prd = load_prd()
    if any(t.get("id") == args.id for t in prd.get("tasks", [])):
        die(f"Task already exists: {args.id}")

    rel_card = f"tasks/{args.id}.md"
    card_path = agent_root() / rel_card

    if not card_path.exists():
        template_path = agent_root() / "doc" / "templates" / "task-card.md"
        template = _read_text(template_path) if template_path.exists() else "# Task Card\n"
        card_path.parent.mkdir(parents=True, exist_ok=True)
        card_path.write_text(template.replace("- ID:", f"- ID: {args.id}"), encoding="utf-8")

    task = {
        "id": args.id,
        "title": args.title,
        "category": args.category,
        "priority": args.priority,
        "role": args.role,
        "status": "TODO",
        "passes": False,
        "task_card": rel_card,
        "validate_cmds": args.validate_cmd or [],
        "failure_history": [],
        "gates": {
            "requires_test_addition": bool(args.requires_test_addition),
            "dual_review": bool(args.dual_review),
        },
    }

    prd.setdefault("tasks", []).append(task)
    save_prd(prd)

    print(f"Added task {args.id} -> {rel_card}")
    return 0


def _strip_code_fence(text: str) -> str:
    stripped = text.strip()
    if stripped.startswith("```"):
        lines = stripped.splitlines()
        if len(lines) >= 2 and lines[0].startswith("```") and lines[-1].startswith("```"):
            return "\n".join(lines[1:-1]).strip()
    return stripped


def _task_builder_prompt_path() -> Path:
    path = agent_root() / "prompts" / "task_builder.md"
    if not path.exists():
        die(f"Missing task builder prompt template: {path}")
    return path


def compose_task_builder_prompt(*, objective: str) -> str:
    role_prompt = _read_text(_task_builder_prompt_path()).strip()
    return "\n".join(
        [
            role_prompt,
            "",
            "## Objective",
            objective.strip(),
            "",
            "## Output",
            "Return ONLY the markdown task card. No extra text.",
        ]
    )


def _default_title_from_objective(objective: str) -> str:
    title = objective.strip().splitlines()[0].strip()
    return title if title else "Task"


def _generate_task_id() -> str:
    ts = datetime.now().strftime("%Y%m%d")
    suffix = f"{random.randint(0, 9999):04d}"
    return f"TASK-{ts}-{suffix}"


def cmd_task_from_objective(args: argparse.Namespace) -> int:
    prd = load_prd()
    task_id = args.task_id or _generate_task_id()
    if any(t.get("id") == task_id for t in prd.get("tasks", [])):
        die(f"Task already exists: {task_id}")

    rel_card = f"tasks/{task_id}.md"
    card_path = agent_root() / rel_card
    if card_path.exists():
        die(f"Task card already exists: {card_path}")

    cfg = load_config()
    prompt = compose_task_builder_prompt(objective=args.task)

    rr = run_claude(cfg, role="task_builder", task_id=task_id, prompt=prompt)

    if rr.exit_code != 0:
        die(f"Task builder failed for {task_id} (exit {rr.exit_code})")

    card_content = _strip_code_fence(rr.stdout)
    if not card_content:
        die("Task builder produced empty output")

    card_path.parent.mkdir(parents=True, exist_ok=True)
    card_path.write_text(card_content + "\n", encoding="utf-8")

    task = {
        "id": task_id,
        "title": _default_title_from_objective(args.task),
        "category": args.category,
        "priority": args.priority,
        "role": args.role or "architect",
        "status": "TODO",
        "passes": False,
        "task_card": rel_card,
        "validate_cmds": args.validate_cmd or [],
        "failure_history": [],
        "gates": {
            "requires_test_addition": bool(args.requires_test_addition),
            "dual_review": bool(args.dual_review),
        },
    }

    prd.setdefault("tasks", []).append(task)
    save_prd(prd)

    print(f"Added task {task_id} -> {rel_card}")
    return 0


def _record_failure(task: dict[str, Any], run_result: RunResult) -> None:
    """Record a failure in the task's history for future learning."""
    task.setdefault("failure_history", []).append({
        "run_id": run_result.run_id,
        "backend": run_result.backend,
        "role": run_result.role,
        "exit_code": run_result.exit_code,
        "error_summary": _extract_error_summary(run_result.stderr),
        "timestamp": datetime.now().isoformat(),
    })
    # Keep only last 10 failures to prevent unbounded growth
    if len(task["failure_history"]) > 10:
        task["failure_history"] = task["failure_history"][-10:]


def cmd_run(args: argparse.Namespace) -> int:
    cfg = load_config()
    prd = load_prd()
    task = find_task(prd, args.id)

    role = args.role or task.get("role")
    if not role:
        die("No role specified (use --role or set task.role)")

    backend = get_backend_for_role(cfg, role)
    prompt = compose_prompt(role=role, backend=backend, task=task)

    if backend == "codex":
        codex_cfg = cfg.get("commands", {}).get("codex", {})
        sandbox = codex_cfg.get("sandbox_default", "read-only")
        if role == "architect":
            sandbox = codex_cfg.get("sandbox_architect", sandbox)
        rr = run_codex(cfg, role=role, task_id=task["id"], prompt=prompt, sandbox=sandbox)
    elif backend == "claude":
        rr = run_claude(cfg, role=role, task_id=task["id"], prompt=prompt)
    else:
        die(f"Unknown backend: {backend}")

    print(f"Ran {backend}:{role} for {task['id']} exit={rr.exit_code} run_dir={rr.run_dir}")

    if rr.exit_code != 0:
        _record_failure(task, rr)
        task["status"] = "BLOCKED"
        save_prd(prd)
        return rr.exit_code

    # Mark task progressed
    task["status"] = "REVIEW"
    save_prd(prd)
    return 0


def cmd_validate(args: argparse.Namespace) -> int:
    prd = load_prd()
    task = find_task(prd, args.id)
    cmds = list(task.get("validate_cmds") or [])
    if not cmds:
        print("(no validate_cmds)")
        return 0

    run_id = _now_run_id()
    run_dir = agent_root() / "work" / "runs" / f"{run_id}-{task['id']}-validate"
    run_dir.mkdir(parents=True, exist_ok=True)

    all_ok = True
    for i, cmd in enumerate(cmds, start=1):
        log = run_dir / f"validate-{i}.log"
        # Use bash -c (not -l) to avoid loading user profile/env pollution
        p = subprocess.run(["bash", "-c", cmd], cwd=repo_root(), text=True, capture_output=True)
        log.write_text(p.stdout + "\n" + p.stderr, encoding="utf-8")
        if p.returncode != 0:
            all_ok = False
            eprint(f"validate[{i}] FAIL: {cmd}")
        else:
            eprint(f"validate[{i}] OK: {cmd}")

    gates = task.get("gates", {})
    if gates.get("requires_test_addition"):
        if not _has_test_addition(repo_root()):
            all_ok = False
            eprint("Gate FAIL: requires_test_addition (no test change detected)")

    if all_ok:
        task["status"] = "DONE"
        task["passes"] = True
        save_prd(prd)
        print(f"Validation PASS for {task['id']} logs={run_dir}")
        return 0

    task["status"] = "BLOCKED"
    task["passes"] = False
    save_prd(prd)
    print(f"Validation FAIL for {task['id']} logs={run_dir}")
    return 1


def _parse_verdict(text: str, *, final: bool) -> str | None:
    """
    Parse verdict from LLM output with robust handling.

    Handles variations like:
    - "VERDICT: PASS"
    - "verdict: pass"
    - "  FINAL VERDICT:  MUST_FIX  "
    """
    key = "FINAL VERDICT:" if final else "VERDICT:"
    key_lower = key.lower()

    for line in text.splitlines():
        line_stripped = line.strip()
        line_upper = line_stripped.upper()

        # Check if line starts with the key (case-insensitive)
        if line_upper.startswith(key.upper()):
            # Extract verdict value
            parts = line_stripped.split(":", 1)
            if len(parts) == 2:
                v = parts[1].strip().upper()
                if v in VERDICTS:
                    return v
    return None


def _verdicts_diverge(v1: str | None, v2: str | None) -> bool:
    """Check if two verdicts significantly diverge (one PASS, one MUST_FIX)."""
    if v1 is None or v2 is None:
        return True
    # Significant divergence: one passes, one requires fix
    if v1 == "PASS" and v2 == "MUST_FIX":
        return True
    if v1 == "MUST_FIX" and v2 == "PASS":
        return True
    return False


def cmd_review(args: argparse.Namespace) -> int:
    """
    Multi-round code review for Fixer's changes.

    3 rounds of Claude+Codex PK:
    - Each round: both review independently, then challenge each other
    - PASS: Both agree fix is good → can create issue/PR
    - NOT_A_BUG: Both agree original hypothesis was wrong → rollback with record
    - FAIL: Issues found → back to Fixer
    """
    cfg = load_config()
    prd = load_prd()
    task = find_task(prd, args.id)

    diff = _git_diff(repo_root())
    status = _git_status_porcelain(repo_root())
    if not diff.strip() and not status.strip():
        die("No uncommitted changes to review")

    min_rounds = getattr(args, 'rounds', 3) or 3
    run_id = _now_run_id()
    review_dir = agent_root() / "work" / "reviews" / f"{run_id}-{task['id']}"
    review_dir.mkdir(parents=True, exist_ok=True)

    (review_dir / "status.txt").write_text(status, encoding="utf-8")
    (review_dir / "diff.patch").write_text(diff, encoding="utf-8")

    # Read task card for context
    tc_path = task_card_path(task)
    tc = _read_text(tc_path) if tc_path.exists() else "(missing task card)"

    # Read prompt from file
    code_review_prompt = _read_text(review_prompt_path("code_review"))

    context = f"""
## Task
- ID: {task.get('id')}
- Title: {task.get('title')}

## Task Card (contains hypothesis)
{tc}

## Changes to Review
```diff
{diff}
```
"""

    rounds_data = []
    final_codex_verdict = None
    final_claude_verdict = None

    for round_num in range(1, min_rounds + 1):
        eprint(f"\n=== Code Review Round {round_num}/{min_rounds} ===")

        history = ""
        if rounds_data:
            history = "\n\n## Previous Rounds\n"
            for rd in rounds_data:
                history += f"\n### Round {rd['round']} - {rd['speaker']}\n{rd['response']}\n"

        # Codex reviews
        codex_prompt = code_review_prompt + context + history + "\n\nYou are CODEX. Review this fix critically."
        codex_rr = run_codex(
            cfg,
            role="code_review_codex",
            task_id=task["id"],
            prompt=codex_prompt,
            sandbox="read-only",
        )
        (review_dir / f"round{round_num}_codex.txt").write_text(codex_rr.stdout, encoding="utf-8")
        rounds_data.append({"round": round_num, "speaker": "Codex", "response": codex_rr.stdout})
        codex_verdict = _parse_code_review_verdict(codex_rr.stdout)
        eprint(f"  Codex: {codex_verdict}")

        # Claude reviews and challenges Codex
        history += f"\n### Round {round_num} - Codex\n{codex_rr.stdout}\n"
        claude_prompt = code_review_prompt + context + history + "\n\nYou are CLAUDE. Review this fix and challenge Codex's analysis."
        claude_rr = run_claude(
            cfg,
            role="code_review_claude",
            task_id=task["id"],
            prompt=claude_prompt,
        )
        (review_dir / f"round{round_num}_claude.txt").write_text(claude_rr.stdout, encoding="utf-8")
        rounds_data.append({"round": round_num, "speaker": "Claude", "response": claude_rr.stdout})
        claude_verdict = _parse_code_review_verdict(claude_rr.stdout)
        eprint(f"  Claude: {claude_verdict}")

        final_codex_verdict = codex_verdict
        final_claude_verdict = claude_verdict

    # Determine final outcome
    eprint(f"\n=== Final Code Review Verdicts ===")
    eprint(f"  Codex: {final_codex_verdict}")
    eprint(f"  Claude: {final_claude_verdict}")

    summary = f"""# Code Review Summary
- Task: {task['id']}
- Rounds: {min_rounds}
- Codex Final: {final_codex_verdict}
- Claude Final: {final_claude_verdict}
- Timestamp: {datetime.now().isoformat()}

## Final Verdict
"""

    # Case 1: Both approve → ready for issue/PR
    if final_codex_verdict == "FIX_APPROVED" and final_claude_verdict == "FIX_APPROVED":
        summary += "**FIX APPROVED** - Both reviewers approve. Ready to create issue and PR.\n"
        task["code_review_verdict"] = "APPROVED"
        task["status"] = "READY_FOR_PR"
        task["ready_for_pr"] = True
        (review_dir / "APPROVED.txt").write_text("Fix approved after 3 rounds of review.\n", encoding="utf-8")
        save_prd(prd)
        _write_review_summary(review_dir, summary, rounds_data)
        print(f"Code review APPROVED for {task['id']} - Ready for issue/PR creation")
        print(f"  Run: python3 agentctl.py create-pr {task['id']}")
        return 0

    # Case 2: Both say NOT_A_BUG → rollback but KEEP RECORD
    if final_codex_verdict == "NOT_A_BUG" and final_claude_verdict == "NOT_A_BUG":
        summary += "**NOT A BUG** - Both reviewers agree the original hypothesis was wrong.\n"
        summary += "Rolling back to investigation stage. Full record preserved for human analysis.\n"
        task["code_review_verdict"] = "NOT_A_BUG"
        task["status"] = "ROLLBACK"
        task["rollback_reason"] = "hypothesis_invalidated"
        task.setdefault("rollback_history", []).append({
            "run_id": run_id,
            "reason": "NOT_A_BUG",
            "review_dir": str(review_dir),
            "timestamp": datetime.now().isoformat(),
        })

        # Create detailed rollback record for human analysis
        rollback_record = f"""# Rollback Record - {task['id']}
## Why Rolled Back
Both Codex and Claude determined the original hypothesis was WRONG.
This was NOT a bug - likely expected behavior or misunderstanding.

## Original Hypothesis
{tc}

## All Review Rounds (PRESERVED FOR ANALYSIS)
"""
        for rd in rounds_data:
            rollback_record += f"\n### {rd['speaker']} Round {rd['round']}\n{rd['response']}\n"

        rollback_record += f"""
## Action Required
1. Human review this record
2. Determine why investigation was wrong
3. Update knowledge-index.md with learnings
4. Either: close task OR re-investigate with new hypothesis

## Files
- Full review: {review_dir}
- Task card: {tc_path}
"""
        rollback_path = agent_root() / "work" / "rollbacks" / f"{run_id}-{task['id']}.md"
        rollback_path.parent.mkdir(parents=True, exist_ok=True)
        rollback_path.write_text(rollback_record, encoding="utf-8")

        (review_dir / "NOT_A_BUG.txt").write_text(
            "Both reviewers agree this is NOT a bug.\n"
            f"Rollback record: {rollback_path}\n",
            encoding="utf-8"
        )
        save_prd(prd)
        _write_review_summary(review_dir, summary, rounds_data)
        print(f"Code review: NOT A BUG for {task['id']}")
        print(f"  Rolled back. Record preserved: {rollback_path}")
        print(f"  Human review required before proceeding.")
        return 3  # Special exit code for rollback

    # Case 3: Divergent or needs work
    if final_codex_verdict == "FIX_NEEDS_WORK" or final_claude_verdict == "FIX_NEEDS_WORK":
        summary += "**FIX NEEDS WORK** - Issues found. Back to Fixer.\n"
        task["code_review_verdict"] = "NEEDS_WORK"
        task["status"] = "BLOCKED"
    else:
        summary += "**INCONCLUSIVE** - Reviewers disagree. Escalate to human.\n"
        task["code_review_verdict"] = "INCONCLUSIVE"
        task["status"] = "ESCALATED"

    task.setdefault("gates", {})["last_code_review"] = {
        "run_id": run_id,
        "codex": final_codex_verdict,
        "claude": final_claude_verdict,
    }
    save_prd(prd)
    _write_review_summary(review_dir, summary, rounds_data)
    print(f"Code review {task['code_review_verdict']} for {task['id']} dir={review_dir}")
    return 1


def _parse_code_review_verdict(text: str) -> str:
    """Parse code review verdict."""
    for line in text.splitlines():
        line_upper = line.strip().upper()
        if "FIX_APPROVED" in line_upper:
            return "FIX_APPROVED"
        if "FIX_NEEDS_WORK" in line_upper:
            return "FIX_NEEDS_WORK"
        if "NOT_A_BUG" in line_upper:
            return "NOT_A_BUG"
    return "UNCERTAIN"


def _write_review_summary(review_dir: Path, summary: str, rounds_data: list) -> None:
    """Write review summary with all rounds."""
    summary += "\n## All Rounds\n"
    for rd in rounds_data:
        summary += f"\n### {rd['speaker']} Round {rd['round']}\n"
        # Extract key sections
        response = rd['response']
        for section in ["## Verdict", "## Fix Analysis", "## Issues Found", "## Hypothesis Validity"]:
            if section in response:
                start = response.find(section)
                end = response.find("##", start + len(section))
                if end == -1:
                    end = min(start + 500, len(response))
                summary += response[start:end].strip() + "\n\n"
    (review_dir / "SUMMARY.md").write_text(summary, encoding="utf-8")


def cmd_create_pr(args: argparse.Namespace) -> int:
    """Create issue and PR after review approval."""
    prd = load_prd()
    task = find_task(prd, args.id)

    if not task.get("ready_for_pr"):
        die(f"Task {args.id} is not ready for PR. Run 'review' first and get approval.")

    # Read task card for issue content
    tc_path = task_card_path(task)
    tc = _read_text(tc_path) if tc_path.exists() else ""

    eprint(f"Creating issue and PR for {task['id']}...")

    # Create issue
    issue_title = f"[{task['id']}] {task.get('title', 'Bug fix')}"
    issue_body = f"""## Summary
{task.get('title', '')}

## Task Card
{tc}

## Review Status
- Code review: APPROVED (3 rounds)
- Ready for merge after CI passes

---
Auto-generated by agent-test
"""

    issue_cmd = [
        "gh", "issue", "create",
        "--title", issue_title,
        "--body", issue_body,
    ]
    issue_result = subprocess.run(issue_cmd, cwd=repo_root(), capture_output=True, text=True)
    if issue_result.returncode != 0:
        eprint(f"Warning: Failed to create issue: {issue_result.stderr}")
        issue_url = "(issue creation failed)"
    else:
        issue_url = issue_result.stdout.strip()
        eprint(f"  Issue created: {issue_url}")

    # Create PR
    pr_title = f"[{task['id']}] {task.get('title', 'Bug fix')}"
    pr_body = f"""## Summary
{task.get('title', '')}

## Related Issue
{issue_url}

## Review Status
- Hypothesis review: {task.get('hypothesis_review_verdict', 'N/A')}
- Test review: {task.get('test_review_verdict', 'N/A')}
- Code review: APPROVED (3 rounds Codex+Claude PK)

## Test Plan
- [ ] CI passes
- [ ] Manual verification if needed

---
Auto-generated by agent-test
"""

    pr_cmd = [
        "gh", "pr", "create",
        "--title", pr_title,
        "--body", pr_body,
    ]
    pr_result = subprocess.run(pr_cmd, cwd=repo_root(), capture_output=True, text=True)
    if pr_result.returncode != 0:
        eprint(f"Failed to create PR: {pr_result.stderr}")
        return 1

    pr_url = pr_result.stdout.strip()
    task["pr_url"] = pr_url
    task["issue_url"] = issue_url
    task["status"] = "PR_CREATED"
    save_prd(prd)

    print(f"PR created for {task['id']}: {pr_url}")
    return 0


def cmd_deliberate(args: argparse.Namespace) -> int:
    """
    Multi-round deliberation to confirm a bug.

    Both Codex and Claude must challenge each other for at least 3 rounds.
    Only confirms bug if both agree after deliberation.
    """
    cfg = load_config()
    prd = load_prd()
    task = find_task(prd, args.id)

    min_rounds = args.rounds or 3
    run_id = _now_run_id()
    delib_dir = agent_root() / "work" / "deliberations" / f"{run_id}-{task['id']}"
    delib_dir.mkdir(parents=True, exist_ok=True)

    # Read task card for context
    tc_path = task_card_path(task)
    tc = _read_text(tc_path) if tc_path.exists() else "(missing task card)"

    # Initial context
    context = f"""
## Task Under Deliberation
- ID: {task.get('id')}
- Title: {task.get('title')}

## Task Card
{tc}

## Question
Is this a real bug that needs fixing? Challenge all assumptions.
"""

    # Read prompt from file
    deliberation_prompt = _read_text(review_prompt_path("deliberation"))

    rounds_data = []
    codex_position = None
    claude_position = None

    for round_num in range(1, min_rounds + 1):
        eprint(f"\n=== Deliberation Round {round_num}/{min_rounds} ===")

        # Build context from previous rounds
        history = ""
        if rounds_data:
            history = "\n\n## Previous Rounds\n"
            for rd in rounds_data:
                history += f"\n### Round {rd['round']} - {rd['speaker']}\n{rd['response']}\n"

        # Codex's turn
        codex_prompt = deliberation_prompt + context + history + "\n\nYou are CODEX. Challenge assumptions rigorously."
        codex_rr = run_codex(
            cfg,
            role="deliberate_codex",
            task_id=task["id"],
            prompt=codex_prompt,
            sandbox="read-only",
        )
        (delib_dir / f"round{round_num}_codex.txt").write_text(codex_rr.stdout, encoding="utf-8")
        rounds_data.append({"round": round_num, "speaker": "Codex", "response": codex_rr.stdout})
        codex_position = _parse_deliberation_position(codex_rr.stdout)
        eprint(f"  Codex position: {codex_position}")

        # Claude's turn (sees Codex's response)
        history += f"\n### Round {round_num} - Codex\n{codex_rr.stdout}\n"
        claude_prompt = deliberation_prompt + context + history + "\n\nYou are CLAUDE. Challenge Codex's reasoning."
        claude_rr = run_claude(
            cfg,
            role="deliberate_claude",
            task_id=task["id"],
            prompt=claude_prompt,
        )
        (delib_dir / f"round{round_num}_claude.txt").write_text(claude_rr.stdout, encoding="utf-8")
        rounds_data.append({"round": round_num, "speaker": "Claude", "response": claude_rr.stdout})
        claude_position = _parse_deliberation_position(claude_rr.stdout)
        eprint(f"  Claude position: {claude_position}")

    # Final verdict
    eprint(f"\n=== Final Positions ===")
    eprint(f"  Codex: {codex_position}")
    eprint(f"  Claude: {claude_position}")

    # Write summary
    summary = f"""# Deliberation Summary
- Task: {task['id']}
- Rounds: {min_rounds}
- Final Codex Position: {codex_position}
- Final Claude Position: {claude_position}

## Verdict
"""

    if codex_position == "CONFIRMED_BUG" and claude_position == "CONFIRMED_BUG":
        verdict = "CONFIRMED"
        summary += "**CONFIRMED BUG** - Both reviewers agree this is a real bug.\n"
        task["deliberation_verdict"] = "CONFIRMED_BUG"
    elif codex_position == "NOT_A_BUG" and claude_position == "NOT_A_BUG":
        verdict = "NOT_BUG"
        summary += "**NOT A BUG** - Both reviewers agree this is not a bug.\n"
        task["deliberation_verdict"] = "NOT_A_BUG"
    else:
        verdict = "INCONCLUSIVE"
        summary += "**INCONCLUSIVE** - Reviewers disagree. Escalate to human.\n"
        task["deliberation_verdict"] = "INCONCLUSIVE"
        task["status"] = "ESCALATED"

    (delib_dir / "SUMMARY.md").write_text(summary, encoding="utf-8")
    save_prd(prd)

    print(f"Deliberation {verdict} for {task['id']} ({min_rounds} rounds) dir={delib_dir}")
    return 0 if verdict == "CONFIRMED" else 1


def _parse_deliberation_position(text: str) -> str:
    """Parse position from deliberation output."""
    for line in text.splitlines():
        line_upper = line.strip().upper()
        if "CONFIRMED_BUG" in line_upper:
            return "CONFIRMED_BUG"
        if "NOT_A_BUG" in line_upper:
            return "NOT_A_BUG"
        if "UNCERTAIN" in line_upper:
            return "UNCERTAIN"
    return "UNCERTAIN"


def _parse_test_verdict(text: str) -> str:
    """Parse test review verdict."""
    for line in text.splitlines():
        line_upper = line.strip().upper()
        if "TEST_VALID" in line_upper or "TESTS_VALID" in line_upper:
            return "TEST_VALID"
        if "TEST_INVALID" in line_upper or "TESTS_INVALID" in line_upper:
            return "TEST_INVALID"
        if "TEST_UNCERTAIN" in line_upper or "UNCERTAIN" in line_upper:
            return "TEST_UNCERTAIN"
    return "TEST_UNCERTAIN"


def _parse_hypothesis_verdict(text: str) -> str:
    """Parse hypothesis review verdict."""
    for line in text.splitlines():
        line_upper = line.strip().upper()
        if "HYPOTHESIS_VALID" in line_upper or "HYPOTHESES_VALID" in line_upper:
            return "HYPOTHESIS_VALID"
        if "HYPOTHESIS_INVALID" in line_upper or "HYPOTHESES_INVALID" in line_upper:
            return "HYPOTHESIS_INVALID"
        if "HYPOTHESIS_UNCERTAIN" in line_upper or "UNCERTAIN" in line_upper:
            return "HYPOTHESIS_UNCERTAIN"
    return "HYPOTHESIS_UNCERTAIN"


def cmd_review_hypothesis(args: argparse.Namespace) -> int:
    """
    Multi-round review of Investigator's hypotheses.

    Challenges whether the hypotheses are:
    1. Actually pointing to real bugs (not expected behavior)
    2. Correctly identifying root cause (not symptoms)
    3. Testable and falsifiable
    4. Based on correct understanding of the code
    """
    cfg = load_config()
    prd = load_prd()
    task = find_task(prd, args.id)

    min_rounds = args.rounds or 3
    run_id = _now_run_id()
    review_dir = agent_root() / "work" / "hypothesis_reviews" / f"{run_id}-{task['id']}"
    review_dir.mkdir(parents=True, exist_ok=True)

    # Read task card which should contain Investigator's output
    tc_path = task_card_path(task)
    tc = _read_text(tc_path) if tc_path.exists() else "(missing task card)"

    # Also check investigator's log
    inv_log_path = agent_log_path("investigator")
    inv_log = _read_text(inv_log_path) if inv_log_path.exists() else "(no investigator log)"

    hypothesis_review_prompt = _read_text(review_prompt_path("hypothesis_review"))

    context = f"""
## Task
- ID: {task.get('id')}
- Title: {task.get('title')}

## Task Card (contains Investigator's hypotheses)
{tc}

## Investigator Log (additional context)
{inv_log[-3000:] if len(inv_log) > 3000 else inv_log}

## Key Questions
1. Are these hypotheses pointing to REAL bugs?
2. Is the root cause analysis CORRECT?
3. Did the Investigator UNDERSTAND the code correctly?
"""

    rounds_data = []
    codex_verdict = None
    claude_verdict = None

    for round_num in range(1, min_rounds + 1):
        eprint(f"\n=== Hypothesis Review Round {round_num}/{min_rounds} ===")

        history = ""
        if rounds_data:
            history = "\n\n## Previous Rounds\n"
            for rd in rounds_data:
                history += f"\n### Round {rd['round']} - {rd['speaker']}\n{rd['response']}\n"

        # Codex challenges
        codex_prompt = hypothesis_review_prompt + context + history + "\n\nYou are CODEX. Challenge the Investigator's hypotheses with deep code analysis."
        codex_rr = run_codex(
            cfg,
            role="hypothesis_review_codex",
            task_id=task["id"],
            prompt=codex_prompt,
            sandbox="read-only",
        )
        (review_dir / f"round{round_num}_codex.txt").write_text(codex_rr.stdout, encoding="utf-8")
        rounds_data.append({"round": round_num, "speaker": "Codex", "response": codex_rr.stdout})
        codex_verdict = _parse_hypothesis_verdict(codex_rr.stdout)
        eprint(f"  Codex verdict: {codex_verdict}")

        # Claude responds
        history += f"\n### Round {round_num} - Codex\n{codex_rr.stdout}\n"
        claude_prompt = hypothesis_review_prompt + context + history + "\n\nYou are CLAUDE. Respond to Codex's challenges and add your own analysis."
        claude_rr = run_claude(
            cfg,
            role="hypothesis_review_claude",
            task_id=task["id"],
            prompt=claude_prompt,
        )
        (review_dir / f"round{round_num}_claude.txt").write_text(claude_rr.stdout, encoding="utf-8")
        rounds_data.append({"round": round_num, "speaker": "Claude", "response": claude_rr.stdout})
        claude_verdict = _parse_hypothesis_verdict(claude_rr.stdout)
        eprint(f"  Claude verdict: {claude_verdict}")

    # Final verdict
    eprint(f"\n=== Final Hypothesis Review Verdicts ===")
    eprint(f"  Codex: {codex_verdict}")
    eprint(f"  Claude: {claude_verdict}")

    summary = f"""# Hypothesis Review Summary
- Task: {task['id']}
- Rounds: {min_rounds}
- Codex Verdict: {codex_verdict}
- Claude Verdict: {claude_verdict}

## Final Verdict
"""

    if codex_verdict == "HYPOTHESIS_VALID" and claude_verdict == "HYPOTHESIS_VALID":
        verdict = "VALID"
        summary += "**HYPOTHESES VALID** - Both reviewers confirm the hypotheses are sound. Proceed to Test Owner.\n"
        task["hypothesis_review_verdict"] = "VALID"
    elif codex_verdict == "HYPOTHESIS_INVALID" or claude_verdict == "HYPOTHESIS_INVALID":
        verdict = "INVALID"
        summary += "**HYPOTHESES INVALID** - At least one reviewer found fundamental issues. Send back to Investigator.\n"
        task["hypothesis_review_verdict"] = "INVALID"
        task["status"] = "BLOCKED"
    else:
        verdict = "UNCERTAIN"
        summary += "**UNCERTAIN** - Reviewers are not confident. Needs human review or more investigation.\n"
        task["hypothesis_review_verdict"] = "UNCERTAIN"
        task["status"] = "ESCALATED"

    # Collect challenges
    summary += "\n## Challenges Raised\n"
    for rd in rounds_data:
        summary += f"\n### {rd['speaker']} Round {rd['round']}\n"
        response = rd['response']
        for section in ["## Challenge to H1", "## Challenge to H2", "## Challenge to H3", "## Code Understanding Errors", "## Missing Considerations"]:
            if section in response:
                start = response.find(section)
                end = response.find("##", start + len(section))
                if end == -1:
                    end = len(response)
                summary += response[start:end].strip() + "\n\n"

    (review_dir / "SUMMARY.md").write_text(summary, encoding="utf-8")
    save_prd(prd)

    print(f"Hypothesis review {verdict} for {task['id']} ({min_rounds} rounds) dir={review_dir}")
    return 0 if verdict == "VALID" else 1


def cmd_review_test(args: argparse.Namespace) -> int:
    """
    Multi-round test review to verify test correctness.

    Ensures tests actually cover the intended scenarios, not unrelated errors.
    """
    cfg = load_config()
    prd = load_prd()
    task = find_task(prd, args.id)

    min_rounds = args.rounds or 3
    run_id = _now_run_id()
    review_dir = agent_root() / "work" / "test_reviews" / f"{run_id}-{task['id']}"
    review_dir.mkdir(parents=True, exist_ok=True)

    # Get the test diff
    diff = _git_diff(repo_root())
    if not diff.strip():
        die("No uncommitted changes to review")

    # Read task card for hypothesis context
    tc_path = task_card_path(task)
    tc = _read_text(tc_path) if tc_path.exists() else "(missing task card)"

    test_review_prompt = _read_text(review_prompt_path("test_review"))

    context = f"""
## Task Being Tested
- ID: {task.get('id')}
- Title: {task.get('title')}

## Task Card (contains hypothesis)
{tc}

## Test Diff
```diff
{diff}
```

## Key Question
Does this test ACTUALLY verify the hypothesis? Or could the bug still exist with this test passing?
"""

    rounds_data = []
    codex_verdict = None
    claude_verdict = None

    for round_num in range(1, min_rounds + 1):
        eprint(f"\n=== Test Review Round {round_num}/{min_rounds} ===")

        # Build history
        history = ""
        if rounds_data:
            history = "\n\n## Previous Rounds\n"
            for rd in rounds_data:
                history += f"\n### Round {rd['round']} - {rd['speaker']}\n{rd['response']}\n"

        # Codex challenges first
        codex_prompt = test_review_prompt + context + history + "\n\nYou are CODEX. Challenge whether this test truly covers the claimed scenario."
        codex_rr = run_codex(
            cfg,
            role="test_review_codex",
            task_id=task["id"],
            prompt=codex_prompt,
            sandbox="read-only",
        )
        (review_dir / f"round{round_num}_codex.txt").write_text(codex_rr.stdout, encoding="utf-8")
        rounds_data.append({"round": round_num, "speaker": "Codex", "response": codex_rr.stdout})
        codex_verdict = _parse_test_verdict(codex_rr.stdout)
        eprint(f"  Codex verdict: {codex_verdict}")

        # Claude responds to Codex's challenges
        history += f"\n### Round {round_num} - Codex\n{codex_rr.stdout}\n"
        claude_prompt = test_review_prompt + context + history + "\n\nYou are CLAUDE. Respond to Codex's challenges and add your own."
        claude_rr = run_claude(
            cfg,
            role="test_review_claude",
            task_id=task["id"],
            prompt=claude_prompt,
        )
        (review_dir / f"round{round_num}_claude.txt").write_text(claude_rr.stdout, encoding="utf-8")
        rounds_data.append({"round": round_num, "speaker": "Claude", "response": claude_rr.stdout})
        claude_verdict = _parse_test_verdict(claude_rr.stdout)
        eprint(f"  Claude verdict: {claude_verdict}")

    # Final verdict
    eprint(f"\n=== Final Test Review Verdicts ===")
    eprint(f"  Codex: {codex_verdict}")
    eprint(f"  Claude: {claude_verdict}")

    summary = f"""# Test Review Summary
- Task: {task['id']}
- Rounds: {min_rounds}
- Codex Verdict: {codex_verdict}
- Claude Verdict: {claude_verdict}

## Final Verdict
"""

    if codex_verdict == "TEST_VALID" and claude_verdict == "TEST_VALID":
        verdict = "VALID"
        summary += "**TEST VALID** - Both reviewers confirm the test correctly covers the scenario.\n"
        task["test_review_verdict"] = "VALID"
    elif codex_verdict == "TEST_INVALID" or claude_verdict == "TEST_INVALID":
        verdict = "INVALID"
        summary += "**TEST INVALID** - At least one reviewer found the test does not cover the intended scenario.\n"
        task["test_review_verdict"] = "INVALID"
        task["status"] = "BLOCKED"
    else:
        verdict = "UNCERTAIN"
        summary += "**UNCERTAIN** - Reviewers are not confident. Needs human review.\n"
        task["test_review_verdict"] = "UNCERTAIN"
        task["status"] = "ESCALATED"

    # Collect all challenges raised
    summary += "\n## All Challenges Raised\n"
    for rd in rounds_data:
        summary += f"\n### {rd['speaker']} Round {rd['round']}\n"
        # Extract challenges section if present
        response = rd['response']
        if "## Challenges" in response:
            start = response.find("## Challenges")
            end = response.find("##", start + 1)
            if end == -1:
                end = len(response)
            summary += response[start:end] + "\n"

    (review_dir / "SUMMARY.md").write_text(summary, encoding="utf-8")
    save_prd(prd)

    print(f"Test review {verdict} for {task['id']} ({min_rounds} rounds) dir={review_dir}")
    return 0 if verdict == "VALID" else 1


def _calculate_backoff(attempt: int, base_sec: int = 30) -> int:
    """Calculate exponential backoff with jitter, capped at MAX_BACKOFF_SEC."""
    # Exponential: base * 2^attempt, with random jitter
    delay = base_sec * (2 ** min(attempt, 5))  # Cap exponent to avoid overflow
    delay = min(delay, MAX_BACKOFF_SEC)
    # Add jitter (0-25% of delay)
    jitter = random.randint(0, delay // 4)
    return delay + jitter


def _advance_role(task: dict[str, Any], current_role: str) -> str | None:
    """
    Determine the next role in the pipeline.

    Pipeline: architect → investigator → test_owner → fixer → (done)
    Returns None if pipeline is complete.
    """
    pipeline = ["architect", "investigator", "test_owner", "fixer"]
    if current_role not in pipeline:
        return None
    idx = pipeline.index(current_role)
    if idx + 1 < len(pipeline):
        return pipeline[idx + 1]
    return None


def cmd_loop(args: argparse.Namespace) -> int:
    consecutive_failures = 0

    while True:
        prd = load_prd()
        pending = [
            t for t in iter_tasks_sorted(prd)
            if not t.get("passes") and t.get("status") not in ("DONE", "ESCALATED", "ROLLBACK")
        ]
        if not pending:
            eprint("No pending tasks. Sleeping...")
            if args.once:
                return 0
            consecutive_failures = 0  # Reset on idle
            time.sleep(args.sleep)
            continue

        task = pending[0]
        task_id = task["id"]
        role = task.get("role", "")
        eprint(f"Next task: {task_id} (role={role})")

        # Run role
        rc = cmd_run(argparse.Namespace(id=task_id, role=None))
        if rc != 0:
            consecutive_failures += 1
            if args.once:
                return rc
            backoff = _calculate_backoff(consecutive_failures, args.sleep)
            eprint(f"Task failed (attempt {consecutive_failures}), backing off {backoff}s...")
            time.sleep(backoff)
            continue

        consecutive_failures = 0  # Reset on success

        # Validate if configured
        if task.get("validate_cmds"):
            vrc = cmd_validate(argparse.Namespace(id=task_id))
            if vrc != 0:
                consecutive_failures += 1
                if args.once:
                    return vrc
                backoff = _calculate_backoff(consecutive_failures, args.sleep)
                eprint(f"Validation failed, backing off {backoff}s...")
                time.sleep(backoff)
                continue

        # Role-specific quality gates
        prd2 = load_prd()
        t2 = find_task(prd2, task_id)

        # Gate 1: After Investigator → Hypothesis Review
        if role == "investigator":
            eprint(f"Running hypothesis review for {task_id}...")
            hrc = cmd_review_hypothesis(argparse.Namespace(id=task_id, rounds=3))
            if hrc != 0:
                consecutive_failures += 1
                # Reload and update status
                prd2 = load_prd()
                t2 = find_task(prd2, task_id)
                t2["status"] = "BLOCKED"
                t2["block_reason"] = "hypothesis_review_failed"
                save_prd(prd2)
                eprint(f"Hypothesis review FAILED for {task_id}, staying with investigator")
                if args.once:
                    return hrc
                backoff = _calculate_backoff(consecutive_failures, args.sleep)
                time.sleep(backoff)
                continue
            # Advance to test_owner
            prd2 = load_prd()
            t2 = find_task(prd2, task_id)
            t2["role"] = "test_owner"
            t2["status"] = "TODO"
            save_prd(prd2)
            eprint(f"Hypothesis review PASSED, advancing {task_id} to test_owner")
            if args.once:
                return 0
            continue

        # Gate 2: After Test Owner → Test Review
        if role == "test_owner":
            eprint(f"Running test review for {task_id}...")
            trc = cmd_review_test(argparse.Namespace(id=task_id, rounds=3))
            if trc != 0:
                consecutive_failures += 1
                prd2 = load_prd()
                t2 = find_task(prd2, task_id)
                t2["status"] = "BLOCKED"
                t2["block_reason"] = "test_review_failed"
                save_prd(prd2)
                eprint(f"Test review FAILED for {task_id}, staying with test_owner")
                if args.once:
                    return trc
                backoff = _calculate_backoff(consecutive_failures, args.sleep)
                time.sleep(backoff)
                continue
            # Advance to fixer
            prd2 = load_prd()
            t2 = find_task(prd2, task_id)
            t2["role"] = "fixer"
            t2["status"] = "TODO"
            save_prd(prd2)
            eprint(f"Test review PASSED, advancing {task_id} to fixer")
            if args.once:
                return 0
            continue

        # Gate 3: After Fixer → Code Review (dual review)
        if role == "fixer":
            if t2.get("gates", {}).get("dual_review", True):  # Default to True for fixer
                eprint(f"Running code review for {task_id}...")
                rrc = cmd_review(argparse.Namespace(id=task_id, rounds=3))
                if rrc == 3:  # NOT_A_BUG rollback
                    eprint(f"Code review: NOT_A_BUG for {task_id}, rolled back")
                    if args.once:
                        return rrc
                    continue
                if rrc != 0:
                    consecutive_failures += 1
                    prd2 = load_prd()
                    t2 = find_task(prd2, task_id)
                    t2["status"] = "BLOCKED"
                    t2["block_reason"] = "code_review_failed"
                    save_prd(prd2)
                    eprint(f"Code review FAILED for {task_id}, staying with fixer")
                    if args.once:
                        return rrc
                    backoff = _calculate_backoff(consecutive_failures, args.sleep)
                    time.sleep(backoff)
                    continue
            # Code review passed, mark done
            prd2 = load_prd()
            t2 = find_task(prd2, task_id)
            t2["status"] = "DONE"
            t2["passes"] = True
            save_prd(prd2)
            eprint(f"Task DONE: {task_id}")
            if args.once:
                return 0
            continue

        # For other roles (architect, etc.), just advance or mark done
        next_role = _advance_role(t2, role)
        if next_role:
            t2["role"] = next_role
            t2["status"] = "TODO"
            save_prd(prd2)
            eprint(f"Advancing {task_id} from {role} to {next_role}")
        else:
            t2["status"] = "DONE"
            t2["passes"] = True
            save_prd(prd2)
            eprint(f"Task DONE: {task_id}")

        if args.once:
            return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="agentctl",
        description="Multi-agent workflow orchestrator for CSE testing",
    )
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("init", help="Initialize agent-test directory structure")

    t = sub.add_parser("task", help="Task management commands")
    tsub = t.add_subparsers(dest="task_cmd", required=True)

    tsub.add_parser("list", help="List all tasks")

    show = tsub.add_parser("show", help="Show task details")
    show.add_argument("id")

    new = tsub.add_parser("new", help="Create a new task")
    new.add_argument("--id", required=True)
    new.add_argument("--title", required=True)
    new.add_argument("--category", default="misc")
    new.add_argument("--priority", default="P2")
    new.add_argument("--role", required=True, help="architect|investigator|test_owner|fixer|runner|skeptic|code_reviewer")
    new.add_argument("--validate-cmd", action="append", help="repeatable")
    new.add_argument("--requires-test-addition", action="store_true")
    new.add_argument("--dual-review", action="store_true")

    build = tsub.add_parser("build", help="Create a task card using task_builder agent")
    build.add_argument("--id", required=True)
    build.add_argument("--objective", required=True)
    build.add_argument("--title")
    build.add_argument("--category", default="misc")
    build.add_argument("--priority", default="P2")
    build.add_argument("--role")
    build.add_argument("--validate-cmd", action="append", help="repeatable")
    build.add_argument("--requires-test-addition", action="store_true")
    build.add_argument("--dual-review", action="store_true")
    build.add_argument("--backend", choices=["codex", "claude"], help="override task_builder backend")

    run = sub.add_parser("run", help="Run a task with its assigned role")
    run.add_argument("id")
    run.add_argument("--role", help="override task.role")

    val = sub.add_parser("validate", help="Run validation commands for a task")
    val.add_argument("id")

    rev = sub.add_parser("review", help="Multi-round code review (3 rounds Codex+Claude PK)")
    rev.add_argument("id")
    rev.add_argument("--rounds", type=int, default=3, help="Minimum review rounds (default: 3)")

    loop = sub.add_parser("loop", help="Continuous task processing loop")
    loop.add_argument("--once", action="store_true", help="Run only one iteration")
    loop.add_argument("--sleep", type=int, default=30, help="Base sleep interval in seconds")

    delib = sub.add_parser("deliberate", help="Multi-round deliberation to confirm a bug")
    delib.add_argument("id", help="Task ID to deliberate on")
    delib.add_argument("--rounds", type=int, default=3, help="Minimum deliberation rounds (default: 3)")

    test_rev = sub.add_parser("review-test", help="Multi-round test review to verify test correctness")
    test_rev.add_argument("id", help="Task ID whose tests to review")
    test_rev.add_argument("--rounds", type=int, default=3, help="Minimum review rounds (default: 3)")

    hyp_rev = sub.add_parser("review-hypothesis", help="Multi-round review of Investigator's hypotheses")
    hyp_rev.add_argument("id", help="Task ID whose hypotheses to review")
    hyp_rev.add_argument("--rounds", type=int, default=3, help="Minimum review rounds (default: 3)")

    create_pr = sub.add_parser("create-pr", help="Create issue and PR after review approval")
    create_pr.add_argument("id", help="Task ID to create PR for")

    return p


def main(argv: list[str]) -> int:
    p = build_parser()
    args = p.parse_args(argv)

    if args.cmd == "init":
        return cmd_init(args)

    if args.cmd == "task":
        if args.task_cmd == "list":
            return cmd_task_list(args)
        if args.task_cmd == "show":
            return cmd_task_show(args)
        if args.task_cmd == "new":
            return cmd_task_new(args)
        if args.task_cmd == "build":
            return cmd_task_build(args)

    if args.cmd == "run":
        return cmd_run(args)

    if args.cmd == "validate":
        return cmd_validate(args)

    if args.cmd == "review":
        return cmd_review(args)

    if args.cmd == "loop":
        return cmd_loop(args)

    if args.cmd == "deliberate":
        return cmd_deliberate(args)

    if args.cmd == "review-test":
        return cmd_review_test(args)

    if args.cmd == "review-hypothesis":
        return cmd_review_hypothesis(args)

    if args.cmd == "create-pr":
        return cmd_create_pr(args)

    die(f"Unknown command: {args.cmd}")


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
