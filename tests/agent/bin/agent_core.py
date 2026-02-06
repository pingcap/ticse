#!/usr/bin/env python3
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


REPO_ROOT = Path(__file__).resolve().parents[3]
AGENT_ROOT = REPO_ROOT / "tests" / "agent"
PROMPTS_DIR = AGENT_ROOT / "prompts"
WORK_DIR = AGENT_ROOT / "work"
CASES_DIR = WORK_DIR / "cases"
KNOWLEDGE_DIR = AGENT_ROOT / "knowledge"

SUSPECTS_TXT = WORK_DIR / "suspects.txt"
SUSPECTS_JSON = WORK_DIR / "suspects.json"
TEST_OUTPUT_TXT = WORK_DIR / "test_output.txt"
FIX_OUTPUT_TXT = WORK_DIR / "fix_output.txt"
SESSION_JSON = WORK_DIR / "session.json"
FALSE_POSITIVES_JSON = KNOWLEDGE_DIR / "false_positives.json"
AGENT_COMMANDS_LOG = WORK_DIR / "commands.log"

CODEX_CMD = [
    "codex",
    "exec",
    "-m",
    "gpt-5.3-codex",
    "-c",
    "model_reasoning_effort=xhigh",
]

SUSPECT_LINE_RE = re.compile(r"^\[(\d+)\]\s+(.+?):(\d+)\s*-\s*(.+)$")
FILE_LINE_RE = re.compile(r"^File:\s*(.+?)\s*$", re.IGNORECASE | re.MULTILINE)
DIFF_RE = re.compile(r"^diff --git a/(.+?) b/(.+?)$", re.MULTILINE)


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def ensure_layout() -> None:
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    CASES_DIR.mkdir(parents=True, exist_ok=True)
    KNOWLEDGE_DIR.mkdir(parents=True, exist_ok=True)
    if not FALSE_POSITIVES_JSON.exists():
        FALSE_POSITIVES_JSON.write_text("[]\n", encoding="utf-8")


def read_text(path: Path, default: str = "") -> str:
    if not path.exists():
        return default
    return path.read_text(encoding="utf-8")


def read_json(path: Path, default: Any) -> Any:
    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return default


def write_json(path: Path, value: Any) -> None:
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def append_jsonl(path: Path, row: dict[str, Any]) -> None:
    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(row, ensure_ascii=False) + "\n")


def append_log(path: Path, text: str) -> None:
    with path.open("a", encoding="utf-8") as fh:
        fh.write(text)


def run_cmd(
    cmd: list[str],
    *,
    cwd: Path = REPO_ROOT,
    timeout: int | None = None,
    env: dict[str, str] | None = None,
) -> dict[str, Any]:
    start = time.time()
    try:
        proc = subprocess.run(
            cmd,
            cwd=str(cwd),
            capture_output=True,
            text=True,
            timeout=timeout,
            env=env,
        )
        elapsed = time.time() - start
        return {
            "cmd": cmd,
            "returncode": proc.returncode,
            "stdout": proc.stdout,
            "stderr": proc.stderr,
            "elapsed_sec": round(elapsed, 3),
            "timeout": False,
        }
    except subprocess.TimeoutExpired as exc:
        elapsed = time.time() - start
        return {
            "cmd": cmd,
            "returncode": 124,
            "stdout": (exc.stdout or ""),
            "stderr": (exc.stderr or "") + "\ncommand timed out",
            "elapsed_sec": round(elapsed, 3),
            "timeout": True,
        }


def record_command(result: dict[str, Any], log_path: Path) -> None:
    append_log(
        log_path,
        (
            f"[{utc_now()}] cmd={' '.join(result['cmd'])}\n"
            f"returncode={result['returncode']} elapsed_sec={result['elapsed_sec']} timeout={result['timeout']}\n"
            f"--- stdout ---\n{result['stdout']}\n"
            f"--- stderr ---\n{result['stderr']}\n"
            f"===\n"
        ),
    )


def sanitize_repo_relative_path(path_str: str) -> str:
    p = Path(path_str.strip())
    if p.is_absolute():
        raise ValueError("absolute paths are not allowed")
    normalized = (REPO_ROOT / p).resolve()
    if REPO_ROOT.resolve() not in normalized.parents and normalized != REPO_ROOT.resolve():
        raise ValueError("path escapes repository root")
    return str(normalized.relative_to(REPO_ROOT))


def extract_json_object(raw: str) -> dict[str, Any]:
    raw = raw.strip()
    if not raw:
        raise ValueError("empty output")
    try:
        value = json.loads(raw)
        if isinstance(value, dict):
            return value
    except json.JSONDecodeError:
        pass

    decoder = json.JSONDecoder()
    for i, ch in enumerate(raw):
        if ch != "{":
            continue
        try:
            value, _ = decoder.raw_decode(raw[i:])
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict):
            return value
    raise ValueError("cannot locate JSON object")


def parse_suspects_lines(raw: str, limit: int) -> list[dict[str, Any]]:
    raw = raw.strip()
    if not raw:
        return []

    suspects: list[dict[str, Any]] = []
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, list):
            for item in parsed:
                if not isinstance(item, dict):
                    continue
                file = str(item.get("file", "")).strip()
                line = int(item.get("line", 0))
                desc = str(item.get("hypothesis", "") or item.get("notes", "") or item.get("symbol", "")).strip()
                if file and line > 0:
                    suspects.append({"file": file, "line": line, "desc": desc or "suspicious location"})
    except (json.JSONDecodeError, ValueError, TypeError):
        pass

    if not suspects:
        for line in raw.splitlines():
            m = SUSPECT_LINE_RE.match(line.strip())
            if not m:
                continue
            suspects.append(
                {
                    "file": m.group(2).strip(),
                    "line": int(m.group(3)),
                    "desc": m.group(4).strip(),
                }
            )

    final: list[dict[str, Any]] = []
    for idx, item in enumerate(suspects[:limit], start=1):
        final.append(
            {
                "index": idx,
                "id": f"S{idx:03d}",
                "file": item["file"],
                "line": int(item["line"]),
                "desc": item["desc"],
                "fingerprint": fingerprint(item["file"], int(item["line"]), item["desc"]),
            }
        )
    return final


def fingerprint(file: str, line: int, desc: str) -> str:
    raw = f"{file}:{line}:{desc}".encode("utf-8")
    return hashlib.sha1(raw).hexdigest()[:12]


def summarize_false_positives(entries: list[dict[str, Any]], max_items: int = 10) -> str:
    if not entries:
        return "Known non-bug patterns to avoid repeating:\n- none recorded yet."
    lines = ["Known non-bug patterns to avoid repeating:"]
    for item in entries[:max_items]:
        suspect_id = item.get("suspect_id", "S???")
        file = item.get("file", "<unknown>")
        line = item.get("line", "?")
        reason = item.get("reason", "no reason")
        fp = item.get("fingerprint", "n/a")
        lines.append(f"- {suspect_id} {file}:{line} fingerprint={fp} reason={reason}")
    if len(entries) > max_items:
        lines.append(f"- ... {len(entries) - max_items} more entries omitted")
    return "\n".join(lines)


def upsert_false_positive(path: Path, entry: dict[str, Any]) -> None:
    data = read_json(path, [])
    if not isinstance(data, list):
        data = []

    updated = False
    for i, item in enumerate(data):
        if not isinstance(item, dict):
            continue
        if item.get("fingerprint") == entry.get("fingerprint"):
            merged = dict(item)
            merged.update(entry)
            merged["updated_at"] = utc_now()
            data[i] = merged
            updated = True
            break

    if not updated:
        row = dict(entry)
        row.setdefault("created_at", utc_now())
        row["updated_at"] = utc_now()
        data.append(row)

    write_json(path, data)


def load_session() -> dict[str, Any]:
    value = read_json(SESSION_JSON, {})
    if not isinstance(value, dict):
        return {}
    return value


def save_session(patch: dict[str, Any]) -> dict[str, Any]:
    session = load_session()
    session.update(patch)
    write_json(SESSION_JSON, session)
    return session


def load_prompt(name: str) -> str:
    path = PROMPTS_DIR / name
    text = read_text(path)
    if not text:
        raise FileNotFoundError(f"prompt not found or empty: {path}")
    return text


def gather_rs_files() -> str:
    res = run_cmd(["find", ".", "-name", "*.rs"], cwd=REPO_ROOT, timeout=120)
    record_command(res, AGENT_COMMANDS_LOG)
    lines = sorted([x.strip() for x in res["stdout"].splitlines() if x.strip()])
    # Hard limit keeps prompt practical for bootstrap runs.
    if len(lines) > 4000:
        lines = lines[:4000]
        lines.append("# file list truncated at 4000 entries")
    return "\n".join(lines)


def build_scan_prompt(query: str, file_list: str, fp_summary: str) -> str:
    system = read_text(PROMPTS_DIR / "system.md")
    scan = load_prompt("scan.md")
    return (
        f"{system}\n\n"
        + scan.replace("{query}", query or "general bug scan")
        .replace("{file_list}", file_list)
        .replace("{known_false_positives}", fp_summary)
    )


def run_codex(prompt: str, *, timeout: int, prompt_path: Path | None = None, response_path: Path | None = None) -> dict[str, Any]:
    if prompt_path:
        prompt_path.parent.mkdir(parents=True, exist_ok=True)
        prompt_path.write_text(prompt, encoding="utf-8")

    result = run_cmd(CODEX_CMD + [prompt], cwd=REPO_ROOT, timeout=timeout, env=os.environ.copy())
    record_command(result, AGENT_COMMANDS_LOG)

    output = result["stdout"].strip()
    if not output:
        output = result["stderr"].strip()
    result["output"] = output

    if response_path:
        response_path.parent.mkdir(parents=True, exist_ok=True)
        response_path.write_text(output + "\n", encoding="utf-8")
    return result


def save_suspects(suspects: list[dict[str, Any]]) -> None:
    lines = [f"[{x['index']}] {x['file']}:{x['line']} - {x['desc']}" for x in suspects]
    SUSPECTS_TXT.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")
    write_json(SUSPECTS_JSON, suspects)


def load_suspects() -> list[dict[str, Any]]:
    suspects = read_json(SUSPECTS_JSON, [])
    if isinstance(suspects, list) and suspects:
        return [x for x in suspects if isinstance(x, dict)]
    return parse_suspects_lines(read_text(SUSPECTS_TXT), limit=100)


def find_suspect(suspect_idx: int) -> dict[str, Any]:
    suspects = load_suspects()
    for x in suspects:
        if int(x.get("index", -1)) == suspect_idx:
            return x
    raise ValueError(f"suspect #{suspect_idx} not found in {SUSPECTS_TXT}")


def read_code_snippet(file: str, line: int, context: int = 60) -> str:
    path = REPO_ROOT / file
    if not path.exists():
        return f"<missing file: {file}>"
    rows = path.read_text(encoding="utf-8", errors="replace").splitlines()
    start = max(line - context, 1)
    end = min(line + context, len(rows))
    out = []
    for no in range(start, end + 1):
        out.append(f"{no:>6}: {rows[no - 1]}")
    return "\n".join(out)


def ensure_case_dirs(case_id: str) -> Path:
    case_dir = CASES_DIR / case_id
    (case_dir / "prompts").mkdir(parents=True, exist_ok=True)
    (case_dir / "responses").mkdir(parents=True, exist_ok=True)
    return case_dir


def write_case_summary(case_dir: Path, lines: list[str]) -> None:
    (case_dir / "summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def extract_fix_target_path(raw: str) -> str | None:
    try:
        obj = extract_json_object(raw)
        patch = obj.get("patch")
        if isinstance(patch, str):
            m = DIFF_RE.search(patch)
            if m:
                return m.group(2).strip()
        file_path = obj.get("file")
        if isinstance(file_path, str) and file_path.strip():
            return file_path.strip()
    except ValueError:
        pass

    m = FILE_LINE_RE.search(raw)
    if m:
        return m.group(1).strip()
    return None


def extract_fix_commit_message(raw: str) -> str | None:
    try:
        obj = extract_json_object(raw)
        cm = obj.get("commit_message")
        if isinstance(cm, str) and cm.strip():
            return cm.strip()
    except ValueError:
        pass
    return None


def run_repro_script(script_content: str, script_path: Path, log_path: Path, timeout: int) -> dict[str, Any]:
    script_path.write_text(script_content, encoding="utf-8")
    script_path.chmod(0o755)
    res = run_cmd(["bash", str(script_path)], cwd=REPO_ROOT, timeout=timeout, env=os.environ.copy())
    log_path.write_text(
        (
            f"cmd={' '.join(res['cmd'])}\n"
            f"returncode={res['returncode']} timeout={res['timeout']} elapsed_sec={res['elapsed_sec']}\n"
            f"--- stdout ---\n{res['stdout']}\n"
            f"--- stderr ---\n{res['stderr']}\n"
        ),
        encoding="utf-8",
    )
    record_command(res, AGENT_COMMANDS_LOG)
    return res


def cmd_scan(args: argparse.Namespace) -> int:
    ensure_layout()
    query = " ".join(args.query).strip()
    file_list = gather_rs_files()
    false_positives = read_json(FALSE_POSITIVES_JSON, [])
    if not isinstance(false_positives, list):
        false_positives = []
    fp_summary = summarize_false_positives(false_positives, max_items=20)

    prompt = build_scan_prompt(query, file_list, fp_summary)
    response = run_codex(
        prompt,
        timeout=args.llm_timeout,
        prompt_path=WORK_DIR / "scan_prompt.txt",
        response_path=WORK_DIR / "scan_output_raw.txt",
    )
    if response["returncode"] != 0 and not response["output"]:
        print("scan failed: codex command returned non-zero and no output", file=sys.stderr)
        return 1

    suspects = parse_suspects_lines(response["output"], limit=args.limit)
    if not suspects:
        print("No suspects parsed from LLM output.")
        SUSPECTS_TXT.write_text("", encoding="utf-8")
        write_json(SUSPECTS_JSON, [])
        return 1

    save_suspects(suspects)
    save_session(
        {
            "last_scan_query": query,
            "last_scan_at": utc_now(),
            "last_scan_limit": args.limit,
            "last_suspects": [x["id"] for x in suspects],
        }
    )

    print(f"Scanning for: {query or 'general bug scan'}")
    print()
    for s in suspects:
        print(f"[{s['index']}] {s['file']}:{s['line']} - {s['desc']}")
    print()
    print(f"Saved to {SUSPECTS_TXT.relative_to(REPO_ROOT)}")
    return 0


def cmd_test(args: argparse.Namespace) -> int:
    ensure_layout()
    suspect = find_suspect(args.suspect_id)
    case_dir = ensure_case_dirs(suspect["id"])
    case_commands_log = case_dir / "commands.log"

    base_system = read_text(PROMPTS_DIR / "system.md")
    base_writer = read_text(PROMPTS_DIR / "write_test.md")
    base_template = load_prompt("test.md")
    code_snippet = read_code_snippet(suspect["file"], int(suspect["line"]))

    start = time.time()
    attempt = 0
    last_output = ""
    last_error = ""
    run_logs: list[dict[str, Any]] = []

    while attempt < args.max_attempts and (time.time() - start) < args.timeout_minutes * 60:
        attempt += 1
        elapsed = round(time.time() - start, 3)
        goal_text = (
            f"Goal: reproduce suspect {suspect['id']} with a deterministic failing test.\n"
            f"Suspect: {suspect['file']}:{suspect['line']} - {suspect['desc']}\n"
            "Oracle: test must fail on current code in target scenario.\n"
            f"Attempt: {attempt}\n"
            f"Elapsed seconds: {elapsed}\n"
        )
        (case_dir / "goal.md").write_text(goal_text, encoding="utf-8")

        feedback = ""
        if last_error:
            feedback = f"Last attempt failed because: {last_error}\n"

        prompt = (
            f"{base_system}\n\n{base_writer}\n\n"
            + base_template.replace("{suspect_id}", suspect["id"])
            .replace("{suspect_info}", f"{suspect['file']}:{suspect['line']} - {suspect['desc']}")
            .replace("{code_snippet}", code_snippet)
            .replace("{previous_failure}", feedback or "none")
        )

        prompt_path = case_dir / "prompts" / f"attempt-{attempt}.txt"
        response_path = case_dir / "responses" / f"attempt-{attempt}.txt"
        llm = run_codex(prompt, timeout=args.llm_timeout, prompt_path=prompt_path, response_path=response_path)
        record_command(llm, case_commands_log)
        last_output = llm["output"]

        attempt_row: dict[str, Any] = {
            "time": utc_now(),
            "attempt": attempt,
            "llm_returncode": llm["returncode"],
            "llm_elapsed_sec": llm["elapsed_sec"],
            "prompt_path": str(prompt_path.relative_to(REPO_ROOT)),
            "response_path": str(response_path.relative_to(REPO_ROOT)),
            "status": "unknown",
        }

        try:
            obj = extract_json_object(last_output)
            test_file_path = sanitize_repo_relative_path(str(obj["test_file_path"]))
            test_code = str(obj["test_code"])
            repro_script = str(obj["repro_script"])
            expected_failure = str(obj.get("expected_failure", "")).strip()
        except Exception as exc:  # noqa: BLE001
            last_error = f"invalid JSON output: {exc}"
            attempt_row["status"] = "invalid_output"
            attempt_row["error"] = last_error
            append_jsonl(case_dir / "attempts.jsonl", attempt_row)
            run_logs.append(attempt_row)
            continue

        target_path = REPO_ROOT / test_file_path
        target_path.parent.mkdir(parents=True, exist_ok=True)
        target_path.write_text(test_code, encoding="utf-8")

        repro_path = case_dir / f"repro-attempt-{attempt}.sh"
        run_log_path = case_dir / f"run-attempt-{attempt}.log"
        run_res = run_repro_script(repro_script, repro_path, run_log_path, timeout=args.test_timeout)
        record_command(run_res, case_commands_log)

        attempt_row.update(
            {
                "status": "ran_repro",
                "test_file_path": test_file_path,
                "expected_failure": expected_failure,
                "repro_script_path": str(repro_path.relative_to(REPO_ROOT)),
                "run_log_path": str(run_log_path.relative_to(REPO_ROOT)),
                "test_returncode": run_res["returncode"],
                "test_elapsed_sec": run_res["elapsed_sec"],
            }
        )

        if run_res["returncode"] != 0:
            attempt_row["status"] = "bug_reproduced"
            append_jsonl(case_dir / "attempts.jsonl", attempt_row)
            run_logs.append(attempt_row)
            TEST_OUTPUT_TXT.write_text(last_output + "\n", encoding="utf-8")
            save_session(
                {
                    "last_case_id": suspect["id"],
                    "last_suspect": suspect,
                    "last_test_file": test_file_path,
                    "last_test_status": "bug_reproduced",
                    "last_test_attempts": attempt,
                    "last_test_updated_at": utc_now(),
                }
            )
            write_case_summary(
                case_dir,
                [
                    f"# {suspect['id']} test summary",
                    f"- result: bug_reproduced",
                    f"- attempts: {attempt}",
                    f"- test file: {test_file_path}",
                    f"- last run log: {run_log_path.relative_to(REPO_ROOT)}",
                ],
            )
            print(f"Suspect {suspect['id']} reproduced as failing test.")
            print(f"Test file written: {test_file_path}")
            print(f"Run log: {run_log_path.relative_to(REPO_ROOT)}")
            print(f"Saved to {TEST_OUTPUT_TXT.relative_to(REPO_ROOT)}")
            return 0

        last_error = (
            "repro script exited with 0 (test did not fail as required); "
            "generate a stricter failing test for the exact suspect path."
        )
        attempt_row["status"] = "did_not_fail"
        attempt_row["error"] = last_error
        append_jsonl(case_dir / "attempts.jsonl", attempt_row)
        run_logs.append(attempt_row)

    total_elapsed = round(time.time() - start, 3)
    TEST_OUTPUT_TXT.write_text(last_output + "\n", encoding="utf-8")
    save_session(
        {
            "last_case_id": suspect["id"],
            "last_suspect": suspect,
            "last_test_status": "not_reproduced",
            "last_test_attempts": attempt,
            "last_test_elapsed_sec": total_elapsed,
            "last_test_updated_at": utc_now(),
        }
    )

    upsert_false_positive(
        FALSE_POSITIVES_JSON,
        {
            "suspect_id": suspect["id"],
            "file": suspect["file"],
            "line": suspect["line"],
            "desc": suspect["desc"],
            "fingerprint": suspect["fingerprint"],
            "reason": f"test stage could not reproduce failure after {attempt} attempts and {total_elapsed}s",
            "evidence_case_dir": str(case_dir.relative_to(REPO_ROOT)),
        },
    )

    write_case_summary(
        case_dir,
        [
            f"# {suspect['id']} test summary",
            f"- result: not_reproduced",
            f"- attempts: {attempt}",
            f"- elapsed_sec: {total_elapsed}",
            f"- reason: {last_error or 'no deterministic failing test was reproduced'}",
            f"- review_artifacts: {case_dir.relative_to(REPO_ROOT)}",
        ],
    )
    print(f"Suspect {suspect['id']} not reproduced after {attempt} attempts in {total_elapsed}s.")
    print(f"Recorded as non-bug candidate in {FALSE_POSITIVES_JSON.relative_to(REPO_ROOT)}")
    print(f"Review artifacts: {case_dir.relative_to(REPO_ROOT)}")
    return 0


def cmd_fix(args: argparse.Namespace) -> int:
    ensure_layout()
    session = load_session()
    suspect = session.get("last_suspect", {})
    if not TEST_OUTPUT_TXT.exists():
        print(f"missing {TEST_OUTPUT_TXT.relative_to(REPO_ROOT)}", file=sys.stderr)
        return 1

    test_output = read_text(TEST_OUTPUT_TXT)
    file = suspect.get("file")
    line = int(suspect.get("line", 1))
    code_snippet = read_code_snippet(file, line) if file else "<suspect file unknown>"

    system = read_text(PROMPTS_DIR / "system.md")
    fix_prompt_path = PROMPTS_DIR / "fix.simple.md"
    if not fix_prompt_path.exists():
        fix_prompt_path = PROMPTS_DIR / "fix.md"
    fix_template = read_text(fix_prompt_path)

    prompt = (
        f"{system}\n\n"
        + fix_template.replace("{test_code}", test_output).replace("{code_snippet}", code_snippet)
    )

    case_id = str(session.get("last_case_id", "S000"))
    case_dir = ensure_case_dirs(case_id)
    prompt_path = case_dir / "prompts" / "fix.txt"
    response_path = case_dir / "responses" / "fix.txt"
    res = run_codex(prompt, timeout=args.llm_timeout, prompt_path=prompt_path, response_path=response_path)
    record_command(res, case_dir / "commands.log")

    output = res["output"]
    FIX_OUTPUT_TXT.write_text(output + "\n", encoding="utf-8")
    target_path = extract_fix_target_path(output)
    commit_message = extract_fix_commit_message(output)

    session_patch: dict[str, Any] = {"last_fix_updated_at": utc_now()}
    if target_path:
        try:
            session_patch["last_fix_file"] = sanitize_repo_relative_path(target_path)
        except ValueError:
            session_patch["last_fix_file"] = target_path
    if commit_message:
        session_patch["last_fix_commit_message"] = commit_message
    save_session(session_patch)

    print("Suggested fix:")
    print(output)
    print()
    print(f"Saved to {FIX_OUTPUT_TXT.relative_to(REPO_ROOT)}")
    if target_path:
        print(f"Detected target file: {target_path}")
    return 0


def has_changes(path: str) -> bool:
    res = run_cmd(["git", "status", "--porcelain", "--", path], cwd=REPO_ROOT, timeout=30)
    return bool(res["stdout"].strip())


def commit_files(paths: list[str], subject: str, body: str) -> str:
    add_res = run_cmd(["git", "add", "--"] + paths, cwd=REPO_ROOT, timeout=30)
    record_command(add_res, AGENT_COMMANDS_LOG)
    if add_res["returncode"] != 0:
        raise RuntimeError(add_res["stderr"] or add_res["stdout"] or "git add failed")

    commit_res = run_cmd(
        ["git", "commit", "-s", "--only", "-m", subject, "-m", body, "--"] + paths,
        cwd=REPO_ROOT,
        timeout=120,
    )
    record_command(commit_res, AGENT_COMMANDS_LOG)
    if commit_res["returncode"] != 0:
        raise RuntimeError(commit_res["stderr"] or commit_res["stdout"] or "git commit failed")

    head = run_cmd(["git", "rev-parse", "--short", "HEAD"], cwd=REPO_ROOT, timeout=30)
    record_command(head, AGENT_COMMANDS_LOG)
    if head["returncode"] != 0:
        raise RuntimeError("failed to read commit hash")
    return head["stdout"].strip()


def cmd_commit(args: argparse.Namespace) -> int:
    ensure_layout()
    session = load_session()
    case_id = str(session.get("last_case_id", "S000"))
    suspect = session.get("last_suspect", {})

    test_file = session.get("last_test_file")
    fix_file = session.get("last_fix_file") or suspect.get("file")
    fix_commit_message = session.get("last_fix_commit_message")

    commits: list[tuple[str, str]] = []

    if test_file and has_changes(test_file):
        subject = f"test(agent): add regression test for {case_id}"
        body = (
            f"Generated repro test for suspect {case_id}.\n"
            f"Source: {suspect.get('file', '<unknown>')}:{suspect.get('line', '?')}\n\n"
            "Co-Authored-By: Codex <codex@openai.com>"
        )
        sha = commit_files([test_file], subject, body)
        commits.append((sha, subject))

    if fix_file and has_changes(str(fix_file)):
        if fix_commit_message:
            lines = [x.strip() for x in fix_commit_message.splitlines() if x.strip()]
            subject = lines[0]
            body = "\n".join(lines[1:]).strip()
        else:
            subject = f"fix(agent): fix suspect {case_id}"
            body = (
                f"Apply minimal fix for suspect {case_id}.\n"
                f"Target: {fix_file}\n\n"
                "Co-Authored-By: Codex <codex@openai.com>"
            )
        if "Co-Authored-By:" not in body:
            body = body + ("\n\n" if body else "") + "Co-Authored-By: Codex <codex@openai.com>"
        sha = commit_files([str(fix_file)], subject, body)
        commits.append((sha, subject))

    if not commits:
        print("No tracked changes detected in session target files; nothing committed.")
        return 1

    print(f"Created {len(commits)} commit(s):")
    for sha, subject in commits:
        print(f"  {sha} {subject}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="agent", description="Minimal agent test framework")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_scan = sub.add_parser("scan", help="Find suspects")
    p_scan.add_argument("query", nargs="*", help="Optional natural-language query")
    p_scan.add_argument("--limit", type=int, default=5)
    p_scan.add_argument("--llm-timeout", type=int, default=1200)
    p_scan.set_defaults(func=cmd_scan)

    p_test = sub.add_parser("test", help="Generate + run failing test for one suspect")
    p_test.add_argument("suspect_id", type=int)
    p_test.add_argument("--max-attempts", type=int, default=6)
    p_test.add_argument("--timeout-minutes", type=int, default=10)
    p_test.add_argument("--llm-timeout", type=int, default=1200)
    p_test.add_argument("--test-timeout", type=int, default=1200)
    p_test.set_defaults(func=cmd_test)

    p_fix = sub.add_parser("fix", help="Suggest fix using last test output")
    p_fix.add_argument("--llm-timeout", type=int, default=1200)
    p_fix.set_defaults(func=cmd_fix)

    p_commit = sub.add_parser("commit", help="Commit test/fix changes for current session")
    p_commit.set_defaults(func=cmd_commit)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
