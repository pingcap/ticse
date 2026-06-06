#!/usr/bin/env python3
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import secrets
import shutil
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, Future
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


REPO_ROOT = Path(__file__).resolve().parents[3]
AGENT_ROOT = REPO_ROOT / "tests" / "agent"
PROMPTS_DIR = AGENT_ROOT / "prompts"
WORK_DIR = AGENT_ROOT / "work"
CASES_DIR = WORK_DIR / "cases"
SCANS_DIR = WORK_DIR / "scans"
KNOWLEDGE_DIR = AGENT_ROOT / "knowledge"

# Legacy paths retained only for backward compatibility reads.
SUSPECTS_TXT = WORK_DIR / "suspects.txt"
SUSPECTS_JSON = WORK_DIR / "suspects.json"
TEST_OUTPUT_TXT = WORK_DIR / "test_output.txt"
FIX_OUTPUT_TXT = WORK_DIR / "fix_output.txt"
LEGACY_SESSION_JSON = WORK_DIR / "session.json"
SESSION_LOG_JSONL = WORK_DIR / "session.jsonl"
FALSE_POSITIVES_JSON = KNOWLEDGE_DIR / "false_positives.json"
REVIEWS_DIR = WORK_DIR / "reviews"
REVIEWS_SIMPLE_DIR = REVIEWS_DIR / "simple"
REVIEWS_ADVERSARIAL_DIR = REVIEWS_DIR / "adversarial"
REVIEW_INDEX_MD = REVIEWS_DIR / "index.md"
AGENT_COMMANDS_LOG = WORK_DIR / "commands.log"

SUPPORTED_MODELS = ("claude", "codex")
DEFAULT_MODEL_PROVIDER = "claude"

SUSPECT_LINE_RE = re.compile(r"^\[(\d+)\]\s+`?(.+?):(\d+)`?\s*-\s*(.+)$")
FILE_LINE_RE = re.compile(r"^File:\s*(.+?)\s*$", re.IGNORECASE | re.MULTILINE)
DIFF_RE = re.compile(r"^diff --git a/(.+?) b/(.+?)$", re.MULTILINE)
VERDICT_RE = re.compile(r"^Verdict:\s*(accept|reject)\s*$", re.IGNORECASE | re.MULTILINE)
CONFIDENCE_RE = re.compile(r"^Confidence:\s*(high|medium|low)\s*$", re.IGNORECASE | re.MULTILINE)
REASONING_RE = re.compile(r"^Reasoning:\s*(.+)$", re.IGNORECASE | re.MULTILINE)
DEPRECATED_COMPONENT_PREFIXES = (
    "components/raftstore/",
    "components/raftstore-v2/",
    "components/raft_log_engine/",
)


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def utc_compact_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%f")[:-3] + "Z"


def display_path(path: Path) -> str:
    try:
        return str(path.relative_to(REPO_ROOT))
    except ValueError:
        return str(path)


def slugify(text: str, *, fallback: str = "default") -> str:
    raw = text.strip().lower()
    raw = re.sub(r"[^a-z0-9]+", "-", raw)
    raw = raw.strip("-")
    if not raw:
        return fallback
    return raw[:80]


def make_run_id(prefix: str) -> str:
    return f"{prefix}-{utc_compact_now()}-{secrets.token_hex(2)}"


def normalize_model_provider(model: str | None) -> str:
    raw = (model or "").strip().lower()
    if raw in SUPPORTED_MODELS:
        return raw
    return DEFAULT_MODEL_PROVIDER


def llm_base_cmd(model: str, *, claude_model: str | None = None) -> list[str]:
    provider = normalize_model_provider(model)
    if provider == "codex":
        codex_model = os.environ.get("AGENT_CODEX_MODEL", "gpt-5.3-codex")
        reasoning = os.environ.get("AGENT_CODEX_REASONING_EFFORT", "xhigh")
        return ["codex", "exec", "-m", codex_model, "-c", f"model_reasoning_effort={reasoning}"]

    resolved = claude_model or os.environ.get("AGENT_CLAUDE_MODEL", "opus")
    return ["claude", "-p", "--model", resolved, "--output-format", "stream-json", "--verbose"]


def llm_cmd(model: str, prompt: str, *, claude_model: str | None = None) -> list[str]:
    return llm_base_cmd(model, claude_model=claude_model) + [prompt]


def normalize_campaign_id(campaign: str | None, query: str) -> str:
    if campaign and campaign.strip():
        raw = campaign.strip()
        if raw.upper().startswith("SC-"):
            raw = raw[3:]
        return f"SC-{slugify(raw)}"
    return f"SC-{slugify(query or 'general-bug-scan', fallback='general-bug-scan')}"


def case_id_from_suspect(suspect: dict[str, Any]) -> str:
    file = str(suspect.get("file", "")).strip()
    line = int(suspect.get("line", 0))
    if not file or line <= 0:
        fp = str(suspect.get("fingerprint", "")).strip() or fingerprint(
            str(suspect.get("file", "")), int(suspect.get("line", 0)), str(suspect.get("desc", ""))
        )
        return f"C-{fp}"
    fp = hashlib.sha1(f"{file}:{line}".encode("utf-8")).hexdigest()[:12]
    return f"C-{fp}"


def normalize_scan_path(path: str) -> str:
    p = path.strip().replace("\\", "/")
    if not p:
        return ""
    if p.startswith("./"):
        return p
    return f"./{p}"


def should_exclude_scan_path(path: str) -> bool:
    normalized = path.strip().replace("\\", "/").lstrip("./").lower()
    for prefix in DEPRECATED_COMPONENT_PREFIXES:
        p = prefix.lower()
        if normalized == p.rstrip("/") or normalized.startswith(p):
            return True
    return False


def filter_scan_files(paths: list[str]) -> list[str]:
    seen: set[str] = set()
    filtered: list[str] = []
    for raw in paths:
        norm = normalize_scan_path(raw)
        if not norm or not norm.endswith(".rs"):
            continue
        if should_exclude_scan_path(norm):
            continue
        if norm in seen:
            continue
        seen.add(norm)
        filtered.append(norm)
    return sorted(filtered)


def is_safe_test_output_path(test_file_path: str, suspect_file: str | None) -> tuple[bool, str]:
    norm = test_file_path.strip().replace("\\", "/")
    if not norm:
        return False, "empty test_file_path"
    if norm == (suspect_file or "").strip().replace("\\", "/"):
        return False, "test_file_path points to suspect source file"
    if "/src/" in f"/{norm}/":
        return False, "test_file_path points to production src/ path"
    allowed = norm.startswith("tests/") or bool(re.match(r"^components/[^/]+/tests/", norm))
    if not allowed:
        return False, "test_file_path must be under tests/ or components/.../tests/"
    return True, ""


def resolve_session_path(raw_path: str | None) -> Path | None:
    if not raw_path:
        return None
    p = Path(raw_path)
    if p.is_absolute():
        return p
    return (REPO_ROOT / p).resolve()


def ensure_layout() -> None:
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    CASES_DIR.mkdir(parents=True, exist_ok=True)
    SCANS_DIR.mkdir(parents=True, exist_ok=True)
    KNOWLEDGE_DIR.mkdir(parents=True, exist_ok=True)
    REVIEWS_DIR.mkdir(parents=True, exist_ok=True)
    REVIEWS_SIMPLE_DIR.mkdir(parents=True, exist_ok=True)
    REVIEWS_ADVERSARIAL_DIR.mkdir(parents=True, exist_ok=True)
    if not FALSE_POSITIVES_JSON.exists():
        FALSE_POSITIVES_JSON.write_text("[]\n", encoding="utf-8")
    # Migrate legacy review_index.md to unified location.
    legacy_review_index = WORK_DIR / "review_index.md"
    if legacy_review_index.exists() and not REVIEW_INDEX_MD.exists():
        shutil.copy2(str(legacy_review_index), str(REVIEW_INDEX_MD))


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


def extract_text_from_stream_json(raw: str) -> str:
    """Extract final text result from Claude CLI stream-json NDJSON output."""
    for line in reversed(raw.splitlines()):
        line = line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue
        if obj.get("type") == "result" and isinstance(obj.get("result"), str):
            return obj["result"]
    return raw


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

    def _try_parse_json_array(text: str) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        try:
            parsed = json.loads(text)
            if isinstance(parsed, list):
                for item in parsed:
                    if not isinstance(item, dict):
                        continue
                    file = str(item.get("file", "")).strip()
                    line_no = int(item.get("line", 0))
                    desc = str(item.get("hypothesis", "") or item.get("notes", "") or item.get("symbol", "")).strip()
                    if file and line_no > 0:
                        results.append({"file": file, "line": line_no, "desc": desc or "suspicious location"})
        except (json.JSONDecodeError, ValueError, TypeError):
            pass
        return results

    # Try parsing entire raw text as JSON array.
    suspects = _try_parse_json_array(raw)

    # If that fails, try to find a JSON array embedded in the text (e.g. inside ```json blocks or inline).
    if not suspects:
        decoder = json.JSONDecoder()
        for i, ch in enumerate(raw):
            if ch != "[":
                continue
            try:
                value, end = decoder.raw_decode(raw[i:])
            except json.JSONDecodeError:
                continue
            if isinstance(value, list) and value:
                suspects = _try_parse_json_array(json.dumps(value))
                if suspects:
                    break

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
        fp = fingerprint(item["file"], int(item["line"]), item["desc"])
        case_id = case_id_from_suspect(item)
        final.append(
            {
                "index": idx,
                "id": f"S{idx:03d}",
                "file": item["file"],
                "line": int(item["line"]),
                "desc": item["desc"],
                "fingerprint": fp,
                "case_id": case_id,
            }
        )
    return final


def renumber_suspects(suspects: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for idx, item in enumerate(suspects, start=1):
        row = dict(item)
        row["index"] = idx
        row["id"] = f"S{idx:03d}"
        out.append(row)
    return out


def fingerprint(file: str, line: int, desc: str) -> str:
    raw = f"{file}:{line}:{desc}".encode("utf-8")
    return hashlib.sha1(raw).hexdigest()[:12]


def summarize_false_positives(entries: list[dict[str, Any]], max_items: int = 0) -> str:
    if not entries:
        return "Known non-bug patterns to avoid repeating:\n- none recorded yet."
    lines = ["Known non-bug patterns to avoid repeating:"]
    items = entries if max_items <= 0 else entries[:max_items]
    for item in items:
        suspect_id = item.get("suspect_id", "S???")
        file = item.get("file", "<unknown>")
        line = item.get("line", "?")
        reason = item.get("reason", "no reason")
        fp = item.get("fingerprint", "n/a")
        lines.append(f"- {suspect_id} {file}:{line} fingerprint={fp} reason={reason}")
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
    state: dict[str, Any] = {}
    if SESSION_LOG_JSONL.exists():
        for line in SESSION_LOG_JSONL.read_text(encoding="utf-8").splitlines():
            raw = line.strip()
            if not raw:
                continue
            try:
                row = json.loads(raw)
            except json.JSONDecodeError:
                continue
            patch = row.get("patch")
            if isinstance(patch, dict):
                state.update(patch)
        return state

    # Backward compatibility with old single-file session snapshots.
    value = read_json(LEGACY_SESSION_JSON, {})
    if isinstance(value, dict):
        return value
    return {}


def save_session(patch: dict[str, Any]) -> dict[str, Any]:
    session = load_session()
    session.update(patch)
    append_jsonl(
        SESSION_LOG_JSONL,
        {
            "time": utc_now(),
            "patch": patch,
        },
    )
    return session


def ensure_campaign_dir(campaign_id: str, query: str, limit: int, model: str) -> Path:
    campaign_dir = SCANS_DIR / campaign_id
    runs_dir = campaign_dir / "runs"
    runs_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = campaign_dir / "manifest.json"
    normalized_model = normalize_model_provider(model)
    if not manifest_path.exists():
        write_json(
            manifest_path,
            {
                "campaign_id": campaign_id,
                "created_at": utc_now(),
                "default_query": query,
                "default_limit": limit,
                "default_model_provider": normalized_model,
                "model_cmd": llm_base_cmd(normalized_model),
            },
        )
    else:
        # Keep query/limit stable, but allow default model upgrade in place.
        manifest = read_json(manifest_path, {})
        if isinstance(manifest, dict) and not manifest.get("default_model_provider"):
            manifest["default_model_provider"] = normalized_model
            manifest["model_cmd"] = llm_base_cmd(normalized_model)
            write_json(manifest_path, manifest)
    return campaign_dir


def create_scan_run_dir(campaign_id: str) -> tuple[str, Path]:
    run_id = make_run_id("scan")
    run_dir = SCANS_DIR / campaign_id / "runs" / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    return run_id, run_dir


def save_scan_artifacts(run_dir: Path, suspects: list[dict[str, Any]]) -> tuple[Path, Path]:
    lines = [f"[{x['index']}] {x['file']}:{x['line']} - {x['desc']}" for x in suspects]
    suspects_txt = run_dir / "suspects.txt"
    suspects_json = run_dir / "suspects.json"
    suspects_txt.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")
    write_json(suspects_json, suspects)
    return suspects_txt, suspects_json


def append_campaign_suspects(campaign_dir: Path, run_id: str, query: str, suspects: list[dict[str, Any]]) -> None:
    jsonl = campaign_dir / "suspects.jsonl"
    now = utc_now()
    for suspect in suspects:
        append_jsonl(
            jsonl,
            {
                "time": now,
                "run_id": run_id,
                "query": query,
                "index": suspect["index"],
                "id": suspect["id"],
                "case_id": suspect.get("case_id") or case_id_from_suspect(suspect),
                "file": suspect["file"],
                "line": suspect["line"],
                "desc": suspect["desc"],
                "fingerprint": suspect["fingerprint"],
            },
        )


def ensure_case_dirs(case_id: str) -> Path:
    case_dir = CASES_DIR / case_id
    for name in ("scans", "tests", "fixes", "commits"):
        (case_dir / name).mkdir(parents=True, exist_ok=True)
    return case_dir


def upsert_case_metadata(case_dir: Path, suspect: dict[str, Any]) -> None:
    case_json = case_dir / "case.json"
    existing = read_json(case_json, {})
    if not isinstance(existing, dict):
        existing = {}
    existing.setdefault("case_id", suspect.get("case_id") or case_id_from_suspect(suspect))
    existing.setdefault("fingerprint", suspect.get("fingerprint"))
    existing.setdefault("first_seen_at", utc_now())
    existing["last_seen_at"] = utc_now()
    existing["file"] = suspect.get("file")
    existing["line"] = suspect.get("line")
    existing["desc"] = suspect.get("desc")
    existing["seen_count"] = int(existing.get("seen_count", 0)) + 1
    write_json(case_json, existing)


def append_case_scan_observation(case_dir: Path, suspect: dict[str, Any], campaign_id: str, run_id: str, query: str) -> None:
    observation = {
        "time": utc_now(),
        "campaign_id": campaign_id,
        "run_id": run_id,
        "query": query,
        "index": suspect["index"],
        "id": suspect["id"],
        "case_id": suspect.get("case_id") or case_id_from_suspect(suspect),
        "file": suspect["file"],
        "line": suspect["line"],
        "desc": suspect["desc"],
        "fingerprint": suspect["fingerprint"],
    }
    append_jsonl(case_dir / "observed_in.jsonl", observation)
    write_json(case_dir / "scans" / f"{run_id}.json", observation)


def load_prompt(name: str) -> str:
    path = PROMPTS_DIR / name
    text = read_text(path)
    if not text:
        raise FileNotFoundError(f"prompt not found or empty: {path}")
    return text


def build_scan_prompt(query: str, fp_summary: str) -> str:
    system = read_text(PROMPTS_DIR / "system.md")
    scan = load_prompt("scan.md")
    return (
        f"{system}\n\n"
        + scan.replace("{query}", query or "general bug scan")
        .replace("{known_false_positives}", fp_summary)
    )


def build_review_prompt(suspect: dict[str, Any], code_snippet: str, fp_summary: str) -> str:
    system = read_text(PROMPTS_DIR / "system.md")
    review = load_prompt("review_scan.md")
    suspect_info = f"{suspect['file']}:{suspect['line']} - {suspect['desc']}"
    return (
        f"{system}\n\n"
        + review.replace("{suspect_info}", suspect_info)
        .replace("{code_snippet}", code_snippet)
        .replace("{context_lines}", "120")
        .replace("{known_false_positives}", fp_summary)
    )


def parse_review_verdict(raw: str) -> dict[str, str]:
    text = extract_text_from_stream_json(raw) if raw.lstrip().startswith("{") else raw
    verdict_m = VERDICT_RE.search(text)
    confidence_m = CONFIDENCE_RE.search(text)
    reasoning_m = REASONING_RE.search(text)
    return {
        "verdict": verdict_m.group(1).lower() if verdict_m else "reject",
        "confidence": confidence_m.group(1).lower() if confidence_m else "low",
        "reasoning": reasoning_m.group(1).strip() if reasoning_m else "failed to parse review output",
    }


_REVIEW_HEADING_RE = re.compile(r"^###\s+(accept|reject)\s+.+?:(\d+)\s*$", re.IGNORECASE)
_REVIEW_FIELD_RE = re.compile(r"^-\s+\*\*(\w+):\*\*\s+(.+)$")


def read_review_index() -> dict[str, dict[str, Any]]:
    """Parse review_index.md section format into {fingerprint: {verdict, ...}}."""
    text = read_text(REVIEW_INDEX_MD)
    if not text:
        return {}
    index: dict[str, dict[str, Any]] = {}
    current: dict[str, Any] = {}
    for line in text.splitlines():
        heading = _REVIEW_HEADING_RE.match(line.strip())
        if heading:
            if current.get("fingerprint"):
                index[current["fingerprint"]] = current
            verdict = heading.group(1).lower()
            # Extract file:line from heading after "verdict — "
            after_dash = line.split("—", 1)
            file_line = after_dash[1].strip() if len(after_dash) > 1 else ""
            parts = file_line.rsplit(":", 1)
            current = {
                "verdict": verdict,
                "file": parts[0].strip() if parts else "",
                "line": int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 0,
            }
            continue
        field = _REVIEW_FIELD_RE.match(line.strip())
        if field and current:
            key = field.group(1).lower()
            val = field.group(2).strip()
            if key == "fingerprint":
                current["fingerprint"] = val
            elif key == "suspect":
                current["desc"] = val
            elif key == "confidence":
                current["confidence"] = val
            elif key == "reasoning":
                current["reasoning"] = val
            elif key == "reviewed":
                current["reviewed_at"] = val
    if current.get("fingerprint"):
        index[current["fingerprint"]] = current
    return index


def update_review_index(fp: str, entry: dict[str, Any]) -> None:
    index = read_review_index()
    reviewed_at = entry.get("reviewed_at", utc_now())
    if isinstance(reviewed_at, str) and len(reviewed_at) > 19:
        reviewed_at = reviewed_at[:19].replace("T", " ")
    index[fp] = {
        "verdict": entry.get("verdict", "reject"),
        "file": entry.get("file", ""),
        "line": entry.get("line", 0),
        "desc": str(entry.get("desc", "")).replace("\n", " "),
        "confidence": entry.get("confidence", ""),
        "reasoning": str(entry.get("reasoning", "")).replace("\n", " "),
        "reviewed_at": reviewed_at,
        "fingerprint": fp,
    }
    lines = ["# Review Index"]
    for fingerprint, row in index.items():
        v = row["verdict"]
        f = row["file"]
        ln = row["line"]
        d = row.get("desc", "")
        c = row.get("confidence", "")
        r = row.get("reasoning", "")
        t = row.get("reviewed_at", "")
        lines.append("")
        lines.append(f"### {v} — {f}:{ln}")
        lines.append(f"- **Suspect:** {d}")
        lines.append(f"- **Confidence:** {c}")
        lines.append(f"- **Reasoning:** {r}")
        lines.append(f"- **Fingerprint:** {fingerprint}")
        lines.append(f"- **Reviewed:** {t}")
    REVIEW_INDEX_MD.write_text("\n".join(lines) + "\n", encoding="utf-8")


def lookup_review_verdict(fp: str) -> str | None:
    entry = read_review_index().get(fp)
    if entry is None:
        return None
    return entry.get("verdict")


def _stream_pipe_to_memory_and_file(
    pipe: Any,
    sink: Any,
    sink_lock: threading.Lock,
    chunks: list[str],
) -> None:
    for chunk in iter(pipe.readline, ""):
        if not chunk:
            break
        chunks.append(chunk)
        with sink_lock:
            sink.write(chunk)
            sink.flush()


def run_codex(
    prompt: str,
    *,
    timeout: int,
    model: str,
    claude_model: str | None = None,
    prompt_path: Path | None = None,
    response_path: Path | None = None,
) -> dict[str, Any]:
    if prompt_path:
        prompt_path.parent.mkdir(parents=True, exist_ok=True)
        prompt_path.write_text(prompt, encoding="utf-8")

    if response_path:
        response_path.parent.mkdir(parents=True, exist_ok=True)
    else:
        response_path = WORK_DIR / "response.tmp.txt"
        response_path.parent.mkdir(parents=True, exist_ok=True)

    cmd = llm_cmd(model, prompt, claude_model=claude_model)
    env = os.environ.copy()
    start = time.time()
    stdout_chunks: list[str] = []
    stderr_chunks: list[str] = []
    timed_out = False

    with response_path.open("w", encoding="utf-8") as sink:
        proc = subprocess.Popen(
            cmd,
            cwd=str(REPO_ROOT),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
            env=env,
        )

        sink_lock = threading.Lock()
        t_out = threading.Thread(
            target=_stream_pipe_to_memory_and_file,
            args=(proc.stdout, sink, sink_lock, stdout_chunks),  # type: ignore[arg-type]
            daemon=True,
        )
        t_err = threading.Thread(
            target=_stream_pipe_to_memory_and_file,
            args=(proc.stderr, sink, sink_lock, stderr_chunks),  # type: ignore[arg-type]
            daemon=True,
        )
        t_out.start()
        t_err.start()

        try:
            proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            timed_out = True
            proc.kill()
            proc.wait()

        t_out.join(timeout=5)
        t_err.join(timeout=5)

    elapsed = round(time.time() - start, 3)
    stdout_text = "".join(stdout_chunks)
    stderr_text = "".join(stderr_chunks)
    returncode = 124 if timed_out else int(proc.returncode)
    if timed_out:
        stderr_text = (stderr_text + "\ncommand timed out").strip() + "\n"

    result = {
        "cmd": cmd,
        "returncode": returncode,
        "stdout": stdout_text,
        "stderr": stderr_text,
        "elapsed_sec": elapsed,
        "timeout": timed_out,
    }
    record_command(result, AGENT_COMMANDS_LOG)

    output = extract_text_from_stream_json(stdout_text.strip())
    if not output:
        output = stderr_text.strip()
    result["output"] = output
    return result


def load_suspects(*, scan: str | None = None) -> list[dict[str, Any]]:
    # If --scan is given, load from that campaign directly.
    if scan:
        campaign_id = normalize_campaign_id(scan, "")
        campaign_dir = SCANS_DIR / campaign_id
        # Try latest run in this campaign.
        runs_dir = campaign_dir / "runs"
        if runs_dir.exists():
            runs = sorted(runs_dir.iterdir(), key=lambda x: x.stat().st_mtime, reverse=True)
            for run_dir in runs:
                json_path = run_dir / "suspects.json"
                if json_path.exists():
                    suspects = read_json(json_path, [])
                    if isinstance(suspects, list) and suspects:
                        return [x for x in suspects if isinstance(x, dict)]
        raise ValueError(f"no suspects found in campaign {campaign_id}")

    session = load_session()
    suspects_path = resolve_session_path(session.get("last_scan_suspects_json"))
    if suspects_path and suspects_path.exists():
        suspects = read_json(suspects_path, [])
        if isinstance(suspects, list) and suspects:
            return [x for x in suspects if isinstance(x, dict)]

    # Fallback: latest run in scans hierarchy.
    latest_runs = sorted(SCANS_DIR.glob("SC-*/runs/*"), key=lambda x: x.stat().st_mtime, reverse=True)
    for run_dir in latest_runs:
        candidates = [run_dir / "suspects.json", run_dir / "suspects.txt"]
        json_path = candidates[0]
        if json_path.exists():
            suspects = read_json(json_path, [])
            if isinstance(suspects, list) and suspects:
                return [x for x in suspects if isinstance(x, dict)]
        txt_path = candidates[1]
        if txt_path.exists():
            parsed = parse_suspects_lines(read_text(txt_path), limit=100)
            if parsed:
                return parsed

    # Legacy fallback to old root-level snapshot files.
    suspects = read_json(SUSPECTS_JSON, [])
    if isinstance(suspects, list) and suspects:
        return [x for x in suspects if isinstance(x, dict)]
    return parse_suspects_lines(read_text(SUSPECTS_TXT), limit=100)


def _find_suspect_by_case_id(case_id: str) -> dict[str, Any]:
    """Look up suspect by case_id (C-xxx) from cases/ directory."""
    case_dir = CASES_DIR / case_id
    case_json = case_dir / "case.json"
    if not case_json.exists():
        raise ValueError(f"case not found: {case_id} (looked in {display_path(case_dir)})")
    meta = read_json(case_json, {})
    if not isinstance(meta, dict) or not meta.get("file"):
        raise ValueError(f"case metadata incomplete: {display_path(case_json)}")
    return {
        "index": 0,
        "id": case_id,
        "file": meta["file"],
        "line": int(meta.get("line", 0)),
        "desc": meta.get("desc", ""),
        "fingerprint": meta.get("fingerprint", ""),
        "case_id": case_id,
    }


def find_suspect(suspect_ref: str | int, *, scan: str | None = None) -> dict[str, Any]:
    ref = str(suspect_ref).strip()
    # Case B: case_id format (C-xxx).
    if ref.upper().startswith("C-"):
        return _find_suspect_by_case_id(ref)
    # Case A: numeric index, optionally scoped to a campaign.
    try:
        idx = int(ref)
    except ValueError:
        raise ValueError(f"invalid suspect reference: {ref!r} (expected integer or C-<hash>)")
    suspects = load_suspects(scan=scan)
    for x in suspects:
        if int(x.get("index", -1)) == idx:
            return x
    if scan:
        raise ValueError(f"suspect #{idx} not found in campaign {scan}")
    session = load_session()
    suspect_source = resolve_session_path(session.get("last_scan_suspects_json")) or SUSPECTS_TXT
    raise ValueError(f"suspect #{idx} not found in {display_path(suspect_source)}")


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
    args.model = normalize_model_provider(getattr(args, "model", None))
    campaign_id = normalize_campaign_id(getattr(args, "campaign", None), query)
    campaign_dir = ensure_campaign_dir(campaign_id, query, args.limit, args.model)
    scan_run_id, scan_run_dir = create_scan_run_dir(campaign_id)
    print(f"Scan run dir: {display_path(scan_run_dir)}")
    print(f"Live response file: {display_path(scan_run_dir / 'response.txt')}")

    false_positives = read_json(FALSE_POSITIVES_JSON, [])
    if not isinstance(false_positives, list):
        false_positives = []
    fp_summary = summarize_false_positives(false_positives)

    prompt = build_scan_prompt(query, fp_summary)
    response = run_codex(
        prompt,
        timeout=args.llm_timeout,
        model=args.model,
        claude_model=getattr(args, "claude_model", None),
        prompt_path=scan_run_dir / "prompt.txt",
        response_path=scan_run_dir / "response.txt",
    )
    if response["returncode"] != 0 and not response["output"]:
        print("scan failed: codex command returned non-zero and no output", file=sys.stderr)
        return 1

    suspects = parse_suspects_lines(response["output"], limit=args.limit)
    suspects = [x for x in suspects if not should_exclude_scan_path(str(x.get("file", "")))]
    suspects = renumber_suspects(suspects)
    run_meta = {
        "run_id": scan_run_id,
        "campaign_id": campaign_id,
        "model_provider": args.model,
        "model_cmd": llm_base_cmd(args.model),
        "query": query or "general bug scan",
        "limit": args.limit,
        "created_at": utc_now(),
        "suspect_count": len(suspects),
    }
    write_json(scan_run_dir / "meta.json", run_meta)

    if not suspects:
        print("No suspects parsed from LLM output.")
        append_jsonl(
            campaign_dir / "suspects.jsonl",
            {
                "time": utc_now(),
                "run_id": scan_run_id,
                "campaign_id": campaign_id,
                "query": query,
                "status": "empty",
            },
        )
        return 1

    suspects_txt, suspects_json = save_scan_artifacts(scan_run_dir, suspects)
    append_campaign_suspects(campaign_dir, scan_run_id, query, suspects)

    for suspect in suspects:
        case_id = suspect.get("case_id") or case_id_from_suspect(suspect)
        case_dir = ensure_case_dirs(case_id)
        upsert_case_metadata(case_dir, suspect)
        append_case_scan_observation(case_dir, suspect, campaign_id, scan_run_id, query)

    save_session(
        {
            "last_scan_query": query,
            "last_scan_at": utc_now(),
            "last_scan_limit": args.limit,
            "last_suspects": [x["id"] for x in suspects],
            "last_scan_campaign_id": campaign_id,
            "last_scan_run_id": scan_run_id,
            "last_scan_model_provider": args.model,
            "last_scan_suspects_json": str(suspects_json),
            "last_scan_suspects_txt": str(suspects_txt),
        }
    )

    print(f"Scanning for: {query or 'general bug scan'}")
    print()
    for s in suspects:
        print(f"[{s['index']}] {s['file']}:{s['line']} - {s['desc']}")
    print()
    print(f"Campaign: {campaign_id}")
    print(f"Model: {args.model}")
    print(f"Run ID: {scan_run_id}")
    print(f"Saved suspects to {display_path(suspects_txt)}")
    return 0


def cmd_review_scan(args: argparse.Namespace) -> int:
    ensure_layout()
    args.model = normalize_model_provider(getattr(args, "model", None))
    suspect = find_suspect(args.suspect_id, scan=getattr(args, "scan", None))
    fp = suspect.get("fingerprint") or fingerprint(suspect["file"], int(suspect["line"]), suspect["desc"])

    # Auto carry-over: check global review index.
    existing_verdict = lookup_review_verdict(fp)
    if existing_verdict:
        print(f"Suspect {suspect['id']} already reviewed: {existing_verdict} (fingerprint={fp})")
        print("Re-reviewing...")

    # File pre-check: auto-reject if file missing.
    suspect_path = REPO_ROOT / suspect["file"]
    if not suspect_path.exists():
        verdict_data = {
            "suspect_id": suspect["id"],
            "fingerprint": fp,
            "file": suspect["file"],
            "line": suspect["line"],
            "verdict": "reject",
            "confidence": "high",
            "reasoning": f"file does not exist: {suspect['file']}",
            "reviewed_at": utc_now(),
            "auto_rejected": True,
        }
        update_review_index(fp, verdict_data)
        upsert_false_positive(FALSE_POSITIVES_JSON, {
            "suspect_id": suspect["id"],
            "file": suspect["file"],
            "line": suspect["line"],
            "desc": suspect["desc"],
            "fingerprint": fp,
            "reason": f"review_scan auto-reject: file does not exist",
        })
        print(f"Auto-rejected: file does not exist: {suspect['file']}")
        # Save to scan run dir if available.
        session = load_session()
        scan_run_dir_str = session.get("last_scan_run_dir") or ""
        if scan_run_dir_str:
            scan_run_dir = Path(scan_run_dir_str)
        else:
            run_id = session.get("last_scan_run_id", "")
            campaign_id = session.get("last_scan_campaign_id", "")
            scan_run_dir = SCANS_DIR / campaign_id / "runs" / run_id if campaign_id and run_id else None
        if scan_run_dir and scan_run_dir.exists():
            reviews_dir = scan_run_dir / "reviews"
            reviews_dir.mkdir(parents=True, exist_ok=True)
            write_json(reviews_dir / f"{suspect['id']}.json", verdict_data)
        return 0

    # Build review prompt.
    code_snippet = read_code_snippet(suspect["file"], int(suspect["line"]), context=60)
    false_positives = read_json(FALSE_POSITIVES_JSON, [])
    if not isinstance(false_positives, list):
        false_positives = []
    fp_summary = summarize_false_positives(false_positives)
    prompt = build_review_prompt(suspect, code_snippet, fp_summary)

    # Resolve scan run dir for backward-compat copy.
    session = load_session()
    scan_run_id = session.get("last_scan_run_id", "")
    campaign_id = session.get("last_scan_campaign_id", "")
    scan_run_reviews_dir: Path | None = None
    if campaign_id and scan_run_id:
        scan_run_reviews_dir = SCANS_DIR / campaign_id / "runs" / scan_run_id / "reviews"
        scan_run_reviews_dir.mkdir(parents=True, exist_ok=True)

    # Canonical location: reviews/simple/<suspect_id>-<run_id>/
    simple_run_id = make_run_id("review")
    simple_dir = REVIEWS_SIMPLE_DIR / f"{suspect['id']}-{simple_run_id}"
    simple_dir.mkdir(parents=True, exist_ok=True)

    prompt_path = simple_dir / "prompt.txt"
    response_path = simple_dir / "response.txt"
    print(f"Review suspect {suspect['id']}: {suspect['file']}:{suspect['line']}")
    print(f"Model: {args.model}")
    print(f"Live response: {display_path(response_path)}")

    res = run_codex(
        prompt,
        timeout=args.llm_timeout,
        model=args.model,
        claude_model=getattr(args, "claude_model", None),
        prompt_path=prompt_path,
        response_path=response_path,
    )

    if res["returncode"] != 0 and not res["output"]:
        print("review failed: LLM returned non-zero and no output", file=sys.stderr)
        return 1

    verdict_parsed = parse_review_verdict(res["output"])
    verdict_data = {
        "suspect_id": suspect["id"],
        "fingerprint": fp,
        "file": suspect["file"],
        "line": suspect["line"],
        "desc": suspect["desc"],
        "verdict": verdict_parsed["verdict"],
        "confidence": verdict_parsed["confidence"],
        "reasoning": verdict_parsed["reasoning"],
        "reviewed_at": utc_now(),
        "model_provider": args.model,
        "scan_run_id": scan_run_id,
        "campaign_id": campaign_id,
    }
    # Write verdict to canonical location.
    write_json(simple_dir / "verdict.json", verdict_data)
    # Backward-compat copy to scan run dir.
    if scan_run_reviews_dir:
        write_json(scan_run_reviews_dir / f"{suspect['id']}.json", verdict_data)

    # Update global review index.
    update_review_index(fp, verdict_data)

    # Auto-add rejected to false_positives.json.
    if verdict_parsed["verdict"] == "reject":
        upsert_false_positive(FALSE_POSITIVES_JSON, {
            "suspect_id": suspect["id"],
            "file": suspect["file"],
            "line": suspect["line"],
            "desc": suspect["desc"],
            "fingerprint": fp,
            "reason": f"review_scan reject: {verdict_parsed['reasoning']}",
        })

    save_session({
        "last_review_suspect_id": suspect["id"],
        "last_review_fingerprint": fp,
        "last_review_verdict": verdict_parsed["verdict"],
        "last_review_updated_at": utc_now(),
    })

    print(f"Verdict: {verdict_parsed['verdict']}")
    print(f"Confidence: {verdict_parsed['confidence']}")
    print(f"Reasoning: {verdict_parsed['reasoning']}")
    print(f"Saved to {display_path(simple_dir / 'verdict.json')}")
    return 0


def _run_llm_task(task: dict[str, Any]) -> dict[str, Any]:
    """Run a single LLM call. Used as a ThreadPoolExecutor target."""
    return run_codex(
        task["prompt"],
        timeout=task["timeout"],
        model=task["model"],
        claude_model=task.get("claude_model"),
        prompt_path=task.get("prompt_path"),
        response_path=task.get("response_path"),
    )


def run_parallel_llm(tasks: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Run LLM tasks in parallel via threads. Returns results in same order.

    If a task raises, its slot gets an error result dict instead of crashing.
    """
    error_result: dict[str, Any] = {
        "cmd": [],
        "returncode": 1,
        "stdout": "",
        "stderr": "",
        "elapsed_sec": 0,
        "timeout": False,
        "output": "",
    }
    with ThreadPoolExecutor(max_workers=min(len(tasks), 4)) as pool:
        futures: list[Future[dict[str, Any]]] = [pool.submit(_run_llm_task, t) for t in tasks]
        results: list[dict[str, Any]] = []
        for f in futures:
            try:
                results.append(f.result())
            except Exception as exc:  # noqa: BLE001
                err = dict(error_result)
                err["stderr"] = f"parallel LLM task failed: {exc}"
                err["output"] = ""
                results.append(err)
        return results


def _parse_json_array(raw: str) -> list[dict[str, Any]]:
    """Extract a JSON array from raw LLM output."""
    text = extract_text_from_stream_json(raw) if raw.lstrip().startswith("{") else raw
    text = text.strip()
    # Strip markdown fences if present (first/last line only).
    if text.startswith("```"):
        lines = text.splitlines()
        if lines and lines[0].strip().startswith("```"):
            lines = lines[1:]
        if lines and lines[-1].strip().startswith("```"):
            lines = lines[:-1]
        text = "\n".join(lines).strip()
    try:
        value = json.loads(text)
        if isinstance(value, list):
            return [x for x in value if isinstance(x, dict)]
    except json.JSONDecodeError:
        pass
    # Try to find array in raw text.
    for i, ch in enumerate(text):
        if ch != "[":
            continue
        try:
            value = json.loads(text[i:])
            if isinstance(value, list):
                return [x for x in value if isinstance(x, dict)]
        except json.JSONDecodeError:
            continue
    return []


def _parse_json_object(raw: str) -> dict[str, Any]:
    """Extract a JSON object from raw LLM output. Returns {} on parse failure."""
    text = extract_text_from_stream_json(raw) if raw.lstrip().startswith("{") else raw
    text = text.strip()
    if text.startswith("```"):
        lines = text.splitlines()
        if lines and lines[0].strip().startswith("```"):
            lines = lines[1:]
        if lines and lines[-1].strip().startswith("```"):
            lines = lines[:-1]
        text = "\n".join(lines).strip()
    try:
        return extract_json_object(text)
    except ValueError:
        return {}


def classify_findings(
    claude_findings: list[dict[str, Any]],
    codex_findings: list[dict[str, Any]],
    claude_challenges: list[dict[str, Any]],
    codex_challenges: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """P3: Classify each finding as agreed_bug, agreed_not_bug, or disputed."""
    # Build lookup: finding_id -> challenge result.
    claude_challenge_map = {c["finding_id"]: c for c in claude_challenges if "finding_id" in c}
    codex_challenge_map = {c["finding_id"]: c for c in codex_challenges if "finding_id" in c}

    classified: list[dict[str, Any]] = []

    # Process Claude's findings (challenged by Codex).
    for f in claude_findings:
        fid = f.get("id", "")
        is_bug = f.get("is_bug", True)
        codex_opinion = codex_challenge_map.get(fid, {})
        codex_agrees = codex_opinion.get("agree", False)

        if is_bug and codex_agrees:
            status = "agreed_bug"
        elif not is_bug and not codex_agrees:
            # Claude says not bug, Codex disagrees (thinks it IS a bug) -> disputed.
            status = "disputed"
        elif not is_bug and codex_agrees:
            status = "agreed_not_bug"
        else:
            # is_bug=True but Codex disagrees -> disputed.
            status = "disputed"

        classified.append({
            "finding_id": fid,
            "source": "claude",
            "finding": f,
            "challenge": codex_opinion,
            "status": status,
        })

    # Process Codex's findings (challenged by Claude).
    for f in codex_findings:
        fid = f.get("id", "")
        is_bug = f.get("is_bug", True)
        claude_opinion = claude_challenge_map.get(fid, {})
        claude_agrees = claude_opinion.get("agree", False)

        if is_bug and claude_agrees:
            status = "agreed_bug"
        elif not is_bug and not claude_agrees:
            status = "disputed"
        elif not is_bug and claude_agrees:
            status = "agreed_not_bug"
        else:
            status = "disputed"

        classified.append({
            "finding_id": fid,
            "source": "codex",
            "finding": f,
            "challenge": claude_opinion,
            "status": status,
        })

    return classified


def _build_adversarial_prompt(
    template_name: str,
    suspect: dict[str, Any],
    code_snippet: str,
    extra_replacements: dict[str, str] | None = None,
) -> str:
    system = read_text(PROMPTS_DIR / "system.md")
    template = load_prompt(template_name)
    suspect_info = f"{suspect['file']}:{suspect['line']} - {suspect['desc']}"
    prompt = (
        f"{system}\n\n"
        + template.replace("{suspect_info}", suspect_info)
        .replace("{code_snippet}", code_snippet)
        .replace("{context_lines}", "120")
    )
    if extra_replacements:
        for key, val in extra_replacements.items():
            prompt = prompt.replace(key, val)
    return prompt


def cmd_adversarial_review_scan(args: argparse.Namespace) -> int:
    ensure_layout()
    suspect = find_suspect(args.suspect_id, scan=getattr(args, "scan", None))
    fp = suspect.get("fingerprint") or fingerprint(suspect["file"], int(suspect["line"]), suspect["desc"])
    llm_timeout = args.llm_timeout
    claude_model = getattr(args, "claude_model", None)

    # File pre-check: auto-reject if file missing.
    suspect_path = REPO_ROOT / suspect["file"]
    if not suspect_path.exists():
        verdict_data = {
            "suspect_id": suspect["id"],
            "fingerprint": fp,
            "file": suspect["file"],
            "line": suspect["line"],
            "desc": suspect["desc"],
            "verdict": "reject",
            "confidence": "high",
            "reasoning": f"file does not exist: {suspect['file']}",
            "reviewed_at": utc_now(),
            "review_type": "adversarial",
            "auto_rejected": True,
        }
        update_review_index(fp, verdict_data)
        upsert_false_positive(FALSE_POSITIVES_JSON, {
            "suspect_id": suspect["id"],
            "file": suspect["file"],
            "line": suspect["line"],
            "desc": suspect["desc"],
            "fingerprint": fp,
            "reason": "adversarial_review auto-reject: file does not exist",
        })
        print(f"Auto-rejected: file does not exist: {suspect['file']}")
        return 0

    # Setup review directory.
    review_id = make_run_id(f"AR-{suspect['id']}")
    review_dir = REVIEWS_ADVERSARIAL_DIR / review_id
    review_dir.mkdir(parents=True, exist_ok=True)
    trace_path = review_dir / "trace.jsonl"

    code_snippet = read_code_snippet(suspect["file"], int(suspect["line"]), context=60)

    def trace(phase: str, data: dict[str, Any]) -> None:
        append_jsonl(trace_path, {"time": utc_now(), "phase": phase, **data})

    trace("init", {"review_id": review_id, "suspect": suspect, "fingerprint": fp})
    print(f"Adversarial review {review_id}")
    print(f"Suspect {suspect['id']}: {suspect['file']}:{suspect['line']}")
    print(f"Review dir: {display_path(review_dir)}")

    # ── P1: Independent Review (parallel) ──
    print("\n--- P1: Independent Review ---")
    p1_prompt = _build_adversarial_prompt("adversarial_review.md", suspect, code_snippet)
    p1_tasks = [
        {
            "prompt": p1_prompt,
            "timeout": llm_timeout,
            "model": "claude",
            "claude_model": claude_model,
            "prompt_path": review_dir / "p1-claude-prompt.txt",
            "response_path": review_dir / "p1-claude.md",
        },
        {
            "prompt": p1_prompt,
            "timeout": llm_timeout,
            "model": "codex",
            "prompt_path": review_dir / "p1-codex-prompt.txt",
            "response_path": review_dir / "p1-codex.md",
        },
    ]
    p1_results = run_parallel_llm(p1_tasks)
    claude_p1_raw = p1_results[0]["output"]
    codex_p1_raw = p1_results[1]["output"]
    claude_findings = _parse_json_array(claude_p1_raw)
    codex_findings = _parse_json_array(codex_p1_raw)
    trace("p1", {
        "claude_findings": len(claude_findings),
        "codex_findings": len(codex_findings),
        "claude_rc": p1_results[0]["returncode"],
        "codex_rc": p1_results[1]["returncode"],
    })
    print(f"  Claude found {len(claude_findings)} finding(s), Codex found {len(codex_findings)} finding(s)")

    # Early exit: no findings from either.
    if not claude_findings and not codex_findings:
        print("No findings from either reviewer. Rejecting suspect.")
        verdict_data = {
            "suspect_id": suspect["id"],
            "fingerprint": fp,
            "file": suspect["file"],
            "line": suspect["line"],
            "desc": suspect["desc"],
            "verdict": "reject",
            "confidence": "high",
            "reasoning": "Both Claude and Codex found no bugs in adversarial review",
            "reviewed_at": utc_now(),
            "review_type": "adversarial",
            "review_id": review_id,
        }
        write_json(review_dir / "verdict.json", verdict_data)
        update_review_index(fp, verdict_data)
        trace("verdict", {"verdict": "reject", "reason": "no_findings"})
        print("Verdict: reject")
        return 0

    # ── P2: Cross-Challenge (parallel) ──
    print("\n--- P2: Cross-Challenge ---")
    p2_tasks = []
    # Claude challenges Codex's findings.
    if codex_findings:
        p2_claude_prompt = _build_adversarial_prompt(
            "adversarial_challenge.md", suspect, code_snippet,
            {"{opponent_findings}": json.dumps(codex_findings, indent=2)},
        )
        p2_tasks.append({
            "prompt": p2_claude_prompt,
            "timeout": llm_timeout,
            "model": "claude",
            "claude_model": claude_model,
            "prompt_path": review_dir / "p2-claude-prompt.txt",
            "response_path": review_dir / "p2-claude.md",
        })
    if claude_findings:
        p2_codex_prompt = _build_adversarial_prompt(
            "adversarial_challenge.md", suspect, code_snippet,
            {"{opponent_findings}": json.dumps(claude_findings, indent=2)},
        )
        p2_tasks.append({
            "prompt": p2_codex_prompt,
            "timeout": llm_timeout,
            "model": "codex",
            "prompt_path": review_dir / "p2-codex-prompt.txt",
            "response_path": review_dir / "p2-codex.md",
        })
    p2_results = run_parallel_llm(p2_tasks) if p2_tasks else []

    # Parse P2 results: Claude challenges Codex, Codex challenges Claude.
    claude_challenges: list[dict[str, Any]] = []
    codex_challenges: list[dict[str, Any]] = []
    result_idx = 0
    if codex_findings:
        claude_challenges = _parse_json_array(p2_results[result_idx]["output"])
        result_idx += 1
    if claude_findings:
        codex_challenges = _parse_json_array(p2_results[result_idx]["output"])
    trace("p2", {
        "claude_challenges": len(claude_challenges),
        "codex_challenges": len(codex_challenges),
    })
    print(f"  Claude issued {len(claude_challenges)} challenge(s), Codex issued {len(codex_challenges)} challenge(s)")

    # ── P3: Classify (Python rules) ──
    print("\n--- P3: Classification ---")
    classified = classify_findings(claude_findings, codex_findings, claude_challenges, codex_challenges)
    write_json(review_dir / "p3-classification.json", classified)
    agreed_bugs = [c for c in classified if c["status"] == "agreed_bug"]
    agreed_not_bugs = [c for c in classified if c["status"] == "agreed_not_bug"]
    disputed = [c for c in classified if c["status"] == "disputed"]
    trace("p3", {
        "agreed_bug": len(agreed_bugs),
        "agreed_not_bug": len(agreed_not_bugs),
        "disputed": len(disputed),
    })
    print(f"  agreed_bug: {len(agreed_bugs)}, agreed_not_bug: {len(agreed_not_bugs)}, disputed: {len(disputed)}")

    # ── P3.5: Dual Devil's Advocate (agreed_bug only, parallel) ──
    confirmed_bugs: list[dict[str, Any]] = []
    da_disputed: list[dict[str, Any]] = []
    if agreed_bugs:
        print(f"\n--- P3.5: Devil's Advocate ({len(agreed_bugs)} finding(s)) ---")
        for ab in agreed_bugs:
            finding = ab["finding"]
            challenge = ab.get("challenge", {})
            agreement_summary = (
                f"Reviewer ({ab['source']}) found: {finding.get('title', '')}. "
                f"Reasoning: {finding.get('reasoning', '')}. "
                f"Cross-reviewer agreed: {challenge.get('reasoning', 'no detail')}."
            )
            da_prompt = _build_adversarial_prompt(
                "adversarial_da.md", suspect, code_snippet,
                {
                    "{finding_json}": json.dumps(finding, indent=2),
                    "{agreement_summary}": agreement_summary,
                },
            )
            da_tasks = [
                {
                    "prompt": da_prompt,
                    "timeout": llm_timeout,
                    "model": "claude",
                    "claude_model": claude_model,
                    "prompt_path": review_dir / f"p3.5-claude-da-{finding['id']}-prompt.txt",
                    "response_path": review_dir / f"p3.5-claude-da-{finding['id']}.md",
                },
                {
                    "prompt": da_prompt,
                    "timeout": llm_timeout,
                    "model": "codex",
                    "prompt_path": review_dir / f"p3.5-codex-da-{finding['id']}-prompt.txt",
                    "response_path": review_dir / f"p3.5-codex-da-{finding['id']}.md",
                },
            ]
            da_results = run_parallel_llm(da_tasks)
            claude_da = _parse_json_object(da_results[0]["output"])
            codex_da = _parse_json_object(da_results[1]["output"])

            claude_confirmed = claude_da.get("conviction", "").upper() == "CONFIRMED_BUG"
            codex_confirmed = codex_da.get("conviction", "").upper() == "CONFIRMED_BUG"

            if claude_confirmed and codex_confirmed:
                confirmed_bugs.append(ab)
                trace("p3.5", {"finding_id": finding["id"], "result": "confirmed_bug"})
                print(f"  {finding['id']}: CONFIRMED_BUG (both DAs confirm)")
            else:
                da_disputed.append(ab)
                trace("p3.5", {"finding_id": finding["id"], "result": "disputed_by_da"})
                print(f"  {finding['id']}: DISPUTED by DA (claude={claude_da.get('conviction')}, codex={codex_da.get('conviction')})")

    # Merge DA-disputed into disputed pool.
    disputed = disputed + da_disputed

    # agreed_not_bug: direct drop (no further processing).
    for anb in agreed_not_bugs:
        trace("drop", {"finding_id": anb["finding_id"], "reason": "agreed_not_bug"})

    # ── P4: Debate (disputed only, max 2 rounds) ──
    max_debate_rounds = 2
    debate_verdicts: list[dict[str, Any]] = []
    needs_human: list[dict[str, Any]] = []
    if disputed:
        print(f"\n--- P4: Debate ({len(disputed)} finding(s), max {max_debate_rounds} rounds) ---")
        for d in disputed:
            finding = d["finding"]
            fid = finding.get("id", "?")
            debate_history_lines: list[str] = []
            last_claude_arg = ""
            last_codex_arg = ""
            resolved = False

            for rnd in range(1, max_debate_rounds + 1):
                # Claude argues first.
                claude_debate_prompt = _build_adversarial_prompt(
                    "adversarial_debate.md", suspect, code_snippet,
                    {
                        "{finding_json}": json.dumps(finding, indent=2),
                        "{opponent_argument}": last_codex_arg or "No prior argument.",
                        "{debate_history}": "\n".join(debate_history_lines) or "None yet.",
                    },
                )
                codex_debate_prompt = _build_adversarial_prompt(
                    "adversarial_debate.md", suspect, code_snippet,
                    {
                        "{finding_json}": json.dumps(finding, indent=2),
                        "{opponent_argument}": last_claude_arg or "No prior argument.",
                        "{debate_history}": "\n".join(debate_history_lines) or "None yet.",
                    },
                )
                debate_tasks = [
                    {
                        "prompt": claude_debate_prompt,
                        "timeout": llm_timeout,
                        "model": "claude",
                        "claude_model": claude_model,
                        "prompt_path": review_dir / f"p4-claude-{fid}-round-{rnd}-prompt.txt",
                        "response_path": review_dir / f"p4-round-{rnd}-claude-{fid}.md",
                    },
                    {
                        "prompt": codex_debate_prompt,
                        "timeout": llm_timeout,
                        "model": "codex",
                        "prompt_path": review_dir / f"p4-codex-{fid}-round-{rnd}-prompt.txt",
                        "response_path": review_dir / f"p4-round-{rnd}-codex-{fid}.md",
                    },
                ]
                debate_results = run_parallel_llm(debate_tasks)
                claude_pos = _parse_json_object(debate_results[0]["output"])
                codex_pos = _parse_json_object(debate_results[1]["output"])

                last_claude_arg = claude_pos.get("argument", "")
                last_codex_arg = codex_pos.get("argument", "")
                debate_history_lines.append(f"Round {rnd} Claude: {claude_pos.get('position', '?')} - {last_claude_arg}")
                debate_history_lines.append(f"Round {rnd} Codex: {codex_pos.get('position', '?')} - {last_codex_arg}")

                trace("p4", {
                    "finding_id": fid,
                    "round": rnd,
                    "claude_position": claude_pos.get("position"),
                    "codex_position": codex_pos.get("position"),
                    "claude_concede": claude_pos.get("concede"),
                    "codex_concede": codex_pos.get("concede"),
                })

                # Check convergence.
                # When a side concedes, adopt the opponent's position.
                claude_is_bug = claude_pos.get("position", "") == "is_bug"
                codex_is_bug = codex_pos.get("position", "") == "is_bug"
                claude_concedes = claude_pos.get("concede", False)
                codex_concedes = codex_pos.get("concede", False)

                resolved_as_bug: bool | None = None
                if claude_concedes:
                    resolved_as_bug = codex_is_bug
                elif codex_concedes:
                    resolved_as_bug = claude_is_bug
                elif claude_is_bug == codex_is_bug:
                    resolved_as_bug = claude_is_bug

                if resolved_as_bug is not None:
                    if resolved_as_bug:
                        confirmed_bugs.append(d)
                        print(f"  {fid}: converged as BUG in round {rnd}")
                    else:
                        debate_verdicts.append({"finding": finding, "verdict": "not_bug", "round": rnd})
                        print(f"  {fid}: converged as NOT_BUG in round {rnd}")
                    resolved = True
                    break
                print(f"  {fid}: round {rnd} no convergence (claude={claude_pos.get('position')}, codex={codex_pos.get('position')})")

            if not resolved:
                needs_human.append(d)
                trace("p4_max_rounds", {"finding_id": fid})
                print(f"  {fid}: max rounds reached -> needs_human")

    # ── P5: Verdict (Claude judge) ──
    print("\n--- P5: Verdict ---")
    all_phases_lines = [
        f"## P1 Findings",
        f"Claude: {json.dumps(claude_findings, indent=2)}",
        f"Codex: {json.dumps(codex_findings, indent=2)}",
        f"## P3 Classification",
        f"Agreed bugs: {[c['finding_id'] for c in agreed_bugs]}",
        f"Agreed not-bugs: {[c['finding_id'] for c in agreed_not_bugs]}",
        f"Disputed: {[c['finding_id'] for c in disputed]}",
        f"## P3.5 Confirmed bugs after DA: {[c['finding_id'] for c in confirmed_bugs]}",
        f"## P4 Debate verdicts: {json.dumps(debate_verdicts, indent=2)}",
        f"## Needs human: {[c['finding_id'] for c in needs_human]}",
    ]
    verdict_prompt = _build_adversarial_prompt(
        "adversarial_verdict.md", suspect, code_snippet,
        {
            "{all_phases_summary}": "\n".join(all_phases_lines),
            "{suspect_id}": suspect["id"],
            "{suspect_file}": suspect["file"],
            "{suspect_line}": str(suspect["line"]),
        },
    )
    verdict_res = run_codex(
        verdict_prompt,
        timeout=llm_timeout,
        model="claude",
        claude_model=claude_model,
        prompt_path=review_dir / "p5-verdict-prompt.txt",
        response_path=review_dir / "verdict.md",
    )
    verdict_obj = _parse_json_object(verdict_res["output"])
    overall_verdict = verdict_obj.get("overall_verdict", "reject")
    overall_confidence = verdict_obj.get("confidence", "low")
    overall_summary = verdict_obj.get("summary", "")

    trace("verdict", {
        "overall_verdict": overall_verdict,
        "confidence": overall_confidence,
        "confirmed_bugs": len(confirmed_bugs),
        "needs_human": len(needs_human),
    })

    # Update global review index.
    verdict_data = {
        "suspect_id": suspect["id"],
        "fingerprint": fp,
        "file": suspect["file"],
        "line": suspect["line"],
        "desc": suspect["desc"],
        "verdict": overall_verdict,
        "confidence": overall_confidence,
        "reasoning": overall_summary,
        "reviewed_at": utc_now(),
        "review_type": "adversarial",
        "review_id": review_id,
    }
    update_review_index(fp, verdict_data)

    save_session({
        "last_review_suspect_id": suspect["id"],
        "last_review_fingerprint": fp,
        "last_review_verdict": overall_verdict,
        "last_review_type": "adversarial",
        "last_review_id": review_id,
        "last_review_updated_at": utc_now(),
    })

    if overall_verdict == "reject":
        upsert_false_positive(FALSE_POSITIVES_JSON, {
            "suspect_id": suspect["id"],
            "file": suspect["file"],
            "line": suspect["line"],
            "desc": suspect["desc"],
            "fingerprint": fp,
            "reason": f"adversarial_review reject: {overall_summary}",
        })

    print(f"\nVerdict: {overall_verdict}")
    print(f"Confidence: {overall_confidence}")
    print(f"Summary: {overall_summary}")
    print(f"Confirmed bugs: {len(confirmed_bugs)}")
    if needs_human:
        print(f"Needs human review: {[n['finding']['id'] for n in needs_human]}")
    print(f"Review dir: {display_path(review_dir)}")
    return 0


def cmd_rescan(args: argparse.Namespace) -> int:
    ensure_layout()
    campaign_id = normalize_campaign_id(args.campaign, "")
    manifest_path = SCANS_DIR / campaign_id / "manifest.json"
    manifest = read_json(manifest_path, {})
    if not isinstance(manifest, dict):
        manifest = {}
    if not manifest_path.exists():
        print(f"campaign not found: {campaign_id}", file=sys.stderr)
        return 1

    query = args.query if args.query else str(manifest.get("default_query", "")).strip()
    if not query:
        print(f"campaign has no default query: {display_path(manifest_path)}", file=sys.stderr)
        return 1

    requested_model = getattr(args, "model", None)
    model = normalize_model_provider(requested_model or str(manifest.get("default_model_provider", DEFAULT_MODEL_PROVIDER)))
    limit = args.limit if args.limit is not None else int(manifest.get("default_limit", 5))
    ns = argparse.Namespace(
        query=[query],
        limit=limit,
        llm_timeout=args.llm_timeout,
        campaign=campaign_id,
        model=model,
        claude_model=getattr(args, "claude_model", None),
    )
    return cmd_scan(ns)


def cmd_test(args: argparse.Namespace) -> int:
    ensure_layout()
    args.model = normalize_model_provider(getattr(args, "model", None))
    suspect = find_suspect(args.suspect_id)

    # Hard block: only accept-reviewed suspects can proceed.
    fp = suspect.get("fingerprint") or fingerprint(suspect["file"], int(suspect["line"]), suspect["desc"])
    review_verdict = lookup_review_verdict(fp)
    if review_verdict != "accept":
        if review_verdict is None:
            print(f"Blocked: suspect {suspect['id']} has not been reviewed yet.", file=sys.stderr)
            print(f"Run: agent review_scan {args.suspect_id}", file=sys.stderr)
        else:
            print(f"Blocked: suspect {suspect['id']} review verdict is '{review_verdict}', not 'accept'.", file=sys.stderr)
        return 1

    case_id = suspect.get("case_id") or case_id_from_suspect(suspect)
    case_dir = ensure_case_dirs(case_id)
    upsert_case_metadata(case_dir, suspect)

    test_run_id = make_run_id("test")
    test_run_dir = case_dir / "tests" / test_run_id
    (test_run_dir / "prompts").mkdir(parents=True, exist_ok=True)
    (test_run_dir / "responses").mkdir(parents=True, exist_ok=True)
    case_commands_log = test_run_dir / "commands.log"
    print(f"Test run dir: {display_path(test_run_dir)}")
    print(f"Model: {args.model}")

    base_system = read_text(PROMPTS_DIR / "system.md")
    base_writer = read_text(PROMPTS_DIR / "write_test.md")
    base_template = load_prompt("test.md")
    code_snippet = read_code_snippet(suspect["file"], int(suspect["line"]))

    start = time.time()
    attempt = 0
    last_output = ""
    last_error = ""
    run_logs: list[dict[str, Any]] = []
    created_test_files: set[str] = set()

    while attempt < args.max_attempts and (time.time() - start) < args.timeout_minutes * 60:
        attempt += 1
        elapsed = round(time.time() - start, 3)
        goal_text = (
            f"Goal: reproduce suspect {suspect['id']} ({case_id}) with a deterministic failing test.\n"
            f"Suspect: {suspect['file']}:{suspect['line']} - {suspect['desc']}\n"
            "Oracle: test must fail on current code in target scenario.\n"
            f"Attempt: {attempt}\n"
            f"Elapsed seconds: {elapsed}\n"
        )
        (test_run_dir / "goal.md").write_text(goal_text, encoding="utf-8")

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

        prompt_path = test_run_dir / "prompts" / f"attempt-{attempt}.txt"
        response_path = test_run_dir / "responses" / f"attempt-{attempt}.txt"
        print(f"Attempt {attempt} live response: {display_path(response_path)}")
        llm = run_codex(
            prompt,
            timeout=args.llm_timeout,
            model=args.model,
            claude_model=getattr(args, "claude_model", None),
            prompt_path=prompt_path,
            response_path=response_path,
        )
        record_command(llm, case_commands_log)
        last_output = llm["output"]

        attempt_row: dict[str, Any] = {
            "time": utc_now(),
            "attempt": attempt,
            "llm_returncode": llm["returncode"],
            "llm_elapsed_sec": llm["elapsed_sec"],
            "prompt_path": display_path(prompt_path),
            "response_path": display_path(response_path),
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
            append_jsonl(test_run_dir / "attempts.jsonl", attempt_row)
            run_logs.append(attempt_row)
            continue

        is_safe_path, unsafe_reason = is_safe_test_output_path(test_file_path, suspect.get("file"))
        if not is_safe_path:
            last_error = f"unsafe test_file_path: {test_file_path} ({unsafe_reason})"
            attempt_row["status"] = "rejected_unsafe_path"
            attempt_row["error"] = last_error
            append_jsonl(test_run_dir / "attempts.jsonl", attempt_row)
            run_logs.append(attempt_row)
            continue

        target_path = REPO_ROOT / test_file_path
        if target_path.exists() and test_file_path not in created_test_files:
            last_error = f"unsafe test_file_path: {test_file_path} (target file already exists)"
            attempt_row["status"] = "rejected_unsafe_path"
            attempt_row["error"] = last_error
            append_jsonl(test_run_dir / "attempts.jsonl", attempt_row)
            run_logs.append(attempt_row)
            continue

        target_path.parent.mkdir(parents=True, exist_ok=True)
        target_path.write_text(test_code, encoding="utf-8")
        created_test_files.add(test_file_path)

        repro_path = test_run_dir / f"repro-attempt-{attempt}.sh"
        run_log_path = test_run_dir / f"run-attempt-{attempt}.log"
        run_res = run_repro_script(repro_script, repro_path, run_log_path, timeout=args.test_timeout)
        record_command(run_res, case_commands_log)

        attempt_row.update(
            {
                "status": "ran_repro",
                "test_file_path": test_file_path,
                "expected_failure": expected_failure,
                "repro_script_path": display_path(repro_path),
                "run_log_path": display_path(run_log_path),
                "test_returncode": run_res["returncode"],
                "test_elapsed_sec": run_res["elapsed_sec"],
            }
        )

        if run_res["returncode"] != 0:
            attempt_row["status"] = "bug_reproduced"
            append_jsonl(test_run_dir / "attempts.jsonl", attempt_row)
            run_logs.append(attempt_row)
            save_session(
                {
                    "last_case_id": case_id,
                    "last_suspect_scan_id": suspect["id"],
                    "last_suspect": suspect,
                    "last_test_file": test_file_path,
                    "last_test_status": "bug_reproduced",
                    "last_test_attempts": attempt,
                    "last_test_run_id": test_run_id,
                    "last_test_run_dir": str(test_run_dir),
                    "last_test_output_path": str(response_path),
                    "last_test_attempts_path": str(test_run_dir / "attempts.jsonl"),
                    "last_test_model_provider": args.model,
                    "last_test_updated_at": utc_now(),
                }
            )
            write_case_summary(
                test_run_dir,
                [
                    f"# {suspect['id']} / {case_id} test summary",
                    f"- result: bug_reproduced",
                    f"- run_id: {test_run_id}",
                    f"- attempts: {attempt}",
                    f"- test file: {test_file_path}",
                    f"- last run log: {display_path(run_log_path)}",
                ],
            )
            print(f"Suspect {suspect['id']} ({case_id}) reproduced as failing test.")
            print(f"Test file written: {test_file_path}")
            print(f"Test run dir: {display_path(test_run_dir)}")
            return 0

        last_error = (
            "repro script exited with 0 (test did not fail as required); "
            "generate a stricter failing test for the exact suspect path."
        )
        attempt_row["status"] = "did_not_fail"
        attempt_row["error"] = last_error
        append_jsonl(test_run_dir / "attempts.jsonl", attempt_row)
        run_logs.append(attempt_row)

    total_elapsed = round(time.time() - start, 3)
    final_response_path = test_run_dir / "responses" / f"attempt-{attempt}.txt"
    if not final_response_path.exists():
        final_response_path.write_text(last_output + "\n", encoding="utf-8")
    save_session(
        {
            "last_case_id": case_id,
            "last_suspect_scan_id": suspect["id"],
            "last_suspect": suspect,
            "last_test_status": "not_reproduced",
            "last_test_attempts": attempt,
            "last_test_elapsed_sec": total_elapsed,
            "last_test_run_id": test_run_id,
            "last_test_run_dir": str(test_run_dir),
            "last_test_output_path": str(final_response_path),
            "last_test_attempts_path": str(test_run_dir / "attempts.jsonl"),
            "last_test_model_provider": args.model,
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
            "evidence_case_dir": display_path(test_run_dir),
        },
    )

    write_case_summary(
        test_run_dir,
        [
            f"# {suspect['id']} / {case_id} test summary",
            f"- result: not_reproduced",
            f"- run_id: {test_run_id}",
            f"- attempts: {attempt}",
            f"- elapsed_sec: {total_elapsed}",
            f"- reason: {last_error or 'no deterministic failing test was reproduced'}",
            f"- review_artifacts: {display_path(test_run_dir)}",
        ],
    )
    print(f"Suspect {suspect['id']} ({case_id}) not reproduced after {attempt} attempts in {total_elapsed}s.")
    print(f"Recorded as non-bug candidate in {display_path(FALSE_POSITIVES_JSON)}")
    print(f"Review artifacts: {display_path(test_run_dir)}")
    return 0


def cmd_fix(args: argparse.Namespace) -> int:
    ensure_layout()
    args.model = normalize_model_provider(getattr(args, "model", None))
    session = load_session()
    suspect = session.get("last_suspect", {})

    test_output_path = resolve_session_path(session.get("last_test_output_path"))
    if not test_output_path or not test_output_path.exists():
        # Backward compatibility with legacy snapshot file.
        if TEST_OUTPUT_TXT.exists():
            test_output_path = TEST_OUTPUT_TXT
        else:
            print("missing test output from last test run", file=sys.stderr)
            return 1

    test_output = read_text(test_output_path)
    if not test_output.strip():
        print(f"empty test output: {display_path(test_output_path)}", file=sys.stderr)
        return 1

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

    case_id = str(session.get("last_case_id") or "C-unknown")
    case_dir = ensure_case_dirs(case_id)
    fix_run_id = make_run_id("fix")
    fix_run_dir = case_dir / "fixes" / fix_run_id
    fix_run_dir.mkdir(parents=True, exist_ok=True)
    prompt_path = fix_run_dir / "prompt.txt"
    response_path = fix_run_dir / "response.txt"
    print(f"Fix run dir: {display_path(fix_run_dir)}")
    print(f"Model: {args.model}")
    print(f"Live response file: {display_path(response_path)}")
    res = run_codex(
        prompt,
        timeout=args.llm_timeout,
        model=args.model,
        claude_model=getattr(args, "claude_model", None),
        prompt_path=prompt_path,
        response_path=response_path,
    )
    record_command(res, fix_run_dir / "commands.log")

    output = res["output"]
    target_path = extract_fix_target_path(output)
    commit_message = extract_fix_commit_message(output)

    summary = {
        "case_id": case_id,
        "run_id": fix_run_id,
        "created_at": utc_now(),
        "source_test_output_path": display_path(test_output_path),
        "response_path": display_path(response_path),
    }
    if target_path:
        summary["target_path"] = target_path
    if commit_message:
        summary["commit_message"] = commit_message
    write_json(fix_run_dir / "summary.json", summary)

    session_patch: dict[str, Any] = {
        "last_fix_updated_at": utc_now(),
        "last_fix_run_id": fix_run_id,
        "last_fix_run_dir": str(fix_run_dir),
        "last_fix_output_path": str(response_path),
        "last_fix_model_provider": args.model,
    }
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
    print(f"Fix run dir: {display_path(fix_run_dir)}")
    print(f"Saved to {display_path(response_path)}")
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
    case_id = str(session.get("last_case_id") or "C-unknown")
    suspect = session.get("last_suspect", {})
    case_dir = ensure_case_dirs(case_id)
    commit_run_id = make_run_id("commit")
    commit_record_path = case_dir / "commits" / f"{commit_run_id}.json"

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
        write_json(
            commit_record_path,
            {
                "case_id": case_id,
                "run_id": commit_run_id,
                "created_at": utc_now(),
                "status": "no_changes",
                "test_file": test_file,
                "fix_file": fix_file,
            },
        )
        print("No tracked changes detected in session target files; nothing committed.")
        return 1

    write_json(
        commit_record_path,
        {
            "case_id": case_id,
            "run_id": commit_run_id,
            "created_at": utc_now(),
            "status": "committed",
            "commits": [{"sha": sha, "subject": subject} for sha, subject in commits],
            "test_file": test_file,
            "fix_file": fix_file,
        },
    )
    save_session(
        {
            "last_commit_run_id": commit_run_id,
            "last_commit_record_path": str(commit_record_path),
            "last_commit_updated_at": utc_now(),
        }
    )

    print(f"Created {len(commits)} commit(s):")
    for sha, subject in commits:
        print(f"  {sha} {subject}")
    print(f"Commit record: {display_path(commit_record_path)}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="agent", description="Minimal agent test framework")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_scan = sub.add_parser("scan", help="Find suspects")
    p_scan.add_argument("query", nargs="*", help="Optional natural-language query")
    p_scan.add_argument("--campaign", type=str, default=None, help="Campaign id/name for append-only scans")
    p_scan.add_argument("--limit", type=int, default=5)
    p_scan.add_argument("--llm-timeout", type=int, default=1200)
    p_scan.add_argument("--model", choices=SUPPORTED_MODELS, default=DEFAULT_MODEL_PROVIDER, help="LLM provider")
    p_scan.add_argument("--claude-model", type=str, default=None, help="Claude model ID (e.g. claude-opus-4-6)")
    p_scan.set_defaults(func=cmd_scan)

    p_rescan = sub.add_parser("rescan", help="Rescan an existing campaign and append suspects")
    p_rescan.add_argument("campaign", type=str, help="Campaign id/name, e.g. SC-rfengine-data-loss")
    p_rescan.add_argument("--query", type=str, default=None, help="Optional override query")
    p_rescan.add_argument("--limit", type=int, default=None, help="Optional override limit")
    p_rescan.add_argument("--llm-timeout", type=int, default=1200)
    p_rescan.add_argument(
        "--model",
        choices=SUPPORTED_MODELS,
        default=None,
        help="LLM provider (default: campaign setting, fallback claude)",
    )
    p_rescan.add_argument("--claude-model", type=str, default=None, help="Claude model ID (e.g. claude-opus-4-6)")
    p_rescan.set_defaults(func=cmd_rescan)

    p_review = sub.add_parser("review_scan", help="LLM review a suspect before testing")
    p_review.add_argument("suspect_id", type=str, help="Suspect index (e.g. 4) or case_id (e.g. C-a1b2c3)")
    p_review.add_argument("--scan", type=str, default=None, help="Campaign id to load suspects from (e.g. SC-rfengine)")
    p_review.add_argument("--llm-timeout", type=int, default=1200)
    p_review.add_argument("--model", choices=SUPPORTED_MODELS, default=DEFAULT_MODEL_PROVIDER, help="LLM provider")
    p_review.add_argument("--claude-model", type=str, default=None, help="Claude model ID (e.g. claude-opus-4-6)")
    p_review.set_defaults(func=cmd_review_scan)

    p_ar = sub.add_parser("adversarial_review_scan", help="Multi-agent adversarial review of a suspect")
    p_ar.add_argument("suspect_id", type=str, help="Suspect index (e.g. 4) or case_id (e.g. C-a1b2c3)")
    p_ar.add_argument("--scan", type=str, default=None, help="Campaign id to load suspects from (e.g. SC-rfengine)")
    p_ar.add_argument("--llm-timeout", type=int, default=600)
    p_ar.add_argument("--claude-model", type=str, default=None, help="Claude model ID (e.g. claude-opus-4-6)")
    p_ar.set_defaults(func=cmd_adversarial_review_scan)

    p_test = sub.add_parser("test", help="Generate + run failing test for one suspect")
    p_test.add_argument("suspect_id", type=int)
    p_test.add_argument("--max-attempts", type=int, default=6)
    p_test.add_argument("--timeout-minutes", type=int, default=10)
    p_test.add_argument("--llm-timeout", type=int, default=1200)
    p_test.add_argument("--test-timeout", type=int, default=1200)
    p_test.add_argument("--model", choices=SUPPORTED_MODELS, default=DEFAULT_MODEL_PROVIDER, help="LLM provider")
    p_test.add_argument("--claude-model", type=str, default=None, help="Claude model ID (e.g. claude-opus-4-6)")
    p_test.set_defaults(func=cmd_test)

    p_fix = sub.add_parser("fix", help="Suggest fix using last test output")
    p_fix.add_argument("--llm-timeout", type=int, default=1200)
    p_fix.add_argument("--model", choices=SUPPORTED_MODELS, default=DEFAULT_MODEL_PROVIDER, help="LLM provider")
    p_fix.add_argument("--claude-model", type=str, default=None, help="Claude model ID (e.g. claude-opus-4-6)")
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
