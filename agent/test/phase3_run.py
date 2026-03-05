#!/usr/bin/env python3
"""Phase3: validate suspects from Phase2 by reading actual code."""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import hashlib
import json
import os
import re
import shutil
import subprocess
import tempfile
import textwrap
import threading
import time
from pathlib import Path
from typing import Optional

from report_utils import report_header
from schema import validate_phase3

PROMPT_DIR = Path(__file__).resolve().parent / "prompts"
PROMPT_TEMPLATE = PROMPT_DIR / "phase3_validate.md"

REPORT_WIDTH = 100
LOG_EVERY = 10
DEFAULT_FILTER_RULES_VERSION = "v3"
STRICTNESS_LEVELS = ["baseline", "strict", "stricter"]


def find_repo_root() -> Path:
    cur = Path(__file__).resolve()
    for parent in [cur] + list(cur.parents):
        if (parent / ".git").exists():
            return parent
    raise RuntimeError("repo root not found")


def log(msg: str) -> None:
    ts = time.strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def load_jsonl(path: Path) -> list[dict]:
    items: list[dict] = []
    if not path.exists():
        return items
    for line in path.read_text().splitlines():
        if not line.strip():
            continue
        try:
            obj = json.loads(line)
        except Exception:
            continue
        if isinstance(obj, dict):
            items.append(obj)
    return items


def write_jsonl(path: Path, items: list[dict]) -> None:
    with path.open("w") as f:
        for obj in items:
            f.write(json.dumps(obj, ensure_ascii=False) + "\n")


def load_cache(path: Path) -> dict[str, dict]:
    cache: dict[str, dict] = {}
    if not path.exists():
        return cache
    for line in path.read_text().splitlines():
        if not line.strip():
            continue
        try:
            obj = json.loads(line)
        except Exception:
            continue
        key = obj.get("key")
        if key:
            cache[key] = obj
    return cache


def append_cache(path: Path, obj: dict) -> None:
    with path.open("a") as f:
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")


def load_prompt_template() -> str:
    if PROMPT_TEMPLATE.exists():
        return PROMPT_TEMPLATE.read_text()
    raise RuntimeError(f"missing prompt template: {PROMPT_TEMPLATE}")


def render_prompt(template: str, **kwargs: str) -> str:
    text = template
    for k, v in kwargs.items():
        text = text.replace(f"{{{k}}}", v)
    return text


def run_codex(repo_root: Path, prompt: str) -> str:
    if not shutil.which("codex"):
        raise RuntimeError("codex CLI not found in PATH")
    with tempfile.NamedTemporaryFile(prefix="codex_last_", suffix=".txt", delete=False) as tmp:
        last_path = tmp.name
    cmd = [
        "codex",
        "exec",
        "--sandbox",
        "read-only",
        "--color",
        "never",
        "-C",
        str(repo_root),
        "--output-last-message",
        last_path,
    ]
    try:
        res = subprocess.run(cmd, input=prompt, text=True, capture_output=True, check=False)
        if res.returncode != 0:
            log(f"codex error (rc={res.returncode}): {res.stderr[:200]}")
        return Path(last_path).read_text().strip()
    finally:
        try:
            os.remove(last_path)
        except Exception:
            pass


def json_from_text(text: str) -> Optional[dict]:
    if not text:
        return None
    raw = text.strip()
    try:
        return json.loads(raw)
    except Exception:
        pass
    if "{" in raw and "}" in raw:
        try:
            sub = raw[raw.find("{") : raw.rfind("}") + 1]
            return json.loads(sub)
        except Exception:
            pass
    return None


def hash_prompt(prompt: str) -> str:
    return hashlib.sha256(prompt.encode("utf-8")).hexdigest()[:16]


def normalize_verdict(value: Optional[str]) -> str:
    if not value:
        return "unclear"
    v = str(value).strip().lower()
    if v in {"confirmed", "yes", "real", "true", "bug"}:
        return "confirmed"
    if v in {"rejected", "no", "false", "not_bug", "handled"}:
        return "rejected"
    return "unclear"


def normalize_severity(value: Optional[str]) -> str:
    if not value:
        return "medium"
    v = str(value).strip().lower()
    if v in {"high", "critical"}:
        return "high"
    if v in {"low", "minor"}:
        return "low"
    return "medium"


def safe_float(value, default: float = 0.0) -> float:
    try:
        return float(value if value is not None else default)
    except (ValueError, TypeError):
        return default


def normalize_confidence(value) -> float:
    try:
        conf = float(value)
    except Exception:
        return 0.5
    if conf < 0.0:
        return 0.0
    if conf > 1.0:
        return 1.0
    return conf


def apply_strictness(result: dict, level: str) -> dict:
    if level == "baseline":
        return result
    verdict = result.get("verdict") or "unclear"
    trigger_condition = (result.get("trigger_condition") or "").strip()
    repro_plan = (result.get("repro_plan") or "").strip()
    expected_failure = (result.get("expected_failure") or "").strip()
    if verdict == "confirmed":
        if not trigger_condition or not repro_plan or not expected_failure:
            result["verdict"] = "rejected"
            reason = (result.get("validation_reason") or result.get("reason") or "").strip()
            suffix = "missing trigger/repro/expected failure"
            result["validation_reason"] = f"{reason} ({suffix})".strip()
            return result
        if level == "stricter" and safe_float(result.get("confidence")) < 0.6:
            result["verdict"] = "rejected"
            reason = (result.get("validation_reason") or result.get("reason") or "").strip()
            suffix = "confidence below stricter threshold"
            result["validation_reason"] = f"{reason} ({suffix})".strip()
    return result


def build_report(results: list[dict]) -> str:
    total = len(results)
    total_suspects = sum(len(r.get("suspects", [])) for r in results)
    confirmed = sum(
        sum(1 for s in r.get("suspects", []) if s.get("verdict") == "confirmed")
        for r in results
    )
    rejected = sum(
        sum(1 for s in r.get("suspects", []) if s.get("verdict") == "rejected")
        for r in results
    )
    unclear = total_suspects - confirmed - rejected
    prs_with_confirmed = sum(
        1 for r in results
        if any(s.get("verdict") == "confirmed" for s in r.get("suspects", []))
    )

    lines: list[str] = []
    lines.extend(report_header("Phase 3 Report: Suspect Validation", with_time=False))
    lines.append("## Stats")
    lines.append(f"- PRs with suspects: {total}")
    lines.append(f"- Total suspects validated: {total_suspects}")
    lines.append(f"- Confirmed: {confirmed}")
    lines.append(f"- Rejected: {rejected}")
    lines.append(f"- Unclear: {unclear}")
    lines.append(f"- PRs with at least one confirmed suspect: {prs_with_confirmed}")

    # Summary
    lines.append("## Summary")
    for r in results:
        suspects = r.get("suspects") or []
        c = sum(1 for s in suspects if s.get("verdict") == "confirmed")
        rj = sum(1 for s in suspects if s.get("verdict") == "rejected")
        u = len(suspects) - c - rj
        lines.append(
            f"- #{r.get('pr_number')} [{', '.join(r.get('groups', ['unknown']))}] "
            f"confirmed={c} rejected={rj} unclear={u}"
        )

    # Details
    lines.append("## Details")
    for r in results:
        pr_num = r.get("pr_number")
        title = (r.get("title") or "").strip()
        evidence = (r.get("evidence") or "").strip()
        suspects = r.get("suspects") or []
        groups_str = ", ".join(r.get("groups") or ["unknown"])

        lines.append(f"### PR #{pr_num}: {title}")
        lines.append(f"**Bug:** {evidence}")
        lines.append(f"**Groups:** {groups_str}")

        if not suspects:
            lines.append("**Result:** No suspects to validate.")
            lines.append("")
            continue

        for i, s in enumerate(suspects, 1):
            path = s.get("path") or ""
            func = s.get("function") or ""
            verdict = s.get("verdict") or "unclear"
            severity = s.get("severity") or ""
            confidence = s.get("confidence", 0)
            reason = s.get("validation_reason") or s.get("reason") or ""
            trigger_condition = s.get("trigger_condition") or ""
            repro_plan = s.get("repro_plan") or ""
            expected_failure = s.get("expected_failure") or ""
            location = f"{path}::{func}" if func else path
            lines.append(f"#### Suspect {i}: `{location}`")
            lines.append(f"**Verdict: {verdict}** (severity={severity}, confidence={confidence:.2f})")
            if reason:
                wrapped = textwrap.fill(reason, width=REPORT_WIDTH)
                lines.append(wrapped)
            if trigger_condition:
                lines.append("**Trigger condition:**")
                lines.append(textwrap.fill(trigger_condition, width=REPORT_WIDTH))
            if repro_plan:
                lines.append("**Repro plan:**")
                lines.append(textwrap.fill(repro_plan, width=REPORT_WIDTH))
            if expected_failure:
                lines.append("**Expected failure:**")
                lines.append(textwrap.fill(expected_failure, width=REPORT_WIDTH))

        test_strategy = r.get("test_strategy") or ""
        if test_strategy and any(s.get("verdict") == "confirmed" for s in suspects):
            lines.append("**Test strategy:**")
            lines.append(textwrap.fill(test_strategy, width=REPORT_WIDTH))
        lines.append("")

    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description="Phase3: validate suspects from Phase2")
    parser.add_argument("--test", nargs="?", const=2, type=int, help="process N PRs (default 2)")
    parser.add_argument("--workers", type=int, default=4, help="codex workers")
    parser.add_argument("--dry-run", action="store_true", help="use cache only, no codex calls")
    parser.add_argument("--rebuild", action="store_true", help="ignore cache and rebuild outputs")
    parser.add_argument("--reverse", action="store_true", help="process input records in reverse order")
    parser.add_argument(
        "--strictness",
        choices=STRICTNESS_LEVELS,
        default="baseline",
        help="filtering strictness (baseline/strict/stricter)",
    )
    args = parser.parse_args()

    repo_root = find_repo_root()
    out_dir = repo_root / "agent" / "test"
    out_dir.mkdir(parents=True, exist_ok=True)

    in_path = out_dir / "phase2.jsonl"
    if not in_path.exists():
        raise SystemExit(f"missing input: {in_path}")

    out_jsonl = out_dir / "phase3.jsonl"
    out_report = out_dir / "phase3_report.md"
    cache_path = out_dir / "phase3_cache.jsonl"

    template = load_prompt_template()

    records = load_jsonl(in_path)
    if not records:
        raise SystemExit(f"no records in {in_path}")

    # Only process records that have suspects
    records = [r for r in records if r.get("suspects")]

    if args.reverse:
        records = list(reversed(records))

    if args.test:
        records = records[: args.test]

    if args.rebuild:
        cache: dict[str, dict] = {}
        if not args.dry_run:
            cache_path.write_text("")
    else:
        cache = load_cache(cache_path)

    cache_lock = threading.Lock()
    filter_version = f"{DEFAULT_FILTER_RULES_VERSION}:{args.strictness}"

    log(
        f"repo={repo_root} prs_with_suspects={len(records)} workers={args.workers} "
        f"test_limit={args.test or 'all'} dry_run={args.dry_run} rebuild={args.rebuild} "
        f"order={'reverse' if args.reverse else 'forward'} strictness={args.strictness} "
        f"filter_version={filter_version}"
    )

    def validate_suspect(
        pr_num: int,
        suspect: dict,
        bug_description: str,
        suspect_idx: int,
    ) -> dict:
        path = suspect.get("path") or ""
        function = suspect.get("function") or ""
        reason = suspect.get("reason") or ""

        prompt = render_prompt(
            template,
            pr_number=str(pr_num),
            bug_description=bug_description,
            suspect_path=path,
            suspect_function=function,
            suspect_reason=reason,
        )
        prompt_hash = hash_prompt(prompt)
        cache_key = f"validate:pr:{pr_num}:suspect:{suspect_idx}"

        cached = cache.get(cache_key)
        if cached and cached.get("prompt_hash") == prompt_hash and not args.rebuild:
            if cached.get("filter_version") == filter_version:
                return cached.get("result", {})
            raw_cached = cached.get("raw") or ""
            if raw_cached:
                obj = json_from_text(raw_cached) or {}
                verdict = normalize_verdict(obj.get("verdict"))
                validation_reason = str(obj.get("reason") or "").strip()
                severity = normalize_severity(obj.get("severity"))
                confidence = normalize_confidence(obj.get("confidence"))
                trigger_condition = str(obj.get("trigger_condition") or "").strip()
                repro_plan = str(obj.get("repro_plan") or "").strip()
                expected_failure = str(obj.get("expected_failure") or "").strip()
                result = {
                    "path": path,
                    "function": function,
                    "reason": reason,
                    "verdict": verdict,
                    "validation_reason": validation_reason,
                    "trigger_condition": trigger_condition,
                    "repro_plan": repro_plan,
                    "expected_failure": expected_failure,
                    "severity": severity,
                    "confidence": confidence,
                }
                result = apply_strictness(result, args.strictness)
                cache_obj = {
                    "key": cache_key,
                    "prompt_hash": prompt_hash,
                    "filter_version": filter_version,
                    "raw": raw_cached,
                    "result": result,
                    "created": time.strftime("%Y-%m-%d %H:%M:%S"),
                }
                with cache_lock:
                    cache[cache_key] = cache_obj
                    append_cache(cache_path, cache_obj)
                return result

        if args.dry_run:
            return {
                "path": path,
                "function": function,
                "reason": reason,
                "verdict": "unclear",
                "validation_reason": "dry-run",
                "trigger_condition": "",
                "repro_plan": "",
                "expected_failure": "",
                "severity": "medium",
                "confidence": 0.0,
            }

        raw = run_codex(repo_root, prompt)
        obj = json_from_text(raw) or {}
        verdict = normalize_verdict(obj.get("verdict"))
        validation_reason = str(obj.get("reason") or "").strip()
        severity = normalize_severity(obj.get("severity"))
        confidence = normalize_confidence(obj.get("confidence"))
        trigger_condition = str(obj.get("trigger_condition") or "").strip()
        repro_plan = str(obj.get("repro_plan") or "").strip()
        expected_failure = str(obj.get("expected_failure") or "").strip()

        result = {
            "path": path,
            "function": function,
            "reason": reason,
            "verdict": verdict,
            "validation_reason": validation_reason,
            "trigger_condition": trigger_condition,
            "repro_plan": repro_plan,
            "expected_failure": expected_failure,
            "severity": severity,
            "confidence": confidence,
        }
        result = apply_strictness(result, args.strictness)

        cache_obj = {
            "key": cache_key,
            "prompt_hash": prompt_hash,
            "filter_version": filter_version,
            "raw": raw,
            "result": result,
            "created": time.strftime("%Y-%m-%d %H:%M:%S"),
        }
        with cache_lock:
            cache[cache_key] = cache_obj
            append_cache(cache_path, cache_obj)

        return result

    def process_one(record: dict) -> dict:
        pr_num = record.get("pr_number") or record.get("number")
        title = (record.get("title") or "").strip()
        groups = record.get("groups") or ["unknown"]
        evidence = record.get("evidence") or ""
        suspects = record.get("suspects") or []
        test_strategy = record.get("test_strategy") or ""
        practicality = record.get("practicality") or ""

        validated_suspects: list[dict] = []
        for idx, suspect in enumerate(suspects):
            result = validate_suspect(pr_num, suspect, evidence, idx)
            validated_suspects.append(result)

        return {
            "pr_number": pr_num,
            "title": title,
            "groups": groups,
            "evidence": evidence,
            "practicality": practicality,
            "suspects": validated_suspects,
            "test_strategy": test_strategy,
        }

    results: dict[int, dict] = {}
    with cf.ThreadPoolExecutor(max_workers=args.workers) as ex:
        futs = {ex.submit(process_one, r): r for r in records}
        done = 0
        for fut in cf.as_completed(futs):
            record = futs[fut]
            pr_num = record.get("pr_number") or record.get("number")
            try:
                results[pr_num] = fut.result()
            except Exception as e:
                results[pr_num] = {
                    "pr_number": pr_num,
                    "title": (record.get("title") or "").strip(),
                    "groups": record.get("groups") or ["unknown"],
                    "evidence": record.get("evidence") or "",
                    "practicality": record.get("practicality") or "",
                    "suspects": [],
                    "test_strategy": "",
                    "trigger_condition": "",
                    "repro_plan": "",
                    "expected_failure": "",
                }
            done += 1
            if done % LOG_EVERY == 0 or done == len(futs):
                log(f"processed {done}/{len(futs)}")

    ordered: list[dict] = []
    for record in records:
        pr_num = record.get("pr_number") or record.get("number")
        if pr_num in results:
            ordered.append(results[pr_num])

    if not args.dry_run:
        missing = sum(1 for r in ordered if validate_phase3(r))
        if missing:
            log(f"warning: {missing} records missing required fields")
        write_jsonl(out_jsonl, ordered)
        out_report.write_text(build_report(ordered))
        log(f"wrote {out_jsonl} and {out_report}")
    else:
        log("dry-run: skipped writing outputs")


if __name__ == "__main__":
    main()
