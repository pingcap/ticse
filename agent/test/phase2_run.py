#!/usr/bin/env python3
"""Phase2: extract bug pattern from each PR + search codebase for similar unfixed bugs."""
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
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from report_utils import report_header
from schema import validate_phase2

PROMPT_DIR = Path(__file__).resolve().parent / "prompts"
PROMPT_TEMPLATE = PROMPT_DIR / "phase2_analyze.md"

MAX_BODY_CHARS = 8000
MAX_COMMENTS_CHARS = 6000
MAX_DIFF_CHARS = 16000
MAX_ISSUES_CHARS = 6000
MAX_SUSPECTS = 3
MAX_BUG_DESC_CHARS = 600
REPORT_WIDTH = 100
LOG_EVERY = 10
DEFAULT_FILTER_RULES_VERSION = "v1"
STRICTNESS_LEVELS = ["baseline", "strict", "stricter"]


@dataclass
class Group:
    gid: str
    title: str
    paths: list[str]


def find_repo_root() -> Path:
    cur = Path(__file__).resolve()
    for parent in [cur] + list(cur.parents):
        if (parent / ".git").exists():
            return parent
    raise RuntimeError("repo root not found")


def log(msg: str) -> None:
    ts = time.strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def clip(text: str, limit: int) -> str:
    text = (text or "").strip()
    if not text:
        return ""
    if len(text) > limit:
        return text[:limit] + "\n[TRUNCATED]"
    return text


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


def normalize_path(path: str) -> str:
    cleaned = path.strip().rstrip(",")
    if ":" in cleaned:
        base, tail = cleaned.split(":", 1)
        if tail.isdigit():
            return base
    return cleaned


def parse_group_map(path: Path) -> list[Group]:
    text = path.read_text()
    groups: list[Group] = []
    current: Optional[Group] = None
    for raw_line in text.splitlines():
        line = raw_line.strip()
        m = re.match(r"^### Group ([A-Z]\d+):\s*(.+)$", line)
        if m:
            if current:
                groups.append(current)
            current = Group(gid=m.group(1), title=m.group(2).strip(), paths=[])
            continue
        if current is None:
            continue
        for p in re.findall(r"`([^`]+)`", raw_line):
            if "/" not in p:
                continue
            current.paths.append(normalize_path(p))
    if current:
        groups.append(current)
    for g in groups:
        seen: set[str] = set()
        deduped: list[str] = []
        for p in g.paths:
            p = p.strip()
            if not p or p in seen:
                continue
            seen.add(p)
            deduped.append(p)
        g.paths = deduped
    return groups


def extract_files_from_diff(diff_text: str) -> list[str]:
    files: list[str] = []
    seen: set[str] = set()
    for line in (diff_text or "").splitlines():
        if line.startswith("diff --git "):
            parts = line.split()
            if len(parts) >= 4:
                path = parts[3]
                if path.startswith("b/"):
                    path = path[2:]
                if path != "/dev/null" and path not in seen:
                    seen.add(path)
                    files.append(path)
            continue
        if line.startswith("+++ b/"):
            path = line[len("+++ b/"):].strip()
            if path != "/dev/null" and path not in seen:
                seen.add(path)
                files.append(path)
    return files


def group_match_count(files: list[str], paths: list[str]) -> int:
    count = 0
    for fpath in files:
        for p in paths:
            if fpath == p or fpath.startswith(p.rstrip("/") + "/"):
                count += 1
                break
    return count


def map_groups(files: list[str], groups: list[Group]) -> list[tuple[str, str]]:
    """Return all groups where at least one diff file matches a group path."""
    matched: list[tuple[str, str]] = []
    for g in groups:
        count = group_match_count(files, g.paths)
        if count > 0:
            matched.append((g.gid, g.title))
    if not matched:
        return [("unknown", "")]
    return matched


def merge_group_paths(group_ids: list[str], groups: list[Group]) -> list[str]:
    """Merge file paths from all matched groups into a single list."""
    seen: set[str] = set()
    merged: list[str] = []
    for g in groups:
        if g.gid not in group_ids:
            continue
        for p in g.paths:
            if p not in seen:
                seen.add(p)
                merged.append(p)
    return merged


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


def normalize_practicality(value: Optional[str]) -> str:
    if not value:
        return "unclear"
    v = str(value).strip().lower()
    if v in {"exists", "exist", "yes", "likely", "practical", "real"}:
        return "exists"
    if v in {"unlikely", "no", "improbable", "rare"}:
        return "unlikely"
    return "unclear"


def normalize_bug_description(value) -> str:
    if value is None:
        return ""
    if isinstance(value, list):
        text = "; ".join(str(v).strip() for v in value if str(v).strip())
    else:
        text = str(value).strip()
    if len(text) > MAX_BUG_DESC_CHARS:
        text = text[:MAX_BUG_DESC_CHARS] + "..."
    return text


def normalize_text_field(value, limit: int = 400) -> str:
    if value is None:
        return ""
    text = str(value).strip()
    if len(text) > limit:
        text = text[:limit] + "..."
    return text


def apply_strictness(result: dict, level: str) -> dict:
    if level == "baseline":
        return result
    practicality = result.get("practicality") or "unclear"
    suspects = list(result.get("suspects") or [])
    trigger_condition = result.get("trigger_condition") or ""
    repro_plan = result.get("repro_plan") or ""

    if level in {"strict", "stricter"}:
        if practicality != "exists":
            result["suspects"] = []
            return result
        if not trigger_condition or not repro_plan:
            result["suspects"] = []
            return result

    if level == "stricter":
        if safe_float(result.get("confidence")) < 0.6:
            result["suspects"] = []
            return result
        filtered: list[dict] = []
        for s in suspects:
            reason = str(s.get("reason") or "")
            path = str(s.get("path") or "")
            func = str(s.get("function") or "")
            if len(reason) < 40:
                continue
            if not path or not func:
                continue
            filtered.append(s)
        result["suspects"] = filtered
    return result


def normalize_suspects(value, repo_root: Path, exclude_files: list[str]) -> list[dict]:
    """Parse suspects from model output, excluding already-fixed files."""
    exclude_set = set()
    for f in exclude_files:
        exclude_set.add(f)
        if not f.startswith("/"):
            exclude_set.add(str((repo_root / f).resolve()))
    suspects: list[dict] = []
    if isinstance(value, list):
        for item in value:
            if not isinstance(item, dict):
                continue
            path = str(item.get("path", "")).strip()
            function = str(item.get("function", "")).strip()
            reason = str(item.get("reason", "")).strip()
            if not path:
                continue
            if not path.startswith("/"):
                abs_path = str((repo_root / path).resolve())
            else:
                abs_path = path
            # Skip files already fixed by the PR
            if path in exclude_set or abs_path in exclude_set:
                continue
            # Skip suspects without a meaningful reason
            if not reason or len(reason) < 10:
                continue
            suspects.append({"path": abs_path, "function": function, "reason": reason})
    if len(suspects) > MAX_SUSPECTS:
        suspects = suspects[:MAX_SUSPECTS]
    return suspects


def build_issues_text(issues: list[dict]) -> str:
    blocks: list[str] = []
    for iss in issues:
        num = iss.get("number")
        title = (iss.get("title") or "").strip()
        filtered = (iss.get("filtered") or "").strip()
        header = f"Issue #{num} {title}".strip()
        if filtered:
            blocks.append(f"{header}\n{filtered}".strip())
        else:
            blocks.append(header)
    return "\n\n".join(b for b in blocks if b)


def build_prompt_text(
    template: str,
    record: dict,
    group_ids: list[str],
    group_titles: dict[str, str],
    group_paths: list[str],
    diff_files: list[str],
) -> str:
    group_str = ", ".join(group_ids)
    titles = [group_titles.get(g, "") for g in group_ids if group_titles.get(g)]
    group_title_str = ("- " + ", ".join(titles)) if titles else ""
    group_paths_text = "\n".join(f"- {p}" for p in group_paths[:40]) or "- (none)"
    diff_files_text = "\n".join(f"- {p}" for p in diff_files) or "- (none)"

    return render_prompt(
        template,
        pr_number=str(record.get("number") or record.get("pr_number") or ""),
        title=(record.get("title") or "").strip(),
        group=group_str,
        group_title=group_title_str,
        filter_reason=(record.get("filter_reason") or "").strip(),
        body=clip(record.get("body_filtered") or "", MAX_BODY_CHARS),
        reviews=clip(record.get("reviews_filtered") or "", MAX_COMMENTS_CHARS),
        review_comments=clip(record.get("review_comments_filtered") or "", MAX_COMMENTS_CHARS),
        pr_comments=clip(record.get("pr_comments_filtered") or "", MAX_COMMENTS_CHARS),
        issues=clip(build_issues_text(record.get("issues") or []), MAX_ISSUES_CHARS),
        diff=clip(record.get("diff_filtered") or "", MAX_DIFF_CHARS),
        group_paths=group_paths_text,
        diff_files=diff_files_text,
    )


def hash_prompt(prompt: str) -> str:
    return hashlib.sha256(prompt.encode("utf-8")).hexdigest()[:16]


def build_result_from_obj(
    obj: dict,
    pr_num: int,
    title: str,
    group_ids: list[str],
    diff_files: list[str],
    repo_root: Path,
) -> dict:
    bug_description = normalize_bug_description(obj.get("bug_description"))
    practicality = normalize_practicality(obj.get("practicality"))
    suspects = normalize_suspects(obj.get("suspects"), repo_root, diff_files)
    test_strategy = str(obj.get("test_strategy") or "").strip()
    trigger_condition = normalize_text_field(obj.get("trigger_condition"))
    repro_plan = normalize_text_field(obj.get("repro_plan"))
    expected_failure = normalize_text_field(obj.get("expected_failure"))
    confidence = normalize_confidence(obj.get("confidence"))

    return {
        "pr_number": pr_num,
        "title": title,
        "groups": group_ids,
        "evidence": bug_description,
        "practicality": practicality,
        "suspects": suspects,
        "test_strategy": test_strategy,
        "trigger_condition": trigger_condition,
        "repro_plan": repro_plan,
        "expected_failure": expected_failure,
        "confidence": confidence,
    }


def build_report(results: list[dict]) -> str:
    total = len(results)
    with_suspects = sum(1 for r in results if r.get("suspects"))
    no_suspects = total - with_suspects

    lines: list[str] = []
    lines.extend(report_header("Phase 2 Report: Bug Analysis + Similar Bug Search", with_time=False))
    lines.append("## Stats")
    lines.append(f"- Total bugs analyzed: {total}")
    lines.append(f"- Bugs with similar suspects found: {with_suspects}")
    lines.append(f"- Bugs with no similar suspects: {no_suspects}")

    # Summary table
    lines.append("## Summary")
    for r in results:
        suspects = r.get("suspects") or []
        groups_str = ", ".join(r.get("groups") or ["unknown"])
        status = f"{len(suspects)} suspects" if suspects else "no suspects"
        lines.append(
            f"- #{r.get('pr_number')} [{groups_str}] {status} "
            f"confidence={r.get('confidence', 0):.2f}"
        )

    # Per-bug details
    lines.append("## Bug Details")
    for r in results:
        pr_num = r.get("pr_number")
        title = (r.get("title") or "").strip()
        evidence = (r.get("evidence") or "").strip()
        suspects = r.get("suspects") or []
        practicality = r.get("practicality") or ""
        test_strategy = r.get("test_strategy") or ""
        trigger_condition = r.get("trigger_condition") or ""
        repro_plan = r.get("repro_plan") or ""
        expected_failure = r.get("expected_failure") or ""
        confidence = r.get("confidence", 0)
        groups_str = ", ".join(r.get("groups") or ["unknown"])

        lines.append(f"### Bug from PR #{pr_num}: {title}")
        lines.append(f"**Bug description:** {evidence}")
        lines.append(f"**Groups:** {groups_str}")

        if not suspects:
            lines.append("**Result:** No similar suspects found in this component.")
            lines.append("")
            continue

        lines.append(f"**Similar suspects found:** {len(suspects)}")
        lines.append(f"**Confidence:** {confidence:.2f}")
        if practicality:
            lines.append(f"**Practicality:** {practicality}")
        if trigger_condition:
            lines.append("**Trigger condition:**")
            lines.append(textwrap.fill(trigger_condition, width=REPORT_WIDTH))
        if repro_plan:
            lines.append("**Repro plan:**")
            lines.append(textwrap.fill(repro_plan, width=REPORT_WIDTH))
        if expected_failure:
            lines.append("**Expected failure:**")
            lines.append(textwrap.fill(expected_failure, width=REPORT_WIDTH))

        for i, s in enumerate(suspects, 1):
            path = s.get("path") or ""
            func = s.get("function") or ""
            reason = s.get("reason") or ""
            location = f"{path}::{func}" if func else path
            lines.append(f"#### Suspect {i}: `{location}`")
            if reason:
                wrapped = textwrap.fill(reason, width=REPORT_WIDTH)
                lines.append(wrapped)

        if test_strategy:
            lines.append("**Test strategy:**")
            lines.append(textwrap.fill(test_strategy, width=REPORT_WIDTH))
        lines.append("")

    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description="Phase2: extract bug pattern + search for similar bugs")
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

    in_path = out_dir / "phase1_pr_details.jsonl"
    if not in_path.exists():
        raise SystemExit(f"missing input: {in_path}")

    group_map_path = out_dir / "kvengine-correctness-bug-discovery-phase2.md"
    if not group_map_path.exists():
        raise SystemExit(f"missing group map: {group_map_path}")

    out_jsonl = out_dir / "phase2.jsonl"
    out_report = out_dir / "phase2_report.md"
    cache_path = out_dir / "phase2_cache.jsonl"

    groups = parse_group_map(group_map_path)
    group_titles = {g.gid: g.title for g in groups}
    template = load_prompt_template()

    records = load_jsonl(in_path)
    if not records:
        raise SystemExit(f"no records in {in_path}")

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
        f"repo={repo_root} prs={len(records)} workers={args.workers} "
        f"test_limit={args.test or 'all'} dry_run={args.dry_run} rebuild={args.rebuild} "
        f"order={'reverse' if args.reverse else 'forward'} strictness={args.strictness} "
        f"filter_version={filter_version}"
    )

    def process_one(record: dict) -> dict:
        pr_num = record.get("number") or record.get("pr_number")
        title = (record.get("title") or "").strip()
        diff_text = record.get("diff_filtered") or ""
        diff_files = extract_files_from_diff(diff_text)

        matched = map_groups(diff_files, groups)
        group_ids = [g[0] for g in matched]
        all_paths = merge_group_paths(group_ids, groups)

        prompt = build_prompt_text(template, record, group_ids, group_titles, all_paths, diff_files)
        prompt_hash = hash_prompt(prompt)
        cache_key = f"analysis:pr:{pr_num}"

        cached = cache.get(cache_key)
        if cached and cached.get("prompt_hash") == prompt_hash and not args.rebuild:
            if cached.get("filter_version") == filter_version:
                return cached.get("result", {})
            # Re-apply filter rules on cached raw output
            raw_cached = cached.get("raw") or ""
            if raw_cached:
                obj = json_from_text(raw_cached) or {}
                result = build_result_from_obj(obj, pr_num, title, group_ids, diff_files, repo_root)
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
                "pr_number": pr_num,
                "title": title,
                "groups": group_ids,
                "evidence": "dry-run: no cached result",
                "practicality": "unclear",
                "suspects": [],
                "test_strategy": "",
                "trigger_condition": "",
                "repro_plan": "",
                "expected_failure": "",
                "confidence": 0.0,
            }

        raw = run_codex(repo_root, prompt)
        obj = json_from_text(raw) or {}
        result = build_result_from_obj(obj, pr_num, title, group_ids, diff_files, repo_root)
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

    results: dict[int, dict] = {}
    with cf.ThreadPoolExecutor(max_workers=args.workers) as ex:
        futs = {ex.submit(process_one, r): r for r in records}
        done = 0
        for fut in cf.as_completed(futs):
            record = futs[fut]
            pr_num = record.get("number") or record.get("pr_number")
            try:
                results[pr_num] = fut.result()
            except Exception as e:
                results[pr_num] = {
                    "pr_number": pr_num,
                    "title": (record.get("title") or "").strip(),
                    "groups": ["unknown"],
                    "evidence": f"error: {e}",
                    "practicality": "unclear",
                    "suspects": [],
                    "test_strategy": "",
                    "trigger_condition": "",
                    "repro_plan": "",
                    "expected_failure": "",
                    "confidence": 0.0,
                }
            done += 1
            if done % LOG_EVERY == 0 or done == len(futs):
                log(f"processed {done}/{len(futs)}")

    ordered: list[dict] = []
    for record in records:
        pr_num = record.get("number") or record.get("pr_number")
        if pr_num in results:
            ordered.append(results[pr_num])

    if not args.dry_run:
        missing = sum(1 for r in ordered if validate_phase2(r))
        if missing:
            log(f"warning: {missing} records missing required fields")
        write_jsonl(out_jsonl, ordered)
        out_report.write_text(build_report(ordered))
        log(f"wrote {out_jsonl} and {out_report}")
    else:
        log("dry-run: skipped writing outputs")


if __name__ == "__main__":
    main()
