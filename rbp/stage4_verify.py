#!/usr/bin/env python3
"""Stage 4: Verify each candidate snippet against a rule for violations."""

import argparse
import glob
import json
import os

from common import (
    PromptTooLongError, run_model, parse_json_loose,
    load_rules, list_rules, resolve_rule, print_rule_summary, rule_short_id,
    load_history, build_latest_history_map, parse_status_list, should_skip_by_history, append_history,
)

PROMPT_TEMPLATE = """You are verifying whether a candidate code snippet violates a known bug-fix rule.

========================
RULE
========================
General Rule:
{general_rule}

Bug Category:
{bug_category}

Historical Seed Diff:
{seed_diff}

========================
CANDIDATE
========================
File: {file}:{start_line}-{end_line}

{snippet}

========================
TASK
========================
Return STRICT JSON ONLY:

{{
  "file": "{file}",
  "violation": true/false,
  "reason": "...",
  "confidence": 0.0-1.0
}}

Constraints:
- Only mark violation=true if invariant is clearly broken.
- Prefer precision over recall.
- If context missing, lower confidence.
- If this looks like best-effort cleanup/reclaim code (non-critical background deletion) and no
  explicit contract requires propagating errors, prefer violation=false.
- No markdown.
"""

CONFIRM_PROMPT_TEMPLATE = """You are a strict reviewer whose job is to DISPROVE a suspected violation.

RULE:
{general_rule}

CANDIDATE FILE:
{file}:{start_line}-{end_line}

CANDIDATE SNIPPET:
{snippet}

INITIAL VERDICT:
- violation=true
- reason: {initial_reason}
- confidence: {initial_confidence}

Return STRICT JSON ONLY:
{{
  "confirm_violation": true/false,
  "reason": "...",
  "confidence": 0.0-1.0
}}

Review constraints:
- confirm_violation=true only when there is explicit evidence the invariant is broken in this snippet.
- If violation depends on missing surrounding context, set confirm_violation=false.
- If snippet is best-effort cleanup/reclaim and dropping errors is plausibly intentional, set false.
- No markdown.
"""


def find_candidates_file(sid):
    """Auto-discover s3_candidates_<sid>.jsonl."""
    pattern = f"s3_candidates_{sid}*.jsonl"
    matches = glob.glob(pattern)
    if len(matches) == 1:
        return matches[0]
    if len(matches) > 1:
        print(f"Multiple candidate files found: {matches}")
        print(f"Please specify --candidates explicitly.")
        raise SystemExit(1)
    return None


def parse_confidence(value, default=0.0):
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def confirm_positive(rule, candidate, initial_result, model):
    """Run a second-pass review to suppress likely false positives."""
    prompt = CONFIRM_PROMPT_TEMPLATE.format(
        general_rule=rule.get("general_rule", ""),
        file=candidate["file"],
        start_line=candidate["start_line"],
        end_line=candidate["end_line"],
        snippet=candidate["snippet"],
        initial_reason=initial_result.get("reason", ""),
        initial_confidence=initial_result.get("confidence", 0.0),
    )
    raw = run_model(prompt, model)
    return parse_json_loose(raw)


def process_one_rule(
    rule, idx, model, candidates_path, out_dir, offset, limit,
    min_violation_confidence, confirm_positives,
):
    """Verify candidates for a single rule."""
    sid = rule_short_id(rule)
    general_rule = rule.get("general_rule", "")
    bug_category = rule.get("bug_category", "")
    seed_diff = rule.get("seed_diff", "")

    print_rule_summary(idx, rule)
    print(f"  [CANDIDATES] {candidates_path}")

    with open(candidates_path, "r", encoding="utf-8") as cf:
        all_candidates = cf.readlines()

    total = len(all_candidates)
    start = min(offset, total)
    end = total if limit == 0 else min(start + limit, total)
    batch = all_candidates[start:end]
    is_complete_scan = (start == 0 and end == total)

    if not batch:
        print(f"  No candidates in range [offset={offset}, limit={limit}] (total: {total})")
        return 0

    # Include offset in filename to avoid conflicts when parallel.
    if offset > 0 or limit > 0:
        out_path = os.path.join(out_dir, f"s4_findings_{sid}_off{offset}.jsonl")
    else:
        out_path = os.path.join(out_dir, f"s4_findings_{sid}.jsonl")

    print(f"  Processing candidates {start}..{end - 1} of {total}")

    written = 0
    violations = 0
    with open(out_path, "w", encoding="utf-8") as fout:
        for i, line in enumerate(batch):
            candidate = json.loads(line)
            snippet = candidate["snippet"]
            if len(snippet) > 20000:
                continue

            global_idx = start + i
            file_short = candidate["file"].split("/")[-1]
            print(f"  [{global_idx}/{total}] {file_short}:{candidate['start_line']}...", end="", flush=True)

            prompt = PROMPT_TEMPLATE.format(
                general_rule=general_rule,
                bug_category=bug_category,
                seed_diff=seed_diff,
                file=candidate["file"],
                start_line=candidate["start_line"],
                end_line=candidate["end_line"],
                snippet=snippet,
            )

            try:
                raw = run_model(prompt, model)
            except PromptTooLongError:
                print(" too long, skip")
                continue

            try:
                parsed = parse_json_loose(raw)
            except (json.JSONDecodeError, RuntimeError):
                print(" parse error, skip")
                continue

            violation = bool(parsed.get("violation", False))
            conf = parse_confidence(parsed.get("confidence", 0.0))
            parsed["confidence"] = conf
            parsed["file"] = candidate["file"]

            if violation and conf < min_violation_confidence:
                parsed["violation"] = False
                parsed["reason"] = (
                    f"[downgraded_low_confidence<{min_violation_confidence}] "
                    + parsed.get("reason", "")
                )
                violation = False

            if violation and confirm_positives:
                try:
                    confirm = confirm_positive(rule, candidate, parsed, model)
                    confirm_ok = bool(confirm.get("confirm_violation", False))
                    confirm_conf = parse_confidence(confirm.get("confidence", 0.0))
                    parsed["review_reason"] = confirm.get("reason", "")
                    parsed["review_confidence"] = confirm_conf
                    if not confirm_ok:
                        parsed["violation"] = False
                        parsed["reason"] = (
                            "[downgraded_after_review] "
                            + confirm.get("reason", parsed.get("reason", ""))
                        )
                        violation = False
                    else:
                        parsed["confidence"] = min(conf, confirm_conf)
                except (PromptTooLongError, json.JSONDecodeError, RuntimeError):
                    # Keep first-pass result if second-pass review fails.
                    pass

            fout.write(json.dumps(parsed, ensure_ascii=False) + "\n")
            written += 1
            if violation:
                violations += 1
            print(f" {'VIOLATION' if violation else 'ok'}")

    print(f"  => {written} findings -> {out_path}")
    return written, violations, out_path, is_complete_scan


def main():
    parser = argparse.ArgumentParser(description="Stage 4: Verify candidates against rules.")
    parser.add_argument("--rules", default="s2_rules.jsonl",
                        help="Rules JSONL file (default: s2_rules.jsonl)")
    parser.add_argument("--rule", default=None,
                        help="Single rule: index number or commit hash prefix")
    parser.add_argument("--list-rules", action="store_true", help="List all rules and exit")
    parser.add_argument("--candidates", default=None,
                        help="Candidates JSONL (default: auto-discover s3_candidates_<rule_id>.jsonl)")
    parser.add_argument("--out-dir", default=".",
                        help="Output directory for findings (default: .)")
    parser.add_argument("--model", choices=["claude", "codex"], required=True)
    parser.add_argument("--offset", type=int, default=0,
                        help="Skip first N rules or candidates (0-based, default: 0)")
    parser.add_argument("--limit", type=int, default=0,
                        help="Max rules or candidates to process (0 = all remaining, default: 0)")
    parser.add_argument("--min-violation-confidence", type=float, default=0.80,
                        help="Auto-downgrade violation=true when confidence is below this threshold")
    parser.add_argument("--no-confirm-positives", action="store_true",
                        help="Disable second-pass review for violation=true results")
    parser.add_argument("--history", default="history.jsonl",
                        help="History JSONL for skipping/recording commit results (default: history.jsonl)")
    parser.add_argument("--skip-statuses", default="no_bug,false_positive,bug_found",
                        help="Comma-separated history statuses to skip")
    parser.add_argument("--force-rerun", action="store_true",
                        help="Ignore history and process rules anyway")
    args = parser.parse_args()

    rules = load_rules(args.rules)
    if not rules:
        print(f"No rules found in {args.rules}")
        return

    if args.list_rules:
        list_rules(rules)
        return

    os.makedirs(args.out_dir, exist_ok=True)
    skip_statuses = parse_status_list(args.skip_statuses)
    latest_history = {}
    if not args.force_rerun:
        latest_history = build_latest_history_map(load_history(args.history))

    # Single rule mode: --offset/--limit apply to candidates within that rule.
    if args.rule:
        idx, rule = resolve_rule(rules, args.rule)
        sid = rule_short_id(rule)
        commit_id = rule.get("commit_id", "")

        if not args.force_rerun and commit_id:
            should_skip, rec = should_skip_by_history(commit_id, latest_history, skip_statuses)
            if should_skip:
                print(
                    f"[SKIP] rule #{idx} ({sid}) skipped by history: "
                    f"status={rec.get('status', '?')}"
                )
                return

        candidates_path = args.candidates
        if not candidates_path:
            candidates_path = find_candidates_file(sid)
        if not candidates_path:
            print(f"No candidates file found for rule {sid}. Run stage3 first, or use --candidates.")
            return

        written, violations, out_path, is_complete_scan = process_one_rule(
            rule,
            idx,
            args.model,
            candidates_path,
            args.out_dir,
            args.offset,
            args.limit,
            args.min_violation_confidence,
            not args.no_confirm_positives,
        )
        if commit_id:
            if not is_complete_scan:
                status = "partial_review"
            else:
                status = "bug_found" if violations > 0 else "no_bug"
            append_history(args.history, {
                "stage": "stage4",
                "commit_id": commit_id,
                "rule_index": idx,
                "rule_short_id": sid,
                "model": args.model,
                "candidates_path": candidates_path,
                "findings_path": out_path,
                "findings_count": written,
                "violation_count": violations,
                "is_complete_scan": is_complete_scan,
                "status": status,
            })
        print(f"[DONE] Stage 4 => {written} findings, {violations} violations")
        return

    # Batch mode: --offset/--limit apply to rules. All candidates per rule.
    total = len(rules)
    start = min(args.offset, total)
    end = total if args.limit == 0 else min(start + args.limit, total)
    batch = list(enumerate(rules))[start:end]

    if not batch:
        print(f"No rules in range [offset={args.offset}, limit={args.limit}] (total: {total})")
        return

    print(f"[INFO] Processing rules {start}..{end - 1} of {total} (batch size: {len(batch)})")

    total_written = 0
    total_violations = 0
    skipped_rules = 0
    skipped_history = 0
    for idx, rule in batch:
        sid = rule_short_id(rule)
        commit_id = rule.get("commit_id", "")
        if not args.force_rerun and commit_id:
            should_skip, rec = should_skip_by_history(commit_id, latest_history, skip_statuses)
            if should_skip:
                skipped_history += 1
                print(
                    f"  [SKIP] rule #{idx} ({sid}) by history: "
                    f"status={rec.get('status', '?')}"
                )
                continue

        candidates_path = find_candidates_file(sid)
        if not candidates_path:
            print(f"  No candidates for rule #{idx} ({sid}), skip.")
            skipped_rules += 1
            continue

        written, violations, out_path, is_complete_scan = process_one_rule(
            rule,
            idx,
            args.model,
            candidates_path,
            args.out_dir,
            0,
            0,
            args.min_violation_confidence,
            not args.no_confirm_positives,
        )
        total_written += written
        total_violations += violations

        if commit_id:
            if not is_complete_scan:
                status = "partial_review"
            else:
                status = "bug_found" if violations > 0 else "no_bug"
            append_history(args.history, {
                "stage": "stage4",
                "commit_id": commit_id,
                "rule_index": idx,
                "rule_short_id": sid,
                "model": args.model,
                "candidates_path": candidates_path,
                "findings_path": out_path,
                "findings_count": written,
                "violation_count": violations,
                "is_complete_scan": is_complete_scan,
                "status": status,
            })

    print(
        f"[DONE] Stage 4 => {len(batch) - skipped_rules - skipped_history} rules processed, "
        f"{skipped_rules} missing candidates, {skipped_history} skipped by history, "
        f"{total_written} total findings, {total_violations} total violations"
    )


if __name__ == "__main__":
    main()
