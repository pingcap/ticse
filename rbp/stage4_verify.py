#!/usr/bin/env python3
"""Stage 4: Verify each candidate snippet against a rule for violations."""

import argparse
import glob
import json
import os

from common import (
    PromptTooLongError, run_model, parse_json_loose,
    load_rules, list_rules, resolve_rule, print_rule_summary, rule_short_id,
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


def process_one_rule(rule, idx, model, candidates_path, out_dir, offset, limit):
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

            fout.write(json.dumps(parsed, ensure_ascii=False) + "\n")
            written += 1
            violation = parsed.get("violation", False)
            print(f" {'VIOLATION' if violation else 'ok'}")

    print(f"  => {written} findings -> {out_path}")
    return written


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
    args = parser.parse_args()

    rules = load_rules(args.rules)
    if not rules:
        print(f"No rules found in {args.rules}")
        return

    if args.list_rules:
        list_rules(rules)
        return

    os.makedirs(args.out_dir, exist_ok=True)

    # Single rule mode: --offset/--limit apply to candidates within that rule.
    if args.rule:
        idx, rule = resolve_rule(rules, args.rule)
        sid = rule_short_id(rule)

        candidates_path = args.candidates
        if not candidates_path:
            candidates_path = find_candidates_file(sid)
        if not candidates_path:
            print(f"No candidates file found for rule {sid}. Run stage3 first, or use --candidates.")
            return

        written = process_one_rule(
            rule, idx, args.model, candidates_path, args.out_dir, args.offset, args.limit,
        )
        print(f"[DONE] Stage 4 => {written} findings")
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
    skipped_rules = 0
    for idx, rule in batch:
        sid = rule_short_id(rule)
        candidates_path = find_candidates_file(sid)
        if not candidates_path:
            print(f"  No candidates for rule #{idx} ({sid}), skip.")
            skipped_rules += 1
            continue

        written = process_one_rule(
            rule, idx, args.model, candidates_path, args.out_dir, 0, 0,
        )
        total_written += written

    print(f"[DONE] Stage 4 => {len(batch) - skipped_rules} rules, {total_written} total findings")


if __name__ == "__main__":
    main()
