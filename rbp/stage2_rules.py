#!/usr/bin/env python3
"""Stage 2: LLM filters real bugfixes and extracts general rules."""

import argparse
import json

from common import run_model, parse_json_loose

FILTER_PROMPT = """You are a senior engineer maintaining a storage engine.

Commit:
{commit_json}

Return STRICT JSON:
{{
  "is_real_bug_fix": true/false,
  "reason": "...",
  "confidence": 0.0-1.0
}}
"""

RULE_PROMPT = """You are a senior distributed storage engineer.

Commit:
{commit_json}

Return STRICT JSON:
{{
  "root_cause": "...",
  "violated_invariant": "...",
  "general_rule": "...",
  "bug_category": "...",
  "confidence": 0.0-1.0
}}
"""


def main():
    parser = argparse.ArgumentParser(description="Stage 2: Filter bugfixes and extract rules.")
    parser.add_argument("--in", dest="input", default="s1_commits.jsonl",
                        help="Stage 1 output (default: s1_commits.jsonl)")
    parser.add_argument("--out", default="s2_rules.jsonl",
                        help="Output rules JSONL (default: s2_rules.jsonl)")
    parser.add_argument("--model", choices=["claude", "codex"], required=True)
    parser.add_argument("--offset", type=int, default=0,
                        help="Skip first N commits (0-based, default: 0)")
    parser.add_argument("--limit", type=int, default=0,
                        help="Max commits to process (0 = all remaining, default: 0)")
    args = parser.parse_args()

    # Load all lines, then slice by offset/limit.
    with open(args.input, "r", encoding="utf-8") as fin:
        all_lines = fin.readlines()

    total = len(all_lines)
    start = min(args.offset, total)
    end = total if args.limit == 0 else min(start + args.limit, total)
    batch = all_lines[start:end]

    if not batch:
        print(f"No commits in range [offset={args.offset}, limit={args.limit}] (total: {total})")
        return

    print(f"[INFO] Processing commits {start}..{end - 1} of {total} (batch size: {len(batch)})")

    processed = 0
    filtered = 0
    with open(args.out, "a", encoding="utf-8") as fout:
        for i, line in enumerate(batch):
            commit = json.loads(line)
            subject = commit.get("subject", "")[:70]
            global_idx = start + i
            print(f"  [{global_idx}/{total}] {subject}...", end="", flush=True)

            # Step 1: Filter
            filter_prompt = FILTER_PROMPT.format(commit_json=json.dumps(commit))
            raw_filter = run_model(filter_prompt, args.model)
            try:
                filter_result = parse_json_loose(raw_filter)
            except (json.JSONDecodeError, RuntimeError):
                print(" parse error, skip")
                continue

            if not filter_result.get("is_real_bug_fix", False):
                filtered += 1
                print(" not a bug fix")
                continue

            # Step 2: Extract rule
            rule_prompt = RULE_PROMPT.format(commit_json=json.dumps(commit))
            raw_rule = run_model(rule_prompt, args.model)
            try:
                rule_result = parse_json_loose(raw_rule)
            except (json.JSONDecodeError, RuntimeError):
                print(" rule parse error, skip")
                continue

            output = {
                "commit_id": commit.get("commit_id", ""),
                "subject": commit.get("subject", ""),
                "committer_date": commit.get("committer_date", ""),
                "root_cause": rule_result.get("root_cause", ""),
                "violated_invariant": rule_result.get("violated_invariant", ""),
                "general_rule": rule_result.get("general_rule", ""),
                "bug_category": rule_result.get("bug_category", ""),
                "confidence": rule_result.get("confidence", 0),
                "seed_diff": commit.get("diff", ""),
            }

            fout.write(json.dumps(output, ensure_ascii=False) + "\n")
            processed += 1
            print(" OK")

    print(f"[DONE] Stage 2 => {processed} rules extracted, {filtered} filtered out => {args.out}")


if __name__ == "__main__":
    main()
