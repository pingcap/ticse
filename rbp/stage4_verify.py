#!/usr/bin/env python3
"""Stage 4: Verify each candidate snippet against a rule for violations."""

import argparse
import glob
import json
import re

from common import (
    PromptTooLongError, run_model, parse_json_loose,
    add_rule_args, require_rule, rule_short_id,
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


def main():
    parser = argparse.ArgumentParser(description="Stage 4: Verify candidates against a rule.")
    add_rule_args(parser)
    parser.add_argument("--candidates", default=None,
                        help="Candidates JSONL (default: auto-discover s3_candidates_<rule_id>.jsonl)")
    parser.add_argument("--out", default=None,
                        help="Output JSONL (default: s4_findings_<rule_id>.jsonl)")
    parser.add_argument("--model", choices=["claude", "codex"], required=True)
    parser.add_argument("--max-candidates", type=int, default=0,
                        help="Max candidates to check (0 = all)")
    args = parser.parse_args()

    _rules, idx, rule, sid = require_rule(args)

    general_rule = rule.get("general_rule", "")
    bug_category = rule.get("bug_category", "")
    seed_diff = rule.get("seed_diff", "")

    # Resolve candidates file
    candidates_path = args.candidates
    if not candidates_path:
        candidates_path = find_candidates_file(sid)
    if not candidates_path:
        raise RuntimeError(
            f"No candidates file found for rule {sid}. "
            f"Run stage3_recall.py first, or specify --candidates."
        )
    print(f"[CANDIDATES] {candidates_path}")

    out_path = args.out or f"s4_findings_{sid}.jsonl"
    written = 0

    with open(out_path, "a", encoding="utf-8") as fout:
        with open(candidates_path, "r", encoding="utf-8") as cf:
            for line in cf:
                if args.max_candidates and written >= args.max_candidates:
                    break

                candidate = json.loads(line)
                snippet = candidate["snippet"]
                if len(snippet) > 20000:
                    continue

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
                    raw = run_model(prompt, args.model)
                except PromptTooLongError:
                    print(f"  [SKIP] prompt too long: {candidate['file']}")
                    continue

                try:
                    parsed = parse_json_loose(raw)
                except (json.JSONDecodeError, RuntimeError):
                    continue

                fout.write(json.dumps(parsed, ensure_ascii=False) + "\n")
                written += 1

    print(f"[DONE] Stage 4 => {written} findings written to {out_path}")


if __name__ == "__main__":
    main()
