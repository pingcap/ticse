#!/usr/bin/env python3
"""Stage 3: Generate recall keywords for a rule, then rg-search the repo for candidates."""

import argparse
import json
import os
import subprocess

from common import (
    run_model, parse_json_loose, add_rule_args, require_rule, rule_short_id,
)

SOURCE_EXTS = {".rs", ".go", ".c", ".cc", ".cpp", ".h", ".hpp", ".py", ".java", ".toml"}

PROMPT_RECALL = """You are generating static recall signals for a storage engine bug rule.

Bug Rule:
{general_rule}

Return STRICT JSON ONLY:

{{
  "recall_keywords": ["token1", "token2", "token3"]
}}

Constraints:
- Tokens must appear literally in source code.
- Prefer function names, method calls, type names, or operators.
- Maximum 5 tokens.
- No explanation.
"""


def run_rg(keyword, repo):
    cmd = [
        "rg", "-n", "--no-heading",
        "-g", "!*.jsonl", "-g", "!*.json", "-g", "!*.lock",
        "-g", "!target/", "-g", "!vendor/",
        keyword, repo,
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode not in [0, 1]:
        return []
    results = proc.stdout.strip().split("\n")
    return [r for r in results if r]


def extract_snippet(file_path, line_number, context=20):
    try:
        with open(file_path, "r", errors="ignore") as f:
            lines = f.readlines()
    except Exception:
        return None

    start = max(0, line_number - context - 1)
    end = min(len(lines), line_number + context)
    snippet = "".join(lines[start:end])
    return snippet, start + 1, end


def main():
    parser = argparse.ArgumentParser(description="Stage 3: Recall candidates for a rule.")
    add_rule_args(parser)
    parser.add_argument("--repo", required=True, help="Path to source repo to search")
    parser.add_argument("--out", default=None,
                        help="Output JSONL (default: s3_candidates_<rule_id>.jsonl)")
    parser.add_argument("--model", choices=["claude", "codex"], required=True)
    parser.add_argument("--max-per-keyword", type=int, default=30)
    args = parser.parse_args()

    _rules, idx, rule, sid = require_rule(args)

    general_rule = rule.get("general_rule", "")
    rule_id = rule.get("commit_id", f"rule_{idx}")

    out_path = args.out or f"s3_candidates_{sid}.jsonl"

    # Call LLM to generate recall keywords
    prompt = PROMPT_RECALL.format(general_rule=general_rule)
    raw = run_model(prompt, args.model)
    parsed = parse_json_loose(raw)
    keywords = parsed.get("recall_keywords", [])

    if not keywords:
        print("No recall keywords generated.")
        return

    print("Recall keywords:", keywords)

    written = 0
    with open(out_path, "w", encoding="utf-8") as fout:
        for kw in keywords:
            matches = run_rg(kw, args.repo)
            count = 0
            for m in matches:
                if count >= args.max_per_keyword:
                    break
                try:
                    file_path, line_str = m.split(":")[:2]
                    line_no = int(line_str)
                    snippet_data = extract_snippet(file_path, line_no)
                    if not snippet_data:
                        continue
                    snippet, start, end = snippet_data
                    obj = {
                        "rule_id": rule_id,
                        "file": file_path,
                        "start_line": start,
                        "end_line": end,
                        "snippet": snippet,
                        "matched_keyword": kw,
                    }
                    fout.write(json.dumps(obj, ensure_ascii=False) + "\n")
                    written += 1
                    count += 1
                except Exception:
                    continue

    print(f"[DONE] Stage 3 => {written} candidates written to {out_path}")


if __name__ == "__main__":
    main()
