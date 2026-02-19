#!/usr/bin/env python3
"""Stage 3: Generate recall keywords for a rule, then rg-search the repo for candidates."""

import argparse
import json
import os
import subprocess

from common import (
    run_model, parse_json_loose, load_rules, list_rules, resolve_rule,
    print_rule_summary, rule_short_id,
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


def resolve_repo(repo_arg):
    if repo_arg:
        return os.path.abspath(repo_arg)
    result = subprocess.run(
        ["git", "rev-parse", "--show-toplevel"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    repo = result.stdout.strip()
    if not repo:
        raise RuntimeError("Not inside a git repo. Use --repo to specify one.")
    return repo


def process_one_rule(rule, idx, repo, model, max_per_keyword, out_dir):
    """Process a single rule: LLM recall -> rg search -> write candidates."""
    sid = rule_short_id(rule)
    general_rule = rule.get("general_rule", "")
    rule_id = rule.get("commit_id", f"rule_{idx}")
    out_path = os.path.join(out_dir, f"s3_candidates_{sid}.jsonl")

    print_rule_summary(idx, rule)

    prompt = PROMPT_RECALL.format(general_rule=general_rule)
    raw = run_model(prompt, model)
    parsed = parse_json_loose(raw)
    keywords = parsed.get("recall_keywords", [])

    if not keywords:
        print(f"  No recall keywords for rule #{idx}, skip.")
        return 0

    print(f"  Keywords: {keywords}")

    written = 0
    with open(out_path, "w", encoding="utf-8") as fout:
        for kw in keywords:
            matches = run_rg(kw, repo)
            count = 0
            for m in matches:
                if count >= max_per_keyword:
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

    print(f"  => {written} candidates -> {out_path}")
    return written


def main():
    parser = argparse.ArgumentParser(description="Stage 3: Recall candidates for rules.")
    parser.add_argument("--rules", default="s2_rules.jsonl",
                        help="Rules JSONL file (default: s2_rules.jsonl)")
    parser.add_argument("--rule", default=None,
                        help="Single rule: index number or commit hash prefix")
    parser.add_argument("--list-rules", action="store_true", help="List all rules and exit")
    parser.add_argument("--offset", type=int, default=0,
                        help="Skip first N rules (0-based, default: 0)")
    parser.add_argument("--limit", type=int, default=0,
                        help="Max rules to process (0 = all remaining, default: 0)")
    parser.add_argument("--repo", default=None,
                        help="Path to source repo (default: current repo root)")
    parser.add_argument("--out-dir", default=".",
                        help="Output directory for candidate files (default: .)")
    parser.add_argument("--model", choices=["claude", "codex"], required=True)
    parser.add_argument("--max-per-keyword", type=int, default=30)
    args = parser.parse_args()

    rules = load_rules(args.rules)
    if not rules:
        print(f"No rules found in {args.rules}")
        return

    if args.list_rules:
        list_rules(rules)
        return

    repo = resolve_repo(args.repo)

    # Single rule mode.
    if args.rule:
        idx, rule = resolve_rule(rules, args.rule)
        written = process_one_rule(
            rule, idx, repo, args.model, args.max_per_keyword, args.out_dir,
        )
        print(f"[DONE] Stage 3 => {written} candidates")
        return

    # Batch mode: rules[offset:offset+limit].
    total = len(rules)
    start = min(args.offset, total)
    end = total if args.limit == 0 else min(start + args.limit, total)
    batch = list(enumerate(rules))[start:end]

    if not batch:
        print(f"No rules in range [offset={args.offset}, limit={args.limit}] (total: {total})")
        return

    print(f"[INFO] Processing rules {start}..{end - 1} of {total} (batch size: {len(batch)})")
    os.makedirs(args.out_dir, exist_ok=True)

    total_written = 0
    for idx, rule in batch:
        written = process_one_rule(
            rule, idx, repo, args.model, args.max_per_keyword, args.out_dir,
        )
        total_written += written

    print(f"[DONE] Stage 3 => {len(batch)} rules, {total_written} total candidates")


if __name__ == "__main__":
    main()
