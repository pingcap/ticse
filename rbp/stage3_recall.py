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

SOURCE_EXTS = {".rs"}
EXCLUDE_DIRS = {"target/", "target-cursor/", "vendor/", ".ai/", "node_modules/", ".git/"}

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


def should_include(file_path):
    """Filter: only keep source files, skip vendor/docs/build artifacts."""
    for d in EXCLUDE_DIRS:
        if f"/{d}" in file_path or file_path.startswith(d):
            return False
    ext = os.path.splitext(file_path)[1]
    return ext in SOURCE_EXTS


def run_rg(keyword, repo, paths=None):
    cmd = [
        "rg", "-n", "--no-heading", "--type", "rust",
        "-g", "!target/", "-g", "!target-cursor/", "-g", "!vendor/",
        "-g", "!.ai/",
        keyword,
    ]
    if paths:
        for p in paths:
            full = os.path.join(repo, p) if not os.path.isabs(p) else p
            cmd.append(full)
    else:
        cmd.append(repo)
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode not in [0, 1]:
        return []
    results = proc.stdout.strip().split("\n")
    return [r for r in results if r and should_include(r.split(":")[0])]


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


def deduplicate_candidates(candidates):
    """Merge overlapping snippet ranges from the same file.

    When multiple keywords hit the same file region, keep one merged entry
    with the widest range and all matched keywords.
    """
    # Group by file path.
    by_file = {}
    for c in candidates:
        by_file.setdefault(c["file"], []).append(c)

    merged = []
    for file_path, entries in by_file.items():
        entries.sort(key=lambda x: x["start_line"])
        acc = dict(entries[0])
        acc["matched_keyword"] = [acc["matched_keyword"]]
        for e in entries[1:]:
            # Overlapping or adjacent (within gap of context window).
            if e["start_line"] <= acc["end_line"] + 5:
                acc["end_line"] = max(acc["end_line"], e["end_line"])
                if e["matched_keyword"] not in acc["matched_keyword"]:
                    acc["matched_keyword"].append(e["matched_keyword"])
            else:
                merged.append(acc)
                acc = dict(e)
                acc["matched_keyword"] = [acc["matched_keyword"]]
        merged.append(acc)

    # Re-extract snippet for merged ranges, join keywords.
    for c in merged:
        mid = (c["start_line"] + c["end_line"]) // 2
        context = max(20, (c["end_line"] - c["start_line"]) // 2 + 5)
        snippet_data = extract_snippet(c["file"], mid, context)
        if snippet_data:
            c["snippet"], c["start_line"], c["end_line"] = snippet_data
        c["matched_keyword"] = ",".join(c["matched_keyword"])

    return merged


def process_one_rule(rule, idx, repo, model, max_per_keyword, out_dir, paths=None):
    """Process a single rule: LLM recall -> rg search -> deduplicate -> write candidates."""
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

    # Collect all raw candidates across keywords.
    raw_candidates = []
    for kw in keywords:
        matches = run_rg(kw, repo, paths)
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
                raw_candidates.append({
                    "rule_id": rule_id,
                    "file": file_path,
                    "start_line": start,
                    "end_line": end,
                    "snippet": snippet,
                    "matched_keyword": kw,
                })
                count += 1
            except Exception:
                continue

    before = len(raw_candidates)
    candidates = deduplicate_candidates(raw_candidates)
    print(f"  Dedup: {before} -> {len(candidates)} candidates")

    with open(out_path, "w", encoding="utf-8") as fout:
        for c in candidates:
            fout.write(json.dumps(c, ensure_ascii=False) + "\n")

    print(f"  => {len(candidates)} candidates -> {out_path}")
    return len(candidates)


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
    parser.add_argument("--paths", default=None,
                        help="Limit search to paths (comma-separated, e.g. 'components/kvengine')")
    args = parser.parse_args()

    rules = load_rules(args.rules)
    if not rules:
        print(f"No rules found in {args.rules}")
        return

    if args.list_rules:
        list_rules(rules)
        return

    repo = resolve_repo(args.repo)
    paths = [p.strip() for p in args.paths.split(",") if p.strip()] if args.paths else None
    if paths:
        print(f"[INFO] Search limited to: {paths}")

    # Single rule mode.
    if args.rule:
        idx, rule = resolve_rule(rules, args.rule)
        written = process_one_rule(
            rule, idx, repo, args.model, args.max_per_keyword, args.out_dir, paths,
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
            rule, idx, repo, args.model, args.max_per_keyword, args.out_dir, paths,
        )
        total_written += written

    print(f"[DONE] Stage 3 => {len(batch)} rules, {total_written} total candidates")


if __name__ == "__main__":
    main()
