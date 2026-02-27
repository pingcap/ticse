#!/usr/bin/env python3
"""Stage 3: Generate recall keywords for a rule, then rg-search the repo for candidates."""

import argparse
import json
import os
import re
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

# Patterns that indicate non-production code.
NON_PROD_PATH_PATTERNS = [
    "/test_", "_test.rs", "/tests/", "/fuzz/", "/benches/",
    "/metrics.rs", "/metrics/",
    "/cmd/", "examples/",
]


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


def is_non_prod_path(file_path):
    """Check if a file path looks like test/fuzz/metrics code."""
    for pat in NON_PROD_PATH_PATTERNS:
        if pat in file_path:
            return True
    return False


def extract_scope_from_diff(seed_diff):
    """Extract module directories from the seed_diff file paths."""
    files = re.findall(r"--- a/(.*)", seed_diff)
    dirs = set()
    for f in files:
        parts = f.rsplit("/", 1)
        if len(parts) == 2:
            dirs.add(parts[0])
    return sorted(dirs)


def files_containing(keyword, repo, paths=None):
    """Return set of file paths that contain keyword."""
    cmd = [
        "rg", "-l", "--type", "rust",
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
        return set()
    return {f.strip() for f in proc.stdout.strip().split("\n")
            if f.strip() and should_include(f.strip())}


def inverted_recall(rule, repo, paths=None):
    """Find files that have context_signals but lack guard_signals.

    Returns list of candidate file paths.
    """
    context_signals = rule.get("context_signals", [])
    guard_signals = rule.get("guard_signals", [])

    if not context_signals:
        return None  # Caller should fall back to keyword recall.

    # Find files containing ALL context signals.
    file_sets = []
    for sig in context_signals:
        file_sets.append(files_containing(sig, repo, paths))

    if not file_sets:
        return []

    # Intersection: files must have all context signals.
    candidates = file_sets[0]
    for fs in file_sets[1:]:
        candidates = candidates & fs

    if not candidates:
        return []

    # Remove files that already have guard signals.
    for guard in guard_signals:
        guarded = files_containing(guard, repo, paths)
        candidates = candidates - guarded

    # Remove non-production files.
    candidates = {f for f in candidates if not is_non_prod_path(f)}

    return sorted(candidates)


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


def keyword_recall(rule, idx, repo, model, max_per_keyword, paths=None):
    """Original keyword-based recall: LLM generates keywords, rg searches."""
    general_rule = rule.get("general_rule", "")
    rule_id = rule.get("commit_id", f"rule_{idx}")

    prompt = PROMPT_RECALL.format(general_rule=general_rule)
    raw = run_model(prompt, model)
    parsed = parse_json_loose(raw)
    keywords = parsed.get("recall_keywords", [])

    if not keywords:
        print(f"  No recall keywords for rule #{idx}, skip.")
        return []

    print(f"  Keywords (fallback): {keywords}")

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

    return raw_candidates


def file_to_candidates(file_path, rule_id, context_signals):
    """Convert a file path into candidate entries at each context_signal hit."""
    candidates = []
    try:
        with open(file_path, "r", errors="ignore") as f:
            lines = f.readlines()
    except Exception:
        return candidates

    content = "".join(lines)
    for sig in context_signals:
        # Find all line numbers where this signal appears.
        for i, line in enumerate(lines):
            if sig in line:
                snippet_data = extract_snippet(file_path, i + 1)
                if snippet_data:
                    snippet, start, end = snippet_data
                    candidates.append({
                        "rule_id": rule_id,
                        "file": file_path,
                        "start_line": start,
                        "end_line": end,
                        "snippet": snippet,
                        "matched_keyword": sig,
                    })
                break  # One entry per signal per file is enough.

    return candidates


def resolve_search_paths(rule, repo, cli_paths):
    """Determine search paths: CLI --paths > rule applicable_modules > seed_diff scope > whole repo."""
    if cli_paths:
        return cli_paths

    applicable = rule.get("applicable_modules", [])
    if applicable:
        # Verify the paths exist.
        valid = [p for p in applicable if os.path.exists(os.path.join(repo, p))]
        if valid:
            return valid

    seed_diff = rule.get("seed_diff", "")
    if seed_diff:
        scope = extract_scope_from_diff(seed_diff)
        # Expand to parent directories for broader search.
        expanded = set()
        for d in scope:
            expanded.add(d)
            parts = d.split("/")
            if len(parts) >= 2:
                expanded.add("/".join(parts[:2]))
        valid = [p for p in expanded if os.path.exists(os.path.join(repo, p))]
        if valid:
            return sorted(valid)

    return None  # Whole repo.


def process_one_rule(rule, idx, repo, model, max_per_keyword, out_dir, paths=None):
    """Process a single rule: inverted recall with keyword fallback."""
    sid = rule_short_id(rule)
    rule_id = rule.get("commit_id", f"rule_{idx}")
    out_path = os.path.join(out_dir, f"s3_candidates_{sid}.jsonl")

    print_rule_summary(idx, rule)

    # Resolve search scope.
    search_paths = resolve_search_paths(rule, repo, paths)
    if search_paths:
        print(f"  Scope: {search_paths}")

    # Try inverted recall first.
    context_signals = rule.get("context_signals", [])
    guard_signals = rule.get("guard_signals", [])

    raw_candidates = []
    if context_signals:
        print(f"  Context signals: {context_signals}")
        print(f"  Guard signals: {guard_signals}")

        inv_files = inverted_recall(rule, repo, search_paths)
        if inv_files is not None and len(inv_files) > 0:
            print(f"  Inverted recall: {len(inv_files)} files (have context, lack guard)")
            for fp in inv_files:
                raw_candidates.extend(
                    file_to_candidates(fp, rule_id, context_signals)
                )
        else:
            print(f"  Inverted recall: 0 files, falling back to keyword recall")
            raw_candidates = keyword_recall(
                rule, idx, repo, model, max_per_keyword, search_paths,
            )
    else:
        # No context/guard signals in rule — use keyword recall.
        print(f"  No context/guard signals, using keyword recall")
        raw_candidates = keyword_recall(
            rule, idx, repo, model, max_per_keyword, search_paths,
        )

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
