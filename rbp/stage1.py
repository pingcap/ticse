#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import argparse
import json
import os
import re
import subprocess
from dataclasses import dataclass
from datetime import datetime
from typing import List, Dict, Any, Optional, Tuple


BUG_KEYWORDS = [
    # generic
    "fix", "bug", "defect", "incorrect", "wrong", "issue",
    # crash/panic
    "panic", "crash", "segfault", "oops", "assert", "abort",
    # concurrency
    "race", "deadlock", "lock", "unlock", "livelock",
    # memory safety
    "use-after-free", "uaf", "double free", "overflow", "underflow",
    "out-of-bounds", "oob", "null", "nullptr", "npe", "leak",
    # storage / infra-ish
    "corrupt", "corruption", "inconsistent", "consistency", "atomic",
    "snapshot", "txn", "transaction", "rollback", "commit",
    "iterator", "boundary", "region", "split", "merge",
    # reliability
    "timeout", "hang", "stall"
]

# commit message patterns that often indicate *non-bugfix* noise
NOISE_PATTERNS = [
    r"\brefactor\b", r"\bformat\b", r"\btypo\b", r"\bdoc(s)?\b",
    r"\breadme\b", r"\bchore\b", r"\bstyle\b", r"\bclippy\b",
    r"\brustfmt\b", r"\brename\b", r"\bcleanup\b", r"\blog(ging)?\b"
]

FIXES_PATTERNS = [
    r"^Fixes:\s",   # Linux style
    r"^Closes:\s",
    r"^Resolves:\s",
    r"\bfix(es|ed)?\b",  # fallback
]

def run_git(args: List[str], cwd: str) -> str:
    p = subprocess.run(
        ["git"] + args,
        cwd=cwd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )
    if p.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)} failed:\n{p.stderr}")
    return p.stdout

def parse_args():
    ap = argparse.ArgumentParser(description="Extract suspected bugfix commits and export JSONL.")
    ap.add_argument("--repo", default=".", help="Path to git repo (default: current dir)")
    ap.add_argument("--out", default="bugfix_commits.jsonl", help="Output JSONL path")
    ap.add_argument("--since", default=None, help="Since date (YYYY-MM-DD) or git rev/relative, e.g. '2024-01-01' or '2 years ago'")
    ap.add_argument("--until", default=None, help="Until date (YYYY-MM-DD) or git rev/relative")
    ap.add_argument("--max", type=int, default=0, help="Max commits to export (0 = no limit)")
    ap.add_argument("--context", type=int, default=20, help="Diff context lines (default: 20)")
    ap.add_argument("--include-merges", action="store_true", help="Include merge commits")
    ap.add_argument("--only-fixes-tag", action="store_true", help="Only keep commits containing 'Fixes:'/'Closes:'/'Resolves:' lines")
    ap.add_argument("--no-noise-filter", action="store_true", help="Disable noise pattern filtering")
    ap.add_argument("--keywords", default=None, help="Comma-separated extra keywords to include (added to default list)")
    ap.add_argument("--paths", default=None, help="Limit to paths (comma-separated), e.g. 'src/storage,engine'")
    return ap.parse_args()

def build_grep_regex(extra_keywords: Optional[str]) -> str:
    kws = list(BUG_KEYWORDS)
    if extra_keywords:
        kws += [k.strip() for k in extra_keywords.split(",") if k.strip()]
    # grep is case-insensitive via -i, but we can still OR them
    # Escape regex special chars minimally
    parts = [re.escape(k) for k in kws if k]
    return "(" + "|".join(parts) + ")"

def is_noise(msg: str) -> bool:
    for pat in NOISE_PATTERNS:
        if re.search(pat, msg, flags=re.IGNORECASE | re.MULTILINE):
            return True
    return False

def has_fixes_tag(msg: str) -> bool:
    lines = msg.splitlines()
    for ln in lines:
        for pat in FIXES_PATTERNS[:3]:
            if re.search(pat, ln, flags=re.IGNORECASE):
                return True
    return False

def extract_commit(repo: str, commit: str, context: int) -> Dict[str, Any]:
    # message
    message = run_git(["show", "-s", "--format=%B", commit], repo).strip()
    subject = run_git(["show", "-s", "--format=%s", commit], repo).strip()
    author = run_git(["show", "-s", "--format=%an <%ae>", commit], repo).strip()
    date_iso = run_git(["show", "-s", "--format=%cI", commit], repo).strip()
    # files changed
    name_status = run_git(["show", "--name-status", "--format=", commit], repo).strip()
    files = []
    if name_status:
        for line in name_status.splitlines():
            # e.g. "M\tpath/to/file"
            parts = line.split("\t", 1)
            if len(parts) == 2:
                files.append({"status": parts[0], "path": parts[1]})
            else:
                files.append({"status": "?", "path": line})

    # stats
    shortstat = run_git(["show", "--shortstat", "--format=", commit], repo).strip()

    # diff (exclude submodule noise)
    diff = run_git(["show", f"--unified={context}", "--format=", commit], repo)

    return {
        "commit_id": commit,
        "subject": subject,
        "message": message,
        "author": author,
        "committer_date": date_iso,
        "files": files,
        "shortstat": shortstat,
        "diff": diff
    }

def main():
    args = parse_args()
    repo = os.path.abspath(args.repo)

    # sanity check
    run_git(["rev-parse", "--is-inside-work-tree"], repo)

    grep_regex = build_grep_regex(args.keywords)

    log_args = ["log", "--all", "--date=iso-strict", "--format=%H", "--extended-regexp"]
    if not args.include_merges:
        log_args.append("--no-merges")
    # time range
    if args.since:
        log_args += ["--since", args.since]
    if args.until:
        log_args += ["--until", args.until]

    # message grep
    log_args += ["-i", f"--grep={grep_regex}"]

    # path limit
    if args.paths:
        paths = [p.strip() for p in args.paths.split(",") if p.strip()]
        if paths:
            log_args += ["--"] + paths

    commits = run_git(log_args, repo).strip().splitlines()
    if not commits:
        print("No commits matched. Try relaxing keywords or disabling noise filter.")
        return

    exported = 0
    kept = 0

    with open(args.out, "w", encoding="utf-8") as f:
        for c in commits:
            if args.max and kept >= args.max:
                break

            msg = run_git(["show", "-s", "--format=%B", c], repo).strip()

            # Skip merge commits (squash merges still have "Merge" in subject)
            if re.match(r"^Merge\b", msg, flags=re.IGNORECASE):
                continue

            # Require "fix" in commit message, but exclude "fix clippy" style commits
            if not re.search(r"\bfix\b", msg, flags=re.IGNORECASE):
                continue
            msg_lower = msg.lower()
            if "fix" in msg_lower and any(
                w in msg_lower for w in ("clippy", "warning", "compiler", "lint", "typo", "format", "rustfmt")
            ):
                continue

            if (not args.no_noise_filter) and is_noise(msg):
                continue

            if args.only_fixes_tag and (not has_fixes_tag(msg)):
                continue

            obj = extract_commit(repo, c, args.context)
            # quick extra metadata
            obj["heuristics"] = {
                "matched_keywords": True,
                "has_fixes_tag": has_fixes_tag(obj["message"]),
                "is_noise": is_noise(obj["message"]) if (not args.no_noise_filter) else False,
            }

            f.write(json.dumps(obj, ensure_ascii=False) + "\n")
            kept += 1
            exported += 1

    print(f"Exported {exported} commits to {args.out}")

if __name__ == "__main__":
    main()
