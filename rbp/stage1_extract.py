#!/usr/bin/env python3
"""Stage 1: Extract suspected bugfix commits from git history into JSONL."""

import argparse
import json
import os
import re
import subprocess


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
    # storage / infra
    "corrupt", "corruption", "inconsistent", "consistency", "atomic",
    "snapshot", "txn", "transaction", "rollback", "commit",
    "iterator", "boundary", "region", "split", "merge",
    # reliability
    "timeout", "hang", "stall",
]

NOISE_PATTERNS = [
    r"\brefactor\b", r"\bformat\b", r"\btypo\b", r"\bdoc(s)?\b",
    r"\breadme\b", r"\bchore\b", r"\bstyle\b", r"\bclippy\b",
    r"\brustfmt\b", r"\brename\b", r"\bcleanup\b", r"\blog(ging)?\b",
]

FIXES_PATTERNS = [
    r"^Fixes:\s",
    r"^Closes:\s",
    r"^Resolves:\s",
    r"\bfix(es|ed)?\b",
]


def run_git(args, cwd):
    p = subprocess.run(
        ["git"] + args, cwd=cwd,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    if p.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)} failed:\n{p.stderr}")
    return p.stdout


def parse_args():
    ap = argparse.ArgumentParser(description="Stage 1: Extract bugfix commits to JSONL.")
    ap.add_argument("--repo", default=None, help="Path to git repo (default: current repo root)")
    ap.add_argument("--branch", default=None, help="Branch to scan (default: current branch)")
    ap.add_argument("--out", default="s1_commits.jsonl", help="Output JSONL (default: s1_commits.jsonl)")
    ap.add_argument("--since", default=None, help="Since date or git relative (e.g. '2024-01-01')")
    ap.add_argument("--until", default=None, help="Until date")
    ap.add_argument("--max", type=int, default=0, help="Max commits (0 = no limit)")
    ap.add_argument("--context", type=int, default=20, help="Diff context lines (default: 20)")
    ap.add_argument("--include-merges", action="store_true", help="Include merge commits")
    ap.add_argument("--only-fixes-tag", action="store_true", help="Only keep commits with Fixes:/Closes:/Resolves:")
    ap.add_argument("--no-noise-filter", action="store_true", help="Disable noise pattern filtering")
    ap.add_argument("--keywords", default=None, help="Extra keywords (comma-separated)")
    ap.add_argument("--paths", default=None, help="Limit to paths (comma-separated)")
    return ap.parse_args()


def build_grep_regex(extra_keywords):
    kws = list(BUG_KEYWORDS)
    if extra_keywords:
        kws += [k.strip() for k in extra_keywords.split(",") if k.strip()]
    parts = [re.escape(k) for k in kws if k]
    return "(" + "|".join(parts) + ")"


def is_noise(msg):
    for pat in NOISE_PATTERNS:
        if re.search(pat, msg, flags=re.IGNORECASE | re.MULTILINE):
            return True
    return False


def has_fixes_tag(msg):
    for ln in msg.splitlines():
        for pat in FIXES_PATTERNS[:3]:
            if re.search(pat, ln, flags=re.IGNORECASE):
                return True
    return False


def extract_commit(repo, commit, context):
    message = run_git(["show", "-s", "--format=%B", commit], repo).strip()
    subject = run_git(["show", "-s", "--format=%s", commit], repo).strip()
    author = run_git(["show", "-s", "--format=%an <%ae>", commit], repo).strip()
    date_iso = run_git(["show", "-s", "--format=%cI", commit], repo).strip()

    name_status = run_git(["show", "--name-status", "--format=", commit], repo).strip()
    files = []
    if name_status:
        for line in name_status.splitlines():
            parts = line.split("\t", 1)
            if len(parts) == 2:
                files.append({"status": parts[0], "path": parts[1]})
            else:
                files.append({"status": "?", "path": line})

    shortstat = run_git(["show", "--shortstat", "--format=", commit], repo).strip()
    diff = run_git(["show", f"--unified={context}", "--format=", commit], repo)

    return {
        "commit_id": commit,
        "subject": subject,
        "message": message,
        "author": author,
        "committer_date": date_iso,
        "files": files,
        "shortstat": shortstat,
        "diff": diff,
    }


def main():
    args = parse_args()
    if args.repo:
        repo = os.path.abspath(args.repo)
    else:
        repo = subprocess.run(
            ["git", "rev-parse", "--show-toplevel"],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        ).stdout.strip()
        if not repo:
            raise RuntimeError("Not inside a git repo. Use --repo to specify one.")
    run_git(["rev-parse", "--is-inside-work-tree"], repo)

    grep_regex = build_grep_regex(args.keywords)

    branch = args.branch or run_git(["rev-parse", "--abbrev-ref", "HEAD"], repo).strip()
    print(f"[INFO] Scanning branch: {branch}")

    log_args = ["log", branch, "--date=iso-strict", "--format=%H", "--extended-regexp"]
    if not args.include_merges:
        log_args.append("--no-merges")
    if args.since:
        log_args += ["--since", args.since]
    if args.until:
        log_args += ["--until", args.until]
    log_args += ["-i", f"--grep={grep_regex}"]
    if args.paths:
        paths = [p.strip() for p in args.paths.split(",") if p.strip()]
        if paths:
            log_args += ["--"] + paths

    commits = run_git(log_args, repo).strip().splitlines()
    if not commits:
        print("No commits matched. Try relaxing keywords or disabling noise filter.")
        return

    kept = 0
    with open(args.out, "w", encoding="utf-8") as f:
        for c in commits:
            if args.max and kept >= args.max:
                break

            msg = run_git(["show", "-s", "--format=%B", c], repo).strip()

            if re.match(r"^Merge\b", msg, flags=re.IGNORECASE):
                continue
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
            obj["heuristics"] = {
                "matched_keywords": True,
                "has_fixes_tag": has_fixes_tag(obj["message"]),
                "is_noise": is_noise(obj["message"]) if (not args.no_noise_filter) else False,
            }

            f.write(json.dumps(obj, ensure_ascii=False) + "\n")
            kept += 1

    print(f"[DONE] Stage 1 => {kept} commits written to {args.out}")


if __name__ == "__main__":
    main()
