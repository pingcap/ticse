#!/usr/bin/env python3
"""Stage 1: Extract suspected bugfix commits from git history into JSONL."""

import argparse
import json
import os
import re
import subprocess


# --- Classification Rules ---

# Subjects matching these patterns are very likely real bug fixes.
# Checked against subject line only.
STRONG_FIX_PATTERNS = [
    r"^fix[\s:(]",                      # "fix: ...", "fix(...)", "fix ..."
    r"\bfix(es|ed)?\s+(bug|race|deadlock|panic|crash|corrupt|leak|hang|stall)\b",
    r"\bbugfix\b",
]

# Subjects matching these are likely non-bugfix even if "fix" appears.
# Checked against subject line only.
TRIVIAL_FIX_PATTERNS = [
    r"^fix\s*$",                        # bare "fix" with nothing else
    r"\bfix\s+(ci|build|compile|comment|typo|format|lint|warning)\b",
    r"\bfix\s+(clippy|rustfmt|rustc)\b",
    r"\bfix\s+(deps?\b|dep[)])",        # "fix(deps): ..." or "fix dep"
    r"\bfix\s+review\b",               # "fix review comments"
    r"\bfix\s+deep\s+review\b",
    r"\bfix\s+flaky\s+test",           # flaky test fixes are test maintenance
    r"\bfix\s+unstable\s+test",
    r"\bfix\s+grafana\b",              # dashboard fixes
    r"\bfix\s+table\s+name\b",         # config/naming fixes
    r"\bfix\s+default\b",              # default value fixes (config)
    r"\bfix\s+log\b",                  # logging fixes
]

# Body-level noise: if subject has NO "fix" but body does, skip if body
# matches these patterns (common in squash-merge sub-commits).
BODY_NOISE_PATTERNS = [
    r"fix\s+(bug\s+)?by\s+rebase",
    r"fix\s+(merge\s+)?conflict",
    r"fix\s+according\s+to\s+review",
    r"address\s+review\s+comments",
]

# Full-message noise patterns (applied to subject).
NOISE_PATTERNS = [
    r"^refactor\b", r"^chore\b", r"^docs?\b", r"^style\b", r"^test\b",
    r"\brefactor\b", r"\bformat\b", r"\btypo\b", r"\bdoc(s)?\b",
    r"\breadme\b", r"\bchore\b", r"\bstyle\b", r"\bclippy\b",
    r"\brustfmt\b", r"\brename\b", r"\bcleanup\b", r"\blog(ging)?\b",
]

# Files that don't count as production code changes.
NON_PROD_EXTENSIONS = {
    ".md", ".txt", ".json", ".yaml", ".yml", ".toml",
    ".lock", ".gitignore", ".editorconfig",
}
NON_PROD_PATHS = [
    "tests/", "test/", "doc/", "docs/", "scripts/",
    "metrics/grafana/", ".github/", "ci/",
]

# git log --grep uses these to cast a wide net; Python-side filtering is strict.
GIT_GREP_KEYWORDS = [
    "fix", "bug", "bugfix", "defect",
    "panic", "crash", "deadlock", "race",
    "corrupt", "corruption", "data loss",
    "use-after-free", "double free", "overflow",
    "leak", "hang", "stall",
]

FIXES_PATTERNS = [
    r"^Fixes:\s",
    r"^Closes:\s",
    r"^Resolves:\s",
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
    ap.add_argument("--min-prod-files", type=int, default=1,
                     help="Min production files changed (default: 1)")
    ap.add_argument("--include-merges", action="store_true", help="Include merge commits")
    ap.add_argument("--only-fixes-tag", action="store_true",
                     help="Only keep commits with Fixes:/Closes:/Resolves:")
    ap.add_argument("--no-noise-filter", action="store_true", help="Disable noise pattern filtering")
    ap.add_argument("--no-trivial-filter", action="store_true", help="Disable trivial fix filtering")
    ap.add_argument("--keywords", default=None, help="Extra git grep keywords (comma-separated)")
    ap.add_argument("--paths", default=None, help="Limit to paths (comma-separated)")
    ap.add_argument("-v", "--verbose", action="store_true", help="Print skip reasons")
    return ap.parse_args()


def build_grep_regex(extra_keywords):
    kws = list(GIT_GREP_KEYWORDS)
    if extra_keywords:
        kws += [k.strip() for k in extra_keywords.split(",") if k.strip()]
    parts = [re.escape(k) for k in kws if k]
    return "(" + "|".join(parts) + ")"


def has_fixes_tag(msg):
    for ln in msg.splitlines():
        for pat in FIXES_PATTERNS:
            if re.search(pat, ln, flags=re.IGNORECASE):
                return True
    return False


def is_prod_file(path):
    """Check if a file path is production code (not test/doc/config)."""
    ext = os.path.splitext(path)[1].lower()
    if ext in NON_PROD_EXTENSIONS:
        return False
    for prefix in NON_PROD_PATHS:
        if path.startswith(prefix):
            return False
    return True


def classify_commit(subject, message, files, verbose=False):
    """Classify a commit. Returns (keep: bool, reason: str, confidence: str)."""
    subj_lower = subject.lower().strip()

    # --- Rule 1: Skip merge commits ---
    if re.match(r"^merge\b", subj_lower):
        return False, "merge commit", ""

    # --- Rule 2: Check subject for "fix" ---
    has_fix_in_subject = bool(re.search(r"\bfix(es|ed|ing)?\b", subj_lower))
    has_fix_in_body = bool(re.search(r"\bfix(es|ed|ing)?\b", message.lower()))
    has_bugfix_keyword = bool(re.search(r"\b(bugfix|bug\s*fix)\b", subj_lower))

    # If "fix" only appears in body (not subject), check for body noise.
    if not has_fix_in_subject and has_fix_in_body:
        for pat in BODY_NOISE_PATTERNS:
            if re.search(pat, message, flags=re.IGNORECASE):
                return False, f"fix only in body (noise: {pat})", ""
        # "fix" in body but not subject — likely a feature with squash sub-commits.
        # Only keep if subject has other strong bug signals.
        if not has_bugfix_keyword and not re.search(
            r"\b(panic|crash|deadlock|race|corrupt|leak|data.?loss)\b", subj_lower
        ):
            return False, "fix only in body, no bug signal in subject", ""

    # Must have some fix signal to proceed.
    if not has_fix_in_subject and not has_bugfix_keyword:
        return False, "no fix keyword in subject", ""

    # --- Rule 3: Trivial fix filter ---
    for pat in TRIVIAL_FIX_PATTERNS:
        if re.search(pat, subj_lower):
            return False, f"trivial fix ({pat})", ""

    # --- Rule 4: Subject noise filter ---
    for pat in NOISE_PATTERNS:
        if re.search(pat, subj_lower):
            return False, f"noise pattern in subject ({pat})", ""

    # --- Rule 5: Dependency update commits ---
    if re.search(r"fix\(deps?\)", subj_lower) or re.search(
        r"\bupdate\s+(rust\s+)?crate\b", subj_lower
    ):
        return False, "dependency update", ""

    # --- Rule 6: Production file check ---
    prod_files = [f for f in files if is_prod_file(f)]
    if not prod_files:
        return False, "no production files changed", ""

    # --- Rule 7: Confidence scoring ---
    confidence = "medium"
    for pat in STRONG_FIX_PATTERNS:
        if re.search(pat, subj_lower):
            confidence = "high"
            break
    if has_fixes_tag(message):
        confidence = "high"

    return True, "passed all filters", confidence


def extract_commit(repo, commit, context):
    fmt = "%H%x00%s%x00%B%x00%an <%ae>%x00%cI"
    raw = run_git(["show", "-s", f"--format={fmt}", commit], repo).strip()
    parts = raw.split("\x00", 4)
    commit_id, subject, message, author, date_iso = parts

    name_status = run_git(["show", "--name-status", "--format=", commit], repo).strip()
    files = []
    if name_status:
        for line in name_status.splitlines():
            cols = line.split("\t", 1)
            if len(cols) == 2:
                files.append({"status": cols[0], "path": cols[1]})
            else:
                files.append({"status": "?", "path": line})

    shortstat = run_git(["show", "--shortstat", "--format=", commit], repo).strip()
    diff = run_git(["show", f"--unified={context}", "--format=", commit], repo)

    return {
        "commit_id": commit_id,
        "subject": subject.strip(),
        "message": message.strip(),
        "author": author.strip(),
        "committer_date": date_iso.strip(),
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
        print("No commits matched. Try relaxing filters.")
        return

    print(f"[INFO] {len(commits)} candidates from git log --grep")

    kept = 0
    skipped = 0
    skip_reasons = {}
    with open(args.out, "w", encoding="utf-8") as f:
        for c in commits:
            if args.max and kept >= args.max:
                break

            # Fetch subject + message + file list in one call.
            fmt = "%s%x00%B"
            raw = run_git(["show", "-s", f"--format={fmt}", c], repo).strip()
            subject, message = raw.split("\x00", 1)

            name_status = run_git(["show", "--name-status", "--format=", c], repo).strip()
            file_paths = []
            if name_status:
                for line in name_status.splitlines():
                    cols = line.split("\t", 1)
                    if len(cols) == 2:
                        file_paths.append(cols[1])

            # Apply filters (unless disabled).
            if not args.no_noise_filter and not args.no_trivial_filter:
                keep, reason, confidence = classify_commit(
                    subject, message, file_paths, args.verbose,
                )
            elif args.no_trivial_filter:
                # Only apply noise filter.
                keep, reason, confidence = classify_commit(
                    subject, message, file_paths, args.verbose,
                )
            else:
                keep, reason, confidence = True, "filters disabled", "unknown"

            if args.only_fixes_tag and keep and not has_fixes_tag(message):
                keep = False
                reason = "no Fixes:/Closes:/Resolves: tag"

            if args.min_prod_files > 0 and keep:
                prod_count = sum(1 for p in file_paths if is_prod_file(p))
                if prod_count < args.min_prod_files:
                    keep = False
                    reason = f"only {prod_count} prod files (min: {args.min_prod_files})"

            if not keep:
                skipped += 1
                skip_reasons[reason] = skip_reasons.get(reason, 0) + 1
                if args.verbose:
                    print(f"  SKIP [{reason}] {subject[:80]}")
                continue

            obj = extract_commit(repo, c, args.context)
            obj["heuristics"] = {
                "confidence": confidence,
                "has_fixes_tag": has_fixes_tag(message),
            }

            f.write(json.dumps(obj, ensure_ascii=False) + "\n")
            kept += 1

    print(f"[DONE] {kept} kept, {skipped} skipped => {args.out}")
    if skip_reasons and args.verbose:
        print("[SKIP REASONS]")
        for reason, count in sorted(skip_reasons.items(), key=lambda x: -x[1]):
            print(f"  {count:4d}  {reason}")


if __name__ == "__main__":
    main()
