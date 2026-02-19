#!/usr/bin/env python3
"""RBP pipeline runner - orchestrate stages 1-4."""

import argparse
import subprocess
import sys


STAGES = {
    1: ("stage1_extract.py", "Extract bugfix commits from git"),
    2: ("stage2_rules.py",   "Filter bugfixes and extract rules"),
    3: ("stage3_recall.py",  "Generate recall keywords and search candidates"),
    4: ("stage4_verify.py",  "Verify candidates against rules"),
}


def run_stage(script, extra_args):
    cmd = [sys.executable, script] + extra_args
    print(f"\n{'='*60}")
    print(f"  Running: {' '.join(cmd)}")
    print(f"{'='*60}\n")
    result = subprocess.run(cmd)
    if result.returncode != 0:
        print(f"\n[FAIL] {script} exited with code {result.returncode}")
        sys.exit(result.returncode)


def main():
    parser = argparse.ArgumentParser(
        description="RBP pipeline runner.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""Examples:
  # Full pipeline (stages 1-2, then 3-4 per rule)
  python run.py --repo /path/to/repo --model claude

  # Only stages 3-4 for a specific rule
  python run.py --stage 3,4 --rule abc123 --repo /path/to/repo --model claude

  # List available rules from stage 2 output
  python run.py --list-rules

  # Only stage 1
  python run.py --stage 1 --repo /path/to/repo
""",
    )
    parser.add_argument("--stage", default=None,
                        help="Stages to run (comma-separated, e.g. '1,2' or '3,4'). Default: all")
    parser.add_argument("--repo", default=".", help="Path to git repo")
    parser.add_argument("--model", choices=["claude", "codex"], default=None,
                        help="LLM model (required for stages 2-4)")
    parser.add_argument("--rule", default=None,
                        help="Rule identifier for stages 3-4 (index or commit hash prefix)")
    parser.add_argument("--list-rules", action="store_true",
                        help="List rules from s2_rules.jsonl and exit")
    parser.add_argument("--max-commits", type=int, default=0,
                        help="Max commits for stage 1 (0 = all)")
    parser.add_argument("--since", default=None, help="Since date for stage 1")
    args = parser.parse_args()

    if args.list_rules:
        run_stage("stage3_recall.py", ["--rules", "s2_rules.jsonl", "--list-rules"])
        return

    stages = [1, 2, 3, 4]
    if args.stage:
        stages = sorted(set(int(s.strip()) for s in args.stage.split(",")))

    for s in stages:
        if s not in STAGES:
            print(f"Unknown stage: {s}. Valid: 1, 2, 3, 4")
            sys.exit(1)

    if any(s >= 2 for s in stages) and not args.model:
        print("--model is required for stages 2-4")
        sys.exit(1)

    if any(s >= 3 for s in stages) and not args.rule:
        print("--rule is required for stages 3-4 (use --list-rules to see options)")
        sys.exit(1)

    # Stage 1
    if 1 in stages:
        s1_args = ["--repo", args.repo, "--out", "s1_commits.jsonl"]
        if args.max_commits:
            s1_args += ["--max", str(args.max_commits)]
        if args.since:
            s1_args += ["--since", args.since]
        run_stage("stage1_extract.py", s1_args)

    # Stage 2
    if 2 in stages:
        run_stage("stage2_rules.py", [
            "--in", "s1_commits.jsonl",
            "--out", "s2_rules.jsonl",
            "--model", args.model,
        ])

    # Stage 3
    if 3 in stages:
        run_stage("stage3_recall.py", [
            "--rules", "s2_rules.jsonl",
            "--rule", args.rule,
            "--repo", args.repo,
            "--model", args.model,
        ])

    # Stage 4
    if 4 in stages:
        run_stage("stage4_verify.py", [
            "--rules", "s2_rules.jsonl",
            "--rule", args.rule,
            "--model", args.model,
        ])

    print("\n[DONE] Pipeline complete.")


if __name__ == "__main__":
    main()
