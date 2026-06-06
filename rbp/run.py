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

PROFILE_DEFAULTS = {
    # Very small sampling, mainly for quick pipeline sanity checks.
    "smoke": {
        "max_commits": 8,
        "s2_limit": 3,
        "s3_max_per_keyword": 5,
        "s3_min_context_hits": 1,
        "s4_limit": 12,
    },
    # Balanced quality/cost tradeoff for regular development iteration.
    "balanced": {
        "max_commits": 24,
        "s2_limit": 8,
        "s3_max_per_keyword": 12,
        "s3_min_context_hits": 2,
        "s4_limit": 36,
    },
}


def run_stage(script, extra_args):
    cmd = [sys.executable, script] + extra_args
    print(f"\n{'='*60}")
    print(f"  Running: {' '.join(cmd)}")
    print(f"{'='*60}\n")
    sys.stdout.flush()
    result = subprocess.run(cmd)
    if result.returncode != 0:
        print(f"\n[FAIL] {script} exited with code {result.returncode}")
        sys.exit(result.returncode)


def apply_profile_defaults(args, stages):
    """Apply profile defaults unless user already set explicit values."""
    profile = args.profile

    # Backward compatibility: --smoke maps to profile=smoke.
    if args.smoke:
        if profile == "custom":
            profile = "smoke"
        elif profile != "smoke":
            print("--smoke conflicts with --profile (non-smoke).")
            sys.exit(1)

    if profile == "custom":
        args.effective_profile = "custom"
        return

    defaults = PROFILE_DEFAULTS[profile]

    if 1 in stages and args.max_commits == 0:
        args.max_commits = defaults["max_commits"]
    if 2 in stages and args.s2_limit == 0:
        args.s2_limit = defaults["s2_limit"]
    if 3 in stages and args.s3_max_per_keyword == 30:
        args.s3_max_per_keyword = defaults["s3_max_per_keyword"]
    if 3 in stages and args.s3_min_context_hits == 1:
        args.s3_min_context_hits = defaults["s3_min_context_hits"]
    if 4 in stages and args.s4_limit == 0:
        args.s4_limit = defaults["s4_limit"]

    args.effective_profile = profile


def print_run_profile(args, stages):
    """Print effective throttling knobs to avoid accidental full runs."""
    print("[PROFILE] Effective limits")
    print(f"  profile={getattr(args, 'effective_profile', args.profile)}")
    if 1 in stages:
        print(f"  stage1: max_commits={args.max_commits}, paths={args.paths or '(all)'}")
    if 2 in stages:
        print(
            "  stage2: "
            f"offset={args.s2_offset}, limit={args.s2_limit}, "
            f"history={args.history_file}, force_rerun={args.force_rerun}"
        )
    if 3 in stages:
        print(
            "  stage3: "
            f"offset={args.s3_offset}, limit={args.s3_limit}, "
            f"max_per_keyword={args.s3_max_per_keyword}, min_context_hits={args.s3_min_context_hits}, "
            f"paths={args.paths or '(auto)'}, history={args.history_file}, "
            f"force_rerun={args.force_rerun}"
        )
    if 4 in stages:
        print(
            "  stage4: "
            f"offset={args.s4_offset}, limit={args.s4_limit}, "
            f"min_violation_confidence={args.s4_min_violation_confidence}, "
            f"confirm_positives={not args.s4_no_confirm_positives}, "
            f"history={args.history_file}, force_rerun={args.force_rerun}"
        )


def main():
    parser = argparse.ArgumentParser(
        description="RBP pipeline runner.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""Examples:
  # Full pipeline (stages 1-2, then 3-4 per rule)
  python run.py --repo /path/to/repo --model claude --rule 1

  # Balanced iteration mode (recommended)
  python run.py --repo /path/to/repo --model claude --rule 1 --profile balanced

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
    parser.add_argument("--paths", default=None,
                        help="Limit search paths (comma-separated). Used by stages 1 and 3.")
    parser.add_argument("--history-file", default="history.jsonl",
                        help="History JSONL to skip already-processed commits/rules")
    parser.add_argument("--skip-statuses", default="no_bug,false_positive,bug_found",
                        help="Comma-separated history statuses to skip")
    parser.add_argument("--force-rerun", action="store_true",
                        help="Ignore history and rerun processed commits/rules")
    parser.add_argument("--profile", choices=["custom", "smoke", "balanced"], default="custom",
                        help="Preset limits: custom=no default limits, smoke=small sample, balanced=mid sample.")
    parser.add_argument("--smoke", action="store_true",
                        help="Deprecated alias of --profile smoke.")
    parser.add_argument("--s2-offset", type=int, default=0,
                        help="Stage 2 offset (default: 0)")
    parser.add_argument("--s2-limit", type=int, default=0,
                        help="Stage 2 limit (0 = all)")
    parser.add_argument("--s3-offset", type=int, default=0,
                        help="Stage 3 rule offset (batch mode only)")
    parser.add_argument("--s3-limit", type=int, default=0,
                        help="Stage 3 rule limit (batch mode only, 0 = all)")
    parser.add_argument("--s3-max-per-keyword", type=int, default=30,
                        help="Stage 3 max candidates per keyword (fallback path)")
    parser.add_argument("--s3-max-signal-files", type=int, default=200,
                        help="Stage 3: drop context/guard signals matching more than N files")
    parser.add_argument("--s3-max-context-signals", type=int, default=3,
                        help="Stage 3: keep at most N most-selective context signals")
    parser.add_argument("--s3-max-guard-signals", type=int, default=3,
                        help="Stage 3: keep at most N most-selective guard signals")
    parser.add_argument("--s3-min-context-hits", type=int, default=1,
                        help="Stage 3: file must match at least N selected context signals")
    parser.add_argument("--s4-offset", type=int, default=0,
                        help="Stage 4 offset (rule mode: candidates; batch mode: rules)")
    parser.add_argument("--s4-limit", type=int, default=0,
                        help="Stage 4 limit (rule mode: candidates; batch mode: rules, 0 = all)")
    parser.add_argument("--s4-min-violation-confidence", type=float, default=0.80,
                        help="Stage 4: auto-downgrade violation=true below this confidence")
    parser.add_argument("--s4-no-confirm-positives", action="store_true",
                        help="Stage 4: disable second-pass review for positives")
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

    apply_profile_defaults(args, stages)
    print_run_profile(args, stages)

    # Stage 1
    if 1 in stages:
        s1_args = ["--repo", args.repo, "--out", "s1_commits.jsonl"]
        if args.max_commits:
            s1_args += ["--max", str(args.max_commits)]
        if args.since:
            s1_args += ["--since", args.since]
        if args.paths:
            s1_args += ["--paths", args.paths]
        run_stage("stage1_extract.py", s1_args)

    # Stage 2
    if 2 in stages:
        s2_args = [
            "--in", "s1_commits.jsonl",
            "--out", "s2_rules.jsonl",
            "--model", args.model,
            "--offset", str(args.s2_offset),
            "--limit", str(args.s2_limit),
            "--history", args.history_file,
            "--skip-statuses", args.skip_statuses,
        ]
        if args.force_rerun:
            s2_args += ["--force-rerun"]
        run_stage("stage2_rules.py", s2_args)

    # Stage 3
    if 3 in stages:
        s3_args = [
            "--rules", "s2_rules.jsonl",
            "--rule", args.rule,
            "--repo", args.repo,
            "--model", args.model,
            "--offset", str(args.s3_offset),
            "--limit", str(args.s3_limit),
            "--max-per-keyword", str(args.s3_max_per_keyword),
            "--max-signal-files", str(args.s3_max_signal_files),
            "--max-context-signals", str(args.s3_max_context_signals),
            "--max-guard-signals", str(args.s3_max_guard_signals),
            "--min-context-hits", str(args.s3_min_context_hits),
            "--history", args.history_file,
            "--skip-statuses", args.skip_statuses,
        ]
        if args.force_rerun:
            s3_args += ["--force-rerun"]
        if args.paths:
            s3_args += ["--paths", args.paths]
        run_stage("stage3_recall.py", s3_args)

    # Stage 4
    if 4 in stages:
        run_stage("stage4_verify.py", [
            "--rules", "s2_rules.jsonl",
            "--rule", args.rule,
            "--model", args.model,
            "--offset", str(args.s4_offset),
            "--limit", str(args.s4_limit),
            "--min-violation-confidence", str(args.s4_min_violation_confidence),
            "--history", args.history_file,
            "--skip-statuses", args.skip_statuses,
            *([] if not args.s4_no_confirm_positives else ["--no-confirm-positives"]),
            *([] if not args.force_rerun else ["--force-rerun"]),
        ])

    print("\n[DONE] Pipeline complete.")


if __name__ == "__main__":
    main()
