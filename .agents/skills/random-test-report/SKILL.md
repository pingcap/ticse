---
name: random-test-report
description: Parse random-test log directories and generate a markdown fatal-error report grouped by call site and source line. Use when asked to analyze random test runs stored as test-case-logs-date-time-git-hash directories, extract fatal CRIT/FATAL/panicked failures, sanitize interleaved fatal lines, resolve call sites against the matching git revision, and write the report to a file.
---

# Random Test Report

Parse the requested logs with the bundled script instead of rebuilding the workflow by hand. Resolve any relative time span to concrete timestamps before invoking the script.

## Inputs

- `logs_root`
  The directory that contains random-test run folders named `<test-case>-logs-<date>-<time>-<git-hash>`.
- `time span` (optional)
  Convert natural-language requests like `since last monday` into absolute `--since` and optional `--until` arguments before running the script.
- `output report path` (optional)
  If omitted, write `random-report-<timestamp>.md` under `logs_root`. If a directory is provided, create the report there. Do not overwrite an existing file.

## Run The Script

Run:

```bash
python3 .agents/skills/random-test-report/scripts/generate_random_test_report.py <logs_root> [--since "<absolute time>"] [--until "<absolute time>"] [--output <path>]
```

Accepted time formats:
- `YYYY-MM-DD`
- `YYYY-MM-DD HH:MM[:SS]`
- `YYYY-MM-DDTHH:MM[:SS]`
- `YYYYMMDD`
- `YYYYMMDDHHMMSS`

Use `--repo-root <path>` only if the repo root cannot be inferred from the script location.

## What The Script Produces

The generated markdown report includes:
- the logs root and parsed run directories
- one section per test case
- the time span of logs per test case
- fatal groups aggregated by call site plus source line
- all call-site variants when different commits resolve to different line numbers or signatures
- the full fatal line of the first occurrence, except `tpc` cases which list every occurrence
- the occurrence count and source log paths for each group; groups with more than 6 occurrences list the first 3 and last 3 paths with an inline omitted-occurrences marker between them

## Review After Generation

Open the generated markdown and do a quick sanity check:
- confirm the parsed run directory list matches the requested scope
- confirm the output path is correct
- spot-check a few aggregated groups if the counts look unexpectedly large or small
- mention in the final answer if logs were actively changing during parsing

## Script Notes

### scripts/
Use [scripts/generate_random_test_report.py](scripts/generate_random_test_report.py) as the default path for this task. The script:
- scans `error-logs` first and falls back to matching `logs/<stem>_tc/tikv*.log` detail logs only when needed
- reconstructs structured fatal lines from interleaved text where possible
- resolves source signatures and source lines from the matching git revision
- groups failures by call site plus source line to collapse repeat failures
