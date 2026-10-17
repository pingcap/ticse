---
name: random-test-report
description: Parse random-test log directories and generate a markdown fatal-error report grouped by call site and source line. Use when asked to analyze random test runs stored as test-case-logs-date-time-git-hash directories, extract fatal CRIT/FATAL/panicked failures, sanitize interleaved fatal lines, resolve call sites against the matching git revision, and write the report to a file.
---

# Random Test Report

Analyze the requested logs directly using file-search, file-reading, and read-only Git tools, then write a Markdown report. Follow the workflow below without creating or invoking a report-generator program.

## Inputs

- `logs_root`
  The directory that contains random-test run folders named `<test-case>-logs-<date>-<time>-<git-hash>`.
- `time span` (optional)
  Convert natural-language requests like `since last monday` into concrete start and optional end timestamps in the user's timezone. State the resolved bounds in the report.
- `output report path` (optional)
  If omitted, write `random-report-<timestamp>.md` under `logs_root`. If a directory is provided, create the report there. Do not overwrite an existing file.

## Select Runs

- Verify that `logs_root` exists and identify the repository used for source lookups.
- Select immediate child directories matching `<test-case>-logs-YYYYMMDD-HHMMSS-<git-hash>`. Test-case names may contain hyphens; parse the timestamp and hash from the end.
- Filter by run-directory start time, including both bounds when supplied. Do not filter individual fatal timestamps instead. State the timezone assumption when directory timestamps have no timezone.
- Sort selected runs chronologically and retain their paths, test-case names, timestamps, and commit hashes. If no runs match, report that explicitly rather than claiming no failures.

## Extract Fatal Occurrences

- Inspect files recursively under each run's `error-logs` directory first. Search for case-insensitive, whole-word `CRIT`, `FATAL`, and `panicked` markers.
- For each error file, select its first structured `CRIT` or `FATAL` record, or its first panic record if no structured fatal exists. Count one occurrence per error file, not every matching keyword or backtrace frame.
- If the error file has no usable fatal record, inspect the matching `logs/<error-file-stem>_tc/tikv*.log` files in filename order and use the first usable record. Do not count both the summary and its detail-log copy.
- Preserve the source log path and starting line number of each selected record. Flag missing or unreadable logs and unmatched error files as coverage gaps, not successful runs.
- For structured records, preserve the timestamp, severity, message, backtrace, location, and thread name. When output is interleaved, start at the structured timestamp/severity prefix, join continuations belonging to that record, and stop at its closing `[thread_name=...]` field when present. Never combine separate fatal records or invent missing text; disclose unresolved interleaving.
- For plain panics, retain the panic message, source location, and associated backtrace. Keep the full selected fatal text, not just the keyword or a shortened message.

## Resolve Call Sites

- Resolve the run-directory hash to a commit in the repository. If unavailable, look for `Git Commit Hash:` in the matching detail logs. Record unavailable revisions explicitly.
- Extract `[location=<file>:<line>]` from structured records or the Rust source location from panic text. Read the source at that exact revision with read-only Git tools, such as `git show <commit>:<repository-relative-path>`. Never substitute the current checkout for an unavailable revision.
- Record the failing source line and its enclosing function signature, including multiline signatures. Verify the enclosing scope instead of assuming the nearest preceding function always owns the line.
- From the backtrace, select the first meaningful application frame, skipping panic hooks, standard-library unwinding, allocation, runtime/executor, and test-harness frames. Remove trailing `::{{closure}}` suffixes for grouping, while preserving the original fatal text.
- If source or frame information is unavailable, retain the known file, line, and revision and label unresolved fields. Do not infer a signature or source line without evidence.

## Aggregate And Write The Report

- Group within each test case by normalized application frame (or enclosing signature when no frame is available), source file, and failing source-line text with whitespace normalized. Matching messages alone are not evidence of the same call site.
- Preserve all commit, line-number, and signature variants within a group. Equivalent source lines may move between revisions without creating a new group. When source is unavailable, use the known file and line conservatively and keep uncertain matches separate.
- Order occurrences chronologically using fatal timestamps when available, otherwise run start times, with paths as a stable tie-breaker. Normalize timezones before comparing timestamps.
- Write the report to the requested path, or `random-report-YYYYMMDD-HHMMSS.md` under `logs_root`. If the requested output is a directory, use that filename inside it. Never overwrite an existing report; choose a unique suffix instead.

Include:

- Generation time, logs root, resolved requested time span and timezone, total selected runs, and total fatal occurrences.
- The complete list of selected run-directory paths, plus any coverage gaps or unresolved source lookups.
- One section per test case, including cases with no detected fatal records, with the earliest and latest selected run times, run count, and fatal-group count.
- Groups ordered by descending occurrence count, then first occurrence time. For each group, include the occurrence count, call-site variants with commits and source locations, and the failing source line when available.
- The full fatal text of the first occurrence in each group. For test-case names containing `tpc` (case-insensitive), include the full fatal text of every occurrence instead.
- Source log paths with line numbers for every occurrence when there are at most six. For larger groups, show the first three and last three paths and state the omitted count. This path limit does not shorten the fatal texts required for `tpc` cases.

Use fenced `text` blocks for fatal records so log content is not interpreted as Markdown.

## Review After Generation

Open the written Markdown report and check:
- confirm the parsed run directory list matches the requested scope
- confirm the output path is correct
- spot-check a few aggregated groups if the counts look unexpectedly large or small
- reconcile group counts with per-case and overall totals, and verify that summary/detail duplicates were not double-counted
- verify call sites against the recorded revisions and preserve any unresolved evidence as a limitation
- mention in the final answer if logs were actively changing during parsing

Return the report path and a brief summary of the scope, fatal counts, and limitations.
