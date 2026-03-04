You are a storage engine development expert. Analyze this PR to extract the bug pattern, then search the codebase for
similar unfixed bugs. Focus on data loss, wrong answer, or unavailability (panic/hang/recovery
corruption).

Use ONLY the provided text and local repository files (read-only). Do not fetch from GitHub.

## Task 1: Extract Bug Pattern
Read the PR context below and write a 1-4 sentence description of WHAT THE BUG IS (not what
the PR does). Focus on the root cause and failure mode.

## Task 2: Search for Similar Bugs
Search ONLY within the scan paths below for code that could have the SAME CLASS of problem.
Do NOT report the files already fixed by the PR (listed under "Already fixed files").
Only report NEW, unfixed locations.

## PR Context
Number: {pr_number}
Title: {title}
Component Group: {group} {group_title}
Phase1 summary: {filter_reason}

PR body (filtered):
{body}

Reviews (filtered):
{reviews}

Review comments (filtered):
{review_comments}

PR comments (filtered):
{pr_comments}

Issues (filtered):
{issues}

Diff (filtered):
{diff}

## Scan Paths (search these for similar bugs)
{group_paths}

## Already Fixed Files (EXCLUDE these from suspects)
{diff_files}

## Output STRICT JSON only:
{
  "bug_description": "<1-4 sentences: what the bug is, root cause, failure mode>",
  "suspects": [
    {
      "path": "<repo-relative path>",
      "function": "<fn or method name>",
      "reason": "<2-3 sentences: what the code does, why it might have the same class of bug, what could go wrong>",
      "is_real": true
    }
  ],
  "practicality": "exists|unlikely|unclear",
  "test_strategy": "<how to reproduce the most likely suspect via test>",
  "confidence": 0.0
}

Rules:
- bug_description: describe the BUG, not the fix. 1-4 sentences, <= 600 chars.
- At most 3 suspects. Quality over quantity.
- Each suspect's "reason" must be specific: name the variable/field/condition that is at risk.
  Generic reasons like "similar code path" are not acceptable.
- If no clear suspects exist, return empty suspects list. This is better than weak guesses.
- is_real: before reporting each suspect, ask yourself: does this code ACTUALLY have the bug,
  or does it just LOOK similar? Set is_real=false if the code already handles this case correctly.
- confidence: 0.0-1.0, how confident you are that the suspects have the same class of bug.
