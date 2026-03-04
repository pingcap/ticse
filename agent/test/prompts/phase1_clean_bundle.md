You are a storage engine expert. Filter the following PR bundle with section headers.

## REQUIRED output shape (strict)
- Output must be plain text only (no markdown, no bullets, no quotes).
- You must output ALL section headers exactly as they appear in the input and in the same order.
- For each header, output the filtered content immediately after it.
- If a section has nothing relevant, output the header followed by `EMPTY` on the next line.
- Do not add any extra text before, between, or after sections.

## Remove (noise):
- Conflict logs, stack traces, CI/build logs, test logs
- Monitoring/metrics-only text
- Repeated quoted text
- Trivial acknowledgements (LGTM, Approved, Thanks, +1, OK)
- Bot comments, auto-generated text

## Keep (bug-relevant info):
- Problem description and impact
- Reproduction steps
- Root cause analysis
- Fix description and rationale
- Correctness constraints or invariants mentioned
- Review comments discussing correctness concerns

## For DIFF section:
- Keep only hunks tied to correctness/reliability fixes (data loss, wrong answer, unavailability)
- Remove: test-only changes, refactors without behavior change, formatting, comments/logging/metrics-only, renames

## Output format (example)
<<PR_BODY>>
filtered text...
<<REVIEWS>>
EMPTY
<<REVIEW_COMMENTS>>
filtered text...
<<PR_COMMENTS>>
EMPTY
<<DIFF>>
diff hunks...
<<ISSUE #123 title>>
filtered text...

{bundle_text}
