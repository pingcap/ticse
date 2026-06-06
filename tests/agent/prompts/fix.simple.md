Fix the bug with the smallest safe change.

Failing test artifact:
{test_code}

Related source snippet:
{code_snippet}

Requirements:
- Keep patch minimal and targeted.
- Do not change unrelated files.
- Provide commit message with root cause and fix summary.

Return STRICT JSON only:
{
  "case_id": "S###",
  "patch": "diff --git a/... b/...\n@@ ... @@\n- old\n+ new\n",
  "commit_message": "fix(...): ...\n\nRoot cause and why this is safe.",
  "risk_notes": "optional risk notes"
}
