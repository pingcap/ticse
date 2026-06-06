Generate a deterministic failing test for the suspect below.

Case ID: {suspect_id}
Suspect: {suspect_info}

Relevant code snippet:
{code_snippet}

Last failure feedback (if any):
{previous_failure}

Requirements:
- The test must fail on current code for the target scenario.
- Keep the test minimal and focused on this suspect.
- Include a runnable repro script.
- Do not change production code in this step.
- `test_file_path` MUST be a new test-only file path.
- Allowed `test_file_path` patterns:
  - `tests/.../*.rs`
  - `components/.../tests/.../*.rs`
- Forbidden `test_file_path` patterns:
  - anything under `src/`
  - the suspect source file itself
  - any existing production module file
- Never output a path like `components/**/src/**/*.rs`.
- If private APIs make direct unit testing hard, write an integration/failpoint test through public interfaces instead of touching production files.
- The failure oracle must come from bug behavior, not from compile errors caused by replacing source files.

Return STRICT JSON only with this schema:
{
  "case_id": "S###",
  "test_file_path": "path/relative/to/repo/tests/... or components/.../tests/.../test_name.rs",
  "test_code": "full Rust test code",
  "repro_script": "#!/usr/bin/env bash\nset -euo pipefail\n...",
  "expected_failure": "why this test should fail now",
  "notes": "optional notes"
}
