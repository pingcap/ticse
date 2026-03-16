---
name: cherry-pick-resolve-conflict
description: Cherry-pick a single git commit into the current branch with strict already-applied pre-check, conflict resolution, required validation, conflict provenance analysis, and deep review only if the pick is applied. Use when asked to apply one specific commit SHA onto the current branch, especially if conflicts are likely or the change is production-critical.
---

# Cherry-pick Resolve Conflict

## Goal

Cherry-pick one commit safely and repeatably: check if it’s already applied, avoid rerere, resolve conflicts with full code understanding, validate build/lint/tests, and deep-review the effective change only if the pick is applied.

## Inputs

- `commit_sha`: the source commit to cherry-pick

## Workflow

1. Preconditions

- Require a clean working tree before starting (`git status --porcelain` is empty). Do not discard unrelated changes.
- Never rely on `git rerere` for conflict resolution.

2. Collect commit info

- `git show -s --format='%H%n%s' <commit_sha>`
- Pick a stable `grep_key` from the subject line (prefer PR numbers like `#1234`, or another unique token).

3. Pre-check

- `git log --oneline --grep '<grep_key>'`
- If the output clearly shows the change is already on the current branch, skip cherry-pick.

4. Cherry-pick

- `git cherry-pick -x <commit_sha>`

5. Resolve conflicts (if any)

- Inspect conflicts: `git status`
- Before editing conflict markers, fully understand what the picked commit changes:
  - Read the full patch: `git show <commit_sha>`
  - Identify the intended behavior change (what invariant it adds/relaxes, what bug it fixes, what semantics it relies on).
  - Identify which files/functions are the “core” of the change vs. mechanical fallout (imports, signature propagation).
- Read and understand the conflicting code paths fully before editing. Do not resolve by name-guessing.
- Only for *non-trivial / semantic* conflicting hunks (i.e. logic/behavior differences), identify which prior commit on the current branch caused the divergence:
  - Use `git blame -w` on `HEAD` for the relevant "ours" lines to find the responsible commit SHA + subject.
  - Consider that commit’s intent and whether it conflicts with the cherry-picked change; resolve in a way that preserves the correct combined intent.
- For *trivial / mechanical* conflicts (e.g. `use` imports, formatting, obvious signature propagation like “add a parameter”), do not spend time on provenance unless the correct behavior is ambiguous.
- Prefer minimal, localized resolution; avoid drive-by refactors.
- After resolving:
  - `git add <paths>`
  - `make format`
  - `git cherry-pick --continue`
- If Git reports an empty patch during/after resolve, skip it:
  - `git cherry-pick --skip`
  - (This usually means the effective change already exists on the current branch.)

6. Validate (required)

If the cherry-pick is applied (`picked` / `picked (conflicts resolved)`), it must pass:

- `cargo check --all`
- `make test-cloud-engine`
- `make test-cloud-engine-integration`
- `make clippy`

If it fails, investigate root cause (often missing prerequisite commits). Do not paper over by adding unrelated changes; report findings in the final output.

7. Deep review (only if applied)

Only if the cherry-pick is applied (`picked` / `picked (conflicts resolved)`) and validations succeed, perform a deep review of the effective change.

## Output Summary Template

```markdown
- Result: `picked` / `picked (conflicts resolved)` / `skipped (already applied)` / `skipped (empty patch)`
- Pre-check:
  - `git log --oneline --grep "<grep_key>"`: [matched / no match]
- Cherry-pick:
  - Command: `git cherry-pick -x <commit_sha>`
  - Conflicts: [none | list files]
- Conflict analysis (only for non-trivial / semantic conflicts):
  - Ours-side provenance: `<prior_commit_sha>` - <prior_subject> (from `git blame -w`)
  - Intent check: [compatible / conflicting] - rationale and which behavior wins
- Resolve notes:
  - [What changed, why, and evidence. If you identified other contributing commits, record them.]
- Validation:
  - `make format`: [pass | not run (no conflicts) | fail]
  - `cargo check --all`: [pass/fail + fix notes]
  - `make test-cloud-engine`: [pass/fail]
  - `make test-cloud-engine-integration`: [pass/fail]
  - `make clippy`: [pass/fail]
```
