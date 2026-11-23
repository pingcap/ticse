---
name: backport-release-branch
description: Use when the user asks to cherry-pick or backport a change to a production release branch (release-nextgen-202603 or release-nextgen-202609). Start the backport only after the source PR has merged into cloud-engine.
---

# Backport a PR to a release branch

## Establish the source and targets

- Identify the source PR from its number, URL, or commit. Proceed only after verifying that the PR is merged and its base branch is `cloud-engine`. Read the merged diff, including follow-up fixes and regression tests, to identify the behavior each target must preserve.
- Work on each requested release independently. If the target is ambiguous, clarify which release to backport to. Fetch the relevant refs and record the integrated source commit(s) and release base SHA. Use a topic branch or worktree based on that release, preserving unrelated local work.
- Check for an existing backport PR and inspect the current release code and tests. A matching title or commit trailer is a lead. Account for later reverts or partial backports. If the release already contains the full change, report the evidence and stop for that target. If a backport PR is open, continue it when applicable.

## Apply and adapt the change

- For a squash merge, use `git cherry-pick -x -s <squash-sha>`. For a merge commit, verify which parent is the pre-merge `cloud-engine` tip and pick the merge relative to that parent (`-m <parent-number>`). For a rebased series, identify and pick the landed commits in order. Preserve source provenance and sign off each resulting commit.
- Resolve conflicts using the source change, the release implementation, and the intent of intervening changes. Trace affected callers, error paths, and tests even when the pick applies cleanly. For semantic conflicts, consult target history to understand release-specific behavior. Record material differences and why the resolution preserves the source fix.
- Use the release's existing APIs and test harness where they differ. Preserve the regression's triggering condition and assertions. If a source path is absent, check for equivalent paths on the release before omitting it. If a prerequisite would expand the backport into a separate feature or change a release contract, identify that dependency and settle the scope with the user. For an empty pick, verify the behavior before skipping it.

## Validate and review each target

- Run the source regression or its release equivalent and the targeted tests covering any branch-specific adaptations. Follow repository formatting and lint requirements. Record the commands, results, and any validation gaps for this target.
- Run the repository's [deep-review skill](../deep-review/SKILL.md) on each resulting backport, including clean picks. Give it the merged source PR and diff, the target release base and final backport head, and the validation results. Explicitly scope the review to `git diff <release-base>...<backport-head>`.
- Have the reviewer compare the two changes path by path. Account for omitted or rewritten logic and test coverage. Check correctness under the original failure conditions and compatibility with existing release callers, persisted data, wire protocols, and mixed-version upgrades wherever the change touches those contracts.
- Obtain a separate report and verdict for each target. Resolve actionable findings, rerun affected checks, and review the revised diff. Before using an existing report, verify that its reviewed base and head cover the final release diff. An automated cherry-pick PR can inherit the source PR's review text.

## Deliver the backport

Report the source PR, target, material adaptations, validation results, and review report for each release. When asked to open a PR, target the corresponding release branch, use the repository template, and follow the title convention `[<release-branch>] <original PR title>`. Link the original PR and paste the full target-specific report under `### Deep Review`. A PR with an `approved` report may be opened as ready for review. Otherwise open it as a draft. Once a draft has an approved report, paste it into that section before marking the PR ready.
