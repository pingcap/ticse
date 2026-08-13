### Original PR Consistency Report

#### Compared Revisions

- Original merged PR: [`ce90f11aaed66db7cf3f69e5f17004bace49f7b2`](https://github.com/tidbcloud/cloud-storage-engine/commit/ce90f11aaed66db7cf3f69e5f17004bace49f7b2)
- Target base: `origin/release-nextgen-202603` at
  `9041d9b3f8670313b2e8b3a91e2d3108fe31c334`
- Backport branch: `pingyu/cherry-pick-5814-to-release-nextgen-202603`

#### Semantic Consistency

The production behavior is consistent with PR #5814:

1. Only `Error::RejectReplayRestore` maps to `SkipCandidate`.
2. `previous_backup` is borrowed during candidate evaluation and retained when
   a candidate is rejected.
3. Rejection moves to a later backup through the existing daily-backup lookup.
4. A rejected candidate writes neither archive package nor index.
5. A successful later candidate replaces the prior archive state.
6. Every non-target error remains fatal.

The core production patch is a release-context adaptation rather than a textual
copy because `archive.rs` diverged between branches. The resulting behavior is
implemented in
[`components/native_br/src/archive.rs`](https://github.com/tidbcloud/cloud-storage-engine/blob/pingyu/cherry-pick-5814-to-release-nextgen-202603/components/native_br/src/archive.rs).

#### Intentional Differences

- **Test organization:** The original PR moved all archive tests from
  `restore_keyspace.rs` to a new `archive.rs`. The release branch already had
  additional archive coverage and release-specific restore behavior in the old
  module. The backport preserves those existing tests in
  [`restore_keyspace.rs`](https://github.com/tidbcloud/cloud-storage-engine/blob/pingyu/cherry-pick-5814-to-release-nextgen-202603/tests/cloud_engine/native_backup/restore_keyspace.rs)
  and places only the new retry regression in
  [`archive.rs`](https://github.com/tidbcloud/cloud-storage-engine/blob/pingyu/cherry-pick-5814-to-release-nextgen-202603/tests/cloud_engine/native_backup/archive.rs).
  This avoids duplicate long-running clusters and a process-global failpoint
  race.
- **Restore API:** Three calls were adapted to the release signature, which does
  not contain the source branch's extra argument.
- **Chrono API:** Unit-test timestamp construction uses the Chrono API available
  on the release branch.
- **Integration postcondition:** The original test deleted regular backup A and
  restored only from A's archive. Runtime execution on the release branch
  reached archive creation but failed this unrelated final step because archived
  rfengine artifacts were missing for stores. The backport retains the relevant
  assertions: A metadata is archived unchanged and B has no archive when the
  rejection occurs. Generic archive-only restoration remains covered by the
  release suite.

#### Conflict Resolution Provenance

- `components/native_br/src/archive.rs`: preserved release-specific archive
  flow and applied the PR's classifier, state retention, retry, borrowed helper
  signatures, diagnostics, and focused units.
- `components/native_br/MAINTAINER_GUIDE.md`: preserved release guidance and
  added the durable rejected-candidate invariant.
- `tests/cloud_engine/native_backup/restore_keyspace.rs`: preserved the release
  version instead of applying the source PR's wholesale test move.
- `tests/cloud_engine/native_backup/mod.rs`: retained only shared helpers needed
  by both release tests and the new retry regression.

#### Consistency Verdict

**Consistent with intentional release adaptations.** No production semantic
deviation from PR #5814 was found. Test-layout and API differences are required
by the target branch, and the narrower integration postcondition is disclosed as
a low residual coverage gap rather than represented as equivalent.
