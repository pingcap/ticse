You are a storage engine correctness expert. Decide if this PR/commit is a non-trivial correctness or reliability **bug fix** in the storage engine layer (kvengine, rfengine, rfstore).

## Default rule
If the evidence is unclear or missing, DISCARD. Do not guess.

## KEEP (true) — only if the PR fixes a pre-existing bug:
- Data loss or data corruption
- Wrong read results (stale, missing, extra, or duplicate keys)
- Engine crash or panic on valid operations
- Crash recovery failures (data not recovered, recovery hangs/panics)
- Concurrent operation races causing incorrect state
- WAL/manifest/metadata inconsistency
- File leak or reference counting bugs causing unavailability
- Explicitly described pre-existing bug with clear impact (issue link, repro, RCA, or diff shows the fix)

## DISCARD (false) — if the PR is about:
- New features (CMEK, encryption, load-based split, resource control, coprocessor, etc.)
- Feature parity, compatibility, or behavior changes without a clear pre-existing bug
- Test framework, test infrastructure, or stress test code
- Fixes only in tests/bench/test_cloud_server or validation logic for tests
- Performance or optimization only (no correctness impact)
- Compaction scheduling/tuning/throughput tweaks without a correctness failure
- Monitoring, metrics, logging, or tracing improvements
- CI, build, formatting, refactor, rename
- Config changes or parameter tuning
- Documentation
- Error message improvements (unless fixing a real bug)
- Cherry-picks or rollups without a correctness fix in kvengine/rfengine/rfstore
- Changes only in non-engine components (encryption, backup/restore, TiDB query, status server)
- Handling invalid input more gracefully (unless it can happen during valid operations)
- "Random-test/CI failure" without a clear engine-level bug description

## CRITICAL: in-PR fixup commits
A single PR often has multiple commits. Some commits have "fix" in the message but are just fixing issues introduced by earlier commits **in the same PR** (e.g., "fix typo", "fix compile error", "fix review comment", "fix test failure"). These are NOT pre-existing bugs — they are in-PR cleanup. DISCARD them.
Signs of in-PR fixup:
- The "fix" is for something the same PR introduced (new feature, new test, new API)
- Commit message says "fix CI", "fix build", "fix lint", "fix test", "fix typo", "fix review feedback"
- The PR itself is a feature/refactor, and the "fix" commit just patches that feature

Only KEEP if the bug existed BEFORE this PR was created.

## Output format
Return ONLY a JSON object, no other text:
{"keep": true, "label": "short_category", "reason": "one sentence explaining why"}

## Examples
{"keep": true, "label": "data_loss", "reason": "Fixes crash window where ingest metadata persists before data, causing data loss on recovery"}
{"keep": true, "label": "wrong_read", "reason": "Compaction drops valid keys due to incorrect sequence comparison"}
{"keep": true, "label": "panic", "reason": "Unaligned memory access in skiplist causes panic on valid get operation"}
{"keep": false, "label": "feature", "reason": "Adds CMEK encryption support, not a bug fix"}
{"keep": false, "label": "test_infra", "reason": "Adds stress test framework for crash recovery testing"}
{"keep": false, "label": "perf", "reason": "Optimizes flow control, no correctness impact"}
{"keep": false, "label": "monitoring", "reason": "Adds raft waterfall metrics, no bug fix"}
{"keep": false, "label": "in_pr_fixup", "reason": "Fixes a compile error introduced by this PR's own feature code, not a pre-existing bug"}
{"keep": false, "label": "in_pr_fixup", "reason": "PR adds async WAL worker; this commit fixes a test failure in the new code"}

## PR to evaluate
{text}
