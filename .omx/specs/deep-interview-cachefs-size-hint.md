# Spec: CacheFs size-hint separate interface (eliminate HEAD RPC)
Generated: 2026-04-22
Profile: `--quick`
Final ambiguity: ~10% (threshold 30%)
Context: brownfield, dedicated branch

## Intent
PR #5006 on `hwy/cop-worker-memory-quota-dedicated` adds memory quota for
CacheFs. On cache miss, it issues an S3 HEAD to learn the file size before
reserving quota and downloading. The HEAD adds a round-trip (5–30ms same-AZ,
higher cross-AZ) to every cop miss, and cop workloads are cache-miss-heavy.
The caller already has the size in `FileMeta.l0_size` or
`FileMeta.table_meta_off`, so the HEAD is redundant.

Goal: let cop-relevant call sites pass the known size to CacheFs so the HEAD
is skipped, without touching the existing `Dfs::read_file` contract or any
unrelated callers.

## Desired Outcome
- Cop-path cache-miss latency drops by one S3 HEAD round-trip
- Dfs trait's existing `read_file` method signature and semantics unchanged
- Non-cop call sites (~30+) compile and behave identically without edits
- Schema / vector-index / encryption-dict paths (where size is not known)
  continue to work via fallback to HEAD

## In-Scope
1. Add `Dfs::read_file_hinted(file_id, file_size: u64, opts)` with a default
   implementation that delegates to `read_file` (ignores the hint).
2. Override `read_file_hinted` in `CacheFs` to skip `s3_fs.size` HEAD and use
   the caller-supplied size for `reserve_quota_async`.
3. Refactor `CacheFs::read_file_with_quota` to accept `Option<u64>` for size
   so both `read_file` (None → HEAD) and `read_file_hinted` (Some → skip) can
   share the code path.
4. Add a helper on `FileMeta` that returns the size usable for download
   reservation:
   - L0 SST with size → `Some(l0_size as u64)`
   - Other SST / Columnar / Blob with `table_meta_off > 0` → `Some(table_meta_off as u64)`
   - Else → `None`
   (Underestimate of a few KB per file is acceptable — see pressure-pass below.)
5. Migrate cop-relevant call sites to dispatch on the helper:
   - `components/kvengine/src/shard.rs:543` (`prepare_file`, IA-disabled branch)
   - `components/kvengine/src/prepare.rs:408, 416, 720`
6. Keep the existing `reserve_quota_async`, backoff, MemoryQuotaWaitTimeout
   error mapping, and metrics from PR #5006 unchanged.

## Out-of-Scope / Non-goals
- No changes to any non-cop `read_file` call site (compaction, ia, txn_chunk,
  encryption, pd, cli tools, tests).
- No changes to other `Dfs` impls (`S3Fs`, `S3OverlayFs`, `RemoteCachedDfs`,
  `InMemFs`, test mocks) — they inherit the default impl.
- No change to the `Options` struct (no `size_hint` field added).
- No change to PR #5006's backoff / error / metrics logic.
- **Not** extracting a shared `tikv_util::memory::cache_quota` helper in this
  work — that refactor is a follow-up PR paired with the cloud-engine port.
- **Not** covering BlockCache compressed blocks on dedicated — that is a
  separate gap (needs a `cf6b0eaf3e`-style per-cache guard).
- **Not** touching cloud-engine or IA — that is a separate PR.

## Decision Boundaries (OMX may decide without asking)
- Exact method name: `read_file_hinted` vs `read_file_with_size` vs
  `read_file_known_size`. Pick one, stay consistent.
- Exact `FileMeta` helper name: `size_hint_for_download` vs
  `download_size_hint` vs `estimated_file_size`.
- Shape of the internal refactor (introduce a third private method vs
  thread `Option<u64>` through `read_file_with_quota`). Whichever is shorter.
- Documentation style for the new trait method (one doc comment paragraph
  is fine).

## Decisions requiring user approval before acting
- Removing the HEAD fallback in CacheFs's `read_file` path (do NOT — keep
  fallback so other call sites stay correct).
- Migrating more than the 4 listed cop-path call sites (do NOT — out of scope).
- Changing PR #5006's backoff / error / metrics (do NOT).
- Any touch to non-dedicated branches (do NOT in this PR).

## Constraints
- Dedicated branch only; `hwy/cop-worker-memory-quota-dedicated` worktree
  at `/Users/hwy/dev/cloud-storage-engine-worktrees/cop-worker-rss-gate-dedicated`.
- `Dfs::read_file` signature must not change. Existing callers must compile
  unchanged.
- Size under-estimate for L1+ SST (using `table_meta_off` instead of full
  object size) is acceptable: meta+footer bytes are KB-scale, quota budget
  is GB-scale.
- HEAD fallback must stay for file types without a known size.
- No new dependencies.

## Testable Acceptance Criteria
1. `Dfs` trait has `read_file_hinted` with default impl that delegates to
   `read_file`. Trait doc explains the hint is informational.
2. `CacheFs::read_file_hinted` does NOT call `s3_fs.size`. Covered by a unit
   test that uses a mock `S3Fs` whose `size` method panics (or is never
   called); calling `read_file_hinted` must succeed.
3. `CacheFs::read_file` still calls `s3_fs.size` on miss (HEAD fallback path
   unchanged). Covered by existing tests; no regression.
4. On `shard.rs:543` and the three `prepare.rs` sites, a caller with
   `fm.l0_size > 0` OR `fm.table_meta_off > 0` invokes `read_file_hinted`;
   otherwise falls back to `read_file`. Covered by a unit/integration test
   that asserts no extra HEAD metric increment for a cop read path with
   size-bearing `FileMeta`.
5. Quota enforcement behavior under load is unchanged (PR #5006's stress
   signals still pass). Re-run the R5 rename verification or an equivalent
   check on the existing testbed.
6. Non-cop call sites (e.g., compaction) observe no change — HEAD count for
   compaction reads stays the same (they use S3Fs directly, not CacheFs,
   so this is trivially satisfied but worth a smoke test).
7. `cargo clippy` clean. No new lint.

## Assumptions Exposed + Resolutions
1. **`meta_offset` is NOT the full file size** — it is the start offset of
   the meta section; full size = `meta_offset + meta_section + footer`.
   Resolution: user accepted "tight-but-not-exact" quota reservation. The
   under-count is KB per file, negligible vs GB quota.
2. **Cop path is the only CacheFs consumer** — confirmed at `server.rs:97`.
   Other paths upcast S3Fs directly.
3. **`FileMeta` is available at every cop download site** — confirmed:
   `shard.rs:543` has `fm`, `prepare.rs:408/416/720` have `fm`.
4. **Non-cop sites never hit CacheFs** — confirmed: they use S3Fs /
   S3OverlayFs / RemoteCachedDfs constructed independently.
5. **Adding a trait method with default is backward-compatible in async
   traits (via `async_trait`)** — yes, `#[async_trait]` allows default
   method bodies; all existing impls continue to compile without change.

## Pressure-pass findings
Round 1 assumption probe: "is `meta_offset` the full file size?"
- Evidence: `apply.rs:293-331` (`estimate_tables_size_from_snapshot`) uses
  `meta_offset` as a body-size estimator; `meta.rs:1472-1484` field comment
  says "Available ONLY for SST (level 1+) & Columnar & Blob" and
  `util.rs:52-84` confirms it's the meta section start.
- Conclusion: it IS an under-estimate. User accepted the inaccuracy.

Round 2 scope probe: "option (b) CacheFs-only method — is it feasible?"
- Evidence: `server.rs:97` upcasts `Arc<CacheFs>` to `Arc<dyn Dfs>` before
  engine call; `context.rs:17` stores `Arc<dyn dfs::Dfs>`; `shard.rs:537`
  receives `&dyn Dfs`. Engine cannot call CacheFs-concrete methods without
  downcast or SnapCtx type change.
- Conclusion: option (b) requires either `as_any` downcast or SnapCtx type
  change — both rejected as too invasive. Landed on option A (trait method
  with default impl).

## Brownfield evidence summary
| Claim | Evidence |
|---|---|
| `Dfs::read_file` has ~40 callers | grep `read_file(` across workspace |
| Only ~4 callers are cop-hot-path | `shard.rs:543` + `prepare.rs:408/416/720` |
| CacheFs is cop-worker-only | `server.rs:69,97` |
| FileMeta has `l0_size` and `table_meta_off` | `meta.rs:1472-1484` |
| Existing `estimate_tables_size_from_snapshot` uses same fields | `apply.rs:293-331` |
| HEAD lives at `mod.rs:372` inside `read_file_with_quota` | `dfs/mod.rs:354-384` |

## Technical context findings
- PR #5006 branch: `hwy/cop-worker-memory-quota-dedicated`
- Worktree: `/Users/hwy/dev/cloud-storage-engine-worktrees/cop-worker-rss-gate-dedicated`
- Latest commit: `6ac42206e1 cop-worker: bound CacheFs memory via per-worker MemoryQuota`
- Tested testbed: https://tcms.pingcap.net/dashboard/executions/plan/8116992
- DCO required on every commit (`git commit -s`)
- `./scripts/test` wrapper required for tests
- `make clippy` must pass

## Full transcript
See `/Users/hwy/dev/cloud-storage-engine-worktrees/cop-worker-rss-gate-dedicated/.omx/interviews/cachefs-size-hint-20260422.md`.

