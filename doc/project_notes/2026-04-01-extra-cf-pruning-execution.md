# EXTRA_CF Pruning Execution Log

- Date: 2026-04-01
- Branch: `ekexium/poc-conflict-scan-prune`
- Scope: execution progress for the current pruning plan

## Task 1

Status: completed

### Rebase result

- Rebasing `ekexium/poc-conflict-scan-prune` onto `origin/dedicated` completed successfully.
- The rebase replayed all 11 branch commits without textual conflicts.

### Rebase fallout discovered during validation

The branch still needed a few post-rebase compatibility fixes before validation could pass:

1. `components/kvengine/src/tests/mod.rs`
   - `L0Builder::finish()` now returns `Result<(L0Create, Bytes)>`
   - two old test helpers still treated it as infallible / ignored the `Result`
   - fixed by handling the `Result` with `.unwrap()` in test-only code
2. `tests/integrations/config/mod.rs`
   - branch-added storage config field `extra_cf_scan_mode` was missing from a hand-written `StorageConfig { ... }` initializer
   - fixed by filling the field explicitly with `"legacy".to_owned()`

These are rebase-integration issues, not pruning-logic changes.

### Validation run

Passed:

- `make format`
- `./scripts/clippy-all`
- `cargo nextest run -p kvengine -E 'test(test_build_pruned_extra_cf_iters_) | test(test_delta_iterator_basic)'`
- `cargo nextest run -p tests --test cloud_engine -E 'test(engine_basic::test_cloud_reader_find_extra_cf_conflict_record_)'`
- `cargo nextest run -p tests --test cloud_engine -E 'test(delta_scanner::delta_scanner_multi_versions_same_key) | test(delta_scanner::delta_scanner_filtered_by_start_ts) | test(delta_scanner::delta_scanner_randomized_writes_10) | test(delta_scanner::delta_scanner_filter_pessimistic_locks) | test(engine_basic::test_cloud_reader_find_extra_cf_conflict_record_)'`
- `cargo nextest run -p tests --test cloud_engine -E 'test(write_conflict::test_optimistic_prewrite_conflicts) | test(write_conflict::test_self_rollback_detection_during_prewrite) | test(write_conflict::test_acquire_pessimistic_lock_conflicts) | test(write_conflict::test_amend_pessimistic_lock_conflicts) | test(write_conflict::test_optimistic_skip_constraint_check) | test(write_conflict::test_pessimistic_action)'`

### Current conclusion

- The rebased branch is now back to a healthy baseline for pruning-related work.
- The fixes so far are compatibility / hygiene fixes only.
- No pruning-behavior regression has been observed in the targeted validation above.

## Next

- Task 2: add benchmark evidence, with a genuinely long history chain.

## Task 2

Status: completed

### Implementation

Added benchmark target:

- `tests/cloud_engine_benches/extra_cf_pruning/mod.rs`
- `tests/cloud_engine_benches/extra_cf_pruning/util.rs`
- `tests/Cargo.toml`

Benchmark shape:

- benchmarks `CloudReader::find_extra_cf_conflict_record`
- compares explicit `legacy` vs explicit `pruned`
- cases:
  - `few_versions_no_conflict`
  - `long_history_no_conflict`
  - `recent_conflict`
  - `sorted_batch_prewrite`

### Long-history shape verification

The benchmark setup now checks dataset shape before measurement.

Observed preflight layouts from the short run:

- `few_versions_no_conflict`
  - `candidates(mem=1, l0=0, stable=0)`
  - intentionally small; all history stays in memtable
- `long_history_no_conflict`
  - `candidates(mem=1, l0=1, stable=8)`
  - this satisfies the requirement that the long-history case is genuinely long and spans multiple datasets
- `recent_conflict`
  - `candidates(mem=1, l0=1, stable=8)`
  - same long-history shape, but conflict threshold set to hit the recent tail
- `sorted_batch_prewrite`
  - `candidates(mem=1, l0=1, stable=1)`
  - batch case also spans multiple datasets

### Validation run

Passed:

- `cargo bench -p tests --bench extra_cf_pruning --no-run`

Measured:

- `cargo bench -p tests --bench extra_cf_pruning -- --noplot --sample-size 10 --measurement-time 1`

### Short-run benchmark numbers

These are short-run directional numbers, not final polished evidence:

- `few_versions_no_conflict`
  - `legacy`: `~588 ns`
  - `pruned`: `~250 ns`
- `long_history_no_conflict`
  - `legacy`: `~299 us`
  - `pruned`: `~416 ns`
- `recent_conflict`
  - `legacy`: `~896 ns`
  - `pruned`: `~466 ns`
- `sorted_batch_prewrite`
  - `legacy`: `~390 us`
  - `pruned`: `~42.8 us`

### Current conclusion

- The long-history benchmark is no longer toy-sized.
- The no-conflict long-history case shows the expected huge gap between full scan and pruned source selection.
- The sorted batch case also shows a large improvement.
- The benchmark harness is now usable for later reruns with longer measurement windows if needed.

## Next

- Task 3: add seeded end-to-end differential transaction coverage.

## Task 3

Status: completed

### Implementation

Added differential test target:

- `tests/cloud_engine/transaction/extra_cf_differential.rs`
- `tests/cloud_engine/transaction/mod.rs`

Approach:

- run the same end-to-end transaction scenarios twice under the same seed
- one pass with runtime mode forced to `legacy`
- one pass with runtime mode forced to `pruned`
- compare normalized observable outcomes instead of helper-internal state

The normalized outcomes include:

- success
- write-conflict metadata
  - `reason`
  - `start_ts`
  - `conflict_ts`
  - `conflict_commit_ts`
- unexpected external error shape

Covered scenarios:

- optimistic extra-CF conflict
- optimistic success
- self-rollback conflict
- acquire pessimistic lock conflict
- acquire pessimistic lock success
- amend pessimistic lock conflict
- mixed multi-key conflict

Seeds used:

- `0x5eed5eed00000001`
- `0x5eed5eed00000002`
- `0x5eed5eed00000003`

### Validation run

Passed:

- `cargo nextest run -p tests --test cloud_engine -E 'test(transaction::extra_cf_differential::test_extra_cf_transaction_semantics_match_between_modes)'`

### Current conclusion

- For the covered representative transaction scenarios, `legacy` and `pruned` produce the same observable results.
- No mismatch has been observed so far in:
  - success vs failure outcome
  - write-conflict reason
  - write-conflict timestamps
- This is stronger evidence than helper-level differential tests because it exercises the actual transaction path end-to-end.

## Next

- Task 4: switch the default mode to `pruned`.

## Task 4

Status: completed

### Implementation

Changed default mode wiring in:

- `src/storage/config.rs`

Changes:

- `DEFAULT_EXTRA_CF_SCAN_MODE`: `"legacy"` -> `"pruned"`
- runtime default:
  - `EXTRA_CF_PRUNING_ENABLED_RUNTIME`: `false` -> `true`

Reason:

- config default and runtime default should not disagree
- otherwise direct `CloudReader::new(...)` users can observe a different default from the storage config default

### Validation run

Passed:

- `cargo nextest run -p tikv -E 'test(test_validate_storage_config) | test(test_dispatch_updates_extra_cf_scan_mode_runtime)'`
- `cargo nextest run -p tests --test cloud_engine -E 'test(engine_basic::test_cloud_reader_find_extra_cf_conflict_record_default_mode_uses_runtime_config)'`

### Current conclusion

- The branch now defaults to `pruned`.
- Config default, runtime default, and default-mode regression coverage are aligned.

## Next

- Task 5: define the external Jepsen validation requirements.

## Task 5

Status: completed

### External Jepsen scope

Jepsen is explicitly out of scope for this repo.

This branch only defines what the external Jepsen repo must validate for
EXTRA_CF pruning correctness.

### Correctness goal

The Jepsen workload must try to falsify the claim:

- pruning EXTRA_CF sources by `max_ts` does not introduce false-negative
  conflict checks

Operationally, that means:

- a transaction that should fail because of an EXTRA_CF conflict must not be
  allowed to succeed just because `pruned` skipped the wrong source
- switching the internal implementation from `legacy` to `pruned` must not
  create new lost updates, inconsistent lock semantics, or serializability
  violations

### Workload characteristics required from the external repo

The Jepsen workload should include:

- hot-key contention, not only uniform keys
- optimistic transactions
- pessimistic lock acquire + prewrite paths
- retries / rollbacks
- lock-only transactions that generate EXTRA_CF history
- mixed multi-key transactions
- long-running histories on the same key, so old EXTRA_CF records accumulate

The workload should be strong enough that EXTRA_CF conflict detection executes
frequently, not only as a rare corner case.

### What would falsify the pruning assumptions

Any of the following should be treated as a pruning blocker:

- serializability anomaly that reproduces on `pruned` but not on `legacy`
- bank / invariant mismatch that implies a missed write conflict
- transaction success where the same workload under `legacy` reliably reports a
  write conflict or self-rollback
- observed divergence in externally visible conflict outcomes between
  `legacy` and `pruned`

### Practical execution guidance for the external repo

The external Jepsen repo should run the same workload in at least two modes:

- build / config forcing `legacy`
- build / config forcing `pruned`

The comparison target is not only throughput. The primary output is whether
observable transaction outcomes and invariants remain equivalent.

## Next

- Task 6: audit the `max_ts` reliability assumptions.

## Task 6

Status: completed

### Audited path

Audited code paths:

- `components/rfstore/src/store/apply.rs`
- `components/kvengine/src/table/memtable/skl.rs`
- `components/kvengine/src/table/memtable/skl_ext.rs`
- `components/kvengine/src/table/memtable/cftable.rs`
- `components/kvengine/src/flush.rs`
- `components/kvengine/src/meta.rs`
- `components/kvengine/src/shard.rs`
- `components/kvengine/src/read.rs`

### Concrete conclusions

1. EXTRA_CF `version` source is consistent with the pruning argument.
   - non-rollback EXTRA_CF records use `commit_ts`
   - rollback EXTRA_CF records use `start_ts`
   - this is exactly the “upper bound is safe but may be inflated by rollback”
     model assumed by the design

2. Memtable `data_max_ts` maintenance appears reliable for the pruning use case.
   - `SkipList::put_batch_impl` tracks the max non-delete `entry.version`
   - `SkipList::data_max_ts` is published with acquire/release ordering
   - for EXTRA_CF this `entry.version` is the same field the pruning argument
     needs

3. `SkipListExt::data_max_ts` for WRITE_CF txn-files appears reliable.
   - txn files are sorted by descending `version` in `add_txn_files`
   - `data_max_ts()` only needs the first txn file because of that invariant
   - I did not find a path that bypasses the sort

4. Flush / metadata propagation preserves `max_ts` as a monotonic upper bound.
   - memtable flush writes `flush.max_ts = m.data_max_ts()`
   - metadata apply uses `max(self.max_ts, flush.max_ts)`
   - initial flush and merge also preserve the max by `max(...)`

5. The pruning helper does not rely on stale shard-global `max_ts`.
   - `Shard::get_max_ts()` is documented as potentially stale
   - but `collect_cf_iters_above_ts()` does not use it
   - instead it reads:
     - per-CF memtable `data_max_ts()`
     - L0 table `max_ts`
     - stable table `max_ts`
     from the immutable snapshot data

6. The key cross-CF correctness trap is already avoided in the pruning helper.
   - `CfTable::data_max_ts()` is cross-CF (`WRITE_CF` + `EXTRA_CF`)
   - pruning does **not** use that for memtable filtering
   - it uses `mem_tbl.get_cf(cf).data_max_ts()` instead
   - this is the right behavior

7. Stable equality handling is conservative, not incorrect.
   - equality survives on the stable side in some paths
   - that can cause extra scanning
   - I found no false-negative risk from this choice

### Audit result

- I did **not** find a concrete `max_ts` correctness bug in the audited paths.
- I did find test-evidence gaps large enough that the reliability claim was not
  well proved before this audit.

## Task 7

Status: completed

### Added tests

Added focused max-ts evidence tests:

- `components/kvengine/src/table/memtable/skl_ext.rs`
  - `test_data_max_ts_uses_highest_txn_file_version`
- `components/kvengine/src/tests/mod.rs`
  - `test_refresh_stats_with_memtables`
  - `test_build_pruned_extra_cf_iters_uses_per_cf_memtable_max_ts`

### Why these tests

They close the main proof gaps from Task 6:

- txn-file contribution to memtable `data_max_ts`
- memtable contribution to refreshed shard/global `max_ts`
- per-CF memtable `max_ts` vs cross-CF aggregate `max_ts`

### Validation run

Passed:

- `cargo nextest run -p kvengine -E 'test(test_data_max_ts_uses_highest_txn_file_version) | test(test_refresh_stats_with_memtables) | test(test_build_pruned_extra_cf_iters_uses_per_cf_memtable_max_ts)'`

### Current conclusion

- No `max_ts` bug was found in the audited pruning-related path.
- The proof is stronger now because the riskiest assumptions are backed by
  dedicated regression tests.

## Next

- run final lint / regression verification across the changed branch state.
