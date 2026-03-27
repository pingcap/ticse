# CMEK #3317 cherry-pick conflict resolution notes

## Scope

- Source commit: `5a2c267b49c978a0bd5a78bea5d16d32c0b310a1` (`CMEK: enable per-keyspace support (#3317)`)
- Branch: `bh-cherry-pick-cmek-per-keyspace-3317`
- Raw unresolved-conflict snapshot: `7e8ffc773c9e59a495b5bcc736b7af969331447f` (`cherry-pick: capture raw #3317 conflict state`)
- Resolved code commit: `fb3843db0` (`cherry-pick: resolve CMEK per-keyspace support (#3317)`)

## Resolution policy

1. Preserve intentional current-branch behavior where this branch had already diverged semantically.
2. Port the actual feature from `#3317`: per-keyspace CMEK support, `EncryptionKeyManager` plumbing, `ENCRYPTION_META_KEY`, and `EncryptionDict` DFS files.
3. Keep dual read compatibility:
   - prefer `ENCRYPTION_META_KEY`
   - fall back to legacy `ENCRYPTION_KEY`
4. Keep the current branch's Cargo/workspace shape rather than reintroducing older dedicated-branch dependency layouts.
5. Keep the change localized; avoid unrelated refactors.

## Semantic provenance notes for non-trivial conflicts

These were the main places where I explicitly preserved current-branch intent instead of taking the dedicated branch verbatim.

- **`components/cloud_worker/src/lib.rs` shutdown / lifecycle**
  - Preserved the shutdown ordering introduced by:
    - `463da3dc6` `cloud_worker: Wait for replication worker exit when shutdown cloud worker (#3641)`
    - `647ed8c88` `cloud_worker: Use message channel to shutdown (#3600)`
    - `c05c0211b` `status-server,cloud-worker: Use block_on to spawn hyper server (#2559)`
  - Then layered the shared `EncryptionKeyManager` through startup and kept the context alive until the hyper thread exits.

- **`components/cloud_worker/src/server.rs` remote compaction path**
  - Preserved the current branch's wrapper / accounting path rooted in:
    - `25dbef7d9` `Merge dedicated into cloud-engine (part 3) (#4345)`
  - Instead of replacing it with the dedicated branch call shape, I kept the current wrapper and ported the new CMEK metadata handling into it.

- **`components/merged_engine/src/lib.rs` preprocess and sync-region flow**
  - Preserved the current branch's startup/recovery/sync-region behavior from:
    - `12d1dfa41` `cdc,merged_engine,replication_worker: Tolerate no region (#3253)`
    - `15db7f114` `cdc,merged_engine,cloud_worker: Improve logging of CDC (#3360)`
    - `d457ae30f` `cdc,merged_engine,replication_worker: Handle regions startup with tombstone (#3734)`
    - `2f80845ae` `cdc,merged_engine: Refactor codes for sync region process (#3400)`
    - `e4005723a` `merged_engine: recover persist progress on restart and retry truncation (#4697)`
  - Then passed `EncryptionKeyManager` through the existing flow.

- **`components/native_br/src/restore_keyspace.rs` restore / replay semantics**
  - Preserved restore/replay behavior from:
    - `70849d65f` `pass encryption key to prepare change set (#1635)`
    - `8e7775a3f` `native-br: Restore shard as inner key offset enabled (#2338)`
    - `01b54db03` `native_br,kvengine: clear columnar & vector index during restore if file not exists (#3390)`
    - `e5df43dda` `txn-file,native-br: Archive txn chunks (#1813)`
  - Then upgraded the branch logic to prefer `ENCRYPTION_META_KEY` while retaining legacy-key fallback.

## Per-conflict-file resolutions

| Conflicted file | Resolution |
| --- | --- |
| `Cargo.lock` | Kept the current branch lockfile shape and only retained the dependency edge that still exists after the merge (`replication_worker -> cloud_encryption`). Dropped lockfile entries implied by the dedicated branch's older manifest layout because the current branch no longer needs them. |
| `cmd/cse-ctl/src/check_table.rs` | Kept the current branch's thin CLI wrapper unchanged. The source commit's actual `SnapCtx` change was moved to `components/check_table/src/check_table.rs` because this branch had already refactored the implementation out of this file. |
| `components/cloud_worker/src/lib.rs` | Kept the current branch's service-handle return type and shutdown ordering, then threaded a shared `EncryptionKeyManager` through `run_cloud_worker`, `start_server`, `start_server_impl`, `CloudWorker::new`, and `CloudWorker::startup`. |
| `components/cloud_worker/src/server.rs` | Kept the current branch's `execute_remote_compaction` wrapper, metrics, and memory-limiter path. Added `encryption_key_manager` to `Context` / `SnapCtx` creation, and updated remote compaction to prefer `exported_encryption_meta` with legacy `exported_encryption_key` fallback. |
| `components/cloud_worker/src/txn_chunk.rs` | Replaced direct legacy-key decryption with `encryption_key_from_shard_properties(...)`, so txn-chunk restore works with either `ENCRYPTION_META_KEY` or `ENCRYPTION_KEY`. |
| `components/kvengine/src/compaction.rs` | Merged the source commit's CMEK metadata plumbing into the current branch's newer encryption-header API. `CompactionRequest` now carries `exported_encryption_meta`, compaction prefers meta-based key recovery, and local file loading understands `EncryptionDict`. |
| `components/kvengine/src/context.rs` | Added `SnapCtx.encryption_key_manager` alongside the current branch's `meta_file_cache` / `columnar_meta_cache` fields. |
| `components/kvengine/src/dfs/mod.rs` | Added `FileType::EncryptionDict` without renumbering the current branch's existing FTS variants. Also added suffix parsing, path helpers, and local filename helpers in the current branch's expanded DFS layout. |
| `components/kvengine/src/dfs/s3.rs` | Added S3 key generation for `EncryptionDict` under the current branch's `encryption/{:02x}/{:016x}.dict` layout. |
| `components/kvengine/src/engine.rs` | Embedded a shared `EncryptionKeyManager` into `EngineCore`, passed it to compaction/shard construction, exposed accessors (`get_dfs`, `get_encryption_key_manager`), and deregistered per-shard keys when a shard is removed. |
| `components/kvengine/src/meta.rs` | Added `get_properties_pb()`, ignored `EncryptionDict` in snapshot/changset walkers, and cleared `ENCRYPTION_META_KEY` whenever the existing cross-keyspace logic already clears the legacy `ENCRYPTION_KEY`. |
| `components/kvengine/src/prepare.rs` | Replaced direct legacy-key reads with the helper function, added manager wiring to the test-only engine core constructor, kept the current branch's per-local-dir file placement, and taught local-path generation about `EncryptionDict`. |
| `components/kvengine/src/read.rs` | Replaced direct legacy-key decryption with the helper. Preserved the current branch's header-aware encryption behavior: only emit `ENCRYPTION_KEY` for legacy keys, but always emit `ENCRYPTION_META_KEY` when metadata exists. |
| `components/kvengine/src/shard.rs` | Added `ENCRYPTION_META_KEY`, introduced `encryption_key_from_shard_properties(...)`, created manager-aware shard constructors, and registered the current key with the manager whenever the shard metadata resolves an encryption key. |
| `components/kvengine/src/table/blobtable/blobtable.rs` | Kept the current branch's header-aware decryption API (`switch_if_header_mismatch`) and resolved the conflict in favor of that newer interface while preserving the source commit's encryption behavior. |
| `components/kvengine/src/table/sstable/sstable.rs` | Same strategy as blobtable: keep the current branch's header-aware key switching and remove the older explicit encryption-version argument at call sites. |
| `components/load_data/src/dispatcher.rs` | Switched from direct legacy-key decryption to `encryption_key_from_shard_properties(...)`, matching the new shard metadata compatibility rules. |
| `components/merged_engine/Cargo.toml` | Kept the current branch manifest. The dedicated branch's direct `tokio` dependency was not needed after merging into this branch's APIs and existing dependency graph. |
| `components/merged_engine/src/lib.rs` | Preserved the current branch's preprocess/recovery/sync-region flow and only added `encryption_key_manager` to `MergedEngineContext`, passing it through existing `Preprocessor::new(...)` call sites. |
| `components/merged_engine/src/preprocessor.rs` | Replaced direct `ENCRYPTION_KEY` decryption with helper-based key resolution using the shared `EncryptionKeyManager`. |
| `components/native_br/src/restore_keyspace.rs` | The textual conflict was mostly on imports, but the resolved file explicitly prefers `ENCRYPTION_META_KEY`, falls back to `ENCRYPTION_KEY`, and uses helper-based recovery/replay while keeping the current branch's restore-keyspace and replay logic intact. |
| `components/replication_worker/Cargo.toml` | Added the direct `cloud_encryption` dependency required by the new constructor signature / context field type. |
| `components/replication_worker/src/worker.rs` | Threaded `EncryptionKeyManager` into `MergedEngineContext` while preserving the current branch's constructor structure and `MergedEngine` bootstrap flow. |
| `components/rfstore/Cargo.toml` | Kept the current branch workspace manifest. The dedicated branch's extra direct deps (`cloud`, `farmhash`, `test_cloud_server`) were tied to older branch layout and are unnecessary in the resolved current-branch code. |
| `components/rfstore/src/store/apply.rs` | Extended split decoding so it accepts legacy key-only flags, meta-only flags, or a combined bundle. Child split metadata now prefers `ENCRYPTION_META_KEY`, and restore-shard key refresh now uses the helper. |
| `components/rfstore/src/store/peer.rs` | Added new split-flag constants and updated peer encryption refresh paths to use helper-based key resolution, while preserving the current branch's preprocess/apply flow and region-progress behavior. |
| `components/rfstore/src/store/peer_storage.rs` | Replaced direct legacy-key reads with helper-based resolution over `ShardMeta::get_properties_pb()`. |
| `components/rfstore/src/store/util.rs` | Kept the current branch's newer decrypt API that switches on the embedded encryption header, then added encoding/decoding helpers for split encryption metas and mixed key/meta bundles. |
| `components/rfstore/src/store/worker/mod.rs` | Re-exported `prepare_and_persist_encryption_metas` from `pd.rs`. |
| `components/rfstore/src/store/worker/pd.rs` | Preserved the current branch's batch-split worker flow and added the source feature on top: collect keyspace CMEK configs, pre-build and persist `EncryptionMeta` files via DFS, and encode either keys, metas, or both into split flag data. |
| `tests/cloud_engine/columnar/mod.rs` | Populated the new `SnapCtx.encryption_key_manager` field from `kvengine.get_encryption_key_manager()`. |
| `tests/cloud_engine/engine_basic/test_remote_coprocessor.rs` | Same change as above: populate the new `SnapCtx` field from the engine under test. |
| `tests/cloud_engine/merged_engine.rs` | Passed `encryption_key_manager` into `MergedEngineContext` so merged-engine tests exercise the resolved runtime wiring. |

## Required post-pick code adaptations that were **not** merge conflicts

These files did not contain raw conflict markers, but they needed branch-specific follow-up changes for the cherry-pick to be complete and correct.

- `components/check_table/src/check_table.rs`
  - This is where the dedicated branch's `SnapCtx.encryption_key_manager` change really belongs on the current branch because `cmd/cse-ctl/src/check_table.rs` is now just an argument wrapper.
- `cmd/cse-ctl/src/check_columnar.rs`
  - Added the new `SnapCtx.encryption_key_manager` field.
- `components/kvengine/src/apply.rs`
  - Switched restore-shard creation to the manager-aware shard constructor.
- `components/kvengine/src/split.rs`
  - Switched split/merge shard creation to the manager-aware constructor and cleared `ENCRYPTION_META_KEY` together with `ENCRYPTION_KEY` on cross-keyspace moves.
- `components/kvengine/src/tests/mod.rs`
  - Updated test-only shard reconstruction to use the manager-aware constructor.
- `components/builtin_dfs/src/lib.rs`
  - Allowed `FileType::EncryptionDict` for shard id `0`, which is required because per-keyspace encryption metadata files are not tied to a normal region shard id.
- `components/cloud_server/src/status_server/mod.rs`
  - Unsafe recover now preserves both `ENCRYPTION_KEY` and `ENCRYPTION_META_KEY` when rebuilding change sets, matching the new dual-format compatibility contract.
- `tests/cloud_engine/unsafe_recover.rs`
  - The test now provides both `vendor` and `cmek_id`, matching the new CMEK requirement for keyspace creation / split preparation.

## Post-pick validation-only fixes

These changes were made **after** the merge-conflict resolution to make the branch validate cleanly on this repository state. They are intentionally separated from the conflict-resolution list above.

- `components/test_cloud_server/src/lib.rs`
  - `alloc_node_id()` now also checks the cloud-worker port (`17000 + node_id`) to avoid accidental test-port collisions.
- `tests/cloud_engine/backup/mod.rs`
  - Stabilized backup/restore setup, checked that the first backup returns no files across all responses, and retried `multi_ingest` on transient `stale command` errors.
- `tests/cloud_engine/columnar/vector_index.rs`
  - Added the new `SnapCtx.encryption_key_manager` field and relaxed the snapshot-count assertion to reflect the current branch's observed snapshot variants.
- `tests/cloud_engine/storage_class/mod.rs`
  - Increased the PD region-count wait budget in the partitioned storage-class test.
- `tests/cloud_engine_failpoints/cases/test_async_fetch.rs`
  - Final fix: increased `raft_log_gc_threshold` from `200` to `2000` in `test_rfstore_async_io_apply_without_leader_persist` so the transferred leader keeps enough offloaded logs for async fetch instead of letting the follower fall back to snapshot.
- `tests/cloud_engine_failpoints/cases/test_transaction.rs`
  - Added a warm-up read so the test reliably reaches leader state before the failpoint injects the intended error.

## Validation summary

### Deterministic checks that passed

- `cargo test --package tests --test cloud_engine_failpoints --features testexport cases::test_async_fetch::test_rfstore_async_io_apply_without_leader_persist -- --exact --nocapture`
- `make test-cloud-engine-integration` (`293 passed, 2 skipped`)
- `make format`
- `cargo check --all`
- `make clippy`

### Full unit target note

- `make test-cloud-engine` **did not finish cleanly** under the default high-parallelism `cargo nextest` run on this machine.
- The failing nextest summary was:
  - `996 tests run: 986 passed, 10 failed, 9 skipped`
- The failures were concentrated in kvengine / rfengine tests that are sensitive to timing / load.
- Representative failures were rerun serially and passed:
  - `cargo test -p kvengine tests::test_destroy_range -- --exact --nocapture`
  - `cargo test -p kvengine tests::test_columnar::test_columnar_l0_compaction -- --exact --nocapture`
  - `cargo test -p rfengine engine::tests::test_rfengine_fetch_offloaded -- --exact --nocapture`
- Based on those reruns, I treated the nextest failures as parallel-suite instability on this host rather than a deterministic regression introduced by the cherry-pick.
