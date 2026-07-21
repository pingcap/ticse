# release-nextgen-20251011 CP conflict notes

Source branch: `origin/cloud-engine`

Target branch: `origin/release-nextgen-20251011`

## PR #5537

Source commit: `dee55134f80189e7cad0469f6ae8dab1bb261e07`

Resolution notes:

- `components/cloud_encryption/src/lib.rs`: kept the 20251011 master/data-key layout and provider set, and ported the #5537 behavior changes: fallible AWS ciphertext parsing, 15s master-key decrypt timeout, unsupported-vendor errors for CMEK metadata, legacy empty-vendor sentinel handling, and failure metrics/tests. Did not introduce `new_with_kms_vendor`, `Tencentcloud`, `Volcengine`, or `generate_encryption_key_v2` because those APIs are not present in this release line.
- `components/kvengine/src/flush.rs` and `components/kvengine/src/engine.rs`: kept 20251011 `CfTable::get_version()` usage and changed flush tasks to carry `EncryptionState`, so KMS-unavailable keys are retried with backoff instead of blocking task creation.
- `components/kvengine/src/shard.rs`: ported the read-lock fast path for `try_get_encryption_key()`. It only takes the write lock when a `Pending` key resolves and needs to be cached as `Ready`.
- `components/kvengine/src/read.rs`: kept the new key-readiness comment, but skipped the source-only `FtsDeltaCache` test helper because it is absent in this release line.
- `components/kvengine/src/table/blobtable/blobtable.rs`: preserved the 20251011 `need_decrypt` guard for preloaded blobs while mapping encryption-header mismatch to `EncryptionKeyUnavailable`.
- `components/native_br/src/lock.rs`: kept 20251011 `ShardResolvedLocks` accounting and ported `try_new_snap_access()` usage.
- `components/security/src/lib.rs` and master-key call sites: changed `SecurityConfig::new_master_key()` to return `Result`; tests unwrap explicitly, startup paths fail with `expect`, and `replication_worker`/`native_br` propagate the error through their existing error types.
- `components/check_table/src/check_table.rs` and `components/kvengine/MAINTAINER_GUIDE.md`: these paths do not exist on `release-nextgen-20251011`; kept the target branch deletion. The active check-table code is under `cmd/cse-ctl/src/check_table.rs` and was updated there.

## PR #5582

Source commit: `47880137c5a49a2027fe8c95b24d1049f005d81a`

Resolution notes:

- `components/cloud_encryption/src/lib.rs`: ported `EncryptionState::Pending` so it retains the `Arc<EncryptionMeta>` that created the pending key state. Pending keys now resolve against that retained metadata, which keeps historical shard/peer state usable after restore replaces the manager's preferred cached metadata.
- `components/cloud_encryption/src/lib.rs`: kept the #5582 cache rule that only writes resolved data keys into `data_key_cache` when the resolved metadata is still the manager's current metadata, and clears cached data keys when restore/master-key replacement changes the cached metadata.
- `components/cloud_encryption/src/lib.rs`: adapted the new restore/cache tests to 20251011 key APIs. This branch does not have `generate_encryption_key_v2()` or fallible `get_key_id()`, so the tests use `generate_encryption_key()` and direct `get_key_id()` while preserving the same-key-id/different-plaintext restore scenario.
- `components/kvengine/src/shard.rs`: kept the fast-path read lock from #5537 and updated the pending-state identity check to include `Arc::ptr_eq` on the retained metadata, so a resolved key only promotes the exact pending state it came from.
- `components/kvengine/src/flush.rs`: updated the local pending-state test helper to provide placeholder encryption metadata required by the new `Pending` shape.
- `components/rfstore/src/store/tests/test_peer_fsm.rs`: accepted the #5582 peer FSM regression test that verifies a pending encryption state can still parse raft entries after restore metadata replacement.
