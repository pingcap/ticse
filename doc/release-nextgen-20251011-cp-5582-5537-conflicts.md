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
