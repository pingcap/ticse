Conflict resolution for d5ebc97a56f497ce317ac1f2899b7be14cfa4b55

Summary:
- Resolved Dfs vs S3Fs API conflicts by keeping Dfs-based interfaces and sync wrappers, updating callers to use dfs.get_runtime().block_on where needed.
- Kept new pack/unpack API additions (NoopReporter, v1x task APIs) and merged with existing restore/concurrency fields.
- Added/merged metrics for v1x counters alongside existing schema manager metrics.
- Updated tests and CLI unpack command to use the new reporter and Dfs-based pack/unpack flow.

Files touched:
- cmd/cse-ctl/src/unpack_backup.rs: use Dfs + NoopReporter; pass reporter into UnpackRun.
- components/native_br/src/packing.rs: merged imports, kept Dfs load_exotic and added get_packed_backup; aligned load_norm_backup_meta usage.
- components/native_br/src/archive.rs: kept Dfs sync APIs and ArchiveReader; removed S3Fs async variants; fixed read_meta_file to use dfs runtime.
- components/native_br/src/restore_keyspace.rs: kept sync load_norm_backup_meta with ArchiveReader::read_meta_file.
- components/cloud_worker/src/native_br.rs: merged BrContext fields and v1x tasks; switched pack/unpack paths to dfs; kept restore_keyspace_to_backup and added pack/unpack client APIs.
- components/cloud_worker/src/metrics.rs: kept schema manager counters and added NATIVE_BR_V1X_COUNTER_VEC.
- tests/cloud_engine/native_backup/restore_keyspace.rs: merged imports and added NoopReporter.
- tests/cloud_engine_failpoints/cases/test_native_br.rs: merged v1x types in imports.
