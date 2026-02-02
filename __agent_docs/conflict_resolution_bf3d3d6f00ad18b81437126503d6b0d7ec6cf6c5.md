Conflict resolution for bf3d3d6f00ad18b81437126503d6b0d7ec6cf6c5

Summary:
- Kept Dfs-based paths and merged copy-backup additions (CopyPackedRun, new metrics) with existing pack/unpack flow.
- Preserved kvengine prepare logic already in branch (FilePrepareType-based path) and added S3Fs rel_file_key helper while keeping current core fields.
- Merged restore_keyspace changes to handle non-periodical backup names and new snapshot metrics.
- Updated Grafana dashboard id conflict and recomputed sha256.
- Updated tests to use new copy-backup behaviors and S3Override imports.

Files touched:
- components/native_br/src/metrics.rs: added snapshot-related metrics and removed conflict marker.
- components/native_br/src/packing.rs: merged copy-backup helpers and Dfs-based load_exotic with temp cleanup.
- components/native_br/src/restore_keyspace.rs: added defer import, metrics module, and Option handling for backup name parsing.
- components/cloud_worker/src/native_br.rs: added InvalidStateTrans mapping and kept Dfs in backup detail fetch.
- components/kvengine/src/dfs/s3.rs: kept opts/read_only/verifier and added rel_file_key helper; cleaned conflict markers.
- components/kvengine/src/prepare.rs: kept existing FilePrepareType path and load_file_from_remote scheduling; removed conflicting IA-path variant.
- metrics/grafana/tikv_details.json(.sha256): kept new panel id, retained hideZeroBuckets/highlightCards, updated checksum.
- tests/cloud_engine/native_backup/restore_keyspace.rs: warn on no new files, always verify files.
- tests/cloud_engine_failpoints/cases/test_native_br.rs: added S3Override import and merged v1x types.
