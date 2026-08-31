# TiKV Details missing metrics audit

## Scope

- Cluster upgrade window: 2026-08-21 14:53:55 to 15:18:55 UTC+8.
- Source baseline: `v8.5.4-nextgen.202510.32`
  (`cd0837cb89057cb932cf9646bf5ebd91e04b86da`).
- Source target: `v26.3.10-nextgen`, represented by repository tag
  `v26.3.10` (`024e6088474b5036764b2eea95f4c67177295cfe`).
- Pull request base: `cloud-engine`.
- `flush_engine_properties` metrics are intentionally excluded because their
  collection cost is not acceptable for this work.

## Method

The audit starts with every `tikv_*` time series referenced by the generated
TiKV Details dashboards in both source tags. It then checks each candidate
against its metric definition and every production recording path.

The source audit is cross-checked against Clinic data for the resource pool.
The 30 minutes before the upgrade contained 361 TiKV metric names and the 30
minutes after it contained 363. Twelve dashboard time-series names were
present before and absent after; histogram `_bucket`, `_count`, and `_sum`
series are treated as one metric family. The same missing families remained
absent several hours after the upgrade and on 2026-08-30, ruling out a short
post-restart initialization gap.

## Missing monitoring

| Metric family | `v26.3.10` state | Current-branch action |
| --- | --- | --- |
| `tikv_backup_softlimit` | Definition and recording remain, but the TiKV Details target was dropped when Backup CPU panels were converted to thread CPU panel pairs. | Restore an explicit Backup Auto Throttle Limit panel. |
| `tikv_coprocessor_remote_decision_total` | This is the target branch replacement for old `tikv_coprocessor_remote_offload_decision_total`; it is defined and recorded with `result` and `reason`, but has no TiKV Details panel. | Add a Remote Offload Decisions panel using the replacement metric and labels. Do not restore the obsolete metric alias. |
| `tikv_grpc_batch_commands_duration_seconds` | Definition, recording, and dashboard targets are all missing. The newer wait-duration metric measures a different interval and is not a replacement. | Restore `receive_delay` and `post_send` observations and their panel. |
| `tikv_grpc_batch_commands_incoming_request_total` | Definition, recording, and dashboard target are missing. | Restore per-source/per-connection request counting and its panel target. |
| `tikv_grpc_batch_commands_outgoing_request_total` | Definition, recording, and dashboard target are missing. | Restore per-source/per-connection response counting and its panel target. |
| `tikv_raftstore_event_duration` | Definition, local buffering, flushing, and dashboard target remain, but RFStore no longer observes peer/store events. | Restore low-overhead RFStore peer/store event observations. |
| `tikv_raftstore_peer_msg_len` | Definition, local buffering, flushing, and dashboard target remain, but RFStore no longer records inbox batch length. | Restore one observation per handled peer-message batch. |
| `tikv_storage_extra_cf_scan_iterations` | Defined and recorded in `v26.3.10`, but absent from that tag's TiKV Details dashboard. | No new patch is needed: the current `cloud-engine` dashboard already contains the panel. This replaces old `tikv_storage_extra_cf_scan_examined_entries`. |

## Investigated exclusions

| Metric family | Reason for exclusion |
| --- | --- |
| `tikv_grpc_msg_fail_total` | The definition and production failure increments remain. The old process had historical failures, while the restarted process produced no failures in the inspected windows. |
| `tikv_raftstore_keyspace_gc_safe_points` | The definition and RFStore update path remain. The new release intentionally suppresses non-null keyspaces below `skip_storage_size_metrics_threshold`, removes zero/stale series, and documents that policy in the RFStore maintainer guide. |
| `tikv_raftstore_raft_log_gc_*` | These panels describe the classic RocksDB raft-log GC worker. The Cloud Storage Engine uses RFStore/rfengine, and these series were absent before as well as after the upgrade. |
| `tikv_coprocessor_remote_offload_decision_total` | The old name was replaced by `tikv_coprocessor_remote_decision_total` with load-aware result/reason semantics. Restoring the old collector would double-count decisions. |
| Metrics emitted by `flush_engine_properties` | Explicitly excluded for performance. |
