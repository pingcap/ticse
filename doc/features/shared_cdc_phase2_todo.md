# Shared CDC Phase 2 TODO

## Phase 2 Foundation

- [x] Keep `Phase 2 must not require existing data migration` as a hard constraint in all design and code steps
- [x] Split current merged-engine persisted state into explicit ingest checkpoint state and serving keyspace state
- [x] Stop accessing `Manifest` store/keyspace maps directly from `MergedEngine`; use dedicated accessors
- [x] Add code comments documenting which state belongs to shared ingest vs owner shard
- [x] Keep the first milestone storage-compatible with existing data; no persisted format change

## Shared Ingest

- [x] Define a normalized region batch/update type emitted after WAL decode
- [x] Introduce an explicit in-process `SharedIngestBatch` boundary around WAL decode and checkpoint apply
- [x] Introduce explicit shared-ingest checkpoint helpers around persisted store progress
- [x] Route store-level replay progress reads/writes through explicit shared-ingest helpers in `MergedEngine`
- [x] Design the shared-ingest runtime loop and backpressure behavior
- [x] Decide whether Phase 2 shared ingest first ships in-process or as a separate runtime role
- [x] Introduce a bounded in-process ingest dispatch queue between `WalFetcher` and `sync_merged`
- [x] Carry touched `keyspace_id` / `region_id` summary with each queued in-process ingest batch
- [x] Expose queued ingest backlog per keyspace from the in-process dispatch queue
- [x] Build an owner-aware queued ingest dispatch plan and expose local/remote/unassigned backlog counts
- [x] Stop ingest admission when queued backlog still contains remote-owner or unassigned keyspaces
- [x] Materialize the owner-aware dispatch plan on each queued ingest batch for later owner-side routing
- [x] Refresh queued owner-aware dispatch plans from the current placement snapshot before fetch/apply admission decisions
- [x] Represent queued owner-aware dispatch state explicitly (`Empty` / `LocalOnly` / `BlockedOnly` / `Mixed`)
- [x] Keep non-local queued ingest batches parked before local `sync_merged` until owner-side routing exists
- [x] Count blocked queued-ingest backlog using only remote-owner / unassigned routes instead of every keyspace in a blocked batch
- [x] Count per-keyspace blocked-ingest runtime metrics using only remote-owner / unassigned routes
- [x] Route fetch admission, local apply admission, and pending-ingest metrics through explicit queued dispatch state
- [x] Build an explicit queue-level dispatch snapshot with queued batch-mode counts
- [x] Record the queued head batch dispatch mode in the queue-level snapshot and runtime metrics
- [x] Record the distinct remote owner-store count for a blocked head batch
- [x] Expose reusable remote-owner grouping from an owner-aware dispatch plan
- [x] Expose which route blocks the queued head batch (`remote owner` vs `unassigned`) in runtime metrics

## Owner State Shards

- [x] Introduce explicit owner-shard metadata/serving helpers for serving keyspace metadata and region membership
- [x] Split per-keyspace shard loading from current one-worker `load_shards` flow
- [x] Define owner-shard responsibilities explicitly in code at the helper/accessor boundary
- [x] Define keyspace ownership data model with epoch/lease
- [x] Separate owner-shard CDC serving state from shared ingest state

## Placement / Discovery

- [x] Introduce a no-behavior-change in-process placement/discovery snapshot: `keyspace -> { ownership, discovery }`
- [x] Wrap the local placement table in an explicit `KeyspacePlacementState`
- [x] Introduce an explicit owner-only reporting snapshot instead of reporting directly from raw placement state
- [x] Encode explicit placement apply outcomes for future owner handoff: inserted / unchanged / replaced / stale / conflict
- [x] Require local owner-store match before resolving an owner-reporting snapshot
- [x] Route owner-only changefeed creation and register-result entry points through `local_keyspace_reporting`
- [x] Route owner-only register-request and applied-admin topology-update entry points through `local_keyspace_reporting`
- [x] Route owner-only periodic `rep-pd` report loop through a runtime ownership view
- [x] Route owner-only `store_heartbeat` retry through a runtime ownership view
- [x] Design the placement controller state model: `keyspace -> owner shard`
- [x] Define how owner changes are propagated safely
- [x] Keep `rep-pd-ks*` as discovery plane and document owner heartbeat handoff
- [x] Define the ownership invariant: only one owner shard may heartbeat a keyspace

## Migration / Failover

- [x] Design shard A -> shard B migration sequence
- [x] Define how to avoid dual ownership during migration
- [x] Define recovery behavior when owner shard dies mid-migration
- [x] Define re-registration expectations for `rep-cdc-ks*`

## Performance / Safety

- [x] Establish a code-audited S3 list/get amplification baseline in today's architecture
- [x] Define expected S3 fanout budget before and after Phase 2
- [x] Add metrics for ingest lag, shard apply lag, ownership lag, and reconnect churn
- [x] Define tests for cross-keyspace isolation under heavy-tenant pressure

## Dedicated CDC Reality

- [ ] Validate operational limits when many `rep-cdc-ks*` remain dedicated
- [x] Establish the code-audited next likely bottleneck: many `rep-pd-ks*` / `rep-cdc-ks*` instances and related control-plane objects
- [x] Add dedicated-keyspace bootstrap/readiness observability (`add_keyspace_inflight`, stage durations, result counts)
- [x] Add control-plane churn observability for report-loop and safepoint state growth
- [x] Define initial operational-limit judgment rules from the dedicated-control-plane metrics
- [x] Decide that multi-tenant PD/control-plane consolidation remains a later phase until dedicated-control-plane metrics reach the documented phase gate

## First Coding Milestone

- [x] Complete the no-behavior-change state-model split in `merged_engine`
- [x] Add focused tests around the new persisted-state access paths
- [x] Run focused validation for the accessor split: `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p merged_engine test_manifest --lib`
- [x] Keep the current `cloud-engine` runtime behavior intact while making Phase 2 boundaries explicit
- [x] Run focused validation for the helper-only shared-ingest/owner-shard boundary: `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p merged_engine phase2_view --lib`
- [x] Run focused validation for normalized `SharedIngestBatch` / region-update extraction on `cloud-engine`: `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p merged_engine phase2_view --lib`
- [x] Run focused validation for owner-shard load-plan extraction on `cloud-engine`: `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p merged_engine phase2_view --lib`
- [x] Run focused validation for the static placement/discovery/controller model: `cargo test -p replication_worker placement --lib`
- [x] Run focused validation for migration/re-registration expectations in the static placement model: `cargo test -p replication_worker placement --lib`
- [x] Run focused validation for observability metrics covering ownership lag / per-keyspace resolved lag / reconnect churn: `cargo test -p replication_worker placement --lib && CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p tests --test cloud_engine merged_engine::test_merged_engine -- --exact`
- [x] Extend runtime observability to include dedicated control-plane cardinality (`configured_changefeeds`, `registered_cdc_addrs`) and validate crate/runtime compilation paths: `cargo test -p replication_worker placement --lib && cargo test -p replication_worker test_collect_report_regions_ --lib`
- [x] Extend runtime observability to include add-keyspace bootstrap/readiness timing and result metrics: `cargo test -p replication_worker placement --lib && cargo test -p replication_worker test_handle_start_ts --lib`
- [x] Extend runtime observability to include report-loop churn and safepoint runtime cardinality: `cargo test -p replication_worker placement --lib && cargo test -p replication_worker test_collect_report_regions_ --lib`
- [x] Run focused validation for the current worker-level WAL fanout baseline: `cargo test -p replication_worker test_fetch_one_store_ --lib`
- [x] Run focused validation for runtime owner-only changefeed/register-result gating on `cloud-engine`: `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p tests --test cloud_engine merged_engine::test_merged_engine -- --exact`
- [x] Run focused validation for runtime owner-only periodic report-loop gating on `cloud-engine`: `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p tests --test cloud_engine merged_engine::test_merged_engine -- --exact`
- [x] Run focused validation for runtime owner-only `store_heartbeat` retry gating on `cloud-engine`: `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p tests --test cloud_engine merged_engine::test_merged_engine -- --exact`
- [x] Run focused validation for the bounded in-process ingest dispatch queue on `cloud-engine`: `cargo test -p replication_worker placement --lib && cargo test -p replication_worker test_collect_report_regions_ --lib && CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p tests --test cloud_engine merged_engine::test_merged_engine -- --exact`
- [x] Run focused validation for touched keyspace/region summary on queued ingest batches: `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p merged_engine phase2_view --lib && cargo test -p replication_worker test_collect_report_regions_ --lib && CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p tests --test cloud_engine merged_engine::test_merged_engine -- --exact`
- [x] Run focused validation for per-keyspace pending ingest backlog metrics: `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p merged_engine phase2_view --lib && cargo test -p replication_worker test_collect_report_regions_ --lib && CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p tests --test cloud_engine merged_engine::test_merged_engine -- --exact`
- [x] Run focused validation for owner-aware queued ingest dispatch planning and route metrics: `cargo test -p replication_worker placement --lib && cargo test -p replication_worker test_collect_report_regions_ --lib && CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p tests --test cloud_engine merged_engine::test_merged_engine -- --exact`
- [x] Run focused validation for fetch-admission blocking when queued ingest backlog contains remote-owner or unassigned keyspaces: `cargo test -p replication_worker placement --lib && cargo test -p replication_worker test_collect_report_regions_ --lib && CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p tests --test cloud_engine merged_engine::test_merged_engine -- --exact`
- [x] Run focused validation for storing per-batch owner-aware dispatch plans on the in-process ingest queue: `cargo test -p replication_worker placement --lib && cargo test -p replication_worker test_collect_blocked_ingest_queue_stats --lib && CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p tests --test cloud_engine merged_engine::test_merged_engine -- --exact`
- [x] Run focused validation for blocking local `sync_merged` when the queued head batch is non-local: `cargo test -p replication_worker placement --lib && cargo test -p replication_worker test_collect_blocked_ingest_queue_stats --lib && CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p tests --test cloud_engine merged_engine::test_merged_engine -- --exact`
- [x] Run focused validation for explicit queued dispatch state and route-aware pending metrics: `cargo test -p replication_worker placement --lib && cargo test -p replication_worker test_ingest_dispatch_state_reports_explicit_modes --lib && cargo test -p replication_worker test_accumulate_keyspace_ingest_runtime_metrics_counts_only_blocked_routes --lib && CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p tests --test cloud_engine merged_engine::test_merged_engine -- --exact`
- [x] Run focused validation for queued batch-mode snapshot and metrics: `cargo test -p replication_worker test_ingest_dispatch_mode_counts_records_modes --lib && cargo test -p replication_worker test_collect_ingest_dispatch_queue_snapshot_counts_batch_modes --lib && cargo test -p replication_worker test_collect_report_regions_ --lib && ./scripts/clippy -p replication_worker --all-targets`
- [x] Run focused validation for queued head dispatch-mode snapshot: `cargo test -p replication_worker test_collect_ingest_dispatch_queue_snapshot_counts_batch_modes --lib && cargo test -p replication_worker placement --lib && ./scripts/clippy -p replication_worker --all-targets`
- [x] Run focused validation for blocked-head remote owner-store counts: `cargo test -p replication_worker test_collect_blocked_ingest_queue_stats --lib && cargo test -p replication_worker placement --lib && ./scripts/clippy -p replication_worker --all-targets`
- [x] Run focused validation for remote-owner grouping helper reuse: `cargo test -p replication_worker test_ingest_dispatch_plan_groups_remote_owners --lib && cargo test -p replication_worker test_collect_blocked_ingest_queue_stats --lib && cargo test -p replication_worker placement --lib && ./scripts/clippy -p replication_worker --all-targets`
- [x] Clear the current `dead_code` warnings from test-only placement-controller scaffolding and unused merged-engine accessors before retrying `make clippy`
- [x] Run targeted integration validation for merged replay/recovery behavior on the `cloud-engine` base: `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p tests --test cloud_engine merged_engine::test_merged_engine -- --exact`
- [x] Add a bytes-level manifest compatibility regression and run it: `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p merged_engine test_manifest --lib`
- [x] Verify the first milestone does not change S3 layout, persisted file format, or CDC wire behavior
- [x] Verify the first milestone does not introduce any required existing-data migration path
