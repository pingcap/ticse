# Shared CDC Phase 2 Spec

## Goal

Build a Phase 2 shared CDC architecture that:

- keeps `rep-cdc-ks*` dedicated when needed
- avoids S3/object-storage fanout caused by many replay workers rereading the same WAL
- preserves the current per-keyspace CDC/PD isolation model
- creates a clean path from today's single shared `replication-worker` to sharded ownership

Assumption:

- `1 keyspace = 1 tenant`

## Hard Constraint

Phase 2 must not require existing data migration.

Reason:

- existing stored data is already in the field
- migration across replay checkpoints, local merged state, and CDC serving state is too risky

This is a design constraint, not a best-effort preference.

## Problem

Today's architecture mixes two different responsibilities inside one `replication-worker` and one `MergedEngine`:

- ingest responsibility:
  - fetch WAL from online stores or S3
  - maintain per-store replay progress
- serve/apply responsibility:
  - materialize keyspace shards
  - own region progress
  - serve `ChangeData` / `Tikv` RPCs
  - maintain CDC resolver state

This creates two issues:

1. one shared replay/apply pipeline becomes the multi-tenant bottleneck
2. naive worker sharding would cause large S3 fanout because bottom WAL is organized by `store_id + epoch`, not by `keyspace_id`

## Non-goals

- redesigning TiCDC protocol
- removing per-keyspace `rep-cdc-ks*` in Phase 2
- changing the bottom S3 WAL object layout in the first Phase 2 rollout
- changing the existing persisted storage format in the first coding milestone
- rewriting or migrating existing on-disk data as part of Phase 2
- solving every control-plane scale problem of many `rep-pd-ks*` / `rep-cdc-ks*` instances

## Target Architecture

```text
S3 / online store WAL
        |
        v
Shared Ingest
  - read WAL once per store
  - decode raft batches once
  - own per-store ingest progress
  - emit normalized region/keyspace updates
        |
        v
Placement / Ownership
  - keyspace -> owner state shard
  - ownership epoch / lease
        |
        +----------------------+----------------------+
        |                      |                      |
        v                      v                      v
State Shard A            State Shard B         Dedicated State Shard C
  - region progress        - region progress     - region progress
  - kv shards              - kv shards           - kv shards
  - resolver               - resolver            - resolver
  - ChangeData/Tikv        - ChangeData/Tikv     - ChangeData/Tikv
        |                      |                      |
        v                      v                      v
     rep-pd-ks*             rep-pd-ks*            rep-pd-ks*
        |                      |                      |
        v                      v                      v
     rep-cdc-ks*            rep-cdc-ks*           rep-cdc-ks*
```

## Core Design

### 1. Keep dedicated `rep-cdc-ks*`

`rep-cdc-ks*` can still be dedicated per keyspace.

That does not imply S3 fanout as long as:

- only the shared ingest layer reads bottom WAL
- `rep-cdc-ks*` continues consuming `ChangeData` from the keyspace owner shard instead of reading WAL directly

### 2. Separate ingest state from serve/apply state

Phase 2 requires a clear ownership split:

- shared ingest state:
  - per-store replay checkpoints
  - WAL decode / normalization pipeline
- owner shard state:
  - `keyspace_states`
  - `region_progresses`
  - materialized kv shards
  - resolver / downstream registration state

This split must be visible in code, not only in docs.

### 3. Keep `rep-pd-ks*` as discovery/control plane

`rep-cdc-ks*` should continue discovering its upstream through `rep-pd-ks*`.

That means:

- `rep-cdc-ks*` does not need direct knowledge of placement
- only the current owner shard heartbeats its store/regions into the keyspace's `rep-pd-ks*`
- migration is implemented by ownership transfer plus heartbeat handoff

### 4. Add ownership control

Phase 2 needs an explicit ownership source of truth:

- `keyspace_id -> owner state shard`
- ownership epoch / lease to prevent double owners

The owner shard is the only shard allowed to:

- serve `ChangeData` / `Tikv` for the keyspace
- heartbeat the keyspace topology into `rep-pd-ks*`
- advance resolver state for that keyspace

### 5. Keep replay normalization before routing

Routing should happen after WAL decode yields enough information to identify:

- store
- region
- keyspace
- normalized change batch

This avoids rereading WAL in multiple owner shards.

## Component Responsibilities

### Shared Ingest

- own store-level replay checkpoints
- fetch WAL from online stores and S3
- decode WAL once
- recover `region_id` and `keyspace_id`
- produce normalized update batches
- never serve CDC gRPC directly to `rep-cdc-ks*`

Shared-ingest runtime loop for the first Phase 2 rollout:

1. fetch per-store WAL in store order
2. decode WAL into `SharedIngestBatch`
3. classify decoded updates by `keyspace_id` / target owner shard
4. hand batches to owner-side apply queues
5. advance the per-store ingest checkpoint only after the decoded batch is
   accepted by the in-process dispatch boundary

Initial backpressure rule:

- shared ingest must stop pulling more WAL for a store when the in-process
  dispatch/apply side is beyond its bounded queue budget
- backpressure is applied by delaying the next fetch/decode loop, not by
  dropping or partially applying decoded batches
- the first rollout favors correctness and bounded memory over peak ingest
  throughput
- later cross-process sharding can refine this into separate ingest/apply queue
  metrics and budgets

Current first runtime slice on the `cloud-engine` branch:

- `ReplicationWorker` now keeps a bounded in-process ingest dispatch queue
  between `WalFetcher` and `sync_merged`
- each queued batch now also keeps an in-memory summary of touched
  `keyspace_id` / `region_id`
- queued ingest backlog is now visible per keyspace in runtime metrics
- queued ingest backlog is now also classified by owner route:
  local owner / remote owner / unassigned
- each appended queued batch now also stores its own owner-aware dispatch plan
- queued appended batches now refresh that owner-aware dispatch plan from the
  current placement snapshot before fetch/apply admission decisions
- each queued batch now also stores an explicit in-memory dispatch state:
  `Empty`, `LocalOnly`, `BlockedOnly`, or `Mixed`
- fetch admission, local apply admission, and queued backlog metrics now read
  that explicit dispatch state instead of re-deriving every decision from the
  queued plan shape on each path
- runtime now also builds a queue-level dispatch snapshot that counts queued
  batches by mode (`Empty`, `LocalOnly`, `BlockedOnly`, `Mixed`)
- pending-ingest runtime metrics now expose those batch-mode counts directly
- the same queue-level snapshot now also records the dispatch mode of the
  queued head batch, so runtime can tell whether the head is `LocalOnly`,
  `BlockedOnly`, or `Mixed`
- head-blocker metrics now also record how many distinct remote owner stores
  appear in the blocked head batch
- owner-aware dispatch plans now expose reusable remote-owner groups
  (`owner_store_id`, `owner_epoch`, keyspaces, regions), so later owner-side
  handoff does not need to reconstruct owner groupings from raw keyspace rows
- fetch advancement is now deferred when the queued ingest backlog still
  contains remote-owner or unassigned keyspaces
- the in-process dispatch queue also stops draining additional ready batches
  from `WalFetcher` while that non-local backlog remains queued
- once an appended queued batch is classified as non-local, local
  `sync_merged` stops before applying it and keeps the batch parked in the
  queue
- blocked queued-ingest accounting now counts only remote-owner / unassigned
  routes, instead of counting every keyspace in a blocked batch
- per-keyspace blocked-ingest runtime metrics now follow the same rule and no
  longer mark local-owner keyspaces as blocked when they share a mixed batch
- runtime metrics now also expose whether the queued head is blocked by remote
  owner or by unassigned keyspaces, including per-route keyspace/region counts
- the queue is intentionally small and memory-only
- it does not change WAL storage, persisted state, or CDC wire behavior
- it makes queue depth visible in runtime metrics before any cross-process
  sharding exists
- this runtime step now enforces the owner boundary at both fetch admission and
  local apply admission, but it still does not route those queued batches to an
  owner-side executor

### State Shard

- own assigned keyspaces
- maintain region progress and materialized kv shards
- expose `ChangeData` and `Tikv` services
- manage downstream registrations and resolver state
- report owned topology to `rep-pd-ks*`

### Placement Controller

- assign keyspaces to owner state shards
- track ownership epoch / lease
- coordinate migration and failover

### `rep-pd-ks*`

- remain the keyspace-scoped discovery/control plane
- expose store and region topology for the current owner shard
- provide CDC-side TSO for resolved-ts advancement

### `rep-cdc-ks*`

- remain tenant-scoped CDC consumer
- discover upstream from `rep-pd-ks*`
- open `ChangeData` streams to the current owner shard
- manage downstream sink behavior

## State Model

### Shared ingest state

- per-store progress
  - `store_id`
  - `epoch`
  - `offset`

### Owner shard state

- per-keyspace control state
- per-region progress
- per-region materialized shard data
- downstream registration and pending event state
- resolver / tracked locks

## Service Discovery

`rep-cdc-ks*` should not discover owner shards directly from placement.

Discovery flow:

1. placement assigns `keyspace -> owner shard`
2. owner shard heartbeats store/regions into `rep-pd-ks*`
3. `rep-cdc-ks*` asks `rep-pd-ks*` for topology
4. `rep-cdc-ks*` connects to the owner shard's advertised gRPC address

## Migration / Failover

Migration from shard A to shard B must follow this order:

1. placement updates the owner with a higher ownership epoch
2. shard A stops accepting new work for the keyspace
3. shard B loads keyspace state and catches up from shared ingest
4. shard B starts heartbeating topology to `rep-pd-ks*`
5. shard A stops heartbeating the keyspace
6. `rep-cdc-ks*` reconnects through normal PD discovery

Hard requirement:

- at most one owner shard may heartbeat a keyspace into `rep-pd-ks*` at a time

The intended handoff semantics are:

- prepare new owner first
- freeze old owner before discovery starts moving
- commit desired placement with a higher epoch
- activate the new owner
- refresh discovery only after the new owner is the active owner

This is why the static propagation plan on the `cloud-engine` base uses:

- `PrepareNewOwner`
- `FreezeOldOwner`
- `CommitDesiredPlacement`
- `ActivateNewOwner`
- `RefreshOwnerDiscovery`

CDC re-registration expectation:

- `Noop` / `Refresh`:
  - keep the current `rep-cdc-ks*` stream
- `Bootstrap` / `Handoff`:
  - `rep-cdc-ks*` should rediscover through `rep-pd-ks*`
  - no direct placement push is required on the TiCDC side

Owner-failure recovery expectation:

- if the current owner shard dies, the controller must assign a new owner with a
  strictly higher ownership epoch
- the recovered owner path must still preserve the same discovery-plane rule:
  - at most one owner may heartbeat the keyspace at a time
- `rep-cdc-ks*` should recover by normal PD rediscovery and stream
  re-registration, not by a special side channel

## Rollout Strategy

### Step 1

Refactor current code so ingest-state and serve-state boundaries exist in types and access paths, while keeping persisted data format unchanged and runtime behavior unchanged.

### Step 2

Introduce an internal shared-ingest component that still lives in the same
process/binary for the first rollout.

Reason:

- it avoids storage-format and wire-protocol churn
- it keeps failure and recovery behavior close to today's single-process model
- it avoids introducing a new physical component before the batch/routing
  boundaries are proven correct

### Step 3

Move replay checkpoints to shared ingest and route normalized region batches to owner shards.

### Step 4

Introduce explicit ownership/placement and enable multiple owner shards.

### Step 5

Move heavy tenants to dedicated owner shards while keeping `rep-cdc-ks*` dedicated.

## Performance Budget

### S3 fanout budget

Current shared architecture:

- target fanout at the bottom WAL/object layer is `1x`
- one shared replay path reads each store WAL once

Current code-path baseline on the `cloud-engine` base:

- each `replication-worker` creates one `WalFetcher` (`spawn_wal_fetcher(...)`)
- each `fetch_one_store(...)` request chooses one bottom-WAL path for the target
  store range:
  - direct store fetch, or
  - direct DFS fetch when the store is missing / near overwrite, or
  - one store fetch followed by one DFS fetch on `StatusCode::GONE`
- the DFS archived-WAL path performs:
  - one `list_objects(...)` in `collect_wal_chunk_metas(...)`
  - then `N` chunk-object reads via `collect_all_chunk_files(...)` or
    `collect_all_chunk_files_with_cache_dir(...)`
- today there is no code path where multiple replay workers reread the same WAL
  range in steady state, because there is still only one shared worker-level
  replay loop
- the live counters that expose this baseline are:
  - `replication_worker::REP_FETCH_STORE_WAL_COUNTER`
  - `replication_worker::REP_FETCH_STORE_WAL_BYTES`
  - `kvengine::KVENGINE_DFS_REQUEST_COUNTER_VEC`

Interpretation:

- today's bottom-WAL amplification baseline is effectively `1x` at the
  worker/replay level
- one archived epoch fetch expands into `1 list + N gets`, but that is object
  enumeration/read cost inside one replay reader, not multi-reader fanout
- this is a code-audited baseline, not a production benchmark; future live
  capacity work can still sample the metrics above in real clusters

Naive multi-worker sharding without shared ingest:

- worst-case fanout grows with the number of shards rereading the same store WAL
- this is explicitly out of budget for Phase 2

Phase 2 budget:

- bottom WAL/object reads should remain effectively `1x` per store WAL range in
  steady state
- temporary fanout above `1x` is only acceptable during exceptional recovery or
  short controller transitions, not as steady-state design
- any Phase 2 implementation that needs steady-state multi-reader WAL fanout is
  considered a regression against the target architecture

### Cross-keyspace isolation test shape

The intended isolation test for later implementation should use at least:

- one heavy keyspace continuously generating enough WAL/apply pressure to create
  lag
- at least one light keyspace that keeps emitting low-rate changes
- assertions on:
  - heavy keyspace lag may grow
  - light keyspace resolved-ts lag stays bounded
  - light keyspace register/reconnect churn does not spike with heavy-keyspace
    pressure
  - owner/discovery metrics do not show drift for unrelated keyspaces

The first runtime test does not need full production-scale throughput, but it
must demonstrate that isolation is evaluated per keyspace rather than only by
global lag metrics.

## Dedicated CDC Reality

Current dedicated control-plane growth baseline on the `cloud-engine` base:

- in kube mode, each keyspace creates:
  - one `rep-pd-ks*` StatefulSet
  - one `rep-cdc-ks*` StatefulSet
  - one headless Service for each StatefulSet
  - delete paths also assume one PVC per StatefulSet when the template uses
    persistent storage
- in provisioned mode, the worker still maintains per keyspace:
  - one `KeyspaceService`
  - one `pd_url`
  - one `cdc_addr`
  - one report loop
  - one safepoint/changefeed context
- changefeed CRUD stays scoped to the keyspace's dedicated `cdc_addr`
- worker-side runtime state that grows with this model already includes:
  - `loaded_keyspaces`
  - `configured_changefeeds`
  - `registered_cdc_addrs`
  - per-keyspace `configured_changefeeds`
- bootstrap/readiness observability now also includes:
  - `add_keyspace_inflight`
  - `add_keyspace_total{result=...}`
  - `add_keyspace_duration_seconds{stage=...,result=...}`
- control-plane churn observability now also includes:
  - `report_loop_total{type=...}`
  - runtime `report_loops`
  - safepoint runtime `keyspaces / tracked_changefeeds / sync_needed_keyspaces`

Interpretation:

- before Phase 2 introduces true shared-ingest + owner-shard runtime isolation,
  the next likely non-storage bottleneck for many dedicated tenants is control
  plane cardinality rather than S3 fanout
- the main risk buckets are:
  - K8s object/process count
  - keyspace bootstrap / readiness latency
  - per-keyspace safepoint / report-loop overhead
  - large `rep-pd-ks*` / `rep-cdc-ks*` fleet management
- this is a code-audited baseline, not a load-tested cluster limit

Current `tidb-serverless` deployment snapshot observed on 2026-03-15:

- one shared `replication-worker-0`
- five dedicated keyspace-scoped CDC stacks:
  - `ks169611`: `rep-cdc-ks169611=3/3`, `rep-pd-ks169611=1/1`
  - `ks170583`: `rep-cdc-ks170583=1/1`, `rep-pd-ks170583=1/1`
  - `ks216418`: `rep-cdc-ks216418=1/1`, `rep-pd-ks216418=1/1`
  - `ks416975`: `rep-cdc-ks416975=1/1`, `rep-pd-ks416975=1/1`
  - `ks551446`: `rep-cdc-ks551446=1/1`, `rep-pd-ks551446=1/1`
- the base shared `rep-cdc` / `rep-pd` StatefulSets are currently `0/0`

Operational reading of this snapshot:

- dedicated CDC/PD is already the deployed reality for active keyspaces
- `ks169611` is the current obvious heavy tenant because it already needs a
  larger dedicated CDC footprint
- the remaining unknown is no longer "does dedicated CDC exist", but "how far
  this control-plane pattern scales before bootstrap/churn/instance count
  becomes the next bottleneck"

Initial operational-limit judgment rule for many dedicated keyspaces:

- Healthy:
  - `add_keyspace_inflight` returns to `0` between provisioning bursts
  - `add_keyspace_total{result="error"}` stays flat
  - `report_loop_total{type="owner_skip"}` is rare compared with `tick`
  - `safepoint_runtime_state{type="sync_needed_keyspaces"}` returns near `0`
    after normal changefeed churn
- Warning:
  - `add_keyspace_inflight` stays non-zero across multiple provisioning
    intervals
  - one stage in `add_keyspace_duration_seconds` becomes the clear dominant
    contributor to total bootstrap time (`wait_cdc_ready`, `prepare_shards`, or
    `load_shards`)
  - `report_loop_total{type="owner_skip"}` or `no_progress_break` grows
    continuously for active keyspaces
  - `tracked_changefeeds` and `registered_cdc_addrs` keep rising while
    `loaded_keyspaces` is otherwise stable
  - `sync_needed_keyspaces` remains elevated for more than one safepoint sync
    interval
- Critical:
  - repeated `add_keyspace_total{result="error"}` during ordinary tenant
    onboarding
  - bootstrap inflight work accumulates while ready keyspaces do not increase
  - `report_loop_total{type="region_err"}` grows persistently
  - a material fraction of keyspaces remains in `sync_needed_keyspaces`
  - control-plane churn keeps rising even when tenant topology is stable

Interpretation rule:

- warning means the dedicated control plane is becoming the next likely
  bottleneck and should block any plan that simply keeps multiplying
  `rep-pd-ks*` / `rep-cdc-ks*`
- critical means Phase 2 should prioritize control-plane consolidation or
  stronger owner-shard sharing before adding more dedicated tenants
- these are initial operational heuristics, not hard SLOs; they are intended to
  turn the new metrics into a concrete decision aid

Decision for the current Phase 2 scope:

- multi-tenant PD/control-plane consolidation stays a later phase

Reasoning:

- the primary unsolved bottleneck in the current shared CDC design is still the
  shared replay/apply path, not the already-observed dedicated `rep-cdc/rep-pd`
  topology itself
- current `tidb-serverless` reality shows a small number of active dedicated
  keyspace stacks, with only one obviously heavy tenant (`ks169611`)
- Phase 2 should first finish:
  - shared-ingest / owner-shard runtime isolation
  - owner-handoff correctness
  - per-keyspace isolation validation
- introducing multi-tenant PD/control-plane sharing before that would add a new
  control-plane correctness surface while the main data-plane bottleneck is
  still unresolved

Entry criteria for promoting control-plane consolidation into the next phase:

- dedicated-control-plane metrics reach at least `Warning` and stay there under
  normal tenant churn
- or `Critical` is observed during ordinary onboarding / steady-state operation
- or live fleet size makes `rep-pd-ks*` / `rep-cdc-ks*` operational management
  itself the dominant pain point compared with replay/apply isolation work

Non-goal for the current phase:

- Phase 2 does not attempt to merge existing `rep-pd-ks*` / `rep-cdc-ks*` into
  a shared multi-tenant control plane

## Initial Implementation Slice

The first code slice for this spec is intentionally small:

- split current manifest/state semantics into:
  - ingest checkpoint state
  - serving keyspace state
- route store replay checkpoint reads/writes through explicit shared-ingest helpers so store-progress ownership no longer lives as ad-hoc `MergedEngine` field access
- introduce explicit owner-shard metadata/serving helpers so serving-side responsibilities are already separated into:
  - serving keyspace metadata mutation
  - serving-side region / CDC lookup
- introduce a static in-process placement/discovery snapshot so future `keyspace -> owner shard -> discovery endpoint` state is explicit before any cross-worker routing exists:
  - `KeyspacePlacement`
  - `OwnerShardDiscovery`
- keep behavior unchanged
- keep on-disk format unchanged
- keep S3/WAL layout unchanged
- avoid any migration of existing persisted data

## Current Foundation Status

Implemented so far on the `cloud-engine` base:

- persisted manifest state is now accessed through explicit ingest/serving accessors
- store replay checkpoint reads/writes now flow through explicit shared-ingest helpers:
  - `SharedIngestView`
  - `SharedIngestState`
- WAL decode now also flows through explicit shared-ingest batch/update helpers:
  - `SharedIngestRegionUpdate`
  - `SharedIngestOriginBatch`
  - `SharedIngestBatch`
- serving-side keyspace metadata and keyspace-to-region lookup now flow through explicit owner-shard helpers:
  - `OwnerShardMetadataState`
  - `OwnerShardMetadataView`
  - `OwnerShardServingView`
- per-keyspace shard selection/loading now also flows through an explicit owner-shard load plan:
  - `OwnerShardLoadPlan`
  - startup and per-keyspace load paths now select shard metas through that plan before calling `kv.load_shards(...)`
- owner-shard serving lookups are now routed through a serving-only boundary:
  - `MergedEngine::get_region_progress(...)`
  - `MergedEngine::owned_region_keyspace_id(...)`
  - `MergedEngine::owned_keyspace_regions(...)`
- `replication-worker` now carries an explicit static placement/discovery/controller model in code:
  - `KeyspaceOwnership`
  - `KeyspacePlacement`
  - `OwnerShardDiscovery`
  - `KeyspacePlacementState`
  - `OwnedKeyspaceReporting`
  - `PlacementControllerState`
  - `PlacementPropagationPlan`
  - `DiscoveryPlaneHandoffPlan`
- the static placement model already encodes:
  - owner epoch / lease
  - owner-only reporting snapshots
  - placement apply outcomes
  - controller-side propagation plans
  - the single-owner discovery-plane heartbeat invariant
- runtime `worker.rs` now uses the local placement snapshot for owner-only entry gating on:
  - changefeed creation (`handle_new_task`)
  - register-result completion (`handle_register_result`)
  - register request admission (`handle_register`)
  - applied-admin topology reporting (`handle_applied_admin`)
  - periodic `rep-pd` region report loop (`report_regions_loop`)
  - `store_heartbeat` retry path (`report_store_to_pd`)
- replication-worker observability now includes:
  - global runtime gauges for loaded keyspaces / owner-reporting keyspaces /
    ownership drift / connections / delegated regions
  - per-keyspace gauges for owned regions / delegate regions / resolved regions /
    unresolved regions
  - per-keyspace resolved-ts lag gauges
  - per-keyspace owner-epoch gauges
  - connection and deregistration churn counters
- broader placement/controller execution is still intentionally partial:
  - cross-worker ownership changes are not yet wired into runtime behavior on the `cloud-engine` branch

Still intentionally unchanged on the `cloud-engine` base:

- `MergedEngine::update_wal(...)` runtime behavior
- per-keyspace shard loading runtime behavior
- `replication-worker` owner-only heartbeat/report runtime behavior
- current single-process runtime topology
- S3/object WAL layout
- manifest/on-disk file format
- CDC wire protocol and downstream discovery flow
- existing-data migration requirements

Existing-data migration audit for the first milestone:

- no milestone change rewrites or re-encodes existing persisted state in place
- `Manifest` persistence format remains the same; current work only adds
  accessor/helper boundaries around the existing fields
- `SharedIngestBatch` / placement / owner-reporting changes are in-memory only
- `replication-worker` runtime gating changes do not add any new persisted
  migration step on startup, recovery, or steady state
- existing restart/recovery validation continues to pass on the `cloud-engine`
  base
- conclusion:
  - the first milestone does not require any existing-data migration path

Compatibility audit for the first milestone:

- S3/object layout:
  - unchanged
  - the current milestone does not modify bottom WAL object naming, listing, or
    storage paths
- persisted file format:
  - unchanged
  - `Manifest` compatibility is covered by the bytes-level regression
    `cargo test -p merged_engine test_manifest --lib`
- CDC wire behavior:
  - unchanged
  - no protobuf or service-interface changes are introduced in this milestone
  - runtime changes only tighten local owner gating around existing
    `replication-worker -> rep-pd -> rep-cdc` flows
  - current `cloud-engine` merged replay/recovery integration still passes
- conclusion:
  - the first milestone does not change S3 layout, persisted file format, or
    CDC wire behavior

Validation completed on the `cloud-engine` base:

- persisted manifest accessor split:
  - `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p merged_engine test_manifest --lib`
- helper-only shared-ingest / owner-shard boundaries:
  - `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p merged_engine phase2_view --lib`
- normalized `SharedIngestBatch` / region-update extraction on the `cloud-engine` base:
  - `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p merged_engine phase2_view --lib`
- owner-shard load-plan extraction on the `cloud-engine` base:
  - `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p merged_engine phase2_view --lib`
- static placement/discovery/controller model:
  - `cargo test -p replication_worker placement --lib`
- observability slice for ownership lag / per-keyspace resolved lag / reconnect churn:
  - `cargo test -p replication_worker placement --lib`
  - `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p tests --test cloud_engine merged_engine::test_merged_engine -- --exact`
- runtime owner-only changefeed/register-result gating on the `cloud-engine` base:
  - `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p tests --test cloud_engine merged_engine::test_merged_engine -- --exact`
- runtime owner-only register-request/admin-report gating on the `cloud-engine` base:
  - `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p tests --test cloud_engine merged_engine::test_merged_engine -- --exact`
- runtime owner-only periodic report-loop gating on the `cloud-engine` base:
  - `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p tests --test cloud_engine merged_engine::test_merged_engine -- --exact`
- runtime owner-only `store_heartbeat` retry gating on the `cloud-engine` base:
  - `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p tests --test cloud_engine merged_engine::test_merged_engine -- --exact`
- bounded in-process ingest dispatch queue on the `cloud-engine` base:
  - `cargo test -p replication_worker placement --lib`
  - `cargo test -p replication_worker test_collect_report_regions_ --lib`
  - `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p tests --test cloud_engine merged_engine::test_merged_engine -- --exact`
- touched keyspace/region summary carried with each queued ingest batch on the
  `cloud-engine` base:
  - `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p merged_engine phase2_view --lib`
  - `cargo test -p replication_worker test_collect_report_regions_ --lib`
  - `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p tests --test cloud_engine merged_engine::test_merged_engine -- --exact`
- per-keyspace pending ingest backlog metrics on the `cloud-engine` base:
  - `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p merged_engine phase2_view --lib`
  - `cargo test -p replication_worker test_collect_report_regions_ --lib`
  - `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p tests --test cloud_engine merged_engine::test_merged_engine -- --exact`
- owner-aware queued ingest dispatch plan and owner-route runtime metrics on the
  `cloud-engine` base:
  - `cargo test -p replication_worker placement --lib`
  - `cargo test -p replication_worker test_collect_report_regions_ --lib`
  - `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p tests --test cloud_engine merged_engine::test_merged_engine -- --exact`
- explicit queued ingest dispatch state on the `cloud-engine` base:
  - `cargo test -p replication_worker placement --lib`
  - `cargo test -p replication_worker test_ingest_dispatch_state_reports_explicit_modes --lib`
  - `cargo test -p replication_worker test_accumulate_keyspace_ingest_runtime_metrics_counts_only_blocked_routes --lib`
  - `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p tests --test cloud_engine merged_engine::test_merged_engine -- --exact`
- queued ingest batch-mode snapshot on the `cloud-engine` base:
  - `cargo test -p replication_worker test_ingest_dispatch_mode_counts_records_modes --lib`
  - `cargo test -p replication_worker test_collect_ingest_dispatch_queue_snapshot_counts_batch_modes --lib`
  - `cargo test -p replication_worker test_collect_report_regions_ --lib`
  - `./scripts/clippy -p replication_worker --all-targets`
- queued head dispatch-mode snapshot on the `cloud-engine` base:
  - `cargo test -p replication_worker test_collect_ingest_dispatch_queue_snapshot_counts_batch_modes --lib`
  - `cargo test -p replication_worker placement --lib`
  - `./scripts/clippy -p replication_worker --all-targets`
- head blocked-owner store-count metrics on the `cloud-engine` base:
  - `cargo test -p replication_worker test_collect_blocked_ingest_queue_stats --lib`
  - `cargo test -p replication_worker placement --lib`
  - `./scripts/clippy -p replication_worker --all-targets`
- remote-owner grouping helper on the `cloud-engine` base:
  - `cargo test -p replication_worker test_ingest_dispatch_plan_groups_remote_owners --lib`
  - `cargo test -p replication_worker test_collect_blocked_ingest_queue_stats --lib`
  - `cargo test -p replication_worker placement --lib`
  - `./scripts/clippy -p replication_worker --all-targets`
- existing merged replay/recovery behavior:
  - `CMAKE_POLICY_VERSION_MINIMUM=3.5 cargo test -p tests --test cloud_engine merged_engine::test_merged_engine -- --exact`
- the persisted `MANIFEST` layout now also has a bytes-level compatibility regression:
  - version / checksum header layout
  - keyspace-state entry layout
  - store-progress entry layout
  - uncommitted-entry payload decode
  - synced-target-ts payload

Not yet implemented on the `cloud-engine` base:

- `SharedIngestBatch` / normalized region-update batch routing
- full runtime owner-only heartbeat / register-request / handoff guards
- multi-worker handoff execution

## Data Safety Constraints

Existing stored data must remain valid without migration in the initial Phase 2 work.

Stronger rule:

- existing stored data must remain valid without migration throughout the planned Phase 2 architecture
- if a future extension ever needs a format evolution, it must be introduced as backward-compatible coexistence rather than as a required migration step

The first implementation slice must not change:

- S3 WAL object layout
- WAL replay source format
- `MergedEngine` persisted file format
- existing `replication-worker` / `rep-cdc` wire protocol

This implies:

- first changes must be in-memory refactors, naming cleanup, and accessor/interface restructuring
- any future persisted-format change must be introduced explicitly with versioning and compatibility rules
- any future persisted-format evolution must not make existing data migration a rollout prerequisite
- no silent format drift is acceptable once existing data is in the field
