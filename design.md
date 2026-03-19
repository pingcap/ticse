# Multi-Instance Replication Worker With TiKV Tier Isolation

## Background (Current Architecture)

`replication_worker` provides a CDC-compatible stream by replaying upstream
rfengine WAL into a local `merged_engine` (synthetic rfengine+kvengine). TiCDC
connects to `replication_worker`, not to upstream TiKV stores.

Key facts from current code:

- `cloud_worker` can optionally start `replication_worker` as an in-process
  subsystem thread.
  - Bootstrapping location: [components/cloud_worker/src/lib.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/cdc-deploy-with-tier/components/cloud_worker/src/lib.rs)
    (look for `if config.replication_worker.enabled { ReplicationWorker::new(...) }`).
- Upstream store discovery for WAL replication is currently PD-driven and only
  supports address keyword filtering.
  - `WalTargetFetcher::fetch_from_rfengine`: [components/replication_worker/src/wal.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/cdc-deploy-with-tier/components/replication_worker/src/wal.rs)
    (uses `get_all_stores_except_tiflash_async` then `filter_stores` based on
    `skip_store_addr_keywords` and `include_only_store_addr_keywords`).
  - Backup-based target selection also filters stores via `SkippedStores`,
    which is currently keyword-based only:
    [components/replication_worker/src/wal.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/cdc-deploy-with-tier/components/replication_worker/src/wal.rs).
- `merged_engine` infers commit by seeing the same log index from multiple
  upstream stores, with a fixed quorum constant:
  - `const QUORUM_SIZE: u8 = 2;` (assumes max-replicas=3):
    [components/merged_engine/src/lib.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/cdc-deploy-with-tier/components/merged_engine/src/lib.rs).

There is already precedent for tier-based store selection in this repository:

- `schema_manager` can filter TiKV stores by the PD store label
  `serverless.tidbcloud.com/tier`:
  [components/cloud_worker/src/schema_manager.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/cdc-deploy-with-tier/components/cloud_worker/src/schema_manager.rs)
  (see `TIKV_STORE_LABEL_TIER_KEY` and `SchemaManager::get_tikv_stores`).

## Problem Statement

Production clusters may run TiKV stores in multiple "tiers" (for example,
`standard`, `premium`), where the tier is expressed as a PD store label such as:

```json
{ "key": "serverless.tidbcloud.com/tier", "value": "standard" }
```

The current `replication_worker` treats all upstream stores as one pool. This
creates operational and performance issues:

- No isolation: heavy CDC activity from one tier can impact WAL fetching and
  merged-engine progress for other tiers.
- Limited horizontal scaling: a single worker’s WAL target discovery and fetch
  fan-out grows with total store count.
- Higher blast radius: misbehaving stores/paths can degrade CDC for unrelated
  tenants if they share the worker.

The goal is to run multiple replication-worker instances concurrently, and
partition upstream stores per instance using the PD store tier label.

## Goals

- Run multiple `cloud_worker` instances with `replication_worker` enabled.
- Each replication-worker instance replicates WAL from only a configured subset
  of upstream stores (selected by tier).
- Configuration is deterministic, easy to operate in both:
  - Provisioned environments (explicit index via config).
  - Kubernetes (index derived from StatefulSet ordinal).
- Minimize abstractions and keep changes localized to store discovery/filtering
  and configuration wiring.
- Preserve existing behavior when the new topology config is not provided.

## Non-Goals

- Automatic keyspace-to-tier routing (control plane routing is out of scope for
  the worker itself, but recommended deployment patterns are described).
- Dynamic rebalancing of keyspaces across workers.
- Active-active HA for a single keyspace (two workers serving the same keyspace
  concurrently) unless explicitly designed via a leader/lease mechanism.

## Proposed Solution

### 1. Add Tier-Based Store Partitioning To Replication Worker

Extend store filtering in `replication_worker` to support tier-based store
selection, in addition to existing address keyword filters.

Tier is read from the PD store label key `serverless.tidbcloud.com/tier`. The
key is treated as a constant (not configured per topology entry) to reduce
config verbosity and avoid typo risk.

Core idea:

- A replication-worker instance computes a **store selector** at startup.
- All WAL target construction paths only consider stores matching that selector:
  - rfengine live progress path (`fetch_from_rfengine`).
  - backup-derived path (`fetch_from_backup`), by filtering backup meta stores
    to the same selected store set.

#### Store Selector Semantics

Define a selector as:

- `tiers`: list of tier names (strings), for example `["standard", "hot"]`.
  - A store matches iff it has a store label whose key equals
    `serverless.tidbcloud.com/tier` and whose value equals (case-insensitive)
    any entry in `tiers`.
  - When `tiers` is configured, stores without the tier label are excluded.
- Existing keyword filters remain supported:
  - Apply selector first, then apply `include_only_store_addr_keywords` /
    `skip_store_addr_keywords` within the selected set.
  - The topology selector is always enforced (keywords cannot "escape" the
    tier assignment).

This keeps the system predictable and avoids accidental cross-tier mixing.

#### Code Touch Points

- Extend `ReplicationWorkerConfig` with a topology config and instance index
  selection (details in the next section):
  [components/replication_worker/src/lib.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/cdc-deploy-with-tier/components/replication_worker/src/lib.rs).
- Apply the computed store selector inside:
  - `WalTargetFetcher::fetch_from_rfengine`:
    [components/replication_worker/src/wal.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/cdc-deploy-with-tier/components/replication_worker/src/wal.rs)
  - `WalTargetFetcher::fetch_from_backup` (filter `backup_meta.get_stores()` and
    `tolerated_err_stores` based on selected store IDs, not just keyword skip).
  - Refresh helpers (`SkippedStores`) should be generalized to a cached
    `SelectedStores` (or `StoreSetCache`) that can be used both by live and
    backup paths to compute selected store IDs.

### 2. Define A Shared Topology Config For All Worker Instances

Add a `replication-worker.topology` list to config:

- Each entry maps a replication-worker index to a list of tiers.
- Each worker instance determines its own index and picks the matching entry.

This matches the operational requirement that all replicas share one config
file/ConfigMap, but still apply distinct store selectors per instance.

#### Recommended Config Schema (TOML)

The following is a suggested shape; exact field names should follow the
existing `kebab-case` serde convention.

```toml
[replication-worker]
enabled = true
grpc-addr = "0.0.0.0:8301"
advertise-addr = ""  # optional; see “Instance Identity” below

# Provisioned environments:
instance-index = 0

# Kubernetes environments:
# If instance-index is unset/negative, derive from HOSTNAME ordinal (see below).

# Shared topology used by all instances.
[[replication-worker.topology]]
index = 0
tiers = ["standard", "hot"]

[[replication-worker.topology]]
index = 1
tiers = ["premium"]
```

Notes:

- `tiers` is an OR list; stores with tier label value in the list are selected.
- The tier label key is fixed (`serverless.tidbcloud.com/tier`) and is not
  repeated in each topology entry.
- Keeping `topology` empty preserves the current behavior: no tier-based
  selection and only the existing keyword filters apply.

#### Validation Rules

At startup (before starting WAL fetch):

- If `topology` is empty:
  - Keep current behavior (no partitioning).
- If `topology` is non-empty:
  - The current instance index must exist in exactly one topology entry.
  - If missing or duplicated: fail fast (do not start replication_worker).
  - Log the selected entry and the matched store list (by store ID and address).

### 3. Instance Identity: Index Derivation (Provisioned + Kubernetes)

Each replication-worker instance needs a stable index to select its topology
entry.

#### Per-Instance `advertise_addr` (Required For Correctness)

`replication_worker` registers itself as a single TiKV-like "store" in each
keyspace replication PD (rep-pd) during bootstrap:

- `bootstrap(pd_client, store_id, advertise_addr)`:
  [components/replication_worker/src/lib.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/cdc-deploy-with-tier/components/replication_worker/src/lib.rs)

TiCDC (rep-cdc) discovers the store address via rep-pd and connects to that
address for gRPC `ChangeData`/`Tikv` services. Therefore:

- `replication-worker.advertise-addr` must uniquely and stably route to the
  intended replication-worker instance.
- Using a load-balanced Service that points to multiple replication-worker pods
  is unsafe unless all pods behind that Service serve the exact same keyspaces
  (which is not the target design here).

Recommended Kubernetes approach:

- Set `advertise-addr` to a per-pod address (for example Pod IP or StatefulSet
  pod DNS name) and use a consistent gRPC port.
- If environment overrides are supported, inject `POD_IP` via the downward API
  and set `REPLICATION_WORKER_ADVERTISE_ADDR="$POD_IP:<port>"`.

This requirement is independent from tier/store partitioning, but becomes
critical once multiple instances exist.

#### Provisioned Environment

- Configure `replication-worker.instance-index` explicitly per instance.

#### Kubernetes

- Derive index from the StatefulSet ordinal, typically encoded in the pod name.
- Use `HOSTNAME` (already referenced elsewhere in this repo, for example in
  Prometheus push labeling):
  [components/cloud_worker/src/lib.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/cdc-deploy-with-tier/components/cloud_worker/src/lib.rs)
  (see `run_prometheus_push`).

Algorithm:

1. If `replication-worker.instance-index` is configured: use it.
2. Else, if env `REPLICATION_WORKER_INDEX` is set: use it (optional override).
3. Else, parse `HOSTNAME` as `.*-(\d+)$` and use that as ordinal.
4. If parsing fails: fail fast with a clear error.

This avoids relying on Helm templates for per-pod config while still being
deterministic.

#### (Recommended) Per-Instance `merged_store_id`

While not strictly required when keyspaces are perfectly partitioned, using a
unique merged store ID per worker instance improves observability and reduces
the chance of accidental cross-instance collisions:

- `merged_engine` tags and many replication-worker logs/metrics include
  `merged_store_id`.
- `ServiceSafepointManager` derives its GC service ID from `merged_store_id`
  (for example `rep-worker-<merged_store_id>`):
  [components/replication_worker/src/safepoint.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/cdc-deploy-with-tier/components/replication_worker/src/safepoint.rs)

Recommended approach:

- Introduce a config option `replication-worker.merged-store-id-base` and
  compute `merged_engine.merged_store_id = merged-store-id-base + instance-index`.
- Default behavior (no base configured) keeps current `merged_store_id`
  semantics for single-instance deployments.

#### Important: Ensure Env Overrides Are Actually Applied

`ReplicationWorkerConfig::override_from_env()` exists today but is not invoked
by the production startup path (`tikv-worker` only calls
`config.dfs.override_from_env()` and `config.security.override_from_env()`):

- Config load path: [cmd/tikv-worker/src/main.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/cdc-deploy-with-tier/cmd/tikv-worker/src/main.rs)
- `override_from_env` method: [components/replication_worker/src/lib.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/cdc-deploy-with-tier/components/replication_worker/src/lib.rs)

If the final design relies on env overrides (for index, advertise-addr template,
etc.), the startup path must call it (either in `cmd/tikv-worker` after config
load, or inside `ReplicationWorker::new` before using the config).

### 4. Deployment and Routing Model

Multiple replication-worker instances implies multiple `/cdc/*` endpoints.

#### Recommended High-Level Topology

```
              +----------------------+
              |   Upstream PD (PD)   |
              |  stores + labels     |
              +----------+-----------+
                         |
                         | get_all_stores + labels
                         v
  +-----------------------------------------------+
  |           tikv-worker (cloud_worker)          |
  |  instance i                                  |
  |  - replication_worker enabled                |
  |  - store selector from topology[i]           |
  |  - fetch WAL only from selected stores       |
  +---------------------+-------------------------+
                        |
                        | /cdc/* (HTTP)
                        v
          Control plane routes requests by tier/index
```

Key operational requirement:

- A given keyspace’s CDC lifecycle (`/cdc/keyspace`, create changefeeds, etc.)
  must be routed consistently to exactly one replication-worker instance.
  - If two workers serve the same keyspace, they will compete on safepoints and
    keyspace state, and can produce inconsistent CDC behavior.

This design intentionally keeps routing in the control plane / service layer to
avoid coupling replication_worker to keyspace placement rule logic.

#### Kubernetes Routing Options

Option A (recommended for simplicity): route directly to per-pod DNS names.

- Run `tikv-worker` as a StatefulSet with a headless service.
- Each pod has stable DNS:
  - `<stsname>-<ordinal>.<headless-svc>.<ns>.svc:PORT`
- The control plane chooses ordinal based on topology config and forwards `/cdc`
  requests to that specific pod.

Option B: one Service per tier/index (requires distinct pod labels per ordinal).

- Label pods with their computed index or tier (for example, via a mutating
  webhook or a Pod Index label feature).
- Create a Service selecting only the pods for that tier/index.

Option A requires no Kubernetes-side labeling changes and is straightforward.

### 5. Safety Constraints (Correctness With `merged_engine`)

Because `merged_engine` commit inference uses a fixed `QUORUM_SIZE = 2`, each
replicated region must have WAL observed from at least two upstream peers to
advance `commit_index`. Therefore:

- Store partitioning must be consistent with PD placement such that regions of
  keyspaces assigned to a worker have their peers placed entirely within that
  worker’s selected store set (or at least two peers within it).
- A tier label is suitable only if the cluster’s placement rules keep Raft peer
  groups inside a tier.

Recommended runtime checks:

- If the selected store set size is `< 2`, refuse to start WAL replication and
  surface an explicit error. This avoids silent “never advances” behavior.
- On startup, log selected store count and addresses; emit a metric to make
  misconfiguration visible.

### 6. Observability

Add logging and metrics to make the partitioning transparent:

- On replication_worker startup:
  - instance index
  - selected topology tiers
  - matched stores (id, address, status_address)
  - unmatched store count (optional)
- Metrics:
  - `replication_worker_selected_stores` gauge
  - `replication_worker_store_selector_mismatch_total` counter (optional)

Keep metrics cardinality low; do not label metrics with raw tier strings unless
it is a controlled, small set.

### 7. Backward Compatibility and Migration

Backward compatible behavior is critical:

- If `topology` is not configured:
  - behavior is unchanged (current address keyword filtering continues).
- To migrate to tier-based partitioning:
  1. Add `topology` to config and roll out config to all workers.
  2. Deploy `tikv-worker` as StatefulSet with replicas = number of topology
     entries.
  3. Ensure each pod can determine its index (explicit or ordinal).
  4. Update control plane routing so `/cdc/*` requests for a keyspace go to the
     correct worker instance.
  5. Add keyspaces/changefeeds to the correct worker endpoints.

### 8. Testing Strategy

Targeted tests are preferred (do not run the whole workspace).

Unit tests:

- Extend store filtering tests in:
  [components/replication_worker/src/wal.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/cdc-deploy-with-tier/components/replication_worker/src/wal.rs)
  to cover:
  - tier matching (case-insensitive)
  - OR semantics across multiple tiers
  - exclusion of stores without the tier label when tiers are configured
  - interaction with include-only / skip keyword filters

Integration / failpoint tests (optional but valuable):

- Add a minimal test that sets up a fake PD store list with tier labels and
  verifies `WalTargetFetcher` only requests `track_wal_progress` from matching
  stores (can be done by mocking `send_request_to_store` or by using the test
  PD mocker if available).

### 9. Open Questions

- Keyspace routing source of truth:
  - If the control plane can supply the keyspace tier(s), consider extending
    `/cdc/keyspace` request body to include `tiers`
    and have replication_worker validate it matches its own assignment. This
    is a simple guardrail against misrouting without requiring the worker to
    parse PD placement rules.
- Future-proofing quorum:
  - `merged_engine` currently hardcodes `QUORUM_SIZE=2`. If clusters with
    `max-replicas != 3` must be supported, commit inference and store
    partitioning constraints will need redesign.
