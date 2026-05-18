# Cloud Storage Engine

Cloud Storage Engine (CSE) is the storage engine behind the cloud-native,
shared-storage architecture of TiDB X. It keeps the transactional model
and Raft-based replication semantics, while moving the persistent copy of
data to object storage and offloading heavy background work to elastic
worker services.

At a high level, CSE combines:

- a **Raft-based transactional storage layer** for OLTP correctness and availability
- a **shared object storage layer** as the durable source of truth
- an **LSM-forest data engine** with one independent LSM tree per Region/shard
- **separate worker services** for heavy tasks such as compaction, data loading,
  schema management, and remote coprocessor execution
- optional capabilities such as **infrequent-access (IA) tiering**, **CMEK**,
  **native backup/restore**, **columnar files**, **vector indexes**, and
  **full-text search**

This repository contains the storage engine, the Raft integration layer, the
server runtime, worker services, operational tools, tests, and design notes
for that architecture.

> For the product-level overview of the managed architecture, see
> [TiDB X Architecture](https://docs.pingcap.com/tidbcloud/tidb-x-architecture/).

## Why CSE exists

Classic shared-nothing storage can deliver strong consistency and horizontal
scalability, but it couples online serving traffic with local compaction,
rebalancing, file migration, and other maintenance work. CSE evolves that model
for cloud environments by making object storage the durable backbone and
separating lightweight online execution from heavier background workflows.

In practice, that means CSE is designed to improve:

- **elastic scaling**: new nodes can attach to shared storage instead of waiting
  for large physical data migration
- **workload isolation**: heavy background work can run outside the hot OLTP
  request path
- **predictable performance**: foreground traffic is less exposed to compaction,
  data loading, and maintenance interference
- **cost control**: local SSD is used as cache and working storage instead of
  holding the only persistent copy of all data

## Architecture at a glance

At a high level, CSE combines:

- a **Raft-based transactional storage layer** for correctness and availability
- a **shared object storage layer** as the durable data backbone
- a **per-shard LSM-forest engine** for row-store data and file lifecycle
- **separate worker services** for heavier workflows such as compaction,
  load-data, schema work, remote coprocessor execution, and selected backup or
  encryption tasks

For the architecture overview, see [`doc/architecture/overview.md`](doc/architecture/overview.md).

## Main components

### `cloud_server`
The server runtime that starts the process, exposes gRPC and HTTP endpoints,
and wires networking, Raft, storage, and background services together.

### `rfstore`
The Raft integration layer. It owns Raft groups, proposals, apply, peer state,
heartbeats, split/merge orchestration, and replicated metadata changes.

### `kvengine`
The data engine. It stores row-based data in per-shard LSM trees, manages local
files and DFS/object-storage interaction, and implements advanced storage
features such as IA, columnar files, vector indexes, FTS, blob storage, and
transaction-file handling.

### `rfengine`
The Raft-log engine. It persists Raft logs and metadata, supports backup/restore
integration, and is optimized for the multi-Raft write path used by CSE.

### `cloud_worker`
The worker runtime for heavy background tasks, including load-data flows,
remote coprocessor execution, schema synchronization, encryption helpers, and
backup-related jobs.

### `cse-ctl`
Operational CLI for storage, encryption, backup, recovery, IA, and inspection
workflows.

## What you can find in this repository

- `cmd/tikv-server`: server binary entry point
- `cmd/tikv-worker`: worker binary entry point
- `cmd/cse-ctl`: operator CLI
- `components/cloud_server`: process/runtime wiring
- `components/rfstore`: Raft layer
- `components/kvengine`: storage engine
- `components/rfengine`: Raft log engine
- `components/cloud_worker`: background workers
- `doc/architecture/overview.md`: high-level architecture overview
- `doc/features`: feature-oriented design and code-path notes
- `tests/`: integration, failpoint, random, and workload tests

## Read this first

If you want a user-facing introduction to the architecture, start here:

- [`doc/architecture/overview.md`](doc/architecture/overview.md)

Useful feature docs for deeper reading:

- [`doc/deploy.md`](doc/deploy.md)
- [`doc/features/txn_file.md`](doc/features/txn_file.md)
- [`doc/features/remote_coprocessor.md`](doc/features/remote_coprocessor.md)
- [`doc/features/schema_manager.md`](doc/features/schema_manager.md)
- [`doc/features/rfengine_design.md`](doc/features/rfengine_design.md)
- [`doc/features/keyspace_level_cpu_throttle.md`](doc/features/keyspace_level_cpu_throttle.md)
- [`doc/features/blob_store.md`](doc/features/blob_store.md)

And for a deeper internal component view:

- `components/cloud_server/MAINTAINER_GUIDE.md`
- `components/rfstore/MAINTAINER_GUIDE.md`
- `components/kvengine/MAINTAINER_GUIDE.md`
- `components/rfengine/MAINTAINER_GUIDE.md`
- `components/cloud_worker/MAINTAINER_GUIDE.md`

## Notes

This repository is large and multi-component. In practice, most development and
review work is feature- or component-oriented rather than “read everything from
top to bottom”. The architecture and feature docs above are intended to provide
the shortest path to a useful mental model.

## Licensing

- The original top-level license text is now preserved in [`THIRD-PARTY-LICENSE`](THIRD-PARTY-LICENSE).
- The current commercial notice is available in [`COMMERCIAL-LICENSE`](COMMERCIAL-LICENSE).

## Preserved Upstream Project Documents

Original upstream community documents that are no longer directly applicable to this repository root have been moved to:

- [`doc/Original-Project`](doc/Original-Project)
