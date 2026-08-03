# Cloud Storage Engine

Cloud Storage Engine (CSE) is the storage engine behind the cloud-native,
shared-storage architecture of TiDB X. It keeps the transactional model
and Raft-based replication semantics, while moving the persistent copy of
data to object storage and offloading heavy background work to elastic
worker services.

Its major building blocks are a Raft-based transactional storage layer, a
shared object-storage-backed persistence model, a per-shard LSM-forest data
engine, and worker services for heavier background tasks.

This repository contains the storage engine, the Raft integration layer, the
server runtime, worker services, operational tools, tests, and design notes
for that architecture.

## EPIC: Table Group M1 is 2.505x faster in matched three-store TPCC

> **EPIC OPTIMIZATION MILESTONE:** With the same 100-warehouse TPCC scale,
> 32 client threads, TiProxy entry point, three storage hosts, 60-second warm-up,
> and 120-second measurement, Table Group M1 delivered **102,742.3 tpmC**
> versus **41,011.5 tpmC** from the classic TiDB/TiKV baseline. That is
> **2.505x throughput, a 150.52% increase**, without a TiDB compute tier.

| Matched result | Topology | Throughput | New Order P99 |
| --- | --- | ---: | ---: |
| Table Group M1 | 1 PD + 3 CSE + TiProxy, 9 fragments | **102,742.3 tpmC** | **16.8 ms** |
| Classic baseline | 1 PD + 3 TiKV + 3 TiDB + TiProxy | 41,011.5 tpmC | 37.7 ms |

Both sides used 32/32 workers and the same go-tpc binary. Both pre-run and
post-run standard checks passed 1,100/1,100 cases, with zero workload errors
and no missing, down, or pending peers. The candidate kept each Table Group
fragment complete and routed transactions through TiProxy to a CSE store,
where the embedded SQL and local-transaction paths execute without TiDB.

This is a controlled short comparison rather than the final long-duration
qualification run. A supplemental 16-thread run on the same 100-warehouse,
three-CSE topology delivered **61,118.6 tpmC** with 15.2 ms New Order P99; it is
reported independently and is not mixed into the 32-thread ratio.

See the [benchmark procedure](scripts/table-group-m1/README.md), the
[matched 32-thread result](scripts/table-group-m1/results/tpcc-3store-32threads-20260801.json),
and the [supplemental 16-thread result](scripts/table-group-m1/results/tpcc-3store-16threads-20260801.json)
for the exact profiles, source and binary identities, latency results,
ownership evidence, and reproduction commands.

### Distributed Sysbench result

The same three-store comparison was also run across the complete pinned
Sysbench matrix: 10 workloads, exactly 16 and 32 client threads, 300-second
warm-up, and 600-second measurement. Table Group M1 won **20 of 20** throughput
comparisons, with a **2.624x geometric-mean speedup** and a range of
**1.845x-4.021x**. The 32-table x 10-million-row prepare completed in
**2,416.324 seconds** versus **3,296.030 seconds** for the nightly
`3 TiDB + 3 TiKV` baseline, a **1.364x** speedup.

Every accepted scenario ran through TiProxy with three replicas, zero fatal
workload lines, zero ignored errors, zero reconnects, three CPU profiles, and
all three stores `Up` after measurement. See the
[full Sysbench table and reproduction steps](scripts/table-group-m1/README.md#measured-results)
and the
[machine-readable 20-row result](scripts/table-group-m1/results/sysbench-3store-20260803.json).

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
Main server runtime and service wiring.

### `rfstore`
Raft integration layer and replicated metadata control plane.

### `kvengine`
Per-shard storage engine and file lifecycle manager.

### `rfengine`
Raft-log durability engine.

### `cloud_worker`
Worker runtime for heavier background workflows.

### `cse-ctl`
Operational CLI.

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

## Licensing

- The original top-level license text is now preserved in [`THIRD-PARTY-LICENSE`](THIRD-PARTY-LICENSE).
- The current commercial notice is available in [`COMMERCIAL-LICENSE`](COMMERCIAL-LICENSE).

## Preserved Upstream Project Documents

Original upstream community documents that are no longer directly applicable to this repository root have been moved to:

- [`doc/Original-Project`](doc/Original-Project)
