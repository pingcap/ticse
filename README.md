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

## Table Group M1 Architecture: TiProxy Connects Directly to CSE

![Table Group M1 architecture without TiDB](scripts/table-group-m1/diagram/table-group-m1-architecture.svg)

The Table Group M1 candidate has no TiDB process. Applications keep the MySQL
protocol and connect to TiProxy, while TiProxy opens MySQL sessions directly to
the embedded SQL listener in the CSE stores. Planning, execution, transaction
admission, and storage access therefore happen in the CSE process that owns the
selected fragment leader.

The placement unit is a complete physical object rather than an independently
split row or index range:

- A non-partitioned table without an explicit multi-fragment Table Group uses
  an implicit one-fragment group. Its rows and local secondary indexes stay in
  one Region, and the durable Table Group mirror forbids that Region from
  splitting.
- For a partitioned table, each physical partition and its local indexes form
  one fragment backed by one unsplittable Region. Multiple tables can use the
  same routing value so their corresponding fragments are placed together.
- A transaction whose keys all belong to one fragment is routed once to its
  leader CSE. It reuses process-local catalog and storage caches and commits as
  an apply-complete, one-participant 1PC transaction without a TiDB-to-TiKV or
  CSE-to-CSE execution RPC.
- A transaction that genuinely spans fragments is not a local 1PC. Physical
  object co-location still reduces the number of Region participants and the
  small-RPC fan-out compared with independently split table and index ranges.

The current branch validates this contract with the pinned TPCC and Sysbench
profiles. See the [architecture details and deployment procedure](scripts/table-group-m1/README.md#table-group-m1-architecture)
and the [PNG rendering](scripts/table-group-m1/diagram/table-group-m1-architecture@2x.png).

## EPIC: Table Group M1 is 2.505x faster in matched three-store TPCC

> **EPIC OPTIMIZATION MILESTONE:** With the same 100-warehouse TPCC scale,
> 32 client threads, TiProxy entry point, three storage hosts, 60-second warm-up,
> and 120-second measurement, Table Group M1 delivered **102,742.3 tpmC**
> versus **41,011.5 tpmC** from the classic TiDB/TiKV baseline. That is
> **2.505x throughput, a 150.52% increase**, without a TiDB compute tier.

| Matched result | Topology | Throughput | New Order P99 | P99 improvement |
| --- | --- | ---: | ---: | ---: |
| Table Group M1 | 1 PD + 3 CSE + TiProxy, 9 fragments | **102,742.3 tpmC** | **16.8 ms** | **2.244x lower / 55.44% less** |
| Classic baseline | 1 PD + 3 TiKV + 3 TiDB + TiProxy | 41,011.5 tpmC | 37.7 ms | reference |

Across all five TPCC transaction types, candidate P99 was **2.763x lower by
geometric mean**; every type improved by 54.55%-73.87%.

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

### Restored single-store TPCC result

The formal direct-CSE Gate U7 run is retained as a separate single-store
ceiling result. With 100 warehouses, 16 clients, one PD, one storage process,
and one replica, CSE delivered **90,826.7 tpmC** versus the frozen
one-TiDB/one-TiKV nightly baseline at **24,949.1 tpmC**. That is **3.640x
throughput (+264.0%)**. Across the five TPCC transaction types, P99 latency was
**4.363x lower by geometric mean**, with every P99 reduced by 71.08%-83.33%.

| Metric | Nightly baseline | Direct CSE | Improvement |
| --- | ---: | ---: | ---: |
| Measurement throughput | 24,949.1 tpmC | **90,826.7 tpmC** | **3.640x / +264.0%** |
| Delivery P99 | 100.7 ms | **27.3 ms** | **3.689x lower / 72.89% less** |
| New Order P99 | 37.7 ms | **8.9 ms** | **4.236x lower / 76.39% less** |
| Order Status P99 | 25.2 ms | **4.2 ms** | **6.000x lower / 83.33% less** |
| Payment P99 | 28.3 ms | **5.8 ms** | **4.879x lower / 79.51% less** |
| Stock Level P99 | 32.5 ms | **9.4 ms** | **3.457x lower / 71.08% less** |

The baseline used a 600-second warm-up and 1,800-second measurement; the
candidate used a 60-second warm-up and 300-second measurement. It is therefore
an independently validated single-store gate against the frozen baseline, not
a duration-matched replacement for the three-store comparison above. Full
latency values and evidence identities are in the
[benchmark report](scripts/table-group-m1/README.md#restored-single-store-tpcc-result)
and [machine-readable result](scripts/table-group-m1/results/gate-u7-formal-07fa82e007-a.json).

### Distributed Sysbench result

The same three-store comparison was also run across the complete pinned
Sysbench matrix: 10 workloads, exactly 16 and 32 client threads, 300-second
warm-up, and 600-second measurement. Table Group M1 won **20 of 20** throughput
comparisons, with a **2.624x geometric-mean speedup** and a range of
**1.845x-4.021x**. The 32-table x 10-million-row prepare completed in
**2,416.324 seconds** versus **3,296.030 seconds** for the nightly
`3 TiDB + 3 TiKV` baseline, a **1.364x** speedup.

All **18 workloads with a measurable non-zero P99** also improved latency:
Table Group M1's P99 was **2.831x lower by geometric mean**, with a range of
**1.843x-4.538x lower**. The two `bulk_insert.lua` rows are excluded only
because Sysbench rounds both sides' P99 to `0.00 ms`; their TPS comparison
remains valid.

| Benchmark result | Nightly `3 TiDB + 3 TiKV` | Table Group M1 | Improvement |
| --- | ---: | ---: | ---: |
| Matched throughput comparisons | Reference across 20 runs | **Won 20 of 20** | **2.624x geometric mean**, 1.845x-4.021x range |
| Measurable P99 comparisons | Reference across 18 runs | **Lower in 18 of 18** | **2.831x lower geometric mean**, 1.843x-4.538x range |
| 32 tables x 10,000,000 rows prepare | 3,296.030 s | **2,416.324 s** | **1.364x faster / 26.69% less time** |

| Workload | Threads | Nightly TPS | M1 TPS | TPS speedup | Nightly P99 | M1 P99 | P99 improvement |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `oltp_read_write.lua` | 16 | 764.82 | **1,837.17** | **2.402x** | 28.67 ms | **11.45 ms** | **2.504x / 60.06% less** |
| `oltp_read_write.lua` | 32 | 991.84 | **3,122.42** | **3.148x** | 49.21 ms | **13.95 ms** | **3.528x / 71.65% less** |
| `oltp_read_only.lua` | 16 | 1,205.83 | **2,586.04** | **2.145x** | 18.61 ms | **8.13 ms** | **2.289x / 56.31% less** |
| `oltp_read_only.lua` | 32 | 1,704.44 | **4,456.11** | **2.614x** | 27.66 ms | **9.56 ms** | **2.893x / 65.44% less** |
| `oltp_write_only.lua` | 16 | 2,394.87 | **6,374.75** | **2.662x** | 10.84 ms | **3.30 ms** | **3.285x / 69.56% less** |
| `oltp_write_only.lua` | 32 | 3,159.93 | **10,729.15** | **3.395x** | 18.28 ms | **4.49 ms** | **4.071x / 75.44% less** |
| `oltp_point_select.lua` | 16 | 22,532.20 | **49,567.21** | **2.200x** | 0.94 ms | **0.51 ms** | **1.843x / 45.74% less** |
| `oltp_point_select.lua` | 32 | 41,533.02 | **87,687.98** | **2.111x** | 1.18 ms | **0.61 ms** | **1.934x / 48.31% less** |
| `select_random_points.lua` | 16 | 9,353.30 | **17,402.01** | **1.861x** | 3.13 ms | **1.42 ms** | **2.204x / 54.63% less** |
| `select_random_points.lua` | 32 | 13,593.55 | **27,911.71** | **2.053x** | 4.91 ms | **1.79 ms** | **2.743x / 63.54% less** |
| `select_random_ranges.lua` | 16 | 10,095.54 | **18,626.39** | **1.845x** | 2.30 ms | **1.23 ms** | **1.870x / 46.52% less** |
| `select_random_ranges.lua` | 32 | 14,670.99 | **31,403.42** | **2.141x** | 4.03 ms | **1.50 ms** | **2.687x / 62.78% less** |
| `oltp_insert.lua` | 16 | 5,909.70 | **18,201.92** | **3.080x** | 4.25 ms | **1.14 ms** | **3.728x / 73.18% less** |
| `oltp_insert.lua` | 32 | 7,943.36 | **29,688.42** | **3.738x** | 7.17 ms | **1.58 ms** | **4.538x / 77.96% less** |
| `oltp_update_index.lua` | 16 | 4,897.50 | **16,260.09** | **3.320x** | 5.09 ms | **1.39 ms** | **3.662x / 72.69% less** |
| `oltp_update_index.lua` | 32 | 6,063.39 | **24,380.85** | **4.021x** | 9.73 ms | **2.39 ms** | **4.071x / 75.44% less** |
| `oltp_update_non_index.lua` | 16 | 7,366.31 | **18,489.26** | **2.510x** | 3.02 ms | **1.18 ms** | **2.559x / 60.93% less** |
| `oltp_update_non_index.lua` | 32 | 11,848.85 | **30,316.70** | **2.559x** | 4.25 ms | **1.70 ms** | **2.500x / 60.00% less** |
| `bulk_insert.lua` | 16 | 105,491.26 | **286,596.99** | **2.717x** | 0.00 ms | 0.00 ms | n/a: both round to 0.00 ms |
| `bulk_insert.lua` | 32 | 91,371.25 | **303,624.26** | **3.323x** | 0.00 ms | 0.00 ms | n/a: both round to 0.00 ms |

Every accepted scenario ran through TiProxy with three replicas, zero fatal
workload lines, zero ignored errors, zero reconnects, three CPU profiles, and
all three stores `Up` after measurement. See the
[detailed evidence and reproduction steps](scripts/table-group-m1/README.md#measured-results)
and the
[machine-readable 20-row result](scripts/table-group-m1/results/sysbench-3store-20260803.json).

## Deploy Table Group M1

The reproducible three-store deployment uses one PD, three CSE stores, one
TiProxy, three replicas, and no TiDB. Start with the
[step-by-step deployment guide](scripts/table-group-m1/README.md#step-by-step-three-store-deployment).
It covers branch checkout and build, per-store configuration, fresh keyspace
and Table Group bootstrap, startup order, health gates, TiProxy verification,
TPCC preparation, and the exact benchmark commands.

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
