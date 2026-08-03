# Business Overview

## Business Context

Table Group M1 is an experimental evolution of Cloud Storage Engine (CSE) that
moves a bounded MySQL protocol, SQL planning, and OLTP execution path into the
storage process. Its product objective is to keep a table or partition and its
local secondary indexes in one unsplittable Region, route a transaction to the
leader of the selected fragment, and eliminate TiDB-to-TiKV execution RPCs for
work that is physically local.

```mermaid
flowchart LR
    App["MySQL application or benchmark"] --> Proxy["TiProxy or direct CSE connection"]
    Proxy --> Sql["CSE embedded SQL"]
    Sql --> Txn["Pinned local transaction runtime"]
    Txn --> Raft["rfstore and Raft"]
    Raft --> Engine["kvengine shard"]
    Engine --> Dfs["Local cache and durable DFS"]
    Pd["PD authority and timestamp service"] --> Proxy
    Pd --> Txn
    Worker["CSE worker services"] --> Engine
```

Text alternative: applications enter through TiProxy or CSE, embedded SQL
uses a pinned transaction capability, writes are replicated through Raft, and
kvengine persists shard files to DFS. PD supplies placement authority and
leases; worker services perform heavy background work.

## Business Transactions

| Transaction | Current implementation | Product-readiness status |
| --- | --- | --- |
| Table Group creation and membership change | `cse-ctl`, PD authority records, durable Region mirror, PREPARED/READY transition | Implemented for the M1 authority model; upgrade and rollback gates remain |
| Local SQL read/write | MySQL protocol, fixed parser/planner, immutable fragment pin, local get/scan/mutation | Implemented only for fixture, TPCC, and Sysbench shapes |
| Local commit | Apply-complete, one-participant 1PC | Implemented and fail-closed on fallback |
| Cross-fragment transaction | Not present | Required; must coordinate multiple Region leaders and preserve TiDB transaction semantics |
| Catalog DDL | Bounded database/table bundle operations with operation-token idempotency | Not a general online DDL job system |
| Physical SST import | Existing ImportSST service and `IngestFiles` ChangeSet | Storage primitive exists; Lightning and `IMPORT INTO` compatibility do not |
| Backup and restore | Native BR, restore-shard ChangeSets, schema restoration | Existing CSE capability; Table Group compatibility needs explicit gates |
| TPCC and Sysbench validation | Checked-in harnesses and three-store evidence | Milestone evidence, not general SQL qualification |
| Web3 secondary-index lookup | `hbx-web3` provides deterministic MySQL queries | Candidate parser/schema/import profile and matched benchmark are not implemented yet |

## Business Dictionary

| Term | Meaning in this project |
| --- | --- |
| Table Group | A logical placement authority containing one or more physical fragments |
| Fragment | One contiguous key range backed by one Region and one kvengine Shard |
| Local transaction | A transaction pinned to one local READY fragment leader; Raft replication is still required |
| Local cache | Process-local catalog and kvengine block/value/index caches, not a consistency authority |
| Catalog fragment | Fragment zero, the only fragment allowed to own catalog records and catalog transitions |
| Strict 1PC | A commit accepted only when the storage result proves one participant and no 2PC fallback |
| Baseline | Classic TiDB/TiKV topology with the same dataset, query stream, client entry, concurrency, and replication policy |
| Candidate | TiProxy-to-CSE topology with no TiDB process |
| Order-of-magnitude gate | Provisionally interpreted as at least 10x until requirements approval fixes the exact threshold |

## Component-Level Business Descriptions

### Embedded SQL

- Accepts MySQL text and prepared-statement commands.
- Parses and binds only the explicitly implemented SQL families.
- Maintains connection-local prepared templates and transaction state.

### Table Group Authority

- Maps routing values to immutable fragment records.
- Prevents protected Region split and merge.
- Quarantines inconsistent Region, Shard, or metadata observations.

### Local Transaction Runtime

- Allocates timestamps from prefetched PD leases.
- Pins Region, leader, store, Shard, range, and authority generation.
- Executes local reads and mutations and requires apply-complete strict 1PC.

### kvengine and Workers

- Apply committed writes and deterministic ChangeSets to Shards.
- Manage flush, compaction, derived indexes, restore, and external SST ingest.

### Benchmark Tooling

- TPCC and Sysbench harnesses retain current milestone evidence.
- `hbx-web3` supplies deterministic random wallet/token parameter streams,
  production-shaped `SELECT *`, `LIMIT 100`, latency/QPS reporting, and ordered
  row comparison.
