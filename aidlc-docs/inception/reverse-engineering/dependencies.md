# Dependencies

## Internal Dependency Graph

```mermaid
flowchart LR
    Protocol["embedded_sql protocol"] --> Session["session"]
    Session --> Plan["parser and plan"]
    Session --> Catalog["catalog snapshot"]
    Session --> Api["LocalTransactionApi"]
    Api --> Registry["TableGroupRegistry"]
    Api --> Storage["Storage scheduler"]
    Storage --> Rfstore["rfstore"]
    Rfstore --> Kvengine["kvengine"]
    Kvengine --> Dfs["DFS"]
    Sst["sst_importer and ImportSST"] --> Rfstore
    Worker["cloud_worker and native_br"] --> Kvengine
    Pd["pd_client"] --> Registry
    Pd --> Api
```

Text alternative: protocol depends on session, plans, catalog, and the erased
transaction API. The transaction API depends on the authority registry and
Storage. Storage reaches rfstore, kvengine, and DFS. Import and worker
components join at the Raft/kvengine metadata boundary. PD is a control-plane
dependency of authority and leases.

## Critical Dependency Rules

1. Embedded SQL must not own a second TiKV client or bypass
   `LocalTransactionApi` for online reads and writes.
2. Cross-fragment transactions must extend the transaction abstraction, not
   weaken the current local pin or silently reinterpret remote work as local.
3. Catalog changes and external ingest must become deterministic Raft-applied
   metadata transitions.
4. Planner cache entries must bind schema/catalog version, SQL mode, collation,
   parameter types, privilege/security context, and physical capability.
5. Online DDL depends on a durable job state machine, schema-version publish,
   owner failover, reorg checkpoints, and GC/cleanup.
6. Lightning and `IMPORT INTO` depend on stable catalog/DDL, external storage,
   file integrity, sort, range planning, idempotent ingest, checksum, and
   conflict semantics.

## External Runtime Dependencies

| Dependency | Usage | Availability/correctness concern |
| --- | --- | --- |
| PD/etcd | authority, leases, topology | quorum loss, stale authority, TLS/auth, upgrade compatibility |
| TiProxy | routing and stickiness | stale leader, transaction reroute, backend health, access logs |
| S3/DFS | durable data, restore, import, global sort | encryption, integrity, retry, cleanup, permissions |
| MySQL clients | protocol compatibility | capability negotiation, prepared types, error codes, session behavior |
| TiDB reference | differential compatibility oracle | exact reference commit and config must be pinned |
| hbx-web3 | Web3 performance/correctness driver | same binary, seed, query, projection, and parameter pools on both sides |

## Migration Dependency Order

1. Freeze compatibility contracts, key encoding, catalog versions, error
   semantics, and benchmark profiles.
2. Add a transaction coordinator that can compose current local participants
   with remote participants and preserve atomicity under failure.
3. Introduce general parser/semantic binder/logical and physical plan
   interfaces; retain local fast paths as physical alternatives.
4. Add instance plan cache after immutable plan/schema/session keys and safe
   clone/rebind rules exist.
5. Build durable online DDL job ownership and Rust reorg workers on the catalog
   and transaction foundations.
6. Add Lightning/`IMPORT INTO` planning, encoding, local/global sort,
   checkpoint, ingest, checksum, conflict, cleanup, and DFX surfaces.
7. Qualify upgrade, rollback, recovery, security, observability, and mixed
   version operation.

The Web3 benchmark profile can be implemented before general SQL parity as a
measuring instrument, but it does not satisfy or replace steps 2 through 7.
