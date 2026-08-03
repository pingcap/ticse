# Technology Stack

## Languages

| Language | Version/source | Usage |
| --- | --- | --- |
| Rust | nightly-2026-01-30, edition 2018 | CSE server, storage, SQL, control, workers, and tests |
| Go | TiDB `release-8.5` and hbx-web3 module toolchains | migration reference and Web3 benchmark |
| Python | system runtime | Table Group deployment/evidence harness |
| Lua | pinned Sysbench workload scripts | OLTP benchmark definitions |
| Shell | host tooling | build, deployment, and operational wrappers |

## Core Frameworks and Libraries

| Technology | Purpose |
| --- | --- |
| Cargo workspace and Make | build, format, clippy, test, release |
| Tokio, futures, YATP | asynchronous networking and task execution |
| opensrv-mysql | MySQL wire protocol |
| sqlparser-rs | current CSE SQL parsing frontend |
| TiDB query crates | datum, expression, aggregation, and executor primitives |
| Raft/rfstore | consensus, replication, and state-machine apply |
| kvengine | Shard-scoped row store, derived indexes, and file lifecycle |
| RocksDB/raft-engine compatibility crates | legacy and support engine integration |
| Prometheus | metrics |
| pprof and jemalloc profiling | CPU and memory profiling |
| serde/protobuf | metadata and protocol encoding |

## Infrastructure

| Service | Purpose |
| --- | --- |
| PD | Region/store metadata, Table Group authority, timestamps, object IDs |
| TiProxy | MySQL connection routing directly to CSE |
| S3/builtin DFS | durable shared storage and import/global-sort artifacts |
| EC2 i4i.2xlarge | current four-host benchmark environment |
| systemd transient units | retained benchmark process supervision |

## Testing and Quality Tools

- Rust unit and integration tests, including failpoints.
- `make format` and `make clippy` as required submission gates.
- TPCC, Sysbench, and hbx-web3 workload clients.
- Python evidence validators that reject topology, error, resource, and
  locality mismatches.
- Git DCO/sign-off enforcement.

## Versioning Risks

- The Rust toolchain is pinned.
- `Cargo.lock` is committed.
- Some patched Git dependencies use a branch instead of an immutable revision.
- TiDB reference worktree is `release-8.5` and was observed behind its remote;
  feature analysis must pin an exact source commit before implementation.
- hbx-web3 must likewise record source commit and binary SHA-256 in benchmark
  evidence.
