# AI-DLC Audit Log

## Workflow Initialization

**Timestamp**: 2026-08-03T08:58:02Z

**User Input**:

> 推进 codex/table-group-m1 成为 beta 设置 production ready的产品
> 1. 使用 web3 验证codex/table-group-m1的有数量级的性能提升，同样的二级索引，随机参数  limit 100 最差需要 fanout 100 个 kv 回表 request，因为使用了 local cache，主要是相比 baseline，tablegroup 的设计避免的 index lookup 回表的 rpc fanout。benchmark 工具使用 https://github.com/dbsid/hbx-web3，数据集在
> 目标 bucket：pr20031-web3-copy-154343023214-20260802
> 复制范围：lake_export/web3_test_01/
> 对象数：303
> 数据量：21,250,837,292 字节
> 2. 深度分析 tidb repo，如何迁移 tidb的 feature 到 codex/table-group-m1, 每个 feature 迁移都单独提交
> # 分布式事务的支持，当一个事务的数据跨越多个表，多个 tablegroup 的 partitions，保证事务正确性
> # 包含 parser/planner/optimizer, instance plan cache
> # online ddl的支持，tidb worker 的 rust 重写，
> # 兼容现有 lightning 物理导入，兼容import into 物理导入 和 DFX 和 global sort的支持

**Standing Execution Instruction**:

> Approve & Continue, 修改 tpcc benchmark 为 16threads，防止 ec2 并发太高死掉了，后续自行推进，不需要在经过我 approve

**Classification**:

- Brownfield architectural migration
- Cross-repository and cross-runtime scope
- Critical correctness, compatibility, performance, and operational risk
- Security baseline enabled because the requested outcome is production readiness

---

## Workspace Detection

**Timestamp**: 2026-08-03T08:58:02Z

- CSE branch: `codex/table-group-m1` at `b7718d2e2b517296d8a370c451c8d1d4abfbb12a`
- Rust sources observed: 1,395
- Related TiDB, TiProxy, go-tpc, and hbx-web3 workspaces are present locally
- Four i4i.2xlarge test hosts are reachable with eight vCPUs and approximately 1.5 TB free NVMe each
- Remote AWS CLI has no active credentials; Web3 object listing is not yet admitted
- Next stage: Reverse Engineering

---

## README Sysbench Matrix

**Timestamp**: 2026-08-03T09:32:40Z

**User Input**:

> sysbench 所有的 workload benchmark 对比都需要展示在 readme 里面

**Outcome**:

- Root README contains all 10 pinned Sysbench workloads at 16 and 32 threads.
- The 20 rows were checked against `scripts/table-group-m1/results/sysbench-3store-20260803.json`.
- Commit `b7718d2e2b517296d8a370c451c8d1d4abfbb12a` is present on the branch.

---

## Upstream Synchronization

**Timestamp**: 2026-08-03T09:32:40Z

- Fetched current `origin/cloud-engine` at `d7f0d01acf2f2fb85340ca71278bb30b8d96422d`.
- Merged it into `codex/table-group-m1` with signed-off merge commit
  `f24ad0d6ba1b042c6d8ea70da406b49f60302dd3` and pushed the branch.
- `make format` passed locally.
- Local `make clippy` passed repository prechecks but the macOS CMake version
  rejected the legacy Snappy CMake policy before project linting. No source
  warning was emitted.
- Re-ran exact-commit `make clippy` in an isolated Linux worktree on
  i4i-test-4. It passed in 3 minutes 5 seconds with no clippy warnings.
- Existing dirty benchmark/build directories on i4i-test-4 were not modified.

---

## Web3 Dataset Credential Check

**Timestamp**: 2026-08-03T09:32:40Z

**Error Type**: High, external and non-blocking for source analysis

- Read the explicitly authorized credential file without logging credential
  values.
- AWS STS and S3 both rejected the current session as expired.
- Dataset restore and authoritative 303-object/21,250,837,292-byte manifest
  verification remain pending a refreshed session.
- Source analysis, benchmark contract design, and implementation can continue.

---

## Reverse Engineering

**Timestamp**: 2026-08-03T09:32:40Z

- Generated the complete reverse-engineering package under
  `aidlc-docs/inception/reverse-engineering/`.
- Confirmed the current transaction boundary is one local fragment and strict
  one-participant 1PC; no cross-fragment fallback exists.
- Confirmed prepared templates are stored per connection in a bounded
  `HashMap`; no CSE instance plan cache exists.
- Confirmed the existing ImportSST and kvengine `IngestFiles` ChangeSet are
  reusable storage primitives but do not provide Lightning or `IMPORT INTO`
  orchestration.
- Confirmed no exact `DFX` identifier exists in the inspected TiDB source; the
  requested DFX scope remains a requirements ambiguity.
- Recorded all SECURITY-01 through SECURITY-15 current-state gaps as beta
  production blockers.

---

## Requirements Analysis

**Timestamp**: 2026-08-03T09:32:40Z

- Classified the objective as a critical cross-system architectural migration.
- The standing user instruction to continue autonomously waives repeated
  approval gates; it does not waive correctness or security gates.
- Created `requirement-verification-questions.md` with explicit reversible
  execution defaults. Defaults are not represented as user statements.
- Interpreted "order of magnitude" as at least 10x QPS for each primary Web3
  query at matched concurrency and exact correctness.
- Provisionally interpreted DFX as diagnosability and operability because no
  exact TiDB source identifier was found.
- Generated comprehensive functional, non-functional, release, and traceability
  requirements in `aidlc-docs/inception/requirements/requirements.md`.
- Security baseline remains enabled and every SECURITY-01 through SECURITY-15
  non-compliance blocks beta release.

---

## Session Continuation

**Timestamp**: 2026-08-03T09:48:50Z

- Resumed from `INCEPTION - Workflow Planning` using `aidlc-state.md`.
- Loaded the requirements, requirement defaults, architecture, component
  inventory, technology stack, dependencies, code structure, API surface,
  quality assessment, and feature-ownership artifacts.
- The standing instruction to continue autonomously remains in effect, so no
  repeated workflow approval pause is required.

---

## Workflow Planning

**Timestamp**: 2026-08-03T09:48:50Z

- Created `aidlc-docs/inception/plans/execution-plan.md`.
- Pinned the current Web3 and source identities used by the plan, including the
  observed TiDB `release-8.5` remote commit.
- Ordered the critical path as Web3 instrumentation, distributed transaction,
  general SQL, instance plan cache, online DDL, physical import/global sort,
  and production qualification.
- Defined separate signed-off feature commits, exit evidence, rollback rules,
  security gates, and a requirement-level completion contract.
- Marked Workflow Planning complete and advanced to Application Design.

---

## Application Design

**Timestamp**: 2026-08-03T10:01:42Z

- Created `application-design-plan.md` and completed every plan checkbox.
- Created component, method, service-orchestration, dependency, and consolidated
  application-design artifacts under
  `aidlc-docs/inception/application-design/`.
- Preserved the current local strict-1PC runtime as a participant behind one
  generalized transaction capability; remote work remains Region MVCC
  participation rather than CSE-to-CSE SQL fallback.
- Defined immutable plan/cache boundaries, fenced durable DDL/import jobs,
  Rust worker ownership, idempotent Raft ingest, TiProxy routing, shutdown,
  upgrade, rollback, diagnostics, and security contracts.
- The standing autonomous execution instruction satisfied the repeated
  Application Design approval gate and advanced the workflow to Units
  Generation.

### Security Compliance

| Rule | Application-design status |
| --- | --- |
| SECURITY-01 | Covered; implementation evidence pending |
| SECURITY-02 | Covered; implementation evidence pending |
| SECURITY-03 | Covered; implementation evidence pending |
| SECURITY-04 | N/A; no HTML UI in scope |
| SECURITY-05 | Covered; implementation evidence pending |
| SECURITY-06 | Covered; implementation evidence pending |
| SECURITY-07 | Covered; implementation evidence pending |
| SECURITY-08 | Covered; implementation evidence pending |
| SECURITY-09 | Covered; implementation evidence pending |
| SECURITY-10 | Covered; implementation evidence pending |
| SECURITY-11 | Covered; implementation evidence pending |
| SECURITY-12 | Covered; implementation evidence pending |
| SECURITY-13 | Covered; implementation evidence pending |
| SECURITY-14 | Covered; implementation evidence pending |
| SECURITY-15 | Covered; implementation evidence pending |

No security design omission blocks Units Generation. Every pending
implementation item remains a blocking beta release gate.

---

## Units Generation

**Timestamp**: 2026-08-03T10:06:02Z

- Created and completed `unit-of-work-plan.md`.
- Generated 15 dependency-ordered units covering Web3 evidence, transaction
  protocol/client/coordinator, general SQL, plan cache, online DDL, Rust reorg,
  Lightning/import/global sort, DFX, security/TiProxy, and beta qualification.
- Generated the unit dependency graph, critical path, allowed parallel work,
  integration gates, commit/rollback constraints, and test-serialization rules.
- Mapped every functional and non-functional requirement ID to at least one
  unit and mapped SECURITY-01 through SECURITY-15 to design/implementation
  ownership.
- Validated that no requirement ID from `requirements.md` is absent from the
  unit map.
- The standing autonomous execution instruction satisfied planning/generation
  approval gates and advanced the workflow to Construction U0.

### Security Compliance

- SECURITY-01 through SECURITY-03 and SECURITY-05 through SECURITY-15 have
  explicit producer units and a final U14 gate.
- SECURITY-04 remains N/A because no HTML UI is in scope.
- No unit may mark its security responsibility complete without implementation
  evidence; all unresolved controls remain beta blockers.

---

## U0 Web3 Functional Design

**Timestamp**: 2026-08-03T10:13:49Z

- Generated U0 business logic, business rules, and domain entities.
- Frozen Q1/Q2/flex source/profile defaults, dataset/schema/topology contracts,
  ordered correctness, locality/fanout counters, and 10x/no-P99-regression
  qualification rules.
- Explicitly separated offline contract verification from dataset-dependent
  qualification; expired credentials cannot produce or weaken a passing result.
- Covered credential redaction, bounded inputs/counters, immutable evidence,
  private profiling, deterministic rejection, and fail-closed error behavior.
- The standing autonomous instruction advanced U0 to NFR Requirements.

### Security Compliance

- SECURITY-01/02/03/06/07/08/09/10/12/13/14 are represented as required
  evidence inputs or later U13/U14 gates.
- SECURITY-05/11/15 are directly enforced by bounded contract validation,
  profile admission, deterministic errors, and atomic output.
- SECURITY-04 is N/A because U0 has no HTML interface.

---

## U0 Web3 NFR Requirements

**Timestamp**: 2026-08-03T10:15:41Z

- Defined measurable performance, size, latency, reliability, correctness,
  availability, security, maintainability, observability, and compatibility
  requirements for U0.
- Pinned the reproducible hbx-web3 Linux build recipe and verified two local
  builds produced the same SHA-256. This is a source/build identity, not a
  benchmark result.
- Rejected AWS SDK credential ownership, Databend DDL substitution, `keys`
  projection, combined `both` authority, and trusted pass flags.
- SECURITY-01..03, 05..15 remain required implementation/release evidence;
  SECURITY-04 is N/A for the non-HTML U0 surface.
- The standing autonomous instruction advanced U0 to NFR Design.

---

## U0 Web3 NFR Design

**Timestamp**: 2026-08-03T10:17:22Z

- Designed functional-core/imperative-shell validation, immutable evidence,
  bounded readers, canonical hash chaining, atomic publish, fail-closed
  admission, recomputed qualification, secret exclusion, and stable telemetry.
- Defined logical source, dataset, schema, query, run, correctness,
  qualification, redaction, writer, and collection components with explicit
  resource limits.
- Security controls are native design constraints; SECURITY-04 remains N/A.
- The standing autonomous instruction advanced U0 to Infrastructure Design.

---

## U0 Web3 Infrastructure Design

**Timestamp**: 2026-08-03T10:20:11Z

- Mapped U0 to the retained four-host i4i topology, matched three-replica
  baseline/candidate layouts, separated NVMe runtime/evidence roots, private
  network boundaries, authenticated collection, immutable sealing, and
  recovery procedures.
- Defined a credential-safe S3 listing/restore flow and explicit benchmark
  versus production-infrastructure boundary.
- Current expired AWS credentials, missing product TLS/auth, and missing general
  Web3 SQL capability remain explicit blockers, not bypasses.
- SECURITY-01..03 and 06..14 require deployment evidence; validator-native
  SECURITY-05/11/15 remain fail closed; SECURITY-04 is N/A.
- The standing autonomous instruction advanced U0 to Code Planning.

---

## U0 Web3 Code Planning

**Timestamp**: 2026-08-03T10:21:53Z

- Created an executable code-generation plan for the checked-in Web3 contract,
  MySQL schema contract, offline validator, targeted tests, README procedure,
  and code summary.
- Kept AWS, SSH, credentials, DSNs, and live cluster access outside the offline
  validator and unit tests.
- The standing autonomous execution instruction approved the complete plan and
  advanced U0 to Code Generation.

---

## Session Continuation - U0 Code Generation

**Timestamp**: 2026-08-03T10:55:17Z

- Resumed from `CONSTRUCTION - U0 Web3 Code Generation` using
  `aidlc-state.md`.
- Reloaded the complete requirements, execution plan, application design,
  unit dependency/traceability artifacts, U0 functional/NFR/infrastructure
  designs, code plan, security extension, and repository maintainer guides.
- Confirmed the approved public test seams are contract validation, source and
  binary verification, sanitized dataset listing, run/correctness validation,
  qualification, and exclusive JSON publication.
- The standing autonomous execution instruction remained in effect and
  allowed the approved U0 code plan to continue without another pause.

---

## U0 Web3 Code Generation and Verification

**Timestamp**: 2026-08-03T10:55:17Z

- Created the frozen Web3 manifest, 50-column MySQL/TiDB schema contract,
  offline validator, and public-boundary unit tests.
- Added the reproducible Web3 procedure to the benchmark README and explicitly
  stated that offline verification is not a 10x result.
- Pinned the complete six-file hbx-web3 source inventory, reproducible binary,
  schema/placement facts, topology/profile, dataset limits, evidence limits,
  and Q1/Q2 performance thresholds.
- Added fail-closed rejection for incomplete/truncated/duplicate/drifted S3
  listings, traversal-like object keys, secret-shaped fields, malformed/deep
  JSON, missing health/profile/RSS evidence, remote lookup/fallback, QPS below
  10x, P99 regression, incomplete correctness digests, and forged pass flags.
- Changed evidence publication to exclusive atomic creation so a retry cannot
  overwrite a prior output or follow a destination symlink.
- Real source verification passed for hbx-web3 commit
  `a511cf98079594833ad88d475138d661d55aedb7`, all six tracked file hashes,
  and Linux binary SHA-256
  `29bbeb9008b0ad5017d0d92a18569320c3327984ca6482b77c9ef5ac8dba7ba3`.
- `verify-contract`, schema SHA-256 validation, Python compilation, targeted
  Web3 tests, all Table Group Python tests, `git diff --check`, and
  `make format` passed. No Rust/Cargo file changed, so `make clippy` was not
  required by repository policy.
- The checked-in source contains no credential value, DSN, signed URL, raw
  compared row, or AWS error. Secret-like names occur only in the redaction
  pattern and negative test fixtures.

### Security Compliance

- SECURITY-05, SECURITY-09, SECURITY-11, SECURITY-13, and SECURITY-15 have
  validator-native bounded input, integrity, immutable output, misuse, and
  fail-closed controls with negative tests.
- SECURITY-04 remains N/A because U0 has no HTML surface.
- SECURITY-01..03, 06..08, 10, 12, and 14 still require live production
  infrastructure/runtime evidence and remain blocking U13/U14 release gates.
- Current external dataset access and general CSE Web3 SQL/local-index
  capability remain open. They prevent any performance pass but do not weaken
  offline validation.

The standing autonomous instruction accepted U0 Code Generation and targeted
Build/Test. Construction advances to U1 transaction protocol planning while
U0 live qualification remains an explicit later integration gate.

---

## U0 Final Local Revalidation

**Timestamp**: 2026-08-03T11:09:01Z

- Reconfirmed both README files contain all 10 pinned Sysbench workloads at
  16 and 32 threads; all 20 throughput rows match the checked-in JSON exactly.
- Python compilation passed and the complete Table Group suite passed all 248
  tests in 8.918 seconds.
- `verify-contract` passed with contract SHA-256
  `5cea4519f085a05a5785669f90c9f1b9e4078257007dee938d9d9cec229b082b`
  and normalized schema SHA-256
  `c5d4d33b27bb59171d7f6e49e0d70ba733712ea43083eb667550eb75b392c12b`.
- A clean Go 1.26.2 Linux/amd64 rebuild passed real `verify-source` for the
  pinned commit, six source hashes, and binary SHA-256
  `29bbeb9008b0ad5017d0d92a18569320c3327984ca6482b77c9ef5ac8dba7ba3`.
- JSON parsing, schema SHA-256, secret-pattern scan, and `git diff --check`
  passed. The only secret-pattern hits were explicit empty-password/security
  documentation, not credential values.
- No Rust or Cargo file changed, so repository policy does not require Clippy.
- Live Web3 Q1/Q2 qualification remains open and no 10x result is claimed.

---

## U1 Transaction Protocol Functional Design

**Timestamp**: 2026-08-03T11:24:00Z

- Resumed U1 after the signed-off U0 push and loaded the requirements,
  application/unit dependency artifacts, current local transaction API,
  TiKV MVCC bounds, TiDB ownership map, and relevant maintainer constraints.
- Created the U1 functional-design plan, business logic model, business rules,
  and domain entities under
  `aidlc-docs/construction/u1-transaction-protocol/functional-design/`.
- Defined version negotiation and unknown-version rejection before mutation,
  stable transaction/request identities, logical participants separate from
  refreshable Region/leader routes, bounded command payloads, typed outcome and
  retry certainty, replay receipts, and append-only recovery record meaning.
- Preserved the existing local strict apply-complete 1PC path with no wire
  serialization or CSE-to-CSE execution RPC, and preserved single-row client
  mutation semantics.
- Corrected the model for TiKV `CheckTxnStatus` conditional writes and for
  optimistic/strict-1PC state transitions before advancing the stage.
- Pinned the observed compatibility baseline for design fixtures: TiDB
  `release-8.5` commit `4d35e566a461bb4747afcd03e7f09bbc138be22c`, client-go
  `a2b634d170d9`, dbsid/kvproto `b69b6b2956e3e2ef121072a28f21120882ad1993`,
  and Rust TiKV client `dda06dbf58f34e9c7633b8a55dc7a1141683cafe`.
- Functional Design is complete under the standing autonomous continuation
  instruction; the next stage is U1 NFR Requirements.

---

## U1 Transaction Protocol NFR Requirements

**Timestamp**: 2026-08-03T11:28:32Z

- Defined measurable U1 correctness, local-path performance, codec throughput,
  allocation/copy, payload, participant, replay, availability, security,
  compatibility, maintainability, property-test, and fuzz requirements.
- Kept the project hard non-regression gate at 5% for pinned TPCC/Sysbench and
  set a 1% U1 target; neither value is recorded as achieved before benchmarks.
- Selected a focused `src/storage/txn_protocol/` Rust domain module, the pinned
  rust-protobuf/kvproto stack, streaming SHA-256 identities, CRC32C corruption
  checks, raw 16-byte UUIDs, fixed-enum errors/metrics, proptest, and the
  existing libFuzzer harness.
- Rejected bincode/JSON wire formats, using `tikv-client::Transaction` as the
  hidden coordinator, repurposing trace/resource tags for idempotency, and
  adding ignorable fields to old mutation RPCs.
- Required a dedicated participant capability/RPC whose old-store behavior is
  a definitive pre-mutation rejection; its kvproto and dependency commits must
  be independently pinned and signed off.
- NFR Requirements is complete under the standing autonomous continuation
  instruction; the next stage is U1 NFR Design.

---

## U1 Transaction Protocol NFR Design

**Timestamp**: 2026-08-03T11:31:39Z

- Mapped U1 NFRs to functional-core/adapters, header-first fail-closed
  admission, stable logical identity with refreshable routes, streaming
  canonical digests, typestate transitions, replay guard, certainty/retry
  algebra, bounded builders, sequenced record frames, redaction firewall, and
  fixed-cardinality telemetry patterns.
- Defined logical version, negotiation, header decode, identity, context,
  digest, command, transition, replay, outcome, record, wire, local/storage
  participant, remote client, recovery, and telemetry components with explicit
  U1/U2/U3 ownership.
- Defined separate remote and local pipelines. The local path bypasses
  protobuf and network adapters and retains current Table Group pin/apply
  evidence.
- Defined failure ownership and test seams so timeout, callback loss, old
  versions, duplicate IDs, route changes, storage conflicts, and terminal
  record conflicts cannot be handled by generic string/retry logic.
- NFR Design is complete under the standing autonomous continuation
  instruction; the next stage is U1 Infrastructure Design.

---

## U1 Transaction Protocol Infrastructure Design

**Timestamp**: 2026-08-03T11:34:13Z

- Mapped U1 to the dedicated CSE worktree, separately pinned dbsid/kvproto and
  Rust client dependency sequence, i4i-test-4 serial Linux build/evidence host,
  and existing four-host private-VPC validation topology.
- Kept negotiation/participant traffic on private CSE port 20160 with no new
  public ingress, TiProxy participant path, queue, or external metadata store.
- Defined old-store `UNIMPLEMENTED` as a definitive zero-mutation rejection,
  version/capability negotiation keyed by process identity, and separate
  disabled rollout gates for U1, U2, and U3.
- Defined deterministic checked-in fixtures and new immutable mode-0700 remote
  evidence roots with source, binary, test, codec, mixed-version, workload,
  profile, health, and raw-evidence hashes.
- Defined local matched TPCC/Sysbench non-regression, three-profile, store
  health, cgroup, secret, and zero-remote-RPC gates while explicitly excluding
  distributed atomicity claims before U3.
- Infrastructure Design is complete under the standing autonomous continuation
  instruction; the next stage is U1 Code Planning.

---

## U1 Transaction Protocol Code Planning

**Timestamp**: 2026-08-03T11:39:56Z

- Created the 16-step U1 code-generation plan covering the separate kvproto
  schema worktree/commit, CSE domain types, checked limits, negotiation,
  commands/states/outcomes/errors, canonical digests, record framing, pinned
  wire codec, replay/local seams, fixtures/property/fuzz tests, benchmarks,
  maintainer docs, local/Linux/mixed-version verification, and local workload
  non-regression.
- The plan separates one signed kvproto commit
  `proto: add versioned transaction participant protocol` from one signed CSE
  commit `txn: add versioned participant protocol`.
- The plan explicitly excludes U2 routing/client retry, U3 coordinator/recovery,
  client SQL rewrites, production security claims, Web3 10x claims, and remote
  mutation enablement.
- The previously recorded standing instruction, "Approve & Continue ... 后续
  自行推进，不需要在经过我 approve", approves the complete plan and advances
  U1 to Code Generation Step 1.

### U1 Code Generation Step 1

**Timestamp**: 2026-08-03T11:41:30Z

- Reused the existing clean
  `/Users/chenhuansheng/Documents/GitHub/db9-ai/table-group-m1-kvproto`
  repository rather than editing Cargo's checkout.
- Preserved its prior `codex/table-group-m1` branch at `23b066c`; no
  uncommitted changes existed.
- Created `codex/table-group-m1-txn-protocol-v1` from the exact current CSE
  dependency `b69b6b2956e3e2ef121072a28f21120882ad1993`.
- Loaded its AGENTS instructions and verified protoc 34.1, Go 1.26.2, Rust
  1.94.1, Cargo 1.94.1, clean status, and configured dbsid fork remote.

### U1 Code Generation Step 2

**Timestamp**: 2026-08-03T11:44:30Z

- Added a dedicated kvproto negotiation and participant RPC instead of
  extending existing mutating RPCs that old stores could ignore.
- Added closed version/capability, command, effect, certainty, retry, error,
  decision, transaction-state, and participant-state enums; bounded opaque
  command/response envelopes; and version-one transaction, participant, and
  replay record schemas.
- Added the command-to-existing-kvrpcpb mapping and compatibility/field policy
  documentation. Static diff/whitespace checks pass; protocol generation and
  compatibility checks are Step 3.

---

### U1 Code Generation Step 3

**Timestamp**: 2026-08-03T12:06:17Z

- Reconstructed an isolated kvproto worktree on `i4i-test-4` from exact base
  `b69b6b2956e3e2ef121072a28f21120882ad1993`; all six changed-file hashes
  matched the local worktree before verification.
- Passed `make check`, default `cargo check`, prost-codec `cargo check
  --no-default-features --features prost-codec`, and `make go` on Linux. The
  Go target completed generation, module tidy, and `go build ./pkg/...`.
- Inspected both Rust codec outputs: each exposes
  `txn_protocol_negotiate`, `txn_participant`, and the version-one transaction,
  participant, and replay record types. Both Rust server traits default to
  `grpcio::unimplemented_call!`; generated Go `UnimplementedTikvServer`
  methods return `codes.Unimplemented`.
- Passed local and Linux `git diff --check`; generated Go and protocol files
  had identical SHA-256 values on both hosts.
- Created the signed-off kvproto commit
  `8a3d9d56c2bb32a24e858af8a2628a6f152e9e79` with subject
  `proto: add versioned transaction participant protocol` and pushed
  `dbsid/kvproto:codex/table-group-m1-txn-protocol-v1`.
- Relevant security checks remain fail closed: an old server rejects both new
  RPCs as unimplemented before mutation, protocol inputs are closed enums plus
  bounded opaque envelopes, and no credential-shaped evidence was retained.

---

### U1 Code Generation Step 4

**Timestamp**: 2026-08-03T12:09:30Z

- Loaded the complete root maintainer guide before changing `src/storage` and
  preserved the existing Storage scheduler, MVCC, Raft, local transaction, and
  future routing ownership boundaries.
- Added the public `storage::txn_protocol` domain entry plus private focused
  identity, version, context, command, state, outcome, error, digest, codec,
  record, replay, and local adapter modules.
- Exported no protocol type or runtime behavior yet. The skeleton cannot route,
  coordinate, recover, decode a wire payload, or mutate storage.
- `cargo fmt --all -- --check` and `git diff --check` pass.

---

## Goal Scope Change

**Timestamp**: 2026-08-03T12:10:46Z

**User input (verbatim)**:

> 调整任务目标，专注完成 hbx-web3

- Paused U1 after completed Step 4 without discarding its isolated kvproto
  commit or uncommitted CSE artifacts.
- Resumed U0 live qualification as the sole active scope: materialize the
  pinned Web3 dataset, run matched baseline/candidate queries, retain CPU and
  locality evidence, and prove or reject the 10x threshold from raw results.

---

## U0 Web3 Code Generation Step 2

**Timestamp**: 2026-08-03T12:43:01Z

- Completed the hbx-web3 matched runner changes on
  `codex/table-group-m1-evidence-v1`: per-connection prepared statement reuse,
  deterministic 4,096-entry parameter cycle, bounded typed row evidence,
  redacted correctness output, immutable publication, and explicit driver,
  projection, fixed-parameter, pool, and cycle metadata.
- Added focused tests for profile visibility, raw configuration redaction,
  parameter evidence, deterministic partitioning, and immutable output.
- Passed `go test ./...`, `go test -race ./cmd/web3lake`, `go vet
  ./cmd/web3lake`, `gofmt`, and `git diff --check`.
- Built with Go 1.26.2 using pinned Linux/amd64 flags. Two builds were byte
  identical; the current binary SHA-256 is
  `97f8f96b48abde5948a13c2e662de11eeee659f26368d18b58c178d1d0fc1b57`.
- No 10x performance result is claimed; live qualification remains pending
  valid dataset access and matched four-host execution.

---

## U0 Web3 Code Generation Steps 3-4

**Timestamp**: 2026-08-03T12:52:41Z

- Published hbx-web3 signed-off commit `9fafe03124065d870afc4bb8fc5c7ca9577b0148`
  on `dbsid/hbx-web3:codex/table-group-m1-evidence-v1`.
- Pinned that commit, the six required source-file SHA-256 values, and the
  reproducible Linux/amd64 binary SHA-256 in the CSE Web3 manifest.
- Pinned and validated the prepared-per-connection statement mode, MySQL
  driver, `all` projection, disabled fixed parameters, 200-entry pool, and
  deterministic 4,096-entry cycle for both measurement and correctness
  evidence.
- Updated the contract README and U0 design artifacts to the published source
  and binary identities.
- `verify-contract` and real `verify-source` both passed. Contract SHA-256:
  `546698f52bf03320bf26eed77e0232b23eccb4e622d7fb4cb502da67dabc2dd5`.
- No 10x performance result is claimed; dataset access and matched live
  baseline/candidate execution remain open.

---

## U0 Web3 Publication And Dataset Access Check

**Timestamp**: 2026-08-03T12:59:49Z

- Created and pushed signed-off CSE contract commit
  `4be65f0bba` to `codex/table-group-m1`; paused U1 artifacts were excluded.
- Rechecked the authorized local short-lived AWS credential without printing
  values or raw errors. The expected three-variable shape is present, but STS
  authentication reports unavailable or expired.
- Checked `i4i-test-4` for an instance identity without exposing raw errors;
  no usable instance identity is available.
- Dataset materialization and live qualification therefore remain open. No
  evidence or 10x result was fabricated.

---
