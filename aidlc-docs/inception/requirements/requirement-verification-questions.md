# Requirement Verification Questions

The project owner has instructed the workflow to continue autonomously without
additional approval gates. The selections below are therefore explicit,
reversible execution defaults derived from the objective and prior benchmark
instructions. They are not represented as new user statements.

## Question 1: Web3 success threshold

What proves the requested order-of-magnitude Web3 improvement?

A) At least 10x QPS for each primary random secondary-index `LIMIT 100` query
at matched concurrency, with no P99 regression and exact ordered-row equality
B) At least 10x geometric-mean QPS across Q1/Q2/flex, allowing one query below
10x
C) At least 10x lower P99 latency, regardless of throughput ratio
X) Other (please describe after [Answer]: tag below)

[Answer]: A - execution default; "order of magnitude" is interpreted literally

## Question 2: Web3 baseline topology

Which topology is the authoritative baseline?

A) One PD, three TiDB, three TiKV, TiProxy, and three replicas
B) One PD, one TiDB, one TiKV, direct client connection, and one replica
C) Both A and B, with A as the product comparison and B as a ceiling reference
X) Other (please describe after [Answer]: tag below)

[Answer]: A - execution default consistent with the distributed Sysbench baseline

## Question 3: Web3 candidate topology

Which topology is the authoritative candidate?

A) One PD, three CSE, TiProxy, three replicas, no TiDB, and fragment-aware
routing
B) One PD, one CSE, direct client connection, and one replica
C) Both A and B, with A as the pass/fail result and B as a ceiling reference
X) Other (please describe after [Answer]: tag below)

[Answer]: A - execution default; direct single-store results cannot prove the product topology

## Question 4: Transaction compatibility scope

What transaction surface must beta support?

A) TiDB 8.5 core OLTP semantics: optimistic and pessimistic transactions,
REPEATABLE READ and READ COMMITTED, savepoints, lock wait/deadlock handling,
1PC/async-commit/2PC selection, retry, and undetermined-result recovery
B) Pessimistic REPEATABLE READ only
C) Optimistic transactions only
X) Other (please describe after [Answer]: tag below)

[Answer]: A - execution default required by the production-readiness objective

## Question 5: SQL compatibility scope

What SQL surface is required for the first beta gate?

A) Core OLTP MySQL/TiDB surface: prepared/text SELECT, joins, filters,
aggregates, sort/limit, INSERT/REPLACE, UPDATE, DELETE, transactions, and
schema-qualified objects; unsupported features fail explicitly
B) Only TPCC, Sysbench, and Web3 exact query shapes
C) Full TiDB SQL feature parity before any beta
X) Other (please describe after [Answer]: tag below)

[Answer]: A - execution default; exact workload support alone is not a product

## Question 6: Online DDL beta scope

Which online DDL operations must the Rust job engine support?

A) Database/table create/drop/rename/truncate, add/drop/rename/modify column,
add/drop/rename index, primary key, partition metadata changes, pause/resume,
cancel/rollback, owner failover, and resumable reorg
B) CREATE/DROP TABLE and ADD/DROP INDEX only
C) Metadata-only DDL; no backfill or reorg
X) Other (please describe after [Answer]: tag below)

[Answer]: A - execution default for a credible OLTP beta

## Question 7: Import compatibility scope

What constitutes Lightning and `IMPORT INTO` compatibility?

A) Existing TiDB/Lightning schemas and key encodings, local and global sort,
checkpoint/resume, conflict modes, checksums, cancel/cleanup, object storage,
and idempotent physical ingest
B) Physical SST ingest only, with external tools responsible for all planning
C) `IMPORT INTO` SQL only; standalone Lightning is out of scope
X) Other (please describe after [Answer]: tag below)

[Answer]: A - execution default; the storage ingest primitive alone is insufficient

## Question 8: DFX meaning

How should the requested DFX support be interpreted?

A) Diagnosability and operability for transactions, DDL, and import: status,
progress, structured logs, stable metrics, traces/profiles, error taxonomy,
diagnostic bundles, and redacted evidence
B) Data-flow execution framework only
C) A separate product/API not identifiable from the TiDB source tree
X) Other (please describe after [Answer]: tag below)

[Answer]: A - provisional execution default; no exact `DFX` source identifier was found

## Question 9: Security extension

Should security extension rules be enforced for this project?

A) Yes - enforce all SECURITY rules as blocking constraints
B) No - skip all SECURITY rules
X) Other (please describe after [Answer]: tag below)

[Answer]: A - already implied by the explicit beta production-readiness target

## Question 10: Availability gate

What is the minimum beta availability contract?

A) Three replicas, RPO 0 for committed transactions, tolerate one store loss,
automatic leader recovery, and no acknowledged partial transaction
B) Single-replica beta with backup/restore only
C) Three replicas but planned manual leader recovery is acceptable
X) Other (please describe after [Answer]: tag below)

[Answer]: A - execution default consistent with the tested product topology

## Question 11: Compatibility oracle

Which version defines SQL, transaction, DDL, and import behavior?

A) Pin one exact TiDB `release-8.5` commit and use differential tests
B) Track TiDB master continuously
C) Define new CSE-specific behavior without TiDB differential tests
X) Other (please describe after [Answer]: tag below)

[Answer]: A - execution default; the exact commit must be frozen before implementation

## Question 12: Release policy

How should beta rollout handle compatibility risk?

A) Feature flags, versioned metadata, mixed-version tests, canary rollout,
documented downgrade boundary, backup-before-upgrade, and tested rollback
B) In-place upgrade with no downgrade support
C) New clusters only; no upgrade from existing CSE
X) Other (please describe after [Answer]: tag below)

[Answer]: A - execution default required for production readiness
