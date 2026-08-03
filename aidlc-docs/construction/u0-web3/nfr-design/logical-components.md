# U0 Web3 Logical Components

## ContractLoader

Reads a bounded regular JSON file, validates supported schema version and root
shape, rejects secret-shaped fields, and returns an immutable contract plus
canonical hash.

Limits: 1 MiB contract, depth controlled by explicit field parsing, at most 100
validation issues.

## SourceVerifier

Verifies repository root, exact HEAD, tracked-worktree cleanliness, required
regular files, streaming SHA-256, parameter count/uniqueness/format, query
template assertions, build recipe, binary file type/size/hash, and toolchain
identity.

It invokes git with an argv list and fixed working directory; input never enters
a shell expression.

## DatasetManifestVerifier

Reads sanitized S3 listing JSON, accepts one documented listing shape, validates
prefix-relative keys, uniqueness, positive sizes, bounded integrity identities,
count/bytes, and canonical order/hash. Credential-bearing metadata is rejected.

Limits: 64 MiB input, 100,000 objects, 4 KiB keys, 1 KiB integrity values.

## SchemaContractVerifier

Validates the checked-in 50-column logical schema, local secondary-index
definitions for Q1/Q2/flex, row count, matched baseline/candidate types/NULL
rules, statistics state, and candidate Table Group/fragment/Region ownership.
Live schema collection is separate and produces sanitized input.

## QueryProfileVerifier

Checks exact Q1/Q2/flex SQL source hashes and asserts prepared placeholders,
`SELECT *`, predicate/order shape, `LIMIT ?`, parameter pools, platform 14,
limit 100, C16, seed, warmup, duration, timeout, and separate authoritative
queries.

## RunEvidenceVerifier

Validates one topology/query run: identity hashes, timing, success/errors,
latencies, rows, CPU/RSS/profile references, before/after health, locality,
fanout, retries/reconnects, and evidence hashes.

All numeric fields require finite nonnegative values and explicit upper bounds.

## CorrectnessVerifier

Validates same contract/seed/parameter stream, complete ordered-row comparison,
type/NULL/collation/error equivalence, zero mismatch/errors, and protected raw
row evidence hash.

## QualificationEngine

Pairs baseline/candidate Q1/Q2/flex evidence, verifies matched identities,
recomputes ratios and counter rules, evaluates every business rule, and emits a
canonical pass/fail summary. A missing required query or evidence class is a
failure.

## RedactionGuard

Recursively inspects field names and selected values for credential-shaped
content before any sanitized output. It produces generic issue locations and
never echoes the rejected value.

## AtomicEvidenceWriter

Writes canonical JSON with fixed permissions and atomic replace into a new run
directory. It refuses symlink destinations and never updates a sealed marker.

## Collection Adapters

Explicit external commands collect:

- sanitized AWS object listings;
- MySQL schema/statistics and hbx-web3 results;
- PD store/Region/peer/operator health;
- CSE/TiDB/TiKV/TiProxy process/config/binary identity;
- Prometheus/status locality and resource counters;
- bounded authenticated CPU/RSS profiles.

Adapters write raw protected evidence only. Contract validation does not need
their credentials or network clients.

## Operational Limits

| Resource | Limit |
| --- | ---: |
| Contract file | 1 MiB |
| Dataset listing | 64 MiB |
| Dataset objects | 100,000 |
| Object key | 4 KiB |
| Integrity identity | 1 KiB |
| Validation issues | 100 |
| Checked-in summary | 1 MiB |
| Hash read chunk | 1 MiB |
| Query concurrency | 16 |
| Query timeout | 120 seconds |
| Measurement per query | 600 seconds |
