# U0 Web3 Domain Entities

## BenchmarkContract

Immutable root document containing schema version, source, binary build,
dataset, schema, queries, topologies, correctness, metrics, thresholds, and
evidence limits. Its canonical SHA-256 identifies the entire qualification
profile.

## SourceContract

Fields:

- repository identity and exact commit;
- required tracked file path and SHA-256 map;
- parameter pool path, count, uniqueness, and value-format requirements;
- query template identities and semantic assertions;
- clean tracked-source requirement.

## BinaryContract

Fields:

- operating system, architecture, CGO mode, Go version;
- exact ordered build arguments;
- expected binary SHA-256 and format;
- source contract hash.

Binary identity is valid only with its matching source/build contract.

## DatasetContract and DatasetManifest

`DatasetContract` stores bucket, prefix, expected object count/bytes, accepted
integrity fields, and size/count limits. `DatasetManifest` contains a sorted
bounded list of `{key, size, etag_or_checksum}` plus canonical count, bytes,
and SHA-256. It contains no cloud credential or URL.

## SchemaContract

Fields:

- database/table identity and expected row count;
- ordered column name, logical MySQL/TiDB type, precision/scale, and NULL rules;
- primary handle strategy and local secondary-index key/order/include columns;
- statistics/analyze requirements;
- Table Group, fragment, Region, and unsplittable ownership requirements;
- source dataset manifest hash.

## QueryProfile

Fields:

- query name and exact template/source hash;
- table role, projection, prepared parameter types/order;
- parameter pool identity, platform, limit, concurrency, seed;
- warmup iterations per worker, duration, timeout, connection limits;
- authoritative versus diagnostic mode.

Q1, Q2, and flex are separate profiles sharing the same dataset/source
contract.

## TopologySnapshot

Fields:

- topology role and process counts;
- process source/binary/config hashes and runtime IDs;
- entry point, replicas, stores, Regions, peers, leaders, operators;
- CPU/memory/disk/file-descriptor limits and observed health;
- collection time and evidence hash.

Snapshots exist before and after every measured run.

## CorrectnessEvidence

Fields:

- contract, dataset, schema, query, seed, and parameter-stream hashes;
- iteration count, matches, mismatches, errors;
- full ordered-row comparison digest and bounded first mismatch diagnostic;
- type/NULL/collation/error comparison outcome.

Raw compared rows remain protected evidence and are not copied into checked-in
summaries.

## LocalityEvidence

Bounded aggregate counters for index entries scanned, table rows looked up,
rows returned, local cache hits/misses, participant count, Regions contacted,
RPCs, remote row lookups, remote execution fallbacks, retries, and errors.
Labels are limited to topology role, query family, operator class, and outcome.

## RunEvidence

Fields:

- immutable identity hashes for every input entity;
- timing window, successful/failed requests, rows, QPS, and latency summary;
- before/after TopologySnapshot;
- CorrectnessEvidence and LocalityEvidence references;
- CPU/RSS/profile references and hashes;
- issue list and sealed evidence-root hash.

## QualificationSummary

Contains paired baseline/candidate RunEvidence for Q1, Q2, and flex; computed
QPS/P99 ratios; per-rule pass/fail results; all rejection issues; and canonical
summary hash. `passed=true` is legal only when every required rule passes.
