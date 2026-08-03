# U0 Web3 Code Summary

## Scope

U0 implements the offline contract and evidence gate for the Table Group M1
Web3 comparison. It covers FR-WEB3-001 through FR-WEB3-010 and the U0 portions
of NFR-PERF-001, NFR-PERF-004, NFR-SEC-001 through NFR-SEC-003,
NFR-OPS-001 through NFR-OPS-003, and NFR-COMP-001 through NFR-COMP-003.

This unit does not claim that Web3 has reached 10x QPS. It defines and tests
the instrument that can make that claim only after matched live evidence is
available. General Web3 SQL execution and the local index-lookup operator are
owned by later U4-U6 units.

## Application Artifacts

Created:

- `scripts/table-group-m1/web3/manifest.json`: immutable source, binary,
  dataset, schema, topology, query, locality, threshold, and size contract.
- `scripts/table-group-m1/web3/schema-contract.sql`: matched 50-column
  MySQL/TiDB schema and three local secondary indexes for Q1, Q2, and flex.
- `scripts/table-group-m1/web3/web3_harness.py`: standard-library-only offline
  contract, source, dataset, run, correctness, and qualification validator.
- `scripts/table-group-m1/tests/test_web3_harness.py`: public-boundary tests
  for valid fixtures and fail-closed negative cases.

Modified:

- `scripts/table-group-m1/README.md`: reproducible contract, source/binary,
  credential-safe dataset-listing, and qualification procedure.

No Rust or Cargo file is changed by U0.

## Frozen Contract

- hbx-web3 commit:
  `9fafe03124065d870afc4bb8fc5c7ca9577b0148`.
- Reproducible Linux/amd64 binary SHA-256:
  `97f8f96b48abde5948a13c2e662de11eeee659f26368d18b58c178d1d0fc1b57`.
- Dataset: exactly 303 objects, 21,250,837,292 bytes, and 100,000,000 rows
  below the selected private S3 prefix.
- Profile: MySQL through TiProxy, concurrency 16, seed `20260803`, platform 14,
  `LIMIT 100`, 20 warm-up iterations per worker, and 600 seconds per query.
- Topologies: `1 PD + TiProxy + 3 TiDB + 3 TiKV` baseline versus
  `1 PD + TiProxy + 3 CSE` candidate, both with three replicas.
- Gate: Q1 and Q2 each require at least 10x QPS, no P99 regression, complete
  ordered-row equality, zero candidate remote row-lookup RPCs/fallbacks, and
  complete health/resource evidence. Flex remains required evidence but cannot
  compensate for a failing primary query.

## Fail-Closed Behavior

- Critical binary/schema/resource limits are pinned in code as well as the
  manifest, so editing the manifest cannot redefine the admitted contract.
- AWS listing input must explicitly be complete and contain the exact unique,
  traversal-safe object inventory and total bytes.
- Secret-shaped fields are rejected recursively without reproducing values in
  issues.
- Source verification uses argv-based Git commands, exact tracked-file hashes,
  clean tracked state, fixed address pools, exact query templates, and the
  binary hash.
- Correctness requires one match per iteration, an exact parameter-stream
  hash, and equal baseline/candidate ordered-row hashes.
- Each measured run carries a protected raw-evidence hash and must match its
  query's correctness parameter-stream hash; all Q1/Q2/flex artifacts must use
  one dataset manifest.
- QPS is checked against successful requests and measured duration. Latency
  percentiles, cache counters, index/lookup/return counters, RPC counters, and
  numeric magnitudes are checked for monotonicity and internal consistency.
- Qualification ignores supplied pass flags and ratios and recomputes QPS/P99
  results from required numeric evidence.
- Canonical JSON output uses mode `0600`, exclusive atomic publication, and
  refuses existing files and symlinks.

## Security Boundary

The validator has no AWS SDK, SSH, MySQL client, DSN, credential, or network
ownership. Short-lived identities and raw AWS/client/profile output stay in a
protected external run directory. U0 enforces bounded parsing, traversal-safe
paths, artifact hashes, redaction, and fail-closed errors. Product TLS,
authentication, centralized logs, alerting, signed artifacts, SBOM, and
production IAM remain explicit U13/U14 release gates rather than being claimed
by this offline unit.

## Verification Status

The final local verification ran all 248 Table Group Python tests successfully,
compiled every changed Python module, validated both JSON and schema identity,
and passed `git diff --check`, the secret-pattern scan, and `make format`.
`verify-contract` produced contract SHA-256
`5cea4519f085a05a5785669f90c9f1b9e4078257007dee938d9d9cec229b082b`;
the normalized schema contract SHA-256 is
`c5d4d33b27bb59171d7f6e49e0d70ba733712ea43083eb667550eb75b392c12b`.
A clean rebuild with Go 1.26.2 passed real source verification for the pinned
commit, all six source hashes, and binary SHA-256
`29bbeb9008b0ad5017d0d92a18569320c3327984ca6482b77c9ef5ac8dba7ba3`.
No Rust or Cargo file changed, so repository policy did not require Clippy.

Dataset-dependent and live baseline/candidate qualification remains pending
valid external AWS access and U4-U6 product capability.
