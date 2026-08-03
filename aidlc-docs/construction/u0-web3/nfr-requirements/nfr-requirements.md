# U0 Web3 Non-Functional Requirements

## Performance and Scale

- NFR-U0-PERF-01: offline verification of the expected 303-object manifest and
  source contract completes within 2 seconds on one control-host CPU, excluding
  binary hashing I/O.
- NFR-U0-PERF-02: manifest input is limited to 100,000 objects, 64 MiB JSON,
  4 KiB per key, and 1 KiB per integrity value; the expected dataset remains
  303 objects.
- NFR-U0-PERF-03: evidence validation streams file hashes in at most 1 MiB
  chunks and does not retain binary contents.
- NFR-U0-PERF-04: checked-in summaries remain below 1 MiB and contain no raw
  result rows or profiles.
- NFR-U0-PERF-05: authoritative measurement is exactly C16, 20 warmup queries
  per worker, 600 seconds per query, and 120-second query timeout. Q1/Q2 run
  separately.
- NFR-U0-PERF-06: Q1 and Q2 each require at least 10x QPS and no candidate P99
  regression; aggregate/geometric mean cannot mask a failure.

## Reliability and Correctness

- NFR-U0-REL-01: all validators are deterministic for the same bytes and
  contract and return every independent validation issue in stable order.
- NFR-U0-REL-02: unknown major schema versions, missing fields, unexpected
  types, non-finite numbers, duplicate objects, and count/byte overflow fail
  closed.
- NFR-U0-REL-03: output is canonical JSON with sorted keys and atomic replace;
  an interrupted validation leaves no partial authoritative file.
- NFR-U0-REL-04: qualification recomputes ratios and gates from numeric raw
  inputs and never trusts precomputed pass flags or prose.
- NFR-U0-REL-05: every evidence reference has a SHA-256; missing or mismatched
  inputs reject qualification.
- NFR-U0-REL-06: credential/network failure cannot alter the frozen profile or
  create a dataset/performance pass.

## Security and Privacy

- NFR-U0-SEC-01: contracts, manifests, evidence, commands, errors, and tests
  contain no DSNs, passwords, AWS keys/tokens, signed URLs, headers, PII, raw
  compared rows, or raw query parameters.
- NFR-U0-SEC-02: source/dataset paths are bounded and traversal-safe; validation
  never executes input-supplied shell commands.
- NFR-U0-SEC-03: only regular files are hashed; symlink/path escape is rejected
  for contract-owned source files.
- NFR-U0-SEC-04: profile/status endpoints are private and authenticated in beta
  qualification; collected artifacts are authorized and encrypted in transit
  and at rest.
- NFR-U0-SEC-05: checked-in summaries use generic errors and redacted evidence
  identities. Detailed protected evidence remains access-controlled.
- NFR-U0-SEC-06: Linux binary source, reproducible build recipe, dependencies,
  and SHA-256 are pinned; release qualification later adds signature/SBOM.

## Availability and Recovery

- NFR-U0-HA-01: the harness is offline and stateless except immutable evidence;
  it has no always-on availability dependency.
- NFR-U0-HA-02: raw run directories are append-only and separated from CSE/PD
  application data, so cluster cleanup cannot delete evidence.
- NFR-U0-HA-03: rerun creates a new run identity. It never edits an earlier
  sealed result or silently resumes a different profile/dataset.
- NFR-U0-HA-04: before/after topology health and process identity are required;
  a disconnected/restarted process during measurement rejects the run unless
  the profile explicitly models and proves that fault.

## Maintainability and Testability

- NFR-U0-MNT-01: use Python 3 standard library and repository JSON conventions;
  no new runtime package or credential SDK is required for offline validation.
- NFR-U0-MNT-02: pure validation functions accept dictionaries/paths and return
  issue lists, enabling isolated unit tests without AWS, SSH, or live clusters.
- NFR-U0-MNT-03: every contract rule has one positive and at least one negative
  test; secret-shaped fields and pass-flag forgery have explicit tests.
- NFR-U0-MNT-04: public schemas have a major/minor version and concise field
  documentation. Breaking changes require a new major.
- NFR-U0-MNT-05: scripts follow `scripts/MAINTAINER_GUIDE.md`: explicit env,
  immutable artifacts, benchmark fidelity, atomic writes, and reproducibility.

## Observability

- NFR-U0-OPS-01: every qualification summary records input hashes, rule IDs,
  pass/fail, ratios, query/profile identity, and stable rejection reasons.
- NFR-U0-OPS-02: live collection captures QPS, P50/P90/P95/P99/max, rows,
  errors, retries, reconnects, CPU, RSS, store/peer/Region health, index/row
  lookup, cache, participant, RPC, and fallback evidence.
- NFR-U0-OPS-03: metric labels are fixed enums for topology role, query,
  operator, and outcome; no wallet/token/table/Region/customer identity label.

## Compatibility

- NFR-U0-COMP-01: hbx-web3 source, binary, parameter pools, SQL templates, Go
  toolchain, CSE/TiDB/TiKV/PD/TiProxy binaries, configs, schema, dataset, and
  evidence versions are exact inputs.
- NFR-U0-COMP-02: the candidate schema contract expresses MySQL/TiDB logical
  types and local secondary indexes; Databend cluster-key syntax is reference
  source context only.
- NFR-U0-COMP-03: current CSE inability to parse/execute the 50-column Web3
  schema is reported as a capability gap pending U4-U6, not transformed into a
  different query or false benchmark result.
