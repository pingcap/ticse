# U0 Web3 Business Logic Model

## Qualification Lifecycle

The harness advances an immutable qualification run through the following
states. Every state transition verifies its own inputs; later evidence cannot
retroactively repair an invalid earlier state.

1. **Contract Frozen**: source commit/files, binary build recipe/hash, query
   SQL, parameter pools, query profile, dataset expectations, schema, topology,
   counters, thresholds, and evidence schema are versioned.
2. **Source Verified**: hbx-web3 repository commit and tracked-file hashes match
   the contract; the reproducible Linux binary hash matches.
3. **Dataset Verified**: a sanitized S3 object manifest has exactly 303 unique
   objects under the exact prefix and totals 21,250,837,292 bytes. Its canonical
   hash is retained.
4. **Schema Verified**: baseline and candidate expose equivalent columns,
   types, NULL behavior, rows, secondary indexes, statistics, and query-visible
   semantics. Candidate placement proves table/index ownership in one fragment.
5. **Topology Admitted**: baseline and candidate process counts, replicas,
   TiProxy entry, stores, Regions, peers, leaders, versions, binaries, config,
   resources, and health match the contract.
6. **Correctness Verified**: same seed/parameter stream and prepared SQL produce
   identical complete ordered rows, types, NULLs, and errors for Q1/Q2/flex.
7. **Measurement Sealed**: separate Q1/Q2/flex runs contain valid warmup,
   duration, request, error, latency, CPU/RSS, locality/fanout, and health
   evidence with immutable input hashes.
8. **Qualified or Rejected**: Q1 and Q2 each independently satisfy at least 10x
   QPS, no P99 regression, exact correctness, zero candidate remote row-lookup
   fallback, and all health/resource gates. Flex is required evidence but not a
   substitute for either primary query.

The harness never infers a missing state from filenames, timestamps, or a
successful client exit code.

## Contract Verification Flow

1. Read a bounded JSON contract and reject unknown major versions or fields
   needed for safety.
2. Resolve source and binary paths supplied by the operator; credentials and
   DSNs are never contract fields.
3. Verify git HEAD, clean tracked source state, exact file hashes, parameter
   counts/uniqueness/format, and Linux binary SHA-256.
4. Parse the source templates to verify `SELECT *`, placeholders, filters,
   order, and `LIMIT ?` remain exact.
5. Materialize canonical, redacted verification output atomically.

## Dataset Manifest Flow

1. Accept S3 listing input as a local JSON document produced by an authenticated
   external command; never run credentials through verbose logging.
2. Validate every key is a relative suffix below the exact prefix, is unique,
   has a positive bounded size, and contains no credential metadata.
3. Sort by key, canonicalize the object/size/etag-or-checksum tuple, and compute
   object count, total bytes, and SHA-256.
4. Reject count/byte mismatch before import starts.
5. Store only sanitized object identity and integrity metadata in evidence.

## Matched Result Flow

1. Load one baseline and one candidate run summary for the same query/profile.
2. Verify source, binary, dataset, schema, query profile, seed, topology, and
   measurement hashes match the frozen contract.
3. Require successful requests, zero workload/query errors, valid latency
   percentiles, and a positive measured duration.
4. Verify correctness evidence reports complete ordered-row equality.
5. Verify baseline fanout and candidate locality counters are internally
   consistent; candidate remote row lookup/fallback must be zero.
6. Verify pre/post topology health, CPU profiles, and RSS evidence exist and
   pass bounds.
7. Compute QPS speedup and P99 ratio from raw numeric fields, never from report
   prose.
8. Emit a rejected summary with all issues or a passed summary with exact
   source/evidence hashes.

## Failure Behavior

- Invalid/missing evidence accumulates deterministic operator-facing issues and
  produces no passing summary.
- Unknown versions, duplicate object keys, non-finite metrics, negative
  counters, mismatched profiles, or secret-shaped fields fail closed.
- Partial output is written to a temporary file and atomically replaced only
  after validation succeeds.
- Existing immutable evidence is never edited in place.
- Credential expiry blocks dataset/run stages but does not weaken their gates
  or block offline contract tests.
