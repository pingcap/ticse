# U0 Web3 Business Rules

## Source and Binary

- BR-SOURCE-01: hbx-web3 commit is exactly
  `9fafe03124065d870afc4bb8fc5c7ca9577b0148`.
- BR-SOURCE-02: tracked query source, tests, Go modules, and both parameter
  files match declared SHA-256 values.
- BR-SOURCE-03: wallet and token pools each contain exactly 200 unique lowercase
  `0x` plus 40-hex-character values.
- BR-SOURCE-04: Linux binary is built with the declared Go version and exact
  `GOOS`, `GOARCH`, `CGO_ENABLED`, `-trimpath`, `-buildvcs`, and linker flags;
  its SHA-256 must match.
- BR-SOURCE-05: tracked source modifications fail verification. Untracked
  historical result directories are excluded from the source hash contract.

## Dataset

- BR-DATA-01: bucket is
  `pr20031-web3-copy-154343023214-20260802`; prefix is exactly
  `lake_export/web3_test_01/`.
- BR-DATA-02: sanitized manifest contains exactly 303 unique objects totaling
  exactly 21,250,837,292 bytes.
- BR-DATA-03: each object key is under the prefix and each size is a positive
  integer within configured evidence bounds.
- BR-DATA-04: manifest excludes credentials, signed URLs, headers, owner IDs,
  and arbitrary metadata.
- BR-DATA-05: the canonical sanitized manifest SHA-256 is bound to every import
  and benchmark run.

## Query Profile

- BR-QUERY-01: Q1, Q2, and flex use the exact hbx-web3 prepared SQL templates.
- BR-QUERY-02: projection is `all` (`SELECT *`); `keys` or custom projection is
  never authoritative evidence.
- BR-QUERY-03: platform ID is 14, limit is 100, concurrency is exactly 16,
  seed is 20260803, warmup is 20 iterations per worker, measurement is 600
  seconds per query, and per-query timeout is 120 seconds.
- BR-QUERY-04: Q1 and Q2 run separately. `both` and simultaneous multi-process
  runs are diagnostics only.
- BR-QUERY-05: random parameters use the embedded pools and seed. Fixed
  parameters are diagnostics only.
- BR-QUERY-06: the application SQL, parameter order, transaction semantics,
  result projection, and ordering cannot be rewritten for candidate advantage.
- BR-QUERY-07: every worker prepares once per connection and reuses the
  statement; each result binds the 200-entry pool and deterministic
  4,096-entry cycle to the parameter-stream SHA-256.

## Schema and Placement

- BR-SCHEMA-01: source has exactly 100,000,000 rows and the declared 50-column
  schema; type/NULL compatibility is validated explicitly.
- BR-SCHEMA-02: baseline and candidate operate on logically identical rows and
  local secondary-index definitions. Databend cluster-key DDL is not reused as
  a MySQL/TiDB schema substitute.
- BR-SCHEMA-03: Q1 index starts with `platform_id, wallet_address` and provides
  the required `last_active_time DESC` order; Q2/flex index starts with
  `platform_id, token_address` and provides their required balance/time order.
- BR-SCHEMA-04: candidate row and all local secondary indexes belong to one
  unsplittable Table Group fragment. Schema evidence records the exact catalog,
  Table Group, fragment, and Region generations.
- BR-SCHEMA-05: statistics generation and analyze state are matched and pinned.

## Topology and Correctness

- BR-TOPO-01: baseline is one PD, one TiProxy, three TiDB, three TiKV, three
  replicas; candidate is one PD, one TiProxy, three CSE, zero TiDB/TiKV, three
  replicas.
- BR-TOPO-02: client connects through TiProxy for both topologies.
- BR-TOPO-03: every store/peer is healthy before and after measurement; missing,
  down, pending peers or unresolved operators reject the run.
- BR-CORRECT-01: same deterministic parameter stream compares complete ordered
  rows, values, types, NULLs, and errors.
- BR-CORRECT-02: zero mismatches and zero compare errors are required for all
  three query families.

## Performance and Locality

- BR-PERF-01: Q1 candidate QPS divided by baseline QPS is at least 10.0.
- BR-PERF-02: Q2 candidate QPS divided by baseline QPS is at least 10.0.
- BR-PERF-03: candidate P99 is no greater than baseline P99 for each primary
  query.
- BR-PERF-04: flex performance/correctness is reported but cannot compensate
  for a failing Q1 or Q2.
- BR-LOCAL-01: evidence reports index entries, table row lookups, rows returned,
  local cache hits/misses, participants, Region/RPC fanout, and remote fallback.
- BR-LOCAL-02: candidate remote row-lookup RPCs and remote execution fallbacks
  are exactly zero in the local fragment profile.
- BR-LOCAL-03: counters are monotonic, nonnegative, bounded, and internally
  consistent with request/result counts.

## Evidence and Security

- BR-EVIDENCE-01: raw evidence is append-only and outside application data
  directories; checked-in summaries contain hashes and redacted immutable
  paths, not credentials or DSNs.
- BR-EVIDENCE-02: each measured CSE/TiDB process has a CPU profile and RSS
  sample window covering measurement.
- BR-EVIDENCE-03: summaries are generated from machine-readable inputs and list
  every rejection issue; prose is not input evidence.
- BR-SECURITY-01: credential files/tokens are read only by explicitly authorized
  external setup commands and never copied into logs, JSON, command metadata,
  or source.
- BR-SECURITY-02: profile/status endpoints are private and authenticated for
  production qualification; benchmark-only private security-group access does
  not prove product authorization.
