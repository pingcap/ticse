# U0 Web3 Live Qualification Code Generation Plan

This plan is the single source of truth for the narrowed Web3 goal. It keeps
the frozen Q1/Q2/flex SQL, `SELECT *`, random-address semantics, and `LIMIT 100`
unchanged while completing the benchmark driver and live evidence path.

## Unit Context

- **Requirements**: FR-WEB3-001..010 and the matched 10x QPS, non-regressed
  P99, exact correctness, zero remote row-lookup RPC, and CPU-profile gates.
- **Source workspaces**: `dbsid/hbx-web3` for the client and this CSE worktree
  for the contract, candidate capability, harness, evidence, and report.
- **Dataset**: exactly 303 objects and 21,250,837,292 bytes below
  `s3://pr20031-web3-copy-154343023214-20260802/lake_export/web3_test_01/`.
- **Commit boundary**: one signed hbx-web3 runner commit, then separate signed
  CSE feature/evidence commits. Credentials and raw row values stay outside
  both repositories.

## Steps

### Step 1: Audit Current Inputs And Runtime

- [x] Verify the frozen hbx source, offline CSE contract, four i4i hosts,
  running-process inventory, local/remote dataset copies, and AWS access.
  Record expired credentials as unavailable rather than fabricating evidence.

### Step 2: Complete The Hbx Matched Runner

- [x] Add explicit per-connection prepared-statement reuse, one deterministic
  finite parameter cycle whose SHA-256 is independent of achieved QPS,
  bounded typed ordered-row hashing, redacted cross-DSN correctness output,
  and focused unit tests. Preserve the exact SQL and prepared parameters.

### Step 3: Pin And Publish Hbx

- [x] Run Go tests, race tests, format/vet, build the exact Linux/amd64 binary,
  inspect outputs, commit with signoff, push the hbx feature branch, and record
  source/binary hashes.

### Step 4: Update And Verify The CSE Contract

- [x] Pin the new hbx commit, required-file hashes, binary hash, parameter
  stream definition, bounded result contract, and cross-DSN correctness mode.
  Update harness tests and keep verification fail closed.

### Step 5: Materialize The Dataset

- [ ] With a valid short-lived prefix-scoped token, sanitize a complete S3
  listing, download to a mode-0700 immutable run root, verify all object
  integrity identities and byte counts, and bind one manifest hash to both
  topologies.

### Step 6: Add The Candidate Web3 Capability

- [ ] Implement only the catalog/parser/plan/operators required by the frozen
  50-column schema and Q1/Q2/flex prepared statements, with local secondary
  index lookup and local row-cache fetches. Add correctness, redaction,
  locality-counter, and no-remote-fallback tests.

### Step 7: Run Matched Baseline And Candidate

- [ ] Import identical data and indexes, stabilize matched statistics, run
  separate Q1/Q2/flex C16 warm-up and 600-second measurements through TiProxy,
  collect correctness, health, RSS, RPC/cache counters, and one CPU profile per
  TiDB/CSE SQL process.

### Step 8: Qualify, Optimize, And Publish

- [ ] Recompute the qualification from raw evidence. If either Q1 or Q2 is
  below 10x, profile and improve the smallest proven bottleneck, then rerun a
  new immutable experiment. Publish only a passing exact result or an explicit
  rejected result with its evidence and remaining gap.

## Completion Rules

- No fixed parameter, reduced projection, direct single-store connection,
  altered SQL, synthetic counter, or partial dataset can satisfy the gate.
- All generated summaries are bounded, canonical, atomic, and free of DSNs,
  credentials, SQL parameter values, keys, and returned row values.
- Each completed checkbox is updated immediately. The standing autonomous
  instruction authorizes progression without another approval pause.
