# U0 Web3 Functional Design Plan

## Inputs and Decisions

- [x] Load U0 definition, requirement map, hbx-web3 source at `a511cf9`, source
  table schema, current Table Group harness, and script maintainer rules.
- [x] Freeze authoritative queries as separate Q1, Q2, and flex prepared
  `SELECT *` executions with platform 14, limit 100, concurrency 16, and one
  deterministic parameter stream per seed.
- [x] Separate contract verification from runtime qualification. The harness
  can pass source/profile/schema validation before data exists, but cannot emit
  a passing performance result without exact dataset, topology, correctness,
  locality, health, profile, and metric evidence.
- [x] Use explicit execution defaults: seed `20260803`, 20 warmup iterations per
  worker, 600-second measurement per query, and 120-second per-query timeout.
  These defaults are versioned and reversible only by creating a new profile.

## Artifacts

- [x] Generate `business-logic-model.md` with verification and qualification
  state transitions.
- [x] Generate `business-rules.md` with source, dataset, schema, query,
  topology, correctness, locality, performance, and evidence rules.
- [x] Generate `domain-entities.md` with versioned manifest and evidence
  entities.
- [x] Validate FR-WEB3-001..010 ownership and security/error boundaries.
- [x] Mark U0 Functional Design complete and advance to NFR Requirements.

No unresolved functional-design question requires another user pause; every
material default is explicit and the standing autonomous instruction applies.
