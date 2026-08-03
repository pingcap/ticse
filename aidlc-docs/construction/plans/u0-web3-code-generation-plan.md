# U0 Web3 Code Generation Plan

## Context and Traceability

- Unit: U0 Web3 Profile and Locality Evidence.
- Requirements: FR-WEB3-001..010, NFR-PERF-001, NFR-PERF-004,
  NFR-SEC-001..003, NFR-OPS-001..003, NFR-COMP-001..003.
- Dependencies: current Table Group benchmark harness; hbx-web3 commit
  `a511cf98079594833ad88d475138d661d55aedb7`; U4-U6 later provide live CSE
  schema/SQL/operator capabilities.
- Application code locations: `scripts/table-group-m1/web3/` and
  `scripts/table-group-m1/tests/test_web3_harness.py`; documentation summaries
  remain under `aidlc-docs/construction/u0-web3/code/`.
- No credentials, DSNs, or AWS SDK calls are added to repository code.

## Generation Steps

- [x] Read workspace state, U0 design artifacts, script maintainer guide, and
  existing benchmark harness patterns.
- [x] Create `scripts/table-group-m1/web3/manifest.json` with source, binary,
  dataset, schema, query, topology, evidence, and threshold contracts.
- [x] Create `scripts/table-group-m1/web3/schema-contract.sql` with the
  MySQL/TiDB logical 50-column schema and local secondary-index definitions.
- [x] Create `scripts/table-group-m1/web3/web3_harness.py` with pure bounded
  contract, manifest, profile, result, locality, and qualification validators.
- [x] Create `scripts/table-group-m1/tests/test_web3_harness.py` covering valid
  fixtures and negative security/correctness/threshold cases.
- [x] Add a reproducible U0 run/verification section to
  `scripts/table-group-m1/README.md` without claiming benchmark completion.
- [x] Add code summary under `aidlc-docs/construction/u0-web3/code/`.
- [x] Run targeted Python tests, shell/JSON checks, and source/binary contract
  verification; verify no duplicate or credential-bearing files.
- [x] Mark every generation step complete and prepare the separate signed-off
  U0 feature commit.

## Implementation Constraints

1. Python validators use only the standard library, return stable issue codes,
   and never trust supplied pass flags or ratios.
2. JSON output is canonical and written atomically. Raw evidence remains outside
   the application data directories.
3. The harness must reject changed hbx-web3 SQL or parameters and must not alter
   client transaction semantics.
4. Missing credentials, live CSE Web3 support, or missing locality metrics are
   explicit rejected/blocked states, never a synthetic zero or pass.
5. Tests use temporary files and no network/AWS/SSH. Live collection commands
   are documentation-only integration inputs in this unit.

The standing autonomous instruction is the approval for this code plan. It does
not waive targeted tests, security checks, or the later live evidence gate.
