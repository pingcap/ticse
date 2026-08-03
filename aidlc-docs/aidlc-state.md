# AI-DLC State Tracking

## Project Information

- **Project Type**: Brownfield
- **Start Date**: 2026-08-03T08:58:02Z
- **Current Stage**: CONSTRUCTION - U0 Web3 Live Qualification
- **Risk Level**: Critical
- **Target Maturity**: Beta production readiness

## Workspace State

- **Existing Code**: Yes
- **Primary Language**: Rust
- **Build System**: Cargo workspace and Make
- **Source Files Observed**: 1,395 Rust files
- **Reverse Engineering Needed**: Yes
- **Workspace Root**: `/Users/chenhuansheng/Documents/GitHub/db9-ai/table-group-m1-cloud-storage-engine`

## Related Workspaces

- TiDB: `/Users/chenhuansheng/Documents/GitHub/db9-ai/tidb`
- TiProxy: `/Users/chenhuansheng/Documents/GitHub/db9-ai/table-group-m1-tiproxy`
- go-tpc: `/Users/chenhuansheng/Documents/GitHub/db9-ai/table-group-m1-go-tpc`
- hbx-web3: `/Users/chenhuansheng/Documents/GitHub/dbsid/hbx-web3`

## Code Location Rules

- **Application Code**: Workspace root, never under `aidlc-docs/`
- **Documentation**: `aidlc-docs/`
- **Feature Commits**: One signed-off commit per migrated feature
- **Benchmark Evidence**: Checked-in summaries plus immutable remote evidence paths and hashes

## Extension Configuration

| Extension | Enabled | Decided At |
| --- | --- | --- |
| Security baseline | Yes | Workspace Detection; required by the explicit production-readiness target |

## Stage Progress

### INCEPTION

- [x] Workspace Detection
- [x] Reverse Engineering
- [x] Requirements Analysis
- [x] Workflow Planning
- [x] Application Design
- [x] Units Generation

### CONSTRUCTION

- [ ] Web3 benchmark profile and evidence gate (offline U0 instrument complete;
  matched live evidence waits for dataset access and U4-U6 capability)
- [x] U1 transaction protocol functional design (versioned identities,
  participant commands, outcomes, recovery vocabulary, and state rules)
- [x] U1 transaction protocol NFR requirements (correctness, performance,
  bounds, reliability, security, compatibility, and native tech stack)
- [x] U1 transaction protocol NFR design (admission, identity, replay,
  certainty, redaction, local adapter, codecs, and logical components)
- [x] U1 transaction protocol infrastructure design (pinned dependencies,
  private RPC, four-host validation, rollout, rollback, and evidence)
- [x] U1 transaction protocol code planning (16-step cross-repository
  implementation, test, benchmark, and signed-commit sequence)
- [ ] Distributed transaction feature unit
- [ ] Parser, planner, optimizer, and instance plan-cache feature units
- [ ] Online DDL and Rust worker feature units
- [ ] Lightning, IMPORT INTO, DFX, and global-sort feature units
- [ ] Build and Test

### OPERATIONS

- [ ] Beta production-readiness gates

## Current Status

- **Lifecycle Phase**: CONSTRUCTION
- **Current Stage**: U0 Web3 Live Qualification
- **Last Completed**: U0 Web3 Code Generation Step 4 on 2026-08-03T12:52:41Z;
  runner publication and CSE contract verification pass; U1 remains paused
- **Reverse Engineering Artifacts**: `aidlc-docs/inception/reverse-engineering/`
- **Requirements Artifacts**: `aidlc-docs/inception/requirements/`
- **Execution Plan**: `aidlc-docs/inception/plans/execution-plan.md`
- **Application Design Artifacts**: `aidlc-docs/inception/application-design/`
- **Unit Artifacts**: `aidlc-docs/inception/application-design/unit-of-work*.md`
- **Next Step**: Refresh the short-lived prefix-scoped AWS credential,
  materialize the exact Web3 dataset, then run matched baseline/candidate
  evidence
- **U1 Kvproto Pin**:
  `8a3d9d56c2bb32a24e858af8a2628a6f152e9e79`
- **U0 Status**: Offline contract, schema, validator, runner, focused tests,
  published hbx commit, and pinned source/binary hashes are complete; no 10x
  result is claimed. Final live qualification remains open.
- **U1 Status**: Paused after Step 4; not part of the current narrowed goal.
- **Status**: In progress
