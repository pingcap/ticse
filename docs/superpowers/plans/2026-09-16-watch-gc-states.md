# WatchGCStates Implementation Plan

> **For agentic workers:** Use superpowers:subagent-driven-development to implement this plan. One implementation agent owns the tightly coupled feature; the controller handles review and final submission.

**Goal:** Implement the approved CSE WatchGCStates design with opt-in startup configuration, conservative reconnects and three-level compatibility.

**Architecture:** One rfstore-owned subscription feeds a shared incremental kvengine cache. Existing compaction consumers retain `get_gc_safe_point`; the PD boundary supplies ordered upsert/removed events and cancellable connections. Polling remains the default and the compatibility path.

**Tech Stack:** Rust, grpcio, futures, existing rfstore worker runtimes, kvproto.

**Spec:** `doc/features/watch_gc_states_design.md`, approved by the user before implementation.

## Global constraints

- Work on current branch `wfxr/watch-gc-states`, baseline `8fa2ea00767d2dba7c71f880378d67c9630c547f`; the user explicitly requests committing to the current branch.
- `raftstore.enable-watch-gc-states = false` by default, startup-only. Starter explicitly enables it. Do not change upstream PD/kvproto protocol or external deployment repositories without scope justification.
- Preserve Watch → GetAll → Legacy capability handling; transient failures reconnect instead of degrading API level.
- Reconnect with initial loading, replacing the old cache generation upon accepting a valid first response; missing ordinary keyspaces use zero.
- Deferred lifecycle events and dynamic unified-keyspace discovery remain documented limitations; do not implement periodic full reconciliation.
- One implementation agent owns source changes. Only one cargo-related command may run at a time; the implementer owns this slot until explicitly handing it back.
- Read applicable AGENTS and relevant MAINTAINER_GUIDEs fully before changes. Preserve all preexisting changes, especially `doc/features/watch_gc_states_draft_comparison.md`.
- Approved test seams are the PD client API, engine safe-point query, PdRunner/store behavior, configuration controller, and actual GC/compaction. Use behavioral red/green cycles where practical.
- Run targeted tests, not the complete workspace suite. Finish with `make format` and warning-free `make clippy`. Commit with `--signoff`; controller owns final commit and two-axis review.

## Task 1: Streaming GC synchronization

This is one feature with sequential vertical slices; each slice has its own test cycle rather than separate parallel implementers.

### Slice A: Protocol and incremental cache

Files: `Cargo.toml`, `Cargo.lock`, `components/pd_client/src/{lib,client}.rs`, `components/txn_types/src/gc_states.rs`, `components/kvengine/src/{engine,prepare,compaction}.rs`, existing relevant tests.

- [x] Select an upstream kvproto revision containing the new `changes` protocol; avoid local/private dependency paths and unrelated upgrades.
- [x] Add a failing behavioral test for ordered upsert/remove and a fresh generation dropping an absent keyspace; preserve null/default/unified resolution.
- [x] Implement transport conversion and a testable PD stream interface with response-header checks, propagated receive errors and no unary stream deadline.
- [x] Implement batched incremental cache updates and full replacement with generation fencing, bounded lock duration, and old-map destruction outside locks.
- [x] Run focused cache/protocol tests and targeted cargo checks. Observe failures before implementing each behavior where compilation permits.

Behavior examples use literal boundaries: independent keyspace 1 at 10, null scope at 30, known unified keyspace 2 resolves to 30, unknown ordinary keyspace resolves to 0; remove keyspace 1 makes it 0; a new generation containing only keyspace 2 must not retain keyspace 1. An obsolete generation must not overwrite a later boundary.

### Slice B: Ownership, configuration and compatibility

Files: `components/rfstore/src/store/{config,store_fsm}.rs`, `components/rfstore/src/store/worker/pd.rs`, narrowly scoped new GC synchronization module if justified, existing PD worker/config tests.

- [x] Add a failing test that disabled startup configuration never starts Watch and enabled configuration receives streamed updates through the engine query seam.
- [x] Implement startup-only opt-in, one cancellable owner, initial and live updates, EOF/error reconnect with jitter and leader refresh.
- [x] Add behavioral cases for Watch-unimplemented → GetAll, both unsupported → Legacy, and ordinary errors never causing capability fallback; verify each case.
- [x] Cover a pending/failed capability probe keeping its current source active, successful takeover fencing delayed polling, and subscription cancellation at shutdown.
- [x] Preserve storage-threshold metrics and label cleanup while avoiding per-event full-map scans. Expose low-cardinality subscription health metrics.
- [x] Run focused rfstore and configuration tests; serialize cargo commands with Slice A.

### Slice C: End-to-end verification and durable guidance

Files: `components/test_pd_client/src/pd.rs`, `components/test_cloud_server/src/cluster.rs`, existing `tests/cloud_engine` and `tests/cloud_engine_failpoints/cases/gc.rs`, relevant maintainer guides and configuration examples.

- [x] Add/adjust controlled stream mocks that do not invent lifecycle events absent from PD; keep direct test cache injection from racing a live watcher.
- [x] Verify streamed advancement reaches real compaction, along with multipart initial loading/reconnect and removed/absent state behavior at the approved seams.
- [x] Verify default config, TOML parsing and explicit rejection of online changes.
- [x] Document the opt-in setting and enduring ownership/recovery invariants concisely; retain explicit deferred limitations.
- [x] Run relevant GC integration/failpoint tests, `make format`, then `make clippy`; resolve source warnings and regressions. The inherited Cargo dependency advisory is recorded below.
- [x] Hand source ownership and cargo slot back to the controller with commands, results and limitations.

## Controller review and submission

- [x] Inspect the complete diff against the fixed baseline, including all new source files.
- [x] Run independent Standards and Spec reviews using code-review; address substantive findings with the same implementation agent.
- [x] Re-run only checks affected by fixes, ensure required final formatting/lint checks remain valid.
- [x] Commit only this task's files with signoff on the current branch, excluding unrelated preexisting files.

## Process rulings

- The accepted spec already defines the test seams, so no repeated seam-approval question is needed.
- Current-branch implementation follows the explicit implement instruction; no new worktree is created.
- Repository targeted-test rules override the skill's generic full-suite instruction.
- Review uses the pinned baseline and explicit spec; an issue-tracker setup is unnecessary for this file-based task.

## Review outcomes

Standards: no unresolved findings. The owner synchronously drops the main task to release network resources even after executor shutdown. Legacy synchronous RPCs run on a fallback-only thread; Store shutdown signals cancellation without waiting for a currently blocking RPC.

Spec: no unresolved findings. Review caught blocking legacy RPCs inside the Watch loop and then nested futures executors in the first repair. Both were reproduced by the same behavioral regression test and fixed with an isolated Tokio thread driver. A real gRPC test additionally exposed initial leader-refresh throttling; refresh is now best effort, while actual RPC errors retain their normal classification.

The user-approved PD lifecycle and new ordinary unified-keyspace TODOs remain deferred. Production Starter deployment configuration and CPU/network/memory benchmarks at Starter scale are outside this repository change and have not been performed. Healthy-stream GetAll suppression and incremental cache mutation have structural and behavioral coverage; no fixed performance improvement is claimed.

## Verification evidence

| Check | Result |
| --- | --- |
| `cargo test -p kvengine --lib gc_` | 47 passed; existing GC semantics and incremental cache coverage |
| `cargo test -p kvengine --lib test_gc_watch_changes_preserve_order_and_fence_old_generations` | Final focused regression passed |
| `cargo test -p rfstore --lib --features testexport gc_` | 22 passed at the initial implementation checkpoint |
| `cargo test -p rfstore --lib --features testexport test_gc_watch_` | All 7 Watch behavior tests passed after legacy isolation and nested-executor fixes |
| `cargo test -p pd_client --lib gc_` | 3 passed |
| `cargo test -p tests --test integrations --features testexport test_gc_watch_reports_unimplemented_on_receive` | Passed against the real Rust gRPC client/server boundary |
| `cargo test -p tests --test cloud_engine_failpoints --features testexport,failpoints gc_safe_point_passing_to_compaction` | Existing polling compaction test passed |
| `cargo test -p tests --test cloud_engine_failpoints --features testexport,failpoints test_gc_watch_safe_point_passing_to_compaction` | Watch live-update compaction test passed |
| `cargo test -p tikv --lib --features testexport config::tests::test_to_config_change` | Startup-only field is rejected by online configuration |
| `cargo test -p tikv --lib --features testexport config::tests::test_config_template_is_valid` | Passed |
| `make format` | Passed again after the final lint correction |
| `make clippy` | Full current-checkout command completed with exit 0 and no source lint diagnostics; environment qualification below |
| `git diff --check` and `git diff --cached --check` | Passed |

Meaningful red/green evidence includes the missing cache/config APIs, shutdown receiver retention, blocked legacy takeover, nested executor panic, and initial leader-refresh throttling. A preliminary rfstore run without `testexport` failed an existing feature-dependent IA interval test; rerunning with the required feature passed.

The first `make clippy` precheck recursively scanned an unrelated old checkout under `.wt/`. No `.wt/` files are tracked in the current repository. The complete command was rerun with `PATH=/tmp/cse-watch-gc-implementation/check-tools:$PATH make clippy`, where the temporary `grep` wrapper executes `/usr/bin/grep --exclude-dir=.wt "$@"`. Repository scripts and the old checkout were not modified; all current-checkout prechecks and Rust Clippy targets ran. Clippy found one new test assertion that violated the repository's `assertions_on_result_states` rule; replacing it with `unwrap_err()` and rerunning formatting and the complete check resolved it.

Cargo still prints its inherited future-compatibility advisory for `nom 2.2.1`; the dependency was not changed. This is separate from source Clippy diagnostics, which are clear. The command output is therefore not literally free of warning-formatted text.
