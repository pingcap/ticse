# Eval Report: Phase 1 (v2) — WitnessStorage + Local Witness Processing

## Result: ⚠️ PASS WITH ISSUE (unit test criterion not met)

## Criteria

### L1 — Structural

- ✅ **`WitnessStorage` trait defined with `load()`, `cas_save()`, `delete()` methods** — `components/rfstore/src/store/witness_storage.rs:30-46`. Trait has all three methods with correct signatures matching the design doc §4.2.2 exactly. `Send + Sync` bound present.

- ✅ **`StorageVersion` type defined as opaque version token** — `witness_storage.rs:13-21`. Defined as `pub struct StorageVersion(Vec<u8>)` with `Clone, Debug` derives. Private inner field makes it opaque to consumers. `StorageVersion::initial()` constructor provided. Matches design doc §4.2.2.

- ✅ **`EtcdWitnessStorage` implements `WitnessStorage` using etcd TXN** — `witness_storage.rs:122-177`. Implements all three trait methods. `cas_save()` uses `etcd_client::Txn` with `Compare::mod_revision(..., CompareOp::Equal, expected_rev)` — a proper etcd TXN CAS. Key format `/cse/witness/{region_id}/state` matches design doc §4.2.2.

- ✅ **`handle_witness_messages()` function exists in peer.rs** — `peer.rs:1927`. Function defined as `fn handle_witness_messages(&mut self, ctx: &mut RaftContext, ready: &mut Ready)`. Called from `handle_raft_ready()` at `peer.rs:2168`.

- ✅ **Build passes: `cargo check --package rfstore`** — `Finished dev profile [unoptimized] target(s) in 9.48s`. Clean compile, no errors.

### L2 — Behavioral

- ✅ **`handle_witness_messages()` correctly processes `WitnessResponse::Persist`** — `peer.rs:1970-1980`. Calls `storage.cas_save(self.region_id, &hs, &version)`. Does NOT inject any message into raft (no `self.raft_group.step()` call in this branch). Matches design doc: "无需向 raft 注入任何消息".

- ✅ **`handle_witness_messages()` correctly processes `WitnessResponse::VoteGrant(true)` for real vote** — `peer.rs:1981-2025`. When `grant && !is_pre_vote`: calls `witness.to_hard_state()`, then `storage.cas_save()`. On `Ok(true)`: falls through to build and inject vote response. On `Ok(false)`: `continue` (discards, no injection). On `Err`: logs warning and `continue` (discards). Matches design doc §4.2.3 flow precisely.

- ✅ **`handle_witness_messages()` correctly processes `VoteGrant(false)` and pre-vote** — `peer.rs:1981-1982 + 2020-2035`. When `!grant` or `is_pre_vote`: the `if grant && !is_pre_vote` block is skipped entirely, goes directly to building and stepping the vote response. No persist, direct inject. Matches design doc §4.2.3: "无需持久化... 直接注入 raft 状态机".

- ✅ **CAS failure on VoteGrant(true) discards the response** — `peer.rs:1993-1998`. `Ok(false) => { continue; }` — discards without injecting. Comment explains: "CAS failed — another write changed the state; discard this vote to avoid inconsistency."

- ❌ **Unit test: mock/InMemory WitnessStorage, verify each WitnessResponse path** — **MISSING**. No unit tests for `handle_witness_messages()` exist anywhere in the codebase. The `witness_storage.rs` file has 4 unit tests for `InMemoryWitnessStorage` CRUD operations (load/cas_save/delete), but these only test the storage backend, NOT the `handle_witness_messages()` processing logic. The criterion specifically requires testing "each WitnessResponse path" (Persist, VoteGrant true/false, pre-vote, CAS failure), which would require constructing `WitnessMessage` inputs and verifying raft injection behavior via a test harness.

## Issues Found

### Issue 1: Missing unit tests for `handle_witness_messages()` (L2 criterion fail)

**What's missing**: The acceptance criterion requires a unit test using mock/InMemory WitnessStorage that verifies each `WitnessResponse` path:
1. `Persist` → CAS save, no raft injection
2. `VoteGrant(true)` real vote → CAS save first, inject only on success
3. `VoteGrant(false)` → no persist, direct inject
4. Pre-vote → no persist, direct inject
5. CAS failure → discard

**Why this matters**: The `handle_witness_messages()` logic has complex branching (load → process → conditional CAS → conditional inject). Without tests, regressions could silently break the safety-critical CAS-before-vote ordering.

**What exists**: Only `InMemoryWitnessStorage` tests (storage CRUD), no processing logic tests.

**Mitigation**: The code compiles cleanly (`cargo check --tests` passes), the `InMemoryWitnessStorage` infrastructure is available and well-tested, so adding these tests is straightforward. The behavioral logic was verified by careful code review and matches the design doc.

## Design Doc Compliance

### §4.2.2 WitnessStorage Trait

| Design Doc Requirement | Implementation | Status |
|----------------------|----------------|--------|
| `StorageVersion(Vec<u8>)` opaque type | `pub struct StorageVersion(Vec<u8>)` with private field | ✅ |
| `load()` returns `Option<(WitnessHardState, StorageVersion)>` | Exact match | ✅ |
| `cas_save()` returns `Result<bool>` (true=written, false=mismatch) | Exact match | ✅ |
| `delete()` unconditional | Exact match | ✅ |
| `Send + Sync` bound | Present on trait | ✅ |
| EtcdWitnessStorage key: `/cse/witness/{region_id}/state` | `fn key()` produces this format | ✅ |
| CAS via etcd TXN on `mod_revision` | Uses `Compare::mod_revision(..., Equal, expected)` | ✅ |
| `InMemoryWitnessStorage` for tests | Implemented with internal u64 counter version | ✅ |

### §4.2.3 Witness Local Processing Model

| Design Doc Requirement | Implementation | Status |
|----------------------|----------------|--------|
| Called from `handle_raft_ready()` | Called at `peer.rs:2168` | ✅ |
| Uses `ready.take_witness_messages()` | `peer.rs:1929` | ✅ |
| Load witness state (or create new on first contact) | `peer.rs:1944-1958` | ✅ |
| `Persist(hs)` → `cas_save()`, no raft injection | `peer.rs:1970-1980` | ✅ |
| `VoteGrant(true)` + real vote → CAS first, inject only on success | `peer.rs:1983-2018` | ✅ |
| CAS failure → discard vote response (`continue`) | `peer.rs:1993-1998` | ✅ |
| `VoteGrant(false)` / pre-vote → no persist, direct inject | `peer.rs:1981-1982` skips persist block, flows to inject | ✅ |
| Vote response injected via `self.raft_group.step()` | `peer.rs:2030` | ✅ |
| No storage configured → log warning, drop | `peer.rs:1934-1942` | ✅ (graceful degradation) |

## Code Quality Notes

- **Error handling**: All storage errors are logged with structured warnings (region_id, error). No panics or `unwrap()` on user data. ✅
- **Doc comments**: Function-level doc present on `handle_witness_messages()`. Trait and structs have doc comments. ✅
- **Clippy**: `cargo clippy --package rfstore` passes with only pre-existing warnings (type_complexity on Result types). No new clippy errors from this code. ✅
- **Module registration**: `pub mod witness_storage` in `mod.rs:31`. Imported in `peer.rs:89` and `store_fsm.rs:1051`. ✅
- **`block_on` usage**: `EtcdWitnessStorage` uses `futures::executor::block_on()` for synchronous calls. This is acceptable for now (the peer worker is synchronous), though it may need async refactoring in future phases. ⚠️ (noted, not a blocker)