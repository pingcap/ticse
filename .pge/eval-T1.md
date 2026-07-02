# T1 Evaluation — Wire EtcdWitnessStorage into GlobalContext

**Evaluator**: Independent validator (did NOT write this code)
**Date**: 2025-01-24

## Acceptance Criteria

### L1 — Structural

#### ✅ Criterion 1: `RaftBatchSystem` has field + setter for witness_storage

**Evidence** (`components/rfstore/src/store/store_fsm.rs`):
- Line 112: `witness_storage: Option<Arc<dyn witness_storage::WitnessStorage>>` — field on `RaftBatchSystem`
- Line 131: Initialized to `None` in `new()`
- Lines 143-145: `pub fn set_witness_storage(&mut self, storage: Arc<dyn witness_storage::WitnessStorage>)` — public setter
- Line 1061: `GlobalContext` also has `pub(crate) witness_storage: Option<Arc<dyn witness_storage::WitnessStorage>>`

Verified: field exists, setter exists, both properly typed.

#### ✅ Criterion 2: Production startup path creates `EtcdWitnessStorage` from PD endpoints

**Evidence** (`components/cloud_server/src/tikv_server.rs`, lines 1019-1029):
```rust
// Wire witness storage into the raft batch system before spawning.
if let Some(witness_storage) =
    rfstore::store::witness_storage::create_etcd_witness_storage(&self.config.pd.endpoints)
{
    self.system
        .as_mut()
        .unwrap()
        .set_witness_storage(witness_storage);
}
```

`create_etcd_witness_storage` (witness_storage.rs line 150) takes `&[String]` (PD endpoints), connects to etcd, and wraps it in `EtcdWitnessStorage`. The result is wired into the batch system via `set_witness_storage`.

Verified: production path creates etcd-backed witness storage from PD endpoints.

#### ✅ Criterion 3: Test code can use InMemoryWitnessStorage

**Evidence**:
- `components/rfstore/src/store/tests/mod.rs` line 214: `witness_storage: None,` — the `GlobalContext` in test harness includes the field, initialized to `None`. Tests can set it to `InMemoryWitnessStorage` if needed.
- `components/rfstore/src/store/witness_storage.rs` contains extensive unit tests (lines 212+) using `InMemoryWitnessStorage::new()` — verifying load, cas_save, delete, and Witness::process integration.

Verified: test harness has the field; `InMemoryWitnessStorage` is defined and used in unit tests.

### L2 — Behavioral

#### ✅ Criterion 4: `cargo check --package rfstore` passes

```
$ cargo check --package rfstore
...
Finished `dev` profile [unoptimized + debuginfo] target(s) in 0.44s
```

Only pre-existing warnings from generated `raft-proto` crate (mutable static refs). No errors.

Verified: compiles successfully.

#### ✅ Criterion 5: `cargo check --package cloud_server` passes

```
$ cargo check --package cloud_server
...
Finished `dev` profile [unoptimized + debuginfo] target(s) in 0.47s
```

Only pre-existing warnings from dependencies (`raft-proto`, `encryption_export`). No errors.

Verified: compiles successfully.

#### ✅ Criterion 6: `spawn()` uses `self.witness_storage.take()` instead of hardcoded `None`

**Evidence** (`components/rfstore/src/store/store_fsm.rs`, line 290):
```rust
witness_storage: self.witness_storage.take(),
```

Inside `spawn()`, the `GlobalContext` is constructed with `self.witness_storage.take()` — not hardcoded `None`.

Verified: uses `.take()` pattern, transferring any previously-set storage.

## Additional Checks

#### ✅ Does `create_etcd_witness_storage` gracefully handle connection failure?

**Evidence** (`witness_storage.rs`, lines 150-158):
```rust
pub fn create_etcd_witness_storage(endpoints: &[String]) -> Option<Arc<dyn WitnessStorage>> {
    match block_on(etcd_client::Client::connect(endpoints, None)) {
        Ok(client) => Some(Arc::new(EtcdWitnessStorage::new(client))),
        Err(e) => {
            warn!("failed to connect to etcd for witness storage; witness mode disabled"; "err" => ?e);
            None
        }
    }
}
```

Returns `None` on connection failure with a warning log. Does NOT panic. The calling code in `tikv_server.rs` uses `if let Some(...)`, so `None` is handled gracefully — the server continues without witness storage.

Verified: graceful degradation, no panic.

#### ✅ Is the etcd client created from PD endpoints correctly?

**Evidence**: `etcd_client::Client::connect(endpoints, None)` is called with `&self.config.pd.endpoints` (`&[String]`). This is the standard etcd client connection API, using the same PD endpoints already configured for the server. The `None` second argument means no extra connect options (acceptable default).

Verified: etcd client correctly created from PD endpoints.

#### ✅ Is `set_witness_storage` called before `spawn()` in the startup sequence?

**Evidence** (startup sequence in `tikv_server.rs` and `node.rs`):

1. **tikv_server.rs lines 1023-1029**: `self.system.set_witness_storage(witness_storage)` called
2. **tikv_server.rs line 1031**: `self.system.take().unwrap()` — system moved into `Node::new()`
3. **node.rs line 403**: `self.system.spawn(...)` called during `node.start()` (called later at tikv_server.rs line 1143)

The setter is called on the system **before** it's moved into `Node`, and `spawn()` happens later during `node.start()`. The doc comment on `set_witness_storage` (lines 139-141) explicitly states: "Must be called before `spawn()`."

Verified: correct ordering — setter before spawn.

## Summary

| # | Criterion | Result |
|---|-----------|--------|
| 1 | RaftBatchSystem field + setter | ✅ PASS |
| 2 | Production path creates EtcdWitnessStorage | ✅ PASS |
| 3 | Test code can use InMemoryWitnessStorage | ✅ PASS |
| 4 | `cargo check --package rfstore` | ✅ PASS |
| 5 | `cargo check --package cloud_server` | ✅ PASS |
| 6 | `spawn()` uses `.take()` not `None` | ✅ PASS |
| — | Graceful connection failure handling | ✅ PASS |
| — | Etcd client from PD endpoints | ✅ PASS |
| — | set_witness_storage before spawn | ✅ PASS |

**Overall Verdict: ✅ PASS — 6/6 acceptance criteria fully met, all additional checks passed.**

### Notes
- The code quality is clean: doc comments on public APIs, graceful degradation design, consistent with existing patterns.
- One minor observation: `create_etcd_witness_storage` uses `block_on` for the etcd connect, which is acceptable at startup but blocks the calling thread. This is fine for a startup path.
- The test harness in `tests/mod.rs` initializes `witness_storage: None` rather than an `InMemoryWitnessStorage` instance. This is acceptable since `InMemoryWitnessStorage` is available and used in dedicated unit tests within `witness_storage.rs`.