# Task T1: Wire EtcdWitnessStorage into GlobalContext

## Context
The `EtcdWitnessStorage` implementation exists in `components/rfstore/src/store/witness_storage.rs` but is never instantiated in production. `GlobalContext.witness_storage` is always `None`, so witness messages are dropped in production.

The startup chain is:
1. `components/cloud_server/src/tikv_server.rs` — `init_servers()` creates the TikvServer with `config.pd.endpoints` and `pd_client`
2. `components/cloud_server/src/node.rs` — `Node::start()` calls `self.system.spawn(...)` 
3. `components/rfstore/src/store/store_fsm.rs` — `RaftBatchSystem::spawn()` creates `GlobalContext { witness_storage: None, ... }`

PD endpoints are available at `config.pd.endpoints` (Vec<String>).

## What to Implement

### Step 1: Add witness_storage to RaftBatchSystem

The `RaftBatchSystem` struct should hold an `Option<Arc<dyn WitnessStorage>>` that gets passed to `GlobalContext` during `spawn()`. This allows the caller (tikv_server.rs) to set it before calling `spawn()`.

Read the `RaftBatchSystem` struct definition and `spawn()` method first. The cleanest approach is likely:
- Add a field `witness_storage: Option<Arc<dyn witness_storage::WitnessStorage>>` to `RaftBatchSystem`
- Add a setter method like `set_witness_storage(&mut self, storage: Arc<dyn WitnessStorage>)`
- In `spawn()`, use `self.witness_storage.take()` instead of `None` when constructing `GlobalContext`

### Step 2: Create EtcdWitnessStorage at startup

In `tikv_server.rs::init_servers()` (or wherever the system is set up before `node.start()`):
1. Get PD endpoints from `self.config.pd.endpoints`
2. Create an etcd client: `etcd_client::Client::connect(&endpoints, None)` (use `block_on` or async context)
3. Create `EtcdWitnessStorage::new(client)`
4. Call `system.set_witness_storage(Arc::new(etcd_storage))`

IMPORTANT: If etcd client creation fails, log a warning and continue without witness storage (set to None). This is important for clusters that don't use 2F1A — they should still start fine.

### Step 3: Fix test code

In `components/rfstore/src/store/tests/mod.rs`, the test helper that creates `GlobalContext` sets `witness_storage: None`. Update the test code to optionally set `InMemoryWitnessStorage` for witness-related tests. Look at the existing witness tests to see if they need this.

## Files to Modify
- `components/rfstore/src/store/store_fsm.rs` — RaftBatchSystem struct + spawn() + GlobalContext construction
- `components/cloud_server/src/tikv_server.rs` — Create EtcdWitnessStorage at startup
- `components/cloud_server/src/node.rs` — May need to pass witness_storage if the system field approach doesn't work
- `components/rfstore/src/store/tests/mod.rs` — Test helper update (if needed)

## Key Code References

### RaftBatchSystem struct (store_fsm.rs):
```rust
// Search for: pub struct RaftBatchSystem
// It should have fields like router, system etc.
```

### spawn() method (store_fsm.rs):
```rust
// Search for: pub fn spawn(
// Around line 140-280, it creates GlobalContext
// Line ~280: witness_storage: None,
```

### etcd client creation pattern (from native_br/src/restore.rs):
```rust
let mut etcd_client = etcd_client::Client::connect(&config.pd.endpoints, Some(option)).await...;
```

### tikv_server.rs init_servers (around line 758+):
```rust
// The system is available as self.system.as_mut().unwrap()
// PD endpoints: self.config.pd.endpoints
```

## Verification
```bash
cargo check --package rfstore
cargo check --package cloud_server
```

## Rules
1. READ BEFORE WRITE — read RaftBatchSystem struct and spawn() before modifying
2. BUILD MUST PASS — `cargo check --package rfstore` must succeed
3. Do NOT panic on startup if etcd is unreachable — graceful fallback to None
4. Follow existing code patterns
5. Output DONE: <file list> when complete