# Task: Fix Hanging Witness Tests with ConditionalFailingWitnessStorage

## Problem

Three tests in `tests/cloud_engine/rfstore/test_witness.rs` hang indefinitely:
- `test_cascade_failure`
- `test_failing_witness_storage_degradation_fails`
- (intermittently) `test_failing_witness_storage_2f_works`

**Root cause**: `FailingWitnessStorage` always returns errors. During `setup_2f1a_with_failing_witness()`, `must_add_witness()` triggers an AddWitness ConfChange. After the ConfChange is applied, the PD operator keeps retrying because the witness peer (store_id=0, no physical store) is reported as "pending" by the leader. This causes repeated AddWitness proposals. Combined with raft log compaction, this triggers a panic in raft-rs:

```
entries[9:10] is unavailable from storage, raft_id: 1
```

This panic kills store 1's raft worker thread, making the entire cluster unavailable and causing `must_put` to hang forever.

## Solution

Replace `FailingWitnessStorage` with a `ConditionalFailingWitnessStorage` that:
1. Wraps an `InMemoryWitnessStorage` internally
2. Has an `Arc<AtomicBool>` "failure enabled" flag (default: false)
3. When flag is false: delegates to inner InMemoryWitnessStorage (normal operation)
4. When flag is true: returns errors for all operations (like FailingWitnessStorage)
5. Provides an `enable()` method to flip the flag

This allows `setup_2f1a_with_failing_witness()` to complete normally (PD operator finishes because witness storage works during setup), and tests can then call `enable()` to simulate witness storage failure.

## Changes Required

### File: `tests/cloud_engine/rfstore/test_witness.rs`

1. **Remove** the `FailingWitnessStorage` struct (lines ~1008-1027)

2. **Add** `ConditionalFailingWitnessStorage`:
   ```rust
   struct ConditionalFailingWitnessStorage {
       inner: InMemoryWitnessStorage,
       fail: Arc<AtomicBool>,
   }
   
   impl ConditionalFailingWitnessStorage {
       fn new() -> (Self, Arc<AtomicBool>) {
           let fail = Arc::new(AtomicBool::new(false));
           let storage = ConditionalFailingWitnessStorage {
               inner: InMemoryWitnessStorage::new(),
               fail: fail.clone(),
           };
           (storage, fail)
       }
   }
   
   impl WitnessStorage for ConditionalFailingWitnessStorage {
       fn load(&self, region_id: u64) -> rfstore::Result<Option<(WitnessHardState, StorageVersion)>> {
           if self.fail.load(Ordering::Relaxed) {
               return Err(rfstore::Error::Other(box_err!("intentional storage failure")));
           }
           self.inner.load(region_id)
       }
       
       fn cas_save(...) -> ... {
           if self.fail.load(Ordering::Relaxed) {
               return Err(rfstore::Error::Other(box_err!("intentional CAS failure")));
           }
           self.inner.cas_save(region_id, state, expected)
       }
       
       fn delete(...) -> ... {
           if self.fail.load(Ordering::Relaxed) {
               return Err(rfstore::Error::Other(box_err!("intentional delete failure")));
           }
           self.inner.delete(region_id)
       }
   }
   ```

3. **Modify** `setup_2f1a_with_failing_witness()`:
   - Change return type to `(Cluster<NodeCluster>, Arc<AtomicBool>, u64)`
   - Use `ConditionalFailingWitnessStorage::new()` instead of `FailingWitnessStorage`
   - Return the `fail` handle alongside cluster and region_id

4. **Update** all 3 tests that use `setup_2f1a_with_failing_witness()`:
   - `test_cascade_failure`: Destructure to get `fail` handle, call `fail.store(true, Ordering::Relaxed)` after setup, before `must_put`
   - `test_failing_witness_storage_2f_works`: Same pattern, enable failures after setup
   - `test_failing_witness_storage_degradation_fails`: Same pattern, enable failures after setup

## Imports

You will need to add `use std::sync::atomic::{AtomicBool, Ordering};` if not already imported.

## Verify

After making changes, verify with:
```bash
export OPENSSL_DIR=/opt/homebrew/opt/openssl@1.1
export OPENSSL_INCLUDE_DIR=/opt/homebrew/opt/openssl@1.1/include
export OPENSSL_LIB_DIR=/opt/homebrew/opt/openssl@1.1/lib
export PKG_CONFIG_PATH=/opt/homebrew/opt/openssl@1.1/lib/pkgconfig
export RUSTFLAGS="-Cforce-frame-pointers=yes -L native=/opt/homebrew/opt/openssl@1.1/lib"

# Run the 3 previously-hanging tests
cargo test --package tests --test cloud_engine \
  --no-default-features --features "testexport failpoints" \
  "test_cascade_failure\|test_failing_witness_storage" \
  -- --nocapture --test-threads=1
```

All 3 tests must complete (pass or fail with assertion, not hang) within 30 seconds each.

Also verify the other witness tests still pass:
```bash
cargo test --package tests --test cloud_engine \
  --no-default-features --features "testexport failpoints" \
  test_witness:: -- --nocapture --test-threads=1
```

## Constraints

- Only modify `tests/cloud_engine/rfstore/test_witness.rs`
- Do NOT change any production code
- Keep the `FailingWitnessStorage` error messages identical (tests may assert on them)
- Use `box_err!` for error construction (same as existing code)