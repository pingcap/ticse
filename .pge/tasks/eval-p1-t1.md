# Evaluation Task: test_rfstore WitnessStorage Wiring (P1-T1)

## What to Evaluate
Verify the implementation of witness storage wiring in `test_rfstore/src/cluster.rs`.

## Acceptance Criteria
1. `Cluster<T>` struct has a `witness_storage` field of type `Option<Arc<dyn rfstore::store::witness_storage::WitnessStorage>>`
2. `Cluster::new()` initializes `witness_storage: None` (default off, preserves existing behavior)
3. `set_witness_storage()` method exists with correct signature and doc comment
4. Witness storage is injected in BOTH `start()` and `run_node()` (both create `RaftBatchSystem`)
5. `let system` is changed to `let mut system` where needed
6. `cargo build --package test_rfstore` passes
7. No new clippy warnings from the change
8. Code is formatted (cargo fmt)

## Verification Commands
```bash
cargo build --package test_rfstore 2>&1 | tail -5
cargo clippy --package test_rfstore 2>&1 | grep -i witness || echo "No witness-related clippy warnings"
git diff components/test_rfstore/src/cluster.rs
```

## Output
Write your evaluation to `.pge/eval-p1-t1.md` with PASS/FAIL for each criterion and evidence.