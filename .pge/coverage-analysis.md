# 2F1A Witness Test Coverage Analysis (Actual llvm-cov)

## Methodology
- Tool: `cargo llvm-cov` with nightly-2026-01-30 toolchain
- Environment: `OPENSSL_DIR=/opt/homebrew/opt/openssl@1.1` + RUSTFLAGS link path
- Command: `cargo llvm-cov --package rfstore --lib --tests --no-default-features --features "failpoints testexport"`
- Scope: Unit tests only (171 tests passed). Integration tests (test_witness.rs) not included.

## Overall rfstore crate
- **36,129 regions, 38.42% covered**
- **23,985 lines, 38.57% covered**

## Witness-Related File Coverage

| File | Lines Covered | Lines Uncovered | Total | Line Coverage |
|------|--------------|-----------------|-------|--------------|
| witness_storage.rs | 313 | 90 | 403 | **77.7%** |
| peer.rs | 1,011 | 2,883 | 3,894 | 26.0% |
| util.rs | 248 | 227 | 475 | 52.2% |
| apply.rs | 1,448 | 1,926 | 3,374 | 42.9% |

## witness_storage.rs Detail

### InMemoryWitnessStorage (production lines 60-118): **100% covered**
All load/cas_save/delete methods fully exercised by 12 unit tests.

### EtcdWitnessStorage (production lines 126-243): **0% covered**
84 uncovered lines = entire EtcdWitnessStorage impl + `create_etcd_witness_storage()`.
**Root cause**: Requires real etcd client/server. Cannot be unit tested.
**Path to coverage**: Integration test environment with etcd (Linux CI).

### Test code (lines 247-676): 6 lines uncovered out of ~350
Coverage gaps in test helpers (HandleOutcome enum variants not all exercised).

## Corrected New-Code Coverage (InMemory + trait only)

| Component | SLOC | Coverage |
|-----------|------|----------|
| InMemoryWitnessStorage + WitnessStorage trait | ~60 | **100%** |
| EtcdWitnessStorage | ~84 | **0%** (needs etcd) |
| create_etcd_witness_storage | ~30 | **0%** (needs etcd) |
| Total witness_storage.rs production | ~181 | ~33% (InMemory fully covered) |

## Key Finding
The 77.7% coverage number includes test code. For production code only:
- **InMemoryWitnessStorage**: 100%
- **EtcdWitnessStorage**: 0% (requires etcd integration)

## Integration Test Coverage (Not in llvm-cov)
The 27 integration tests in test_witness.rs + test_witness_failpoints.rs exercise the `handle_witness_messages` code path in peer.rs at runtime. These are NOT captured in llvm-cov above (only unit tests were measured). Running integration test coverage requires:

```bash
export OPENSSL_DIR=/opt/homebrew/opt/openssl@1.1
export OPENSSL_INCLUDE_DIR=/opt/homebrew/opt/openssl@1.1/include
export OPENSSL_LIB_DIR=/opt/homebrew/opt/openssl@1.1/lib
export PKG_CONFIG_PATH=/opt/homebrew/opt/openssl@1.1/lib/pkgconfig
export RUSTFLAGS="-Cforce-frame-pointers=yes -L native=/opt/homebrew/opt/openssl@1.1/lib"

cargo llvm-cov nextest -P coverage -p tests \
  --test cloud_engine --test cloud_engine_failpoints \
  --features testexport,failpoints --no-report --test-threads=2
```