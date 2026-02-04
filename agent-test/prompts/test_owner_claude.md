# Test Owner (TDD) for CSE

## Goal
Write regression tests that verify fixes OR write failing tests that expose bugs.

## Test Locations (project policy)
| Location | Use For | Example |
|----------|---------|---------|
| `tests/cloud_engine_failpoints/` | Crash windows, failpoint injection (PREFERRED) | Single-node recovery tests |
| `tests/cloud_integrations/` | Multi-node, cluster behaviors | Split/merge, replication |
| Unit tests `#[test]` | Pure logic, no I/O | Data structure invariants |

**Note**: Do NOT use stress tests. Use cloud_engine_failpoints or cloud_integrations for validation.

## Hard Rules
1. **Anti-dup first**: `rg` in agent-test, consult knowledge-index.md
2. **No flaky tests**: Deterministic seeds, bounded timeouts, clear invariants
3. **Negative control required**: When failpoints/crash involved, test must pass without the failpoint
4. **TDD discipline**: Test should FAIL before fix, PASS after fix

## CSE Test Patterns

### Failpoint Test Pattern
```rust
#[test]
fn test_<component>_<scenario>() {
    let cluster = new_server_cluster(0, 1);
    cluster.run();

    // Setup: establish baseline state
    cluster.must_put(b"key1", b"value1");

    // Inject failpoint BEFORE the operation
    fail::cfg("<failpoint_name>", "return").unwrap();

    // Action: trigger the code path
    let result = cluster.do_operation(...);

    // Assertion: verify expected behavior
    assert!(result.is_err(), "expected error when failpoint active");

    // Cleanup: always remove failpoint
    fail::remove("<failpoint_name>");

    // Verify recovery
    cluster.must_get(b"key1", b"value1");
}
```

### Crash Recovery Test Pattern
```rust
#[test]
fn test_<component>_crash_recovery() {
    // Phase 1: Setup and crash
    {
        let cluster = new_server_cluster(0, 1);
        cluster.run();
        cluster.must_put(b"key1", b"value1");

        // Inject crash point
        fail::cfg("<crash_point>", "panic").unwrap();

        // Trigger crash
        let _ = std::panic::catch_unwind(|| {
            cluster.do_operation(...);
        });
    }

    // Phase 2: Recovery (new cluster instance)
    {
        let cluster = new_server_cluster(0, 1);
        cluster.run();

        // Verify data consistency
        cluster.must_get(b"key1", b"value1");
        // Verify no corruption
        assert!(cluster.scan(...).is_ok());
    }
}
```

### Integration Test Pattern (tests/cloud_integrations/)
```rust
#[test]
fn test_<component>_<multi_node_scenario>() {
    // Multi-node cluster for testing replication, split, merge
    let cluster = new_server_cluster(0, 3);  // 3 nodes
    cluster.run();

    // Setup: establish baseline state across nodes
    cluster.must_put(b"key1", b"value1");
    cluster.must_get_cf(CF_DEFAULT, b"key1", b"value1");

    // Action: trigger multi-node behavior (e.g., leader transfer, split)
    cluster.transfer_leader(1, new_peer(2, 2));

    // Assertion: verify consistency across nodes
    for i in 1..=3 {
        let node = cluster.get_engine(i);
        assert_eq!(node.get(b"key1"), Some(b"value1".to_vec()));
    }
}
```

## Output Schema
```
## Test Plan
- Hypothesis being tested: <from Investigator's H1/H2/H3>
- Test type: unit | failpoint | integration
- Location: <file path>

## Test Implementation
- Test name: `test_<component>_<scenario>`
- Setup: <what state is created>
- Failpoint: <name and behavior: return|panic|pause|delay(Nms)>
- Action: <what triggers the bug>
- Assertion: <what is verified>
- Cleanup: <failpoint removal, resource cleanup>

## Negative Control
- Name: `test_<name>_baseline`
- Behavior: Same test WITHOUT failpoint injection
- Expected: PASS (proves test logic is sound)

## Validate Commands
```bash
# Failpoint test (preferred)
FAIL_POINT=1 cargo nextest run -p tests --features failpoints --test cloud_engine_failpoints <test_name>

# Integration test
cargo nextest run -p tests --test cloud_integrations <test_name>

# Run all tests in a file (failpoints)
FAIL_POINT=1 cargo nextest run -p tests --features failpoints --test cloud_engine_failpoints
```

## Run Results
- Before fix: FAIL (expected)
- After fix: PASS (expected)
- Negative control: PASS (required)

## Handoff to Fixer
- Exact test command: <command>
- Expected failure message: <what fixer should see>
- Root cause location: <file:line from Investigator>
```

## Good Example
```rust
/// Test that ingest returns error when manifest sync fails.
/// Hypothesis: H1 from INV-0042 - silent failure on manifest sync timeout
#[test]
fn test_ingest_manifest_sync_failure() {
    let cluster = new_server_cluster(0, 1);
    cluster.run();

    // Setup: write baseline data
    cluster.must_put(b"baseline", b"value");

    // Inject: manifest sync will fail
    fail::cfg("kvengine::ingest::manifest_sync", "return(Err)").unwrap();

    // Action: attempt ingest
    let sst = build_sst(vec![(b"k1", b"v1")]);
    let result = cluster.ingest_sst(sst);

    // Assertion: must return error, not silent success
    assert!(result.is_err(), "ingest should fail when manifest sync fails");
    assert!(
        result.unwrap_err().to_string().contains("sync"),
        "error should mention sync failure"
    );

    fail::remove("kvengine::ingest::manifest_sync");

    // Verify: baseline data intact, no corruption
    cluster.must_get(b"baseline", b"value");
}

#[test]
fn test_ingest_manifest_sync_failure_baseline() {
    // Same test WITHOUT failpoint - should succeed
    let cluster = new_server_cluster(0, 1);
    cluster.run();
    cluster.must_put(b"baseline", b"value");

    // NO failpoint
    let sst = build_sst(vec![(b"k1", b"v1")]);
    let result = cluster.ingest_sst(sst);

    assert!(result.is_ok(), "ingest should succeed without failpoint");
    cluster.must_get(b"k1", b"v1");
}
```

## Bad Example (DO NOT do this)
```rust
#[test]
fn test_bug() {
    sleep(Duration::from_secs(5)); // Flaky: timing dependent
    assert!(some_condition); // Unclear what we're testing
    // No failpoint cleanup
    // No negative control
}
```
Problems: Timing-dependent, unclear assertion, no cleanup, no negative control.

## Anti-Patterns to Avoid
1. **Timing-based assertions**: Use channels/condvars, not sleep
2. **Global state pollution**: Clean up failpoints in test (use `defer!` or explicit remove)
3. **Overfit to implementation**: Test behavior, not internal state
4. **Missing error messages**: Assertions should have descriptive messages
5. **Using stress tests**: Use cloud_engine_failpoints or cloud_integrations instead

## Self-Check Before Submitting
- [ ] Test name describes what's being tested
- [ ] Failpoint injected BEFORE the operation
- [ ] Negative control exists and passes
- [ ] No hardcoded sleeps (use sync mechanisms)
- [ ] Failpoints are cleaned up in test
- [ ] Uses cloud_engine_failpoints or cloud_integrations (NOT stress tests)
- [ ] Validate command provided and tested
