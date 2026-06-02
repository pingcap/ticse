# RCA: flaky CDC old-value 1PC CI failure

## Failed job

- Job URL: https://github.com/tidbcloud/cloud-storage-engine/actions/runs/26757424534/job/78861039878
- Command: `make test-cloud-engine`, which ran `cargo nextest run -P ci ... --tests`
- Failed test: `cdc::integrations::test_cdc::test_old_value_1pc`

## Observed failure symptoms

The test is first reported failed in `/tmp/opencode/cse-gha-26757424534-78861039878/failed.log` at line 1163:

```text
1163: ... FAIL [   3.899s] ( 285/1305) cdc::integrations test_cdc::test_old_value_1pc
```

The final nextest summary repeats the same failure at line 2187:

```text
2187: ... FAIL [   3.899s] ( 285/1305) cdc::integrations test_cdc::test_old_value_1pc
```

The detailed stderr shows the CDC stream subscribed to region `1015`, then initialization lost a race with region readiness/current-term application:

```text
2350: ... endpoint.rs:907: [INFO] cdc register region ... region_id: 1015 ...
2355: ... peer.rs:113: [INFO] notify stale req reason: [1000:1015:3] not applied to current term
2356: ... endpoint.rs:1168: [INFO] cdc downstream starts to initialize, region_id: 1015 ...
2357: ... endpoint.rs:900: [WARN] cdc initialize fail: Request error message: "stale command" ... region_id: 1015 ...
2358: ... endpoint.rs:654: [INFO] cdc deregister ... region_id: 1015 ... err: Request(message: "stale command")
2359: ... delegate.rs:1100: [INFO] cdc stop observing, region_id: 1015, failed: true
2360: ... delegate.rs:573: [INFO] cdc send region error success ... origin_error: region_not_found { region_id: 1015 }
```

Immediately after the error is sent, the same region becomes active and finishes its split-derived initialization, which confirms this is a timing window rather than a permanently missing region:

```text
2361: ... engine.rs:1234: [INFO] shard 1000:1015:3 set active true
2363: ... engine.rs:882: [INFO] 1000:1015:3 trigger_initial_flush ...
2371: ... peer_fsm.rs:2487: [INFO] generate meta change event shard_id: 1015 ... region: [1000:1015:3]
2374: ... meta.rs:881: [INFO] 1000:1015:3 apply_initial_flush ...
2377: ... peer_fsm.rs:2513: [INFO] [1000:1015:3] proposed meta change event
2386: ... apply.rs:488: [INFO] 1000:1015:3 kvengine apply change set sequence: 7 ...
```

The client receives that region error and the test panics because its event loop only accepts `Entries`:

```text
2398: ... mod.rs:160: [INFO] cdc receive event events { region_id: 1015 event { region_not_found { region_id: 1015 } } }
2408: ... lib.rs:632: [CRIT] unknown event Error { region_not_found { region_id: 1015 } } ...
2414: ... integrations::test_cdc::test_old_value_1pc_impl
2427: ... location: components/cdc/tests/integrations/test_cdc.rs:1667, current_region: 1001 ...
```

## Relevant code paths

### Test-side assumption

Before the fix in this branch, `components/cdc/tests/integrations/test_cdc.rs:test_old_value_1pc_impl` followed this flow:

- Lines 1615-1619 create a one-node CDC test suite, take `region_id = suite.cluster.get_region(b"").id`, set `ExtraOp::ReadOldValue`, and open an event feed for that region.
- Line 1620 sends the subscribe request immediately.
- Lines 1622-1648 write `xk1=v1`, then perform a 1PC prewrite to `xk1=v2`.
- Lines 1650-1667 loop until a committed row with `start_ts == 20` is seen and assert `old_value == b"v1"`.
- Line 1664 panics on every non-`Entries` event, including transient `region_not_found`.

That pre-fix flow never waited for the initial `Initialized` entry and never retried the CDC subscription if the first response was a transient `region_not_found`.

### Startup/presplit state in this suite

`components/cdc/tests/mod.rs`:

- `TestSuite::with_extra_builder_fun` lines 870-880 always applies `CloudTestSuiteBuilder::presplit_magic_keyspace()` for CDC tests.
- `CloudTestSuiteBuilder::presplit_magic_keyspace` lines 217-223 calls `split_keyspace` during cluster bootstrap.
- `TestCluster::get_region` lines 752-763 and `TestSuite::new_changedata_request` lines 891-899 use PD metadata/epoch to build the CDC request.
- `TestSuite::get_region_cdc_client` lines 1252-1263 picks the current leader and creates the CDC client.

In the failing log, the presplit flow is still being applied/registered when the test subscribes. Region `1015` is inserted by the split at lines 2296-2319, but CDC subscribes at line 2350 before `[1000:1015:3]` has applied to the current term and become active at line 2361.

### CDC initialization/error propagation

`components/cdc/src/initializer.rs`:

- `Initializer::initialize` lines 131-156 calls `cdc_handle.capture_change(...)` and converts capture/read errors into `Error::request`.
- `Initializer::on_change_cmd_response` lines 171-186 treats a read response without a snapshot as an error.

`components/cdc/src/endpoint.rs`:

- Lines 893-904 run the initializer asynchronously; on error they log `cdc initialize fail` and deregister the downstream.
- Lines 1153-1176 handle `Task::InitDownstream`; line 1168 is the `cdc downstream starts to initialize` log seen in the failure.

`components/cdc/src/delegate.rs`:

- `Delegate::stop` lines 560-578 marks the delegate failed, stops observing, converts the error to a CDC error event, and sends it to downstreams. Line 573 is the log location from the failure: `cdc send region error success ... region_not_found { region_id: 1015 }`.
- `Delegate::stop_observing` lines 1100-1105 disables further observing and resets the old-value extra-op flag.

The old-value/1PC assertion itself is not the failing logic. The relevant old-value path is `Delegate::on_batch`/`sink_data`/`sink_txn_put` in `components/cdc/src/delegate.rs` lines 686-724 and 849-1034: for write-CF commit rows, it marks the row `Committed` and reads old value at `commit_ts.prev()` (lines 977-984), then sends rows to ready downstreams (lines 881-958). The failure occurs before this path can deliver the target committed row.

## Likely root cause

This is a test race between CDC subscription and split-derived region readiness in the cloud-engine CDC test harness.

`test_old_value_1pc_impl` assumes that a region returned by PD (`suite.cluster.get_region(b"")`) is immediately subscribable by the CDC endpoint. In cloud-engine tests, that assumption is false during the brief window after the bootstrap-time keyspace presplit: PD already knows region `1015`, but the store/CDC path has not fully applied the new region to the current term or populated the local region-readiness state used by `capture_change`.

When CI timing is unlucky:

1. The test gets region `1015` from PD and sends `ChangeDataRequest` immediately.
2. CDC registers a downstream for `1015`.
3. `capture_change`/initialization sees `[1000:1015:3] not applied to current term` and returns a stale-command request error.
4. CDC deregisters the delegate and sends downstream `region_not_found { region_id: 1015 }`.
5. The test event loop treats that transient error as `unknown event` and panics.
6. A few milliseconds later, the same region becomes active and applies its initial-flush/meta change, so a retry would likely have succeeded.

This matches existing comments and helpers already present in the same test file: `subscribe_until_initialized` at `components/cdc/tests/integrations/test_cdc.rs:100-133` explicitly tolerates transient `region_not_found`, and the split-resubscribe test around lines 951-982 documents that cloud-engine can briefly reject a just-split region until `wait_region_info_ready` succeeds.

## Concrete minimal fix direction

Make `test_old_value_1pc_impl` establish a stable CDC subscription before issuing writes:

1. After obtaining the region, wait for local region readiness using the existing helper:
   - Get the `Region` object instead of only `id`: `let region = suite.cluster.get_region(b"");`
   - Call `suite.cluster.wait_region_info_ready(&region);`
2. Subscribe with retry/handshake rather than assuming the first event stream response is usable:
   - Send the `ChangeDataRequest` with `ExtraOp::ReadOldValue`.
   - Consume events until the stream emits `Initialized`.
   - If an `Error(region_not_found)` is received before initialization, retry the subscribe for up to the existing 5-second pattern used by `subscribe_until_initialized`.
3. Only after initialization succeeds, perform the `v1` commit and the 1PC `v2` prewrite, then keep the current assertion that the committed 1PC row has `old_value == b"v1"`.

The smallest implementation can reuse/generalize `subscribe_until_initialized` from `test_cdc.rs:100-133` so it preserves `ExtraOp::ReadOldValue`, or add a local retry loop in `test_old_value_1pc_impl` that specifically tolerates `region_not_found` before the stream is initialized. Do not simply accept `region_not_found` inside the final assertion loop after writes; the important barrier is to make the CDC downstream initialized before the transaction events under test are generated.

No source code was modified for this RCA.
