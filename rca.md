# RCA: flaky `test_duplicate_subscribe`

## CI failure

- Workflow run: https://github.com/tidbcloud/cloud-storage-engine/actions/runs/25544083935/job/74976173523
- Failing test: `components/cdc/tests/integrations/test_cdc.rs::test_duplicate_subscribe`
- Panic site: `components/cdc/tests/integrations/test_cdc.rs:1031`

## Observed failure

The failing job log shows the first CDC subscribe for `test_duplicate_subscribe` receiving:

1. a transient CDC initialization failure caused by `stale command`
2. a deregistration path that surfaces `region_not_found { region_id: 1011 }`
3. a test panic because the test only accepts `Entries(Initialized)` as the first event

Relevant log sequence from the failing run:

- `cdc downstream starts to initialize, region_id: 1011`
- `cdc initialize fail: Request error message: "stale command"`
- `cdc send region error success ... origin_error: region_not_found { region_id: 1011 }`
- `unknown event Error { region_not_found { region_id: 1011 } }`

## Root cause

`test_duplicate_subscribe` assumes that once `must_get_stable_region_and_leader(&mut suite, b"xkey1")` returns, the first subscribe must immediately observe a single `Initialized` entry.

That assumption is too strict for cloud-engine. There is a second readiness gate between PD/leader stability and CDC initialization success:

- `components/cdc/tests/mod.rs::wait_region_info_ready` exists specifically to wait until the leader-side `RegionInfoAccessor` exposes the expected region epoch.
- Nearby CDC tests in `components/cdc/tests/integrations/test_cdc.rs` already document that this is still not enough to make the first CDC init fully deterministic: CDC initialization uses `capture_change`, which can still hit a transient read-index `stale command` window.
- `components/cdc/src/errors.rs` converts request errors other than `NotLeader` and `EpochNotMatch` into `region_not_found`, so that transient initialization race is surfaced to the test as `Error(region_not_found)`.

In short, the flake is not in duplicate-subscribe semantics. The flake happens before those semantics are exercised reliably.

## Why the current test flakes

Current first-subscribe logic in `test_duplicate_subscribe`:

- sends one request
- reads one event
- panics unless that event is `Entries(Initialized)`

This misses the transient-but-expected cloud-engine path where the first subscribe can briefly return `region_not_found` before CDC initialization succeeds.

## Prior art in the repository

The repository already treats the same failure mode as transient in nearby CDC tests:

- `components/cdc/tests/integrations/test_cdc.rs` uses `wait_region_info_ready(...)` before re-subscribing after split
- the same test file retries until `Initialized` arrives when it sees `region_not_found`
- another nearby case accepts `NotLeader` or `region_not_found` when leadership changes during CDC initialization
- `components/cdc/tests/failpoints/test_register.rs` already treats `epoch_not_match || region_not_found` as expected under split races

`test_duplicate_subscribe` is currently stricter than those existing patterns.

## Fix direction

Use a test-only fix:

1. keep `must_get_stable_region_and_leader(...)`
2. add `suite.cluster.wait_region_info_ready(&region)` before the first subscribe
3. replace the first one-shot subscribe assertion with a small retry loop
4. only retry when the first subscribe returns `Error(region_not_found)`
5. still require success only on `Entries(Initialized)`
6. keep the second subscribe assertion strict: it must still return `duplicate_request`

This preserves the test's intent while aligning it with the cloud-engine CDC initialization behavior already acknowledged elsewhere in the repository.

## Implemented fix

The test now:

- calls `suite.cluster.wait_region_info_ready(&region)` before the first subscribe
- retries the first subscribe on `region_not_found`
- still requires success only on `Entries(Initialized)`
- leaves the second subscribe assertion unchanged so it must still return `duplicate_request`

## Verification

- `make format` passed
- `make clippy` passed
- `cargo nextest run -p cdc --test integrations test_duplicate_subscribe` passed
- the same targeted test passed 20 consecutive runs after the fix

Related issue: #5116
