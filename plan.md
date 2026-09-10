# Plan: Reproduce issue #6276 (CDC `CommitTs` < `resolvedTs`) with CDC integration tests

Status: plan only — **no code changes in this phase**.

## 1. The bug

Prod v26.3.15, TiCDC newarch panics:

```
[FATAL] [region_event_handler.go:293] ["The CommitTs must be greater than the resolvedTs"]
[EventType=COMMITTED] [CommitTs=468959260405923990] [resolvedTs=468959260412215300]
```

Verified root cause (source-level, see issue comment):

- CDC's resolved-ts candidate comes from `pd_client.get_tso()` at
  `components/cdc/src/endpoint.rs:1266-1270`. In pd-cse API-service mode this TSO is served by
  **keyspace group 0** (`components/pd_client/src/util.rs:840-850`, `tso.rs:206-241` leave
  keyspace/group id at proto default 0; pd-cse `server/forward.go:43-56` bridges `pdpb.Tso` to
  `(keyspace_id=0, keyspace_group_id=0)`).
- API-V2 user transactions allocate TSO from their **assigned non-default keyspace group**
  (pd-cse `pkg/tso/keyspace_group_manager.go:1130-1167` routes `(keyspace_id, keyspace_group_id)`
  to that group's allocator). tidb-cse learns the group via `LoadKeyspace` + client-go
  `FindGroupByKeyspaceID` (`pkg/store/driver/tikv_driver.go:129-165`,
  pd-cse `client/tso_service_discovery.go:552-596`).
- Keyspace groups are **independent TSO domains** (per-group `AllocatorManager` and timestamp
  oracle, pd-cse `pkg/tso/keyspace_group_manager.go:68-78`). There is no numeric ordering
  between groups.

Unsafe interleaving (`N < P < K`, ordinary 2PC):

1. CDC emits resolved-ts `M` (from group 0) while no prewrite lock exists (`N`).
2. A user txn prewrites (`P`) with `start_ts` from the user group.
3. The txn commits (`K`) with `commit_ts = C` from the user group.

When group 0 runs ahead of the user group, `C <= M`: the commit is emitted behind the
already-emitted resolved-ts, and downstream TiCDC panics. Lock tracking cannot save this case —
the resolver only caps *future* resolved-ts at a tracked lock's `start_ts`; the offending `M` was
emitted *before* the lock existed, and emitted resolved-ts is monotonic.

**Fix direction (separate work on branch `cdc-min-tso`, NOT part of this plan):**
`endpoint.rs:1269` `get_tso()` → `get_min_tso()`. `RpcClient::get_min_tso` already exists
(`components/pd_client/src/client.rs:1358`, `pdpb::GetMinTsRequest`); pd-cse `GetMinTS` returns the
minimum across **all** keyspace groups and fails if any group is unaccounted for
(pd-cse `server/grpc_service.go:345-415`) — exactly the required safety property.

## 2. Reproduction strategy

Author's guidance: *"put group 0 ahead of a non-default user group and exercise `N < P < K` with
ordinary 2PC."*

The repo-side observable equivalent of the downstream panic is: **a `Committed` event whose
`commit_ts` <= the last resolved-ts already emitted on the same event feed.** The existing
invariant pattern in `test_cdc_1pc` (`components/cdc/tests/integrations/test_cdc.rs:1337-1361`)
asserts exactly the healthy direction (`commit_ts > resolved_ts`); we reuse it as the detector.

Deterministic reproduction requires two things the current test stack lacks:

1. **Independent per-group TSO domains** in the test PD client, with test-controlled skew.
2. **A group-aware TSO getter** so the test script can timestamp user txns from the user group
   (in tests, all txn timestamps are driven explicitly by the test script — TiKV itself never
   allocates TSO for txns).

Everything else (CDC subscription, resolved-ts emission, commit path) works unchanged — the prod
incident itself proves the txn path functions under cross-group skew.

### Why no failpoint is needed

The `N < P < K` ordering is pinned by **event polling**, not timing luck or failpoints:

- Subscribe → poll until the **first resolved-ts event** arrives (record `M`;
  `min_ts_interval = 100ms` guarantees this within a few hundred ms). This is `N`, emitted with no
  locks outstanding.
- Only then prewrite (`P`) and immediately commit (`K`) with user-group timestamps chosen below
  `M` (skew is test-set, so this is by construction, not by racing).
- The commit is necessarily emitted behind resolved-ts `M`.

A `fail::cfg(.., "pause")` inside `register_min_ts_event` would add global-failpoint interference
risk for zero determinism gain. No changes under `components/cdc/tests/failpoints/`, nothing under
`tests/cloud_engine_failpoints/`. (If a future variant wants to pin interleavings *inside* the
endpoint's min-ts handling, that is where it would go — not needed for this repro.)

## 3. Verified harness facts (do not re-derive)

- CDC tests are API-V2 only: `TestSuite::new` asserts `ApiVersion::V2`
  (`components/cdc/tests/mod.rs:928-930`).
- Test keys like `b"xkey0"` = `'x'` (API-V2 txn mode byte) + `"key"` (keyspace id `0x6b6579`) +
  user key. `presplit_magic_keyspace` splits the range of keyspace `0x006b6579`
  (`mod.rs:302-310`, via `ApiV2::get_keyspace_range_by_id`).
- `TestSuite.pd_client: Arc<TestPdClient>` (`mod.rs:913`). Tests take timestamps via
  `block_on(pd_client.get_tso())` and pass them to `must_kv_prewrite` / `must_kv_commit`
  (`mod.rs:973-1111`).
- **The cloud test-cluster servers share the same `Arc<TestPdClient>` as the test script**:
  `PdWrapper::new_test` creates one instance and `PdWrapper::new_client` clones it
  (`components/test_pd_client/src/real_pd.rs:149-198`); servers get it via
  `svc.get_pd_client()`/`svc_ext.get_pd_client()` (`mod.rs:387`). So `TestPdClient` extensions
  control both the test script's TSO and the in-process CDC endpoint's TSO.
  **No `components/test_pd` gRPC server changes are needed** (its `Service::tso_logical` single
  counter and missing keyspace-group RPCs are irrelevant to this repro).
- `TestPdClient` TSO today: one local `AtomicU64` (wall-clock physical + logical bump),
  `batch_get_tso` is local — no gRPC hop (`pd.rs:1203-1248`, `2376-2437`).
  `get_min_tso()` is a stub delegating to `get_tso()` (`pd.rs:2439-2441`).
- `PdClient::get_tso()` defaults to `batch_get_tso(1)` (`components/pd_client/src/lib.rs:613-616`),
  so intercepting `batch_get_tso` covers every keyspace-agnostic TSO caller, the endpoint included.
- `cfg.storage.check_backup_ts = false` is already set in the CDC suite, so past `commit_ts`
  values don't trip backup-ts checks.
- CDC test targets (`components/cdc/Cargo.toml`): `cargo test -p cdc --test integrations <name>`;
  failpoints target additionally requires `--features failpoints` (unused here).

## 4. Design decisions

**D1 — `TestPdClient` extension shape (minimal, opt-in).** Add one field
`keyspace_group_tso: RwLock<Option<KeyspaceGroupTso>>`; `None` = today's behavior, byte-for-byte
unchanged for all existing tests. `Some(..)` ("group mode") is enabled only via the test-only
config APIs.

```rust
/// Test-only simulation of pd-cse keyspace-group TSO domains.
/// Each group is an independent monotonic TSO domain; allocation is a pure
/// counter (no wall clock) so tests are fully deterministic.
struct KeyspaceGroupTso {
    keyspace_to_group: HashMap<u32, u32>, // keyspace_id -> group_id (unmapped => group 0)
    groups: HashMap<u32, AtomicU64>,      // group_id -> last allocated ts (monotonic)
    min_tso_floor: AtomicU64,             // max value ever returned by get_min_tso
}
```

Enabling group mode (first config-API call) creates this struct with group 0 (the default)
pre-seeded in `groups`.

Locking: the outer `RwLock` guards *configuration* only. All TSO operations — group-mode
`batch_get_tso`, `get_tso_for_keyspace`, `get_min_tso` — take the **read lock** and advance
counters via `AtomicU64::fetch_add` (per-group monotonicity comes from the atomic itself);
`get_min_tso` iterates and `load`s under the same read lock (a slightly stale per-group load is
still a safe lower bound for future allocations, same as pd-cse GetMinTS). Only the config APIs
below take the **write lock** (map inserts).

Monotonicity invariant (what keeps every `get_min_tso` result safe): all group counters are
non-decreasing, so the cross-group min is non-decreasing, and any future allocation from a group
that *existed* when min `M` was returned is strictly `> M`. The config APIs enforce the two cases
where this could otherwise be violated, panicking on misuse instead of silently corrupting the
simulation:

- `set_group_tso` on an existing group uses `fetch_max` semantics; `ts < prev` is a rewind
  attempt and **panics** (pd-cse group TSOs never go backwards — a rewind would invalidate
  previously returned `get_min_tso` results).
- Inserting a **new** group requires `ts > min_tso_floor`, else **panic** — the new group's future
  allocations must exceed every min-ts already handed out. (This is the one hole per-group
  monotonicity does not cover: a group that did not exist when a min was returned.)
- `get_min_tso` computes the min under the read lock and folds it into `min_tso_floor` via
  `fetch_max` before returning.

Test-only public inherent methods on `TestPdClient` (doc-commented, placed near existing test
helpers):

- `set_keyspace_tso_group(keyspace_id: u32, group_id: u32)` — enables group mode; maps a keyspace
  to a group.
- `set_group_tso(group_id: u32, ts: u64)` — enables group mode; sets a group's last-allocated ts
  (deterministic skew/base). Monotonicity-enforced per the invariant above: panics on rewinding an
  existing group or inserting a new group at `ts <= min_tso_floor`.
- `get_tso_for_keyspace(keyspace_id: u32) -> TimeStamp` — synchronously allocates the next ts from
  the keyspace's group (default group 0). For test scripts driving txn timestamps.

Trait-impl changes inside the existing `PdClient for TestPdClient`:

- `batch_get_tso(count)`: group mode → allocate from **group 0**'s counter (pure increment, no
  wall clock); else fall through to the existing wall-clock path unchanged. (Keyspace-agnostic TSO
  requests map to group 0, matching pd-cse.)
- `get_min_tso()`: group mode → under the read lock, return `min` over `groups.values()` (last
  allocated per group; **no group allocation**) folded into `min_tso_floor` via `fetch_max` —
  matches pd-cse GetMinTS "min of current allocated timestamps", and any future allocation from
  any configured group is strictly greater, so it is a safe resolved-ts candidate; else keep the
  existing `self.get_tso()` stub.

**D2 — `components/test_pd` stays untouched.** Justified by the shared-`Arc<TestPdClient>` fact
above; even when `pd_server_cnt > 0`, cloud servers use the in-process client, not the gRPC
service. Enforced as an acceptance check (`git diff --stat components/test_pd` must be empty).

**D3 — Deterministic skew.** Group-mode counters are pure test-set counters.
`BASE = 1 << 42`, `SKEW = 1 << 30`; `set_group_tso(0, BASE + SKEW)`,
`set_group_tso(USER_GROUP, BASE)`. The skew's physical difference is ~4 s of TSO time and the
test's total allocations are ≪ 2^30, so the user group can never catch up mid-test.

**D4 — Test placement.** New integration file
`components/cdc/tests/integrations/test_keyspace_group_tso.rs` + registration in
`integrations/mod.rs` (keeps the large `test_cdc.rs` untouched, names the feature under test).
Plus a pure unit test in the existing `#[cfg(test)] mod tests` of `test_pd_client/src/pd.rs`.
No failpoint test (see §2).

**D5 — Assertion strategy.** Single invariant assertion `commit_ts > max_resolved_ts` (pattern
copied from `test_cdc_1pc_impl`), with a panic message printing both values and citing #6276:

- **Pre-fix**: fails deterministically — `M ≈ BASE+SKEW+1` (group 0) vs `C = BASE+2` (user group).
  This assertion failure **is** the reproduction.
- **Post-fix**: passes — `M = min(BASE+SKEW, BASE) = BASE < C = BASE+2`.
- The test is committed behind
  `#[ignore = "fails until endpoint.rs switches resolved-ts candidate to get_min_tso; see issue #6276"]`
  so the branch stays green; pre-fix redness is demonstrated on demand with `-- --ignored`. The
  (separate) fix commit removes the `#[ignore]`. No "assert the violation" twin test — the single
  invariant serves both directions.

Note: `must_kv_prewrite` is **not** reused (`lock_ttl = start_version + 1` is meaningless under
skew); the test builds the `PrewriteRequest` manually (pattern at `test_cdc.rs:1313-1335`) with an
explicit `lock_ttl = 3_600_000` (1 h ≫ skew), then commits promptly (no sleep) so no stale-lock
machinery engages.

## 5. Task breakdown

Strictly sequential — small, tightly coupled work.

### Task 1 — `TestPdClient` keyspace-group TSO simulation + unit test

File: `components/test_pd_client/src/pd.rs`

1. Add `KeyspaceGroupTso` (per D1) and the `keyspace_group_tso: RwLock<Option<KeyspaceGroupTso>>`
   field; init `None` in `TestPdClient::new` (`pd.rs:1232-1249`).
2. Add `set_keyspace_tso_group` / `set_group_tso` / `get_tso_for_keyspace` with concise doc
   comments ("simulates pd-cse per-group TSO domains; test-only").
3. Group-mode branch at the top of `batch_get_tso` (`pd.rs:2376`, after the existing
   failpoint/failure checks): allocate from group 0's counter.
4. Group-mode branch in `get_min_tso` (`pd.rs:2439`): cross-group min, no mutation.
5. Unit test `test_keyspace_group_tso` in the existing `#[cfg(test)] mod tests` (`pd.rs:2842`):
   (a) default mode: `get_min_tso` behaves like `get_tso`; (b) group mode: `get_tso` allocates
   monotonically from group 0; `get_tso_for_keyspace(mapped)` allocates from its group
   independently; `get_tso_for_keyspace(unmapped)` uses group 0; `get_min_tso` returns the
   cross-group min, advances no group counter, and is non-decreasing across calls; plus two
   `#[should_panic]` cases — (c) `set_group_tso` rewinding an existing group, (d) inserting a new
   group at `ts <= min_tso_floor` after a `get_min_tso` call.

Verify: `cargo test -p test_pd_client` (whole crate green — default path untouched);
`make format`.

### Task 2 — CDC integration repro test

Files: new `components/cdc/tests/integrations/test_keyspace_group_tso.rs`;
add `mod test_keyspace_group_tso;` to `components/cdc/tests/integrations/mod.rs`.

Test `test_cdc_commit_ts_gt_resolved_ts_with_keyspace_group_skew` (API-V2 via the existing
`test_kv_format_impl!(... <ApiV2>)` pattern; brief comment before each major step, no step
numbers):

1. Build suite: `TestSuite::new(1, F::TAG)`; `let pd = suite.pd_client.clone();`
2. Put group 0 ahead of the user keyspace's group: keyspace id
   `u32::from_be_bytes(*b"\x00key")` (matches `presplit_magic_keyspace`, `mod.rs:303`);
   `pd.set_keyspace_tso_group(KS, 1); pd.set_group_tso(0, BASE + SKEW); pd.set_group_tso(1, BASE);`
3. `get_ready_region(&mut suite, b"xkey0")`; open event feed; `subscribe_until_initialized`.
4. Pin `N < P`: poll `receive_event(true)` until the first `resolved_ts` event arrives; record
   `max_resolved_ts = M`.
5. Ordinary 2PC with user-group timestamps: `start_ts = pd.get_tso_for_keyspace(KS)`; manual
   `PrewriteRequest` (`lock_ttl = 3_600_000`); `commit_ts = pd.get_tso_for_keyspace(KS)`;
   `suite.must_kv_commit(region_id, vec![key], start_ts, commit_ts)` immediately after prewrite.
6. Invariant: keep polling, updating `max_resolved_ts`, until the `Committed` entry for our key
   arrives; `assert!(entry.commit_ts > max_resolved_ts, "... issue #6276 ...")`.
7. `suite.stop()`.
8. `#[ignore = "fails until endpoint.rs resolved-ts candidate switches to get_min_tso; see issue #6276"]`.

Verify (pre-fix reproduction evidence):

```
cargo test -p cdc --test integrations \
  test_cdc_commit_ts_gt_resolved_ts_with_keyspace_group_skew \
  -- --ignored --exact --nocapture --test-threads=1
```

must **FAIL** with `commit_ts (≈BASE+2) <= resolved_ts (≈BASE+SKEW+1)`. Without `--ignored` the
test is skipped and `cargo test -p cdc --test integrations` stays green.

### Task 3 — Regression spot-check + quality gates

1. `cargo test -p cdc --test integrations test_cdc_1pc -- --exact --nocapture --test-threads=1`
   passes unchanged (proves the group-mode `None` path is behavior-identical).
2. `make format` and `make clippy` clean (warnings = failures).
3. `git diff --stat components/test_pd` is empty (documents D2).

## 6. Commit strategy (atomic, `--signoff`, when implementation happens)

1. `test_pd_client: simulate keyspace-group TSO domains for tests` — Task 1 only. Green on its
   own; default behavior unchanged.
2. `cdc: add reproduction test for commit_ts behind resolved_ts under keyspace-group TSO skew (#6276)`
   — Task 2 only, test `#[ignore]`d. Commit message records the expected pre-fix failure
   signature, the post-fix pass criterion, and that the validated fix
   (`endpoint.rs:1269` `get_tso` → `get_min_tso`) lands separately.
3. (Out of scope, separate fix work on `cdc-min-tso`): the endpoint one-liner + `#[ignore]`
   removal; afterwards the repro test guards the regression in CI.

## 7. Success criteria

- Pre-fix: repro test deterministically fails with `commit_ts ≈ BASE+2 <= resolved_ts ≈
  BASE+SKEW+1` — the repo-side equivalent of the downstream panic.
- Post-fix (separate endpoint change, no test-side modification): the same test passes.
- Zero changes under `components/test_pd`; `TestPdClient` default (no-groups) behavior
  byte-for-byte identical, proven by the full `test_pd_client` suite + `test_cdc_1pc` spot-check.
- `make format` / `make clippy` clean.

## 8. Reference map

| Fact | Location |
|---|---|
| CDC resolved-ts TSO source (pre-fix bug site) | `components/cdc/src/endpoint.rs:1266-1270` |
| Existing invariant assertion pattern | `components/cdc/tests/integrations/test_cdc.rs:1337-1361` (`test_cdc_1pc`) |
| CDC harness / TestSuite / kv helpers | `components/cdc/tests/mod.rs:257-410, 909-1111` |
| Magic keyspace split | `components/cdc/tests/mod.rs:302-310` |
| `TestPdClient` TSO + `get_min_tso` stub | `components/test_pd_client/src/pd.rs:1203-1248, 2376-2441` |
| Shared test PD client wiring | `components/test_pd_client/src/real_pd.rs:149-198` |
| Production `get_min_tso` (fix depends on it) | `components/pd_client/src/client.rs:1358-1389` |
| pd-cse GetMinTS semantics | `pd-cse server/grpc_service.go:345-415` |
| pd-cse per-group TSO routing | `pd-cse pkg/tso/keyspace_group_manager.go:1130-1167` |
| tidb-cse keyspace→group discovery (context only) | `tidb-cse pkg/store/driver/tikv_driver.go:129-165`, pd-cse `client/tso_service_discovery.go:552-596` |
