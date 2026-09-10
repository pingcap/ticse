# Plan: TSO keyspace-group ability for random tests + reproduce issue #6276 via `test_random_cdc`

Issue: [tidbcloud/cloud-storage-engine#6276](https://github.com/tidbcloud/cloud-storage-engine/issues/6276) —
TiCDC newarch panics with `The CommitTs must be greater than the resolvedTs`
(`CommitTs=468959260405923990 < resolvedTs=468959260412215300`).

Scope of this plan: **test harness only**. No production-code fix (the CDC `get_min_tso()` fix) is
included. No code is changed by this document.

## Root cause (verified in source)

- TiKV's CDC endpoint resolved-ts candidate uses `pd_client.get_tso()`
  (`components/cdc/src/endpoint.rs:1269`), which always allocates from TSO keyspace **group 0**
  (`components/pd_client/src/util.rs:840-850`, `components/pd_client/src/tso.rs:206-241`).
- API-V2 user keyspace transactions allocate StartTs/CommitTs from their **assigned keyspace group**.
- Keyspace groups are independent TSO domains (per-group `AllocatorManager` in PD,
  `pd-cse pkg/tso/keyspace_group_manager.go:68-90`); no ordering guarantee across groups.
- Therefore, when group-0 TSO runs ahead of the user group's TSO, CDC can emit `resolvedTs = M`
  (group 0) before a prewrite, and the later commit `C` (user group) can satisfy `C <= M` → TiCDC
  newarch FATAL in `region_event_handler.go` (the unsafe `N < P < K` interleaving of ordinary 2PC).
- `PdClient` already exposes `get_min_tso` (`components/pd_client/src/lib.rs:620-628`,
  impl `components/pd_client/src/client.rs:1358`) — the eventual fix; this test becomes its
  regression guard.

## Design overview: two layers

1. **General ability (all random tests: cdc / tidb / upgrade / replication)** — when
   `switches.enable_keyspace_group` is on (default; disabled by `--no-keyspace-group`), the shared
   bring-up path creates a TSO keyspace group, allocates TSO nodes to it, and assigns all
   pre-allocated user keyspaces to it. Every test using `prepare_tidb_cluster` + `prepare_cluster`
   then runs its workloads with user keyspaces on a non-default TSO domain — no per-test wiring.
2. **CDC-specific repro (test_cdc.rs only)** — with the assignment in place, push group-0 TSO
   ahead mid-run via PD admin `reset-ts`, so TiKV CDC's group-0-based resolved-ts overtakes
   user-group commit timestamps → TiCDC panics with the issue #6276 FATAL. Detection is automatic
   and fast via the **existing process supervisor**: TiCDC's FATAL exits the process, the
   `spawn_supervisor` watcher thread notices within one `poll_interval` (100ms,
   `components/tikv_util/src/sys/process.rs:30`) and panics with the `ProcessFailure`
   (`process.rs:619-621`), and the panic hook installed by `test_random_cdc` at line 39
   (`tikv_util::set_panic_hook(false, cdc_dir)` — "exit the whole process when panic",
   `components/tikv_util/src/lib.rs:640`) terminates the test process immediately. No in-test
   log polling is needed; the `cdc.log` FATAL grep is only post-mortem attribution.

## PD-CSE APIs used (reference: `/data/nvme0n1/home/pingyu/workspace/pd-cse`, branch `release-8.5-keyspace`)

| Operation | API | Notes |
|---|---|---|
| Create group | `POST /pd/api/v2/tso/keyspace-groups` body `{"keyspace-groups":[{"id":1,"user-kind":"basic","members":[],"keyspaces":[]}]}` | `server/apiv2/handlers/tso_keyspace_group.go:38-94`; empty members accepted; duplicate id rejected; no gRPC / no pd-ctl create command |
| Allocate TSO nodes | `POST /pd/api/v2/tso/keyspace-groups/{id}/alloc` body `{"replica":2}` | `tso_keyspace_group.go:48,382-432`; requires `2 <= replica <= tso_node_count`; avoids hand-computing member addresses |
| Assign keyspace | `PATCH /pd/api/v2/keyspaces/{name}/config` body `{"config":{"tso_keyspace_group_id":"1"}}` | `server/apiv2/handlers/keyspace.go:258-312` → `pkg/keyspace/keyspace.go:630-678`; group must exist; neither group splitting/merging |
| Verify assignment | `GET /pd/api/v2/keyspaces/{name}?force_refresh_group_id=true` | returns meta with refreshed `tso_keyspace_group_id` |
| Advance group-0 TSO | `POST /pd/api/v1/admin/reset-ts` body `{"tso":"<decimal string>","force-use-larger":true}` | `pkg/tso/admin.go:68-112`; **`tso` must be a JSON string**; `force-use-larger` sets `ignoreSmaller=true` + skips upper-bound check; hard-codes group 0 |
| Readiness probe | gRPC `GetMinTS` (Rust `pd_client.get_min_tso()`) | errors while any group's primary is unelected — proves the new group serves TSO once it succeeds |

## Work breakdown

### Task 1 — `PdControl` HTTP helpers (`components/pd_client/src/pd_control.rs`)

Add typed helpers following the existing style (path consts ~lines 72-85, thin async wrappers,
serde unit tests in `mod tests` ~line 833):

- Path consts: `PD_TSO_KEYSPACE_GROUPS_PATH = "pd/api/v2/tso/keyspace-groups"`,
  `PD_ADMIN_RESET_TS_PATH = "pd/api/v1/admin/reset-ts"`.
- Types mirroring PD's kebab-case JSON: `KeyspaceGroupParams { id, user_kind, members, keyspaces }`,
  `KeyspaceGroupMemberParams { address, priority }`.
- Methods:
  - `create_keyspace_groups(&self, groups: &[KeyspaceGroupParams]) -> Result<()>`
  - `alloc_keyspace_group_nodes(&self, group_id: u32, replica: u32) -> Result<()>`
  - `get_keyspace_group(&self, group_id: u32) -> Result<KeyspaceGroupParams>`
  - `update_keyspace_config(&self, keyspace_name: &str, config: HashMap<String, String>) -> Result<KeyspaceMeta>` (PATCH)
  - `get_keyspace_by_name_fresh_group(&self, keyspace_name: &str) -> Result<KeyspaceMeta>` (`?force_refresh_group_id=true`)
  - `reset_tso(&self, tso: u64, force_use_larger: bool) -> Result<()>` — body
    `{"tso": tso.to_string(), "force-use-larger": ...}`; string `tso` is mandatory.
- Unit tests mirroring `test_transfer_region_operator_payload`: create-groups body serializes to
  `{"keyspace-groups":[{"id":1,"user-kind":"basic","members":[],"keyspaces":[]}]}`; reset-ts body
  has string tso; alloc body is `{"replica":2}`; `KeyspaceGroupParams` deserializes a PD GET sample.
- Gate: `cargo test -p pd_client pd_control` green; `make clippy && make format` clean.

### Task 2 — `--no-keyspace-group` plumbing + `Switches.enable_keyspace_group`

1. `scripts/docker-random/docker-run-random.sh` (~lines 214-220): help line + case arm
   `--no-keyspace-group) RUN_ARGS+=("--no-keyspace-group") ;;`.
2. `scripts/docker-random/run-random.sh`: default `NO_KEYSPACE_GROUP=0` (~line 129), case arm
   setting `NO_KEYSPACE_GROUP=1` (~lines 256-259), `export NO_KEYSPACE_GROUP` (~line 318).
3. `tests/random/test_tidb.rs`:
   - `Switches` struct (lines 1131-1168): add `pub enable_keyspace_group: bool,` in the general
     section (after `enable_tikv_cdc`, line 1161).
   - `from_env` (~line 1216): `let enable_keyspace_group = !env_switch_opt("NO_KEYSPACE_GROUP", 0);`
     — **must** use `env_switch_opt(_, 0)` (`env_switch` defaults to 1 and would invert the
     default-on behavior). Add the field to the struct literal (~line 1252).
   - Semantics: `enable_keyspace_group == not(--no-keyspace-group)`; **default is ON** for every
     random test. All lanes (cdc/tidb/upgrade/replication) then exercise the keyspace-group path
     unless explicitly opted out.
- Gate: `bash -n` both scripts; `cargo check -p tests --test random --features testexport`.

### Task 3 — General keyspace-group setup in the shared bring-up path (`tests/random/test_tidb.rs`)

No signature changes: `prepare_tidb_cluster` and `prepare_cluster` already receive `switches`.

**Part A — force microservice PD when the ability is on** (`prepare_tidb_cluster`, lines 285-292).
The keyspace group manager exists only in API-service (microservice) mode
(`pd-cse server/server.go:513-515`: `if s.IsAPIServiceMode() { s.keyspaceGroupManager = ... }`):

```rust
let mut rng = rand::thread_rng();
let pd_mode = if switches.enable_keyspace_group {
    // TSO keyspace group APIs require PD API-service (microservice) mode.
    PdServerMode::MicroServices { tso_count: PD_TSO_SVC_COUNT as u16 }
} else if rng.gen_ratio(1, 10) {
    PdServerMode::Normal
} else {
    PdServerMode::MicroServices { tso_count: PD_TSO_SVC_COUNT as u16 }
};
```

Accepted trade-off: with the ability on, the 10% Normal-mode coverage is skipped (group APIs
return errors there). Note it in a code comment.

**Part B — shared setup helper** (near `get_pre_alloc_keyspaces`, line 496). `KeyspaceManager`
(`components/test_cloud_server/src/keyspace.rs`) is deliberately NOT extended — it is local
in-memory metadata with no PD access.

```rust
/// TSO keyspace group id that pre-allocated user keyspaces are assigned to when
/// `switches.enable_keyspace_group` is on. Fresh PD per iteration guarantees group 0 is the
/// only existing group. See https://github.com/tidbcloud/cloud-storage-engine/issues/6276.
pub(crate) const USER_TSO_KEYSPACE_GROUP_ID: u32 = 1;

/// Creates a `basic` TSO keyspace group, allocates TSO service nodes to it, and assigns the
/// given user keyspaces to it, so their transactions allocate TSO from an independent TSO
/// domain. Pre-allocated keyspaces initially land in group 0 (pd-cse
/// pkg/keyspace/keyspace.go:192,211-214), so explicit reassignment is required; using `basic`
/// avoids the user-kind-match constraint.
///
/// Requires PD API-service mode; must run before TiDB bootstrap so the keyspaces' first TSO
/// allocations already come from the new group. Blocks until `get_min_tso` succeeds, which
/// proves every group (including the new one) has an elected primary serving TSO.
pub(crate) fn setup_tso_keyspace_group(
    pd_control: &PdControl,
    pd_client: &Arc<dyn PdClientExt>,
    keyspace_names: &[String],
)
```

Body (sync wrapper using `block_on`, matching the file's style):
1. `pd_control.create_keyspace_groups(&[KeyspaceGroupParams { id: USER_TSO_KEYSPACE_GROUP_ID,
   user_kind: "basic".into(), members: vec![], keyspaces: vec![] }])`.
2. `pd_control.alloc_keyspace_group_nodes(USER_TSO_KEYSPACE_GROUP_ID, PD_TSO_SVC_COUNT as u32)`.
3. For each name: `update_keyspace_config(name, {"tso_keyspace_group_id": "1"})`, then assert
   `get_keyspace_by_name_fresh_group(name).config["tso_keyspace_group_id"] == "1"`.
4. Readiness: retry `pd_client.get_min_tso()` until `Ok` (~30s budget); log group-0 TSO vs min TSO.

**Part C — wire into `prepare_cluster`** (lines 350-363), so every random test
(`test_random_with_tidb`, `test_random_cdc`, `test_random_with_replication`, `test_upgrade`)
gets the ability without per-test changes:

```rust
let pd_control = tc.pd.get_pd_control();
let (keyspace_ids, keyspace_names) = get_pre_alloc_keyspaces(initial_keyspace_count, &pd_control);
if switches.enable_keyspace_group {
    // Assign user keyspaces to a dedicated TSO keyspace group before any component
    // (TiDB/CDC) allocates TSO for them.
    setup_tso_keyspace_group(&pd_control, &cluster.get_pd_client_ext(), &keyspace_names);
}
cluster.keyspace_manager().create_keyspaces(...);  // unchanged
```

Placement is after TiKV/`wait_region_replicated` (fine — nothing has allocated user-keyspace TSO
yet) and before `start_components` in every test (requirement: before TiDB bootstrap).

- Gate: `make format && make clippy` clean; local runs of cdc + tidb lanes reach workload phase;
  PD log shows group 1 created with all `ks*` assigned.

### Task 4 — CDC repro: TSO-skew injection + supervisor-based detection (`tests/random/test_cdc.rs`)

CDC-only; gated on `switches.enable_keyspace_group` inside `test_random_cdc`.

```rust
/// How far group 0's TSO is pushed ahead of the user group's TSO.
/// Large enough that the user group cannot catch up within the test.
const GROUP0_TSO_SKEW: Duration = Duration::from_secs(600);
const TSO_LOGICAL_BITS: u32 = 18;
```

- `inject_group0_tso_skew(pd_ctl, pd_client)`: read group-0 `get_tso()`,
  `reset_tso(group0 + (600s as millis) << 18, force_use_larger=true)`, then assert
  `get_min_tso() < target` (skew took effect).
- Wait loop (lines 176-178): keep the plain 1s sleep; add only the injection at
  `test_duration / 2` (assert ≥30s remaining):
  ```rust
  let inject_at = test_duration / 2;
  assert!(test_duration - inject_at >= Duration::from_secs(30), "TEST_DURATION too short for TSO skew repro");
  let mut skew_injected = false;
  while start_time.saturating_elapsed() < test_duration {
      std::thread::sleep(Duration::from_secs(1));
      if switches.enable_keyspace_group && !skew_injected && start_time.saturating_elapsed() >= inject_at {
          runtime.block_on(inject_group0_tso_skew(&pd_ctl, &pd_client));
          skew_injected = true;
      }
  }
  ```
- **Detection — no new code.** The existing supervisor chain handles it:
  TiCDC `[FATAL]` (zap fatal) exits the process → the `spawn_supervisor` watcher thread's
  `poll_child` (`process.rs:440-455`) observes the exit within one `poll_interval` (100ms) →
  `run_loop` returns `UnexpectedExit` → watcher panics with `ProcessFailure` (includes process
  name `cdc`, exit status, and the `cdc.log` path) → the panic hook installed at test line 39
  (`set_panic_hook(false, cdc_dir)`, `tikv_util/src/lib.rs:640`) logs FATAL and exits the whole
  test process. Expected detection latency: ~100ms after TiCDC dies. This also fail-fasts on any
  *other* TiCDC crash, which is desirable for a random test.
- **Mid-run injection rationale**: resetting group 0 before changefeed `start_ts` (which is a
  group-0 `client.get_ts()`, line 133) would put `start_ts` above all user-group commits →
  changefeed silently skips existing data → sync-diff fails for the wrong reason and the panic may
  never trigger. Hammering group-0 `get_tso` instead is rejected: TSO physical is wall clock;
  allocation only advances the 18-bit logical part within a millisecond and cannot produce the
  durable multi-second skew seen in the incident. `reset-ts` is deterministic and PD-side.
- `verify_ts` (line 193): with keyspace group enabled use `pd_client.get_min_tso()` — after the
  jump group 0 is permanently ahead, and a fixed (min-based) CDC could never reach a group-0
  `verify_ts`, which would be a false timeout failure on the green path.
- Teardown unchanged. On detection the whole test process exits via the panic hook (no unwinding,
  no teardown) and the run-random.sh harness preserves the tmpdir logs; `cdc.stop()` only runs on
  the green path, where the supervisor reports a clean stop.

### Task 5 — Verification runs (local, non-Docker)

Env: `PD_BIN` (pd-cse build with keyspace-group + API mode), `TIDB_BIN`, `CDC_BIN` (newarch),
`TPC_BIN`, `REP_CDC_NEWARCH=1`, `CDC_KEYSPACE_COUNT=2`, `TEST_DURATION=120`, `CI=1`,
`LOG_FILE=/tmp/test.log`.

1. `cargo test -p tests --test random --features testexport --no-run`
2. **Generality checks (must be green)** — keyspace-group assignment is transparent to non-CDC
   workloads:
   - `test_random_with_tidb` (default env, ability ON) → `TEST SUCCEED`.
   - `test_upgrade` (default env, ability ON) → success; group metadata survives the PD upgrade
     (persisted in etcd).
   - Same two with `NO_KEYSPACE_GROUP=1` → unchanged legacy behavior.
3. **CDC control**: `NO_KEYSPACE_GROUP=1 ... cargo test ... test_random_cdc -- --nocapture` →
   `TEST SUCCEED`.
4. **CDC repro (red until the endpoint fix lands)**: default env → the test process exits shortly
   after the skew injection (~100ms supervisor detection): test log shows `group-0 TSO skew
   injected` with `min_tso < target`, then a FATAL from the `random-cdc-proc` watcher thread
   (`unexpected exit with code 1`, with the `cdc.log` path). Post-mortem attribution:
   `grep -F "The CommitTs must be greater than the resolvedTs" <tmpdir>/cdc_*/cdc.log` non-empty,
   and the PD log shows the admin reset.
5. Docker smoke: `scripts/docker-random/docker-run-random.sh --test cdc` with a PD image that
   contains the keyspace-group APIs; plus `--no-keyspace-group` control.
6. After the CDC endpoint switches to `get_min_tso()`, step 4 must turn green — this test is the
   regression guard.

## Execution order

```
Wave 1 (parallel):        Task 1 (PdControl helpers) | Task 2 (flag plumbing + Switches)
Wave 2:                   Task 3 (general group setup in shared bring-up)
                            — validation checkpoint: tidb + cdc lanes pass with ability ON and NO skew
Wave 3:                   Task 4 (CDC skew injection + detection)
Wave 4:                   Task 5 (verification runs)
```

Commit strategy (repo requires `git commit -s`): one commit per task, tree buildable after each —
1. `pd_client` helpers; 2. flag plumbing + `Switches.enable_keyspace_group` (inert until Task 3);
3. general keyspace-group setup; 4. CDC skew injection + detection.

Rollout note: the ability is default-on for **all** random lanes. tidb/upgrade/replication lanes
should stay green (assignment is transparent); the cdc lane goes red only from Task 4's skew —
the intended TDD posture until the `get_min_tso` fix lands. If any lane must stay green meanwhile,
run it with `--no-keyspace-group`.

## Risks / open questions

| # | Item | Status / mitigation |
|---|---|---|
| 1 | Pre-alloc keyspaces land in group 0 | Verified (`pd-cse pkg/keyspace/keyspace.go:192,211-214`); explicit PATCH required and sufficient |
| 2 | Group APIs in Normal PD mode | Verified: group manager is API-mode-only (`pd-cse server/server.go:513-515`); ability forces microservice mode, skipping the 10% Normal-mode coverage while on (accepted; code comment) |
| 3 | Member address format | Avoided by `POST .../alloc {"replica":2}` (auto-selects from the TSO svc nodes) |
| 4 | `reset-ts` semantics | Verified: group-0-only; string `tso`; `force-use-larger=true` skips upper-bound check |
| 5 | Group-0 jump side effects | Backup safe (`native_br` already uses `get_min_tso`, `components/native_br/src/backup.rs:205-217`); GC/safepoint-v2, SYSTEM keyspace, downstream `LocalTidb` not on the CDC read path; jump is forward-only and PD is per-iteration. Watch TiDB TSO caching behavior after reassignment in the first live run |
| 6 | `GetMinTS` error window | New group's primary may be unelected right after creation → readiness wait in the setup helper before any component start |
| 7 | Detection fidelity | Detection is wording-independent (supervisor reacts to the TiCDC *process exit* within ~100ms, via the existing panic-hook chain; `set_panic_hook(false, ...)` is already installed at test line 39). The #6276 FATAL grep is only post-mortem attribution; verify it once on the first red run |
| 8 | Panic timing | Panic needs a commit after the jumped resolved-ts → inject at `TEST_DURATION/2` with ≥30s remaining (asserted); TiCDC should FATAL within ~2-5s of injection (resolved-ts advance tick + next commit), and the test process exits ~100ms later |
| 9 | `tidb_next_gen=1` variant | `PD_NEXT_GEN_BIN` path uses a different PD build; SYSTEM keyspace stays in group 0 — validate only if the next-gen lane is in scope |
| 10 | Docker PD image | `docker-run-random.sh` defaults `PD_VERSION=v8.5.0`; must point to an image with the keyspace-group APIs, else group creation fails fast with a loud error |
| 11 | Upgrade lane | Group metadata is etcd-persisted and should survive PD rolling upgrade; TSO group primaries re-campaign on the new binaries — validated by Task 5 step 2; if flaky, run upgrade lane with `--no-keyspace-group` until understood |
| 12 | `restart_tso_svc` interaction | With user keyspaces on group 1, TSO-svc restarts now exercise group-primary re-election on the txn path (extra coverage, `test_tidb.rs:949-982`); watch first tidb-lane run for TSO unavailability windows |
