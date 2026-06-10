# Design: random CDC test for multi-tenant TiCDC

## Background

The random-test harness already runs long-lived Rust tests from `tests/random` through `scripts/docker-random`. The Docker runner builds `random-bin`, then executes a test named `test_random_${TESTNAME}` in a loop. A new CDC scenario should therefore add a Rust test named `test_random_cdc` and a docker helper that passes `--test cdc`.

The repository already has most building blocks needed by this scenario:

- `tests/random/test_tidb.rs` starts a real PD, one TiDB per pre-allocated keyspace, CSE TiKV servers, and TiKV workers.
- `tests/random/test_tpc.rs` wraps `go-tpc` for TPCC prepare, run, check, and cleanup.
- `components/test_cloud_server/src/sync_diff_inspector.rs` wraps `/usr/bin/sync_diff_inspector` and provides periodic consistency checks.
- `components/test_cloud_server/src/ticdc.rs` defines TiCDC OpenAPI request structs such as `ChangefeedParams` and `ChangefeedReplicaConfig`.
- `scripts/docker-random/Dockerfile.tidb` already includes `/go-tpc`, `/pd-server`, `/tidb-server`, and `/usr/bin/sync_diff_inspector`; the CDC binary for this test must come from `hub.pingcap.net/kvaas/ticdc:dev`.

The new test should focus only on multi-tenant TiCDC behavior: multiple upstream keyspaces, one upstream TiDB per keyspace, one shared downstream TiDB, one TPCC workload per keyspace, one changefeed per keyspace, and one sync-diff-inspector loop per keyspace.

## Goals

- Add a new random test source file `tests/random/test_cdc.rs` containing `test_random_cdc`.
- Add a new docker-random helper `scripts/docker-random/cdc.sh`.
- Make the number of keyspaces configurable from random-test script arguments, defaulting to `2`.
- Reuse existing random-test helpers instead of adding a separate framework.
- Keep the topology simple and deterministic enough for debugging.

## Non-goals

- Do not add new CDC product features.
- Do not test TiFlash, Jepsen, backup/restore, load-data, or unrelated random workloads in this scenario.
- Do not introduce a generic process-management abstraction unless existing helpers are insufficient.
- Do not replace existing `test_random_replication`; this test covers standalone multi-tenant TiCDC rather than replication-worker chaos.

## Target topology

```text
                      real PD
                        |
        +---------------+----------------+
        |                                |
   CSE TiKV cluster                multi-tenant TiCDC
        |                                |
        |                         changefeed ks1
        |                         changefeed ks2
        |                         ...
        |
+-------+--------+     +-------------------------------+
| upstream TiDB  | --> | shared downstream TiDB         |
| keyspace 1     |     | database: tpcc_ks1             |
+----------------+     | database: tpcc_ks2             |
                       | ...                           |
+----------------+     +-------------------------------+
| upstream TiDB  |                 ^
| keyspace 2     |                 |
+----------------+          sync-diff-inspector per keyspace
```

For `N` keyspaces, the test owns these per-keyspace resources:

- one upstream TiDB already created by `TidbCluster::start_tidb(N, ...)`;
- one TPCC database on that upstream, named with the keyspace id, for example `tpcc_ks1`;
- one changefeed, for example `random-cdc-ks1`;
- one sync-diff work directory under the test temp directory.

All keyspaces share one downstream TiDB process, but their replicated TPCC tables must remain isolated by database name.

The implementation should keep a single per-keyspace context as the source of truth for names and cleanup state:

```text
CdcKeyspaceCase {
    keyspace_id,          // numeric CSE keyspace id, e.g. 1
    keyspace_name,        // PD/TiDB/TiCDC keyspace name, e.g. ks1
    upstream_conn,
    tpcc_database,
    changefeed_id,
    filter_rules,
    sync_diff_dir,
    sync_point_interval,
}
```

Every port, database name, changefeed id, sync-diff path, workload handle, and cleanup action should be derived from this context to avoid cross-keyspace collisions. The vector of `CdcKeyspaceCase` values must be sorted by `keyspace_id` before use because `KeyspaceManager::get_all_keyspaces()` returns IDs from a map and does not guarantee iteration order.

## Existing code to reuse

### Random-test registration and execution

- Register `mod test_cdc;` in `tests/random/mod.rs`.
- No `tests/Cargo.toml` change is needed because the existing `random` test target already uses `tests/random/mod.rs`.
- `scripts/docker-random/run-random.sh` already runs `/random/random-bin test_random_${TESTNAME} --nocapture`; `--test cdc` will run `test_random_cdc`.
- The test must print a line containing `TEST SUCCEED` and `test_id()` before exit, matching `tests/random/test_tidb.rs` and `tests/random/test_replication.rs`.

Relevant code locations:

- `tests/Cargo.toml` defines `[[test]] name = "random"` with `path = "random/mod.rs"`.
- `tests/random/mod.rs` owns random-test module registration and exports shared helpers such as `Running`, `env_param`, `test_id`, and counters.
- `scripts/docker-random/run-random.sh` constructs the binary test name from `TESTNAME`.

### Cluster and keyspace setup

Reuse the patterns from `tests/random/test_tidb.rs`:

- `prepare_tidb_cluster` for real PD and TiDB binary validation.
- `prepare_cluster` for CSE TiKV cluster startup and `KeyspaceManager` initialization.
- `start_components` for starting upstream TiDB processes.
- `get_tidb_conn_params` / `connect_tidb_opts` for keyspace-specific upstream connections.
- `check_and_stop_components`, `stop_schedulers`, and `verify_cluster` for shutdown and final validation.

Two minimal helper changes are needed:

1. Split `prepare_tidb_cluster` into a default wrapper and a count-aware helper, for example `prepare_tidb_cluster_with_keyspace_count(security_config, switches, initial_keyspace_count)`. The existing `prepare_tidb_cluster` should keep passing `INITIAL_KEYSPACE_COUNT` so `test_random_with_tidb` behavior does not change.
2. Split `start_components` into a default wrapper and a count-aware helper, for example `start_components_with_keyspace_count(..., initial_keyspace_count)`. The CDC test must pass `CDC_KEYSPACE_COUNT` so `TidbCluster::start_tidb` starts one upstream TiDB per pre-allocated keyspace.

`prepare_cluster` already accepts `initial_keyspace_count` and should be reused directly. It creates `KeyspaceManager` entries from real-PD pre-allocated keyspaces by calling `get_pre_alloc_keyspaces(initial_keyspace_count, ...)` and `KeyspaceManager::create_keyspaces(...)`.

The CDC test should build a CDC-specific `Switches` value from `Switches::from_env()` and then normalize it for this scenario:

- force `rep_cdc_newarch = true` because the test is explicitly multi-tenant TiCDC;
- force `tiflash_switch_on = false`, `columnar_switch_on = false`, `jepsen_switch_on = false`, and `unique_workload_switch_on = false` so unrelated workloads stay out of the topology;
- force `ia_table_ratio = 0.0` unless a later design explicitly adds storage-class coverage;
- set `tidb_gc_lifetime = "600s"` to match the replication random test's sync-diff safety margin.

The test should still honor `REP_LOG_LEVEL`, `TEST_DURATION`, and the CDC keyspace count from the environment.

### TPCC workload

Reuse `components/test_cloud_server/src/tpc.rs` and `tests/random/test_tpc.rs`, but avoid `spawn_tpcc` as-is because it chooses a random keyspace and uses `db_name_by_tpc_idx(tpc_idx)`. The CDC test needs stable one-to-one mapping:

```text
keyspace 1 -> upstream TiDB ks1 -> database tpcc_ks1 -> changefeed random-cdc-ks1
keyspace 2 -> upstream TiDB ks2 -> database tpcc_ks2 -> changefeed random-cdc-ks2
```

The simplest design is to add CDC-local helpers in `test_cdc.rs` that use `Tpc` directly:

- `prepare_tpcc_for_keyspace(...)` creates the database, runs `go-tpc tpcc prepare`, and runs `go-tpc tpcc check`.
- `spawn_tpcc_for_keyspace(...)` repeatedly runs `go-tpc tpcc run` for that keyspace until `Running` stops, adds the returned transaction count to `TPCC_COUNTER`, then runs `go-tpc tpcc check`.

The CDC-local helpers should use the same small TPCC settings as `test_tpc.rs` (`warehouses = 2`, `max-procs = 1`, `threads = 4`, run duration `10s`). The constants `TPCC_WAREHOUSES`, `TPCC_MAX_PROCS`, and `TPCC_THREADS` are private in `test_tpc.rs`, so `test_cdc.rs` should either duplicate those small constants locally or make them `pub(crate)` in the same module. Duplicating them locally keeps the change more localized.

Each TPCC helper must derive the connection from `CdcKeyspaceCase.upstream_conn`, not from random keyspace selection. `spawn_tpcc_for_keyspace` should call `Tpc::run(..., ignore_error = true, ...)`, matching the random TPCC behavior, and record returned transactions so final stats reflect CDC workload progress. It should also acquire the keyspace shared lock through `KeyspaceManager::get_keyspace_lock(keyspace_id)` while running prepare/check/run, matching the existing random-test convention that long SQL workloads avoid racing with mutually exclusive keyspace operations.

### TiCDC process and changefeed API

Start one standalone TiCDC process from `CDC_BIN`. The process should be supervised with `tikv_util::sys::process::{ProcessSpawnSpec, spawn_supervisor, ChildSupervisorHandle, StopReason}` rather than a raw `std::process::Child`. This reuses the same fail-fast, parent-death-signal, bounded-stop, and unexpected-exit behavior used by `LocalProvider` in `components/replication_worker/src/provisioned.rs`. The test must install `tikv_util::set_panic_hook(false, <cdc-temp-dir>)` before starting supervised helper processes so watcher-thread panics terminate the test process reliably.

`CDC_BIN` must point to the TiCDC binary copied from `hub.pingcap.net/kvaas/ticdc:dev`, because that image supports multi-tenant TiCDC. The implementation must validate the binary before starting the long-running test by running a cheap version/help command and by failing with stdout/stderr when the expected server flags are unavailable.

The expected process shape is:

```text
/cdc server \
  --addr=127.0.0.1:<cdc-port> \
  --log-file=<tmpdir>/cdc.log \
  --log-level=<switches.rep_log_level> \
  --data-dir=<tmpdir>/cdc \
  --pd=<real-pd-endpoint> \
  --newarch
```

The `--newarch` flag is mandatory for this test and must not depend on `REP_CDC_NEWARCH`. If the `hub.pingcap.net/kvaas/ticdc:dev` binary requires an additional multi-tenant flag, the implementation should detect that from `/cdc server --help` and add it next to `--newarch`; failure to validate the required flags should fail the test during preparation, before starting TiDB/TPCC workloads.

After starting TiCDC, wait for `GET /api/v2/status` to report a healthy response before creating changefeeds. The mocked helper in `components/test_cloud_server/src/ticdc.rs` returns `{"liveness":0}` for this route, and production TiCDC exposes the same health-style endpoint.

Create one changefeed per keyspace through TiCDC OpenAPI v2. Reuse the request-body structs from `components/test_cloud_server/src/ticdc.rs`:

- `ChangefeedParams`
- `ChangefeedReplicaConfig`
- `ChangefeedFilter`

The CDC test should add small response structs locally in `test_cdc.rs` for list/query results, because `components/replication_worker/src/ticdc_util.rs` keeps its TiCDC response structs private to the `replication_worker` crate.

OpenAPI v2 must always receive the keyspace name explicitly:

```text
POST   http://<cdc-addr>/api/v2/changefeeds?keyspace=<keyspace_name>
GET    http://<cdc-addr>/api/v2/changefeeds/<changefeed_id>?keyspace=<keyspace_name>
GET    http://<cdc-addr>/api/v2/changefeeds?keyspace=<keyspace_name>&state=normal
DELETE http://<cdc-addr>/api/v2/changefeeds/<changefeed_id>?keyspace=<keyspace_name>
```

This is intentionally different from `test_random_replication`, which uses the replication-worker proxy with `?keyspace_id=<numeric_id>`. The expected standalone TiCDC OpenAPI v2 contract for this scenario is that `?keyspace=<keyspace_name>` selects the keyspace, for example `ks1`, and the query parameter is authoritative. Numeric keyspace ids should remain internal test identifiers for CSE, logging, database naming, and sync-diff directories.

Because this contract is provided by the custom TiCDC image rather than by code in this repository, the implementation must validate it during preparation before any TPCC data is written. After TiCDC health succeeds, issue `GET /api/v2/changefeeds?keyspace=<first_keyspace_name>` and require a valid list response shaped like `{total, items}`. If the image does not accept `?keyspace=<name>`, abort the test with the URL, status, and response body. Do not fall back to the replication-worker `?keyspace_id=<id>` proxy shape in this standalone test.

For each keyspace, build the create request as follows:

- `changefeed_id`: `random-cdc-<test_id>-ks<keyspace_id>` when `test_id()` is non-empty, otherwise `random-cdc-ks<keyspace_id>`. Use only letters, digits, and `-` so the ID satisfies TiCDC's changefeed ID format.
- `sink_uri`: shared downstream TiDB, for example `mysql://root@127.0.0.1:<downstream-port>`.
- `start_ts`: timestamp taken from the upstream real-PD/CSE cluster before TPCC schema/data preparation.
- `replica_config.enable_sync_point`: `true`.
- `replica_config.sync_point_interval`: use one selected interval for all changefeeds in a test iteration. Use the documented stable minimum `30s`. Store the selected value in each `CdcKeyspaceCase` and pass the same value to `SyncDiffer`.
- `replica_config.ignore_ineligible_table`: `Some(true)`, matching `test_random_replication`.
- `replica_config.filter.rules`: include only that keyspace's TPCC database, for example `` `tpcc_ks1`.* ``.

After every write operation, re-query TiCDC and verify the observable state:

- after create, query until the changefeed appears and reaches `normal`;
- after delete, query until the changefeed is absent or in a terminal removed/not-found state;
- if the API returns a non-success status, log method, URL, keyspace id, keyspace name, request body, status, and response body.

Creation should retry boundedly only for transient TiCDC readiness errors such as `CDC:ErrServerIsNotReady` or coordinator initialization responses. `CDC:ErrChangeFeedAlreadyExists` is not retryable; it indicates an ID/data-dir collision and should fail with diagnostics.

### Downstream TiDB

Start a single downstream TiDB process in local mode for the shared sink. The implementation can mirror the lightweight downstream pattern from `LocalProvider` in `components/replication_worker/src/provisioned.rs`, which starts TiDB with:

```text
--store=unistore
--path=<data-dir>
--P=<port>
--status=<status-port>
--config=<config-file>
```

The downstream process should also use `tikv_util::sys::process` supervision. Its config should include the same local-mode safety setting used by `LocalProvider` (`security.enable-sem = false`) so the test can write the `mysql.tidb` compatibility row.

Use deterministic ports inside the docker-random container, following the replication test's existing convention (`9001` for downstream SQL is acceptable), but keep the values derived from one local downstream context so future port changes are centralized. The downstream port must not overlap with upstream TiDB ports (`TIDB_PORT` defaults to `4000` and upstream keyspaces use consecutive indexes).

The downstream must be initialized before creating changefeeds:

- wait for the TiDB HTTP health/status endpoint to report ready;
- connect as `root` with database `test` or `information_schema` only after health succeeds;
- write the `mysql.tidb` row for `tikv_gc_safe_point` using an idempotent statement such as `REPLACE INTO mysql.tidb ...`, or tolerate duplicate-key errors, to avoid `SET tidb_snapshot` failures in sync-diff-inspector;
- do not create replicated TPCC tables manually on the downstream. TiCDC should replicate the upstream `CREATE DATABASE IF NOT EXISTS` and TPCC DDL. The sync-diff worker already tolerates temporarily missing tables through `skip_non_existing_table = true`.

## Test lifecycle

### Preparation

1. Initialize logging and panic hook.
2. Read CDC-specific environment parameters:
   - `CDC_KEYSPACE_COUNT`, default `2`, minimum `1`. Reject `0`, reject values larger than `u16::MAX`, and keep the parsed value as the single source of truth for PD pre-allocation, upstream TiDB count, case construction, and acceptance logging.
   - `TEST_DURATION`, default consistent with TiDB random tests.
   - `REP_LOG_LEVEL` for TiCDC and sync-diff logs.
3. Build a Tokio runtime.
4. Prepare DFS and security config.
5. Build normalized CDC switches as described in the cluster setup section.
6. Start real PD with `CDC_KEYSPACE_COUNT` pre-allocated keyspaces.
7. Start the CSE TiKV cluster with the same keyspace count.
8. Start upstream TiDB for all keyspaces.
9. Start one downstream TiDB and initialize the `mysql.tidb` compatibility row.
10. Start one multi-tenant TiCDC with `--newarch` and wait for `/api/v2/status`.
11. Read `KeyspaceManager::get_all_keyspaces()`, sort the IDs, resolve names/connection parameters, and build all `CdcKeyspaceCase` values.

### Per-keyspace setup

For each `CdcKeyspaceCase`:

1. Record `start_ts` before TPCC prepare by obtaining a fresh upstream timestamp from the real-PD/CSE cluster.
2. Create a changefeed for only that database using `?keyspace=<keyspace_name>` and the case's filter rules.
3. Wait until the changefeed reaches `normal`.
4. Prepare TPCC in upstream database `tpcc_ks{keyspace_id}` by running `CREATE DATABASE IF NOT EXISTS`, `go-tpc tpcc prepare`, and `go-tpc tpcc check`.
5. Create a `SyncDiffer` with:
   - upstream: that keyspace's upstream TiDB connection;
   - downstream: shared downstream TiDB connection;
   - tables: only `` `tpcc_ks{keyspace_id}`.* ``;
   - work directory: `<tmpdir>/sync_diff/ks{keyspace_id}`;
   - compare interval: the same sync-point interval used in the changefeed request.

Creating the changefeed before TPCC preparation is intentional. It avoids missing the initial TPCC schema and data without requiring a separate bootstrap snapshot mechanism. Waiting for the changefeed to become `normal` before TPCC prepare also catches TiCDC startup/API/keyspace errors before workload data is written.

### Workload and consistency loop

1. Create one shared `Running` flag.
2. Spawn one TPCC workload task per keyspace.
3. Let each `SyncDiffer` run periodic comparisons only as an early warning. The authoritative consistency check is the final post-drain verification.
4. Keep the first version simple: no random TiKV restarts, no TiCDC restarts, and no changefeed pause/resume. Those can be added later after the baseline multi-tenant flow is stable.
5. Run until `TEST_DURATION` expires.

The periodic sync-diff workers depend on TiCDC syncpoints. `SyncDiffer::new` waits for the downstream `tidb_cdc.syncpoint_v1` table and skips periodic comparisons until that table is available. Because `SyncDiffer` asserts successful periodic comparisons once it starts, each instance must check only its own TPCC database and must use the same sync-point interval as its changefeed.

### Final verification

1. Stop TPCC workloads and await all handles.
2. Run `go-tpc tpcc check` for each upstream database to verify workload-local consistency.
3. Get a fresh upstream timestamp from the cluster after all workloads stop.
4. For each keyspace, poll TiCDC `GET /api/v2/changefeeds/<id>?keyspace=<name>` until `state == normal` and `checkpoint_tso >= verify_ts`, or call `/synced?keyspace=<name>` if that endpoint is available in the selected TiCDC binary. Log state, checkpoint, error, and response body on every failed wait.
5. For each keyspace, call `SyncDiffer::must_wait_sync_to(verify_ts, WAIT_SYNC_TIMEOUT, NO_PROGRESS_TIMEOUT, sync_point_interval)`.
6. Stop all `SyncDiffer` loops.
7. Delete all changefeeds and re-query to verify removal.
8. Stop TiCDC, downstream TiDB, upstream TiDB, TiKV cluster, and PD.
9. Print `TEST SUCCEED` with elapsed time, keyspace count, region count, and TPCC transaction count.

The final timestamp must be taken after all TPCC tasks have stopped. Taking it earlier can miss writes that are still in flight; taking it after stopping all workloads gives a clear binary target for TiCDC checkpoint and sync-diff verification.

### Cleanup order

Cleanup should be best-effort but deterministic:

```text
stop TPCC tasks
wait TPCC task handles
run final go-tpc checks
wait changefeed checkpoint/syncpoint progress
run final sync-diff checks
stop sync-diff workers
delete changefeeds
stop TiCDC
stop downstream TiDB
check and stop upstream TiDB components
stop schedulers
verify CSE cluster
stop CSE TiKV cluster
stop PD
```

Use a small CDC-local owner struct that stores supervised handles and case contexts, and provide explicit cleanup methods for each phase. Child-process cleanup should use `ChildSupervisorHandle::stop_and_join(StopReason::Destroy)`. Panics during workload or verification should still attempt to stop TiCDC and downstream TiDB through the guard/cleanup path; the docker runner remains the final safety net and should kill remaining processes if the test process exits early.

## Docker-random integration

Add `scripts/docker-random/cdc.sh` by following `replication.sh` closely:

- `set -euo pipefail`
- default `WORKDIR=/data/nvme1n1/$LOGNAME/random`
- default `LOGDIR=/data/nvme0n1/$LOGNAME/random`
- conservative defaults such as `CONCURRENCY=4`, `CPU=4`, `MEMORY=8g`
- support `--work-dir`, `--log-dir`, `--concurrency`, `--cpu`, `--memory`, `--memory-profile`, `--make-bin`, `--git-no-update`, `--`, and `--help`
- run `./make-bin.sh`
- call `./docker-stop-random.sh --test cdc`
- call `./docker-run-random.sh --test cdc --path-with-suffix --log-path "$LOGDIR/cdc-logs" --tmp-path "$WORKDIR/cdc-tmp" ...`

The CDC wrapper should pass options that keep unrelated workloads out of the container defaults, for example:

```text
--no-tiflash
--no-jepsen
--no-remote-cop
--async-commit-ratio 0.0
--ia-table-ratio 0.0
--oss-chaos-ratio 0.0
```

These wrapper defaults are a second line of defense; `test_random_cdc` should still normalize its `Switches` internally so a direct local invocation does not accidentally start unrelated workloads.

Add a new runner argument:

- `docker-run-random.sh --cdc-keyspace-count <N>` forwards to `run-random.sh`.
- `run-random.sh --cdc-keyspace-count <N>` exports `CDC_KEYSPACE_COUNT=<N>`.

Update help text in:

- `scripts/docker-random/docker-run-random.sh`
- `scripts/docker-random/run-random.sh`
- `scripts/docker-random/docker-stop-random.sh`
- `scripts/docker-random/README.md`
- `scripts/MAINTAINER_GUIDE.md` docker-random file list

Update `docker-run-random.sh` image selection so `cdc` uses `Dockerfile.tidb`, same as `with_tidb` and `replication`. Use a properly grouped condition such as `^(with_tidb|replication|cdc)$` rather than extending the current ungrouped regex.

Keep `Dockerfile.tidb` generic by preserving the `TICDC_VERSION` build argument, but make the CDC image build pass `--build-arg TICDC_VERSION=dev`. This satisfies the CDC scenario's `hub.pingcap.net/kvaas/ticdc:dev` requirement without silently changing the TiCDC image used by existing `with_tidb` or `replication` random tests.

Update `run-random.sh` process cleanup and failure-log collection:

- include `cdc` in the branch that kills `/tidb-server`, `/pd-server`, `/tikv-server`, `/tikv-worker`, `/go-tpc`, `/cdc`, and `minio`;
- copy CDC helper logs from a deterministic temp prefix such as `$TMPDIR/cdc*`;
- copy per-keyspace sync-diff directories from the CDC temp directory, not only from `$TMPDIR/rep*/sync_diff`;
- keep `KEEP_TMP_ON_ERROR` behavior unchanged.

## Failure handling and diagnostics

- Every external process should write logs under the per-iteration temp directory so `run-random.sh` can copy them on failure.
- `SyncDiffer` already writes `diff_config.toml`, output logs, and summaries under its work directory; keep one directory per keyspace.
- On changefeed creation failure, log method, URL, keyspace id, keyspace name, request body, status, and response body.
- Add bounded waits and diagnostics for TiCDC binary validation, TiCDC health, downstream TiDB health, changefeed creation, changefeed normal/running state, TPCC prepare/start, checkpoint or syncpoint progress, and sync-diff results.
- On sync-diff failure, include the keyspace id, keyspace name, database name, upstream connection, downstream connection, and summary snapshots.
- Use unique per-iteration names where external state may persist: changefeed ids, work directories, and temporary process directories should include `test_id()` or the temp directory path when practical.
- Treat unexpected exits from TiCDC or downstream TiDB as fatal. Supervised helper processes should panic through their watcher thread; the test panic hook should terminate the whole random-test process instead of letting the main workload continue against a dead helper.
- Keep `KEEP_TMP_ON_ERROR` behavior unchanged.

## Performance and resource considerations

This is a random infrastructure test, but it still runs against a high-performance storage engine and should not add avoidable hot-path overhead:

- Build all per-keyspace names, filter rules, work directories, connection parameters, and URLs once in `CdcKeyspaceCase`; do not rebuild them inside TPCC run loops or polling closures except for small log strings.
- Keep TPCC settings small and deterministic for the baseline (`warehouses = 2`, `threads = 4`, one workload per keyspace) so two keyspaces fit within the default `CPU=4`, `MEMORY=8g` docker wrapper settings.
- Poll TiCDC status/checkpoint with bounded intervals and short-lived response bodies; do not retain historical response bodies except the last one needed for diagnostics.
- Keep sync-diff scope narrow: each `SyncDiffer` should compare only one database wildcard, not all downstream databases.
- Do not add generic process-management, HTTP-client, or workload abstractions unless the local helper code becomes duplicated enough to obscure the test flow.

## Acceptance criteria

- `scripts/docker-random/cdc.sh --help` documents the CDC scenario and accepts the same wrapper options as existing helper scripts.
- `./docker-run-random.sh --test cdc --cdc-keyspace-count 2 ...` runs `test_random_cdc`.
- The default test creates exactly two keyspaces and two changefeeds.
- Each keyspace uses a distinct TPCC database on the shared downstream TiDB.
- Each keyspace has an independent sync-diff-inspector loop.
- The test prints `TEST SUCCEED` only after all final sync-diff checks pass.
- On failure, logs include TiDB, PD, TiKV, TiKV worker, TiCDC, go-tpc, and sync-diff artifacts.
- `docker-run-random.sh` builds the CDC image with `TICDC_VERSION=dev` without changing the default TiCDC image for existing random tests.
- Changefeed API operations use `?keyspace=<keyspace_name>` for standalone TiCDC and never copy the replication-worker proxy's `?keyspace_id=<numeric_id>` URLs.
- Final verification waits for each changefeed checkpoint/syncpoint to reach the post-workload `verify_ts` before declaring success.

## Runtime validation requirements

These checks are part of the implementation contract and should run during test preparation or startup:

- Validate `CDC_BIN` exists, is executable, and supports `server`, `--pd`, `--addr`, `--data-dir`, and `--newarch` for the selected `hub.pingcap.net/kvaas/ticdc:dev` image.
- Validate the selected TiCDC OpenAPI accepts `?keyspace=<keyspace_name>` before writing TPCC data, then validate create, list/query, and delete by re-querying after every write.
- Validate the selected sync-point interval before creating all changefeeds. Select `30s` and use that same interval consistently for changefeed config, checkpoint waits, and `SyncDiffer` retries.
- Validate downstream TiDB accepts the `mysql.tidb` `tikv_gc_safe_point` compatibility row before creating changefeeds.
- Validate `SyncDiffer::must_wait_sync_to` observes progress for every keyspace independently; if progress stalls, diagnostics must include the last TiCDC checkpoint and the last sync-diff summary for that keyspace.
