# RCA with CI logs: `test_random_all` node stop timeout

## Scope
- PR: https://github.com/tidbcloud/cloud-storage-engine/pull/4749
- Failing run: https://github.com/tidbcloud/cloud-storage-engine/actions/runs/23039241426/job/66913856534
- Commit under test: `30238a5c1d` (`tests: ignore extra raft batch fields in drop trace`)
- Log artifact: `target/gha-23039241426-job-66913856534/artifacts/run.log`

## Conclusion (field-level)
The blocking field is:
- `RaftBatchSystem.apply_pool: Option<tokio::runtime::Runtime>`

It blocks stop because dropping `tokio::runtime::Runtime` can wait indefinitely for spawned work to stop:
- tokio 1.26 runtime docs: drop waits forever (`runtime/runtime.rs` lines 37-40)
- runtime drop path enters scheduler shutdown (`runtime/runtime.rs` lines 410-424)
- blocking pool drop uses `shutdown(None)` (`runtime/blocking/pool.rs` lines 276-279)
- `shutdown(None)` waits until all shutdown senders are dropped (`runtime/blocking/shutdown.rs` lines 30-34, 67-69)

So if apply-pool tasks do not quiesce quickly, `force_stop` can stall long enough to hit the 30s watchdog and trigger downstream broadcast timeout panic.

## Log evidence chain

### 1. Stop starts for the failing attempt
- `run.log:341792`
  - `node stopping` `[force=false] [store=1007] [node=4]`

### 2. `drop_servers.node` enters `Node.system` drop
- `run.log:343520`
  - `tikv force stop step begin` `[step=drop_servers.node] [store_id=1007]`
- `run.log:343524`
  - `node drop field begin` `[field=system] [store_id=1007]`

### 3. All explicitly logged `RaftBatchSystem` fields finish
- `run.log:343540`
  - `raft batch system drop done` `[store_id=1007]`

### 4. But stop never returns from `system` drop
After line `343540`, before fatal (`380023`), there is no:
- `node drop field done` `[field=system] [store_id=1007]`
- no `tikv force stop step done` for `drop_servers.node`
- no `cluster.rs:394` `node stopped` for node 4

### 5. Watchdog confirms the stop call is still blocked
- `run.log:360600` `waited=10s`
- `run.log:371283` `waited=20s`
- `run.log:379668` `waited=30s`

### 6. Store remains down, schema broadcast eventually panics
- `run.log:380023`
  - `broadcast schema file timeout, uri http://127.0.0.1:25004/schema_file?keyspace_id=87&file_id=3124`

## Why this maps to `apply_pool`
Our debug drop helper in `components/rfstore/src/store/store_fsm.rs` destructures and logs:
- `conf`, `router`, `workers`, `peer_receiver`, `store_fsm`, `join_handles`, `io_sender`
- then uses `..`

So anything covered by `..` is not explicitly logged in our helper.

On PR base branch (`origin/cloud-engine`), `RaftBatchSystem` has one extra field:
- `apply_pool: Option<tokio::runtime::Runtime>`
  - `origin/cloud-engine:components/rfstore/src/store/store_fsm.rs` lines 104-117

Also, that field is populated at spawn:
- `self.apply_pool = Some(runtime);`
  - `origin/cloud-engine:components/rfstore/src/store/store_fsm.rs` line 373

Given:
1. explicit fields are all dropped and logged done,
2. control still does not return to `Node` (`node drop field done system` missing),
3. only unlogged `RaftBatchSystem` field on merge base is `apply_pool`, and
4. dropping tokio runtime can block indefinitely,

the blocking field is `apply_pool`, and the blocking reason is runtime shutdown waiting for outstanding work.

## Notes
- Earlier stop attempts in the same run for store `1007` *did* finish (`node drop field done system` present), so this is timing/load dependent (flake), not deterministic.
- This root cause is specific to PR merge build against base `cloud-engine` (which includes `apply_pool` in `RaftBatchSystem`).
