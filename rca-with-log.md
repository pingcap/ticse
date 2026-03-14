# RCA with CI logs + gdb backtrace: `test_random_all` node stop timeout

## Scope
- Issue: https://github.com/tidbcloud/cloud-storage-engine/issues/4752
- PR that added extra shutdown logs: https://github.com/tidbcloud/cloud-storage-engine/pull/4749
  - Failing run (example): https://github.com/tidbcloud/cloud-storage-engine/actions/runs/23039241426/job/66913856534
  - Log artifact (example): `target/gha-23039241426-job-66913856534/artifacts/run.log`
- PR with attempted fixes (still failing in CI): https://github.com/tidbcloud/cloud-storage-engine/pull/4755
  - Run referenced in the issue discussion: https://github.com/tidbcloud/cloud-storage-engine/actions/runs/23080407993/job/67051866813?pr=4755

## Conclusion
The *field-level* symptom is still correct:
- Node stop blocks while dropping `rfstore::store::store_fsm::RaftBatchSystem.apply_pool: Option<tokio::runtime::Runtime>`.

The *code-level* root cause (new finding, confirmed by gdb) is:
- An apply-pool worker thread is blocked inside `kvengine::txn_chunk_manager::TxnChunkManagerCore::get()`, which calls `futures_executor::block_on(tokio::sync::RwLock::read())`.
- While that thread is blocked, `tokio::runtime::Runtime` shutdown can wait forever. This prevents `RaftBatchSystem::drop_apply_pool()` from returning, which keeps `Node::stop()` stuck until the 30s watchdog fires.

In short:
`RaftBatchSystem::drop_apply_pool()` hangs because an apply task blocks the apply-pool thread by synchronously waiting on a Tokio async lock.

## Log evidence chain (CI)
The shutdown log pattern is consistent across failures:

1. Stop starts:
   - `node stopping` (store/node id)
2. `drop_servers.node` enters `Node.system` drop:
   - `tikv force stop step begin` (drop_servers.node)
   - `node drop field begin` (`system`)
3. Stop never returns from system drop:
   - missing `node drop field done` (`system`)
   - missing `tikv force stop step done` (drop_servers.node)
4. Watchdog repeats:
   - `node stop did not finish in time` (10s/20s/30s)
5. Secondary failures appear (schema broadcast timeout, etc.), but they are downstream.

This establishes that stop is stuck inside the shutdown/drop path, not in user workload logic.

## gdb evidence chain (local reproduction)
When reproducing the hang locally and attaching gdb, two threads clearly show the deadlock/stall:

### Thread A: Node shutdown stuck dropping the apply-pool runtime
Backtrace excerpt:
```
tokio::runtime::blocking::shutdown::Receiver::wait
tokio::runtime::blocking::pool::BlockingPool::shutdown
tokio::runtime::runtime::Runtime drop
rfstore::store::store_fsm::RaftBatchSystem::drop_apply_pool
rfstore::store::store_fsm::RaftBatchSystem::shutdown
cloud_server::tikv_server::TikvServer::force_stop
... random::random_node_restart ...
```

### Thread B: Apply-pool worker blocked in TxnChunkManagerCore::get()
Backtrace excerpt:
```
tokio::sync::rwlock::RwLock<T>::read::{{closure}}
futures_executor::local_pool::block_on
kvengine::txn_chunk_manager::TxnChunkManagerCore::get
kvengine::txn_chunk_manager::TxnChunkManagerCore::load_txn_file_from_ref
kvengine::write::Engine::write_txn_file_ref
kvengine::write::Engine::write
rfstore::store::apply::Applier::handle_resume_txn_file
... ApplyFuture::poll (tokio worker thread) ...
```

These two stacks together show:
- shutdown is waiting for the apply-pool runtime to stop,
- but the apply-pool cannot stop because an apply task is blocked in synchronous `block_on()` on a Tokio lock.

## Why TxnChunkManager can block indefinitely (design bug)
`components/kvengine/src/txn_chunk_manager.rs` uses:
- `tokio::sync::RwLock<Option<TxnChunkEntryData>>` for per-chunk state, and
- `futures::executor::block_on(...)` to use that async lock from sync code paths (including the apply path).

In the captured gdb backtrace we only see the reader side blocked (`RwLock::read` inside
`TxnChunkManagerCore::get`). With additional stage-level lock tracing we then captured the exact
holder path in local `test_random_all` logs (`/tmp/random_hunt_local_1773498736_1.log`):

- `prepare_txn_chunks()` acquires `write_owned()` at
  `components/kvengine/src/txn_chunk_manager.rs:496` and marks stage `acquired`.
- That lock can remain in `acquired` for >2s *before* the spawned async task starts
  (`next_stage=read_dfs`), e.g.:
  - `txn chunk write lock stage held too long ... stage=acquired next_stage=read_dfs held=2.312s`
- After the task starts at `components/kvengine/src/txn_chunk_manager.rs:523-527`, the same lock
  is held through `dfs.read_file().await` (`stage=read_dfs`), e.g.:
  - `txn chunk write lock stage held too long ... stage=read_dfs next_stage=send_result stage_held=1.012s`
  - nearby DFS log: `read file ... .txn ... takes 1.012s`
- The guard is still held until `send_result -> recv_result -> ready` and drop, so readers can
  block in `TxnChunkManagerCore::get()` for the entire interval.

So the concrete current lock-holder code path is:
`TxnChunkManagerCore::prepare_txn_chunks` → `write_owned()` guard captured by spawned task →
`dfs.read_file().await` (and later channel handoff) while still holding the write lock.

There are two compounding problems:

1. **Blocking an apply-pool worker thread**
   - `TxnChunkManagerCore::get()` does `block_on(entry.chunk_data.read())`.
    - If a writer holds the lock, the apply-pool worker thread blocks in a non-cooperative way (not `.await`).
    - During shutdown, Tokio runtime drop waits for worker threads/tasks; blocked threads prevent the runtime from terminating promptly, so `drop_apply_pool()` stalls.

2. **Holding the write lock across slow/blocked operations**
    - `prepare()` holds a write lock while doing IO (`dfs.read_file`, local fs writes/rename).
    - `prepare_txn_chunks()` acquires an *owned* write guard and moves it into an async task that:
      - awaits DFS read, then
      - performs a blocking `crossbeam_channel` send (`tikv_util::mpsc::Sender::send`),
      - and only after the receiver processes the message and drops the guard is the lock released.
    - If the DFS read is slow/stalled or the send/receive path is blocked, the write lock can be held for an unbounded duration.

This explains why “drop apply pool earlier/later” does not fix the issue: the real blocker is an apply task that can become stuck waiting on a lock, and Tokio shutdown waits for that apply task/thread to finish.

## Fix direction (not applied in this document)
The fix needs to eliminate “sync `block_on()` on Tokio async locks” from apply/shutdown critical paths:
- Use sync primitives (`parking_lot`/`std`) for sync code paths, or convert TxnChunkManager APIs to async and use `.await` inside Tokio tasks (no `block_on`).
- Ensure no lock is held across DFS IO or blocking channel sends.
- Make sure early returns/errors always release any “loading” state so waiters do not block forever.
