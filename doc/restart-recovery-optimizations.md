# Restart / Recovery Optimizations (KvEngine + RfStore)

This document summarizes the restart-time optimizations added to reduce the cost of
recovering KvEngine state from RfEngine raft logs.

## Background

KvEngine is backed by Raft logs persisted in RfEngine. If a TiKV node restarts while KvEngine still
has a backlog of unflushed memtables, the missing in-memory state must be reconstructed by
replaying (re-applying) raft logs from RfEngine during startup.

The following changes introduce two optional behaviors:

- Option A: Flush pending KvEngine memtables during graceful shutdown.
- Option B: Avoid blocking startup on shards with an extreme replay gap.

Both options can be enabled together.

## Option A: Flush Pending Memtables On Shutdown

### Goal

Reduce restart replay work for planned restarts by draining pending immutable memtables before the
process exits.

### How it works

- New method: `kvengine::Engine::flush_pending_memtables_on_shutdown(timeout)`
  - File: `components/kvengine/src/engine.rs`
  - Behavior:
    - Iterates all active shards.
    - If a shard has immutable memtables and immutable bytes exceed `max_mem_table_size`, it calls
      `trigger_flush(shard)`.
    - Waits until no shard still exceeds that immutable backlog threshold, or timeout is reached.

- Leader-transfer guard for active draining:
  - File: `components/rfstore/src/store/peer.rs`
  - During `pre_transfer_leader`, if the current leader shard still has large immutable backlog
    (same threshold as above), transfer is temporarily rejected and flush is triggered first.
  - Rejection is bounded by `raftstore.raft-reject-transfer-leader-duration` to avoid liveness risk.

Important: this is **best-effort** and does **not** force a memtable switch.

- Forcing a switch at shutdown would need raft coordination (leaders propose `SwitchMemTable` via
  raft), otherwise it risks violating memtable version invariants across peers.

### Integration point

- Hooked into graceful shutdown:
  - File: `components/cloud_server/src/tikv_server.rs`
  - Function: `TikvServer::force_stop`
  - Timing: after gRPC server stop, before `servers.node.stop()`.

### Config

In `tikv.toml`:

```toml
[kvengine]
# Enable shutdown flush by setting a timeout.
flush-on-shutdown-timeout = "120s"
```

Defaults:

- `flush-on-shutdown-timeout` is unset (disabled)

### Expected effect

- Planned restart: higher shutdown latency (bounded by timeout), reduced restart latency.
- During leader eviction, transfer may be delayed briefly while pending immutable memtables are
  drained by the current leader.
- Crash restart: no effect (shutdown hook is not executed).

## Option B: Defer Replay On Huge Gap

Option B addresses the case where synchronous replay at startup is too expensive by deferring
raft-log replay for shards with an extreme gap, so restart can continue without tombstoning peers.

### Definitions

During recovery, rfstore computes a “replay gap” per shard:

- `applied_index`: KvEngine’s persisted `Shard.write_sequence` (from local shard state).
- `preprocessed_index`: rfstore’s `RaftState.last_preprocessed_index` (from rfengine state).
- `gap = preprocessed_index - applied_index`

### How it works

If `gap` exceeds `recover-skip-replay-threshold`, rfstore will **skip replay for that shard during
startup**.

- File: `components/rfstore/src/store/recover.rs`
- Implementation location: `RecoverHandler::recover_with_apply_ctx` (replay stage)
  - The shard metadata is still yielded to KvEngine and loaded normally.
  - Recovery replay returns early when gap is above threshold.
  - The peer is not tombstoned just due to huge gap.

Operationally, restart latency improves because startup no longer blocks on replaying huge gaps.
Lagging peers catch up later through normal raft log replication/snapshot flow.

Config:

```toml
[kvengine]
recover-skip-replay-threshold = 500000
```

Default: unset (disabled). When set, it must be > 0.

Warnings:

- Affected regions may take longer to become fully caught up after restart.
- Use only when fast process restart is prioritized over immediate full catch-up at startup.

Observability:

- Prometheus counter: `rfstore_recover_deferred_peers_total{reason="huge_gap"}`
- Prometheus counter: `rfstore_transfer_leader_rejected_total{reason="pending_immutable_memtables"}`

## Related knobs

- `kvengine.recover-fetch-max-size`: limits how much raft entry data is fetched per recovery chunk.
  - Config file: `components/kvengine/src/config.rs`
  - Used by rfstore recoverer to bound per-chunk memory.
  - Env override: `RFSTORE_RECOVER_FETCH_MAX_SIZE_MB`.

## Unit tests

- Option A:
  - `components/kvengine/src/tests/mod.rs`
  - `test_flush_pending_memtables_on_shutdown_drains`

- Option B:
  - `components/rfstore/src/store/recover.rs`
  - `test_meta_iter_keep_peer_on_huge_gap`

## Suggested rollout

1. Enable Option A for planned restarts first (low risk), measure shutdown time and restart time.
2. If startup time is still unacceptable in crash-restart scenarios, consider Option B1.
3. Use Option B2 only as an emergency/operational escape hatch.
