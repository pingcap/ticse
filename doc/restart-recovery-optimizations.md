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
    - If a shard has `mem_table_count > 1` (meaning there are immutable memtables queued), it calls
      `trigger_flush(shard)`.
    - Waits until the shard’s `mem_table_count` drops to 1, or timeout is reached.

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
- Crash restart: no effect (shutdown hook is not executed).

## Option B: Drop Peer On Huge Gap (Wait For Snapshot)

Option B addresses the case where synchronous replay at startup is too expensive by removing the
local peer (tombstone) and relying on PD to schedule a new peer later, initialized via snapshot
from the leader.

### Definitions

During recovery, rfstore computes a “replay gap” per shard:

- `applied_index`: KvEngine’s persisted `Shard.write_sequence` (from local shard state).
- `preprocessed_index`: rfstore’s `RaftState.last_preprocessed_index` (from rfengine state).
- `gap = preprocessed_index - applied_index`

### How it works

If `gap` exceeds `recover-skip-replay-threshold`, rfstore will **tombstone the local peer during
startup**.

- File: `components/rfstore/src/store/recover.rs`
- Implementation location: `RecoverHandler::iterate` (meta iterator stage)
  - The peer is marked `Tombstone` in `RegionLocalState`.
  - Peer states are cleared and raft logs are truncated (`TRUNCATE_ALL_INDEX`).
  - The kvengine shard meta (`KV_ENGINE_META_KEY`) is cleared.
  - The shard’s `ChangeSet` is not yielded to KvEngine, so KvEngine will not load it.

Operationally, the store is treated as missing that replica. PD is expected to schedule a new peer
in the future (initialized via snapshot from the leader).

Config:

```toml
[kvengine]
recover-skip-replay-threshold = 500000
```

Default: unset (disabled). When set, it must be > 0.

Warnings:

- This temporarily reduces replication for affected regions.
- Use only when the cluster has sufficient redundancy and fast process restart is prioritized.

Observability:

- Prometheus counter: `rfstore_recover_dropped_peers_total{reason="huge_gap"}`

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
  - `test_meta_iter_drop_peer_on_huge_gap`

## Suggested rollout

1. Enable Option A for planned restarts first (low risk), measure shutdown time and restart time.
2. If startup time is still unacceptable in crash-restart scenarios, consider Option B1.
3. Use Option B2 only as an emergency/operational escape hatch.
