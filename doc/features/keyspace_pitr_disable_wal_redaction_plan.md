# Keyspace PiTR Disable and WAL Redaction Plan

## 1. Background

We need to support disabling PiTR (point-in-time restore) for specific keyspaces.
The keyspace configuration lifecycle should match the existing encryption behavior:

- the config is initialized at the first whole-keyspace split/create,
- the config is propagated into shard properties,
- runtime behavior reads this persisted shard-level signal.

When PiTR is disabled for a keyspace, we want to reduce object storage cost by
redacting WAL write-batch payload during WAL chunk upload:

- replace sensitive/unused payload bytes with zeroes,
- rely on chunk compression to shrink uploaded data size.

## 2. Goals

- Add keyspace-level PiTR enable/disable config in PD keyspace metadata.
- Propagate PiTR disable state to shard properties at first whole-keyspace
  split/create, and inherit this state on later child splits.
- Carry PiTR disable state into rfengine WAL `PeerBatch` metadata.
- Redact upload-path WAL payload for PiTR-disabled keyspaces.
- Reject PiTR restore requests for PiTR-disabled keyspaces.

## 3. Non-goals (V1)

- Backfilling existing keyspaces created before this feature.
- Supporting runtime toggle propagation to already-created shards.
- Redacting historical WAL data written before WAL V3 rollout.

## 4. Key decisions

- Keyspace config shape: `pitr: {"enabled": bool}`.
- V1 mutability: immutable after init (future toggle can be added later).
- Existing keyspaces: no backfill, default behavior remains PiTR enabled.
- Redaction stage: DFS WAL chunk upload path.
- Redaction fallback: if parsing/transformation is uncertain, keep original
  bytes and continue upload.
- WAL format update: introduce V3.

## 5. API/config model

### 5.1 PD keyspace config

Add `pitr` entry in keyspace config map:

- key: `"pitr"`
- value: JSON serialized struct `KeyspaceConfigPitr { enabled: bool }`
- default when absent: `enabled = true`

This mirrors the existing encryption config style.

### 5.2 Restore API behavior

For PiTR restore requests, `cloud_worker` checks target keyspace config first:

- if `pitr.enabled == false`, reject request with explicit error,
- normal restore flow remains unchanged.

## 6. Shard property propagation

Introduce new shard property key in kvengine metadata:

- `"_pitr_disabled"` with value `[1]` means PiTR disabled,
- absence means PiTR enabled (default).

Propagation strategy (same timing as encryption):

1. During whole-keyspace split/create flow, fetch keyspace PiTR config from PD.
2. Carry keyspace PiTR decision in split header `flag_data`.
3. In `build_split_pb`, set `"_pitr_disabled"` on split output shards when either:
   - the parent shard already has `"_pitr_disabled"`, or
   - the shard is whole-keyspace and split `flag_data` marks that keyspace as
     PiTR disabled.
4. On peer apply/version-change/snapshot paths, refresh runtime
   `pitr_disabled` from shard properties.

## 7. WAL format update (V3)

### 7.1 Why V3 is required

We need deterministic per-batch PiTR metadata in WAL bytes for DFS redaction.
Embedding this into `PeerBatch` requires changing wire layout, so WAL version is
bumped.

### 7.2 V3 `PeerBatch` wire format

`peer_batch_len` is placed at the beginning and includes header + body.

```
PeerBatchV3
  peer_batch_len (u32)  // total bytes of this PeerBatch
  keyspace_id    (u32)
  peer_id        (u64)
  region_id      (u64)
  flags          (u32)  // bit0: pitr_disabled, others reserved
  truncated_idx  (u64)
  first_index    (u64)
  end_index      (u64)
  states_len     (u32)
  repeated states
  repeated log_end_offset
  repeated raft_log_op
```

Flag bits:

- `0x1`: PiTR disabled for this batch.

### 7.3 Compatibility

- Writer emits V3.
- Reader supports both V2 and V3.
- V2 decode path keeps previous behavior.
- V3 decode uses `peer_batch_len` for framing.

## 8. DFS WAL chunk redaction

Redaction is applied in DFS upload path before chunk compression/upload.

For each WAL write batch:

1. Parse WAL batch payload.
2. Iterate `PeerBatch` records.
3. If `flags & 0x1 != 0` (PiTR disabled), redact:
   - zero all state value bytes,
   - zero all raft log data bytes,
   - zero variable header fields:
     - `truncated_idx`, `first_index`, `end_index`, `states_len`.
4. Keep structural fields unchanged:
   - `peer_batch_len`, `keyspace_id`, `peer_id`, `region_id`, `flags`.
5. Recompute WAL batch checksum and continue upload.

On parse/transform failure:

- emit metric/log,
- keep original bytes for upload (fail-open for safety/availability).

## 9. Observability

Add counters/gauges for:

- redacted peer batches,
- redacted bytes,
- redaction skipped/fallback count,
- PiTR restore rejected due to disabled config.

Add structured logs for:

- keyspace PiTR config fetch result in split flow,
- redaction fallback reasons,
- PiTR request rejection.

## 10. Testing plan

### 10.1 Unit tests

- PD keyspace `pitr` config parse/default behavior.
- Split `flag_data` encoding/decoding with backward compatibility.
- `build_split_pb` sets `"_pitr_disabled"` correctly for both:
  - whole-keyspace split config propagation,
  - child-split inheritance from parent shard metadata.
- Peer runtime state refresh from shard property.
- WAL V2/V3 decode compatibility.
- V3 `peer_batch_len` framing and boundary validation.
- Redaction transformation correctness and checksum regeneration.

### 10.2 Integration tests

- PiTR-enabled keyspace: PiTR request passes.
- PiTR-disabled keyspace: PiTR request rejected.
- Mixed keyspaces in same store workload:
  - only disabled keyspace batches redacted.
- Upgrade scenario with existing V2 WAL files remains readable.

## 11. Rollout

1. Land V3 read support first (if split rollout is needed).
2. Enable V3 write path.
3. Enable DFS redaction logic gated by V3 flags.
4. Enable PiTR request rejection based on keyspace config.

No migration is required for old keyspaces in V1.

## 12. Risks and follow-up

Risks:

- malformed input during redaction path,
- behavior drift between split propagation and peer runtime refresh.

Mitigations:

- strict parser checks + fail-open upload fallback,
- targeted tests for split/apply/snapshot state refresh,
- metrics to detect redaction bypass frequency.

Follow-up items:

- runtime PiTR toggle + shard property propagation,
- optional backfill tooling for existing keyspaces,
- policy-level controls for normal-restore behavior on PiTR-disabled keyspaces.
