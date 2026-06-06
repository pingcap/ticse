# KVEngine Correctness Bug Discovery: Phase 2 Map
## Scope
- Modules: rfstore (engine-related only), kvengine, rfengine
- Priority: data loss (highest); also include wrong answer and unavailability (panic/hang)
- Test budget: <= 8s per case
## Data Flow Summary
Client -> rfstore (Raft apply/preprocess) -> kvengine (prepare/apply change set) and rfengine (persist raft logs) -> DFS/local files
Related components: `components/rfstore`, `components/kvengine`, `components/rfengine`, `components/file_system`
## Scanning Order
1. rfengine
2. kvengine
3. rfstore (engine-related only)
## rfstore Partitioning (engine-related only)
### Group R1: Change set lifecycle (preprocess -> prepare -> apply)
Risk: High
Files: `components/rfstore/src/store/peer.rs`, `components/rfstore/src/store/peer_fsm.rs`, `components/rfstore/src/store/apply.rs`, `components/rfstore/src/store/msg.rs`, `components/rfstore/src/store/rlog/mod.rs`
Must read together: preprocess in peer, prepare in kvengine, apply in apply worker, change set encoding in rlog
Key entry points:
- `components/rfstore/src/store/peer.rs:2132` `preprocess_change_set` (updates shard meta before kvengine apply)
- `components/rfstore/src/store/peer_fsm.rs:2178` `on_prepared_change_set` (prepare result handling)
- `components/rfstore/src/store/apply.rs:1567` `handle_apply_change_set`
- `components/rfstore/src/store/apply.rs:1585` `apply_prepared_change_set` (calls kvengine apply/ingest)
- `components/rfstore/src/store/rlog/mod.rs:178` `get_change_set` (decode from raft log)
Snippet:
```rust
pub(crate) fn on_prepared_change_set(
    &mut self,
    res: kvengine::Result<kvengine::ChangeSet>,
    peer_id: u64,
) {
    if res.is_err() {
        // TODO(x): properly handle this error.
        panic!("{} failed to prepare change set {:?}", self.peer.tag(), res.unwrap_err());
    }
    self.ctx.apply_msgs.msgs.push(ApplyMsg::ApplyChangeSet(res.unwrap()));
}
```
Questions to emphasize: multi-step durability ordering, prepare/apply error handling, recovery replay correctness, wrong answer via meta-before-apply windows
### Group R2: Raft log persistence and engine meta
Risk: High
Files: `components/rfstore/src/store/peer_worker.rs`, `components/rfstore/src/store/peer_storage.rs`, `components/rfstore/src/store/engine.rs`, `components/rfstore/src/store/store_fsm.rs`
Must read together: peer_storage meta writes + rfengine persist + store restart cleanup
Key entry points:
- `components/rfstore/src/store/peer_worker.rs:835` `engine.persist(wb)`
- `components/rfstore/src/store/peer_storage.rs:1050` `write_engine_meta`
- `components/rfstore/src/store/engine.rs:14` `struct Engines` (kv + rfengine)
Questions to emphasize: persist error propagation, crash windows around write_engine_meta, replay correctness
### Group R3: Recovery path and dedup logic
Risk: High
Files: `components/rfstore/src/store/recover.rs`, `components/rfstore/src/store/peer_storage.rs`, `components/rfstore/src/store/store_fsm.rs`
Must read together: recover_change_set + meta dedup + snapshot restore
Key entry points:
- `components/rfstore/src/store/recover.rs:305` `recover_change_set`
- `components/rfstore/src/store/recover.rs:317` `meta.is_duplicated_change_set` guard
- `components/rfstore/src/store/peer_storage.rs:1103` `load_last_peer_state`
Questions to emphasize: recovery skipping committed data, idempotent replays, tail corruption tolerance, wrong answer via skipped apply
### Group R4: Ingest and snapshot glue
Risk: Medium
Files: `components/rfstore/src/store/ingest.rs`, `components/rfstore/src/store/snapshot.rs`, `components/rfstore/src/store/bootstrap.rs`
Must read together: ingest from Rocks -> change set -> kvengine apply
Key entry points:
- `components/rfstore/src/store/bootstrap.rs:84` `initial_change_set` and `kvengine.ingest`
Questions to emphasize: ingest apply ordering vs meta update, crash windows during ingest
### Group R5: kvengine file GC
Risk: High
Files: `components/rfstore/src/store/worker/gc.rs`
Must read together: gc_kv_files + parse/collect file ids + ref tracking
Key entry points:
- `components/rfstore/src/store/worker/gc.rs:159` `gc_kv_files`
Questions to emphasize: GC races with ingest/compaction, deletion of live files
## kvengine Partitioning
### Group K1: Change set prepare/apply and metadata
Risk: High
Files: `components/kvengine/src/prepare.rs`, `components/kvengine/src/apply.rs`, `components/kvengine/src/meta.rs`, `components/kvengine/src/engine.rs`
Must read together: prepare_change_set -> apply_change_set -> ShardMeta.apply_change_set
Key entry points:
- `components/kvengine/src/prepare.rs:50` `EngineCore::prepare_change_set`
- `components/kvengine/src/apply.rs:334` `EngineCore::apply_change_set`
- `components/kvengine/src/meta.rs:31` `struct ShardMeta`
- `components/kvengine/src/meta.rs:298` `ShardMeta::apply_change_set`
Snippet:
```rust
pub fn apply_change_set(&mut self, cs: &pb::ChangeSet) {
    debug_assert!(cs.sequence > 0, "{}: invalid cs: {:?}", self.tag(), cs);
    self.seq = cs.sequence;
    if cs.has_flush() {
        self.apply_flush(cs);
        return;
    }
    if cs.has_compaction() {
        self.apply_compaction(cs.get_compaction());
        return;
    }
}
```
Questions to emphasize: meta update ordering, dedup rules, crash safety between meta and file ops, read correctness vs metadata updates
### Group K2: Flush and compaction pipeline
Risk: High
Files: `components/kvengine/src/flush.rs`, `components/kvengine/src/compaction.rs`, `components/kvengine/src/table/memtable`, `components/kvengine/src/table/sstable`, `components/kvengine/src/table/blobtable`, `components/kvengine/src/table/columnar`, `components/kvengine/src/table/txn_file.rs`
Must read together: flush task -> table build -> compaction apply
Key entry points:
- `components/kvengine/src/flush.rs:146` `flush_normal`
- `components/kvengine/src/compaction.rs:240` `CompactionClient::compact`
Questions to emphasize: multi-step file creation + metadata update + directory sync, GC races, read/iterator correctness after compaction
### Group K3: Split/merge and restore paths
Risk: High
Files: `components/kvengine/src/split.rs`, `components/kvengine/src/shard.rs`, `components/kvengine/src/meta.rs`
Must read together: split/merge meta transitions + data movement + property handling
Key entry points:
- `components/kvengine/src/split.rs:49` `split`
- `components/kvengine/src/split.rs:346` `prepare_merge`
- `components/kvengine/src/split.rs:396` `commit_merge`
Questions to emphasize: crash windows during split/merge, cross-shard metadata consistency, read range boundaries after split/merge
### Group K4: DFS and file operations
Risk: Medium
Files: `components/kvengine/src/dfs/mod.rs`, `components/kvengine/src/dfs/s3.rs`, `components/kvengine/src/dfs/remote_cached.rs`, `components/kvengine/src/table/file.rs`
Must read together: Dfs trait + create/remove + sync semantics
Key entry points:
- `components/kvengine/src/dfs/mod.rs:51` `trait Dfs`
Questions to emphasize: atomicity of create/rename/remove, error propagation, sync_dir equivalence
## rfengine Partitioning
### Group F1: WAL write/rotate and async WAL worker
Risk: High
Files: `components/rfengine/src/engine.rs`, `components/rfengine/src/writer.rs`, `components/rfengine/src/service_worker.rs`
Must read together: persist -> service worker -> async WAL -> rotate
Key entry points:
- `components/rfengine/src/engine.rs:426` `persist`
- `components/rfengine/src/service_worker.rs:248` `handle_write`
- `components/rfengine/src/writer.rs:668` `DoubleWriter::sync_writer_files`
Snippet:
```rust
pub fn persist(&self, wb: WriteBatch) -> Result<usize> {
    let (epoch_id, file_off, rotated) = writer.write_batch(wb.clone(), need_rotate)?;
    if rotated {
        self.task_sender.send(ServiceTask::Rotate { epoch_id: epoch_id - 1, cache_wb_for_compact: true, require_snapshot: need_rotate })?;
    }
    self.task_sender.send(ServiceTask::Write { wb })?;
    Ok(write_size)
}
```
Questions to emphasize: async vs sync WAL divergence, error handling, rotate windows
### Group F2: Compaction/offload and manifest
Risk: High
Files: `components/rfengine/src/compact_worker.rs`, `components/rfengine/src/manifest.rs`
Must read together: compaction builds rlog files -> sync -> manifest update
Key entry points:
- `components/rfengine/src/compact_worker.rs:297` `compact`
Questions to emphasize: directory sync failures, manifest durability, missing file references
### Group F3: Recovery and WAL iteration
Risk: High
Files: `components/rfengine/src/load.rs`, `components/rfengine/src/iterator.rs`
Must read together: load -> iterate_batch -> corruption handling
Key entry points:
- `components/rfengine/src/load.rs:14` `load`
- `components/rfengine/src/iterator.rs:53` `iterate_batch`
Questions to emphasize: tail corruption truncation, error classification, startup ordering (double writer vs load)
## Out Of Scope For Now
- rfstore modules unrelated to engine interaction: `components/rfstore/src/store/pd_handler.rs`, `components/rfstore/src/store/transport.rs`, `components/rfstore/src/store/metrics.rs`, `components/rfstore/src/store/worker/pd.rs`
- cloud_server, raftstore-v2, external storage features not in single-engine correctness scope
## Next Step
- Build the scanning checklist prompts per group and begin Pass 1 on Group R1.
