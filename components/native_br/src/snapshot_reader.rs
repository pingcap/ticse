// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use bytes::Buf;
use cloud_encryption::{EncryptionKeyManager, MasterKey};
use kvengine::{
    Engine, ShardMeta, SnapAccess, UserMeta,
    context::{IaCtx, PrepareType, SnapCtx, new_meta_file_cache},
    dfs::Dfs,
    ia::util::IaConfig,
    table::{
        columnar::ColumnarMetaCache,
        fts::{FtsCache, FtsDeltaCache},
        sstable::BlockCache,
    },
    txn_chunk_manager::{TxnChunkManager, TxnChunkManagerConfig, with_pool_size},
};
use schema::KvScanner;
use txn_types::{KvPair, TimeStamp};

/// Build the default txn chunk manager used by offline snapshot scans.
///
/// Export/schema reads only need a small background worker pool for optional
/// txn chunk loading, so this helper keeps the default construction in one
/// place.
pub fn new_default_snapshot_txn_chunk_manager(dfs: Arc<dyn Dfs>) -> TxnChunkManager {
    TxnChunkManager::new(
        vec![],
        dfs,
        BlockCache::None,
        None,
        with_pool_size(1),
        TxnChunkManagerConfig::default(),
    )
}

/// Build the default snapshot read context for offline shard scans.
///
/// This context disables optional caches that are irrelevant to row/meta scans,
/// while still allowing `SnapAccess::from_change_set` to fetch on-demand files
/// from DFS when a shard is not already materialized in the local engine.
pub fn new_default_snapshot_read_ctx(
    dfs: Arc<dyn Dfs>,
    master_key: MasterKey,
    txn_chunk_manager: TxnChunkManager,
) -> SnapCtx {
    new_snapshot_read_ctx(
        dfs,
        master_key,
        txn_chunk_manager,
        IaCtx::disabled(&IaConfig::default()),
        Arc::new(EncryptionKeyManager::new()),
    )
}

/// Build the default snapshot read context using runtime state from an open
/// kvengine.
///
/// This preserves dynamic IA transition limiting and encryption metadata when
/// offline readers are backed by a local engine.
pub fn new_default_snapshot_read_ctx_with_engine(
    dfs: Arc<dyn Dfs>,
    master_key: MasterKey,
    txn_chunk_manager: TxnChunkManager,
    kv: &Engine,
) -> SnapCtx {
    new_snapshot_read_ctx(
        dfs,
        master_key,
        txn_chunk_manager,
        IaCtx::Disabled(kv.transition_limiter()),
        kv.get_encryption_key_manager(),
    )
}

fn new_snapshot_read_ctx(
    dfs: Arc<dyn Dfs>,
    master_key: MasterKey,
    txn_chunk_manager: TxnChunkManager,
    ia_ctx: IaCtx,
    encryption_key_manager: Arc<EncryptionKeyManager>,
) -> SnapCtx {
    SnapCtx {
        dfs,
        master_key,
        block_cache: BlockCache::None,
        vector_index_cache: None,
        columnar_file_cache: None,
        fts_cache: FtsCache::disabled(),
        fts_delta_cache: FtsDeltaCache::disabled(),
        schema_files: None,
        txn_chunk_manager,
        ia_ctx,
        prepare_type: PrepareType::All,
        read_columnar: true,
        meta_file_cache: new_meta_file_cache(1024),
        columnar_meta_cache: ColumnarMetaCache::default(),
        encryption_key_manager,
        strict_file_memory_quota: Arc::new(tikv_util::memory::MemoryQuota::new(usize::MAX)),
        strict_file_memory_quota_wait_timeout: Duration::from_secs(2),
    }
}

/// Scan a fixed offline snapshot view backed by shard metas plus a kvengine.
///
/// The scanner is pinned to a single `read_ts`. Callers may iterate visible KVs
/// across arbitrary key ranges, and `schema::load_schema` can use it directly
/// by passing the same `read_ts` back into `scan`.
#[derive(Clone)]
pub struct SnapshotKvScanner {
    read_ts: TimeStamp,
    kv: Option<Engine>,
    snap_ctx: SnapCtx,
    metas: Arc<Vec<ShardMeta>>,
    snap_cache: Arc<Mutex<Option<SnapAccess>>>,
}

impl SnapshotKvScanner {
    pub fn new(read_ts: TimeStamp, kv: Engine, metas: Vec<ShardMeta>, snap_ctx: SnapCtx) -> Self {
        Self::new_inner(read_ts, Some(kv), metas, snap_ctx)
    }

    /// Build a scanner that materializes shard snapshots directly from change
    /// sets, without requiring a pre-opened kvengine.
    pub fn without_engine(read_ts: TimeStamp, metas: Vec<ShardMeta>, snap_ctx: SnapCtx) -> Self {
        Self::new_inner(read_ts, None, metas, snap_ctx)
    }

    fn new_inner(
        read_ts: TimeStamp,
        kv: Option<Engine>,
        mut metas: Vec<ShardMeta>,
        snap_ctx: SnapCtx,
    ) -> Self {
        metas.sort_by(|lhs, rhs| lhs.range.outer_end.chunk().cmp(rhs.range.outer_end.chunk()));
        Self {
            read_ts,
            kv,
            snap_ctx,
            metas: Arc::new(metas),
            snap_cache: Arc::new(Mutex::new(None)),
        }
    }

    pub fn read_ts(&self) -> TimeStamp {
        self.read_ts
    }

    pub fn for_each_visible_kv_in_range<F>(
        &self,
        start: &[u8],
        end: &[u8],
        mut f: F,
    ) -> Result<(), String>
    where
        F: FnMut(&[u8], UserMeta, &[u8]) -> bool,
    {
        let mut key_buf = vec![];
        let mut seek_key = start;
        let idx = self
            .metas
            .binary_search_by(|meta| meta.range.outer_end.chunk().cmp(start))
            .unwrap_or_else(|e| e);
        for meta in &self.metas[idx..] {
            if meta.range.outer_end.chunk() == start {
                continue;
            }
            if meta.range.outer_start.chunk() >= end {
                return Ok(());
            }
            let snap = self.get_snap(meta)?;
            let mut it = snap.new_iterator(0, false, false, Some(self.read_ts.into_inner()), false);
            it.seek(seek_key);
            while it.valid() {
                if it.key() >= end {
                    return Ok(());
                }
                key_buf.clear();
                key_buf.extend_from_slice(it.key());
                let user_meta = UserMeta::from_slice(it.user_meta());
                let val = it.val();
                if !val.is_empty() && !f(&key_buf, user_meta, val) {
                    return Ok(());
                }
                it.next();
            }
            seek_key = meta.range.outer_end.chunk();
        }
        Ok(())
    }

    pub fn shard_count(&self, start: &[u8], end: &[u8]) -> usize {
        self.shard_scan_ranges(start, end).len()
    }

    /// Split one half-open key range into the shard-aligned subranges the
    /// scanner will visit.
    ///
    /// Each returned pair stays within one shard's `[outer_start, outer_end)`
    /// boundary while still covering the original `start..end` range without
    /// overlap.
    pub fn shard_scan_ranges(&self, start: &[u8], end: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
        if start >= end {
            return Vec::new();
        }

        let idx = self
            .metas
            .binary_search_by(|meta| meta.range.outer_end.chunk().cmp(start))
            .unwrap_or_else(|e| e);
        let mut ranges = Vec::new();
        for meta in &self.metas[idx..] {
            if meta.range.outer_end.chunk() == start {
                continue;
            }
            if meta.range.outer_start.chunk() >= end {
                break;
            }
            let range_start = if meta.range.outer_start.chunk() > start {
                meta.range.outer_start.chunk()
            } else {
                start
            };
            let range_end = if meta.range.outer_end.chunk() < end {
                meta.range.outer_end.chunk()
            } else {
                end
            };
            if range_start < range_end {
                ranges.push((range_start.to_vec(), range_end.to_vec()));
            }
        }
        ranges
    }

    fn get_snap(&self, meta: &ShardMeta) -> Result<SnapAccess, String> {
        if let Some(kv) = &self.kv {
            if let Some(shard) = kv.get_shard(meta.id) {
                let mut snap = shard.new_snap_access();
                if snap.has_unloaded_tables() {
                    kv.load_unloaded_tables(snap.get_id(), snap.get_version(), false)
                        .map_err(|e| {
                            format!("failed to load deferred tables for shard {}: {e}", meta.id)
                        })?;
                    snap = kv.get_snap_access(meta.id).ok_or_else(|| {
                        format!("shard {} disappeared after loading tables", meta.id)
                    })?;
                }
                return Ok(snap);
            }
        }
        let cached = self.snap_cache.lock().unwrap().clone();
        if let Some(snap) = cached {
            if snap.get_id() == meta.id {
                return Ok(snap);
            }
        }
        let runtime = self.snap_ctx.dfs.get_runtime();
        let tag = format!("snapshot_kv_scanner_{}", meta.tag());
        let snap = runtime
            .block_on(SnapAccess::from_change_set(
                &tag,
                &self.snap_ctx,
                meta.to_change_set(),
                true,
            ))
            .map_err(|e| format!("failed to load snapshot for shard {}: {e}", meta.id))?;
        let mut guard = self.snap_cache.lock().unwrap();
        *guard = Some(snap.clone());
        Ok(snap)
    }
}

#[async_trait]
impl KvScanner for SnapshotKvScanner {
    async fn scan(
        &self,
        start: &[u8],
        end: &[u8],
        start_ts: TimeStamp,
    ) -> Result<Vec<KvPair>, String> {
        if start_ts != self.read_ts {
            return Err(format!(
                "snapshot scanner fixed at read_ts {}, got {}",
                self.read_ts.into_inner(),
                start_ts.into_inner()
            ));
        }
        let mut pairs = vec![];
        self.for_each_visible_kv_in_range(start, end, |key, _, val| {
            pairs.push((key.to_vec(), val.to_vec()));
            true
        })?;
        Ok(pairs)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use cloud_encryption::MasterKey;
    use futures::executor::block_on;
    use kvengine::{
        ShardMeta, UserMeta, WRITE_CF, WriteBatch,
        dfs::{Dfs, InMemFs},
        table::sstable::BlockCache,
        test_engine::{ApplyTask, new_test_engine_api_v2},
        txn_chunk_manager::{TxnChunkManager, TxnChunkManagerConfig, with_pool_size},
    };
    use kvenginepb::ChangeSet;
    use tikv_util::mpsc;

    use super::*;

    fn write_data(wb: WriteBatch, applier_tx: &mpsc::Sender<ApplyTask>) {
        let (result_tx, result_rx) = mpsc::bounded(1);
        applier_tx.send(ApplyTask::new_wb(wb, result_tx)).unwrap();
        result_rx.recv().unwrap().unwrap();
    }

    fn test_shard_meta(shard_id: u64, start: &[u8], end: &[u8]) -> ShardMeta {
        let mut shard = ChangeSet::new();
        shard.shard_id = shard_id;
        shard.shard_ver = 1;
        shard.sequence = 1;
        let snap = shard.mut_snapshot();
        snap.set_outer_start(start.to_vec());
        snap.set_outer_end(end.to_vec());
        snap.inner_key_off = 0;
        snap.mut_properties().shard_id = shard_id;
        ShardMeta::new(shard_id, &shard)
    }

    #[test]
    fn shard_scan_ranges_split_input_by_shard_boundaries() {
        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
        let txn_chunk_manager = TxnChunkManager::new(
            vec![],
            dfs.clone(),
            BlockCache::None,
            None,
            with_pool_size(1),
            TxnChunkManagerConfig::default(),
        );
        let scanner = SnapshotKvScanner::without_engine(
            TimeStamp::new(1),
            vec![
                test_shard_meta(1, b"a", b"d"),
                test_shard_meta(2, b"d", b"g"),
                test_shard_meta(3, b"g", b"z"),
            ],
            new_default_snapshot_read_ctx(dfs, MasterKey::new(&[7u8; 32]), txn_chunk_manager),
        );

        assert_eq!(
            scanner.shard_scan_ranges(b"b", b"k"),
            vec![
                (b"b".to_vec(), b"d".to_vec()),
                (b"d".to_vec(), b"g".to_vec()),
                (b"g".to_vec(), b"k".to_vec()),
            ]
        );
        assert_eq!(scanner.shard_count(b"b", b"k"), 3);
    }

    #[test]
    fn scan_returns_visible_pairs_in_range() {
        let (engine, applier_tx) = new_test_engine_api_v2();
        let key1 = engine.key_builder().i_to_outer_key(1);
        let key2 = engine.key_builder().i_to_outer_key(2);
        let key3 = engine.key_builder().i_to_outer_key(3);
        let key4 = engine.key_builder().i_to_outer_key(4);
        let mut wb = WriteBatch::default();
        wb.reset(1);
        let user_meta = UserMeta::new(1, 1).to_array();
        wb.put(WRITE_CF, &key1, b"v1", 0, &user_meta, 1);
        wb.put(WRITE_CF, &key2, b"v2", 0, &user_meta, 1);
        wb.put(WRITE_CF, &key3, b"v3", 0, &user_meta, 1);
        write_data(wb, &applier_tx);

        let shard = engine.get_shard(1).unwrap();
        let meta = ShardMeta::new(1, &shard.new_snap_access().display());
        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
        let txn_chunk_manager = TxnChunkManager::new(
            vec![],
            dfs.clone(),
            BlockCache::None,
            None,
            with_pool_size(1),
            TxnChunkManagerConfig::default(),
        );
        let scanner = SnapshotKvScanner::new(
            TimeStamp::new(1),
            engine.clone(),
            vec![meta],
            new_default_snapshot_read_ctx(dfs, MasterKey::new(&[7u8; 32]), txn_chunk_manager),
        );

        let pairs = block_on(<SnapshotKvScanner as KvScanner>::scan(
            &scanner,
            &key1,
            &key4,
            TimeStamp::new(1),
        ))
        .unwrap();

        assert_eq!(scanner.shard_count(&key1, &key4), 1);
        assert_eq!(
            pairs,
            vec![
                (key1, b"v1".to_vec()),
                (key2, b"v2".to_vec()),
                (key3, b"v3".to_vec()),
            ]
        );
    }
}
