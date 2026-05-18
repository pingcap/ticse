// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use async_trait::async_trait;
use bytes::Buf;
use cloud_encryption::MasterKey;
use kvengine::{
    ShardMeta, SnapAccess, UserMeta, WRITE_CF,
    context::{IaCtx, PrepareType, SnapCtx, new_meta_file_cache},
    dfs::Dfs,
    table::{
        columnar::ColumnarMetaCache,
        fts::{FtsCache, FtsDeltaCache},
        sstable::BlockCache,
    },
    txn_chunk_manager::{TxnChunkManager, TxnChunkManagerConfig, with_pool_size},
};
use schema::KvScanner;
use txn_types::{KvPair, TimeStamp};

/// Build the txn chunk manager used by packed backup snapshot reads.
pub(crate) fn new_packed_snapshot_txn_chunk_manager(dfs: Arc<dyn Dfs>) -> TxnChunkManager {
    TxnChunkManager::new(
        vec![],
        dfs,
        BlockCache::None,
        None,
        with_pool_size(1),
        TxnChunkManagerConfig::default(),
    )
}

/// Build the read context used to materialize packed backup shard snapshots.
pub(crate) fn new_packed_snapshot_read_ctx(
    dfs: Arc<dyn Dfs>,
    master_key: MasterKey,
    txn_chunk_manager: TxnChunkManager,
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
        ia_ctx: IaCtx::Disabled,
        prepare_type: PrepareType::All,
        read_columnar: true,
        meta_file_cache: new_meta_file_cache(1024),
        columnar_meta_cache: ColumnarMetaCache::default(),
    }
}

/// Return shard metas sorted by their end key.
pub(crate) fn sorted_metas(mut metas: Vec<ShardMeta>) -> Vec<ShardMeta> {
    metas.sort_by(|lhs, rhs| lhs.range.outer_end.chunk().cmp(rhs.range.outer_end.chunk()));
    metas
}

fn sorted_snaps(mut snaps: Vec<SnapAccess>) -> Vec<SnapAccess> {
    snaps.sort_by(|lhs, rhs| lhs.get_end_key().cmp(rhs.get_end_key()));
    snaps
}

/// Count shards intersecting one logical key range.
pub(crate) fn clipped_shard_count(metas: &[ShardMeta], start: &[u8], end: &[u8]) -> usize {
    if start >= end {
        return 0;
    }
    overlapping_metas(metas, start, end).count()
}

/// Return shard-clipped scan ranges for one logical key range.
pub(crate) fn clipped_shard_scan_ranges(
    metas: &[ShardMeta],
    start: &[u8],
    end: &[u8],
) -> Vec<(ShardMeta, Vec<u8>, Vec<u8>)> {
    if start >= end {
        return Vec::new();
    }
    overlapping_metas(metas, start, end)
        .filter_map(|meta| {
            let range_start = meta.range.outer_start.chunk().max(start);
            let range_end = meta.range.outer_end.chunk().min(end);
            (range_start < range_end)
                .then(|| (meta.clone(), range_start.to_vec(), range_end.to_vec()))
        })
        .collect()
}

/// Reader for packed backup snapshot shards.
///
/// The normal data path opens this reader for one shard task. Schema loading
/// opens a cached-shard variant for the bounded metadata key range only.
pub(crate) struct PackedSnapshotReader {
    read_ts: TimeStamp,
    source: PackedSnapshotSource,
}

pub(crate) struct PackedSnapshotRange {
    pub(crate) snap: SnapAccess,
    pub(crate) start: Vec<u8>,
    pub(crate) end: Vec<u8>,
}

impl PackedSnapshotRange {
    pub(crate) fn from_covered_range(
        snap: SnapAccess,
        start: &[u8],
        end: &[u8],
    ) -> Result<Option<Self>, String> {
        if start >= end {
            return Ok(None);
        }
        if snap.get_start_key() > start || snap.get_end_key() < end {
            return Err(
                "packed snapshot reader range is not covered by configured shard".to_string(),
            );
        }
        Ok(Some(Self {
            snap,
            start: start.to_vec(),
            end: end.to_vec(),
        }))
    }
}

enum PackedSnapshotSource {
    #[allow(dead_code)]
    ChangeSets {
        snap_ctx: SnapCtx,
        metas: Vec<ShardMeta>,
    },
    CachedShards {
        snaps: Vec<SnapAccess>,
    },
}

impl PackedSnapshotReader {
    #[allow(dead_code)]
    pub(crate) fn from_change_sets(
        read_ts: TimeStamp,
        metas: Vec<ShardMeta>,
        snap_ctx: SnapCtx,
    ) -> Self {
        Self {
            read_ts,
            source: PackedSnapshotSource::ChangeSets {
                snap_ctx,
                metas: sorted_metas(metas),
            },
        }
    }

    pub(crate) async fn from_cached_change_sets(
        read_ts: TimeStamp,
        metas: Vec<ShardMeta>,
        snap_ctx: SnapCtx,
    ) -> Result<Self, String> {
        let metas = sorted_metas(metas);
        let mut snaps = Vec::with_capacity(metas.len());
        for meta in &metas {
            let snap = load_snap_from_change_set(&snap_ctx, meta, true)
                .await
                .map_err(|e| format!("failed to load snapshot for shard {}: {e}", meta.id))?;
            snaps.push(snap);
        }
        Ok(Self::from_cached_snapshots(read_ts, snaps))
    }

    #[cfg(any(test, feature = "testexport"))]
    pub(crate) fn from_snap_accesses(
        read_ts: TimeStamp,
        entries: Vec<(ShardMeta, SnapAccess)>,
    ) -> Self {
        Self::from_cached_snapshots(read_ts, entries.into_iter().map(|(_, snap)| snap).collect())
    }

    pub(crate) fn from_cached_snapshots(read_ts: TimeStamp, snaps: Vec<SnapAccess>) -> Self {
        Self {
            read_ts,
            source: PackedSnapshotSource::CachedShards {
                snaps: sorted_snaps(snaps),
            },
        }
    }

    async fn snapshot_ranges_in_range(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> Result<Vec<PackedSnapshotRange>, String> {
        if start >= end {
            return Ok(Vec::new());
        }

        let snaps = match &self.source {
            PackedSnapshotSource::ChangeSets { snap_ctx, metas } => {
                let mut loaded = Vec::new();
                for meta in overlapping_metas(metas, start, end) {
                    loaded.push(
                        load_snap_from_change_set(snap_ctx, meta, true)
                            .await
                            .map_err(|e| {
                                format!("failed to load snapshot for shard {}: {e}", meta.id)
                            })?,
                    );
                }
                loaded
            }
            PackedSnapshotSource::CachedShards { snaps } => {
                overlapping_snaps(snaps, start, end).cloned().collect()
            }
        };

        let mut ranges = Vec::new();
        let mut seek_key = start.to_vec();
        let mut covered_until = start.to_vec();
        for snap in snaps {
            let snap_start = snap.get_start_key();
            let snap_end = snap.get_end_key();
            if snap_end <= covered_until.as_slice() {
                continue;
            }
            if snap_start > covered_until.as_slice() {
                return Err(
                    "packed snapshot reader range is not covered by configured shards".to_string(),
                );
            }

            let range_start = seek_key.as_slice().max(snap_start).to_vec();
            let range_end = snap_end.min(end).to_vec();
            let reaches_end = snap_end >= end;
            let next_seek_key = snap_end.to_vec();
            ranges.push(PackedSnapshotRange {
                snap,
                start: range_start,
                end: range_end,
            });
            if reaches_end {
                return Ok(ranges);
            }
            seek_key = next_seek_key.clone();
            covered_until = next_seek_key;
        }
        Err("packed snapshot reader range is not covered by configured shards".to_string())
    }

    pub(crate) async fn for_each_visible_kv_in_range_async<F>(
        &self,
        start: &[u8],
        end: &[u8],
        mut f: F,
    ) -> Result<(), String>
    where
        F: FnMut(&[u8], UserMeta, &[u8]) -> bool,
    {
        let snapshot_ranges = self.snapshot_ranges_in_range(start, end).await?;
        let mut key_buf = Vec::new();
        for snapshot_range in snapshot_ranges {
            if !self
                .read_visible_kvs_from_snapshot(
                    &snapshot_range.snap,
                    &snapshot_range.start,
                    &snapshot_range.end,
                    &mut f,
                    &mut key_buf,
                )
                .await
            {
                return Ok(());
            }
        }
        Ok(())
    }

    async fn read_visible_kvs_from_snapshot<F>(
        &self,
        snap: &SnapAccess,
        seek_key: &[u8],
        scan_end: &[u8],
        f: &mut F,
        key_buf: &mut Vec<u8>,
    ) -> bool
    where
        F: FnMut(&[u8], UserMeta, &[u8]) -> bool,
    {
        let mut iter = snap
            .new_iterator_async(
                WRITE_CF,
                false,
                false,
                Some(self.read_ts.into_inner()),
                false,
            )
            .await;
        iter.seek_async(seek_key).await;
        while iter.valid() {
            if iter.key() >= scan_end {
                break;
            }
            key_buf.clear();
            key_buf.extend_from_slice(iter.key());
            let user_meta = UserMeta::from_slice(iter.user_meta());
            let value = iter.val();
            if !value.is_empty() && !f(key_buf.as_slice(), user_meta, value) {
                return false;
            }
            iter.next_async().await;
        }
        true
    }
}

#[async_trait]
impl KvScanner for PackedSnapshotReader {
    async fn scan(
        &self,
        start: &[u8],
        end: &[u8],
        start_ts: TimeStamp,
    ) -> Result<Vec<KvPair>, String> {
        if start_ts != self.read_ts {
            return Err(format!(
                "packed snapshot reader fixed at read_ts {}, got {}",
                self.read_ts.into_inner(),
                start_ts.into_inner()
            ));
        }
        let mut pairs = Vec::new();
        self.for_each_visible_kv_in_range_async(start, end, |key, _, value| {
            pairs.push((key.to_vec(), value.to_vec()));
            true
        })
        .await?;
        Ok(pairs)
    }
}

fn overlapping_metas<'a>(
    metas: &'a [ShardMeta],
    start: &'a [u8],
    end: &'a [u8],
) -> impl Iterator<Item = &'a ShardMeta> + 'a {
    let idx = metas.partition_point(|meta| meta.range.outer_end.chunk() <= start);
    metas[idx..]
        .iter()
        .take_while(move |meta| meta.range.outer_start.chunk() < end)
}

fn overlapping_snaps<'a>(
    snaps: &'a [SnapAccess],
    start: &'a [u8],
    end: &'a [u8],
) -> impl Iterator<Item = &'a SnapAccess> + 'a {
    let idx = snaps.partition_point(|snap| snap.get_end_key() <= start);
    snaps[idx..]
        .iter()
        .take_while(move |snap| snap.get_start_key() < end)
}

pub(crate) async fn load_snapshot_range_from_change_set(
    snap_ctx: &SnapCtx,
    meta: &ShardMeta,
    start: &[u8],
    end: &[u8],
) -> Result<Option<PackedSnapshotRange>, String> {
    let write_cf_only = meta.columnar_table_ids.is_empty() && !meta.schema.is_valid();
    let snap = load_snap_from_change_set(snap_ctx, meta, write_cf_only)
        .await
        .map_err(|e| format!("failed to load snapshot for shard {}: {e}", meta.id))?;
    PackedSnapshotRange::from_covered_range(snap, start, end)
}

async fn load_snap_from_change_set(
    snap_ctx: &SnapCtx,
    meta: &ShardMeta,
    write_cf_only: bool,
) -> kvengine::Result<SnapAccess> {
    let tag = format!("packed_snapshot_reader_{}", meta.tag());
    SnapAccess::from_change_set(&tag, snap_ctx, meta.to_change_set(), write_cf_only).await
}
