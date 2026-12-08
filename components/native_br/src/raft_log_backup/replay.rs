// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{cmp::Reverse, collections::HashMap, mem, sync::Arc};

use futures::{Stream, StreamExt, TryStreamExt, stream};
use kvengine::{Engine, ShardMeta, dfs::Dfs};
use kvproto::metapb;
use raft::eraftpb::Entry;
use rfenginepb::{RaftLogSegmentBlockRefEntryType as BlockEntryType, RegionMeta};
use rfstore::store::{ArchivePreprocessor, ArchiveRecovery, peer_storage::decode_snap_data};
use tokio::runtime::Runtime;

use super::{
    decode_error_source,
    manifest::region_meta_matches_region,
    source::{ArchiveRegion, BlockRead, CompressedBlock, read_preprocess_batch, replay_target},
};
use crate::{
    error::{Error, RaftLogBackupError, Result},
    restore_keyspace::{BackupShard, load_kv_engine_shards},
};

/// Restores every Region before cross-Region lock resolution begins.
pub(crate) fn replay_backup(
    mut regions: Vec<ArchiveRegion>,
    engine: &Engine,
    truncate_ts: u64,
    runtime: &Runtime,
    prefetch: usize,
) -> Result<Vec<(metapb::Region, BackupShard)>> {
    let raft_dir = tempfile::Builder::new()
        .prefix("raft-group-replay")
        .tempdir()
        .map_err(|err| Error::Other(Box::new(err)))?;
    let mut config = rfengine::RfEngineConfig::default();
    config.disable_compaction = true;
    let raft = rfengine::RfEngine::open(raft_dir.path(), &config, None, None)
        .map_err(|err| Error::Other(Box::new(err)))?;
    let mut first_pass = runtime.block_on(download_preprocess_blocks(
        engine.get_dfs().as_ref(),
        &mut regions,
        prefetch,
    ))?;
    tikv_util::init_task_local_sync(|| {
        regions
            .into_iter()
            .map(|region| {
                tikv_util::set_current_region(region.meta.region_id);
                let blocks = first_pass
                    .remove(&region.meta.region_id)
                    .unwrap_or_default();
                restore_region(
                    engine,
                    &raft,
                    region,
                    blocks,
                    truncate_ts,
                    runtime,
                    prefetch,
                )
            })
            .collect()
    })
}

/// Select coverage before grouping reads by file: different replicas can
/// publish the same indexes. Empty descriptors still certify coverage.
async fn download_preprocess_blocks(
    dfs: &dyn Dfs,
    regions: &mut [ArchiveRegion],
    prefetch: usize,
) -> Result<HashMap<u64, Vec<CompressedBlock>>> {
    let mut by_segment = HashMap::<u64, Vec<BlockRead>>::new();
    for region in regions {
        region.preprocess = covered_blocks(
            mem::take(&mut region.preprocess),
            region.meta.region_id,
            BlockEntryType::Preprocess,
            region.meta.get_state().get_initial_snapshot().index,
            replay_target(&region.meta)?,
        )?;
        for block in region.preprocess.iter().filter(|block| block.has_payload()) {
            by_segment
                .entry(block.segment_id)
                .or_default()
                .push(block.clone());
        }
    }
    let mut batches = stream::iter(by_segment)
        .map(|(id, blocks)| read_preprocess_batch(dfs, id, blocks))
        .buffer_unordered(prefetch.max(1));
    let mut by_region = HashMap::<u64, Vec<CompressedBlock>>::new();
    while let Some(batch) = batches.try_next().await? {
        for block in batch {
            by_region.entry(block.region_id()).or_default().push(block);
        }
    }
    for blocks in by_region.values_mut() {
        blocks.sort_unstable_by_key(|block| *block.read.log_range.start());
    }
    Ok(by_region)
}

fn restore_region(
    engine: &Engine,
    raft: &rfengine::RfEngine,
    archive: ArchiveRegion,
    first_pass: Vec<CompressedBlock>,
    truncate_ts: u64,
    runtime: &Runtime,
    prefetch: usize,
) -> Result<(metapb::Region, BackupShard)> {
    let (region, meta, recovery) = runtime.block_on(prepare_region(
        engine.get_dfs().as_ref(),
        engine.get_engine_id(),
        raft,
        archive,
        first_pass,
        prefetch,
    ))?;
    let needs_truncate = meta.max_ts >= truncate_ts;
    load_kv_engine_shards(
        engine,
        [(region.id, meta.clone())].into(),
        recovery,
        Some(Arc::new(move |_, table| {
            needs_truncate || table.has_locks()
        })),
    )?;

    let shard = engine.get_shard(region.id).unwrap();
    let mut backup = BackupShard::from_snapshot(meta, region.peers[0].id);
    backup.need_flush = !shard.get_initial_flushed() || !shard.data_all_persisted();
    Ok((region, backup))
}

/// Downloads one Region's tail before its synchronous recovery starts.
async fn prepare_region(
    dfs: &dyn Dfs,
    store_id: u64,
    raft: &rfengine::RfEngine,
    archive: ArchiveRegion,
    first_pass: Vec<CompressedBlock>,
    prefetch: usize,
) -> Result<(metapb::Region, ShardMeta, ArchiveRecovery)> {
    let (region, meta) = validate_export(store_id, &archive.meta)?;
    let id = region.id;
    let target = replay_target(&archive.meta)?;
    let mut pre = ArchivePreprocessor::new(raft.clone(), region, meta, target)?;
    for block in first_pass {
        for mut entry in block.into_entries()? {
            pre.preprocess_entry(&mut entry)?;
        }
    }

    let start = pre.data_sequence();
    let preprocess = covered_blocks(
        archive.preprocess,
        id,
        BlockEntryType::Preprocess,
        start,
        target,
    )?;
    let ordinary = covered_blocks(
        archive.ordinary,
        id,
        BlockEntryType::Ordinary,
        start,
        target,
    )?;
    let mut blocks = read_blocks(dfs, preprocess.iter().chain(&ordinary), prefetch);
    let mut entries = Vec::new();
    while let Some(block) = blocks.try_next().await? {
        entries.extend(block);
    }
    entries.sort_unstable_by_key(|entry| entry.index);
    Ok(pre.finish(entries))
}

fn read_blocks<'a>(
    dfs: &'a dyn Dfs,
    blocks: impl Iterator<Item = &'a BlockRead> + 'a,
    prefetch: usize,
) -> impl Stream<Item = Result<Vec<Entry>>> + Unpin + 'a {
    stream::iter(blocks)
        .map(move |block| block.read_entries(dfs))
        .buffered(prefetch.max(1))
}

/// Selects a continuous cover of (start, target] for one block class. Replicas
/// can publish overlapping ranges, so only the new suffix of each block is
/// read.
fn covered_blocks(
    mut blocks: Vec<BlockRead>,
    id: u64,
    kind: BlockEntryType,
    start: u64,
    target: u64,
) -> Result<Vec<BlockRead>> {
    blocks.sort_unstable_by_key(|read| (*read.log_range.start(), Reverse(*read.log_range.end())));
    let mut covered = start;
    let mut selected = Vec::new();
    for mut read in blocks {
        let end = target.min(*read.log_range.end());
        if end <= covered {
            continue;
        }
        if *read.log_range.start() > covered + 1 {
            break;
        }
        read.log_range = (covered + 1)..=end;
        selected.push(read);
        covered = end;
    }
    if covered < target {
        return Err(RaftLogBackupError::IncompleteBackup(format!(
            "Region {id} has incomplete {kind:?} coverage at {covered}, target {target}"
        ))
        .into());
    }
    Ok(selected)
}

fn validate_export(store_id: u64, region_meta: &RegionMeta) -> Result<(metapb::Region, ShardMeta)> {
    let region_id = region_meta.region_id;
    let state = region_meta.get_state();
    if !state.has_initial_snapshot() || !state.get_initial_snapshot().has_snapshot_data() {
        return Err(RaftLogBackupError::InvalidArchive(format!(
            "region {region_id} has no initial_snapshot"
        ))
        .into());
    }
    let initial_snapshot = state.get_initial_snapshot();
    let (region, change_set) =
        decode_snap_data(initial_snapshot.get_snapshot_data()).map_err(|source| {
            RaftLogBackupError::Decode {
                context: format!("initial_snapshot for region {region_id}"),
                source: decode_error_source(source),
            }
        })?;
    let mut meta = ShardMeta::new(store_id, &change_set);
    if meta.data_sequence != initial_snapshot.index {
        return Err(RaftLogBackupError::InvalidArchive(format!(
            "region {region_id} snapshot index {} differs from data sequence {}",
            initial_snapshot.index, meta.data_sequence,
        ))
        .into());
    }
    if !region_meta_matches_region(region_meta, &region) {
        return Err(RaftLogBackupError::InvalidArchive(format!(
            "region {region_id} has mismatched backup metadata"
        ))
        .into());
    }
    // Initial snapshots are self-contained. Their source lineage is only needed
    // to reconstruct unflushed children and is outside this restore's input.
    meta.parent = None;
    Ok((region, meta))
}
