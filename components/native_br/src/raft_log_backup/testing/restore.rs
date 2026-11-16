// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Durable replay scenarios composed with the shared snapshot data oracle.

use std::collections::BTreeMap;

use api_version::ApiV2;
use kvengine::ShardMeta;
use kvproto::metapb;
use rfenginepb::{RaftLogBackupMeta, RaftLogSegmentMeta, RegionMeta};
use rfstore::store::{
    peer_storage::encode_snap_data,
    raft_log_backup::{
        format::{SegmentMeta, SegmentWriter},
        testing::history::History,
    },
};

use crate::{
    error::Result,
    raft_log_backup::{
        replay_engine::ReplayEngine, restore::replay_backup, source::SegmentDownloader,
        testing::snapshot::SnapshotEnvironment,
    },
    region_scan::keyspace_region_range,
    restore_keyspace::resolve_master_key,
};

/// The only replay outputs exposed to assertions; the replay engine has closed.
pub struct ReplayResult {
    pub snapshots: Vec<kvenginepb::ChangeSet>,
    pub before_flush: Vec<ShardMeta>,
}

/// Owns the initial snapshots, archive publications and selected replay
/// boundaries.
pub struct ReplayArchive {
    pub env: SnapshotEnvironment,
    input: RaftLogBackupMeta,
    files: BTreeMap<u64, Vec<u64>>,
    data_ids: std::ops::RangeFrom<u64>,
    compression: rfengine::CompressionType,
}

impl ReplayArchive {
    /// Starts publication from the supplied durable topology and archive
    /// format.
    pub fn new(
        env: SnapshotEnvironment,
        data_ids: std::ops::RangeFrom<u64>,
        compression: rfengine::CompressionType,
    ) -> Self {
        let mut input = RaftLogBackupMeta::default();
        input.cluster_id = env.cluster_id;
        input.backup_ts = env.backup_ts;
        input.regions = env
            .snapshots
            .iter()
            .map(|cs| snapshot_export(cs, cs.get_snapshot().data_sequence))
            .collect();
        Self {
            env,
            input,
            files: BTreeMap::new(),
            data_ids,
            compression,
        }
    }

    /// Publishes complete archive objects, including data that selection may
    /// skip.
    pub fn publish(&mut self, id: u64, histories: impl IntoIterator<Item = History>) {
        let files = publish_segment(
            &self.env,
            id,
            self.compression,
            &mut self.data_ids,
            histories,
        );
        self.files.insert(id, files);
    }

    /// Sets each Region's committed boundary; omitted Regions remain
    /// snapshot-only.
    pub fn replay_to(&mut self, targets: &[(u64, u64)]) {
        for &(id, target) in targets {
            self.input
                .regions
                .iter_mut()
                .find(|region| region.region_id == id)
                .unwrap()
                .mut_state()
                .exported_index = target;
        }
    }

    /// Archives selected snapshots in the explicitly supplied Region order.
    pub fn archive_snapshots(&mut self, segment_meta_id: u64, regions: &[u64]) {
        let mut archived = RaftLogSegmentMeta::new();
        archived.cluster_id = self.input.cluster_id;
        for (ordinal, region_id) in regions.iter().enumerate() {
            let region = self
                .input
                .regions
                .iter_mut()
                .find(|region| region.region_id == *region_id)
                .unwrap();
            archived
                .initial_snapshots
                .push(region.get_state().get_initial_snapshot().clone());
            region.mut_state().mut_initial_snapshot().set_in_segment(
                rfenginepb::SnapshotPosition {
                    segment_meta_id,
                    index: ordinal as u64,
                    ..Default::default()
                },
            );
        }
        self.env
            .dfs
            .get_runtime()
            .block_on(
                self.env.dfs.create(
                    segment_meta_id,
                    SegmentMeta::encode(archived).unwrap(),
                    kvengine::dfs::Options::default()
                        .with_type(kvengine::dfs::FileType::RaftLogSegmentMeta),
                ),
            )
            .unwrap();
    }

    /// Replays and flushes every keyspace, closing all producing engines before
    /// returning.
    pub fn replay(&self, concurrency: usize) -> Result<ReplayResult> {
        replay_snapshots(&self.env, self.input.clone(), concurrency)
    }

    /// Returns the data objects published for a segment for independent I/O
    /// assertions.
    pub fn segments(&self, segment: u64) -> &[u64] {
        &self.files[&segment]
    }
}

fn snapshot_export(cs: &kvenginepb::ChangeSet, target: u64) -> RegionMeta {
    let mut region = metapb::Region::default();
    region.id = cs.shard_id;
    region.mut_region_epoch().version = cs.shard_ver;
    region.start_key =
        tikv_util::codec::bytes::encode_bytes_maybe_empty(&cs.get_snapshot().outer_start);
    region.end_key =
        tikv_util::codec::bytes::encode_bytes_maybe_empty(&cs.get_snapshot().outer_end);
    let mut snapshot = rfenginepb::InitialSnapshot::new();
    snapshot.index = cs.get_snapshot().data_sequence;
    snapshot.set_snapshot_data(encode_snap_data(&region, cs).to_vec());
    super::metadata::RegionBackup::new(&region, snapshot)
        .replay_to(target)
        .into()
}

// This adapter preserves the production ownership boundary: only flushed
// snapshots and DFS survive the call; no replay engine is available to the
// oracle.
fn replay_snapshots(
    env: &SnapshotEnvironment,
    input: RaftLogBackupMeta,
    concurrency: usize,
) -> Result<ReplayResult> {
    let mut output = ReplayResult {
        snapshots: Vec::new(),
        before_flush: Vec::new(),
    };
    for keyspace in env.keyspaces() {
        let (start, end) = keyspace_region_range(keyspace);
        let mut selected = input.clone();
        selected.regions = selected
            .take_regions()
            .into_iter()
            .filter(|region| region.start_key >= start && region.end_key <= end)
            .collect();
        let downloader = SegmentDownloader::new(env.dfs.clone(), &selected);
        let blocks = env
            .dfs
            .get_runtime()
            .block_on(downloader.discover(selected.mut_regions(), concurrency))?;
        let engine = ReplayEngine::open(
            &env.path.join(format!("replay-{concurrency}-{keyspace}")),
            env.pd_client.clone(),
            env.dfs.clone(),
            env.config.security.clone(),
            resolve_master_key(&env.dfs, &env.config.security, env.master_key.clone())?,
        )?;
        let metas = env.dfs.get_runtime().block_on(replay_backup(
            selected,
            engine.engine(),
            concurrency,
            blocks,
        ))?;
        output.before_flush.extend(metas.iter().cloned());
        let snapshots = engine.flush(metas, env.flush_timeout)?;
        // Restore initializes only from the durable replay output, including
        // its final properties and SST layout.
        let cluster = env.cluster(
            keyspace,
            &snapshots,
            &format!("restore-{concurrency}-{keyspace}"),
        );
        output.snapshots.extend(
            cluster
                .get_shard_metas_before_flush()
                .iter()
                .map(ShardMeta::to_change_set),
        );
    }
    Ok(output)
}

// Store real archive objects so the test exercises selection, ranged I/O,
// decoding and replay through the production entry point.
fn publish_segment(
    env: &SnapshotEnvironment,
    id: u64,
    compression: rfengine::CompressionType,
    data_ids: &mut std::ops::RangeFrom<u64>,
    histories: impl IntoIterator<Item = History>,
) -> Vec<u64> {
    use kvengine::dfs::{FileType, Options};

    let mut file_ids = Vec::new();
    let keyspaces = env
        .snapshots
        .iter()
        .map(|cs| {
            (
                cs.shard_id,
                ApiV2::get_u32_keyspace_id_by_key(&cs.get_snapshot().outer_start).unwrap(),
            )
        })
        .collect::<BTreeMap<_, _>>();
    let mut groups = BTreeMap::<u32, BTreeMap<u64, Vec<_>>>::new();
    for history in histories {
        let (region_id, entries) = history.into_entries();
        if entries.is_empty() {
            continue;
        }
        groups
            .entry(keyspaces[&region_id])
            .or_default()
            .entry(region_id)
            .or_default()
            .extend(entries);
    }
    let mut metadata = RaftLogSegmentMeta::default();
    metadata.cluster_id = env.cluster_id;
    for (keyspace, regions) in groups {
        let mut writer = SegmentWriter::new(compression);
        for (region, entries) in regions {
            writer.append(region, entries).unwrap();
        }
        let (data, mut file) = writer.finish(keyspace);
        file.segment_id = data_ids.next().unwrap();
        file_ids.push(file.segment_id);
        env.dfs
            .get_runtime()
            .block_on(env.dfs.create(
                file.segment_id,
                data,
                Options::default().with_type(FileType::RaftLogSegment),
            ))
            .unwrap();
        metadata.segment_refs.push(file);
    }
    env.dfs
        .get_runtime()
        .block_on(env.dfs.create(
            id,
            SegmentMeta::encode(metadata).unwrap(),
            Options::default().with_type(FileType::RaftLogSegmentMeta),
        ))
        .unwrap();
    file_ids
}
