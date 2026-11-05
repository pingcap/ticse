// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Durable replay scenarios composed with the shared snapshot data oracle.

use std::{collections::BTreeMap, sync::Arc};

use api_version::ApiV2;
use bytes::Bytes;
use kvengine::ShardMeta;
use kvproto::metapb;
use raft::eraftpb::Entry;
use rfenginepb::{
    RaftEntrySegment, RaftEntrySegmentData, RaftEntrySegmentDataFile, RaftGroupBackupMeta,
    RegionExport,
};
use rfstore::store::{
    peer_storage::encode_snap_data,
    raft_group_backup::{
        format::{SegmentDataFileWriter, encode_segment},
        testing::history::History,
    },
};

use crate::{
    raft_group_backup::{
        replay::validate_export,
        restore::replay_backup,
        source::SegmentDownloader,
        testing::{NoopReporter, snapshot::SnapshotEnvironment},
    },
    region_scan::keyspace_region_range,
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
    input: RaftGroupBackupMeta,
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
        let mut input = RaftGroupBackupMeta::default();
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
            &self.env.snapshots,
            self.compression,
            &mut self.data_ids,
            histories
                .into_iter()
                .flat_map(|history| {
                    let (region, entries) = history.into_entries();
                    entries.into_iter().map(move |entry| (region, entry))
                })
                .collect(),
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
    pub fn archive_snapshots(&mut self, id: u64, regions: &[u64]) {
        let mut archived = RaftEntrySegment::new();
        archived.segment_id = id;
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
            region
                .mut_state()
                .mut_initial_snapshot()
                .set_in_segment(rfenginepb::SegmentPosition {
                    id,
                    index: ordinal as u64,
                    ..Default::default()
                });
        }
        self.env
            .dfs
            .get_runtime()
            .block_on(
                self.env.dfs.create(
                    id,
                    encode_segment(archived).unwrap(),
                    kvengine::dfs::Options::default()
                        .with_type(kvengine::dfs::FileType::RaftLogSegment),
                ),
            )
            .unwrap();
    }

    /// Replays and flushes every keyspace, closing all producing engines before
    /// returning.
    pub fn replay(&self, concurrency: usize) -> ReplayResult {
        replay_snapshots(&self.env, self.input.clone(), concurrency)
    }

    /// Returns the data objects published for a segment for independent I/O
    /// assertions.
    pub fn data_files(&self, segment: u64) -> &[u64] {
        &self.files[&segment]
    }
}

fn encoded_data_file(
    cluster_id: u64,
    compression: rfengine::CompressionType,
    entries: Vec<(u64, Entry)>,
) -> (Bytes, RaftEntrySegmentDataFile) {
    let mut regions = BTreeMap::<u64, Vec<_>>::new();
    for (region_id, entry) in entries {
        regions.entry(region_id).or_default().push(entry);
    }
    let mut writer = SegmentDataFileWriter::new(cluster_id, compression);
    for (region_id, entries) in regions {
        writer.append(region_id, entries).unwrap();
    }
    writer.finish()
}

fn snapshot_export(cs: &kvenginepb::ChangeSet, target: u64) -> RegionExport {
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
    input: RaftGroupBackupMeta,
    concurrency: usize,
) -> ReplayResult {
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
        let downloader = SegmentDownloader::new(env.dfs.clone(), &selected, Arc::new(NoopReporter));
        let blocks = env
            .dfs
            .get_runtime()
            .block_on(downloader.discover(selected.mut_regions(), concurrency))
            .unwrap();
        let snapshots = selected
            .regions
            .iter()
            .map(|export| validate_export(export).unwrap().1.to_change_set())
            .collect::<Vec<_>>();
        let mut cluster = env.cluster(
            keyspace,
            &snapshots,
            &format!("replay-{concurrency}-{keyspace}"),
        );
        let metas = env
            .dfs
            .get_runtime()
            .block_on(replay_backup(
                selected,
                cluster.get_kvengine(),
                env.dfs.as_ref(),
                concurrency,
                blocks,
            ))
            .unwrap();
        output.before_flush.extend(metas.iter().cloned());
        cluster.update_shard_metas_before_flush(metas);
        cluster.flush_shards(env.flush_timeout).unwrap();
        output.snapshots.extend(
            snapshots
                .iter()
                .map(|cs| cluster.get_shard(cs.shard_id).unwrap().meta.to_change_set()),
        );
    }
    output
}

// Store real archive objects so the test exercises selection, ranged I/O,
// decoding and replay through the production entry point.
fn publish_segment(
    env: &SnapshotEnvironment,
    id: u64,
    snapshots: &[kvenginepb::ChangeSet],
    compression: rfengine::CompressionType,
    data_ids: &mut std::ops::RangeFrom<u64>,
    entries: Vec<(u64, Entry)>,
) -> Vec<u64> {
    use kvengine::dfs::{FileType, Options};

    let mut file_ids = Vec::new();
    let keyspaces = snapshots
        .iter()
        .map(|cs| {
            (
                cs.shard_id,
                ApiV2::get_u32_keyspace_id_by_key(&cs.get_snapshot().outer_start).unwrap(),
            )
        })
        .collect::<BTreeMap<_, _>>();
    let mut groups = BTreeMap::<u32, Vec<_>>::new();
    for (region_id, entry) in entries {
        groups
            .entry(keyspaces[&region_id])
            .or_default()
            .push((region_id, entry));
    }
    let mut metadata = RaftEntrySegment::default();
    metadata.cluster_id = env.cluster_id;
    metadata.segment_id = id;
    for (keyspace, entries) in groups {
        let (data, mut file) = encoded_data_file(env.cluster_id, compression, entries);
        file.id = data_ids.next().unwrap();
        file_ids.push(file.id);
        {
            env.dfs
                .get_runtime()
                .block_on(env.dfs.create(
                    file.id,
                    data,
                    Options::default().with_type(FileType::RaftLogSegmentData),
                ))
                .unwrap();
        }
        let mut group = RaftEntrySegmentData::default();
        group.keyspace_id = keyspace;
        group.data_files.push(file);
        metadata.segment_data.push(group);
    }
    env.dfs
        .get_runtime()
        .block_on(env.dfs.create(
            id,
            encode_segment(metadata).unwrap(),
            Options::default().with_type(FileType::RaftLogSegment),
        ))
        .unwrap();
    file_ids
}
