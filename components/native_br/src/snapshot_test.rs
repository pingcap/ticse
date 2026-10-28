// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Shared fixtures for materialized snapshot producers and their consumer.

use std::sync::Arc;

use api_version::ApiV2;
use cloud_encryption::MasterKey;
use kvengine::{
    ShardMeta,
    dfs::{Dfs, new_dfs_from_config},
    test_engine::{SnapshotTestData, new_initial_cs, new_test_lock},
};
use kvenginepb::ChangeSet;
use rfstore::store::TERM_KEY;
use tempfile::TempDir;
use test_cloud_server::oss::{ObjectStorageService, prepare_dfs};
use test_pd_client::TestPdClient;

use crate::{restore::RestoreConfig, restore_keyspace::BackupCluster};

/// An outer key in a non-default keyspace.
pub fn key(keyspace: u32, suffix: &[u8]) -> Vec<u8> {
    let mut key = ApiV2::get_keyspace_range_by_id(keyspace).0;
    key.extend_from_slice(suffix);
    key
}

/// Two adjacent shards and a separate keyspace; identities intentionally differ
/// from keyspace IDs so routing cannot rely on their numerical coincidence.
fn empty_snapshots() -> Vec<ChangeSet> {
    [
        (701, 42, &b""[..], &b"m"[..]),
        (907, 42, &b"m"[..], &b""[..]),
        (1203, 7, &b""[..], &b""[..]),
    ]
    .into_iter()
    .map(|(id, keyspace, start, end)| {
        let mut cs = new_initial_cs(false);
        cs.shard_id = id;
        cs.mut_snapshot().mut_properties().shard_id = id;
        cs.mut_snapshot().outer_start = key(keyspace, start);
        cs.mut_snapshot().outer_end = if end.is_empty() {
            ApiV2::get_keyspace_range_by_id(keyspace).1
        } else {
            key(keyspace, end)
        };
        let mut meta = ShardMeta::new(0, &cs);
        meta.set_property(TERM_KEY, &1_u64.to_le_bytes());
        meta.to_change_set()
    })
    .collect()
}

/// Owns real object storage and the runtime context shared by independent
/// engines.
pub struct SnapshotTestEnv {
    pub dfs: Arc<dyn Dfs>,
    pub pd: Arc<TestPdClient>,
    pub master_key: MasterKey,
    _oss: ObjectStorageService,
    pub path: TempDir,
}

impl SnapshotTestEnv {
    /// Starts an isolated object-storage server and restore context.
    pub fn start() -> Self {
        test_util::init_log_for_test();
        let (path, oss, config) = prepare_dfs("snapshot-dataset");
        Self {
            path,
            dfs: new_dfs_from_config(config),
            pd: Arc::new(TestPdClient::new(1, false)),
            master_key: MasterKey::new(&[1; 32]),
            _oss: oss,
        }
    }

    /// Opens a restore cluster with this fixture's DFS, encryption and MVCC
    /// cutoff.
    pub fn cluster<'a>(
        &self,
        keyspace: u32,
        snapshots: impl IntoIterator<Item = &'a ChangeSet>,
        name: &str,
    ) -> BackupCluster {
        BackupCluster::of_snapshots(
            1,
            keyspace,
            snapshots,
            self.path.path().join(name),
            self.pd.clone(),
            None,
            self.dfs.clone(),
            RestoreConfig::default(),
            keyspace,
            100,
            Some(self.master_key.clone()),
        )
        .unwrap()
    }

    /// Builds durable snapshots through direct engine writes, independently of
    /// the raft-group backup encoder and replayer. The producing engine is
    /// closed.
    pub fn materialize(&self, data: &SnapshotTestData) -> Vec<ChangeSet> {
        self.materialize_at(data, 5)
    }

    /// Materializes data at a chosen source flush sequence.
    pub fn materialize_at(&self, data: &SnapshotTestData, sequence: u64) -> Vec<ChangeSet> {
        let snapshots = empty_snapshots();
        let mut result = Vec::new();
        for keyspace in [42, 7] {
            let (start, end) = ApiV2::get_keyspace_range_by_id(keyspace);
            let selected = snapshots
                .iter()
                .filter(|cs| {
                    cs.get_snapshot().outer_start >= start && cs.get_snapshot().outer_end <= end
                })
                .collect::<Vec<_>>();
            let mut cluster = self.cluster(
                keyspace,
                selected.iter().copied(),
                &format!("source-{keyspace}-{sequence}"),
            );
            let engine = cluster.get_kvengine();
            for cs in &selected {
                let mut batch = kvengine::WriteBatch::default();
                batch.reset(cs.shard_id);
                // Restore flush seals the memtable at the next sequence.
                batch.set_sequence(sequence - 1);
                data.write_to(
                    &mut batch,
                    &cs.get_snapshot().outer_start,
                    &cs.get_snapshot().outer_end,
                );
                engine.write_checked(&mut batch, &[]).unwrap();
            }
            cluster
                .add_shards_need_flush(&selected.iter().map(|cs| cs.shard_id).collect::<Vec<_>>());
            cluster
                .flush_shards(std::time::Duration::from_secs(30))
                .unwrap();
            result.extend(
                selected
                    .iter()
                    .map(|cs| cluster.get_shard(cs.shard_id).unwrap().meta.to_change_set()),
            );
        }
        result
    }

    /// Loads one keyspace using only its generic snapshots, then applies the
    /// same data oracle used for replay results.
    pub fn verify_cluster(&self, snapshots: &[ChangeSet], data: &SnapshotTestData, name: &str) {
        for keyspace in [42, 7] {
            let (start, end) = ApiV2::get_keyspace_range_by_id(keyspace);
            let selected = snapshots
                .iter()
                .filter(|cs| {
                    cs.get_snapshot().outer_start >= start && cs.get_snapshot().outer_end <= end
                })
                .collect::<Vec<_>>();
            let ids = selected.iter().map(|cs| cs.shard_id).collect::<Vec<_>>();
            let cluster = self.cluster(keyspace, selected, &format!("{name}-{keyspace}"));
            data.in_range(&start, &end)
                .verify(&cluster.get_kvengine(), &ids);
        }
    }
}

#[test]
fn test_snapshot_cluster_preserves_complete_dataset() {
    let env = SnapshotTestEnv::start();
    let mut data = SnapshotTestData::default();
    data.put(&key(42, b"a"), 10, b"old");
    data.put(&key(42, b"a"), 30, b"new");
    data.put(&key(42, b"b"), 10, b"deleted later");
    data.delete(&key(42, b"b"), 20);
    data.put(&key(42, b"z"), 15, b"other shard");
    data.put(&key(7, b"x"), 25, b"other keyspace");
    let lock = new_test_lock(&key(42, b"k"), 40, b"uncommitted");
    data.lock(&key(42, b"k"), &lock.to_bytes());
    let snapshots = env.materialize(&data);
    env.verify_cluster(&snapshots, &data, "direct");
}
