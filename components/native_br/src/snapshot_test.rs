// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Shared fixtures for materialized snapshot producers and their consumer.

use std::sync::Arc;

use api_version::ApiV2;
use cloud_encryption::MasterKey;
use cloud_server::TikvServer;
use file_system::IoRateLimiter;
use kvengine::{
    ShardMeta,
    dfs::{Dfs, new_dfs_from_config},
    limiter::StoreLimiter,
    test_engine::{SnapshotTestData, new_initial_cs, new_test_lock},
};
use kvenginepb::ChangeSet;
use rfstore::store::TERM_KEY;
use security::GetSecurityManager;
use tempfile::TempDir;
use test_cloud_server::oss::{ObjectStorageService, prepare_dfs};
use test_pd_client::TestPdClient;
use tikv_util::defer;

use crate::{
    restore::RestoreConfig,
    restore_keyspace::{
        BackupCluster, MetaIterator, SnapshotNoopRecovery, snapshot_restore_config,
    },
};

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

    /// Builds durable snapshots through direct engine writes, independently of
    /// the committed-log encoder and replayer. The producing engine is closed.
    pub fn materialize(&self, data: &SnapshotTestData) -> Vec<ChangeSet> {
        let snapshots = empty_snapshots();
        let mut iter = MetaIterator::new(
            0,
            snapshots.iter().map(|cs| cs.shard_id).collect(),
            snapshots
                .iter()
                .map(|cs| (cs.shard_id, cs.clone()))
                .collect(),
        );
        let config = snapshot_restore_config(&self.path.path().join("source"), &Default::default());
        let (engine, _sender, _receiver) = TikvServer::init_kv_engine(
            self.pd.clone(),
            &config,
            self.dfs.clone(),
            Arc::new(IoRateLimiter::new_for_test()),
            Arc::new(StoreLimiter::dummy()),
            &mut iter,
            SnapshotNoopRecovery,
            true,
            self.master_key.clone(),
            self.pd.get_security_mgr(),
        )
        .unwrap();
        defer!(engine.close());
        snapshots
            .into_iter()
            .map(|cs| {
                let shard = engine.get_shard(cs.shard_id).unwrap();
                engine.set_shard_active(shard.id, false);
                let mut meta = ShardMeta::new(0, &cs);
                let mut batch = kvengine::WriteBatch::default();
                batch.reset(shard.id);
                batch.set_sequence(5);
                data.write_to(
                    &mut batch,
                    &cs.get_snapshot().outer_start,
                    &cs.get_snapshot().outer_end,
                );
                engine.write_checked(&mut batch, &[]).unwrap();
                drop(batch);
                engine.flush_shard_for_replay(&shard, &mut meta).unwrap();
                meta.to_change_set()
            })
            .collect()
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
            let cluster = BackupCluster::of_snapshots(
                1,
                keyspace,
                selected,
                self.path.path().join(format!("{name}-{keyspace}")),
                self.pd.clone(),
                None,
                self.dfs.clone(),
                RestoreConfig::default(),
                keyspace,
                100,
                Some(self.master_key.clone()),
            )
            .unwrap();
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
