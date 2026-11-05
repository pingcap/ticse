// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Materialization and verification over a caller-supplied restore topology.

use api_version::ApiV2;
use kvengine::test_engine::SnapshotTestData;
use kvenginepb::ChangeSet;

use crate::restore_keyspace::BackupCluster;

/// Holds restore inputs and topology shared by independent engines.
pub struct SnapshotEnvironment {
    pub context: crate::raft_group_backup::RestoreContext,
    pub path: std::path::PathBuf,
    pub snapshots: Vec<ChangeSet>,
    pub cluster_id: u64,
    pub backup_ts: u64,
    pub flush_timeout: std::time::Duration,
}

impl std::ops::Deref for SnapshotEnvironment {
    type Target = crate::raft_group_backup::RestoreContext;
    fn deref(&self) -> &Self::Target {
        &self.context
    }
}

impl SnapshotEnvironment {
    /// Iterates the keyspaces present in the supplied topology.
    pub fn keyspaces(&self) -> std::collections::BTreeSet<u32> {
        self.snapshots
            .iter()
            .map(|cs| ApiV2::get_u32_keyspace_id_by_key(&cs.get_snapshot().outer_start).unwrap())
            .collect()
    }

    /// Opens a restore cluster with the supplied DFS, encryption and MVCC
    /// cutoff.
    pub fn cluster<'a>(
        &self,
        keyspace: u32,
        snapshots: impl IntoIterator<Item = &'a ChangeSet>,
        name: &str,
    ) -> BackupCluster {
        BackupCluster::of_snapshots(
            self.cluster_id,
            keyspace,
            snapshots,
            self.path.join(name),
            self.pd_client.clone(),
            self.pd_control.clone(),
            self.dfs.clone(),
            self.config.clone(),
            keyspace,
            self.backup_ts,
            self.master_key.clone(),
        )
        .unwrap()
    }

    /// Materializes data at a chosen source flush sequence.
    pub fn materialize_at(&self, data: &SnapshotTestData, sequence: u64) -> Vec<ChangeSet> {
        let snapshots = &self.snapshots;
        let mut result = Vec::new();
        for keyspace in self.keyspaces() {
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
            cluster.flush_shards(self.flush_timeout).unwrap();
            result.extend(
                selected
                    .iter()
                    .map(|cs| cluster.get_shard(cs.shard_id).unwrap().meta.to_change_set()),
            );
        }
        result
    }
}
