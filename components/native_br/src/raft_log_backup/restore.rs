// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Initializes raft-log backup replay and joins the shared restore pipeline.

use std::{fs, path::PathBuf, sync::Arc};

use api_version::ApiV2;
use cloud_encryption::MasterKey;
use kvengine::dfs::Dfs;
use pd_client::{PdClient, pd_control::PdControl};
use tempfile::Builder as TempDirBuilder;
use tokio::runtime::Runtime;

use super::{keyspace_region_range, manifest::load_backup_meta, source::discover_regions};
use crate::{
    error::{Error, Result},
    limiter::ThroughputLimiter,
    restore::RestoreConfig,
    restore_keyspace::{
        BackupCluster, ReportRestoreStepTrait, RestoreStep, RestoredKeyspace,
        resolve_flush_and_restore_cluster,
    },
};

/// Shared infrastructure required to restore a raft-log backup.
pub struct RestoreContext {
    pub dfs: Arc<dyn Dfs>,
    pub config: RestoreConfig,
    pub pd_client: Arc<dyn PdClient>,
    pub pd_control: Option<PdControl>,
    pub master_key: Option<MasterKey>,
    pub limiter: Option<Arc<ThroughputLimiter>>,
}

/// Restores one keyspace from a self-contained raft-log backup meta.
///
/// The shared restore engine keeps replayed memtables available until native
/// BR resolves locks and flushes the resulting data.
pub fn restore_keyspace(
    keyspace_id: u32,
    target_keyspace_id: u32,
    backup_name: &str,
    working_path: Option<PathBuf>,
    context: RestoreContext,
    runtime: &Runtime,
    reporter: Arc<dyn ReportRestoreStepTrait>,
) -> Result<RestoredKeyspace> {
    if target_keyspace_id != keyspace_id
        && (ApiV2::is_default_keyspace(keyspace_id)
            || ApiV2::is_default_keyspace(target_keyspace_id))
    {
        return Err(Error::RestoreWithDefaultKeyspace);
    }

    let (working_path, _working_guard) = match working_path {
        Some(path) => {
            fs::create_dir_all(&path).map_err(|err| Error::Other(Box::new(err)))?;
            (path, None)
        }
        None => {
            let temp_dir = TempDirBuilder::new()
                .prefix("raft-log-backup-restore")
                .tempdir()
                .map_err(|err| Error::Other(Box::new(err)))?;
            (temp_dir.path().to_path_buf(), Some(temp_dir))
        }
    };

    reporter.report_step(RestoreStep::LoadBackupMeta);
    let mut backup_meta = load_backup_meta(context.dfs.as_ref(), backup_name)?;
    let (start, end) = keyspace_region_range(keyspace_id);
    let regions = backup_meta
        .take_regions()
        .into_iter()
        .filter(|region| {
            region.start_key >= start
                && (end.is_empty() || (!region.end_key.is_empty() && region.end_key <= end))
        })
        .collect::<Vec<_>>();
    if regions.is_empty() {
        return Err(Error::BackupEmptyForKeyspace(keyspace_id));
    }
    let regions = runtime.block_on(discover_regions(
        context.dfs.as_ref(),
        regions,
        context.config.raft_log_backup_prefetch,
    ))?;
    reporter.report_step(RestoreStep::ReplayRaftLogBackup);
    let mut cluster = BackupCluster::of_raft_log_backup(
        backup_meta.cluster_id,
        keyspace_id,
        target_keyspace_id,
        working_path,
        backup_meta.backup_ts,
        regions,
        &context,
        runtime,
        reporter.as_ref(),
    )?;

    resolve_flush_and_restore_cluster(
        &mut cluster,
        context.config,
        runtime,
        reporter,
        context.limiter,
        None,
        None,
        None,
    )
}

#[cfg(test)]
mod tests {
    use kvengine::{
        LOCK_CF, ShardMeta, WRITE_CF,
        test_engine::{new_test_engine_opt_with_custom_options, new_test_lock},
    };
    use rfstore::store::{
        initial_change_set, initial_region,
        raft_log_backup::{exporting::new_initial_snapshot, testing::history::History},
    };
    use tikv_util::codec::bytes::encode_bytes;

    use super::*;
    use crate::{
        common::RegionMetaGetter,
        lock::LockResolver,
        raft_log_backup::testing::{archive::Archive, metadata::RegionBackup},
    };

    #[test]
    fn test_raft_log_backup_resolves_snapshot_secondary_from_replayed_primary() {
        let (engine, _tasks) = new_test_engine_opt_with_custom_options(false, 4096, "", |opts| {
            opts.for_restore = true
        });
        let dfs = engine.get_dfs();
        let mut archive = Archive::new(dfs.clone());
        let primary = b"a-primary";
        let secondary = b"z-secondary";
        let split = b"m";
        let mut left = initial_region(1, 1, 1);
        left.end_key = encode_bytes(split);
        let mut right = initial_region(1, 2, 2);
        right.start_key = left.end_key.clone();
        let mut left_cs = initial_change_set(1, left.get_region_epoch().version).change_set;
        left_cs.mut_snapshot().set_outer_end(split.to_vec());
        let mut right_cs = initial_change_set(2, right.get_region_epoch().version).change_set;
        right_cs.mut_snapshot().set_outer_start(split.to_vec());
        right_cs.mut_snapshot().set_data_sequence(35);
        right_cs.set_sequence(35);

        // Only the secondary's snapshot contains its prewrite. Resolving it
        // requires looking up the primary's commit in the other Region.
        let secondary_lock = new_test_lock(primary, 10, b"secondary value");
        right_cs
            .mut_snapshot()
            .table_creates
            .push(archive.lock_table(51, secondary, &secondary_lock));

        // Compact two overlapping versions of the primary key on the source.
        // Backup retains the inputs, so the output can be collected before restore.
        let snapshot = left_cs.mut_snapshot();
        snapshot
            .table_creates
            .push(archive.committed_table(52, 1, primary, 3..4, b"previous"));
        snapshot
            .table_creates
            .push(archive.committed_table(53, 2, primary, 1..2, b"first"));
        snapshot.set_max_ts(4);
        snapshot.set_data_sequence(40);
        left_cs.set_sequence(40);
        let left_meta = ShardMeta::new(1, &left_cs);
        let compaction = engine.compact_write_tables(&left_meta, 52, 53, 99);
        let (_, entries) = History::new(dfs.clone(), &left, left_meta.data_sequence + 1, 5)
            .lock(&new_test_lock(primary, 10, b"primary value"))
            .change_set(&compaction)
            .commit(primary, 20)
            .into_entries();
        let target = entries.last().unwrap().index;
        archive.publish_region_logs(61, 62, 0, left.id, entries);
        // Lock resolution can synchronously wait for downloads on the DFS runtime.
        let rt = Runtime::new().unwrap();
        let outputs = compaction.get_compaction().get_table_creates();
        assert!(!outputs.is_empty(), "source compaction must produce an SST");
        for table in outputs {
            rt.block_on(dfs.permanently_remove(table.id, kvengine::dfs::Options::default()))
                .unwrap();
        }
        let left_snap = new_initial_snapshot(&left, &left_meta);
        let right_snap = new_initial_snapshot(&right, &ShardMeta::new(1, &right_cs));
        let regions = [
            RegionBackup::new(&left, left_snap).replay_to(target).into(),
            RegionBackup::new(&right, right_snap).into(),
        ];
        let truncate_ts = 30;
        let restored = archive
            .restore_regions(regions, &engine, truncate_ts, &rt)
            .unwrap();

        // Resolve the snapshot secondary using the primary commit from the tail.
        let getter = RegionMetaGetter {
            static_regions: Arc::new(
                restored
                    .into_iter()
                    .map(|(region, _)| {
                        let peer = region.peers[0].clone();
                        (region.id, (region, peer))
                    })
                    .collect(),
            ),
            shard_store_map: Default::default(),
            raft_engines: Default::default(),
        };
        let resolver =
            LockResolver::new("archive", engine.engine.clone(), truncate_ts, 128, getter);
        let resolved = rt.block_on(resolver.resolve_locks()).unwrap();
        assert_eq!(resolved.resolved_shards, [right.id]);
        let primary_snap = engine.get_snap_access(left_cs.shard_id).unwrap();
        assert_eq!(
            primary_snap.get(WRITE_CF, primary, 4).unwrap().get_value(),
            b"previous"
        );
        let snap = engine.get_snap_access(right.id).unwrap();
        assert_eq!(snap.get(LOCK_CF, secondary, 0).unwrap().value_len(), 0);
        assert!(!snap.get(WRITE_CF, secondary, 19).unwrap().exists());
        assert_eq!(
            snap.get(WRITE_CF, secondary, 20).unwrap().get_value(),
            b"secondary value"
        );
    }
}
