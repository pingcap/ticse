// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Initializes raft-log backup replay and joins the shared restore pipeline.

use std::{fs, path::PathBuf, sync::Arc};

use api_version::ApiV2;
use cloud_encryption::MasterKey;
use kvengine::dfs::Dfs;
use pd_client::{PdClient, pd_control::PdControl};
use tokio::runtime::Runtime;

use super::{BackupMetaRef, ResolvedBackupMeta};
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
/// The caller supplies a dedicated working directory for the restore engines.
///
/// The optional cutoff must be in the manifest's inclusive retained range.
/// The default cutoff is the manifest's backup timestamp.
/// The shared restore engine keeps replayed memtables available until native
/// BR resolves locks and flushes the resulting data.
pub fn restore_keyspace(
    source: &BackupMetaRef,
    target_keyspace_id: u32,
    truncate_ts: Option<u64>,
    working_path: PathBuf,
    context: RestoreContext,
    runtime: &Runtime,
    reporter: Arc<dyn ReportRestoreStepTrait>,
) -> Result<RestoredKeyspace> {
    let keyspace_id = source.keyspace_id;
    if target_keyspace_id != keyspace_id
        && (ApiV2::is_default_keyspace(keyspace_id)
            || ApiV2::is_default_keyspace(target_keyspace_id))
    {
        return Err(Error::RestoreWithDefaultKeyspace);
    }

    fs::create_dir_all(&working_path).map_err(|err| Error::Other(Box::new(err)))?;

    reporter.report_step(RestoreStep::LoadBackupMeta);
    let backup = runtime.block_on(ResolvedBackupMeta::load(
        context.dfs.as_ref(),
        source,
        context.config.restore_raft_log_concurrency,
    ))?;
    let truncate_ts = truncate_ts.unwrap_or(backup.backup_ts);
    if !backup.can_restore_to(truncate_ts) {
        return Err(Error::PitrTsError(
            truncate_ts,
            backup.safe_ts,
            backup.backup_ts,
        ));
    }
    reporter.report_step(RestoreStep::ReplayRaftLogBackup);
    let mut cluster = BackupCluster::of_raft_log_backup(
        backup,
        keyspace_id,
        target_keyspace_id,
        working_path,
        truncate_ts,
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
        dfs::new_dfs_from_config,
        test_engine::{new_test_engine_with_dfs, new_test_lock},
    };
    use rfstore::store::{
        initial_change_set, initial_region, raft_log_backup::testing::history::History,
    };
    use test_cloud_server::oss::prepare_dfs;
    use txn_types::Key;

    use super::*;
    use crate::{
        common::RegionMetaGetter,
        lock::LockResolver,
        raft_log_backup::{
            Replay,
            testing::{archive::Archive, exporter},
        },
    };

    #[test]
    fn test_raft_log_backup_replays_unflushed_put_after_ingest_and_compaction() {
        let (_path, _oss, config) = prepare_dfs("raft-group-ingest");
        let dfs = new_dfs_from_config(config);
        let (engine, _tasks) =
            new_test_engine_with_dfs(dfs.clone(), false, 4096, "", |opts| opts.for_restore = true);
        let archive = Archive::new(dfs.clone());
        let mut region = initial_region(1, 1, 1);
        let end = ApiV2::get_keyspace_end_by_id(0);
        region.end_key = Key::from_raw(&end).into_encoded();
        let mut cs = initial_change_set(region.id, region.get_region_epoch().version).change_set;
        cs.sequence = 40;
        let snap = cs.mut_snapshot();
        snap.set_outer_end(end);
        snap.data_sequence = 40;
        snap.max_ts = 2;
        snap.table_creates
            .push(archive.committed_table(51, 2, b"k", 1..2, b"old"));
        let mut meta = ShardMeta::new(1, &cs);

        // The ingest and compaction leave the put at 41 unflushed.
        let mut ingest = kvengine::new_change_set(region.id, meta.ver);
        ingest.sequence = 42;
        ingest.mut_ingest_files().max_ts = 6;
        ingest
            .mut_ingest_files()
            .mut_table_creates()
            .push(archive.committed_table(52, 1, b"k", 5..6, b"ingested"));
        meta.apply_change_set(&ingest);
        let mut compaction = engine.compact_write_tables(&meta, 52, 51, 53);
        compaction.sequence = 43;
        meta.apply_change_set(&compaction);
        let (_, entries) = History::new(dfs.clone(), &region, 41, 5)
            .put(b"pending", b"unflushed", 3..4)
            .change_set(&ingest)
            .change_set(&compaction)
            .into_entries();
        let worker = exporter(dfs.clone(), [&region]);
        let mut manifest =
            worker.capture(vec![worker.seed_with_meta(&region, &meta, 43, &entries)]);

        // Only the compaction output is available during replay.
        let rt = Runtime::new().unwrap();
        for id in [51, 52] {
            rt.block_on(dfs.permanently_remove(id, kvengine::dfs::Options::default()))
                .unwrap();
        }
        manifest.backup_ts = 10;
        let resolved = rt
            .block_on(ResolvedBackupMeta::resolve(dfs.as_ref(), manifest, 2))
            .unwrap();
        Replay::run(resolved, engine.engine.clone(), 10, 2, &rt).unwrap();
        // Restore defers loading non-lock SSTs below the MVCC cutoff.
        engine
            .load_unloaded_tables(region.id, meta.ver, false, file_system::IoType::Import)
            .unwrap();
        let snap = engine.get_snap_access(region.id).unwrap();
        assert_eq!(
            snap.get(WRITE_CF, b"k", 6).unwrap().get_value(),
            b"ingested"
        );
        assert_eq!(
            snap.get(WRITE_CF, b"pending", 4).unwrap().get_value(),
            b"unflushed"
        );
    }

    #[rstest::rstest]
    #[case::default(RestoreConfig::default().restore_raft_log_concurrency)]
    #[case::zero(0)]
    fn test_raft_log_backup_resolves_snapshot_secondary_from_replayed_primary(
        #[case] concurrency: usize,
    ) {
        let (_path, _oss, config) = prepare_dfs("raft-group-restore");
        let dfs = new_dfs_from_config(config);
        let (engine, _tasks) =
            new_test_engine_with_dfs(dfs.clone(), false, 4096, "", |opts| opts.for_restore = true);
        let archive = Archive::new(dfs.clone());
        let primary = b"a-primary";
        let secondary = b"s-secondary";
        let split = b"m";
        let mut left = initial_region(1, 1, 1);
        left.end_key = Key::from_raw(split).into_encoded();
        let mut right = initial_region(1, 2, 2);
        right.start_key = left.end_key.clone();
        let end = ApiV2::get_keyspace_end_by_id(0);
        right.end_key = Key::from_raw(&end).into_encoded();
        let mut left_cs = initial_change_set(1, left.get_region_epoch().version).change_set;
        left_cs.mut_snapshot().set_outer_end(split.to_vec());
        let mut right_cs = initial_change_set(2, right.get_region_epoch().version).change_set;
        right_cs.mut_snapshot().set_outer_start(split.to_vec());
        right_cs.mut_snapshot().set_outer_end(end);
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
        let worker = exporter(dfs.clone(), [&left, &right]);
        let right_meta = ShardMeta::new(1, &right_cs);
        let mut meta = worker.capture(vec![
            worker.seed_with_meta(&left, &left_meta, target, &entries),
            worker.seed_with_meta(&right, &right_meta, right_meta.data_sequence, &[]),
        ]);

        // Lock resolution can synchronously wait for downloads on the DFS runtime.
        let rt = Runtime::new().unwrap();
        let outputs = compaction.get_compaction().get_table_creates();
        assert!(!outputs.is_empty(), "source compaction must produce an SST");
        for table in outputs {
            rt.block_on(dfs.permanently_remove(table.id, kvengine::dfs::Options::default()))
                .unwrap();
        }
        let truncate_ts = 30;
        meta.backup_ts = truncate_ts;
        let resolved = rt
            .block_on(ResolvedBackupMeta::resolve(dfs.as_ref(), meta, concurrency))
            .unwrap();
        let restored = Replay::run(
            resolved,
            engine.engine.clone(),
            truncate_ts,
            concurrency,
            &rt,
        )
        .unwrap();

        // The resolver needs the original encoded Region bounds.
        let getter = RegionMetaGetter {
            static_regions: Arc::new(
                restored
                    .into_iter()
                    .map(|shard| (shard.region_id, shard.replay_region_meta()))
                    .collect(),
            ),
            shard_store_map: Default::default(),
            raft_engines: Default::default(),
        };
        for source in [&left, &right] {
            let (region, _) = &getter.static_regions[&source.id];
            assert_eq!(region.start_key, source.start_key);
            assert_eq!(region.end_key, source.end_key);
        }

        // Resolve the snapshot secondary using the primary commit from the tail.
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
