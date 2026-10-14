// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Initializes committed-log replay and joins the shared restore pipeline.

use std::{collections::BTreeSet, fs, path::PathBuf, sync::Arc};

use api_version::ApiV2;
use cloud_encryption::MasterKey;
use kvengine::dfs::{Dfs, FileType};
use pd_client::{PdClient, pd_control::PdControl};
use tempfile::Builder as TempDirBuilder;
use tokio::runtime::Runtime;

use super::{
    manifest::load_committed_log_backup_meta,
    replay::{SegmentReplayPlan, recovery_concurrency},
    source::{list_segments, read_files},
};
use crate::{
    error::{Error, Result},
    limiter::ThroughputLimiter,
    restore::RestoreConfig,
    restore_keyspace::{
        BackupCluster, ReportRestoreStepTrait, RestoreStep, RestoredKeyspace,
        resolve_flush_and_restore_cluster,
    },
};

/// Shared infrastructure required to restore a committed-log backup.
pub struct CommittedLogRestoreContext {
    pub dfs: Arc<dyn Dfs>,
    pub config: RestoreConfig,
    pub pd_client: Arc<dyn PdClient>,
    pub pd_control: Option<PdControl>,
    pub master_key: Option<MasterKey>,
    pub limiter: Option<Arc<ThroughputLimiter>>,
}

/// Restores one keyspace from a self-contained committed-log backup meta.
///
/// Segment replay applies directly to the restore-side KVEngine. The remaining
/// lock resolution, flush, region alignment, snapshot delivery, and file
/// retention stages are shared with normal native BR restoration.
pub fn restore_keyspace_from_committed_log(
    keyspace_id: u32,
    target_keyspace_id: u32,
    backup_name: &str,
    working_path: Option<PathBuf>,
    context: CommittedLogRestoreContext,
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
                .prefix("committed-log-restore")
                .tempdir()
                .map_err(|err| Error::Other(Box::new(err)))?;
            (temp_dir.path().to_path_buf(), Some(temp_dir))
        }
    };

    reporter.report_step(RestoreStep::LoadBackupMeta);
    let backup_meta = load_committed_log_backup_meta(context.dfs.as_ref(), backup_name)?;
    let backup_ts = backup_meta.backup_ts;
    let replay_plan = SegmentReplayPlan::new(&backup_meta)?;
    let txn_chunk_ids = backup_meta
        .regions
        .iter()
        .flat_map(|region| region.get_state().dependency_objects.iter())
        .filter(|dependency| dependency.file_type == FileType::TxnChunk as u32)
        .map(|dependency| dependency.file_id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let shards_need_flush = replay_plan.shards_need_flush();

    // Loading initial_snapshots is the first part of direct replay. Keep the
    // externally visible replay/extract step order monotonic.
    reporter.report_step(RestoreStep::ReplayCommittedLog);
    let mut cluster = BackupCluster::of_committed_log_initial_snapshots(
        backup_meta.cluster_id,
        keyspace_id,
        replay_plan.initial_snapshots(),
        txn_chunk_ids,
        working_path,
        context.pd_client,
        context.pd_control,
        context.dfs.clone(),
        context.config.clone(),
        target_keyspace_id,
        backup_ts,
        context.master_key,
    )?;

    cluster.add_shards_need_flush(&shards_need_flush);
    let replay = replay_plan.start(cluster.get_kvengine(), recovery_concurrency())?;
    let segment_objects = if replay.requires_entries() {
        context
            .dfs
            .get_runtime()
            .block_on(list_segments(context.dfs.as_ref(), &backup_meta))?
    } else {
        Vec::new()
    };
    let files = read_files(
        context.dfs.clone(),
        backup_meta,
        segment_objects,
        context.config.committed_log_prefetch,
        reporter.clone(),
    );
    let replayed_metas = replay.run(
        context.dfs.get_runtime(),
        files,
        context.config.committed_log_prefetch,
    )?;
    cluster.set_replayed_shard_metas(replayed_metas);
    reporter.report_step(RestoreStep::ExtractBackupShards);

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
