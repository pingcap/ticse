// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Initializes committed-log replay and joins the shared restore pipeline.

use std::{fs, path::PathBuf, sync::Arc};

use api_version::ApiV2;
use cloud_encryption::MasterKey;
use kvengine::dfs::Dfs;
use pd_client::{PdClient, pd_control::PdControl};
use tempfile::Builder as TempDirBuilder;
use tokio::runtime::Runtime;

use super::{committed_log_error, manifest::load_committed_log_backup_meta, replay::replay_backup};
use crate::{
    error::{Error, Result},
    limiter::ThroughputLimiter,
    region_scan::keyspace_region_range,
    restore::RestoreConfig,
    restore_keyspace::{
        BackupCluster, ReportRestoreStepTrait, RestoreStep, RestoredKeyspace,
        resolve_flush_and_restore_cluster, resolve_master_key, snapshot_restore_config,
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
/// Segment replay produces durable snapshots in its own KVEngine. The remaining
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
    let mut backup_meta = load_committed_log_backup_meta(context.dfs.as_ref(), backup_name)?;
    let (start, end) = keyspace_region_range(keyspace_id);
    let regions = backup_meta
        .take_regions()
        .into_iter()
        .filter(|region| {
            region.start_key >= start
                && (end.is_empty() || (!region.end_key.is_empty() && region.end_key <= end))
        })
        .collect::<Vec<_>>();
    backup_meta.set_regions(regions.into());
    if backup_meta.regions.is_empty() {
        return Err(Error::BackupEmptyForKeyspace(keyspace_id));
    }
    let backup_ts = backup_meta.backup_ts;
    let source_cluster_id = backup_meta.cluster_id;
    let master_key =
        resolve_master_key(&context.dfs, &context.config.security, context.master_key)?;
    reporter.report_step(RestoreStep::ReplayCommittedLog);
    let replay_config =
        snapshot_restore_config(&working_path.join("replay"), &context.config.security);
    let backup_meta = replay_backup(
        backup_meta,
        &replay_config,
        context.pd_client.clone(),
        context.dfs.clone(),
        master_key.clone(),
        context.config.committed_log_prefetch,
        reporter.clone(),
    )?;
    let snapshots = backup_meta
        .regions
        .iter()
        .map(|region| {
            rfstore::store::peer_storage::decode_snap_data(
                // TODO: 这一步必须检查确认所有的 snapshot data 都已经到 exprted_index。
                &region.get_state().get_initial_snapshot().snapshot_data,
            )
            .map(|(_, snapshot)| snapshot)
            .map_err(|err| committed_log_error(format!("invalid replay snapshot: {err}")))
        })
        .collect::<Result<Vec<_>>>()?;
    reporter.report_step(RestoreStep::ExtractBackupShards);
    let mut cluster = BackupCluster::of_snapshots(
        source_cluster_id,
        keyspace_id,
        &snapshots,
        working_path,
        context.pd_client,
        context.pd_control,
        context.dfs.clone(),
        context.config.clone(),
        target_keyspace_id,
        backup_ts,
        Some(master_key),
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
