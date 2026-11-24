// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Initializes raft-log backup replay and joins the shared restore pipeline.

use std::{fs, path::PathBuf, sync::Arc};

use api_version::ApiV2;
use cloud_encryption::MasterKey;
use futures::Stream;
use kvengine::{Engine, ShardMeta, dfs::Dfs};
use pd_client::{PdClient, pd_control::PdControl};
use rfenginepb::RaftLogBackupMeta;
use tempfile::Builder as TempDirBuilder;
use tokio::runtime::Runtime;

use super::{
    keyspace_region_range,
    manifest::load_backup_meta,
    replay::{ReplaySession, validate_export},
    source::{BlockRead, SegmentDownloader},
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
    backup_meta.set_regions(regions.into());
    if backup_meta.regions.is_empty() {
        return Err(Error::BackupEmptyForKeyspace(keyspace_id));
    }
    let backup_ts = backup_meta.backup_ts;
    let source_cluster_id = backup_meta.cluster_id;
    let downloader = SegmentDownloader::new(context.dfs.clone(), &backup_meta)?;
    let blocks = runtime.block_on(downloader.discover(
        backup_meta.mut_regions(),
        context.config.raft_log_backup_prefetch,
    ))?;
    reporter.report_step(RestoreStep::ReplayRaftLogBackup);
    let mut cluster = BackupCluster::of_replayed_snapshots(
        source_cluster_id,
        keyspace_id,
        working_path,
        context.pd_client,
        context.pd_control,
        context.dfs.clone(),
        context.config.clone(),
        target_keyspace_id,
        backup_ts,
        context.master_key,
        |engine| {
            let metas = replay_backup(
                backup_meta,
                engine,
                context.config.raft_log_backup_prefetch,
                blocks,
            )?;
            reporter.report_step(RestoreStep::ExtractBackupShards);
            Ok(metas)
        },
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

/// Returns checkpoint metadata after verifying coverage. Replayed tail
/// memtables still belong to the engine.
fn replay_backup(
    mut backup_meta: RaftLogBackupMeta,
    engine: Engine,
    file_concurrency: usize,
    blocks: impl Stream<Item = Result<BlockRead>>,
) -> Result<Vec<ShardMeta>> {
    let worker_threads = recovery_concurrency().min(backup_meta.regions.len().max(1));
    ReplaySession::new(
        engine,
        backup_meta.take_regions().into_vec(),
        worker_threads,
        file_concurrency,
    )?
    .replay(blocks)?
    .into_iter()
    .map(|progress| validate_export(&progress.region_meta).map(|(_, meta)| meta))
    .collect()
}

/// Resolves the replay pool limit from RECOVERY_CONCURRENCY or CPU count.
fn recovery_concurrency() -> usize {
    std::env::var("RECOVERY_CONCURRENCY")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or_else(|| {
            (std::thread::available_parallelism().map_or(1, usize::from) * 8).min(64)
        })
        .max(1)
}
