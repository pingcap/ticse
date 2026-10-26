// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Raft-group backup, export-control, and restore API execution.

use std::sync::Arc;

use native_br::raft_group_backup as archive;
use pd_client::pd_control::PdControl;
use tikv_util::HandyRwLock;
use tokio::task::spawn_blocking;

use super::{
    ApiV1xReporter, CreateRaftGroupBackupRequest, CreateRaftGroupBackupResponse,
    CreateRestoreRaftGroupBackupRequest, HttpRequestContext, HttpResult,
    RestoredRaftGroupBackupView, Result, Task, TaskRequest, ts_to_datetime,
};
use crate::{error::Error, native_br::NativeBrManager};

pub(super) async fn run_restore(
    br: Arc<NativeBrManager>,
    req: CreateRestoreRaftGroupBackupRequest,
) {
    let cfg = br.config.rl().clone();
    let br_cx = &br.context;
    let dfs = br.overridden_storage(None);
    let pd_cli = br_cx.pd_client.clone();

    let exec = async {
        let reporter = Arc::new(ApiV1xReporter {
            cx: br_cx.clone(),
            id: req.id,
        });
        let restore_cfg = cfg.to_restore_config();
        let pd_control = PdControl::new(restore_cfg.pd.clone(), pd_cli.get_security_mgr())?;
        let target_keyspace = pd_control.get_keyspace_by_name(&req.keyspace).await?;
        let target_keyspace_id = target_keyspace.id;
        let source_keyspace_id = req.source_keyspace_id;
        let target_cluster_id = req.cluster_id;
        let target_keyspace_name = req.keyspace.clone();
        let limiter = br_cx.make_throughput_limiter(
            &cfg.native_br.restore_rate_limit,
            req.max_throughput,
            req.id,
        );

        TaskRequest::instant_backup_before_restore(
            br_cx,
            cfg.native_br.instant_backup_timeout.0,
            reporter.as_ref(),
        )
        .await?;

        let working_path = br_cx.working_path(req.id);
        let br_cx = br_cx.clone();
        let dfs = Arc::clone(&*dfs);
        let backup_name = req.backup_name.clone();
        let restored = spawn_blocking(move || {
            archive::restore_keyspace(
                source_keyspace_id,
                target_keyspace_id,
                &backup_name,
                Some(working_path),
                archive::RestoreContext {
                    dfs,
                    config: restore_cfg,
                    pd_client: pd_cli,
                    pd_control: Some(pd_control),
                    master_key: Some(br_cx.master_key.clone()),
                    limiter,
                },
                &br_cx.runtime,
                reporter,
            )
        })
        .await
        .unwrap()?;

        Result::Ok(RestoredRaftGroupBackupView {
            source_keyspace_id: restored.keyspace_id,
            target_cluster_id,
            target_keyspace_id: restored.target_keyspace_id,
            target_keyspace_name,
            point_in_time: ts_to_datetime(restored.ts),
            restore_bytes: restored.restore_bytes,
            tolerated_err: restored.tolerated_err,
        })
    };

    br_cx.finish_task(req.id, exec.await);
}

pub(super) async fn handle_restore(ctx: HttpRequestContext) -> HttpResult<Task> {
    let req: CreateRestoreRaftGroupBackupRequest = ctx.query_params()?;
    if req.cluster_id != ctx.br.get_cluster_id()? {
        Err(Error::CheckError(format!(
            "our cluster is {} but you want to restore {}",
            ctx.br.get_cluster_id()?,
            req.cluster_id
        )))?
    }

    let task = ctx
        .br
        .spawn_task(TaskRequest::RestoreRaftGroupBackup(req.clone()))?;
    Ok(task)
}

pub(super) async fn handle_create_backup(
    cx: HttpRequestContext,
) -> HttpResult<CreateRaftGroupBackupResponse> {
    let req: CreateRaftGroupBackupRequest = cx.query_params()?;
    let timeout = cx.br.config.rl().native_br.instant_backup_timeout.0;
    let backup = cx
        .br
        .context
        .backup_worker
        .instant_raft_group_backup_with_retry(req.keyspace_id, timeout)
        .await?;
    Ok(CreateRaftGroupBackupResponse {
        backup_name: backup.backup_name.clone(),
    })
}

pub(super) async fn handle_set_export_enabled(
    cx: HttpRequestContext,
    enabled: bool,
) -> HttpResult<Vec<u64>> {
    let req: CreateRaftGroupBackupRequest = cx.query_params()?;
    let timeout = cx.br.config.rl().native_br.instant_backup_timeout.0;
    Ok(archive::set_export_enabled(
        cx.br.context.pd_client.as_ref(),
        req.keyspace_id,
        enabled,
        timeout,
    )
    .await?)
}

pub(super) async fn handle_rotate_initial_snapshots(
    cx: HttpRequestContext,
) -> HttpResult<Vec<u64>> {
    let req: CreateRaftGroupBackupRequest = cx.query_params()?;
    let timeout = cx.br.config.rl().native_br.instant_backup_timeout.0;
    Ok(archive::rotate_initial_snapshots(
        cx.br.context.pd_client.as_ref(),
        req.keyspace_id,
        timeout,
    )
    .await?)
}
