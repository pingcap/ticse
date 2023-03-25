// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use chrono::{DateTime, NaiveDateTime, Utc};
use http::{Method, StatusCode};
use hyper::{Body, Request, Response};
use native_br::backup::IncrementalBackupFile;
use serde::Deserialize;
use tikv_util::{debug, error, info};

use crate::{
    common::{make_json_response, make_response},
    error::Error,
    native_br::{
        handle_error, NativeBrManger, RestoreProgressResponse, RestoreState, Result,
        JSON_TIME_FORMAT,
    },
};

/// Interfaces for dataflow service (https://github.com/tidbcloud/dataflow-service).
///
/// Backup and Restore Keyspace API:
///
/// 1. List incremental backups:
///   POST  /dataflow/v1/backups
///   REQ   {"lastbackuptime":<last-backup-time>}
///
/// 2. New restore keyspace task:
///   POST  /dataflow/v1/restore_keyspace/new
///   REQ   {"id":<restore_id>,"token":<keyspace-name>,"backup":{"id","name"}}
///
/// 3. Query restore keyspace task info:
///   POST  /dataflow/v1/restore_keyspace/info
///   REQ   {"id":<restore_id>,"token":<keyspace-name>}
///
/// 4. Clan up restore keyspace task:
///   POST  /dataflow/v1/restore_keyspace/cleanup
///   REQ   {"id":<restore_id>,"token":<keyspace-name>}

/// Restore Keyspace Task State Transition:
///
///   Pending -> Init -> Running -> Succeed / Error
///               ^                             |
///               |                             |
///               +----------- retry -----------+

/// `dataflow` & version are contained in request path for interfaces
/// extensibility.
pub(crate) const DATAFLOW_BACKUPS_API_PATH: &str = "/dataflow/v1/backups";
pub(crate) const DATAFLOW_RESTORE_KEYSPACE_API_PATH: &str = "/dataflow/v1/restore_keyspace";

const DATAFLOW_BACKUP_NAME_FORMAT: &str = "%Y-%m-%dt%H:%M:%S";

pub(crate) async fn handle_backup(
    manager: Arc<NativeBrManger>,
    req: Request<Body>,
) -> hyper::Result<Response<Body>> {
    match req.method() {
        &Method::POST => {
            let data = hyper::body::to_bytes(req.into_body()).await?;
            let req = serde_json::from_slice::<ListBackupRequest>(&data);
            if let Err(err) = req {
                return Ok(make_response(
                    StatusCode::BAD_REQUEST,
                    format!("Parse request error: {:?}", err),
                ));
            }
            let req = req.unwrap();

            let last_backup_time =
                NaiveDateTime::parse_from_str(&req.lastbackuptime, JSON_TIME_FORMAT);
            if let Err(err) = last_backup_time {
                return Ok(make_response(
                    StatusCode::BAD_REQUEST,
                    format!(
                        "Last backup time format error {:?}",
                        err
                    ),
                ));
            }
            let start_backup_time = last_backup_time
                .unwrap()
                .checked_add_signed(chrono::Duration::seconds(1))
                .unwrap();
            let start_utc = DateTime::<Utc>::from_utc(start_backup_time, Utc);

            match manager.list_backups(&start_utc).await {
                Ok(backups) => {
                    let items = backups.into_iter().map(Into::into).collect::<Vec<_>>();
                    let resp = ListBackupResponse {
                        items,
                        hasmore: false, // TODO: paging
                    };
                    Ok(make_json_response(StatusCode::OK, &resp))
                }
                Err(e) => Ok(make_response(StatusCode::NOT_FOUND, format!("Backups not found: {:?}", e))),
            }
        }
        _ => Ok(make_response(StatusCode::BAD_REQUEST, "Invalid method")),
    }
}

pub(crate) async fn handle_restore_keyspace(
    manager: Arc<NativeBrManger>,
    req: Request<Body>,
) -> hyper::Result<Response<Body>> {
    let path = req
        .uri()
        .path()
        .strip_prefix(DATAFLOW_RESTORE_KEYSPACE_API_PATH)
        .unwrap();
    match (req.method(), path) {
        (&Method::POST, "/info") => {
            let data = hyper::body::to_bytes(req.into_body()).await?;
            let req = serde_json::from_slice::<RestoreRequestInfo>(&data);
            if let Err(err) = req {
                return Ok(make_response(
                    StatusCode::BAD_REQUEST,
                    format!("Parse request error: {:?}", err),
                ));
            }
            let req = req.unwrap();
            let restore_id = req.id;

            let keyspace = req.token;
            if keyspace.is_empty() {
                return Ok(make_response(StatusCode::BAD_REQUEST, "Token is empty"));
            }

            handle_restore_status(&manager, restore_id, &keyspace)
        }
        (&Method::POST, "/new") => {
            let data = hyper::body::to_bytes(req.into_body()).await?;
            let req = serde_json::from_slice::<RestoreRequest>(&data);
            if let Err(err) = req {
                return Ok(make_response(
                    StatusCode::BAD_REQUEST,
                    format!("Parse request error: {:?}", err),
                ));
            }
            let req = req.unwrap();
            let restore_id = req.id;

            let keyspace = req.token;
            if keyspace.is_empty() {
                return Ok(make_response(StatusCode::BAD_REQUEST, "Token is empty"));
            }

            if req.backup.id == 0 {
                return Ok(make_response(StatusCode::BAD_REQUEST, "Backup ID is zero"));
            }

            let backup = req.backup.into_backup_file();
            if let Err(err) = backup {
                return Ok(make_response(
                    StatusCode::BAD_REQUEST,
                    format!("Invalid backup: {:?}", err),
                ));
            }
            let backup = backup.unwrap();

            debug!(
                "{} request to restore_keyspace/new, restore_id {}, backup {:?}",
                keyspace, restore_id, backup
            );
            match manager.restore_keyspace(restore_id, keyspace.clone(), backup.name().to_owned()) {
                Ok(true) => {
                    info!(
                        "{} restore keyspace started, restore_id {}, backup {:?}",
                        keyspace, restore_id, backup
                    );
                    let resp = RestoreProgressResponse {
                        status: RestoreState::Pending,
                        error: String::new(),
                        duration: 0,
                        id: restore_id,
                    };
                    Ok(make_json_response(StatusCode::CREATED, &resp))
                }
                Ok(false) => {
                    info!(
                        "{} restore keyspace ignored, restore_id {}, backup {:?}",
                        keyspace, restore_id, backup
                    );
                    // Return current status when `restore_keyspace` request is ignored.
                    handle_restore_status(&manager, restore_id, &keyspace)
                }
                Err(Error::RestoreKeyspaceTaskConflict(conflict_restore_id)) => {
                    info!(
                        "{} restore keyspace conflict, restore_id {}, backup {:?}, conflict restore_id {}",
                        keyspace, restore_id, backup, conflict_restore_id,
                    );
                    let resp = RestoreResponse {
                        token: keyspace,
                        id: restore_id,
                        conflict_restore_id,
                    };
                    Ok(make_json_response(StatusCode::CONFLICT, &resp))
                }
                Err(e) => {
                    error!(
                        "{} restore keyspace error, restore_id {}, backup {:?}, error {:?}",
                        keyspace, restore_id, backup, e
                    );
                    handle_error(e)
                }
            }
        }
        (&Method::POST, "/cleanup") => {
            let data = hyper::body::to_bytes(req.into_body()).await?;
            let req = serde_json::from_slice::<RestoreCleanupRequest>(&data);
            if let Err(err) = req {
                return Ok(make_response(StatusCode::BAD_REQUEST, format!("Parse request error: {:?}", err)));
            }
            let req = req.unwrap();
            let restore_id = req.id;

            let keyspace = req.token;
            if keyspace.is_empty() {
                return Ok(make_response(StatusCode::BAD_REQUEST, "Token is empty"));
            }

            debug!(
                "{} request to restore_keyspace/cleanup, restore_id {}",
                keyspace, restore_id
            );
            match manager.delete_restore(restore_id, &keyspace) {
                Ok(Some(true)) => {
                    info!(
                        "{} restore keyspace task deleted, restore_id {}",
                        keyspace, restore_id
                    );
                    let resp = RestoreCleanupResponse {};
                    Ok(make_json_response(StatusCode::OK, &resp))
                }
                Ok(Some(false)) => {
                    info!(
                        "{} delete restore keyspace task ignored, restore_id {}",
                        keyspace, restore_id
                    );
                    Ok(make_response(
                        StatusCode::CONFLICT,
                        "Restore task is not in final state",
                    ))
                }
                Ok(None) => {
                    info!(
                        "{} delete restore keyspace task not found, restore_id {}",
                        keyspace, restore_id
                    );
                    Ok(make_response(
                        StatusCode::NOT_FOUND,
                        format!("Restore task not found: {}", restore_id),
                    ))
                }
                Err(err) => {
                    error!(
                        "{} delete restore keyspace task error, restore_id {}, error {:?}",
                        keyspace, restore_id, err
                    );
                    handle_error(err)
                }
            }
        }
        _ => Ok(make_response(StatusCode::BAD_REQUEST, "Invalid method")),
    }
}

fn handle_restore_status(
    manager: &Arc<NativeBrManger>,
    restore_id: u64,
    keyspace: &str,
) -> hyper::Result<Response<Body>> {
    match manager.restore_status(restore_id, keyspace) {
        Ok(Some(status)) => {
            let resp = RestoreProgressResponse::from_restore_status(restore_id, status);
            Ok(make_json_response(StatusCode::ACCEPTED, &resp))
        }
        Ok(None) => Ok(make_response(
            StatusCode::NOT_FOUND,
            format!("Restore task not found: {}", restore_id),
        )),
        Err(err) => {
            error!(
                "{} query restore keyspace task status error, restore_id {}, error {:?}",
                keyspace, restore_id, err
            );
            handle_error(err)
        }
    }
}

#[derive(Default, Serialize, Deserialize, Debug)]
#[serde(default)]
struct ListBackupRequest {
    lastbackuptime: String,
    maxcount: u64,
}

#[derive(Default, Serialize, Deserialize, Debug)]
#[serde(default)]
struct BackupItem {
    id: u64,
    name: String,
    time: String,
}

impl BackupItem {
    fn into_backup_file(self) -> Result<IncrementalBackupFile> {
        let created_at = NaiveDateTime::parse_from_str(&self.name, DATAFLOW_BACKUP_NAME_FORMAT)?;
        if created_at.timestamp() as u64 != self.id {
            return Err(Error::CheckError("backup id & name not match".to_string()));
        }

        Ok(IncrementalBackupFile::from_id(self.id))
    }
}

impl From<IncrementalBackupFile> for BackupItem {
    fn from(backup: IncrementalBackupFile) -> Self {
        Self {
            id: backup.id(),
            name: backup
                .created_at()
                .format(DATAFLOW_BACKUP_NAME_FORMAT)
                .to_string(),
            time: backup.created_at().format(JSON_TIME_FORMAT).to_string(),
        }
    }
}

#[derive(Default, Serialize, Deserialize, Debug)]
#[serde(default)]
struct ListBackupResponse {
    items: Vec<BackupItem>,
    hasmore: bool,
}

#[derive(Default, Serialize, Deserialize, Debug)]
#[serde(default)]
struct RestoreRequest {
    backup: BackupItem,
    token: String,
    id: u64,
}

#[derive(Default, Serialize, Deserialize, Debug)]
#[serde(default)]
struct RestoreResponse {
    token: String,
    id: u64,
    conflict_restore_id: u64,
}

#[derive(Default, Serialize, Deserialize, Debug)]
#[serde(default)]
struct RestoreRequestInfo {
    token: String,
    id: u64,
}

#[derive(Default, Serialize, Deserialize, Debug)]
#[serde(default)]
struct RestoreCleanupRequest {
    token: String,
    id: u64,
}

#[derive(Default, Serialize, Deserialize, Debug)]
#[serde(default)]
struct RestoreCleanupResponse {}
