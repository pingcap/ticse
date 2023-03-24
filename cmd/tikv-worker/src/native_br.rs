// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
    thread,
};

use chrono::{DateTime, NaiveDateTime, Utc};
use http::{Method, StatusCode};
use hyper::{Body, Request, Response};
use kvengine::dfs::S3Fs;
use native_br::{
    backup, backup::IncrementalBackupFile, restore::RestoreConfig,
    restore_keyspace::restore_keyspace_with_cfg,
};
use pd_client::PdClient;
use security::SecurityConfig;
use serde::Deserialize;
use tikv_util::{debug, error, info, HandyRwLock};
use tokio::runtime::Runtime;

use crate::{
    common::{make_json_response, make_response},
    error::Error,
};

type Result<T> = std::result::Result<T, Error>;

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
pub(crate) const BACKUPS_URI_PATH: &str = "/dataflow/v1/backups";
pub(crate) const RESTORE_KEYSPACE_URI_PATH_BASE: &str = "/dataflow/v1/restore_keyspace";

const JSON_TIME_FORMAT: &str = "%Y-%m-%d %H:%M:%S%.3f"; // e.g. 2006-01-02 15:04:05.000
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
                    format!("parse request error: {:?}", err),
                ));
            }
            let req = req.unwrap();

            let last_backup_time =
                NaiveDateTime::parse_from_str(&req.lastbackuptime, JSON_TIME_FORMAT);
            if let Err(err) = last_backup_time {
                return Ok(make_response(
                    StatusCode::BAD_REQUEST,
                    format!(
                        "lastbackuptime({}) format error {:?}",
                        req.lastbackuptime, err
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
                Err(e) => Ok(make_response(StatusCode::NOT_FOUND, e.to_string())),
            }
        }
        _ => Ok(make_response(StatusCode::BAD_REQUEST, "invalid method")),
    }
}

pub(crate) async fn handle_restore_keyspace(
    manager: Arc<NativeBrManger>,
    req: Request<Body>,
) -> hyper::Result<Response<Body>> {
    let path = req
        .uri()
        .path()
        .strip_prefix(RESTORE_KEYSPACE_URI_PATH_BASE)
        .unwrap();
    match (req.method(), path) {
        (&Method::POST, "/info") => {
            let data = hyper::body::to_bytes(req.into_body()).await?;
            let req = serde_json::from_slice::<RestoreRequestInfo>(&data);
            if let Err(err) = req {
                return Ok(make_response(
                    StatusCode::BAD_REQUEST,
                    format!("parse request error: {:?}", err),
                ));
            }
            let req = req.unwrap();
            let restore_id = req.id;

            let keyspace = req.token;
            if keyspace.is_empty() {
                return Ok(make_response(StatusCode::BAD_REQUEST, "token is empty"));
            }

            handle_restore_status(&manager, restore_id, &keyspace)
        }
        (&Method::POST, "/new") => {
            let data = hyper::body::to_bytes(req.into_body()).await?;
            let req = serde_json::from_slice::<RestoreRequest>(&data);
            if let Err(err) = req {
                return Ok(make_response(
                    StatusCode::BAD_REQUEST,
                    format!("parse request error: {:?}", err),
                ));
            }
            let req = req.unwrap();
            let restore_id = req.id;

            let keyspace = req.token;
            if keyspace.is_empty() {
                return Ok(make_response(StatusCode::BAD_REQUEST, "token is empty"));
            }

            if req.backup.id == 0 {
                return Ok(make_response(StatusCode::BAD_REQUEST, "backup.id is zero"));
            }

            let backup = req.backup.into_backup_file();
            if let Err(err) = backup {
                return Ok(make_response(
                    StatusCode::BAD_REQUEST,
                    format!("invalid backup: {:?}", err),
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
                        id: req.id,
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
                return Ok(make_response(StatusCode::BAD_REQUEST, format!("{:?}", err)));
            }
            let req = req.unwrap();
            let restore_id = req.id;

            let keyspace = req.token;
            if keyspace.is_empty() {
                return Ok(make_response(StatusCode::BAD_REQUEST, "token is empty"));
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
                        "restore task is not in final state",
                    ))
                }
                Ok(None) => {
                    info!(
                        "{} delete restore keyspace task not found, restore_id {}",
                        keyspace, restore_id
                    );
                    Ok(make_response(
                        StatusCode::NOT_FOUND,
                        format!("restore task {} not found", restore_id),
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
        _ => Ok(make_response(StatusCode::BAD_REQUEST, "invalid method")),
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
            format!("restore task {} not found", restore_id),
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

fn handle_error(err: Error) -> hyper::Result<Response<Body>> {
    match err {
        Error::CheckError(msg) => Ok(make_response(StatusCode::BAD_REQUEST, msg)),
        err => Ok(make_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            err.to_string(),
        )),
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
struct RestoreProgressResponse {
    status: RestoreState,
    error: String,
    duration: i64, // in seconds
    id: u64,
}

impl RestoreProgressResponse {
    fn from_restore_status(restore_id: u64, status: RestoreTask) -> Self {
        let duration = status
            .end
            .unwrap_or_else(|| Utc::now())
            .signed_duration_since(status.start);
        Self {
            status: status.state,
            error: status.error,
            duration: duration.num_seconds().clamp(0, i64::MAX),
            id: restore_id,
        }
    }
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

#[derive(Default, Debug, Serialize, Deserialize, Clone, PartialEq, PartialOrd)]
enum RestoreState {
    #[default]
    Pending,
    Init,
    Running,
    Succeed,
    Error,
}

impl RestoreState {
    fn is_final(&self) -> bool {
        *self == Self::Succeed || *self == Self::Error
    }

    // Error -> Init
    fn is_retry(&self, new_state: &Self) -> bool {
        *self == Self::Error && *new_state == Self::Init
    }
}

#[derive(Clone)]
pub(crate) struct RestoreTask {
    state: RestoreState,
    keyspace_name: String,
    error: String,
    start: DateTime<Utc>,
    end: Option<DateTime<Utc>>,
}

type TasksMap = HashMap<u64 /* restore_id */, RestoreTask>;

type KeyspacesMap = HashMap<String /* keyspace */, u64 /* restore_id */>;

pub(crate) struct BrContext {
    pub pd: pd_client::Config,
    pub security: SecurityConfig,
    pub pd_client: Arc<dyn PdClient>,
    pub working_path: Option<String>,
    pub s3fs: Arc<S3Fs>,
    pub runtime: Arc<Runtime>,
    pub restore_tasks: RwLock<TasksMap>,
    pub keyspace_tasks: RwLock<KeyspacesMap>,
}

impl BrContext {
    // Return false if the state is falling back.
    fn change_restore_state(
        &self,
        restore_id: u64,
        keyspace_name: &str,
        new_state: RestoreState,
        err: Option<Error>,
    ) -> Result<bool> {
        let new_task = |tasks: &mut TasksMap| -> Result<()> {
            let mut keyspaces = self.keyspace_tasks.write().unwrap();
            if let Some(&restore_id) = keyspaces.get(keyspace_name) {
                return Err(Error::RestoreKeyspaceTaskConflict(restore_id));
            }
            keyspaces.insert(keyspace_name.to_owned(), restore_id);
            tasks.insert(
                restore_id,
                RestoreTask {
                    state: RestoreState::Init,
                    keyspace_name: keyspace_name.to_string(),
                    error: String::new(),
                    start: Utc::now(),
                    end: None,
                },
            );
            Ok(())
        };

        let mut tasks = self.restore_tasks.write().unwrap();
        match tasks.get_mut(&restore_id) {
            None => {
                debug_assert_eq!(new_state, RestoreState::Init);
                new_task(&mut tasks)?;
            }
            Some(task) if task.state.is_retry(&new_state) => {
                check_task(task, keyspace_name)?;
                new_task(&mut tasks)?;
            }
            Some(task) => {
                check_task(task, keyspace_name)?;
                if task.state >= new_state {
                    return Ok(false);
                }
                task.state = new_state;
                task.error = err.map(|err| format!("{:?}", err)).unwrap_or_default();

                if task.state.is_final() {
                    task.end = Some(Utc::now());
                    self.keyspace_tasks.write().unwrap().remove(keyspace_name);
                }
            }
        }
        Ok(true)
    }

    fn restore_keyspace(
        &self,
        restore_id: u64,
        keyspace_name: String,
        backup_name: String,
    ) -> Result<()> {
        self.change_restore_state(restore_id, &keyspace_name, RestoreState::Running, None)?;
        let config = RestoreConfig {
            pd: self.pd.clone(),
            security: self.security.clone(),
            ..Default::default()
        };
        let _ = match restore_keyspace_with_cfg(
            config,
            &keyspace_name,
            &backup_name,
            self.working_path.as_deref(),
            self.s3fs.clone(),
            self.pd_client.clone(),
            &self.runtime,
        ) {
            Ok(()) => {
                self.change_restore_state(restore_id, &keyspace_name, RestoreState::Succeed, None)
            }
            Err(err) => {
                error!(
                    "{} restore_keyspace error, restore_id {}, error {:?}",
                    keyspace_name, restore_id, err
                );
                self.change_restore_state(
                    restore_id,
                    &keyspace_name,
                    RestoreState::Error,
                    Some(err.into()),
                )
            }
        };
        Ok(())
    }
}

pub(crate) struct NativeBrManger {
    pub context: Arc<BrContext>,
}

impl NativeBrManger {
    pub(crate) fn new(
        runtime: Arc<Runtime>,
        pd: pd_client::Config,
        security: SecurityConfig,
        pd_client: Arc<dyn PdClient>,
        s3fs: Arc<S3Fs>,
        working_path: Option<String>,
    ) -> Self {
        Self {
            context: Arc::new(BrContext {
                pd,
                security,
                pd_client,
                s3fs,
                working_path,
                runtime,
                restore_tasks: Default::default(),
                keyspace_tasks: Default::default(),
            }),
        }
    }

    // TODO: local cache
    async fn list_backups(
        &self,
        start_backup_time: &DateTime<Utc>,
    ) -> Result<Vec<IncrementalBackupFile>> {
        let backups = backup::get_all_incremental_backups(
            &self.context.s3fs,
            &start_backup_time.date(),
            Some(&start_backup_time.time()),
        )
        .await?
        .into_iter()
        .filter_map(|file_path| IncrementalBackupFile::try_from_full_path(&file_path))
        .collect::<Vec<_>>();
        Ok(backups)
    }

    /// Return:
    ///   Ok(true): task started.
    ///   Ok(false): request ignored due to duplicated.
    ///   Err(err): error occurred.
    fn restore_keyspace(
        &self,
        restore_id: u64,
        keyspace_name: String,
        backup_name: String,
    ) -> Result<bool> {
        if self.context.change_restore_state(
            restore_id,
            &keyspace_name,
            RestoreState::Init,
            None,
        )? {
            let context = self.context.clone();
            // TODO: limit concurrency
            thread::spawn(move || context.restore_keyspace(restore_id, keyspace_name, backup_name));
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Return:
    ///   Ok(Some): succeed.
    ///   Ok(None): not found.
    ///   Err(err): error occurred.
    fn restore_status(&self, restore_id: u64, keyspace_name: &str) -> Result<Option<RestoreTask>> {
        let tasks = self.context.restore_tasks.rl();
        if let Some(task) = tasks.get(&restore_id) {
            check_task(task, keyspace_name)?;
            Ok(Some(task.clone()))
        } else {
            Ok(None)
        }
    }

    /// Return:
    ///   Ok(Some(true)): deleted.
    ///   Ok(Some(false)): ignored due state is not final.
    ///   Ok(None): restore task not found.
    ///   Err(err): error occurred.
    fn delete_restore(&self, restore_id: u64, keyspace_name: &str) -> Result<Option<bool>> {
        let mut tasks = self.context.restore_tasks.wl();
        if let Some(task) = tasks.get(&restore_id) {
            check_task(task, keyspace_name)?;
            if task.state.is_final() {
                tasks.remove(&restore_id);
                Ok(Some(true))
            } else {
                Ok(Some(false))
            }
        } else {
            Ok(None)
        }
    }
}

fn check_task(task: &RestoreTask, keyspace_name: &str) -> Result<()> {
    if task.keyspace_name != keyspace_name {
        Err(Error::CheckError(
            "restore id & keyspace not match".to_string(),
        ))
    } else {
        Ok(())
    }
}
