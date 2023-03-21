// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
    thread,
    time::Instant,
};

use chrono::{DateTime, NaiveDateTime, Utc};
use http::{Method, StatusCode};
use kvengine::dfs::S3Fs;
use native_br::{backup, restore::RestoreConfig, restore_keyspace::restore_keyspace_with_cfg};
use pd_client::PdClient;
use security::SecurityConfig;
use serde::Deserialize;
use tikv_util::time::InstantExt;
use tokio::runtime::Runtime;

use crate::{
    common::{make_json_response, make_response},
    error::Error,
};

type Result<T> = std::result::Result<T, Error>;

const JSON_TIME_FORMAT: &str = "%Y-%m-%d %H:%M:%S%.3f"; // e.g. 2006-01-02 15:04:05.000

/// DATAFLOW_BACKUP_NAME_FORMAT is the backup name used for external dataflow
/// service.
const DATAFLOW_BACKUP_NAME_FORMAT: &str = "%Y-%m-%dt%H:%M:%S";

/// Backup and restore keyspace API:
///
/// 1. backup:
///   GET    /backups?cluster_id=%last_backup_time=%s
/// 2. restore keyspace:
///   PUT    /restore_keyspace?cluster_id=%d&name=%s&keyspace=%s
///   GET    /restore_keyspace?cluster_id=%d&keyspace=%s
///   DELETE /restore_keyspace?cluster_id=%d&keyspace=%s
/// 3. restore keyspace info:
///   POST /restore_keyspace_info
///     req: RestoreRequestInfo
///     resp: RestoreProgressResponse

pub(crate) async fn handle_backup(
    manager: Arc<NativeBrManger>,
    req: hyper::Request<hyper::Body>,
) -> hyper::Result<hyper::Response<hyper::Body>> {
    match req.method() {
        &Method::POST => {
            let data = hyper::body::to_bytes(req.into_body()).await?;
            let req = serde_json::from_slice::<ListBackupRequest>(&data);
            if let Err(err) = req {
                return Ok(make_response(StatusCode::BAD_REQUEST, format!("{:?}", err)));
            }
            let req = req.unwrap();

            let last_backup_time =
                NaiveDateTime::parse_from_str(&req.lastbackuptime, JSON_TIME_FORMAT);
            if let Err(err) = last_backup_time {
                return Ok(make_response(
                    StatusCode::BAD_REQUEST,
                    format!(
                        "last_backup_time({}) format error {:?}",
                        req.lastbackuptime, err
                    ),
                ));
            }
            let last_backup_time = DateTime::<Utc>::from_utc(last_backup_time.unwrap(), Utc);

            // TODO: paging
            match manager.list_backups(&last_backup_time).await {
                Ok(backups) => {
                    let items = backups
                        .into_iter()
                        .map(|backup_datetime| {
                            BackupItem::from_internal_backup_datetime(&backup_datetime)
                        })
                        .collect::<Vec<_>>();
                    let resp = ListBackupResponse {
                        items,
                        hasmore: false, // TODO: paging
                    };
                    Ok(make_json_response(&resp))
                }
                Err(e) => Ok(make_response(StatusCode::NOT_FOUND, e.to_string())),
            }
        }
        _ => Ok(make_response(StatusCode::BAD_REQUEST, "invalid method")),
    }
}

pub(crate) async fn handle_restore_keyspace(
    manager: Arc<NativeBrManger>,
    req: hyper::Request<hyper::Body>,
) -> hyper::Result<hyper::Response<hyper::Body>> {
    match (req.method(), req.uri().path()) {
        (&Method::POST, "/restore_keyspace/info") => {
            let data = hyper::body::to_bytes(req.into_body()).await?;
            let req = serde_json::from_slice::<RestoreRequestInfo>(&data);
            if let Err(err) = req {
                return Ok(make_response(StatusCode::BAD_REQUEST, format!("{:?}", err)));
            }
            let req = req.unwrap();

            let keyspace = req.token;
            if keyspace.is_empty() {
                return Ok(make_response(StatusCode::BAD_REQUEST, "Token is empty"));
            }

            if let Some(status) = manager.restore_status(req.id, keyspace) {
                let resp = RestoreProgressResponse::from_restore_status(req.id, status);
                Ok(make_json_response(&resp))
            } else {
                Ok(make_response(StatusCode::NOT_FOUND, ""))
            }
        }
        (&Method::POST, "/restore_keyspace/new") => {
            let data = hyper::body::to_bytes(req.into_body()).await?;
            let req = serde_json::from_slice::<RestoreRequest>(&data);
            if let Err(err) = req {
                return Ok(make_response(StatusCode::BAD_REQUEST, format!("{:?}", err)));
            }
            let req = req.unwrap();

            let keyspace = req.token;
            if keyspace.is_empty() {
                return Ok(make_response(StatusCode::BAD_REQUEST, "Token is empty"));
            }

            let backup_name = req.backup.get_internal_backup_name();
            if let Err(err) = backup_name {
                return Ok(make_response(
                    StatusCode::BAD_REQUEST,
                    format!("backup.name format error: {:?}", err),
                ));
            }

            // TODO: return status if exist
            match manager.restore_keyspace(req.id, keyspace, backup_name.unwrap()) {
                Ok(()) => {
                    let resp = RestoreProgressResponse {
                        status: RestoreState::Pending,
                        error: String::new(),
                        duration: 0,
                        id: req.id,
                    };
                    Ok(make_json_response(&resp))
                }
                Err(e) => Ok(make_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    e.to_string(),
                )),
            }
        }
        (&Method::POST, "/restore_keyspace/cleanup") => {
            let data = hyper::body::to_bytes(req.into_body()).await?;
            let req = serde_json::from_slice::<RestoreCleanupRequest>(&data);
            if let Err(err) = req {
                return Ok(make_response(StatusCode::BAD_REQUEST, format!("{:?}", err)));
            }
            let req = req.unwrap();

            let keyspace = req.token;
            if keyspace.is_empty() {
                return Ok(make_response(StatusCode::BAD_REQUEST, "Token is empty"));
            }

            if manager.delete_restore(req.id, keyspace).is_some() {
                Ok(make_response(StatusCode::OK, "Restore task is deleted"))
            } else {
                Ok(make_response(StatusCode::NOT_FOUND, ""))
            }
        }
        _ => Ok(make_response(StatusCode::BAD_REQUEST, "invalid method")),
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
    fn get_internal_backup_name(&self) -> Result<String> {
        let backup_datetime =
            NaiveDateTime::parse_from_str(&self.name, DATAFLOW_BACKUP_NAME_FORMAT)?;
        let backup_datetime = DateTime::<Utc>::from_utc(backup_datetime, Utc);
        Ok(backup::generate_backup_name(&backup_datetime))
    }

    fn from_internal_backup_datetime(backup_datetime: &DateTime<Utc>) -> Self {
        Self {
            id: backup_datetime.timestamp() as u64,
            name: backup_datetime
                .format(DATAFLOW_BACKUP_NAME_FORMAT)
                .to_string(),
            time: backup_datetime.format(JSON_TIME_FORMAT).to_string(),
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
struct RestoreRequestInfo {
    token: String,
    id: u64,
}

#[derive(Default, Serialize, Deserialize, Debug)]
#[serde(default)]
struct RestoreProgressResponse {
    status: RestoreState,
    error: String,
    duration: u64, // in seconds
    id: u64,
}

impl RestoreProgressResponse {
    fn from_restore_status(restore_id: u64, status: RestoreStatus) -> Self {
        Self {
            status: status.state,
            error: status.error,
            duration: status.start.saturating_elapsed().as_secs(),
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

#[derive(Default, Debug, Serialize, Deserialize, Clone, PartialEq, PartialOrd)]
enum RestoreState {
    #[default]
    Pending,
    Init,
    Running,
    Succeed,
    Error,
}

#[derive(Clone)]
pub(crate) struct RestoreStatus {
    state: RestoreState,
    error: String,
    start: Instant,
}

// #[derive(Clone, Serialize, Deserialize, Debug)]
// #[serde(rename_all = "kebab-case")]
// pub(crate) struct ReadableRestoreStatus {
//     state: RestoreState,
//     duration: Duration,
// }

pub(crate) struct BrContext {
    pub pd: pd_client::Config,
    pub security: SecurityConfig,
    pub pd_client: Arc<dyn PdClient>,
    pub working_path: Option<String>,
    pub s3fs: Arc<S3Fs>,
    pub runtime: Arc<Runtime>,
    pub restore_tasks: RwLock<HashMap<u64 /* restore_id */, RestoreStatus>>,
    pub keyspace_tasks: RwLock<HashMap<String /* keyspace */, u64 /* restore_id */>>,
}

impl BrContext {
    // Return false if the state if falling back.
    fn change_restore_state(
        &self,
        restore_id: u64,
        keyspace_name: &str,
        state: RestoreState,
        err: Option<Error>,
    ) -> Result<bool> {
        let err_msg = err.map(|err| format!("{:?}", err)).unwrap_or_default();
        let mut states = self.restore_tasks.write().unwrap();
        match states.get_mut(&restore_id) {
            Some(restore_status) => {
                if restore_status.state >= state {
                    return Ok(false);
                }
                restore_status.state = state;
                restore_status.error = err_msg;
            }
            None => {
                debug_assert_eq!(state, RestoreState::Init);
                let mut keyspace_tasks = self.keyspace_tasks.write().unwrap();
                if let Some(&restore_id) = keyspace_tasks.get(keyspace_name) {
                    return Err(Error::RestoreKeyspaceConflict(restore_id));
                }
                keyspace_tasks.insert(keyspace_name.to_owned(), restore_id);
                states.insert(
                    restore_id,
                    RestoreStatus {
                        state: RestoreState::Init,
                        error: err_msg,
                        start: Instant::now(),
                    },
                );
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
            Err(err) => self.change_restore_state(
                restore_id,
                &keyspace_name,
                RestoreState::Error,
                Some(err.into()),
            ),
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
    async fn list_backups(&self, last_backup_time: &DateTime<Utc>) -> Result<Vec<DateTime<Utc>>> {
        let backups = backup::get_all_incremental_backups(
            &self.context.s3fs,
            &last_backup_time.date(),
            Some(&last_backup_time.time()),
        )
        .await?
        .into_iter()
        .filter_map(|file_path| backup::parse_incremental_backup_file_full_path(&file_path))
        .collect::<Vec<_>>();
        Ok(backups)
    }

    // fn get_cluster_id(&self) -> Result<u64> {
    //     Ok(self.context.pd_client.get_cluster_id()?)
    // }

    fn restore_keyspace(
        &self,
        restore_id: u64,
        keyspace_name: String,
        backup_name: String,
    ) -> Result<()> {
        if !self.context.change_restore_state(
            restore_id,
            &keyspace_name,
            RestoreState::Init,
            None,
        )? {
            return Err(Error::RestoreError(
                "Restore task is already running".to_string(),
            ));
        }
        let context = self.context.clone();
        thread::spawn(move || context.restore_keyspace(restore_id, keyspace_name, backup_name));
        Ok(())
    }

    fn restore_status(&self, restore_id: u64, _keyspace_name: String) -> Option<RestoreStatus> {
        self.context
            .restore_tasks
            .read()
            .unwrap()
            .get(&restore_id)
            .cloned()
    }

    fn delete_restore(&self, restore_id: u64, _keyspace_name: String) -> Option<RestoreStatus> {
        self.context
            .restore_tasks
            .write()
            .unwrap()
            .remove(&restore_id)
    }
}
