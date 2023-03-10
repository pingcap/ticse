// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
    thread,
    time::Duration,
};

use cse_ctl::{pd_control::PdControl, restore_tenant::restore_keyspace};
use http::{header, Method, Response, StatusCode};
use hyper::Body;
use kvengine::dfs::S3Fs;
use pd_client::PdClient;
use security::SecurityConfig;
use tokio::runtime::Runtime;

use crate::{common::get_u64_param, error::Error};

type Result<T> = std::result::Result<T, Error>;

/// Backup and tenant restore API:
///
/// 1. backup:
///   GET  /backup?cluster_id=%date=%s
/// 2. restore tenant:
///   POST /restore-tenant?cluster_id=%d&name=%s&keyspace=%s
///   GET  /restore-tenant?cluster_id=%d&keyspace=%s

pub(crate) async fn handle_backup(
    manager: Arc<NativeBrManger>,
    req: hyper::Request<hyper::Body>,
) -> hyper::Result<hyper::Response<hyper::Body>> {
    let query = req.uri().query().unwrap_or("");
    let query_pairs: HashMap<_, _> = url::form_urlencoded::parse(query.as_bytes()).collect();
    let cluster_id = get_u64_param(&query_pairs, "cluster_id").unwrap_or_default();
    if cluster_id != manager.get_cluster_id().unwrap() {
        return Ok(make_response(
            StatusCode::BAD_REQUEST,
            "cluster id mismatch",
        ));
    }
    match *req.method() {
        Method::GET => {
            let prefix = query_pairs.get("date");
            if prefix.is_none() {
                return Ok(make_response(
                    StatusCode::BAD_REQUEST,
                    "Backup Date is none",
                ));
            }
            match manager.list_backups(prefix.unwrap().to_string()).await {
                Ok(backups) => {
                    let json = serde_json::to_string(&backups).unwrap();
                    Ok(Response::builder()
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(json.into())
                        .unwrap())
                }
                Err(e) => Ok(make_response(StatusCode::NOT_FOUND, e.to_string())),
            }
        }
        _ => Ok(make_response(StatusCode::BAD_REQUEST, "invalid method")),
    }
}

pub(crate) async fn handle_restore_tenant(
    manager: Arc<NativeBrManger>,
    req: hyper::Request<hyper::Body>,
) -> hyper::Result<hyper::Response<hyper::Body>> {
    let query = req.uri().query().unwrap_or("");
    let query_pairs: HashMap<_, _> = url::form_urlencoded::parse(query.as_bytes()).collect();
    let cluster_id = get_u64_param(&query_pairs, "cluster_id").unwrap_or_default();
    if cluster_id != manager.get_cluster_id().unwrap() {
        return Ok(make_response(
            StatusCode::BAD_REQUEST,
            "cluster id mismatch",
        ));
    }
    let keyspace = query_pairs.get("keyspace");
    if keyspace.is_none() {
        return Ok(make_response(
            StatusCode::BAD_REQUEST,
            "Keyspace name is none",
        ));
    }
    let keyspace = keyspace.unwrap().to_string();
    match *req.method() {
        Method::GET => {
            if let Some(status) = manager.restore_status(keyspace) {
                let json = serde_json::to_string(&status).unwrap();
                Ok(Response::builder()
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(json.into())
                    .unwrap())
            } else {
                Ok(make_response(StatusCode::NOT_FOUND, ""))
            }
        }
        Method::POST => {
            let backup_name = query_pairs.get("name");
            if backup_name.is_none() {
                return Ok(make_response(
                    StatusCode::BAD_REQUEST,
                    "Backup name is none",
                ));
            }
            let backup_name = backup_name.unwrap().to_string();
            match manager.restore_tenant(keyspace, backup_name) {
                Ok(()) => Ok(make_response(StatusCode::OK, "")),
                Err(e) => Ok(make_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    e.to_string(),
                )),
            }
        }
        _ => Ok(make_response(StatusCode::BAD_REQUEST, "invalid method")),
    }
}

fn make_response<T>(status_code: StatusCode, message: T) -> Response<Body>
where
    T: Into<Body>,
{
    Response::builder()
        .status(status_code)
        .body(message.into())
        .unwrap()
}

#[derive(Default, Debug, Serialize, Deserialize, Clone, PartialEq, PartialOrd)]
enum RestoreState {
    #[default]
    Init,
    Running,
    Finish,
    Error,
}

#[derive(Clone, Serialize, Deserialize, Debug)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct RestoreStatus {
    state: RestoreState,
    start: Duration,
}

pub(crate) struct RestoreContext {
    pub pd: pd_client::Config,
    pub security: SecurityConfig,
    pub pd_client: Arc<dyn PdClient>,
    pub working_path: Option<String>,
    pub s3fs: Arc<S3Fs>,
    pub runtime: Arc<Runtime>,
    pub restore_task: Arc<RwLock<HashMap<String, RestoreStatus>>>,
}

impl RestoreContext {
    // Return false if the state if falling back.
    fn change_restore_state(&self, keyspace_name: &String, state: RestoreState) -> bool {
        let mut states = self.restore_task.write().unwrap();
        match states.get_mut(keyspace_name) {
            Some(restore_status) => {
                if restore_status.state >= state {
                    return false;
                }
                restore_status.state = state;
            }
            None => {
                debug_assert_eq!(state, RestoreState::Init);
                states.insert(
                    keyspace_name.to_owned(),
                    RestoreStatus {
                        state: RestoreState::Init,
                        start: Duration::from_secs(0),
                    },
                );
            }
        }
        true
    }

    fn restore_tenant(&self, keyspace_name: String, backup_name: String) {
        let pd_control = PdControl::new(self.pd.clone(), self.security.clone());
        let keyspace_id = {
            let keyspace = self
                .runtime
                .block_on(pd_control.get_keyspace_by_name(&keyspace_name))
                .unwrap();
            assert_eq!(keyspace_name, keyspace.name);
            keyspace.id
        };
        self.change_restore_state(&keyspace_name, RestoreState::Running);
        match restore_keyspace(
            keyspace_id,
            &backup_name,
            self.working_path.as_deref(),
            self.s3fs.clone(),
            self.pd_client.clone(),
            &self.runtime,
        ) {
            Ok(()) => self.change_restore_state(&keyspace_name, RestoreState::Finish),
            Err(_) => self.change_restore_state(&keyspace_name, RestoreState::Error),
        };
    }
}

pub(crate) struct NativeBrManger {
    pub context: Arc<RestoreContext>,
    pub restore_task: Arc<RwLock<HashMap<String, RestoreStatus>>>,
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
        let restore_task = Arc::new(RwLock::new(HashMap::new()));
        Self {
            context: Arc::new(RestoreContext {
                pd,
                security,
                pd_client,
                s3fs,
                working_path,
                runtime,
                restore_task: restore_task.clone(),
            }),
            restore_task,
        }
    }

    pub(crate) fn start_incremental_backup(&self) -> Result<()> {
        backup_cluster()
        Ok(())
    }

    async fn list_backups(&self, date: String) -> Result<Vec<String>> {
        Ok(cse_ctl::backup::get_all_backup_files(&self.context.s3fs, date).await?)
    }

    fn get_cluster_id(&self) -> Result<u64> {
        Ok(self.context.pd_client.get_cluster_id()?)
    }

    fn restore_tenant(&self, keyspace_name: String, backup_name: String) -> Result<()> {
        if !self
            .context
            .change_restore_state(&keyspace_name, RestoreState::Init)
        {
            return Err(Error::RestoreError(
                "Restore task is already running".to_string(),
            ));
        }
        let context = self.context.clone();
        thread::spawn(move || context.restore_tenant(keyspace_name, backup_name));
        Ok(())
    }

    fn restore_status(&self, keyspace: String) -> Option<RestoreStatus> {
        self.restore_task.read().unwrap().get(&keyspace).cloned()
    }
}
