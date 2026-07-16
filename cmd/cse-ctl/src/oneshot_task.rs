// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    error::Error,
    fmt::{Display, Formatter},
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use clap::Args;
use cloud_worker::native_br::v1x::{TaskRunner, TaskState};
use http::{Method, StatusCode};
use hyper::{Body, Request};
use kvengine::dfs::new_dfs_from_config;
use pd_client::PdClient;
use tikv_util::{AsyncSafeRuntime, info, sys::SysQuota};

const DEFAULT_POLL_INTERVAL: Duration = Duration::from_secs(5);
const TASK_STATUS_PATH_PREFIX: &str = "/api/v1/x/task/";

#[derive(Args)]
pub struct OneshotTaskArgs {
    /// The path of the tikv-worker config file.
    #[clap(long, default_value = "")]
    pub config: PathBuf,

    /// URL-encoded query parameters for the task request.
    #[clap(long, default_value = "")]
    pub query: String,

    /// API v1x path used to create the task.
    #[clap(long)]
    pub path: String,

    /// HTTP method used to create the task, for example PUT.
    #[clap(long)]
    pub method: Method,
}

#[derive(Debug, Deserialize)]
struct TaskStatus {
    id: u64,
    #[serde(flatten)]
    state: TaskState,
}

#[derive(Debug)]
enum OneshotTaskError {
    BuildRequest(http::Error),
    HandleRequest(hyper::Error),
    Api { status: StatusCode, body: String },
    DecodeResponse(serde_json::Error),
    TaskFailed { task_id: u64, error: String },
}

impl Display for OneshotTaskError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BuildRequest(error) => write!(f, "failed to build request: {error}"),
            Self::HandleRequest(error) => write!(f, "failed to handle request: {error}"),
            Self::Api { status, body } => write!(f, "API returned {status}: {body}"),
            Self::DecodeResponse(error) => write!(f, "failed to decode task response: {error}"),
            Self::TaskFailed { task_id, error } => {
                write!(f, "task {task_id} failed: {error}")
            }
        }
    }
}

impl Error for OneshotTaskError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::BuildRequest(error) => Some(error),
            Self::HandleRequest(error) => Some(error),
            Self::DecodeResponse(error) => Some(error),
            Self::Api { .. } | Self::TaskFailed { .. } => None,
        }
    }
}

pub fn execute_oneshot_task(args: OneshotTaskArgs) {
    let mut config = load_worker_config(&args.config);
    config.dfs.override_from_env();
    config.security.override_from_env();

    let worker_threads =
        (SysQuota::cpu_cores_quota() * config.thread_pool_size_factor.clamp(1.0, 8.0)) as usize;
    let runtime = Arc::new(AsyncSafeRuntime::new(
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(worker_threads.max(1))
            .thread_name("cse-oneshot-task")
            .build()
            .expect("failed to create runtime"),
    ));
    let dfs = new_dfs_from_config(config.dfs.clone());
    let master_key = runtime.block_on(config.security.new_master_key());
    let pd_client: Arc<dyn PdClient> = Arc::new(native_br::common::create_pd_client(
        &config.security,
        &config.pd,
    ));
    let data_dir = PathBuf::from(&config.data_dir).join("native_br");
    fs::create_dir_all(&data_dir).unwrap_or_else(|error| {
        panic!(
            "failed to create Native BR data directory {}: {error}",
            data_dir.display()
        )
    });
    let runner = TaskRunner::new(
        Arc::clone(&runtime),
        pd_client,
        dfs,
        data_dir,
        master_key,
        config,
    );

    let path = append_query(&args.path, &args.query);
    let task = runtime
        .block_on(run_oneshot_task(
            &runner,
            &path,
            args.method,
            DEFAULT_POLL_INTERVAL,
        ))
        .unwrap_or_else(|error| panic!("oneshot task failed: {error}"));
    info!("oneshot task succeeded"; "task_id" => task.id, "state" => ?task.state);
}

fn load_worker_config(path: &Path) -> cloud_worker::Config {
    if path.as_os_str().is_empty() {
        return cloud_worker::Config::default();
    }

    let data = fs::read(path)
        .unwrap_or_else(|error| panic!("failed to read config file {}: {error}", path.display()));
    toml::from_slice(&data)
        .unwrap_or_else(|error| panic!("failed to parse config file {}: {error}", path.display()))
}

fn append_query(path: &str, query: &str) -> String {
    let mut path = format!("/{}", path.trim_start_matches('/'));
    let query = query.trim_start_matches('?');
    if query.is_empty() {
        return path;
    }

    path.push(if path.contains('?') { '&' } else { '?' });
    path.push_str(query);
    path
}

async fn run_oneshot_task(
    runner: &TaskRunner,
    task_path: &str,
    method: Method,
    poll_interval: Duration,
) -> Result<TaskStatus, OneshotTaskError> {
    let mut task = request_task(runner, task_path, method).await?;
    loop {
        info!("oneshot task status"; "task_id" => task.id, "state" => ?task.state);
        match &task.state {
            TaskState::Done { .. } => return Ok(task),
            TaskState::Error { error } => {
                return Err(OneshotTaskError::TaskFailed {
                    task_id: task.id,
                    error: error.clone(),
                });
            }
            TaskState::Pending | TaskState::Init | TaskState::Running { .. } => {}
        }

        tokio::time::sleep(poll_interval).await;
        task = request_task(
            runner,
            &format!("{TASK_STATUS_PATH_PREFIX}{}", task.id),
            Method::GET,
        )
        .await?;
    }
}

async fn request_task(
    runner: &TaskRunner,
    path: &str,
    method: Method,
) -> Result<TaskStatus, OneshotTaskError> {
    let request = Request::builder()
        .method(method)
        .uri(path)
        .body(Body::empty())
        .map_err(OneshotTaskError::BuildRequest)?;
    let response = runner
        .handle(request)
        .await
        .map_err(OneshotTaskError::HandleRequest)?;
    let status = response.status();
    let body = hyper::body::to_bytes(response.into_body())
        .await
        .map_err(OneshotTaskError::HandleRequest)?;
    if !status.is_success() {
        return Err(OneshotTaskError::Api {
            status,
            body: String::from_utf8_lossy(&body).into_owned(),
        });
    }
    decode_task_response(body)
}

fn decode_task_response(body: Bytes) -> Result<TaskStatus, OneshotTaskError> {
    serde_json::from_slice(&body).map_err(OneshotTaskError::DecodeResponse)
}

#[cfg(test)]
mod tests {
    use cloud_encryption::MasterKey;
    use kvengine::dfs::InMemFs;
    use pd_client::PdClient;
    use security::GetSecurityManager;

    use super::*;

    #[test]
    fn test_append_query() {
        assert_eq!(
            append_query("/api/v1/x/task/pack_backup/42", "?keyspace=ks1"),
            "/api/v1/x/task/pack_backup/42?keyspace=ks1"
        );
        assert_eq!(
            append_query("api/v1/x/task/42?first=1", "second=2"),
            "/api/v1/x/task/42?first=1&second=2"
        );
        assert_eq!(append_query("/api/v1/x/task/42", ""), "/api/v1/x/task/42");
    }

    #[test]
    fn test_run_oneshot_task_in_process_until_error() {
        let runtime = Arc::new(AsyncSafeRuntime::new(
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .worker_threads(1)
                .build()
                .unwrap(),
        ));
        let temp_dir = test_util::temp_dir(Some("oneshot_task"), true);
        let runner = TaskRunner::new(
            Arc::clone(&runtime),
            Arc::new(MockPdClient),
            Arc::new(InMemFs::new()),
            temp_dir.path().to_path_buf(),
            MasterKey::new(&[1; 32]),
            cloud_worker::Config::default(),
        );

        let error = runtime
            .block_on(run_oneshot_task(
                &runner,
                "/api/v1/x/task/copy_backup/42?exotic_backup=missing&copy_to=dest",
                Method::PUT,
                Duration::from_millis(1),
            ))
            .unwrap_err();

        assert!(matches!(
            error,
            OneshotTaskError::TaskFailed { task_id: 42, .. }
        ));
    }

    struct MockPdClient;

    impl PdClient for MockPdClient {}

    impl GetSecurityManager for MockPdClient {}
}
