// Copyright 2023 PingCAP, Inc.

use std::{
    collections::{HashMap, HashSet},
    default::Default,
    fmt::Debug,
    fs,
    ops::Deref,
    str::FromStr,
    sync::Arc,
    time::Duration,
};

use dashmap::{DashMap, mapref::entry::Entry};
use futures::StreamExt;
use http::{Method, Request, Uri};
use hyper::Body;
use k8s_openapi::{
    api::{
        apps::v1::{StatefulSet, StatefulSetPersistentVolumeClaimRetentionPolicy},
        core::v1::{
            EnvVar, PersistentVolumeClaim, Pod, Service, ServicePort, ServiceSpec, VolumeMount,
        },
    },
    apimachinery::pkg::{
        apis::meta::v1::{ObjectMeta, Time},
        util::intstr::IntOrString,
    },
    serde_json,
};
use kube::{
    Client as KubeClient, Resource,
    api::{
        Api, AttachParams, AttachedProcess, DeleteParams, ListParams, Patch, PatchParams,
        PostParams, Preconditions, ResourceExt,
    },
};
use load_data::{
    checkpoint::{CANCELLED_TASK_EXPIRE_SEC, FINISHED_TASK_EXPIRE_SEC, IDLE_TASK_EXPIRE_SEC},
    task::LoadTaskStates,
};
use security::SecurityManager;
use serde::de::DeserializeOwned;
use serde_json::json;
use tikv_util::{box_err, config::ReadableSize, error, info, time::Instant, warn};
use tokio::sync::RwLock;

use crate::{
    error::{Error, Result},
    metrics::WORKER_SCALER_QUERY_FAILURES_COUNTER_VEC,
};

const DEFAULT_LOAD_DATA_WORKER_MIN_STORAGE_GB: usize = 20;
const DEFAULT_LOAD_DATA_WORKER_NAME: &str = "load-data-worker";
const DEFAULT_LOAD_DATA_WORKER_PORT: u16 = 19500;
const DEFAULT_MAX_SIZE: ReadableSize = ReadableSize::gb(1024);
const DEFAULT_SPAWN_DATA_SIZE: ReadableSize = ReadableSize::gb(2);
const DEFAULT_SPAWN_RUNNING_TASKS: usize = 8;
const DEFAULT_WORKER_MAX_CORES: f64 = 4.0;
const DEFAULT_NAMESPACE: &str = "tidb-serverless";
const DEFAULT_TEMPLATE_STS_NAME: &str = "tikv-api";
const DEFAULT_WORKER_COUNT_LIMIT: usize = 1024;
const DEFAULT_WAIT_POD_READY_TIMEOUT: u64 = 60 * 5;
const DEFAULT_STALE_WORKER_RESOURCE_AGE_SEC: u64 = DEFAULT_WAIT_POD_READY_TIMEOUT * 2;
const DEFAULT_POD_WARM_UP_SECCONDS: i64 = 60 * 10;
const DEFAULT_SHARED_POOL_NAME: &str = "ldw-shared";
const DEFAULT_SHARED_MIN_REPLICAS: usize = 0;
const DEFAULT_SHARED_MAX_REPLICAS: usize = 64;
const DEFAULT_SHARED_SCALE_UP_TASKS_PER_POD: usize = 16;
const DEFAULT_SHARED_MAX_TASKS_PER_POD: usize = 24;
const DEFAULT_SHARED_IDLE_POD_EXPIRE_SEC: i64 = 60 * 10;

const APP_LABEL: &str = "app";
const K8S_LABEL_NAME: &str = "app.kubernetes.io/name";
const K8S_LABEL_SERVICE: &str = "app.kubernetes.io/service";
const K8S_LABEL_COMPONENT: &str = "app.kubernetes.io/component";
const K8S_NAMESPACE_PATH: &str = "/var/run/secrets/kubernetes.io/serviceaccount/namespace";
const K8S_NODE_SELECTOR_NODE_NAME_KEY: &str = "serverless.tidbcloud.com/node";

const LARGE_DATA_LOAD_DATA_WORKER_NODE_GROUP_NAME: &str = "dedicated";
const LARGE_DATA_LOAD_DATA_WORKER_NODE_GROUP_CPU_NUM: f64 = 48.0;

const NETWORK_PROTOCOL: &str = "TCP";

// The max retry time: 30 * 50 * 10 * 1 = 15000s
const CLEAN_UP_WORKER_TICK_INTERVAL: u64 = 30;
const WORKER_SCALER_QUERY_FAILURES_LIMIT: usize = 50;
const WORKER_SCALER_QUERY_RETRY_COUNT: usize = 10;
const WORKER_SCALER_QUERY_RETRY_INTERVAL: u64 = 1;
const SHARED_POOL_QUERY_FAILURES_UNHEALTHY: usize = 3;

pub const LOAD_DATA_WORKER_ENV: &str = "TIKV_LOAD_DATA_WORKER";
pub const LOAD_DATA_WORKER_WORKER_NUM_ENV: &str = "TIKV_LOAD_DATA_WORKER_WORKER_NUM_ENV";

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, Default)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct StsConfig {
    pub min_data_size_gb: usize,
    // The following fields are used to generate sts.
    pub request_cpu: f64,
    pub request_memory: f64,
    pub limit_cpu: f64,
    pub limit_memory: f64,
    pub storage_size_gb: usize,
    pub node_group: String,
    // `node_selector_key` and `node_selector_value` are used to select node accurately.
    pub node_selector_key: String,
    pub node_selector_value: String,
    // The following fields are used to configure the load-data-worker.
    pub worker_num: usize,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct WorkerScalerConfig {
    pub run: bool,
    pub namespace: String,
    pub template_sts_name: String,
    pub name: String,
    pub worker_port: u16,
    pub max_size: ReadableSize,
    pub spawn_data_size: ReadableSize,
    pub spawn_running_tasks: usize,
    pub worker_max_cores: f64,
    pub pod_warm_up_sec: i64,
    pub cancelled_task_expire_sec: i64,
    pub finished_task_expire_sec: i64,
    pub idle_task_expire_sec: i64,
    pub worker_min_storage_gb: usize,
    pub worker_count_limit: usize,
    pub sts_configs: Vec<StsConfig>,
    pub shared_sts_config: Option<StsConfig>,
    pub shared_pool_enabled: bool,
    pub shared_pool_name: String,
    pub shared_min_replicas: usize,
    pub shared_max_replicas: usize,
    pub shared_scale_up_tasks_per_pod: usize,
    pub shared_max_tasks_per_pod: usize,
    pub shared_idle_pod_expire_sec: i64,
}

impl Default for WorkerScalerConfig {
    fn default() -> Self {
        Self {
            run: false,
            namespace: DEFAULT_NAMESPACE.to_string(),
            template_sts_name: DEFAULT_TEMPLATE_STS_NAME.to_string(),
            name: DEFAULT_LOAD_DATA_WORKER_NAME.to_string(),
            worker_port: DEFAULT_LOAD_DATA_WORKER_PORT,
            max_size: DEFAULT_MAX_SIZE,
            spawn_data_size: DEFAULT_SPAWN_DATA_SIZE,
            spawn_running_tasks: DEFAULT_SPAWN_RUNNING_TASKS,
            worker_max_cores: DEFAULT_WORKER_MAX_CORES,
            pod_warm_up_sec: DEFAULT_POD_WARM_UP_SECCONDS,
            cancelled_task_expire_sec: CANCELLED_TASK_EXPIRE_SEC,
            finished_task_expire_sec: FINISHED_TASK_EXPIRE_SEC,
            idle_task_expire_sec: IDLE_TASK_EXPIRE_SEC,
            worker_min_storage_gb: DEFAULT_LOAD_DATA_WORKER_MIN_STORAGE_GB,
            sts_configs: vec![],
            shared_sts_config: None,
            worker_count_limit: DEFAULT_WORKER_COUNT_LIMIT,
            shared_pool_enabled: false,
            shared_pool_name: DEFAULT_SHARED_POOL_NAME.to_string(),
            shared_min_replicas: DEFAULT_SHARED_MIN_REPLICAS,
            shared_max_replicas: DEFAULT_SHARED_MAX_REPLICAS,
            shared_scale_up_tasks_per_pod: DEFAULT_SHARED_SCALE_UP_TASKS_PER_POD,
            shared_max_tasks_per_pod: DEFAULT_SHARED_MAX_TASKS_PER_POD,
            shared_idle_pod_expire_sec: DEFAULT_SHARED_IDLE_POD_EXPIRE_SEC,
        }
    }
}

impl WorkerScalerConfig {
    fn label_selector(&self) -> String {
        format!("{}={}", K8S_LABEL_NAME, self.name)
    }

    fn shared_label_selector(&self) -> String {
        format!("{}={}", K8S_LABEL_NAME, self.shared_pool_name)
    }

    fn normalize_shared_pool_config(&mut self) {
        if self.shared_pool_name.is_empty() {
            self.shared_pool_name = DEFAULT_SHARED_POOL_NAME.to_string();
        }
        if self.shared_max_replicas < self.shared_min_replicas {
            warn!(
                "shared pool max replicas {} is smaller than min replicas {}, fallback to min",
                self.shared_max_replicas, self.shared_min_replicas
            );
            self.shared_max_replicas = self.shared_min_replicas;
        }
        if self.shared_max_replicas == 0 {
            warn!("shared pool max replicas is 0, fallback to 1");
            self.shared_max_replicas = 1;
        }
        if self.shared_scale_up_tasks_per_pod == 0 {
            warn!("shared pool scale-up tasks per pod is 0, fallback to default");
            self.shared_scale_up_tasks_per_pod = DEFAULT_SHARED_SCALE_UP_TASKS_PER_POD;
        }
        if self.shared_max_tasks_per_pod == 0 {
            warn!("shared pool max tasks per pod is 0, fallback to default");
            self.shared_max_tasks_per_pod = DEFAULT_SHARED_MAX_TASKS_PER_POD;
        }
        if self.shared_scale_up_tasks_per_pod > self.shared_max_tasks_per_pod {
            warn!(
                "shared pool scale-up tasks per pod {} is greater than max tasks per pod {}, fallback to max",
                self.shared_scale_up_tasks_per_pod, self.shared_max_tasks_per_pod
            );
            self.shared_scale_up_tasks_per_pod = self.shared_max_tasks_per_pod;
        }
        if let Some(sts_config) = &self.shared_sts_config {
            if sts_config.request_cpu == 0.0
                || sts_config.limit_cpu == 0.0
                || sts_config.worker_num == 0
            {
                warn!(
                    "shared sts config is invalid (request_cpu={}, limit_cpu={}, worker_num={}), fallback to sts-configs profile",
                    sts_config.request_cpu, sts_config.limit_cpu, sts_config.worker_num
                );
                self.shared_sts_config = None;
            }
        }
    }

    fn merge_sts_configs(&mut self, mut sts_configs: HashMap<usize, StsConfig>) {
        for sts_config in self.sts_configs.drain(..) {
            // make sure stst_config is valid
            if sts_config.request_cpu == 0.0
                || sts_config.limit_cpu == 0.0
                || sts_config.worker_num == 0
            {
                continue;
            }
            sts_configs.insert(sts_config.min_data_size_gb, sts_config);
        }
        let mut sts_configs_list: Vec<_> = sts_configs.into_iter().map(|c| c.1).collect();
        sts_configs_list.sort_by(|a, b| a.min_data_size_gb.cmp(&b.min_data_size_gb));
        self.sts_configs = sts_configs_list;
        info!(
            "worker scaler config final sts configs: {:?}",
            self.sts_configs
        );
    }
}

fn shared_desired_replicas(config: &WorkerScalerConfig, total_running_tasks: usize) -> usize {
    let scale_up_tasks = config
        .shared_scale_up_tasks_per_pod
        .max(1)
        .min(config.shared_max_tasks_per_pod.max(1));
    let desired = if total_running_tasks == 0 {
        config.shared_min_replicas
    } else {
        total_running_tasks.div_ceil(scale_up_tasks)
    };
    desired
        .max(config.shared_min_replicas)
        .min(config.shared_max_replicas)
}

#[derive(Clone)]
pub(crate) struct WorkerScaler {
    core: Arc<WorkerScalerCore>,
}

impl Deref for WorkerScaler {
    type Target = WorkerScalerCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

pub(crate) struct WorkerScalerCore {
    sts_template: StatefulSet,
    sts_api: Api<StatefulSet>,
    svc_api: Api<Service>,
    pvc_api: Api<PersistentVolumeClaim>,
    pod_api: Api<Pod>,
    config: WorkerScalerConfig,
    cluster_id: u64,
    in_k8s: bool,
    http_client: security::HttpClient,
    pods_map: DashMap<String, Arc<RwLock<WorkerPod>>>,
    shared_pods: DashMap<String, Arc<RwLock<SharedWorkerPod>>>,
    shared_task_map: DashMap<String, String>,
    security_mgr: Arc<SecurityManager>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct WorkerOperationToken(u64);

#[derive(Clone, Debug, Default)]
enum WorkerOperation {
    #[default]
    Idle,
    Creating(WorkerOperationToken),
    Cleaning(WorkerOperationToken),
}

#[derive(Clone, Debug, Default)]
pub(crate) struct WorkerPod {
    name: String,
    operation: WorkerOperation,
    next_operation_token: u64,
    stale_cleanup_after: i64,
    started_at: i64,
    updated_at: i64,
    svc_name: String,
    cleanup: bool,
    cleanup_targets: Option<WorkerCleanupTargets>,
    finished: bool,
    stopped_at: i64,
    flushed_files: usize,
    created_files: usize,
    ingested_regions: usize,
    query_failures: usize,
}

impl WorkerPod {
    fn new(name: String) -> Self {
        Self {
            name,
            ..Default::default()
        }
    }

    fn init(&mut self, task_id: &str, pod: &Pod) {
        self.name = pod.name_any();
        if !is_worker_pod_ready(pod) {
            return;
        }
        let ready_at = pod
            .status
            .as_ref()
            .and_then(|status| status.conditions.as_ref())
            .and_then(|conditions| {
                conditions
                    .iter()
                    .find(|condition| condition.type_ == "Ready" && condition.status == "True")
            })
            .and_then(|condition| condition.last_transition_time.as_ref())
            .or_else(|| {
                pod.status
                    .as_ref()
                    .and_then(|status| status.start_time.as_ref())
            })
            .or(pod.metadata.creation_timestamp.as_ref())
            .map(|time| time.0.timestamp())
            .unwrap_or_else(|| chrono::Utc::now().timestamp());
        self.started_at = ready_at;
        self.updated_at = ready_at;
        self.svc_name = new_worker_svc_name(task_id);
    }

    fn next_operation_token(&mut self) -> WorkerOperationToken {
        self.next_operation_token = self.next_operation_token.wrapping_add(1);
        if self.next_operation_token == 0 {
            self.next_operation_token = 1;
        }
        WorkerOperationToken(self.next_operation_token)
    }

    fn mark_creation_started(&mut self) -> WorkerOperationToken {
        debug_assert!(matches!(self.operation, WorkerOperation::Idle));
        let token = self.next_operation_token();
        self.operation = WorkerOperation::Creating(token);
        self.stale_cleanup_after = 0;
        token
    }

    fn mark_creation_finished(&mut self, token: WorkerOperationToken) {
        if matches!(self.operation, WorkerOperation::Creating(current) if current == token) {
            self.operation = WorkerOperation::Idle;
        }
    }

    fn is_creating(&self) -> bool {
        matches!(self.operation, WorkerOperation::Creating(_))
    }

    fn is_creating_with(&self, token: WorkerOperationToken) -> bool {
        matches!(self.operation, WorkerOperation::Creating(current) if current == token)
    }

    fn is_cleaning(&self) -> bool {
        matches!(self.operation, WorkerOperation::Cleaning(_))
    }

    fn is_cleaning_with(&self, token: WorkerOperationToken) -> bool {
        matches!(self.operation, WorkerOperation::Cleaning(current) if current == token)
    }

    fn defer_stale_cleanup(&mut self) {
        self.stale_cleanup_after =
            chrono::Utc::now().timestamp() + DEFAULT_STALE_WORKER_RESOURCE_AGE_SEC as i64;
    }

    fn allows_stale_cleanup(&self, now_timestamp: i64) -> bool {
        self.stale_cleanup_after <= now_timestamp
    }

    fn try_mark_cleanup_started(&mut self) -> Option<WorkerOperationToken> {
        if !matches!(self.operation, WorkerOperation::Idle) {
            return None;
        }
        let token = self.next_operation_token();
        self.operation = WorkerOperation::Cleaning(token);
        Some(token)
    }

    fn mark_cleanup_finished(&mut self, token: WorkerOperationToken) {
        if matches!(self.operation, WorkerOperation::Cleaning(current) if current == token) {
            self.operation = WorkerOperation::Idle;
        }
    }

    fn update_task_states(
        &mut self,
        tasks: Option<Vec<LoadTaskStates>>,
        now_timestamp: i64,
        pod_warm_up_sec: i64,
        cancelled_task_expire_sec: i64,
        finished_task_expire_sec: i64,
        idle_task_expire_sec: i64,
    ) {
        if self.started_at == 0 || (now_timestamp - self.started_at < pod_warm_up_sec) {
            return;
        }

        if let Some(tasks) = tasks {
            if tasks.is_empty() {
                // the task is cleaned up by client and GCed by the load data worker.
                info!("task {} is GCed by the load data worker", self.name);
                self.cleanup = true;
            } else {
                let task = &tasks[0];
                if task.canceled && self.stopped_at == 0 {
                    // the task is cleaned up by client.
                    info!("task {} is cleaned up by the client", self.name);
                    self.stopped_at = now_timestamp;
                }

                self.finished = task.finished;
                if self.flushed_files != task.flushed_files
                    || self.created_files != task.created_files
                    || self.ingested_regions != task.ingested_regions
                {
                    self.flushed_files = task.flushed_files;
                    self.created_files = task.created_files;
                    self.ingested_regions = task.ingested_regions;
                    self.updated_at = now_timestamp;
                    info!("task {} progress updated", self.name;
                        "flushed_files" => self.flushed_files,
                        "created_files" => self.created_files,
                        "ingested_regions" => self.ingested_regions,
                        "updated_at" => self.updated_at,
                    );
                }
            }
            // reset query_failures
            self.query_failures = 0;
            WORKER_SCALER_QUERY_FAILURES_COUNTER_VEC
                .with_label_values(&[&self.name])
                .reset();
        } else {
            warn!("failed get pod {} task states", self.name);
            WORKER_SCALER_QUERY_FAILURES_COUNTER_VEC
                .with_label_values(&[&self.name])
                .inc();
            self.query_failures += 1;
            if self.query_failures > WORKER_SCALER_QUERY_FAILURES_LIMIT {
                self.cleanup = true;
            }
        }

        if self.stopped_at > 0 {
            let duration = now_timestamp - self.stopped_at;
            if (self.finished && duration > finished_task_expire_sec)
                || duration > cancelled_task_expire_sec
            {
                let log_msg = if self.finished {
                    "finished"
                } else {
                    "canceled"
                };
                info!("clean up {} task {}", log_msg, self.name);
                self.cleanup = true
            }
        } else {
            let updated_duration = now_timestamp - self.updated_at;
            if updated_duration > idle_task_expire_sec {
                warn!(
                    "pod {} is cleanuped up for no progress for {} seconds",
                    self.name, updated_duration
                );
                self.cleanup = true;
            }
        }
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct SharedWorkerPod {
    running_tasks: usize,
    idle_tasks: usize,
    task_ids: HashSet<String>,
    updated_at: i64,
    last_active_at: i64,
    query_failures: usize,
    is_running: bool,
}

impl SharedWorkerPod {
    fn update_tasks(&mut self, tasks: &[LoadTaskStates], now_timestamp: i64) -> Vec<String> {
        let mut new_task_ids = HashSet::with_capacity(tasks.len());
        let mut running_tasks = 0;
        let mut idle_tasks = 0;
        for task in tasks {
            new_task_ids.insert(task.task_id.clone());
            if task.finished || task.canceled {
                idle_tasks += 1;
            } else {
                running_tasks += 1;
            }
        }

        let removed_tasks: Vec<String> = self.task_ids.difference(&new_task_ids).cloned().collect();

        self.task_ids = new_task_ids;
        self.running_tasks = running_tasks;
        self.idle_tasks = idle_tasks;
        self.updated_at = now_timestamp;
        self.is_running = true;
        self.query_failures = 0;
        if running_tasks > 0 || self.last_active_at == 0 {
            self.last_active_at = now_timestamp;
        }

        removed_tasks
    }

    fn mark_assigned(&mut self, now_timestamp: i64) {
        self.last_active_at = now_timestamp;
        self.updated_at = now_timestamp;
    }

    fn is_healthy(&self) -> bool {
        self.query_failures < SHARED_POOL_QUERY_FAILURES_UNHEALTHY
    }

    fn mark_not_running(&mut self, now_timestamp: i64) {
        self.is_running = false;
        self.running_tasks = 0;
        self.idle_tasks = 0;
        self.updated_at = now_timestamp;
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct WorkerResourceTarget {
    name: String,
    uid: String,
    resource_version: String,
}

impl WorkerResourceTarget {
    fn from_metadata(metadata: &ObjectMeta) -> Option<Self> {
        Some(Self {
            name: metadata.name.clone()?,
            uid: metadata.uid.clone()?,
            resource_version: metadata.resource_version.clone()?,
        })
    }

    fn from_identity(identity: &WorkerResourceIdentity) -> Self {
        Self {
            name: identity.name.clone(),
            uid: identity.uid.clone(),
            resource_version: identity.resource_version.clone(),
        }
    }

    fn identity(&self) -> WorkerResourceIdentity {
        WorkerResourceIdentity {
            name: self.name.clone(),
            uid: self.uid.clone(),
            resource_version: self.resource_version.clone(),
        }
    }
}

#[derive(Clone, Debug, Default)]
struct WorkerCleanupTargets {
    sts: Option<WorkerResourceTarget>,
    svc: Option<WorkerResourceTarget>,
    pvcs: Vec<WorkerResourceTarget>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct WorkerResourceIdentity {
    name: String,
    uid: String,
    resource_version: String,
}

impl WorkerResourceIdentity {
    fn from_metadata(metadata: &ObjectMeta) -> Option<Self> {
        Some(Self {
            name: metadata.name.clone()?,
            uid: metadata.uid.clone()?,
            resource_version: metadata.resource_version.clone()?,
        })
    }

    fn delete_params(&self) -> DeleteParams {
        DeleteParams {
            preconditions: Some(Preconditions {
                resource_version: Some(self.resource_version.clone()),
                uid: Some(self.uid.clone()),
            }),
            ..Default::default()
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum WorkerResourceState {
    Missing,
    Retain,
    Stale(WorkerResourceIdentity),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WorkerResourceCleanupResult {
    Complete,
    Retry,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WorkerResourceLookup {
    Present,
    Missing,
    Uncertain,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum WorkerResourceTargetLookup {
    Current(WorkerResourceIdentity),
    Replaced,
    Missing,
    Uncertain,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WorkerResourceVersionPolicy {
    Latest,
    Captured,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WorkerCreationCleanupMode {
    RemovePlaceholder,
    RetainResources,
    CheckStaleResources,
}

#[derive(Debug)]
struct WorkerCreationPreflightError {
    error: Error,
    cleanup_mode: WorkerCreationCleanupMode,
}

impl WorkerCreationPreflightError {
    fn stale_resources(message: String) -> Self {
        Self {
            error: Error::CheckError(message),
            cleanup_mode: WorkerCreationCleanupMode::CheckStaleResources,
        }
    }

    fn uncertain(error: Error) -> Self {
        Self {
            error,
            cleanup_mode: WorkerCreationCleanupMode::RetainResources,
        }
    }
}

#[derive(Debug)]
enum WaitWorkerPodReadyError {
    Timeout { pod_name: String, timeout: Duration },
    K8s(kube::Error),
}

impl WaitWorkerPodReadyError {
    fn cleanup_mode(&self) -> WorkerCreationCleanupMode {
        match self {
            Self::Timeout { .. } => WorkerCreationCleanupMode::CheckStaleResources,
            Self::K8s(_) => WorkerCreationCleanupMode::RetainResources,
        }
    }

    fn message(&self) -> String {
        match self {
            Self::Timeout { pod_name, timeout } => format!(
                "wait worker {} ready timeout after {}s",
                pod_name,
                timeout.as_secs()
            ),
            Self::K8s(err) => err.to_string(),
        }
    }
}

impl WorkerScaler {
    pub(crate) async fn new(
        cfg: &WorkerScalerConfig,
        cluster_id: u64,
        security_mgr: Arc<SecurityManager>,
    ) -> kube::Result<Self> {
        let kube_client = KubeClient::try_default().await?;
        let pvc_api: Api<PersistentVolumeClaim> =
            Api::namespaced(kube_client.clone(), &cfg.namespace);
        let sts_api: Api<StatefulSet> = Api::namespaced(kube_client.clone(), &cfg.namespace);
        let svc_api: Api<Service> = Api::namespaced(kube_client.clone(), &cfg.namespace);
        let pod_api: Api<Pod> = Api::namespaced(kube_client.clone(), &cfg.namespace);
        let sts_template = sts_api.get(&cfg.template_sts_name).await?;
        let in_k8s = fs::read(K8S_NAMESPACE_PATH).is_ok();
        let mut config = cfg.clone();
        config.merge_sts_configs(gen_default_sts_configs());
        config.normalize_shared_pool_config();
        let worker_scaler = Self {
            core: Arc::new(WorkerScalerCore {
                sts_template,
                svc_api,
                sts_api,
                pvc_api,
                pod_api,
                pods_map: dashmap::DashMap::default(),
                shared_pods: dashmap::DashMap::default(),
                shared_task_map: dashmap::DashMap::default(),
                config,
                cluster_id,
                in_k8s,
                http_client: security_mgr.http_client(hyper::Client::builder()).unwrap(),
                security_mgr,
            }),
        };
        worker_scaler.init().await?;
        worker_scaler.init_shared_pool().await?;
        Ok(worker_scaler)
    }

    pub(crate) async fn run(&self) {
        info!("worker scaler started");
        let interval = Duration::from_secs(CLEAN_UP_WORKER_TICK_INTERVAL);
        let mut timer = tokio::time::interval(interval);
        let pvc_ticks = 10;
        let mut tick_cnt = 0;
        loop {
            timer.tick().await;
            self.clean_up_finished_workers().await;
            if self.config.shared_pool_enabled {
                if let Err(err) = self.refresh_shared_pods().await {
                    warn!("refresh shared pool pods failed: {}", err);
                }
                if let Err(err) = self.scale_shared_pool().await {
                    warn!("scale shared pool failed: {}", err);
                }
            }
            tick_cnt += 1;
            if tick_cnt % pvc_ticks == 0 {
                self.clean_up_orphan_pvcs().await;
            }
        }
    }

    async fn init(&self) -> kube::Result<()> {
        let list_params = ListParams::default()
            .labels(&self.config.label_selector())
            .timeout(15);
        // TODO: the number of pods may not be consistent with the number of sts.
        let mut pods = self.pod_api.list(&list_params).await?;
        for pod in pods.items.drain(..) {
            let name = pod.name_any();
            let task_id = parse_task_id_by_pod_name(name.as_str());
            assert!(!task_id.is_empty());
            info!("load pod {}", name);
            let worker_pod = WorkerPod::new(name);
            self.pods_map
                .insert(task_id, Arc::new(RwLock::new(worker_pod)));
        }
        Ok(())
    }

    async fn init_shared_pool(&self) -> kube::Result<()> {
        if !self.config.shared_pool_enabled {
            return Ok(());
        }
        self.ensure_shared_pool_resources().await?;
        if let Err(err) = self.refresh_shared_pods().await {
            warn!("failed to refresh shared pool pods on init: {}", err);
        }
        Ok(())
    }

    async fn ensure_shared_pool_resources(&self) -> kube::Result<()> {
        if !self.config.shared_pool_enabled {
            return Ok(());
        }
        let shared_name = self.config.shared_pool_name.clone();
        match self.sts_api.get(&shared_name).await {
            Ok(sts) => {
                let replicas = sts
                    .spec
                    .as_ref()
                    .and_then(|spec| spec.replicas)
                    .unwrap_or(0) as usize;
                if replicas < self.config.shared_min_replicas {
                    self.update_shared_replicas(
                        shared_name.clone(),
                        self.config.shared_min_replicas,
                    )
                    .await?;
                }
            }
            Err(kube::Error::Api(e)) if e.code == 404 => {
                let sts_config = get_shared_sts_config(&self.config);
                self.create_shared_sts(shared_name.clone(), sts_config)
                    .await?;
                info!("created shared sts {}", shared_name);
            }
            Err(err) => return Err(err),
        }

        match self.svc_api.get(&shared_name).await {
            Ok(_) => {}
            Err(kube::Error::Api(e)) if e.code == 404 => {
                self.create_shared_svc(shared_name.clone(), self.config.worker_port as i32)
                    .await?;
                info!("created shared svc {}", shared_name);
            }
            Err(err) => return Err(err),
        }
        Ok(())
    }

    async fn clean_up_finished_workers(&self) {
        let task_ids: Vec<String> = self.pods_map.iter().map(|x| x.key().clone()).collect();
        for task_id in task_ids {
            self.maybe_clean_up(&task_id).await;
        }
    }

    async fn clean_up_orphan_pvcs(&self) {
        let list_params = ListParams::default()
            .labels(&self.config.label_selector())
            .timeout(15);
        let pvcs = match self.pvc_api.list(&list_params).await {
            Ok(pvcs) => pvcs,
            Err(err) => {
                error!("list pvc err {:?}", err);
                return;
            }
        };
        let now = chrono::Utc::now();
        let min_age = Duration::from_secs(DEFAULT_STALE_WORKER_RESOURCE_AGE_SEC);
        for pvc in pvcs.items {
            let name = pvc.name_any();
            let task_id = parse_task_id_by_pvc_name(&name);
            let Some(pod_name) = parse_worker_pod_name_by_pvc_name(&name) else {
                warn!("skip pvc {} with unexpected worker name", name);
                continue;
            };
            if !is_resource_older_than(pvc.metadata.creation_timestamp.as_ref(), now, min_age) {
                continue;
            }
            let Some(identity) = WorkerResourceIdentity::from_metadata(&pvc.metadata) else {
                warn!("skip deleting orphan pvc {} with incomplete metadata", name);
                continue;
            };

            let (worker_pod, cleanup_token) = match self.pods_map.entry(task_id.clone()) {
                Entry::Occupied(_) => continue,
                Entry::Vacant(entry) => {
                    let mut worker_pod = WorkerPod::new(pod_name.clone());
                    let cleanup_token = worker_pod
                        .try_mark_cleanup_started()
                        .expect("new worker pod must be idle");
                    (
                        entry.insert(Arc::new(RwLock::new(worker_pod))).clone(),
                        cleanup_token,
                    )
                }
            };

            if self
                .worker_resources_absent_for_orphan_pvc_cleanup(&task_id, &pod_name)
                .await
                && self.is_current_worker(&task_id, &worker_pod)
                && delete_resource_with_preconditions(&self.pvc_api, "pvc", &identity).await
            {
                info!("deleted orphan worker pvc {}", name);
            }

            let cleanup_requested = {
                let mut worker_pod = worker_pod.write().await;
                if !worker_pod.is_cleaning_with(cleanup_token) {
                    continue;
                }
                if worker_pod.cleanup {
                    worker_pod.mark_cleanup_finished(cleanup_token);
                    true
                } else {
                    false
                }
            };
            if cleanup_requested {
                self.clean_up_task(&task_id).await;
            } else {
                self.remove_current_worker(&task_id, &worker_pod);
            }
        }
    }

    async fn worker_resources_absent_for_orphan_pvc_cleanup(
        &self,
        task_id: &str,
        pod_name: &str,
    ) -> bool {
        let sts_name = new_worker_sts_name(task_id);
        match self.sts_api.get(&sts_name).await {
            Err(kube::Error::Api(err)) if err.code == 404 => {}
            Ok(_) => return false,
            Err(err) => {
                warn!(
                    "check sts {} before orphan pvc cleanup err {:?}",
                    sts_name, err
                );
                return false;
            }
        }

        match self.pod_api.get(pod_name).await {
            Err(kube::Error::Api(err)) if err.code == 404 => true,
            Ok(_) => false,
            Err(err) => {
                warn!(
                    "check pod {} before orphan pvc cleanup err {:?}",
                    pod_name, err
                );
                false
            }
        }
    }

    async fn refresh_shared_pods(&self) -> kube::Result<()> {
        if !self.config.shared_pool_enabled {
            return Ok(());
        }
        let list_params = ListParams::default()
            .labels(&self.config.shared_label_selector())
            .timeout(15);
        let mut pods = self.pod_api.list(&list_params).await?;
        let now_timestamp = chrono::Utc::now().timestamp();
        let mut seen_pods = HashSet::new();

        for pod in pods.items.drain(..) {
            let pod_name = pod.name_any();
            seen_pods.insert(pod_name.clone());
            let entry = self
                .shared_pods
                .entry(pod_name.clone())
                .or_insert_with(|| Arc::new(RwLock::new(SharedWorkerPod::default())))
                .clone();

            let is_running = pod
                .status
                .as_ref()
                .and_then(|status| status.phase.as_deref())
                == Some("Running");
            if !is_running {
                let mut shared_pod = entry.write().await;
                shared_pod.mark_not_running(now_timestamp);
                continue;
            }

            let worker_addr = match self.get_shared_worker_addr(&pod_name) {
                Some(addr) => addr,
                None => {
                    warn!("shared pod {} missing address", pod_name);
                    continue;
                }
            };
            let tasks = self
                .get_pod_task_states_with_retry(&pod_name, &worker_addr)
                .await;
            if let Some(tasks) = tasks {
                let removed_tasks = {
                    let mut shared_pod = entry.write().await;
                    shared_pod.update_tasks(&tasks, now_timestamp)
                };
                for task in tasks {
                    self.shared_task_map
                        .insert(task.task_id.clone(), pod_name.clone());
                }
                for task_id in removed_tasks {
                    self.shared_task_map.remove(&task_id);
                }
                WORKER_SCALER_QUERY_FAILURES_COUNTER_VEC
                    .with_label_values(&[&pod_name])
                    .reset();
            } else {
                let mut shared_pod = entry.write().await;
                shared_pod.query_failures += 1;
                WORKER_SCALER_QUERY_FAILURES_COUNTER_VEC
                    .with_label_values(&[&pod_name])
                    .inc();
            }
        }

        let existing_pods: Vec<String> = self.shared_pods.iter().map(|x| x.key().clone()).collect();
        for pod_name in existing_pods {
            if seen_pods.contains(&pod_name) {
                continue;
            }
            if let Some((_, pod_state)) = self.shared_pods.remove(&pod_name) {
                let task_ids = pod_state.read().await.task_ids.clone();
                for task_id in task_ids {
                    self.shared_task_map.remove(&task_id);
                }
            }
        }

        Ok(())
    }

    async fn scale_shared_pool(&self) -> kube::Result<()> {
        if !self.config.shared_pool_enabled {
            return Ok(());
        }
        let shared_name = self.config.shared_pool_name.clone();
        let sts = match self.sts_api.get(&shared_name).await {
            Ok(sts) => sts,
            Err(kube::Error::Api(e)) if e.code == 404 => {
                return Ok(());
            }
            Err(err) => return Err(err),
        };
        let current_replicas = sts
            .spec
            .as_ref()
            .and_then(|spec| spec.replicas)
            .unwrap_or(0)
            .max(0) as usize;

        let mut total_running_tasks = 0;
        let pod_states: Vec<(String, Arc<RwLock<SharedWorkerPod>>)> = self
            .shared_pods
            .iter()
            .map(|entry| (entry.key().clone(), entry.value().clone()))
            .collect();
        for (_pod_name, pod_state) in pod_states.iter() {
            let shared_pod = pod_state.read().await;
            if shared_pod.is_running {
                total_running_tasks += shared_pod.running_tasks;
            }
        }

        let desired = self.shared_desired_replicas(total_running_tasks);
        if desired > current_replicas {
            let target = desired.min(self.config.shared_max_replicas);
            self.update_shared_replicas(shared_name, target).await?;
            return Ok(());
        }

        if desired >= current_replicas || current_replicas == 0 {
            return Ok(());
        }

        let now_timestamp = chrono::Utc::now().timestamp();
        let last_ordinal = current_replicas - 1;
        if last_ordinal < desired {
            return Ok(());
        }
        let last_pod_name = format!("{}-{}", self.config.shared_pool_name, last_ordinal);
        let Some(pod_state) = self.shared_pods.get(&last_pod_name) else {
            info!(
                "skip scaling down shared pool because last pod state is missing";
                "pod_name" => last_pod_name,
            );
            return Ok(());
        };
        let shared_pod = pod_state.value().clone();
        drop(pod_state);
        let shared_pod = shared_pod.read().await;
        if !Self::can_scale_down_shared_pod(
            &shared_pod,
            now_timestamp,
            self.config.shared_idle_pod_expire_sec,
        ) {
            return Ok(());
        }

        let mut target = current_replicas.saturating_sub(1);
        if target < self.config.shared_min_replicas {
            target = self.config.shared_min_replicas;
        }
        if target < current_replicas {
            self.update_shared_replicas(shared_name, target).await?;
        }
        Ok(())
    }

    fn can_scale_down_shared_pod(
        shared_pod: &SharedWorkerPod,
        now_timestamp: i64,
        idle_expire_sec: i64,
    ) -> bool {
        if shared_pod.running_tasks > 0 || shared_pod.idle_tasks > 0 {
            return false;
        }
        if !shared_pod.is_running {
            return false;
        }
        if !shared_pod.is_healthy() {
            return false;
        }
        let idle_duration = now_timestamp.saturating_sub(shared_pod.last_active_at);
        idle_duration >= idle_expire_sec
    }

    pub(crate) async fn create_worker(&self, task_id: &str, data_size_gb: usize) -> Result<()> {
        if !self.pods_map.contains_key(task_id)
            && self.pods_map.len() >= self.config.worker_count_limit
        {
            return Err(Error::CheckError(format!(
                "worker count limit {} reached",
                self.config.worker_count_limit
            )));
        }

        let (worker_pod, creation_token) = match self.pods_map.entry(task_id.to_string()) {
            Entry::Occupied(entry) => (entry.get().clone(), None),
            Entry::Vacant(e) => {
                let mut worker_pod = WorkerPod::new(new_worker_pod_name(task_id));
                let creation_token = worker_pod.mark_creation_started();
                (
                    e.insert(Arc::new(RwLock::new(worker_pod))).clone(),
                    Some(creation_token),
                )
            }
        };
        let creation_token = if let Some(creation_token) = creation_token {
            creation_token
        } else {
            let mut worker_pod = worker_pod.write().await;
            if worker_pod.cleanup {
                return Err(Error::CheckError(format!(
                    "worker {} is being cleaned up",
                    task_id
                )));
            }
            if worker_pod.is_creating() {
                return Err(Error::CheckError(format!(
                    "worker creation for {} is already in progress",
                    task_id
                )));
            }
            if worker_pod.is_cleaning() {
                return Err(Error::CheckError(format!(
                    "worker {} is being reconciled",
                    task_id
                )));
            }
            worker_pod.mark_creation_started()
        };

        let sts_config = get_sts_config(data_size_gb, &self.config);
        let sts_name = new_worker_sts_name(task_id);
        let svc_name = new_worker_svc_name(task_id);
        if let Err(err) = self
            .ensure_worker_resources_allow_sts_creation(task_id)
            .await
        {
            self.clean_up_failed_worker_creation(
                task_id,
                &worker_pod,
                creation_token,
                err.cleanup_mode,
            )
            .await;
            return Err(err.error);
        }
        match self.create_sts(task_id, sts_name.clone(), sts_config).await {
            Ok(()) => {
                info!("created sts {}", sts_name);
            }
            Err(kube::Error::Api(e)) if e.code == 409 => {
                info!("sts {} has created", sts_name);
            }
            Err(e) => {
                let cleanup_mode = create_error_cleanup_mode(&e);
                let err_msg = e.to_string();
                error!("failed to create sts {}, error {}", sts_name, err_msg);
                match lookup_worker_resource(&self.sts_api, "sts", &sts_name).await {
                    WorkerResourceLookup::Present => {
                        warn!(
                            "sts {} exists after create returned error, continue recovery",
                            sts_name
                        );
                    }
                    WorkerResourceLookup::Missing => {
                        self.clean_up_failed_worker_creation(
                            task_id,
                            &worker_pod,
                            creation_token,
                            cleanup_mode,
                        )
                        .await;
                        return Err(Error::K8sError(err_msg));
                    }
                    WorkerResourceLookup::Uncertain => {
                        self.clean_up_failed_worker_creation(
                            task_id,
                            &worker_pod,
                            creation_token,
                            WorkerCreationCleanupMode::RetainResources,
                        )
                        .await;
                        return Err(Error::K8sError(err_msg));
                    }
                }
            }
        }
        let sts_uid = match self.worker_sts_uid(task_id).await {
            Ok(Some(uid)) => uid,
            Ok(None) => {
                let err_msg = format!("worker sts {} is missing or being deleted", sts_name);
                self.clean_up_failed_worker_creation(
                    task_id,
                    &worker_pod,
                    creation_token,
                    WorkerCreationCleanupMode::RetainResources,
                )
                .await;
                return Err(Error::CheckError(err_msg));
            }
            Err(err) => {
                let err_msg = format!("get worker sts {} identity failed: {}", sts_name, err);
                self.clean_up_failed_worker_creation(
                    task_id,
                    &worker_pod,
                    creation_token,
                    WorkerCreationCleanupMode::RetainResources,
                )
                .await;
                return Err(Error::K8sError(err_msg));
            }
        };

        match self
            .create_svc(
                svc_name.clone(),
                sts_name.clone(),
                self.config.worker_port as i32,
            )
            .await
        {
            Ok(()) => {
                info!("created svc {}", svc_name);
            }
            Err(kube::Error::Api(e)) if e.code == 409 => {
                info!("svc {} has created", svc_name);
            }
            Err(e) => {
                let err_msg = e.to_string();
                error!("failed to create svc {}, error {}", svc_name, err_msg);
                match lookup_worker_resource(&self.svc_api, "svc", &svc_name).await {
                    WorkerResourceLookup::Present => {
                        warn!(
                            "svc {} exists after create returned error, continue recovery",
                            svc_name
                        );
                    }
                    WorkerResourceLookup::Missing | WorkerResourceLookup::Uncertain => {
                        self.clean_up_failed_worker_creation(
                            task_id,
                            &worker_pod,
                            creation_token,
                            WorkerCreationCleanupMode::RetainResources,
                        )
                        .await;
                        return Err(Error::K8sError(err_msg));
                    }
                }
            }
        }
        info!("created sts {:?} with svc {:?}", sts_name, svc_name);

        match self
            .wait_worker_pod_ready(
                task_id,
                &sts_uid,
                Duration::from_secs(DEFAULT_WAIT_POD_READY_TIMEOUT),
            )
            .await
        {
            Ok(pod) => {
                if !self.is_current_worker(task_id, &worker_pod) {
                    return Err(Error::CheckError(format!(
                        "worker creation for {} was canceled",
                        task_id
                    )));
                }
                let mut worker_pod = worker_pod.write().await;
                if worker_pod.cleanup {
                    worker_pod.mark_creation_finished(creation_token);
                    drop(worker_pod);
                    self.clean_up_task(task_id).await;
                    return Err(Error::CheckError(format!(
                        "worker {} is being cleaned up",
                        task_id
                    )));
                }
                if worker_pod.svc_name.is_empty() {
                    worker_pod.init(task_id, &pod);
                }
                worker_pod.mark_creation_finished(creation_token);
                if worker_pod.svc_name.is_empty() {
                    return Err(Error::CheckError(format!(
                        "worker {} ready state is incomplete",
                        task_id
                    )));
                }
                Ok(())
            }
            Err(err) => {
                let cleanup_mode = err.cleanup_mode();
                let err_msg = err.message();
                error!("{} wait worker pod ready error {}", task_id, err_msg);
                self.clean_up_failed_worker_creation(
                    task_id,
                    &worker_pod,
                    creation_token,
                    cleanup_mode,
                )
                .await;
                Err(Error::CheckError(err_msg))
            }
        }
    }

    async fn clean_up_failed_worker_creation(
        &self,
        task_id: &str,
        worker_pod: &Arc<RwLock<WorkerPod>>,
        creation_token: WorkerOperationToken,
        cleanup_mode: WorkerCreationCleanupMode,
    ) {
        let cleanup_requested = {
            let mut worker_pod = worker_pod.write().await;
            if worker_pod.cleanup {
                if cleanup_mode != WorkerCreationCleanupMode::RemovePlaceholder {
                    worker_pod.defer_stale_cleanup();
                }
                worker_pod.mark_creation_finished(creation_token);
                true
            } else {
                false
            }
        };
        if cleanup_requested {
            self.clean_up_task(task_id).await;
            return;
        }
        let remove_placeholder = match cleanup_mode {
            WorkerCreationCleanupMode::RemovePlaceholder => true,
            WorkerCreationCleanupMode::RetainResources => false,
            WorkerCreationCleanupMode::CheckStaleResources => {
                self.maybe_clean_up_stale_worker_resources(
                    task_id,
                    Duration::from_secs(DEFAULT_STALE_WORKER_RESOURCE_AGE_SEC),
                )
                .await
                    == WorkerResourceCleanupResult::Complete
            }
        };
        let cleanup_requested = {
            let mut worker_pod_state = worker_pod.write().await;
            if worker_pod_state.cleanup {
                worker_pod_state.mark_creation_finished(creation_token);
                true
            } else if remove_placeholder {
                self.remove_current_worker(task_id, worker_pod);
                return;
            } else {
                if cleanup_mode == WorkerCreationCleanupMode::RetainResources {
                    worker_pod_state.defer_stale_cleanup();
                }
                worker_pod_state.mark_creation_finished(creation_token);
                false
            }
        };
        if cleanup_requested {
            self.clean_up_task(task_id).await;
        }
    }

    fn is_current_worker(&self, task_id: &str, worker_pod: &Arc<RwLock<WorkerPod>>) -> bool {
        self.pods_map
            .get(task_id)
            .is_some_and(|current| Arc::ptr_eq(current.value(), worker_pod))
    }

    fn remove_current_worker(&self, task_id: &str, worker_pod: &Arc<RwLock<WorkerPod>>) {
        self.pods_map
            .remove_if(task_id, |_, current| Arc::ptr_eq(current, worker_pod));
    }

    async fn ensure_worker_resources_allow_sts_creation(
        &self,
        task_id: &str,
    ) -> std::result::Result<(), WorkerCreationPreflightError> {
        let sts_name = new_worker_sts_name(task_id);
        match self.sts_api.get(&sts_name).await {
            Ok(sts) => {
                if sts.metadata.deletion_timestamp.is_none() {
                    return Ok(());
                }
                return Err(WorkerCreationPreflightError::stale_resources(format!(
                    "worker sts {} is being deleted",
                    sts_name
                )));
            }
            Err(kube::Error::Api(err)) if err.code == 404 => {}
            Err(err) => {
                return Err(WorkerCreationPreflightError::uncertain(Error::K8sError(
                    format!("check existing sts {} failed: {}", sts_name, err),
                )));
            }
        }

        let pod_name = new_worker_pod_name(task_id);
        match self.pod_api.get(&pod_name).await {
            Ok(_) => {
                return Err(WorkerCreationPreflightError::stale_resources(format!(
                    "worker pod {} still exists while sts is missing",
                    pod_name
                )));
            }
            Err(kube::Error::Api(err)) if err.code == 404 => {}
            Err(err) => {
                return Err(WorkerCreationPreflightError::uncertain(Error::K8sError(
                    format!("check existing pod {} failed: {}", pod_name, err),
                )));
            }
        }

        let svc_name = new_worker_svc_name(task_id);
        match self.svc_api.get(&svc_name).await {
            Ok(_) => {
                return Err(WorkerCreationPreflightError::stale_resources(format!(
                    "worker service {} still exists while sts is missing",
                    svc_name
                )));
            }
            Err(kube::Error::Api(err)) if err.code == 404 => {}
            Err(err) => {
                return Err(WorkerCreationPreflightError::uncertain(Error::K8sError(
                    format!("check existing svc {} failed: {}", svc_name, err),
                )));
            }
        }

        let pvcs = self.list_pvcs_by_task_id(task_id).await.map_err(|err| {
            WorkerCreationPreflightError::uncertain(Error::K8sError(format!(
                "list {} pvc failed: {}",
                task_id, err
            )))
        })?;
        if !pvcs.is_empty() {
            return Err(WorkerCreationPreflightError::stale_resources(format!(
                "worker pvc still exists while sts {} is missing",
                sts_name
            )));
        }
        Ok(())
    }

    async fn worker_sts_uid(&self, task_id: &str) -> kube::Result<Option<String>> {
        let sts_name = new_worker_sts_name(task_id);
        match self.sts_api.get(&sts_name).await {
            Ok(sts) if sts.metadata.deletion_timestamp.is_none() => Ok(sts.metadata.uid),
            Ok(_) => Ok(None),
            Err(kube::Error::Api(err)) if err.code == 404 => Ok(None),
            Err(err) => Err(err),
        }
    }

    async fn maybe_clean_up_stale_worker_resources(
        &self,
        task_id: &str,
        min_age: Duration,
    ) -> WorkerResourceCleanupResult {
        if !self.worker_pod_allows_stale_cleanup(task_id).await {
            return WorkerResourceCleanupResult::Retry;
        }
        let now = chrono::Utc::now();
        let sts_state = self.worker_sts_state(task_id, now, min_age).await;
        let svc_state = self.worker_svc_state(task_id, now, min_age).await;
        if matches!(sts_state, WorkerResourceState::Retain)
            || matches!(svc_state, WorkerResourceState::Retain)
        {
            return WorkerResourceCleanupResult::Retry;
        }

        let stale_sts = match &sts_state {
            WorkerResourceState::Stale(resource) => Some(resource),
            _ => None,
        };
        let stale_svc = match &svc_state {
            WorkerResourceState::Stale(resource) => Some(resource),
            _ => None,
        };
        let stale_pvcs = match self.list_pvcs_by_task_id(task_id).await {
            Ok(pvcs) => {
                let mut identities = Vec::with_capacity(pvcs.len());
                for pvc in pvcs {
                    let Some(identity) = WorkerResourceIdentity::from_metadata(&pvc.metadata)
                    else {
                        warn!("skip stale cleanup for pvc with incomplete metadata");
                        return WorkerResourceCleanupResult::Retry;
                    };
                    identities.push(identity);
                }
                identities
            }
            Err(err) => {
                warn!("list {} pvc err {:?}", task_id, err);
                return WorkerResourceCleanupResult::Retry;
            }
        };
        warn!(
            "{} clean up stale load data worker resources",
            task_id;
            "stale_svc" => stale_svc.is_some(),
            "stale_sts" => stale_sts.is_some(),
            "min_age_secs" => min_age.as_secs(),
        );
        if let Some(sts) = stale_sts {
            if !delete_resource_with_preconditions(&self.sts_api, "sts", sts).await {
                return WorkerResourceCleanupResult::Retry;
            }
        }
        let stale_sts_target = stale_sts.map(WorkerResourceTarget::from_identity);
        if !self
            .worker_sts_target_is_absent(task_id, stale_sts_target.as_ref())
            .await
        {
            return WorkerResourceCleanupResult::Retry;
        }
        for pvc in &stale_pvcs {
            if !self
                .worker_sts_target_is_absent(task_id, stale_sts_target.as_ref())
                .await
            {
                return WorkerResourceCleanupResult::Retry;
            }
            if !delete_resource_with_preconditions(&self.pvc_api, "pvc", pvc).await {
                return WorkerResourceCleanupResult::Retry;
            }
        }
        if let Some(svc) = stale_svc {
            if !self
                .worker_sts_target_is_absent(task_id, stale_sts_target.as_ref())
                .await
            {
                return WorkerResourceCleanupResult::Retry;
            }
            if !delete_resource_with_preconditions(&self.svc_api, "svc", svc).await {
                return WorkerResourceCleanupResult::Retry;
            }
        }
        WorkerResourceCleanupResult::Complete
    }

    async fn worker_pod_allows_stale_cleanup(&self, task_id: &str) -> bool {
        let pod_name = new_worker_pod_name(task_id);
        match self.pod_api.get(&pod_name).await {
            Ok(pod) => {
                pod.status
                    .as_ref()
                    .and_then(|status| status.phase.as_deref())
                    != Some("Running")
            }
            Err(kube::Error::Api(err)) if err.code == 404 => true,
            Err(err) => {
                warn!("check stale worker pod {} err {:?}", pod_name, err);
                false
            }
        }
    }

    async fn worker_sts_state(
        &self,
        task_id: &str,
        now: chrono::DateTime<chrono::Utc>,
        min_age: Duration,
    ) -> WorkerResourceState {
        let sts_name = new_worker_sts_name(task_id);
        match self.sts_api.get(&sts_name).await {
            Ok(sts) => {
                let is_ready = sts
                    .status
                    .as_ref()
                    .and_then(|status| status.ready_replicas)
                    .unwrap_or_default()
                    > 0;
                if is_ready {
                    return WorkerResourceState::Retain;
                }
                worker_resource_state(&sts.metadata, now, min_age)
            }
            Err(kube::Error::Api(err)) if err.code == 404 => WorkerResourceState::Missing,
            Err(err) => {
                warn!("check stale sts {} err {:?}", sts_name, err);
                WorkerResourceState::Retain
            }
        }
    }

    async fn worker_svc_state(
        &self,
        task_id: &str,
        now: chrono::DateTime<chrono::Utc>,
        min_age: Duration,
    ) -> WorkerResourceState {
        let svc_name = new_worker_svc_name(task_id);
        match self.svc_api.get(&svc_name).await {
            Ok(svc) => worker_resource_state(&svc.metadata, now, min_age),
            Err(kube::Error::Api(err)) if err.code == 404 => WorkerResourceState::Missing,
            Err(err) => {
                warn!("check stale svc {} err {:?}", svc_name, err);
                WorkerResourceState::Retain
            }
        }
    }

    async fn create_shared_sts(&self, sts_name: String, sts_config: StsConfig) -> kube::Result<()> {
        let mut sts = self.sts_template.clone();
        sts.metadata = serde_json::from_value(json!({
            "name": sts_name.clone(),
            "namespace": self.config.namespace.clone(),
            "labels": {
                K8S_LABEL_NAME: self.config.shared_pool_name.clone()
            },
        }))
        .unwrap();
        let spec = sts.spec.as_mut().unwrap();
        spec.service_name = sts_name.clone();
        spec.selector = serde_json::from_value(json!({
            "matchLabels": {
                K8S_LABEL_NAME: self.config.shared_pool_name.clone()
            }
        }))
        .unwrap();
        spec.persistent_volume_claim_retention_policy =
            Some(StatefulSetPersistentVolumeClaimRetentionPolicy {
                when_deleted: None,
                when_scaled: Some("Delete".to_string()),
            });
        spec.replicas = Some(self.config.shared_min_replicas as i32);
        let pod_template = &mut spec.template;
        let pod_metadata = pod_template.metadata.as_mut().unwrap();
        let mut labels = pod_metadata.labels.take().unwrap_or_default();
        labels.insert(APP_LABEL.to_string(), self.config.shared_pool_name.clone());
        labels.insert(
            K8S_LABEL_NAME.to_string(),
            self.config.shared_pool_name.clone(),
        );
        labels.insert(
            K8S_LABEL_COMPONENT.to_string(),
            self.config.shared_pool_name.clone(),
        );
        labels.insert(
            K8S_LABEL_SERVICE.to_string(),
            self.config.shared_pool_name.clone(),
        );
        pod_metadata.labels = Some(labels);
        let pod_template_spec = pod_template.spec.as_mut().unwrap();

        if !sts_config.node_group.is_empty() {
            let node_selector = if !sts_config.node_selector_key.is_empty()
                && !sts_config.node_selector_value.is_empty()
            {
                json!({
                    K8S_NODE_SELECTOR_NODE_NAME_KEY: sts_config.node_group,
                    sts_config.node_selector_key: sts_config.node_selector_value,
                })
            } else {
                json!({
                    K8S_NODE_SELECTOR_NODE_NAME_KEY: sts_config.node_group,
                })
            };
            pod_template_spec.node_selector = Some(serde_json::from_value(node_selector).unwrap());
            let tolerations = pod_template_spec.tolerations.as_mut().unwrap();
            tolerations.first_mut().unwrap().value = Some(sts_config.node_group);
        }

        let pod_container = pod_template_spec.containers.first_mut().unwrap();
        let request_cpu = format!("{}", sts_config.request_cpu);
        let request_memory = format!("{}Gi", sts_config.request_memory);
        let limit_cpu = format!("{}", sts_config.limit_cpu);
        let limit_memory = format!("{}Gi", sts_config.limit_memory);
        let resources = serde_json::from_value(json!({
            "requests": {
                "cpu": request_cpu,
                "memory": request_memory
            },
            "limits": {
                "cpu": limit_cpu,
                "memory": limit_memory
            },
        }))
        .unwrap();
        pod_container.resources = Some(resources);

        pod_container.liveness_probe = None;
        let env = pod_container.env.as_mut().unwrap();
        env.push(EnvVar {
            name: LOAD_DATA_WORKER_ENV.to_string(),
            value: Some("true".to_string()),
            value_from: None,
        });
        env.push(EnvVar {
            name: LOAD_DATA_WORKER_WORKER_NUM_ENV.to_string(),
            value: Some(sts_config.worker_num.to_string()),
            value_from: None,
        });

        let pvcs = spec.volume_claim_templates.as_mut().unwrap();
        let first_pvc = pvcs.first_mut().unwrap();
        first_pvc.metadata.labels = Some(
            serde_json::from_value(json!({
                K8S_LABEL_NAME: self.config.shared_pool_name.clone()
            }))
            .unwrap(),
        );
        let pvc_spec = first_pvc.spec.as_mut().unwrap();
        pvc_spec.resources = Some(
            serde_json::from_value(json!({
                "requests": {
                    "storage": format!("{}Gi", sts_config.storage_size_gb)
                }
            }))
            .unwrap(),
        );

        info!("create shared sts {:?}", sts_name);
        self.sts_api.create(&PostParams::default(), &sts).await?;
        Ok(())
    }

    async fn create_shared_svc(&self, name: String, port: i32) -> kube::Result<()> {
        let svc = Service {
            metadata: ObjectMeta {
                name: Some(name.clone()),
                labels: Some(
                    [
                        (
                            K8S_LABEL_NAME.to_string(),
                            self.config.shared_pool_name.to_string(),
                        ),
                        (
                            K8S_LABEL_SERVICE.to_string(),
                            self.config.shared_pool_name.to_string(),
                        ),
                    ]
                    .iter()
                    .cloned()
                    .collect(),
                ),
                ..Default::default()
            },
            spec: Some(ServiceSpec {
                cluster_ip: Some("None".to_string()),
                selector: Some(
                    [
                        (
                            K8S_LABEL_NAME.to_string(),
                            self.config.shared_pool_name.to_string(),
                        ),
                        (
                            K8S_LABEL_SERVICE.to_string(),
                            self.config.shared_pool_name.to_string(),
                        ),
                    ]
                    .iter()
                    .cloned()
                    .collect(),
                ),
                ports: Some(vec![ServicePort {
                    port,
                    protocol: Some(NETWORK_PROTOCOL.to_string()),
                    target_port: Some(IntOrString::Int(port)),
                    ..Default::default()
                }]),
                ..Default::default()
            }),
            ..Default::default()
        };
        info!("create shared svc {:?}", name);
        self.svc_api.create(&PostParams::default(), &svc).await?;
        Ok(())
    }

    async fn create_sts(
        &self,
        task_id: &str,
        sts_name: String,
        sts_config: StsConfig,
    ) -> kube::Result<()> {
        let mut sts = self.sts_template.clone();
        sts.metadata = serde_json::from_value(json!({
            "name": sts_name.clone(),
            "namespace": self.config.namespace.clone(),
            "labels": {
                K8S_LABEL_NAME: self.config.name.clone()
            },
        }))
        .unwrap();
        let spec = sts.spec.as_mut().unwrap();
        spec.selector = serde_json::from_value(json!({
            "matchLabels": {
                K8S_LABEL_NAME: self.config.name.clone()
            }
        }))
        .unwrap();
        spec.replicas = Some(1);
        let pod_template = &mut spec.template;
        let pod_metadata = pod_template.metadata.as_mut().unwrap();
        let mut labels = pod_metadata.labels.take().unwrap_or_default();
        labels.insert(APP_LABEL.to_string(), self.config.name.clone());
        labels.insert(K8S_LABEL_NAME.to_string(), self.config.name.clone());
        labels.insert(K8S_LABEL_COMPONENT.to_string(), self.config.name.clone());
        labels.insert(K8S_LABEL_SERVICE.to_string(), sts_name.clone());
        pod_metadata.labels = Some(labels);
        let pod_template_spec = pod_template.spec.as_mut().unwrap();

        if !sts_config.node_group.is_empty() {
            let node_selector = if !sts_config.node_selector_key.is_empty()
                && !sts_config.node_selector_value.is_empty()
            {
                json!({
                    K8S_NODE_SELECTOR_NODE_NAME_KEY: sts_config.node_group,
                    sts_config.node_selector_key: sts_config.node_selector_value,
                })
            } else {
                json!({
                    K8S_NODE_SELECTOR_NODE_NAME_KEY: sts_config.node_group,
                })
            };
            pod_template_spec.node_selector = Some(serde_json::from_value(node_selector).unwrap());
            let tolerations = pod_template_spec.tolerations.as_mut().unwrap();
            tolerations.first_mut().unwrap().value = Some(sts_config.node_group);
        }

        let pod_container = pod_template_spec.containers.first_mut().unwrap();
        let request_cpu = format!("{}", sts_config.request_cpu);
        let request_memory = format!("{}Gi", sts_config.request_memory);
        let limit_cpu = format!("{}", sts_config.limit_cpu);
        let limit_memory = format!("{}Gi", sts_config.limit_memory);
        let resources = serde_json::from_value(json!({
            "requests": {
                "cpu": request_cpu,
                "memory": request_memory
            },
            "limits": {
                "cpu": limit_cpu,
                "memory": limit_memory
            },
        }))
        .unwrap();
        pod_container.resources = Some(resources);

        // disable liveness probe because we don't want the pod to be restarted by k8s.
        pod_container.liveness_probe = None;
        // add environment variable to prevent the load-data-worker to run
        // worker-scaler.
        let env = pod_container.env.as_mut().unwrap();
        env.push(EnvVar {
            name: LOAD_DATA_WORKER_ENV.to_string(),
            value: Some("true".to_string()),
            value_from: None,
        });
        env.push(EnvVar {
            name: LOAD_DATA_WORKER_WORKER_NUM_ENV.to_string(),
            value: Some(sts_config.worker_num.to_string()),
            value_from: None,
        });

        let pvcs = spec.volume_claim_templates.as_mut().unwrap();
        let first_pvc = pvcs.first_mut().unwrap();
        first_pvc.metadata.labels = Some(
            serde_json::from_value(json!({
                K8S_LABEL_NAME: self.config.name.clone()
            }))
            .unwrap(),
        );

        let mut pvc_template = first_pvc.clone();
        let volume_mounts = pod_container.volume_mounts.as_mut().unwrap();
        let root_path = volume_mounts.first().unwrap().mount_path.clone();
        for worker_id in 0..sts_config.worker_num {
            let name = format!("worker{}", worker_id);
            pvc_template.metadata.name = Some(name.clone());
            let pvc_template_spec = pvc_template.spec.as_mut().unwrap();
            pvc_template_spec.resources = Some(
                serde_json::from_value(json!({
                    "requests": {
                        "storage": format!("{}Gi", sts_config.storage_size_gb)
                    }
                }))
                .unwrap(),
            );
            pvcs.push(pvc_template.clone());
            volume_mounts.push(VolumeMount {
                mount_path: format!("{}/{}/worker-{}", root_path, task_id, worker_id),
                mount_propagation: None,
                name,
                read_only: None,
                sub_path: None,
                sub_path_expr: None,
            })
        }

        info!("create sts {:?}", sts_name);
        self.sts_api.create(&PostParams::default(), &sts).await?;
        Ok(())
    }

    async fn wait_worker_pod_ready(
        &self,
        task_id: &str,
        sts_uid: &str,
        timeout: Duration,
    ) -> std::result::Result<Pod, WaitWorkerPodReadyError> {
        let start = Instant::now();
        let pod_name = new_worker_pod_name(task_id);
        loop {
            if start.saturating_elapsed() > timeout {
                return Err(WaitWorkerPodReadyError::Timeout {
                    pod_name: pod_name.clone(),
                    timeout,
                });
            }
            tokio::time::sleep(Duration::from_secs(3)).await;

            let pod = match self.pod_api.get(&pod_name).await {
                Ok(pod) => pod,
                Err(kube::Error::Api(err)) if err.code == 404 => {
                    continue;
                }
                Err(err) => return Err(WaitWorkerPodReadyError::K8s(err)),
            };
            if is_worker_pod_ready(&pod) && is_worker_pod_owned_by_sts(&pod, sts_uid) {
                return Ok(pod);
            }
        }
    }

    async fn list_pvcs_by_task_id(
        &self,
        task_id: &str,
    ) -> kube::Result<Vec<PersistentVolumeClaim>> {
        let list_params = ListParams::default()
            .labels(&self.config.label_selector())
            .timeout(15);
        let pvcs = self.pvc_api.list(&list_params).await?;
        let mut task_pvcs = vec![];
        for pvc in pvcs.items {
            let name = pvc.name_any();
            let cur_task_id = parse_task_id_by_pvc_name(&name);
            assert!(!task_id.is_empty());
            if cur_task_id == task_id {
                task_pvcs.push(pvc);
            }
        }
        Ok(task_pvcs)
    }

    async fn capture_worker_cleanup_targets(
        &self,
        task_id: &str,
    ) -> std::result::Result<WorkerCleanupTargets, ()> {
        let sts_name = new_worker_sts_name(task_id);
        let sts = capture_worker_resource_target(&self.sts_api, "sts", &sts_name).await?;
        let svc_name = new_worker_svc_name(task_id);
        let svc = capture_worker_resource_target(&self.svc_api, "svc", &svc_name).await?;
        let pvcs = match self.list_pvcs_by_task_id(task_id).await {
            Ok(pvcs) => pvcs,
            Err(err) => {
                warn!("list {} pvc err {:?}", task_id, err);
                return Err(());
            }
        };
        let mut pvc_targets = Vec::with_capacity(pvcs.len());
        for pvc in pvcs {
            let Some(target) = WorkerResourceTarget::from_metadata(&pvc.metadata) else {
                warn!("skip worker cleanup for pvc with incomplete metadata");
                return Err(());
            };
            pvc_targets.push(target);
        }
        Ok(WorkerCleanupTargets {
            sts,
            svc,
            pvcs: pvc_targets,
        })
    }

    async fn clean_up_worker_targets(
        &self,
        task_id: &str,
        targets: &mut WorkerCleanupTargets,
    ) -> WorkerResourceCleanupResult {
        let sts_absent = if let Some(sts) = targets.sts.as_mut() {
            if !delete_resource_target(
                &self.sts_api,
                "sts",
                sts,
                WorkerResourceVersionPolicy::Latest,
            )
            .await
            {
                false
            } else {
                matches!(
                    lookup_worker_resource_target(&self.sts_api, "sts", sts).await,
                    WorkerResourceTargetLookup::Missing
                )
            }
        } else {
            match lookup_worker_resource(&self.sts_api, "sts", &new_worker_sts_name(task_id)).await
            {
                WorkerResourceLookup::Present => {
                    warn!(
                        "{} preserve sts that appeared after cleanup captured it as missing",
                        task_id
                    );
                    return WorkerResourceCleanupResult::Complete;
                }
                WorkerResourceLookup::Missing => true,
                WorkerResourceLookup::Uncertain => false,
            }
        };
        if !sts_absent {
            return WorkerResourceCleanupResult::Retry;
        }

        let sts_target = targets.sts.clone();
        for pvc in &mut targets.pvcs {
            if !self
                .worker_sts_target_is_absent(task_id, sts_target.as_ref())
                .await
            {
                return WorkerResourceCleanupResult::Retry;
            }
            if !delete_resource_target(
                &self.pvc_api,
                "pvc",
                pvc,
                WorkerResourceVersionPolicy::Captured,
            )
            .await
            {
                return WorkerResourceCleanupResult::Retry;
            }
        }
        if let Some(svc) = targets.svc.as_mut() {
            if !self
                .worker_sts_target_is_absent(task_id, sts_target.as_ref())
                .await
            {
                return WorkerResourceCleanupResult::Retry;
            }
            if !delete_resource_target(
                &self.svc_api,
                "svc",
                svc,
                WorkerResourceVersionPolicy::Captured,
            )
            .await
            {
                return WorkerResourceCleanupResult::Retry;
            }
        }
        WorkerResourceCleanupResult::Complete
    }

    async fn worker_sts_target_is_absent(
        &self,
        task_id: &str,
        target: Option<&WorkerResourceTarget>,
    ) -> bool {
        if let Some(target) = target {
            return matches!(
                lookup_worker_resource_target(&self.sts_api, "sts", target).await,
                WorkerResourceTargetLookup::Missing
            );
        }
        matches!(
            lookup_worker_resource(&self.sts_api, "sts", &new_worker_sts_name(task_id)).await,
            WorkerResourceLookup::Missing
        )
    }

    async fn get_pod_task_states(
        &self,
        worker_pod_name: &str,
        worker_addr: &str,
    ) -> Option<Vec<LoadTaskStates>> {
        let load_data_url = self.get_worker_tasks_url(worker_addr);
        let resp_body = if self.in_k8s {
            let uri = Uri::from_str(load_data_url.as_str()).unwrap();
            let resp_fut = self.http_client.get(uri);
            let timeout_dur = Duration::from_secs(5);
            let result = tokio::time::timeout(timeout_dur, resp_fut).await;
            let resp = match result {
                Ok(Ok(resp)) => resp,
                Ok(Err(err)) => {
                    warn!(
                        "pod task status request failed: {} {} err {:?}",
                        worker_pod_name, load_data_url, err
                    );
                    return None;
                }
                Err(_) => {
                    warn!(
                        "pod task status request timeout: {} {} timeout {:?}",
                        worker_pod_name, load_data_url, timeout_dur
                    );
                    return None;
                }
            };
            let status = resp.status();
            let body = match hyper::body::to_bytes(resp.into_body()).await {
                Ok(body) => body,
                Err(err) => {
                    warn!(
                        "pod task status read body failed: {} {} err {:?}",
                        worker_pod_name, load_data_url, err
                    );
                    return None;
                }
            };
            let body_str = match String::from_utf8(body.to_vec()) {
                Ok(body_str) => body_str,
                Err(err) => {
                    warn!(
                        "pod task status invalid utf8 body: {} {} err {:?}",
                        worker_pod_name, load_data_url, err
                    );
                    return None;
                }
            };
            if !status.is_success() {
                let preview: String = body_str.chars().take(200).collect();
                error!(
                    "pod task status error: {} {} status {} body {}",
                    worker_pod_name,
                    load_data_url,
                    status.as_u16(),
                    preview
                );
                return None;
            }
            body_str
        } else {
            let ap = AttachParams::default();
            let proc = self
                .pod_api
                .exec(worker_pod_name, vec!["curl", load_data_url.as_str()], &ap)
                .await
                .ok()?;
            let output = get_proc_output(proc).await;
            if output.trim().is_empty() {
                warn!(
                    "pod task status empty response via exec: {} {}",
                    worker_pod_name, load_data_url
                );
            }
            output
        };
        let trimmed = resp_body.trim();
        if trimmed.is_empty() || trimmed == "null" {
            info!(
                "pod task status empty response: {} {}",
                worker_pod_name, load_data_url
            );
            return Some(Vec::new());
        }
        let tasks: Vec<LoadTaskStates> = match serde_json::from_str(trimmed) {
            Ok(tasks) => tasks,
            Err(err) => {
                let preview: String = trimmed.chars().take(200).collect();
                warn!(
                    "pod task status invalid json: {} {} err {:?} body {}",
                    worker_pod_name, load_data_url, err, preview
                );
                return None;
            }
        };
        Some(tasks)
    }

    async fn get_pod_task_states_with_retry(
        &self,
        worker_pod_name: &str,
        worker_addr: &str,
    ) -> Option<Vec<LoadTaskStates>> {
        for _ in 0..WORKER_SCALER_QUERY_RETRY_COUNT {
            let tasks = self.get_pod_task_states(worker_pod_name, worker_addr).await;
            if tasks.is_some() {
                return tasks;
            }
            info!(
                "{} can't get tasks with addr {}",
                worker_pod_name, worker_addr
            );
            tokio::time::sleep(Duration::from_secs(WORKER_SCALER_QUERY_RETRY_INTERVAL)).await;
        }
        None
    }

    async fn maybe_clean_up(&self, task_id: &str) {
        info!("try to clean up {}", task_id);
        let Some(locked_worker_pod) = self
            .pods_map
            .get(task_id)
            .map(|worker_pod| worker_pod.value().clone())
        else {
            return;
        };
        let (cleanup_requested, operation_in_progress) = {
            let worker_pod = locked_worker_pod.read().await;
            (
                worker_pod.cleanup,
                worker_pod.is_creating() || worker_pod.is_cleaning(),
            )
        };
        if cleanup_requested {
            self.clean_up_task(task_id).await;
            return;
        }
        if operation_in_progress {
            return;
        }

        let pod_name = new_worker_pod_name(task_id);
        let pod = match self.pod_api.get(&pod_name).await {
            Ok(pod) => pod,
            Err(kube::Error::Api(err)) if err.code == 404 => {
                self.maybe_retry_failed_worker_creation_cleanup(task_id, &locked_worker_pod)
                    .await;
                return;
            }
            Err(err) => {
                warn!("{} get pod {} err {:?}", task_id, pod_name, err);
                return;
            }
        };
        let is_running = pod
            .status
            .as_ref()
            .and_then(|status| status.phase.as_deref())
            == Some("Running")
            && pod.metadata.deletion_timestamp.is_none();
        if !is_running {
            warn!("{} is not running", pod_name);
            self.maybe_retry_failed_worker_creation_cleanup(task_id, &locked_worker_pod)
                .await;
            return;
        }
        let sts_uid = match self.worker_sts_uid(task_id).await {
            Ok(Some(uid)) => uid,
            Ok(None) => {
                warn!(
                    "{} current sts is missing or being deleted, skip pod reconciliation",
                    task_id
                );
                return;
            }
            Err(err) => {
                warn!("{} get current sts identity err {:?}", task_id, err);
                return;
            }
        };
        if !is_worker_pod_owned_by_sts(&pod, &sts_uid) {
            warn!(
                "{} pod {} is not owned by current sts uid {}",
                task_id, pod_name, sts_uid
            );
            return;
        }

        let svc_name = new_worker_svc_name(task_id);
        let mut service_recovery_token = None;
        match self.svc_api.get(&svc_name).await {
            Ok(_) => {}
            Err(kube::Error::Api(err)) if err.code == 404 => {
                let recovery_token = {
                    let mut worker_pod = locked_worker_pod.write().await;
                    if worker_pod.cleanup || worker_pod.is_creating() || worker_pod.is_cleaning() {
                        None
                    } else {
                        Some(worker_pod.mark_creation_started())
                    }
                };
                let Some(recovery_token) = recovery_token else {
                    return;
                };
                service_recovery_token = Some(recovery_token);
                let sts_name = new_worker_sts_name(task_id);
                match self
                    .create_svc(svc_name.clone(), sts_name, self.config.worker_port as i32)
                    .await
                {
                    Ok(()) => {
                        info!("recovered missing svc {}", svc_name);
                    }
                    Err(kube::Error::Api(err)) if err.code == 409 => {}
                    Err(err) => {
                        warn!("recover missing svc {} err {:?}", svc_name, err);
                        locked_worker_pod
                            .write()
                            .await
                            .mark_creation_finished(recovery_token);
                        return;
                    }
                }
            }
            Err(err) => {
                warn!("check svc {} err {:?}", svc_name, err);
                return;
            }
        }
        let mut worker_pod = locked_worker_pod.write().await;
        if worker_pod.cleanup {
            if let Some(recovery_token) = service_recovery_token {
                worker_pod.mark_creation_finished(recovery_token);
            }
            drop(worker_pod);
            self.clean_up_task(task_id).await;
            return;
        }
        match service_recovery_token {
            Some(recovery_token) if !worker_pod.is_creating_with(recovery_token) => return,
            None if worker_pod.is_creating() || worker_pod.is_cleaning() => return,
            _ => {}
        }
        if worker_pod.started_at == 0 {
            worker_pod.init(task_id, &pod);
        }
        if let Some(recovery_token) = service_recovery_token {
            worker_pod.mark_creation_finished(recovery_token);
            return;
        }

        // `canceled` flag will be set. We did not clean up the task
        // immediately, this way we can ensure that the pod can survive for
        // `CLEAN_UP_WORKER_TICK_INTERVAL` after completion.
        if worker_pod.cleanup {
            drop(worker_pod);
            self.clean_up_task(task_id).await;
            return;
        }
        let worker_addr = self.get_worker_addr(&worker_pod);
        if worker_addr.is_none() {
            error!("{} cann't get worker addr", task_id);
            return;
        }
        let worker_pod_name = worker_pod.name.clone();
        // release lock
        drop(worker_pod);

        let tasks = self
            .get_pod_task_states_with_retry(&worker_pod_name, &worker_addr.unwrap())
            .await;
        let now_timestamp = chrono::Utc::now().timestamp();

        let mut worker_pod = locked_worker_pod.write().await;
        if worker_pod.cleanup || worker_pod.is_creating() || worker_pod.is_cleaning() {
            return;
        }
        worker_pod.update_task_states(
            tasks,
            now_timestamp,
            self.config.pod_warm_up_sec,
            self.config.cancelled_task_expire_sec,
            self.config.finished_task_expire_sec,
            self.config.idle_task_expire_sec,
        );
    }

    async fn maybe_retry_failed_worker_creation_cleanup(
        &self,
        task_id: &str,
        worker_pod: &Arc<RwLock<WorkerPod>>,
    ) {
        let (cleanup_requested, cleanup_token) = {
            let mut worker_pod = worker_pod.write().await;
            let cleanup_requested = worker_pod.cleanup;
            let cleanup_token = if !cleanup_requested
                && worker_pod.started_at == 0
                && worker_pod.allows_stale_cleanup(chrono::Utc::now().timestamp())
            {
                worker_pod.try_mark_cleanup_started()
            } else {
                None
            };
            (cleanup_requested, cleanup_token)
        };
        if cleanup_requested {
            self.clean_up_task(task_id).await;
            return;
        }
        let Some(cleanup_token) = cleanup_token else {
            return;
        };
        if self
            .maybe_clean_up_stale_worker_resources(
                task_id,
                Duration::from_secs(DEFAULT_STALE_WORKER_RESOURCE_AGE_SEC),
            )
            .await
            == WorkerResourceCleanupResult::Complete
        {
            self.remove_current_worker(task_id, worker_pod);
        } else if self.is_current_worker(task_id, worker_pod) {
            worker_pod
                .write()
                .await
                .mark_cleanup_finished(cleanup_token);
        }
    }

    async fn clean_up_task(&self, task_id: &str) {
        info!("{} task is being cleaned up in scaler", task_id);
        let Some(worker_pod) = self
            .pods_map
            .get(task_id)
            .map(|worker_pod| worker_pod.value().clone())
        else {
            return;
        };
        let (existing_targets, cleanup_token) = {
            let mut worker_pod = worker_pod.write().await;
            worker_pod.cleanup = true;
            if worker_pod.started_at == 0
                && !worker_pod.allows_stale_cleanup(chrono::Utc::now().timestamp())
            {
                return;
            }
            let Some(cleanup_token) = worker_pod.try_mark_cleanup_started() else {
                return;
            };
            (worker_pod.cleanup_targets.clone(), cleanup_token)
        };

        let mut targets = if let Some(targets) = existing_targets {
            targets
        } else {
            let Ok(targets) = self.capture_worker_cleanup_targets(task_id).await else {
                if self.is_current_worker(task_id, &worker_pod) {
                    worker_pod
                        .write()
                        .await
                        .mark_cleanup_finished(cleanup_token);
                }
                return;
            };
            if !self.is_current_worker(task_id, &worker_pod) {
                return;
            }
            worker_pod.write().await.cleanup_targets = Some(targets.clone());
            targets
        };

        if self.clean_up_worker_targets(task_id, &mut targets).await
            == WorkerResourceCleanupResult::Complete
        {
            self.remove_current_worker(task_id, &worker_pod);
        } else {
            warn!("{} cleanup incomplete, keep local state for retry", task_id);
            if self.is_current_worker(task_id, &worker_pod) {
                let mut worker_pod = worker_pod.write().await;
                if worker_pod.is_cleaning_with(cleanup_token) {
                    worker_pod.cleanup_targets = Some(targets);
                    worker_pod.mark_cleanup_finished(cleanup_token);
                }
            }
        }
    }

    pub(crate) async fn delete_by_task_id_prefix(&self, task_id_prefix: &str) {
        let task_ids: Vec<String> = self
            .pods_map
            .iter()
            .filter(|entry| entry.key().starts_with(task_id_prefix))
            .map(|entry| entry.key().clone())
            .collect();

        for task_id in task_ids {
            self.clean_up_task(&task_id).await;
        }

        if self.config.shared_pool_enabled {
            self.delete_shared_tasks_by_prefix(task_id_prefix).await;
        }
    }

    async fn delete_shared_tasks_by_prefix(&self, task_id_prefix: &str) {
        if task_id_prefix.is_empty() {
            return;
        }
        if let Err(err) = self.refresh_shared_pods().await {
            warn!("refresh shared pool pods failed: {}", err);
        }
        let targets: Vec<(String, String)> = self
            .shared_task_map
            .iter()
            .filter(|entry| entry.key().starts_with(task_id_prefix))
            .map(|entry| (entry.key().clone(), entry.value().clone()))
            .collect();

        for (task_id, pod_name) in targets {
            let worker_addr = match self.get_shared_worker_addr(&pod_name) {
                Some(addr) => addr,
                None => {
                    warn!("shared pod {} missing address", pod_name);
                    continue;
                }
            };
            if let Err(err) = self
                .delete_task_on_shared_worker(&pod_name, &worker_addr, &task_id)
                .await
            {
                warn!("delete shared task {} failed: {}", task_id, err);
                continue;
            }
            if let Some(entry) = self.shared_pods.get(&pod_name) {
                let pod_state = entry.value().clone();
                drop(entry);
                let mut pod_state = pod_state.write().await;
                pod_state.task_ids.remove(&task_id);
            }
        }
        if let Err(err) = self.refresh_shared_pods().await {
            warn!("refresh shared pool pods failed after delete: {}", err);
        }
    }

    async fn delete_task_on_shared_worker(
        &self,
        pod_name: &str,
        worker_addr: &str,
        task_id: &str,
    ) -> Result<()> {
        let delete_url = format!(
            "{}?cluster_id={}&task_id={}",
            worker_addr, self.cluster_id, task_id
        );
        if self.in_k8s {
            let uri = Uri::from_str(delete_url.as_str())
                .map_err(|err| Error::K8sError(err.to_string()))?;
            let req = Request::builder()
                .method(Method::DELETE)
                .uri(uri)
                .body(Body::empty())
                .map_err(|err| Error::K8sError(err.to_string()))?;
            let resp = self
                .http_client
                .request(req)
                .await
                .map_err(|err| Error::K8sError(err.to_string()))?;
            if !resp.status().is_success() {
                return Err(Error::CheckError(format!(
                    "delete task {} failed with status {}",
                    task_id,
                    resp.status()
                )));
            }
            return Ok(());
        }

        let ap = AttachParams::default();
        let proc = self
            .pod_api
            .exec(
                pod_name,
                vec!["curl", "-X", "DELETE", delete_url.as_str()],
                &ap,
            )
            .await
            .map_err(|err| Error::K8sError(err.to_string()))?;
        let _ = get_proc_output(proc).await;
        Ok(())
    }

    pub(crate) fn get_worker_addr(&self, worker_pod: &WorkerPod) -> Option<String> {
        let svc_name = worker_pod.svc_name.as_str();
        if svc_name.is_empty() {
            return None;
        }
        self.security_mgr
            .build_uri(format!(
                "{}.{}.svc.cluster.local:{}/load_data",
                svc_name, &self.config.namespace, self.config.worker_port,
            ))
            .ok()
            .map(|uri| uri.to_string())
    }

    async fn get_dedicated_worker_addr_by_task_id(&self, task_id: &str) -> Option<String> {
        let start = Instant::now();
        let timeout = Duration::from_secs(DEFAULT_WAIT_POD_READY_TIMEOUT);
        loop {
            {
                let locked_worker_pod = self
                    .pods_map
                    .get(task_id)
                    .map(|worker_pod| worker_pod.value().clone())?;
                let worker_pod = locked_worker_pod.read().await;
                if worker_pod.cleanup {
                    return None;
                }
                if !worker_pod.svc_name.is_empty() {
                    return self.get_worker_addr(&worker_pod);
                }
                if !worker_pod.is_creating() {
                    return None;
                }
            }
            if start.saturating_elapsed() > timeout {
                warn!("{} wait for load data worker timeout", task_id);
                return None;
            }
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
    }

    pub(crate) async fn get_worker_addr_by_task_id(&self, task_id: &str) -> Option<String> {
        if self.pods_map.contains_key(task_id) {
            return self.get_dedicated_worker_addr_by_task_id(task_id).await;
        }
        if self.config.shared_pool_enabled {
            return self.get_shared_worker_addr_by_task_id(task_id).await;
        }
        None
    }

    pub(crate) fn get_worker_tasks_url(&self, worker_addr: &str) -> String {
        format!("{}?cluster_id={}", worker_addr, self.cluster_id)
    }

    fn get_shared_worker_addr(&self, pod_name: &str) -> Option<String> {
        if pod_name.is_empty() {
            return None;
        }
        let svc_name = self.config.shared_pool_name.as_str();
        self.security_mgr
            .build_uri(format!(
                "{}.{}.{}.svc.cluster.local:{}/load_data",
                pod_name, svc_name, &self.config.namespace, self.config.worker_port,
            ))
            .ok()
            .map(|uri| uri.to_string())
    }

    async fn get_shared_worker_addr_by_pod_name_if_ready(&self, pod_name: &str) -> Option<String> {
        let entry = self.shared_pods.get(pod_name)?;
        let pod_state = entry.value().clone();
        drop(entry);
        let pod_state = pod_state.read().await;
        if !pod_state.is_running || !pod_state.is_healthy() {
            return None;
        }
        self.get_shared_worker_addr(pod_name)
    }

    async fn get_shared_worker_addr_by_task_id(&self, task_id: &str) -> Option<String> {
        self.shared_task_map.get(task_id)?;

        let start = Instant::now();
        let timeout = Duration::from_secs(DEFAULT_WAIT_POD_READY_TIMEOUT);
        loop {
            let pod_name = self
                .shared_task_map
                .get(task_id)
                .map(|x| x.value().clone())?;
            if let Some(addr) = self
                .get_shared_worker_addr_by_pod_name_if_ready(pod_name.as_str())
                .await
            {
                return Some(addr);
            }
            if start.saturating_elapsed() > timeout {
                warn!("{} wait for shared load data worker timeout", task_id);
                return None;
            }
            tokio::time::sleep(Duration::from_secs(3)).await;
            if let Err(err) = self.refresh_shared_pods().await {
                warn!("refresh shared pool pods failed: {}", err);
                return None;
            }
        }
    }

    fn shared_desired_replicas(&self, total_running_tasks: usize) -> usize {
        shared_desired_replicas(&self.config, total_running_tasks)
    }

    fn is_shared_pod_out_of_replicas(
        pod_name: &str,
        shared_pool_name: &str,
        current_replicas: usize,
    ) -> bool {
        let Some(suffix) = pod_name.strip_prefix(&format!("{}-", shared_pool_name)) else {
            return true;
        };
        let Ok(ordinal) = suffix.parse::<usize>() else {
            return true;
        };
        ordinal >= current_replicas
    }

    async fn update_shared_replicas(&self, name: String, replicas: usize) -> kube::Result<()> {
        let patch = json!({
            "spec": {
                "replicas": replicas as i32
            }
        });
        self.sts_api
            .patch(&name, &PatchParams::default(), &Patch::Merge(&patch))
            .await?;
        info!("scaled shared pool {} to {}", name, replicas);
        Ok(())
    }

    pub(crate) async fn assign_dedicated_worker(
        &self,
        task_id: &str,
        data_size_gb: usize,
    ) -> Result<String> {
        self.create_worker(task_id, data_size_gb).await?;
        self.get_dedicated_worker_addr_by_task_id(task_id)
            .await
            .ok_or_else(|| Error::CheckError("dedicated worker address missing".to_string()))
    }

    pub(crate) async fn assign_worker_with_fallback(
        &self,
        task_id: &str,
        data_size_gb: usize,
    ) -> Result<String> {
        if let Some(addr) = self.get_worker_addr_by_task_id(task_id).await {
            return Ok(addr);
        }

        if self.pods_map.contains_key(task_id) {
            return self.assign_dedicated_worker(task_id, data_size_gb).await;
        }

        if !self.config.shared_pool_enabled {
            return self.assign_dedicated_worker(task_id, data_size_gb).await;
        }

        match self.assign_shared_worker(task_id).await {
            Ok(addr) => Ok(addr),
            Err(Error::SharedPoolNoRunningPods)
                if self.is_shared_pool_reached_max_replicas().await =>
            {
                self.assign_dedicated_worker(task_id, data_size_gb).await
            }
            Err(err) => Err(err),
        }
    }

    pub(crate) async fn assign_shared_worker(&self, task_id: &str) -> Result<String> {
        if !self.config.shared_pool_enabled {
            return Err(Error::CheckError("shared pool is disabled".to_string()));
        }

        if let Some(addr) = self.get_shared_worker_addr_by_task_id(task_id).await {
            return Ok(addr);
        }

        self.ensure_shared_pool_resources()
            .await
            .map_err(|err| Error::K8sError(err.to_string()))?;

        if let Err(err) = self.refresh_shared_pods().await {
            warn!("refresh shared pool pods failed: {}", err);
        }

        let total_running_tasks = self.shared_pool_total_running_tasks().await;
        let mut candidates = self.shared_pool_candidates().await?;
        if candidates.is_empty() {
            let desired = self.shared_desired_replicas(total_running_tasks + 1);
            let current_replicas = self.shared_pool_current_replicas().await.unwrap_or(0);
            if desired > current_replicas {
                self.update_shared_replicas(self.config.shared_pool_name.clone(), desired)
                    .await
                    .map_err(|err| {
                        Error::K8sError(format!("scale shared pool to {} failed: {}", desired, err))
                    })?;

                let wait_pod_id = desired.saturating_sub(1);
                self.wait_shared_pod_ready(
                    wait_pod_id,
                    Duration::from_secs(DEFAULT_WAIT_POD_READY_TIMEOUT),
                )
                .await
                .map_err(|err| Error::CheckError(err.to_string()))?;
                if let Err(err) = self.refresh_shared_pods().await {
                    warn!("refresh shared pool pods failed: {}", err);
                }
                candidates = self.shared_pool_candidates().await?;
            }
        }

        if candidates.is_empty() {
            return Err(Error::SharedPoolNoRunningPods);
        }

        candidates.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.2.cmp(&b.2)));
        let (assigned_pod, running_tasks, _updated_at) = candidates[0].clone();
        let now_timestamp = chrono::Utc::now().timestamp();
        if let Some(entry) = self.shared_pods.get(&assigned_pod) {
            let pod_state = entry.value().clone();
            drop(entry);
            let mut pod_state = pod_state.write().await;
            pod_state.mark_assigned(now_timestamp);
        }
        let current_replicas = self.shared_pool_current_replicas().await.unwrap_or(0);
        if Self::is_shared_pod_out_of_replicas(
            &assigned_pod,
            &self.config.shared_pool_name,
            current_replicas,
        ) {
            return Err(Error::SharedWorkerPodScaledDown);
        }
        let is_new_assignment = self
            .shared_task_map
            .insert(task_id.to_string(), assigned_pod.clone())
            .is_none();

        let scale_up_threshold = self
            .config
            .shared_scale_up_tasks_per_pod
            .max(1)
            .min(self.config.shared_max_tasks_per_pod.max(1));
        if is_new_assignment && running_tasks >= scale_up_threshold {
            let desired = self.shared_desired_replicas(total_running_tasks + 1);
            let current_replicas = self
                .shared_pool_current_replicas()
                .await
                .unwrap_or(candidates.len());
            if desired > current_replicas {
                if let Err(err) = self
                    .update_shared_replicas(self.config.shared_pool_name.clone(), desired)
                    .await
                {
                    warn!("scale shared pool failed: {}", err);
                }
            }
        }

        self.get_shared_worker_addr(&assigned_pod)
            .ok_or_else(|| Error::CheckError("shared worker address missing".to_string()))
    }

    async fn shared_pool_total_running_tasks(&self) -> usize {
        let pod_states: Vec<Arc<RwLock<SharedWorkerPod>>> = self
            .shared_pods
            .iter()
            .map(|entry| entry.value().clone())
            .collect();
        let mut total = 0;
        for pod_state in pod_states {
            let pod_state = pod_state.read().await;
            if pod_state.is_running {
                total += pod_state.running_tasks;
            }
        }
        total
    }

    async fn shared_pool_current_replicas(&self) -> Option<usize> {
        let shared_name = self.config.shared_pool_name.clone();
        let sts = self.sts_api.get(&shared_name).await.ok()?;
        sts.spec
            .as_ref()
            .and_then(|spec| spec.replicas)
            .map(|replicas| replicas.max(0) as usize)
    }

    pub(crate) async fn is_shared_pool_reached_max_replicas(&self) -> bool {
        self.shared_pool_current_replicas()
            .await
            .is_some_and(|replicas| replicas >= self.config.shared_max_replicas)
    }

    async fn shared_pool_candidates(&self) -> Result<Vec<(String, usize, i64)>> {
        let pod_names: Vec<String> = self
            .shared_pods
            .iter()
            .map(|entry| entry.key().clone())
            .collect();
        if pod_names.is_empty() {
            return Ok(vec![]);
        }

        let mut candidates: Vec<(String, usize, i64)> = Vec::new();
        for pod_name in pod_names {
            if let Some(entry) = self.shared_pods.get(&pod_name) {
                let pod_state = entry.value().clone();
                drop(entry);
                let pod_state = pod_state.read().await;
                if !pod_state.is_running || !pod_state.is_healthy() {
                    continue;
                }
                if pod_state.running_tasks >= self.config.shared_max_tasks_per_pod {
                    continue;
                }
                candidates.push((pod_name, pod_state.running_tasks, pod_state.updated_at));
            }
        }
        Ok(candidates)
    }

    async fn wait_shared_pod_ready(&self, pod_id: usize, timeout: Duration) -> kube::Result<()> {
        let start = Instant::now();
        let shared_name = self.config.shared_pool_name.clone();
        let pod_name = format!("{}-{}", shared_name, pod_id);
        loop {
            if start.saturating_elapsed() > timeout {
                return Err(kube::Error::Service(box_err!(
                    "wait shared pool pod {} ready timeout",
                    pod_name
                )));
            }

            match self.pod_api.get(&pod_name).await {
                Ok(pod) => {
                    let is_running = pod
                        .status
                        .as_ref()
                        .and_then(|status| status.phase.as_deref())
                        == Some("Running");
                    if is_running {
                        return Ok(());
                    }
                }
                Err(kube::Error::Api(err)) if err.code == 404 => {}
                Err(err) => return Err(err),
            }
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
    }

    pub(crate) async fn create_svc(
        &self,
        name: String,
        service: String,
        port: i32,
    ) -> kube::Result<()> {
        let svc = Service {
            metadata: ObjectMeta {
                name: Some(name.clone()),
                ..Default::default()
            },
            spec: Some(ServiceSpec {
                // create a headless svc
                cluster_ip: None,
                selector: Some(
                    [
                        (K8S_LABEL_NAME.to_string(), self.config.name.to_string()),
                        (K8S_LABEL_SERVICE.to_string(), service.to_string()),
                    ]
                    .iter()
                    .cloned()
                    .collect(),
                ),
                ports: Some(vec![ServicePort {
                    port,
                    protocol: Some(NETWORK_PROTOCOL.to_string()),
                    target_port: Some(IntOrString::Int(port)),
                    ..Default::default()
                }]),
                ..Default::default()
            }),
            ..Default::default()
        };
        info!("create svc {:?}", name);
        self.svc_api.create(&PostParams::default(), &svc).await?;
        Ok(())
    }
}

fn parse_task_id_by_pod_name(pod_name: &str) -> String {
    // pod name format: ldw-{task-id}-0
    // task-id:         {keyspace-id}-{lightning-task-id}-{table-id}-{engine-id}
    //
    let fields: Vec<&str> = pod_name.split('-').collect();
    if fields.len() == 6 {
        // ldw-1-1701753296955293956-139-0-0
        return format!("{}-{}-{}-{}", fields[1], fields[2], fields[3], fields[4]);
    } else if fields.len() == 7 {
        // ldw-1-11701753296955293956-139--1-0
        return format!("{}-{}-{}--{}", fields[1], fields[2], fields[3], fields[5]);
    }
    "".to_string()
}

fn parse_task_id_by_pvc_name(pvc_name: &str) -> String {
    // pvc name format: {pvc-template-name}-ldw-{task-id}-0
    // task-id:         {keyspace-id}-{lightning-task-id}-{table-id}-{engine-id}
    //
    let fields: Vec<&str> = pvc_name.split('-').collect();
    if fields.len() == 7 {
        return format!("{}-{}-{}-{}", fields[2], fields[3], fields[4], fields[5]);
    } else if fields.len() == 8 {
        return format!("{}-{}-{}--{}", fields[2], fields[3], fields[4], fields[6]);
    }
    "".to_string()
}

fn parse_worker_pod_name_by_pvc_name(pvc_name: &str) -> Option<String> {
    let task_id = parse_task_id_by_pvc_name(pvc_name);
    let (_, ordinal) = pvc_name.rsplit_once('-')?;
    if task_id.is_empty() || ordinal.parse::<usize>().is_err() {
        return None;
    }
    Some(format!("ldw-{}-{}", task_id, ordinal))
}

fn is_resource_older_than(
    creation_timestamp: Option<&Time>,
    now: chrono::DateTime<chrono::Utc>,
    min_age: Duration,
) -> bool {
    let Some(creation_timestamp) = creation_timestamp else {
        return false;
    };
    match now.signed_duration_since(creation_timestamp.0).to_std() {
        Ok(age) => age >= min_age,
        Err(_) => false,
    }
}

fn is_worker_pod_ready(pod: &Pod) -> bool {
    pod.metadata.deletion_timestamp.is_none()
        && pod
            .status
            .as_ref()
            .and_then(|status| status.conditions.as_ref())
            .is_some_and(|conditions| {
                conditions
                    .iter()
                    .any(|condition| condition.type_ == "Ready" && condition.status == "True")
            })
}

fn is_worker_pod_owned_by_sts(pod: &Pod, sts_uid: &str) -> bool {
    pod.metadata
        .owner_references
        .as_ref()
        .is_some_and(|owner_references| {
            owner_references.iter().any(|owner_reference| {
                owner_reference.controller == Some(true)
                    && owner_reference.kind == "StatefulSet"
                    && owner_reference.uid == sts_uid
            })
        })
}

fn worker_resource_state(
    metadata: &ObjectMeta,
    now: chrono::DateTime<chrono::Utc>,
    min_age: Duration,
) -> WorkerResourceState {
    if !is_resource_older_than(metadata.creation_timestamp.as_ref(), now, min_age) {
        return WorkerResourceState::Retain;
    }
    WorkerResourceIdentity::from_metadata(metadata)
        .map(WorkerResourceState::Stale)
        .unwrap_or(WorkerResourceState::Retain)
}

fn create_error_cleanup_mode(err: &kube::Error) -> WorkerCreationCleanupMode {
    match err {
        kube::Error::Api(err)
            if (400..500).contains(&err.code) && !matches!(err.code, 408 | 429) =>
        {
            WorkerCreationCleanupMode::RemovePlaceholder
        }
        _ => WorkerCreationCleanupMode::RetainResources,
    }
}

async fn delete_resource<K>(
    api: &Api<K>,
    resource_kind: &str,
    resource_name: &str,
    params: &DeleteParams,
) -> bool
where
    K: Clone + DeserializeOwned + Debug,
{
    match api.delete(resource_name, params).await {
        Ok(_) => true,
        Err(kube::Error::Api(err)) if err.code == 404 => true,
        Err(kube::Error::Api(err)) if err.code == 409 && params.preconditions.is_some() => {
            warn!(
                "skip deleting changed {} {}: {}",
                resource_kind, resource_name, err
            );
            false
        }
        Err(err) => {
            warn!("delete {} {} err {:?}", resource_kind, resource_name, err);
            false
        }
    }
}

async fn delete_resource_with_preconditions<K>(
    api: &Api<K>,
    resource_kind: &str,
    resource: &WorkerResourceIdentity,
) -> bool
where
    K: Clone + DeserializeOwned + Debug,
{
    delete_resource(
        api,
        resource_kind,
        &resource.name,
        &resource.delete_params(),
    )
    .await
}

async fn capture_worker_resource_target<K>(
    api: &Api<K>,
    resource_kind: &str,
    resource_name: &str,
) -> std::result::Result<Option<WorkerResourceTarget>, ()>
where
    K: Clone + DeserializeOwned + Debug + Resource,
{
    match api.get(resource_name).await {
        Ok(resource) => match WorkerResourceTarget::from_metadata(resource.meta()) {
            Some(target) => Ok(Some(target)),
            None => {
                warn!(
                    "failed to capture {} {} with incomplete metadata",
                    resource_kind, resource_name
                );
                Err(())
            }
        },
        Err(kube::Error::Api(err)) if err.code == 404 => Ok(None),
        Err(err) => {
            warn!(
                "failed to capture {} {} for cleanup: {}",
                resource_kind, resource_name, err
            );
            Err(())
        }
    }
}

async fn lookup_worker_resource_target<K>(
    api: &Api<K>,
    resource_kind: &str,
    target: &WorkerResourceTarget,
) -> WorkerResourceTargetLookup
where
    K: Clone + DeserializeOwned + Debug + Resource,
{
    match api.get(&target.name).await {
        Ok(resource) => {
            let Some(identity) = WorkerResourceIdentity::from_metadata(resource.meta()) else {
                warn!(
                    "failed to reconcile {} {} with incomplete metadata",
                    resource_kind, target.name
                );
                return WorkerResourceTargetLookup::Uncertain;
            };
            if identity.uid == target.uid {
                WorkerResourceTargetLookup::Current(identity)
            } else {
                WorkerResourceTargetLookup::Replaced
            }
        }
        Err(kube::Error::Api(err)) if err.code == 404 => WorkerResourceTargetLookup::Missing,
        Err(err) => {
            warn!(
                "failed to reconcile cleanup target {} {}: {}",
                resource_kind, target.name, err
            );
            WorkerResourceTargetLookup::Uncertain
        }
    }
}

async fn delete_resource_target<K>(
    api: &Api<K>,
    resource_kind: &str,
    target: &mut WorkerResourceTarget,
    version_policy: WorkerResourceVersionPolicy,
) -> bool
where
    K: Clone + DeserializeOwned + Debug + Resource,
{
    match lookup_worker_resource_target(api, resource_kind, target).await {
        WorkerResourceTargetLookup::Current(identity) => {
            if version_policy == WorkerResourceVersionPolicy::Captured
                && identity.resource_version != target.resource_version
            {
                warn!(
                    "defer deleting changed {} {} while cleaning uid {}",
                    resource_kind, target.name, target.uid;
                    "captured_resource_version" => &target.resource_version,
                    "current_resource_version" => &identity.resource_version,
                );
                target.resource_version = identity.resource_version;
                return false;
            }
            let identity = if version_policy == WorkerResourceVersionPolicy::Captured {
                target.identity()
            } else {
                identity
            };
            delete_resource_with_preconditions(api, resource_kind, &identity).await
        }
        WorkerResourceTargetLookup::Replaced => {
            warn!(
                "preserve replacement {} {} while cleaning uid {}",
                resource_kind, target.name, target.uid
            );
            false
        }
        WorkerResourceTargetLookup::Missing => true,
        WorkerResourceTargetLookup::Uncertain => false,
    }
}

async fn lookup_worker_resource<K>(
    api: &Api<K>,
    resource_kind: &str,
    resource_name: &str,
) -> WorkerResourceLookup
where
    K: Clone + DeserializeOwned + Debug,
{
    match api.get(resource_name).await {
        Ok(_) => WorkerResourceLookup::Present,
        Err(kube::Error::Api(err)) if err.code == 404 => WorkerResourceLookup::Missing,
        Err(err) => {
            warn!(
                "failed to reconcile {} {} after create error: {}",
                resource_kind, resource_name, err
            );
            WorkerResourceLookup::Uncertain
        }
    }
}

fn new_worker_sts_name(task_id: &str) -> String {
    format!("ldw-{}", task_id)
}

fn new_worker_svc_name(task_id: &str) -> String {
    format!("ldw-{}", task_id)
}

fn new_worker_pod_name(task_id: &str) -> String {
    format!("ldw-{}-0", task_id)
}

async fn get_proc_output(mut attached: AttachedProcess) -> String {
    let stdout = tokio_util::io::ReaderStream::new(attached.stdout().unwrap());
    let out = stdout
        .filter_map(|r| async { r.ok().and_then(|v| String::from_utf8(v.to_vec()).ok()) })
        .collect::<Vec<_>>()
        .await
        .join("");
    attached.join().await.unwrap();
    out
}

fn gen_default_shared_sts_configs() -> StsConfig {
    StsConfig {
        request_cpu: 4.0,
        request_memory: 15.0,
        limit_cpu: 4.0,
        limit_memory: 15.0,
        storage_size_gb: 64,
        worker_num: 1,
        ..Default::default()
    }
}

fn gen_default_sts_configs() -> HashMap<usize, StsConfig> {
    // In order to let the load data worker pod exclusively occupy the node of the
    // node group, we use one-half of the node's CPU number as the request.
    let large_data_request_cpu = LARGE_DATA_LOAD_DATA_WORKER_NODE_GROUP_CPU_NUM / 2.0 + 1.0;
    let sts_configs_list = vec![
        StsConfig {
            min_data_size_gb: 500,
            request_cpu: large_data_request_cpu,
            limit_cpu: LARGE_DATA_LOAD_DATA_WORKER_NODE_GROUP_CPU_NUM,
            node_group: LARGE_DATA_LOAD_DATA_WORKER_NODE_GROUP_NAME.to_string(),
            worker_num: 16,
            ..Default::default()
        },
        StsConfig {
            min_data_size_gb: 100,
            request_cpu: 14.0,
            limit_cpu: 14.0,
            worker_num: 4,
            ..Default::default()
        },
        StsConfig {
            min_data_size_gb: 50,
            request_cpu: 7.0,
            limit_cpu: 7.0,
            worker_num: 1,
            ..Default::default()
        },
        StsConfig {
            min_data_size_gb: 10,
            request_cpu: 3.5,
            limit_cpu: 3.5,
            worker_num: 1,
            ..Default::default()
        },
        StsConfig {
            min_data_size_gb: 1,
            request_cpu: 2.0,
            limit_cpu: 2.0,
            worker_num: 1,
            ..Default::default()
        },
        StsConfig {
            min_data_size_gb: 0,
            request_cpu: 1.0,
            limit_cpu: 1.0,
            worker_num: 1,
            ..Default::default()
        },
    ];
    let sts_configs_map: HashMap<_, _> = sts_configs_list
        .into_iter()
        .map(|c| (c.min_data_size_gb, c))
        .collect();
    sts_configs_map
}

fn get_sts_config(data_size_gb: usize, config: &WorkerScalerConfig) -> StsConfig {
    let mut sts_config = find_sts_config(data_size_gb, config);
    if sts_config.storage_size_gb == 0 {
        sts_config.storage_size_gb = data_size_gb / sts_config.worker_num * 3;
    }
    sts_config.storage_size_gb = config.worker_min_storage_gb.max(sts_config.storage_size_gb);

    sts_config.request_cpu = config.worker_max_cores.min(sts_config.request_cpu);
    if sts_config.request_memory == 0.0 {
        sts_config.request_memory = sts_config.request_cpu * 4.0;
    }
    if sts_config.limit_memory == 0.0 {
        sts_config.limit_memory = sts_config.limit_cpu * 4.0;
    }
    sts_config
}

fn get_shared_sts_config(config: &WorkerScalerConfig) -> StsConfig {
    let Some(mut sts_config) = config.shared_sts_config.clone() else {
        return gen_default_shared_sts_configs();
    };

    sts_config.request_cpu = config.worker_max_cores.min(sts_config.request_cpu);
    if sts_config.request_memory == 0.0 {
        sts_config.request_memory = sts_config.request_cpu * 4.0;
    }
    if sts_config.limit_memory == 0.0 {
        sts_config.limit_memory = sts_config.limit_cpu * 4.0;
    }
    sts_config
}

fn find_sts_config(data_size_gb: usize, config: &WorkerScalerConfig) -> StsConfig {
    let index = config
        .sts_configs
        .partition_point(|c| c.min_data_size_gb <= data_size_gb);
    config.sts_configs[index - 1].clone()
}

#[cfg(test)]
mod tests {
    use std::{
        convert::Infallible,
        sync::{
            Arc, Barrier, Mutex,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use http::{Method, Request, Response, StatusCode};
    use hyper::{Body, body::to_bytes};
    use k8s_openapi::{
        api::{
            apps::v1::StatefulSet,
            core::v1::{PersistentVolumeClaim, Pod, PodCondition},
        },
        apimachinery::pkg::apis::meta::v1::Time,
    };
    use kube::{Api, Client as KubeClient};
    use load_data::task::LoadTaskStates;
    use rand::prelude::*;
    use security::SecurityManager;
    use serde_json::{Value, json};
    use tikv_util::box_err;
    use tokio::sync::RwLock;
    use tower::service_fn;

    use crate::worker_scaler::{
        DEFAULT_NAMESPACE, SharedWorkerPod, StsConfig, WORKER_SCALER_QUERY_FAILURES_LIMIT,
        WaitWorkerPodReadyError, WorkerCreationCleanupMode, WorkerPod, WorkerResourceCleanupResult,
        WorkerResourceLookup, WorkerScaler, WorkerScalerConfig, WorkerScalerCore,
        create_error_cleanup_mode, find_sts_config, gen_default_shared_sts_configs,
        gen_default_sts_configs, get_shared_sts_config, is_resource_older_than,
        is_worker_pod_ready, lookup_worker_resource, new_worker_pod_name, new_worker_sts_name,
        new_worker_svc_name, parse_task_id_by_pod_name, parse_task_id_by_pvc_name,
        parse_worker_pod_name_by_pvc_name, shared_desired_replicas,
    };

    #[derive(Clone, Debug)]
    struct RecordedKubeRequest {
        method: Method,
        uri: String,
        body: Vec<u8>,
    }

    fn json_response(status: StatusCode, body: Value) -> Response<Body> {
        Response::builder()
            .status(status)
            .body(Body::from(serde_json::to_vec(&body).unwrap()))
            .unwrap()
    }

    fn success_status_response() -> Response<Body> {
        json_response(
            StatusCode::OK,
            json!({
                "apiVersion": "v1",
                "kind": "Status",
                "status": "Success",
                "code": 200,
            }),
        )
    }

    fn error_status_response(status: StatusCode) -> Response<Body> {
        json_response(
            status,
            json!({
                "apiVersion": "v1",
                "kind": "Status",
                "status": "Failure",
                "reason": status.canonical_reason().unwrap_or("Error"),
                "message": "mock kubernetes error",
                "code": status.as_u16(),
            }),
        )
    }

    fn worker_resource_json(
        api_version: &str,
        kind: &str,
        name: &str,
        uid: &str,
        resource_version: &str,
        creation_timestamp: chrono::DateTime<chrono::Utc>,
    ) -> Value {
        json!({
            "apiVersion": api_version,
            "kind": kind,
            "metadata": {
                "name": name,
                "uid": uid,
                "resourceVersion": resource_version,
                "creationTimestamp": creation_timestamp.to_rfc3339(),
            },
        })
    }

    fn stale_sts_json(task_id: &str, uid: &str, resource_version: &str) -> Value {
        let mut sts = worker_resource_json(
            "apps/v1",
            "StatefulSet",
            &new_worker_sts_name(task_id),
            uid,
            resource_version,
            chrono::Utc::now() - chrono::Duration::seconds(601),
        );
        sts["status"] = json!({
            "replicas": 1,
            "readyReplicas": 0,
        });
        sts
    }

    fn service_json(
        task_id: &str,
        uid: &str,
        resource_version: &str,
        age: chrono::Duration,
    ) -> Value {
        worker_resource_json(
            "v1",
            "Service",
            &new_worker_svc_name(task_id),
            uid,
            resource_version,
            chrono::Utc::now() - age,
        )
    }

    fn pvc_json(
        task_id: &str,
        uid: &str,
        resource_version: &str,
        pvc_template_name: &str,
    ) -> Value {
        pvc_json_with_ordinal(task_id, uid, resource_version, pvc_template_name, 0)
    }

    fn pvc_json_with_ordinal(
        task_id: &str,
        uid: &str,
        resource_version: &str,
        pvc_template_name: &str,
        ordinal: usize,
    ) -> Value {
        worker_resource_json(
            "v1",
            "PersistentVolumeClaim",
            &new_worker_pvc_name_with_ordinal(pvc_template_name, task_id, ordinal),
            uid,
            resource_version,
            chrono::Utc::now() - chrono::Duration::seconds(601),
        )
    }

    fn pvc_list_json(items: Vec<Value>) -> Value {
        json!({
            "apiVersion": "v1",
            "kind": "PersistentVolumeClaimList",
            "metadata": {
                "resourceVersion": "1",
            },
            "items": items,
        })
    }

    fn running_pod_json(task_id: &str) -> Value {
        running_pod_json_with_name(&new_worker_pod_name(task_id))
    }

    fn running_pod_json_with_name(pod_name: &str) -> Value {
        running_pod_json_with_name_and_sts_uid(pod_name, "sts-uid")
    }

    fn running_pod_json_with_name_and_sts_uid(pod_name: &str, sts_uid: &str) -> Value {
        let sts_name = pod_name.strip_suffix("-0").unwrap_or(pod_name);
        json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": pod_name,
                "ownerReferences": [{
                    "apiVersion": "apps/v1",
                    "controller": true,
                    "kind": "StatefulSet",
                    "name": sts_name,
                    "uid": sts_uid,
                }],
            },
            "status": {
                "phase": "Running",
                "conditions": [{
                    "status": "True",
                    "type": "Ready",
                }],
            },
        })
    }

    fn new_mock_worker_scaler<F>(
        responder: F,
    ) -> (WorkerScaler, Arc<Mutex<Vec<RecordedKubeRequest>>>)
    where
        F: Fn(&RecordedKubeRequest) -> Response<Body> + Send + Sync + 'static,
    {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let recorded_requests = requests.clone();
        let responder = Arc::new(responder);
        let service = service_fn(move |request: Request<Body>| {
            let requests = recorded_requests.clone();
            let responder = responder.clone();
            async move {
                let method = request.method().clone();
                let uri = request.uri().to_string();
                let body = to_bytes(request.into_body()).await.unwrap().to_vec();
                let request = RecordedKubeRequest { method, uri, body };
                requests.lock().unwrap().push(request.clone());
                Ok::<_, Infallible>(responder(&request))
            }
        });
        let client = KubeClient::new(service, DEFAULT_NAMESPACE);
        let security_mgr = Arc::new(SecurityManager::default());
        let worker_scaler = WorkerScaler {
            core: Arc::new(WorkerScalerCore {
                sts_template: StatefulSet::default(),
                svc_api: Api::namespaced(client.clone(), DEFAULT_NAMESPACE),
                sts_api: Api::namespaced(client.clone(), DEFAULT_NAMESPACE),
                pvc_api: Api::<PersistentVolumeClaim>::namespaced(
                    client.clone(),
                    DEFAULT_NAMESPACE,
                ),
                pod_api: Api::namespaced(client, DEFAULT_NAMESPACE),
                config: WorkerScalerConfig::default(),
                cluster_id: 1,
                in_k8s: false,
                http_client: security_mgr.http_client(hyper::Client::builder()).unwrap(),
                pods_map: Default::default(),
                shared_pods: Default::default(),
                shared_task_map: Default::default(),
                security_mgr,
            }),
        };
        (worker_scaler, requests)
    }

    fn new_worker_pvc_name(pvc_template_name: &str, task_id: &str) -> String {
        new_worker_pvc_name_with_ordinal(pvc_template_name, task_id, 0)
    }

    fn new_worker_pvc_name_with_ordinal(
        pvc_template_name: &str,
        task_id: &str,
        ordinal: usize,
    ) -> String {
        format!("{}-ldw-{}-{}", pvc_template_name, task_id, ordinal)
    }

    #[test]
    fn test_worker_pod_update() {
        let mut pod = Pod::default();
        let task_id = "taskid-1-0";
        let pod_name = new_worker_pod_name(task_id);
        pod.metadata.name = Some(pod_name.clone());
        pod.status = Some(Default::default());
        let status = pod.status.as_mut().unwrap();
        status.pod_ip = Some("127.0.0.1".to_string());
        let now = chrono::Utc::now();
        let now_ts = now.timestamp();
        status.conditions = Some(vec![PodCondition {
            last_transition_time: Some(Time(now)),
            message: Some("pod has been ready".to_string()),
            reason: Some("PodReady".to_string()),
            status: "True".to_string(),
            type_: "Ready".to_string(),
            ..Default::default()
        }]);

        let mut worker_pod = WorkerPod::new(pod_name.clone());
        worker_pod.init(task_id, &pod);
        assert_eq!(worker_pod.started_at, now_ts);
        assert_eq!(worker_pod.updated_at, now_ts);
        assert_eq!(worker_pod.svc_name, new_worker_svc_name(task_id));

        // worker pod is not canceled if no task states and pod don't warn up.
        worker_pod.update_task_states(None, now_ts + 40, 50, 150, 50, 200);
        assert!(!worker_pod.cleanup);

        // worker pod is not canceled if no task states and expired,
        // and retry retry count is less than the limit
        for _i in 0..WORKER_SCALER_QUERY_FAILURES_LIMIT {
            worker_pod.update_task_states(None, now_ts + 100, 50, 150, 50, 200);
            assert!(!worker_pod.cleanup);
        }

        // worker pod is canceled if no task states and pod warn up.
        worker_pod.update_task_states(None, now_ts + 100, 50, 150, 50, 200);
        assert!(worker_pod.cleanup);

        // worker pod is canceled if task is empty and expired.
        worker_pod = WorkerPod::new(pod_name.clone());
        worker_pod.init(task_id, &pod);
        worker_pod.update_task_states(Some(vec![]), now_ts + 100, 50, 150, 50, 200);
        assert!(worker_pod.cleanup);

        // worker pod is canceled if task is canceled.
        let mut task_states = LoadTaskStates::default();
        task_states.canceled = true;
        worker_pod = WorkerPod::new(pod_name.clone());
        worker_pod.init(task_id, &pod);
        worker_pod.update_task_states(
            Some(vec![task_states.clone()]),
            now_ts + 100,
            50,
            150,
            50,
            300,
        );
        assert!(!worker_pod.cleanup);
        worker_pod.update_task_states(Some(vec![task_states]), now_ts + 260, 50, 150, 50, 300);
        assert!(worker_pod.cleanup);

        // worker pod is canceled if task is finished and canceled, expired after
        // finish time.
        let mut task_states = LoadTaskStates::default();
        task_states.finished = true;
        task_states.canceled = true;
        worker_pod = WorkerPod::new(pod_name.clone());
        worker_pod.init(task_id, &pod);
        worker_pod.update_task_states(
            Some(vec![task_states.clone()]),
            now_ts + 120,
            50,
            200,
            100,
            300,
        );
        // worker pod is not canceled if task finished duration not exceed expire time.
        assert!(!worker_pod.cleanup);
        worker_pod.update_task_states(Some(vec![task_states]), now_ts + 240, 50, 200, 100, 300);
        // worker pod is canceled if task finished duration exceed expire time.
        assert!(worker_pod.cleanup);

        // worker pod is canceled if not finished and no progress for a long time.
        worker_pod = WorkerPod::new(pod_name);
        worker_pod.init(task_id, &pod);
        task_states = LoadTaskStates::default();
        task_states.created_files = 1;
        worker_pod.update_task_states(
            Some(vec![task_states.clone()]),
            now_ts + 100,
            50,
            200,
            100,
            300,
        );
        assert_eq!(worker_pod.created_files, 1);
        assert_eq!(worker_pod.updated_at, now_ts + 100);
        assert!(!worker_pod.cleanup);
        task_states.created_files = 2;
        worker_pod.update_task_states(
            Some(vec![task_states.clone()]),
            now_ts + 180,
            50,
            150,
            100,
            300,
        );
        assert_eq!(worker_pod.created_files, 2);
        assert_eq!(worker_pod.updated_at, now_ts + 180);
        assert!(!worker_pod.cleanup);
        worker_pod.update_task_states(Some(vec![task_states]), now_ts + 500, 50, 150, 100, 300);
        assert_eq!(worker_pod.created_files, 2);
        assert_eq!(worker_pod.updated_at, now_ts + 180);
        assert!(worker_pod.cleanup);
    }

    #[test]
    fn test_worker_pod_init_ready_without_transition_time() {
        let task_id = "1-task-ready-without-time-0";
        let pod_name = new_worker_pod_name(task_id);
        let pod: Pod = serde_json::from_value(running_pod_json_with_name(&pod_name)).unwrap();
        let before_init = chrono::Utc::now().timestamp();
        let mut worker_pod = WorkerPod::new(pod_name);

        worker_pod.init(task_id, &pod);

        assert!(worker_pod.started_at >= before_init);
        assert_eq!(worker_pod.updated_at, worker_pod.started_at);
        assert_eq!(worker_pod.svc_name, new_worker_svc_name(task_id));
    }

    #[test]
    fn test_operation_claim_rejects_stale_completion() {
        let mut worker_pod = WorkerPod::new("worker".to_string());
        let first_creation = worker_pod.mark_creation_started();
        worker_pod.mark_creation_finished(first_creation);

        let second_creation = worker_pod.mark_creation_started();
        worker_pod.mark_creation_finished(first_creation);
        assert!(worker_pod.is_creating_with(second_creation));
        worker_pod.mark_creation_finished(second_creation);

        let cleanup = worker_pod.try_mark_cleanup_started().unwrap();
        worker_pod.mark_cleanup_finished(first_creation);
        assert!(worker_pod.is_cleaning_with(cleanup));
        worker_pod.mark_cleanup_finished(cleanup);
        assert!(!worker_pod.is_cleaning());
    }

    #[test]
    fn test_shared_worker_pod_idle_task_count() {
        let mut shared_pod = SharedWorkerPod::default();
        let now_ts = chrono::Utc::now().timestamp();

        let mut running = LoadTaskStates::default();
        running.task_id = "task-running".to_string();
        let mut finished = LoadTaskStates::default();
        finished.task_id = "task-finished".to_string();
        finished.finished = true;
        let mut canceled = LoadTaskStates::default();
        canceled.task_id = "task-canceled".to_string();
        canceled.canceled = true;

        shared_pod.update_tasks(&[running, finished, canceled], now_ts);
        assert_eq!(shared_pod.running_tasks, 1);
        assert_eq!(shared_pod.idle_tasks, 2);
    }

    #[test]
    fn test_can_scale_down_shared_pod() {
        let now_ts = chrono::Utc::now().timestamp();
        let idle_expire = 60;

        let running_task_pod = SharedWorkerPod {
            running_tasks: 1,
            idle_tasks: 0,
            is_running: true,
            last_active_at: now_ts - 600,
            ..Default::default()
        };
        assert!(!WorkerScaler::can_scale_down_shared_pod(
            &running_task_pod,
            now_ts,
            idle_expire
        ));

        let idle_task_pod = SharedWorkerPod {
            running_tasks: 0,
            idle_tasks: 1,
            is_running: true,
            last_active_at: now_ts - 600,
            ..Default::default()
        };
        assert!(!WorkerScaler::can_scale_down_shared_pod(
            &idle_task_pod,
            now_ts,
            idle_expire
        ));

        let warming_pod = SharedWorkerPod {
            running_tasks: 0,
            idle_tasks: 0,
            is_running: true,
            last_active_at: now_ts,
            ..Default::default()
        };
        assert!(!WorkerScaler::can_scale_down_shared_pod(
            &warming_pod,
            now_ts,
            idle_expire
        ));

        let ready_to_scale_down_pod = SharedWorkerPod {
            running_tasks: 0,
            idle_tasks: 0,
            is_running: true,
            last_active_at: now_ts - 600,
            ..Default::default()
        };
        assert!(WorkerScaler::can_scale_down_shared_pod(
            &ready_to_scale_down_pod,
            now_ts,
            idle_expire
        ));

        let not_running_pod = SharedWorkerPod {
            running_tasks: 0,
            idle_tasks: 0,
            is_running: false,
            ..Default::default()
        };
        assert!(!WorkerScaler::can_scale_down_shared_pod(
            &not_running_pod,
            now_ts,
            idle_expire
        ));
    }

    #[test]
    fn test_normalize_shared_pool_config_allows_zero_min_replicas() {
        let mut config = WorkerScalerConfig {
            shared_min_replicas: 0,
            shared_max_replicas: 64,
            ..Default::default()
        };

        config.normalize_shared_pool_config();

        assert_eq!(config.shared_min_replicas, 0);
        assert_eq!(config.shared_max_replicas, 64);
    }

    #[test]
    fn test_normalize_shared_pool_config_keeps_scale_up_possible() {
        let mut config = WorkerScalerConfig {
            shared_min_replicas: 0,
            shared_max_replicas: 0,
            ..Default::default()
        };

        config.normalize_shared_pool_config();

        assert_eq!(config.shared_min_replicas, 0);
        assert_eq!(config.shared_max_replicas, 1);
    }

    #[test]
    fn test_shared_desired_replicas_allows_scale_to_zero() {
        let mut config = WorkerScalerConfig {
            shared_min_replicas: 0,
            shared_max_replicas: 64,
            shared_scale_up_tasks_per_pod: 16,
            ..Default::default()
        };
        config.normalize_shared_pool_config();

        assert_eq!(shared_desired_replicas(&config, 0), 0);
        assert_eq!(shared_desired_replicas(&config, 1), 1);
        assert_eq!(shared_desired_replicas(&config, 16), 1);
        assert_eq!(shared_desired_replicas(&config, 17), 2);
    }

    #[test]
    fn test_shared_desired_replicas_defaults_to_scale_to_zero() {
        let mut config = WorkerScalerConfig::default();
        config.normalize_shared_pool_config();

        assert_eq!(shared_desired_replicas(&config, 0), 0);
        assert_eq!(shared_desired_replicas(&config, 1), 1);
    }

    #[test]
    fn test_shared_desired_replicas_supports_configured_warm_pool() {
        let mut config = WorkerScalerConfig {
            shared_min_replicas: 1,
            ..Default::default()
        };
        config.normalize_shared_pool_config();

        assert_eq!(shared_desired_replicas(&config, 0), 1);
        assert_eq!(shared_desired_replicas(&config, 1), 1);
    }

    #[test]
    fn test_parse_task_id() {
        let task_ids = vec!["1-taskid-1-0", "1-taskid-1--0"];
        for task_id in task_ids {
            let pvc_template_name = "data0";
            let pod_name = new_worker_pod_name(task_id);
            let pvc_name = new_worker_pvc_name(pvc_template_name, task_id);
            assert_eq!(task_id, parse_task_id_by_pod_name(pod_name.as_str()));
            assert_eq!(task_id, parse_task_id_by_pvc_name(pvc_name.as_str()));
            assert_eq!(
                Some(pod_name),
                parse_worker_pod_name_by_pvc_name(pvc_name.as_str())
            );
        }
    }

    #[test]
    fn test_is_resource_older_than() {
        let now = chrono::Utc::now();
        let old = Time(now - chrono::Duration::seconds(601));
        let fresh = Time(now - chrono::Duration::seconds(10));

        assert!(is_resource_older_than(
            Some(&old),
            now,
            std::time::Duration::from_secs(600)
        ));
        assert!(!is_resource_older_than(
            Some(&fresh),
            now,
            std::time::Duration::from_secs(600)
        ));
        assert!(!is_resource_older_than(
            None,
            now,
            std::time::Duration::from_secs(600)
        ));
    }

    #[test]
    fn test_worker_pod_ready_requires_ready_condition() {
        let mut pod = Pod {
            status: Some(Default::default()),
            ..Default::default()
        };
        pod.status.as_mut().unwrap().phase = Some("Running".to_string());
        assert!(!is_worker_pod_ready(&pod));

        pod.status.as_mut().unwrap().conditions = Some(vec![PodCondition {
            status: "False".to_string(),
            type_: "Ready".to_string(),
            ..Default::default()
        }]);
        assert!(!is_worker_pod_ready(&pod));

        pod.status.as_mut().unwrap().conditions.as_mut().unwrap()[0].status = "True".to_string();
        assert!(is_worker_pod_ready(&pod));

        pod.metadata.deletion_timestamp = Some(Time(chrono::Utc::now()));
        assert!(!is_worker_pod_ready(&pod));
    }

    #[tokio::test]
    async fn test_orphan_cleanup_preserves_pvc_for_existing_sts() {
        let task_id = "1-task-0-0";
        let (worker_scaler, requests) =
            new_mock_worker_scaler(move |request| match request.method {
                Method::GET if request.uri.contains("/persistentvolumeclaims") => json_response(
                    StatusCode::OK,
                    pvc_list_json(vec![pvc_json(task_id, "pvc-uid", "pvc-rv", "worker0")]),
                ),
                Method::GET if request.uri.contains("/statefulsets/") => {
                    json_response(StatusCode::OK, stale_sts_json(task_id, "sts-uid", "sts-rv"))
                }
                _ => panic!("unexpected kubernetes request: {:?}", request),
            });

        worker_scaler.clean_up_orphan_pvcs().await;

        assert!(
            requests
                .lock()
                .unwrap()
                .iter()
                .all(|request| request.method != Method::DELETE)
        );
    }

    #[tokio::test]
    async fn test_orphan_cleanup_preserves_pvc_for_existing_matching_pod() {
        let task_id = "1-task-0-1";
        let pod_name = format!("{}-1", new_worker_sts_name(task_id));
        let expected_pod_uri = format!("/pods/{}", pod_name);
        let response_pod_name = pod_name.clone();
        let (worker_scaler, requests) =
            new_mock_worker_scaler(move |request| match request.method {
                Method::GET if request.uri.contains("/persistentvolumeclaims") => json_response(
                    StatusCode::OK,
                    pvc_list_json(vec![pvc_json_with_ordinal(
                        task_id, "pvc-uid", "pvc-rv", "worker0", 1,
                    )]),
                ),
                Method::GET if request.uri.contains("/statefulsets/") => {
                    error_status_response(StatusCode::NOT_FOUND)
                }
                Method::GET if request.uri.contains(&expected_pod_uri) => json_response(
                    StatusCode::OK,
                    running_pod_json_with_name(&response_pod_name),
                ),
                _ => panic!("unexpected kubernetes request: {:?}", request),
            });

        worker_scaler.clean_up_orphan_pvcs().await;

        assert!(
            requests
                .lock()
                .unwrap()
                .iter()
                .all(|request| request.method != Method::DELETE)
        );
    }

    #[tokio::test]
    async fn test_orphan_cleanup_deletes_old_pvc_after_worker_resources_are_absent() {
        let task_id = "1-task-0-2";
        let (worker_scaler, requests) =
            new_mock_worker_scaler(move |request| match request.method {
                Method::GET if request.uri.contains("/persistentvolumeclaims") => json_response(
                    StatusCode::OK,
                    pvc_list_json(vec![pvc_json(task_id, "pvc-uid", "pvc-rv", "worker0")]),
                ),
                Method::GET
                    if request.uri.contains("/statefulsets/") || request.uri.contains("/pods/") =>
                {
                    error_status_response(StatusCode::NOT_FOUND)
                }
                Method::DELETE if request.uri.contains("/persistentvolumeclaims/") => {
                    success_status_response()
                }
                _ => panic!("unexpected kubernetes request: {:?}", request),
            });

        worker_scaler.clean_up_orphan_pvcs().await;

        let requests = requests.lock().unwrap();
        let delete_request = requests
            .iter()
            .find(|request| request.method == Method::DELETE)
            .unwrap();
        let body: Value = serde_json::from_slice(&delete_request.body).unwrap();
        assert_eq!(body["preconditions"]["uid"], "pvc-uid");
        assert_eq!(body["preconditions"]["resourceVersion"], "pvc-rv");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_orphan_cleanup_claim_blocks_worker_creation() {
        let task_id = "1-task-0-3";
        let cleanup_entered = Arc::new(Barrier::new(2));
        let responder_cleanup_entered = cleanup_entered.clone();
        let cleanup_release = Arc::new(Barrier::new(2));
        let responder_cleanup_release = cleanup_release.clone();
        let (worker_scaler, _) = new_mock_worker_scaler(move |request| match request.method {
            Method::GET if request.uri.contains("/persistentvolumeclaims") => json_response(
                StatusCode::OK,
                pvc_list_json(vec![pvc_json(task_id, "pvc-uid", "pvc-rv", "worker0")]),
            ),
            Method::GET if request.uri.contains("/statefulsets/") => {
                responder_cleanup_entered.wait();
                responder_cleanup_release.wait();
                error_status_response(StatusCode::NOT_FOUND)
            }
            Method::GET if request.uri.contains("/pods/") => {
                error_status_response(StatusCode::NOT_FOUND)
            }
            Method::DELETE if request.uri.contains("/persistentvolumeclaims/") => {
                success_status_response()
            }
            _ => panic!("unexpected kubernetes request: {:?}", request),
        });

        let cleanup_scaler = worker_scaler.clone();
        let cleanup_task = tokio::spawn(async move {
            cleanup_scaler.clean_up_orphan_pvcs().await;
        });
        cleanup_entered.wait();

        assert!(worker_scaler.create_worker(task_id, 1).await.is_err());

        cleanup_release.wait();
        cleanup_task.await.unwrap();
        assert!(!worker_scaler.pods_map.contains_key(task_id));
    }

    #[tokio::test]
    async fn test_background_reconciliation_keeps_active_creation_claim() {
        let task_id = "1-task-0-4";
        let (worker_scaler, _) =
            new_mock_worker_scaler(|request| panic!("unexpected request: {:?}", request));
        let mut worker_pod = WorkerPod::new(new_worker_pod_name(task_id));
        let creation_token = worker_pod.mark_creation_started();
        let worker_pod = Arc::new(RwLock::new(worker_pod));
        worker_scaler
            .pods_map
            .insert(task_id.to_string(), worker_pod.clone());

        worker_scaler.maybe_clean_up(task_id).await;

        assert!(worker_pod.read().await.is_creating_with(creation_token));
    }

    #[tokio::test]
    async fn test_background_reconciliation_rejects_pod_from_old_sts_generation() {
        let task_id = "1-task-0-5";
        let pod_name = new_worker_pod_name(task_id);
        let expected_pod_path = format!("/pods/{}", pod_name);
        let (worker_scaler, requests) =
            new_mock_worker_scaler(move |request| match request.method {
                Method::GET if request.uri.contains(&expected_pod_path) => json_response(
                    StatusCode::OK,
                    running_pod_json_with_name_and_sts_uid(&pod_name, "old-sts-uid"),
                ),
                Method::GET if request.uri.contains("/statefulsets/") => json_response(
                    StatusCode::OK,
                    stale_sts_json(task_id, "current-sts-uid", "sts-rv"),
                ),
                _ => panic!("unexpected request: {:?}", request),
            });
        worker_scaler.pods_map.insert(
            task_id.to_string(),
            Arc::new(RwLock::new(WorkerPod::new(new_worker_pod_name(task_id)))),
        );

        worker_scaler.maybe_clean_up(task_id).await;

        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(requests.iter().all(|request| {
            !request.uri.contains("/services/") && request.method != Method::POST
        }));
    }

    #[tokio::test]
    async fn test_failed_worker_creation_retains_placeholder_when_delete_fails() {
        let task_id = "1-task-1-0";
        let (worker_scaler, requests) =
            new_mock_worker_scaler(move |request| match request.method {
                Method::GET if request.uri.contains("/pods/") => {
                    error_status_response(StatusCode::NOT_FOUND)
                }
                Method::GET if request.uri.contains("/statefulsets/") => {
                    json_response(StatusCode::OK, stale_sts_json(task_id, "sts-uid", "sts-rv"))
                }
                Method::GET if request.uri.contains("/services/") => json_response(
                    StatusCode::OK,
                    service_json(task_id, "svc-uid", "svc-rv", chrono::Duration::seconds(601)),
                ),
                Method::GET if request.uri.contains("/persistentvolumeclaims") => {
                    json_response(StatusCode::OK, pvc_list_json(vec![]))
                }
                Method::DELETE if request.uri.contains("/statefulsets/") => {
                    error_status_response(StatusCode::INTERNAL_SERVER_ERROR)
                }
                _ => panic!("unexpected kubernetes request: {:?}", request),
            });
        let worker_pod = Arc::new(RwLock::new(WorkerPod::new(new_worker_pod_name(task_id))));
        let creation_token = worker_pod.write().await.mark_creation_started();
        worker_scaler
            .pods_map
            .insert(task_id.to_string(), worker_pod.clone());

        worker_scaler
            .clean_up_failed_worker_creation(
                task_id,
                &worker_pod,
                creation_token,
                WorkerCreationCleanupMode::CheckStaleResources,
            )
            .await;

        assert!(worker_scaler.is_current_worker(task_id, &worker_pod));
        assert!(!worker_pod.read().await.is_creating());
        let requests = requests.lock().unwrap();
        assert!(requests.iter().any(|request| {
            request.method == Method::DELETE && request.uri.contains("/statefulsets/")
        }));
        assert!(!requests.iter().any(|request| {
            request.method == Method::DELETE && request.uri.contains("/services/")
        }));
    }

    #[tokio::test]
    async fn test_stale_cleanup_uses_delete_preconditions() {
        let task_id = "1-task-2-0";
        let sts_get_count = Arc::new(AtomicUsize::new(0));
        let responder_sts_get_count = sts_get_count.clone();
        let (worker_scaler, requests) =
            new_mock_worker_scaler(move |request| match request.method {
                Method::GET if request.uri.contains("/pods/") => {
                    error_status_response(StatusCode::NOT_FOUND)
                }
                Method::GET if request.uri.contains("/statefulsets/") => {
                    if responder_sts_get_count.fetch_add(1, Ordering::SeqCst) == 0 {
                        json_response(StatusCode::OK, stale_sts_json(task_id, "sts-uid", "sts-rv"))
                    } else {
                        error_status_response(StatusCode::NOT_FOUND)
                    }
                }
                Method::GET if request.uri.contains("/services/") => json_response(
                    StatusCode::OK,
                    service_json(task_id, "svc-uid", "svc-rv", chrono::Duration::seconds(601)),
                ),
                Method::GET if request.uri.contains("/persistentvolumeclaims") => json_response(
                    StatusCode::OK,
                    pvc_list_json(vec![pvc_json(task_id, "pvc-uid", "pvc-rv", "worker0")]),
                ),
                Method::DELETE => success_status_response(),
                _ => panic!("unexpected kubernetes request: {:?}", request),
            });

        let result = worker_scaler
            .maybe_clean_up_stale_worker_resources(task_id, std::time::Duration::from_secs(600))
            .await;

        assert_eq!(result, WorkerResourceCleanupResult::Complete);
        let requests = requests.lock().unwrap();
        let delete_requests: Vec<_> = requests
            .iter()
            .filter(|request| request.method == Method::DELETE)
            .collect();
        assert_eq!(delete_requests.len(), 3);
        for request in delete_requests {
            let body: Value = serde_json::from_slice(&request.body).unwrap();
            let expected = if request.uri.contains("/statefulsets/") {
                ("sts-uid", "sts-rv")
            } else if request.uri.contains("/persistentvolumeclaims/") {
                ("pvc-uid", "pvc-rv")
            } else {
                ("svc-uid", "svc-rv")
            };
            assert_eq!(body["preconditions"]["uid"], expected.0);
            assert_eq!(body["preconditions"]["resourceVersion"], expected.1);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_cleanup_claim_blocks_retry_on_same_placeholder() {
        let task_id = "1-task-2-1";
        let cleanup_entered = Arc::new(Barrier::new(2));
        let responder_cleanup_entered = cleanup_entered.clone();
        let cleanup_release = Arc::new(Barrier::new(2));
        let responder_cleanup_release = cleanup_release.clone();
        let (worker_scaler, _) = new_mock_worker_scaler(move |request| match request.method {
            Method::GET if request.uri.contains("/pods/") => {
                responder_cleanup_entered.wait();
                responder_cleanup_release.wait();
                json_response(StatusCode::OK, running_pod_json(task_id))
            }
            _ => panic!("unexpected request: {:?}", request),
        });
        let worker_pod = Arc::new(RwLock::new(WorkerPod::new(new_worker_pod_name(task_id))));
        worker_scaler
            .pods_map
            .insert(task_id.to_string(), worker_pod.clone());

        let cleanup_scaler = worker_scaler.clone();
        let cleanup_worker_pod = worker_pod.clone();
        let cleanup_task = tokio::spawn(async move {
            cleanup_scaler
                .maybe_retry_failed_worker_creation_cleanup(task_id, &cleanup_worker_pod)
                .await;
        });
        cleanup_entered.wait();
        assert!(worker_scaler.create_worker(task_id, 1).await.is_err());
        assert!(worker_scaler.is_current_worker(task_id, &worker_pod));
        assert!(worker_pod.read().await.is_cleaning());
        cleanup_release.wait();
        cleanup_task.await.unwrap();
        assert!(!worker_pod.read().await.is_cleaning());
    }

    #[tokio::test]
    async fn test_normal_cleanup_stops_when_sts_delete_fails() {
        let task_id = "1-task-2-2";
        let (worker_scaler, requests) =
            new_mock_worker_scaler(move |request| match request.method {
                Method::GET if request.uri.contains("/statefulsets/") => {
                    json_response(StatusCode::OK, stale_sts_json(task_id, "sts-uid", "sts-rv"))
                }
                Method::GET if request.uri.contains("/services/") => json_response(
                    StatusCode::OK,
                    service_json(task_id, "svc-uid", "svc-rv", chrono::Duration::seconds(601)),
                ),
                Method::GET if request.uri.contains("/persistentvolumeclaims") => json_response(
                    StatusCode::OK,
                    pvc_list_json(vec![pvc_json(task_id, "pvc-uid", "pvc-rv", "worker0")]),
                ),
                Method::DELETE if request.uri.contains("/statefulsets/") => {
                    error_status_response(StatusCode::INTERNAL_SERVER_ERROR)
                }
                _ => panic!("unexpected kubernetes request: {:?}", request),
            });
        let worker_pod = Arc::new(RwLock::new(WorkerPod::new(new_worker_pod_name(task_id))));
        worker_scaler
            .pods_map
            .insert(task_id.to_string(), worker_pod.clone());

        worker_scaler.clean_up_task(task_id).await;

        assert!(worker_scaler.is_current_worker(task_id, &worker_pod));
        let worker_pod = worker_pod.read().await;
        assert!(worker_pod.cleanup);
        assert!(!worker_pod.is_cleaning());
        assert!(worker_pod.cleanup_targets.is_some());
        drop(worker_pod);
        let requests = requests.lock().unwrap();
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.method == Method::DELETE)
                .count(),
            1
        );
        assert!(!requests.iter().any(|request| {
            request.method == Method::DELETE
                && (request.uri.contains("/services/")
                    || request.uri.contains("/persistentvolumeclaims/"))
        }));
    }

    #[tokio::test]
    async fn test_normal_cleanup_uses_preconditions_after_sts_is_absent() {
        let task_id = "1-task-2-3";
        let sts_get_count = Arc::new(AtomicUsize::new(0));
        let responder_sts_get_count = sts_get_count.clone();
        let pvc_name = new_worker_pvc_name("worker0", task_id);
        let responder_pvc_name = pvc_name.clone();
        let (worker_scaler, requests) =
            new_mock_worker_scaler(move |request| match request.method {
                Method::GET if request.uri.contains("/statefulsets/") => {
                    if responder_sts_get_count.fetch_add(1, Ordering::SeqCst) < 2 {
                        json_response(StatusCode::OK, stale_sts_json(task_id, "sts-uid", "sts-rv"))
                    } else {
                        error_status_response(StatusCode::NOT_FOUND)
                    }
                }
                Method::GET if request.uri.contains("/services/") => json_response(
                    StatusCode::OK,
                    service_json(task_id, "svc-uid", "svc-rv", chrono::Duration::seconds(601)),
                ),
                Method::GET
                    if request
                        .uri
                        .contains(&format!("/persistentvolumeclaims/{}", responder_pvc_name)) =>
                {
                    json_response(
                        StatusCode::OK,
                        pvc_json(task_id, "pvc-uid", "pvc-rv", "worker0"),
                    )
                }
                Method::GET if request.uri.contains("/persistentvolumeclaims") => json_response(
                    StatusCode::OK,
                    pvc_list_json(vec![pvc_json(task_id, "pvc-uid", "pvc-rv", "worker0")]),
                ),
                Method::DELETE => success_status_response(),
                _ => panic!("unexpected kubernetes request: {:?}", request),
            });
        let worker_pod = Arc::new(RwLock::new(WorkerPod::new(new_worker_pod_name(task_id))));
        worker_scaler
            .pods_map
            .insert(task_id.to_string(), worker_pod);

        worker_scaler.clean_up_task(task_id).await;

        assert!(!worker_scaler.pods_map.contains_key(task_id));
        let requests = requests.lock().unwrap();
        let delete_requests: Vec<_> = requests
            .iter()
            .filter(|request| request.method == Method::DELETE)
            .collect();
        assert_eq!(delete_requests.len(), 3);
        for request in delete_requests {
            let body: Value = serde_json::from_slice(&request.body).unwrap();
            let expected = if request.uri.contains("/statefulsets/") {
                ("sts-uid", "sts-rv")
            } else if request.uri.contains("/persistentvolumeclaims/") {
                ("pvc-uid", "pvc-rv")
            } else {
                ("svc-uid", "svc-rv")
            };
            assert_eq!(body["preconditions"]["uid"], expected.0);
            assert_eq!(body["preconditions"]["resourceVersion"], expected.1);
        }
    }

    #[tokio::test]
    async fn test_normal_cleanup_stops_on_replacement_sts() {
        let task_id = "1-task-2-4";
        let sts_get_count = Arc::new(AtomicUsize::new(0));
        let responder_sts_get_count = sts_get_count.clone();
        let (worker_scaler, requests) =
            new_mock_worker_scaler(move |request| match request.method {
                Method::GET if request.uri.contains("/statefulsets/") => {
                    if responder_sts_get_count.fetch_add(1, Ordering::SeqCst) < 2 {
                        json_response(StatusCode::OK, stale_sts_json(task_id, "old-uid", "old-rv"))
                    } else {
                        json_response(
                            StatusCode::OK,
                            stale_sts_json(task_id, "replacement-uid", "replacement-rv"),
                        )
                    }
                }
                Method::GET if request.uri.contains("/services/") => json_response(
                    StatusCode::OK,
                    service_json(task_id, "svc-uid", "svc-rv", chrono::Duration::seconds(601)),
                ),
                Method::GET if request.uri.contains("/persistentvolumeclaims") => json_response(
                    StatusCode::OK,
                    pvc_list_json(vec![pvc_json(task_id, "pvc-uid", "pvc-rv", "worker0")]),
                ),
                Method::DELETE if request.uri.contains("/statefulsets/") => {
                    success_status_response()
                }
                _ => panic!("unexpected kubernetes request: {:?}", request),
            });
        let worker_pod = Arc::new(RwLock::new(WorkerPod::new(new_worker_pod_name(task_id))));
        worker_scaler
            .pods_map
            .insert(task_id.to_string(), worker_pod.clone());

        worker_scaler.clean_up_task(task_id).await;

        assert!(worker_scaler.is_current_worker(task_id, &worker_pod));
        assert!(!worker_pod.read().await.is_cleaning());
        let requests = requests.lock().unwrap();
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.method == Method::DELETE)
                .count(),
            1
        );
        assert!(!requests.iter().any(|request| {
            request.method == Method::DELETE
                && (request.uri.contains("/services/")
                    || request.uri.contains("/persistentvolumeclaims/"))
        }));
    }

    #[tokio::test]
    async fn test_normal_cleanup_preserves_sts_appearing_after_missing_capture() {
        let task_id = "1-task-2-4-missing";
        let sts_get_count = Arc::new(AtomicUsize::new(0));
        let responder_sts_get_count = sts_get_count.clone();
        let (worker_scaler, requests) =
            new_mock_worker_scaler(move |request| match request.method {
                Method::GET if request.uri.contains("/statefulsets/") => {
                    if responder_sts_get_count.fetch_add(1, Ordering::SeqCst) == 0 {
                        error_status_response(StatusCode::NOT_FOUND)
                    } else {
                        json_response(
                            StatusCode::OK,
                            stale_sts_json(task_id, "replacement-sts-uid", "replacement-sts-rv"),
                        )
                    }
                }
                Method::GET if request.uri.contains("/services/") => {
                    error_status_response(StatusCode::NOT_FOUND)
                }
                Method::GET if request.uri.contains("/persistentvolumeclaims") => {
                    json_response(StatusCode::OK, pvc_list_json(vec![]))
                }
                _ => panic!("unexpected request: {:?}", request),
            });
        let worker_pod = Arc::new(RwLock::new(WorkerPod::new(new_worker_pod_name(task_id))));
        worker_scaler
            .pods_map
            .insert(task_id.to_string(), worker_pod);

        worker_scaler.clean_up_task(task_id).await;

        assert!(!worker_scaler.pods_map.contains_key(task_id));
        assert!(
            requests
                .lock()
                .unwrap()
                .iter()
                .all(|request| request.method != Method::DELETE)
        );
    }

    #[tokio::test]
    async fn test_normal_cleanup_preserves_replacement_pvc() {
        let task_id = "1-task-2-5";
        let sts_get_count = Arc::new(AtomicUsize::new(0));
        let responder_sts_get_count = sts_get_count.clone();
        let pvc_name = new_worker_pvc_name("worker0", task_id);
        let responder_pvc_name = pvc_name.clone();
        let (worker_scaler, requests) =
            new_mock_worker_scaler(move |request| match request.method {
                Method::GET if request.uri.contains("/statefulsets/") => {
                    if responder_sts_get_count.fetch_add(1, Ordering::SeqCst) < 2 {
                        json_response(StatusCode::OK, stale_sts_json(task_id, "sts-uid", "sts-rv"))
                    } else {
                        error_status_response(StatusCode::NOT_FOUND)
                    }
                }
                Method::GET if request.uri.contains("/services/") => json_response(
                    StatusCode::OK,
                    service_json(task_id, "svc-uid", "svc-rv", chrono::Duration::seconds(601)),
                ),
                Method::GET
                    if request
                        .uri
                        .contains(&format!("/persistentvolumeclaims/{}", responder_pvc_name)) =>
                {
                    json_response(
                        StatusCode::OK,
                        pvc_json(
                            task_id,
                            "replacement-pvc-uid",
                            "replacement-pvc-rv",
                            "worker0",
                        ),
                    )
                }
                Method::GET if request.uri.contains("/persistentvolumeclaims") => json_response(
                    StatusCode::OK,
                    pvc_list_json(vec![pvc_json(
                        task_id,
                        "old-pvc-uid",
                        "old-pvc-rv",
                        "worker0",
                    )]),
                ),
                Method::DELETE if request.uri.contains("/statefulsets/") => {
                    success_status_response()
                }
                _ => panic!("unexpected kubernetes request: {:?}", request),
            });
        let worker_pod = Arc::new(RwLock::new(WorkerPod::new(new_worker_pod_name(task_id))));
        worker_scaler
            .pods_map
            .insert(task_id.to_string(), worker_pod.clone());

        worker_scaler.clean_up_task(task_id).await;

        assert!(worker_scaler.is_current_worker(task_id, &worker_pod));
        assert!(!worker_pod.read().await.is_cleaning());
        let requests = requests.lock().unwrap();
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.method == Method::DELETE)
                .count(),
            1
        );
        assert!(!requests.iter().any(|request| {
            request.method == Method::DELETE
                && (request.uri.contains("/services/")
                    || request.uri.contains("/persistentvolumeclaims/"))
        }));
    }

    #[tokio::test]
    async fn test_normal_cleanup_stops_when_replacement_sts_reuses_pvc() {
        let task_id = "1-task-2-6";
        let sts_get_count = Arc::new(AtomicUsize::new(0));
        let responder_sts_get_count = sts_get_count.clone();
        let (worker_scaler, requests) =
            new_mock_worker_scaler(move |request| match request.method {
                Method::GET if request.uri.contains("/statefulsets/") => {
                    match responder_sts_get_count.fetch_add(1, Ordering::SeqCst) {
                        0 | 1 => json_response(
                            StatusCode::OK,
                            stale_sts_json(task_id, "old-sts-uid", "old-sts-rv"),
                        ),
                        2 => error_status_response(StatusCode::NOT_FOUND),
                        _ => json_response(
                            StatusCode::OK,
                            stale_sts_json(task_id, "replacement-sts-uid", "replacement-sts-rv"),
                        ),
                    }
                }
                Method::GET if request.uri.contains("/services/") => json_response(
                    StatusCode::OK,
                    service_json(task_id, "svc-uid", "svc-rv", chrono::Duration::seconds(601)),
                ),
                Method::GET if request.uri.contains("/persistentvolumeclaims") => json_response(
                    StatusCode::OK,
                    pvc_list_json(vec![pvc_json(task_id, "pvc-uid", "pvc-rv", "worker0")]),
                ),
                Method::DELETE if request.uri.contains("/statefulsets/") => {
                    success_status_response()
                }
                _ => panic!("unexpected kubernetes request: {:?}", request),
            });
        let worker_pod = Arc::new(RwLock::new(WorkerPod::new(new_worker_pod_name(task_id))));
        worker_scaler
            .pods_map
            .insert(task_id.to_string(), worker_pod.clone());

        worker_scaler.clean_up_task(task_id).await;

        assert!(worker_scaler.is_current_worker(task_id, &worker_pod));
        assert!(!worker_pod.read().await.is_cleaning());
        let requests = requests.lock().unwrap();
        assert!(!requests.iter().any(|request| {
            request.method == Method::DELETE && request.uri.contains("/persistentvolumeclaims/")
        }));
    }

    #[tokio::test]
    async fn test_normal_cleanup_retries_changed_pvc_with_refreshed_version() {
        let task_id = "1-task-2-7";
        let sts_get_count = Arc::new(AtomicUsize::new(0));
        let responder_sts_get_count = sts_get_count.clone();
        let pvc_name = new_worker_pvc_name("worker0", task_id);
        let responder_pvc_name = pvc_name.clone();
        let (worker_scaler, requests) =
            new_mock_worker_scaler(move |request| match request.method {
                Method::GET if request.uri.contains("/statefulsets/") => {
                    if responder_sts_get_count.fetch_add(1, Ordering::SeqCst) < 2 {
                        json_response(StatusCode::OK, stale_sts_json(task_id, "sts-uid", "sts-rv"))
                    } else {
                        error_status_response(StatusCode::NOT_FOUND)
                    }
                }
                Method::GET if request.uri.contains("/services/") => json_response(
                    StatusCode::OK,
                    service_json(task_id, "svc-uid", "svc-rv", chrono::Duration::seconds(601)),
                ),
                Method::GET
                    if request
                        .uri
                        .contains(&format!("/persistentvolumeclaims/{}", responder_pvc_name)) =>
                {
                    json_response(
                        StatusCode::OK,
                        pvc_json(task_id, "pvc-uid", "new-pvc-rv", "worker0"),
                    )
                }
                Method::GET if request.uri.contains("/persistentvolumeclaims") => json_response(
                    StatusCode::OK,
                    pvc_list_json(vec![pvc_json(task_id, "pvc-uid", "old-pvc-rv", "worker0")]),
                ),
                Method::DELETE => success_status_response(),
                _ => panic!("unexpected kubernetes request: {:?}", request),
            });
        let worker_pod = Arc::new(RwLock::new(WorkerPod::new(new_worker_pod_name(task_id))));
        worker_scaler
            .pods_map
            .insert(task_id.to_string(), worker_pod.clone());

        worker_scaler.clean_up_task(task_id).await;

        assert!(worker_scaler.is_current_worker(task_id, &worker_pod));
        {
            let worker_pod = worker_pod.read().await;
            assert!(!worker_pod.is_cleaning());
            assert_eq!(
                worker_pod.cleanup_targets.as_ref().unwrap().pvcs[0].resource_version,
                "new-pvc-rv"
            );
        }
        assert!(!requests.lock().unwrap().iter().any(|request| {
            request.method == Method::DELETE && request.uri.contains("/persistentvolumeclaims/")
        }));

        worker_scaler.clean_up_task(task_id).await;

        assert!(!worker_scaler.pods_map.contains_key(task_id));
        let requests = requests.lock().unwrap();
        let pvc_delete = requests
            .iter()
            .find(|request| {
                request.method == Method::DELETE && request.uri.contains("/persistentvolumeclaims/")
            })
            .unwrap();
        let body: Value = serde_json::from_slice(&pvc_delete.body).unwrap();
        assert_eq!(body["preconditions"]["uid"], "pvc-uid");
        assert_eq!(body["preconditions"]["resourceVersion"], "new-pvc-rv");
    }

    #[tokio::test]
    async fn test_fresh_resource_blocks_stale_pair_cleanup() {
        let task_id = "1-task-3-0";
        let (worker_scaler, requests) =
            new_mock_worker_scaler(move |request| match request.method {
                Method::GET if request.uri.contains("/pods/") => {
                    error_status_response(StatusCode::NOT_FOUND)
                }
                Method::GET if request.uri.contains("/statefulsets/") => {
                    json_response(StatusCode::OK, stale_sts_json(task_id, "sts-uid", "sts-rv"))
                }
                Method::GET if request.uri.contains("/services/") => json_response(
                    StatusCode::OK,
                    service_json(task_id, "svc-uid", "svc-rv", chrono::Duration::seconds(10)),
                ),
                _ => panic!("unexpected kubernetes request: {:?}", request),
            });

        let result = worker_scaler
            .maybe_clean_up_stale_worker_resources(task_id, std::time::Duration::from_secs(600))
            .await;

        assert_eq!(result, WorkerResourceCleanupResult::Retry);
        assert!(
            requests
                .lock()
                .unwrap()
                .iter()
                .all(|request| request.method != Method::DELETE)
        );
    }

    #[tokio::test]
    async fn test_running_pod_blocks_stale_cleanup() {
        let task_id = "1-task-3-1";
        let (worker_scaler, requests) =
            new_mock_worker_scaler(move |request| match request.method {
                Method::GET if request.uri.contains("/pods/") => {
                    json_response(StatusCode::OK, running_pod_json(task_id))
                }
                _ => panic!("unexpected kubernetes request: {:?}", request),
            });

        let result = worker_scaler
            .maybe_clean_up_stale_worker_resources(task_id, std::time::Duration::from_secs(600))
            .await;

        assert_eq!(result, WorkerResourceCleanupResult::Retry);
        assert_eq!(requests.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn test_background_cleanup_recovers_missing_service() {
        let task_id = "1-task-3-2";
        let (worker_scaler, requests) =
            new_mock_worker_scaler(move |request| match request.method {
                Method::GET if request.uri.contains("/pods/") => {
                    json_response(StatusCode::OK, running_pod_json(task_id))
                }
                Method::GET if request.uri.contains("/services/") => {
                    error_status_response(StatusCode::NOT_FOUND)
                }
                Method::GET if request.uri.contains("/statefulsets/") => {
                    json_response(StatusCode::OK, stale_sts_json(task_id, "sts-uid", "sts-rv"))
                }
                Method::POST if request.uri.ends_with("/services?") => json_response(
                    StatusCode::CREATED,
                    service_json(task_id, "svc-uid", "svc-rv", chrono::Duration::seconds(0)),
                ),
                _ => panic!("unexpected kubernetes request: {:?}", request),
            });
        let worker_pod = Arc::new(RwLock::new(WorkerPod::new(new_worker_pod_name(task_id))));
        worker_scaler
            .pods_map
            .insert(task_id.to_string(), worker_pod);

        worker_scaler.maybe_clean_up(task_id).await;

        assert!(requests.lock().unwrap().iter().any(|request| {
            request.method == Method::POST && request.uri.contains("/services")
        }));
    }

    #[tokio::test]
    async fn test_background_cleanup_recovers_missing_service_for_started_worker() {
        let task_id = "1-task-3-3";
        let (worker_scaler, requests) =
            new_mock_worker_scaler(move |request| match request.method {
                Method::GET if request.uri.contains("/pods/") => {
                    json_response(StatusCode::OK, running_pod_json(task_id))
                }
                Method::GET if request.uri.contains("/services/") => {
                    error_status_response(StatusCode::NOT_FOUND)
                }
                Method::GET if request.uri.contains("/statefulsets/") => {
                    json_response(StatusCode::OK, stale_sts_json(task_id, "sts-uid", "sts-rv"))
                }
                Method::POST if request.uri.ends_with("/services?") => json_response(
                    StatusCode::CREATED,
                    service_json(task_id, "svc-uid", "svc-rv", chrono::Duration::seconds(0)),
                ),
                _ => panic!("unexpected kubernetes request: {:?}", request),
            });
        let mut worker_pod = WorkerPod::new(new_worker_pod_name(task_id));
        worker_pod.started_at = 1;
        worker_pod.updated_at = 1;
        worker_pod.svc_name = new_worker_svc_name(task_id);
        let worker_pod = Arc::new(RwLock::new(worker_pod));
        worker_scaler
            .pods_map
            .insert(task_id.to_string(), worker_pod.clone());

        worker_scaler.maybe_clean_up(task_id).await;

        assert!(requests.lock().unwrap().iter().any(|request| {
            request.method == Method::POST && request.uri.contains("/services")
        }));
        assert!(!worker_pod.read().await.is_creating());
    }

    #[test]
    fn test_create_error_cleanup_mode() {
        let api_error = |code| {
            kube::Error::Api(
                serde_json::from_value(json!({
                    "status": "Failure",
                    "message": "mock kubernetes error",
                    "reason": "Error",
                    "code": code,
                }))
                .unwrap(),
            )
        };

        assert_eq!(
            create_error_cleanup_mode(&api_error(400)),
            WorkerCreationCleanupMode::RemovePlaceholder
        );
        assert_eq!(
            create_error_cleanup_mode(&api_error(408)),
            WorkerCreationCleanupMode::RetainResources
        );
        assert_eq!(
            create_error_cleanup_mode(&api_error(429)),
            WorkerCreationCleanupMode::RetainResources
        );
        assert_eq!(
            create_error_cleanup_mode(&api_error(500)),
            WorkerCreationCleanupMode::RetainResources
        );
        assert_eq!(
            create_error_cleanup_mode(&kube::Error::Service(box_err!("temporary create error"))),
            WorkerCreationCleanupMode::RetainResources
        );
    }

    #[tokio::test]
    async fn test_create_error_resource_lookup() {
        let (worker_scaler, _) =
            new_mock_worker_scaler(move |request| match request.uri.as_str() {
                uri if uri.ends_with("/statefulsets/present") => json_response(
                    StatusCode::OK,
                    stale_sts_json("present".trim_start_matches("ldw-"), "uid", "rv"),
                ),
                uri if uri.ends_with("/statefulsets/missing") => {
                    error_status_response(StatusCode::NOT_FOUND)
                }
                uri if uri.ends_with("/statefulsets/uncertain") => {
                    error_status_response(StatusCode::INTERNAL_SERVER_ERROR)
                }
                _ => panic!("unexpected kubernetes request: {:?}", request),
            });

        assert_eq!(
            lookup_worker_resource(&worker_scaler.sts_api, "sts", "present").await,
            WorkerResourceLookup::Present
        );
        assert_eq!(
            lookup_worker_resource(&worker_scaler.sts_api, "sts", "missing").await,
            WorkerResourceLookup::Missing
        );
        assert_eq!(
            lookup_worker_resource(&worker_scaler.sts_api, "sts", "uncertain").await,
            WorkerResourceLookup::Uncertain
        );
    }

    #[tokio::test]
    async fn test_sts_creation_waits_for_orphan_service_cleanup() {
        let task_id = "1-task-3-4";
        let (worker_scaler, requests) =
            new_mock_worker_scaler(move |request| match request.method {
                Method::GET if request.uri.contains("/statefulsets/") => {
                    error_status_response(StatusCode::NOT_FOUND)
                }
                Method::GET if request.uri.contains("/pods/") => {
                    error_status_response(StatusCode::NOT_FOUND)
                }
                Method::GET if request.uri.contains("/services/") => json_response(
                    StatusCode::OK,
                    service_json(task_id, "svc-uid", "svc-rv", chrono::Duration::seconds(601)),
                ),
                _ => panic!("unexpected kubernetes request: {:?}", request),
            });

        assert!(
            worker_scaler
                .ensure_worker_resources_allow_sts_creation(task_id)
                .await
                .is_err()
        );
        assert!(
            requests
                .lock()
                .unwrap()
                .iter()
                .all(|request| !request.uri.contains("/persistentvolumeclaims"))
        );
    }

    #[tokio::test]
    async fn test_sts_creation_waits_for_old_pod_cleanup() {
        let task_id = "1-task-3-4-pod";
        let (worker_scaler, requests) =
            new_mock_worker_scaler(move |request| match request.method {
                Method::GET if request.uri.contains("/statefulsets/") => {
                    error_status_response(StatusCode::NOT_FOUND)
                }
                Method::GET if request.uri.contains("/pods/") => {
                    json_response(StatusCode::OK, running_pod_json(task_id))
                }
                _ => panic!("unexpected kubernetes request: {:?}", request),
            });

        assert!(
            worker_scaler
                .ensure_worker_resources_allow_sts_creation(task_id)
                .await
                .is_err()
        );
        assert!(requests.lock().unwrap().iter().all(|request| {
            !request.uri.contains("/services/") && !request.uri.contains("/persistentvolumeclaims")
        }));
    }

    #[tokio::test]
    async fn test_sts_creation_waits_for_orphan_pvc_cleanup() {
        let task_id = "1-task-3-5";
        let (worker_scaler, _) = new_mock_worker_scaler(move |request| match request.method {
            Method::GET if request.uri.contains("/statefulsets/") => {
                error_status_response(StatusCode::NOT_FOUND)
            }
            Method::GET if request.uri.contains("/pods/") => {
                error_status_response(StatusCode::NOT_FOUND)
            }
            Method::GET if request.uri.contains("/services/") => {
                error_status_response(StatusCode::NOT_FOUND)
            }
            Method::GET if request.uri.contains("/persistentvolumeclaims") => json_response(
                StatusCode::OK,
                pvc_list_json(vec![pvc_json(task_id, "pvc-uid", "pvc-rv", "worker0")]),
            ),
            _ => panic!("unexpected kubernetes request: {:?}", request),
        });

        assert!(
            worker_scaler
                .ensure_worker_resources_allow_sts_creation(task_id)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn test_retryable_failure_keeps_current_placeholder() {
        let task_id = "1-task-4-0";
        let (worker_scaler, _) =
            new_mock_worker_scaler(|request| panic!("unexpected request: {:?}", request));
        let worker_pod = Arc::new(RwLock::new(WorkerPod::new(new_worker_pod_name(task_id))));
        let creation_token = worker_pod.write().await.mark_creation_started();
        worker_scaler
            .pods_map
            .insert(task_id.to_string(), worker_pod.clone());

        worker_scaler
            .clean_up_failed_worker_creation(
                task_id,
                &worker_pod,
                creation_token,
                WorkerCreationCleanupMode::RetainResources,
            )
            .await;

        assert!(worker_scaler.is_current_worker(task_id, &worker_pod));
        let worker_pod_state = worker_pod.read().await;
        assert!(!worker_pod_state.is_creating());
        assert!(worker_pod_state.stale_cleanup_after > chrono::Utc::now().timestamp());
        drop(worker_pod_state);

        worker_scaler
            .maybe_retry_failed_worker_creation_cleanup(task_id, &worker_pod)
            .await;
        assert!(worker_scaler.is_current_worker(task_id, &worker_pod));
    }

    #[tokio::test]
    async fn test_ambiguous_creation_cleanup_waits_for_stale_grace() {
        let task_id = "1-task-4-0-cleanup";
        let (worker_scaler, requests) =
            new_mock_worker_scaler(|request| panic!("unexpected request: {:?}", request));
        let mut worker_pod = WorkerPod::new(new_worker_pod_name(task_id));
        let creation_token = worker_pod.mark_creation_started();
        worker_pod.cleanup = true;
        let worker_pod = Arc::new(RwLock::new(worker_pod));
        worker_scaler
            .pods_map
            .insert(task_id.to_string(), worker_pod.clone());

        worker_scaler
            .clean_up_failed_worker_creation(
                task_id,
                &worker_pod,
                creation_token,
                WorkerCreationCleanupMode::RetainResources,
            )
            .await;

        assert!(worker_scaler.is_current_worker(task_id, &worker_pod));
        let worker_pod = worker_pod.read().await;
        assert!(worker_pod.cleanup);
        assert!(!worker_pod.is_creating());
        assert!(worker_pod.stale_cleanup_after > chrono::Utc::now().timestamp());
        assert!(requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_worker_being_cleaned_up_is_not_reused() {
        let task_id = "1-task-4-1";
        let (worker_scaler, _) =
            new_mock_worker_scaler(|request| panic!("unexpected request: {:?}", request));
        let mut worker_pod = WorkerPod::new(new_worker_pod_name(task_id));
        worker_pod.cleanup = true;
        worker_pod.svc_name = new_worker_svc_name(task_id);
        worker_scaler
            .pods_map
            .insert(task_id.to_string(), Arc::new(RwLock::new(worker_pod)));

        assert!(
            worker_scaler
                .get_dedicated_worker_addr_by_task_id(task_id)
                .await
                .is_none()
        );
        assert!(worker_scaler.create_worker(task_id, 1).await.is_err());
    }

    #[tokio::test]
    async fn test_tracked_dedicated_worker_does_not_fall_back_to_shared_pool() {
        let task_id = "1-task-4-2";
        let sts_name = new_worker_sts_name(task_id);
        let expected_sts_path = format!("/statefulsets/{}", sts_name);
        let (mut worker_scaler, requests) =
            new_mock_worker_scaler(move |request| match request.method {
                Method::GET if request.uri.contains(&expected_sts_path) => {
                    error_status_response(StatusCode::INTERNAL_SERVER_ERROR)
                }
                _ => panic!("unexpected request: {:?}", request),
            });
        let config = &mut Arc::get_mut(&mut worker_scaler.core).unwrap().config;
        config.shared_pool_enabled = true;
        config.merge_sts_configs(gen_default_sts_configs());
        worker_scaler.pods_map.insert(
            task_id.to_string(),
            Arc::new(RwLock::new(WorkerPod::new(new_worker_pod_name(task_id)))),
        );
        let shared_pod_name = "ldw-shared-0";
        worker_scaler
            .shared_task_map
            .insert(task_id.to_string(), shared_pod_name.to_string());
        worker_scaler.shared_pods.insert(
            shared_pod_name.to_string(),
            Arc::new(RwLock::new(SharedWorkerPod {
                is_running: true,
                ..Default::default()
            })),
        );

        worker_scaler
            .assign_worker_with_fallback(task_id, 1)
            .await
            .unwrap_err();
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert!(requests[0].uri.contains(&sts_name));
        assert!(!requests[0].uri.contains("ldw-shared"));
    }

    #[tokio::test]
    async fn test_placeholder_removal_does_not_remove_replacement() {
        let task_id = "1-task-5-0";
        let (worker_scaler, _) =
            new_mock_worker_scaler(|request| panic!("unexpected request: {:?}", request));
        let old_worker = Arc::new(RwLock::new(WorkerPod::new(new_worker_pod_name(task_id))));
        let replacement = Arc::new(RwLock::new(WorkerPod::new(new_worker_pod_name(task_id))));
        worker_scaler
            .pods_map
            .insert(task_id.to_string(), replacement.clone());

        worker_scaler.remove_current_worker(task_id, &old_worker);

        assert!(worker_scaler.is_current_worker(task_id, &replacement));
    }

    #[test]
    fn test_wait_worker_pod_ready_error_cleanup_mode() {
        let timeout = WaitWorkerPodReadyError::Timeout {
            pod_name: "ldw-1-task-1-0-0".to_string(),
            timeout: std::time::Duration::from_secs(300),
        };
        assert_eq!(
            timeout.cleanup_mode(),
            WorkerCreationCleanupMode::CheckStaleResources
        );

        let api_error =
            WaitWorkerPodReadyError::K8s(kube::Error::Service(box_err!("temporary pod get error")));
        assert_eq!(
            api_error.cleanup_mode(),
            WorkerCreationCleanupMode::RetainResources
        );
    }

    #[test]
    fn test_is_shared_pod_out_of_replicas() {
        assert!(!WorkerScaler::is_shared_pod_out_of_replicas(
            "ldw-shared-0",
            "ldw-shared",
            1
        ));
        assert!(!WorkerScaler::is_shared_pod_out_of_replicas(
            "ldw-shared-1",
            "ldw-shared",
            2
        ));
        assert!(WorkerScaler::is_shared_pod_out_of_replicas(
            "ldw-shared-2",
            "ldw-shared",
            2
        ));
        assert!(WorkerScaler::is_shared_pod_out_of_replicas(
            "ldw-shared-x",
            "ldw-shared",
            2
        ));
        assert!(WorkerScaler::is_shared_pod_out_of_replicas(
            "other-pool-0",
            "ldw-shared",
            2
        ));
    }

    #[test]
    fn test_config_merge_sts_configs() {
        let mut config = WorkerScalerConfig::default();
        // test override default config
        config.sts_configs.push(StsConfig {
            min_data_size_gb: 10,
            request_cpu: 100.0,
            limit_cpu: 100.0,
            worker_num: 1,
            ..Default::default()
        });
        // test invalid config that doesn't set `request_cpu`
        config.sts_configs.push(StsConfig {
            min_data_size_gb: 50,
            limit_cpu: 200.0,
            ..Default::default()
        });
        // test new config
        config.sts_configs.push(StsConfig {
            min_data_size_gb: 200,
            request_cpu: 200.0,
            limit_cpu: 200.0,
            node_group: "load-data-worker".to_string(),
            worker_num: 1,
            ..Default::default()
        });

        let mut sts_configs_map = gen_default_sts_configs();
        config.merge_sts_configs(sts_configs_map.clone());
        assert!(
            config.sts_configs.first().unwrap().min_data_size_gb
                < config.sts_configs.last().unwrap().min_data_size_gb
        );

        let sts_config = sts_configs_map.get_mut(&10).unwrap();
        sts_config.request_cpu = 100.0;
        sts_config.limit_cpu = 100.0;
        sts_config.worker_num = 1;
        sts_configs_map.insert(
            200,
            StsConfig {
                min_data_size_gb: 200,
                request_cpu: 200.0,
                limit_cpu: 200.0,
                node_group: "load-data-worker".to_string(),
                worker_num: 1,
                ..Default::default()
            },
        );

        let mut target_sts_configs: Vec<_> = sts_configs_map.into_iter().map(|c| c.1).collect();
        target_sts_configs.sort_by(|a, b| a.min_data_size_gb.cmp(&b.min_data_size_gb));
        assert_eq!(config.sts_configs, target_sts_configs);
    }

    #[test]
    fn test_find_sts_config() {
        let mut rng = thread_rng();
        let mut test_cases = vec![];
        let n = rng.gen_range(0..100);
        for i in 0..n {
            test_cases.push(rng.gen_range(0..i * 10 + 1));
        }

        let mut config = WorkerScalerConfig::default();
        let default_sts_configs = gen_default_sts_configs();
        config.merge_sts_configs(default_sts_configs.clone());

        for data_size_gb in test_cases.drain(..) {
            let sts_config = find_sts_config(data_size_gb, &config);
            let key: usize = match data_size_gb {
                500.. => 500,
                100..=499 => 100,
                50..=99 => 50,
                10..=49 => 10,
                1..=9 => 1,
                _ => 0,
            };
            let target_sts_config = default_sts_configs.get(&key).unwrap().clone();
            assert_eq!(sts_config, target_sts_config);
        }
    }

    #[test]
    fn test_get_shared_sts_config() {
        let mut config = WorkerScalerConfig::default();
        config.merge_sts_configs(gen_default_sts_configs());

        let fallback = gen_default_shared_sts_configs();
        assert_eq!(get_shared_sts_config(&config), fallback);

        config.shared_sts_config = Some(StsConfig {
            request_cpu: 8.0,
            limit_cpu: 10.0,
            worker_num: 2,
            storage_size_gb: 8,
            ..Default::default()
        });

        let shared = get_shared_sts_config(&config);
        assert_eq!(shared.request_cpu, config.worker_max_cores);
        assert_eq!(shared.request_memory, config.worker_max_cores * 4.0);
        assert_eq!(shared.limit_memory, 40.0);
        assert_eq!(shared.worker_num, 2);
        assert_eq!(shared.storage_size_gb, 8);
    }
}
