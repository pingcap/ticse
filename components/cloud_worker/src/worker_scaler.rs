// Copyright 2023 PingCAP, Inc.

use std::{
    collections::{HashMap, HashSet},
    default::Default,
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
            EnvVar, PersistentVolumeClaim, Pod, PodCondition, Service, ServicePort, ServiceSpec,
            VolumeMount,
        },
    },
    apimachinery::pkg::{apis::meta::v1::ObjectMeta, util::intstr::IntOrString},
    serde_json,
};
use kube::{
    Client as KubeClient,
    api::{
        Api, AttachParams, AttachedProcess, ListParams, Patch, PatchParams, PostParams, ResourceExt,
    },
};
use load_data::{
    checkpoint::{CANCELLED_TASK_EXPIRE_SEC, FINISHED_TASK_EXPIRE_SEC, IDLE_TASK_EXPIRE_SEC},
    task::LoadTaskStates,
};
use security::SecurityManager;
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
const DEFAULT_WORKER_PENDING_TIMEOUT_SEC: i64 = DEFAULT_WAIT_POD_READY_TIMEOUT as i64 * 2;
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

#[derive(Clone, Debug)]
enum WorkerPodState {
    Pending { since: i64 },
    Ready { pod_uid: Option<String> },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StatefulSetDeleteStatus {
    // Kubernetes accepted the deletion, but the StatefulSet still exists.
    InProgress,
    Deleted,
    Failed,
}

impl Default for WorkerPodState {
    fn default() -> Self {
        Self::Pending { since: 0 }
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct WorkerPod {
    name: String,
    state: WorkerPodState,
    started_at: i64,
    updated_at: i64,
    svc_name: String,
    cleanup: bool,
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
            state: WorkerPodState::Pending {
                since: chrono::Utc::now().timestamp(),
            },
            ..Default::default()
        }
    }

    fn from_existing(name: String) -> Self {
        Self {
            name,
            ..Default::default()
        }
    }

    fn init(&mut self, task_id: &str, pod: &Pod) {
        let Some(ready_condition) = worker_pod_ready_condition(pod) else {
            return;
        };
        let pod_uid = pod.metadata.uid.clone();
        if matches!(
            &self.state,
            WorkerPodState::Ready {
                pod_uid: current_uid
            } if current_uid == &pod_uid
        ) && !self.svc_name.is_empty()
        {
            return;
        }

        self.name = pod.name_any();
        let ready_at = ready_condition
            .last_transition_time
            .as_ref()
            .map(|time| time.0.timestamp())
            .unwrap_or_else(|| chrono::Utc::now().timestamp());
        self.started_at = ready_at;
        self.updated_at = ready_at;
        self.svc_name = new_worker_svc_name(task_id);
        self.query_failures = 0;
        WORKER_SCALER_QUERY_FAILURES_COUNTER_VEC
            .with_label_values(&[&self.name])
            .reset();
        self.state = WorkerPodState::Ready { pod_uid };
    }

    fn mark_pending(&mut self, now_timestamp: i64) {
        self.svc_name.clear();
        match self.state {
            WorkerPodState::Pending { ref mut since } => {
                if *since == 0 {
                    *since = now_timestamp;
                }
            }
            WorkerPodState::Ready { .. } => {
                self.state = WorkerPodState::Pending {
                    since: now_timestamp,
                };
            }
        }
    }

    fn pending_expired(&self, now_timestamp: i64, timeout_sec: i64) -> bool {
        match self.state {
            WorkerPodState::Pending { since } if since > 0 => {
                now_timestamp.saturating_sub(since) >= timeout_sec
            }
            WorkerPodState::Pending { .. } | WorkerPodState::Ready { .. } => false,
        }
    }

    fn is_ready(&self) -> bool {
        matches!(self.state, WorkerPodState::Ready { .. }) && !self.svc_name.is_empty()
    }

    fn request_cleanup(&mut self) {
        self.cleanup = true;
        self.svc_name.clear();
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
            let worker_pod = WorkerPod::from_existing(name);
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
        let res = self.pvc_api.list(&list_params).await;
        if let Err(err) = res {
            error!("list pvc err {:?}", err);
            return;
        }
        let mut pvcs = res.unwrap();
        let mut orphan_pvcs = vec![];
        for pvc in pvcs.items.iter_mut() {
            let name = pvc.name_any();
            let task_id = parse_task_id_by_pvc_name(&name);
            assert!(!task_id.is_empty());
            if !self.pods_map.contains_key(&task_id) {
                orphan_pvcs.push(name);
            }
        }
        self.delete_pvc_by_names(orphan_pvcs).await;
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

        let (locked_worker_pod, new_reservation) = match self.pods_map.entry(task_id.to_string()) {
            Entry::Occupied(e) => {
                // don't return directly because the pod may be not ready.
                (e.get().clone(), false)
            }
            Entry::Vacant(e) => {
                let pod_name = new_worker_pod_name(task_id);
                let worker_pod = Arc::new(RwLock::new(WorkerPod::new(pod_name)));
                e.insert(worker_pod.clone());
                (worker_pod, true)
            }
        };
        if !new_reservation && locked_worker_pod.read().await.cleanup {
            return Err(Error::CheckError(format!(
                "worker {} is being cleaned up",
                task_id
            )));
        }

        let sts_config = get_sts_config(data_size_gb, &self.config);
        let sts_name = new_worker_sts_name(task_id);
        let svc_name = new_worker_svc_name(task_id);
        match self.create_sts(task_id, sts_name.clone(), sts_config).await {
            Ok(()) => {
                info!("created sts {}", sts_name);
            }
            Err(kube::Error::Api(e)) if e.code == 409 => {
                info!("sts {} has created", sts_name);
            }
            Err(e) => {
                error!("failed to create sts {}, error {}", sts_name, e.to_string());
                let error = e.to_string();
                if new_reservation {
                    self.clean_up_task(task_id).await;
                }
                return Err(Error::K8sError(error));
            }
        }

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
                error!("failed to create svc {}, error {}", svc_name, e.to_string());
                let error = e.to_string();
                if new_reservation {
                    self.clean_up_task(task_id).await;
                }
                return Err(Error::K8sError(error));
            }
        }
        info!("created sts {:?} with svc {:?}", sts_name, svc_name);

        match self
            .wait_worker_pod_ready(task_id, Duration::from_secs(DEFAULT_WAIT_POD_READY_TIMEOUT))
            .await
        {
            Ok(pod) => {
                let Some(locked_worker_pod) = self.worker_pod(task_id) else {
                    return Err(Error::CheckError(format!(
                        "worker {} reservation expired",
                        task_id
                    )));
                };
                let mut worker_pod = locked_worker_pod.write().await;
                worker_pod.init(task_id, &pod);
                Ok(())
            }
            Err(err) => {
                error!(
                    "{} wait worker pod ready error {}",
                    task_id,
                    err.to_string()
                );
                Err(Error::CheckError(err.to_string()))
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

    async fn wait_worker_pod_ready(&self, task_id: &str, timeout: Duration) -> kube::Result<Pod> {
        let start = Instant::now();
        let pod_name = new_worker_pod_name(task_id);
        loop {
            if start.saturating_elapsed() > timeout {
                return Err(kube::Error::Service(box_err!(format!(
                    "wait worker {} ready timeout",
                    pod_name
                ))));
            }
            tokio::time::sleep(Duration::from_secs(3)).await;

            match self.pod_api.get(&pod_name).await {
                Ok(pod) if worker_pod_ready_condition(&pod).is_some() => return Ok(pod),
                Ok(_) => {}
                Err(kube::Error::Api(err)) if err.code == 404 => {}
                Err(err) => return Err(err),
            }
        }
    }

    async fn delete_sts(&self, task_id: &str) -> StatefulSetDeleteStatus {
        let sts_name = new_worker_sts_name(task_id);
        match self.sts_api.delete(&sts_name, &Default::default()).await {
            // kube returns the deleted object while deletion is in progress and a
            // Status only after the object is gone.
            Ok(result) if result.is_right() => StatefulSetDeleteStatus::Deleted,
            Ok(_) => StatefulSetDeleteStatus::InProgress,
            Err(kube::Error::Api(err)) if err.code == 404 => StatefulSetDeleteStatus::Deleted,
            Err(err) => {
                warn!("delete sts {} err {:?}", sts_name, err);
                StatefulSetDeleteStatus::Failed
            }
        }
    }

    async fn delete_svc(&self, task_id: &str) {
        let svc_name = new_worker_svc_name(task_id);
        match self.svc_api.delete(&svc_name, &Default::default()).await {
            Ok(_) => {}
            Err(kube::Error::Api(err)) if err.code == 404 => {}
            Err(err) => {
                warn!("delete svc {} err {:?}", svc_name, err);
            }
        }
    }

    async fn list_pvcs_by_task_id(&self, task_id: String) -> kube::Result<Vec<String>> {
        let list_params = ListParams::default()
            .labels(&self.config.label_selector())
            .timeout(15);
        let pvcs = self.pvc_api.list(&list_params).await?;
        let mut pvc_names = vec![];
        for pvc in pvcs.items.iter() {
            let name = pvc.name_any();
            let cur_task_id = parse_task_id_by_pvc_name(&name);
            assert!(!task_id.is_empty());
            if cur_task_id == task_id {
                pvc_names.push(name);
            }
        }
        Ok(pvc_names)
    }

    async fn delete_pvc(&self, task_id: &str) {
        match self.list_pvcs_by_task_id(task_id.to_string()).await {
            Ok(pvc_names) => {
                self.delete_pvc_by_names(pvc_names).await;
            }
            Err(err) => {
                warn!("list {} pvc err {:?}", task_id, err);
            }
        }
    }

    async fn delete_pvc_by_names(&self, pvc_names: Vec<String>) {
        for pvc_name in &pvc_names {
            match self.pvc_api.delete(pvc_name, &Default::default()).await {
                Ok(_) => {}
                Err(kube::Error::Api(err)) if err.code == 404 => {}
                Err(err) => {
                    warn!("delete pvc {} err {:?}", pvc_name, err);
                }
            }
        }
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

    fn worker_pod(&self, task_id: &str) -> Option<Arc<RwLock<WorkerPod>>> {
        self.pods_map
            .get(task_id)
            .map(|entry| entry.value().clone())
    }

    async fn mark_worker_pending(&self, task_id: &str, now_timestamp: i64) -> bool {
        let Some(locked_worker_pod) = self.worker_pod(task_id) else {
            return false;
        };
        let mut worker_pod = locked_worker_pod.write().await;
        worker_pod.mark_pending(now_timestamp);
        worker_pod.cleanup
            || worker_pod.pending_expired(now_timestamp, DEFAULT_WORKER_PENDING_TIMEOUT_SEC)
    }

    async fn worker_cleanup_requested(&self, task_id: &str) -> bool {
        let Some(locked_worker_pod) = self.worker_pod(task_id) else {
            return false;
        };
        let cleanup = locked_worker_pod.read().await.cleanup;
        cleanup
    }

    async fn maybe_clean_up(&self, task_id: &str) {
        info!("try to clean up {}", task_id);
        if self.worker_cleanup_requested(task_id).await {
            self.clean_up_task(task_id).await;
            return;
        }

        let pod_name = new_worker_pod_name(task_id);
        let now_timestamp = chrono::Utc::now().timestamp();
        let pod = match self.pod_api.get(&pod_name).await {
            Ok(pod) => pod,
            Err(kube::Error::Api(err)) if err.code == 404 => {
                warn!("{} pod {} is missing", task_id, pod_name);
                if self.mark_worker_pending(task_id, now_timestamp).await {
                    self.clean_up_task(task_id).await;
                }
                return;
            }
            Err(err) => {
                warn!("{} get pod {} err {:?}", task_id, pod_name, err);
                return;
            }
        };
        if worker_pod_ready_condition(&pod).is_none() {
            warn!("{} is not ready", pod_name);
            if self.mark_worker_pending(task_id, now_timestamp).await {
                self.clean_up_task(task_id).await;
            }
            return;
        }

        let svc_name = new_worker_svc_name(task_id);
        match self.svc_api.get(&svc_name).await {
            Ok(_) => {}
            Err(kube::Error::Api(err)) if err.code == 404 => {
                warn!("{} service {} is missing", task_id, svc_name);
                if self.mark_worker_pending(task_id, now_timestamp).await {
                    self.clean_up_task(task_id).await;
                }
                return;
            }
            Err(err) => {
                warn!("check svc {} err {:?}", svc_name, err);
                return;
            }
        }
        let Some(locked_worker_pod) = self.worker_pod(task_id) else {
            return;
        };
        let (should_cleanup, worker_addr, worker_pod_name) = {
            let mut worker_pod = locked_worker_pod.write().await;
            worker_pod.init(task_id, &pod);
            (
                worker_pod.cleanup,
                self.get_worker_addr(&worker_pod),
                worker_pod.name.clone(),
            )
        };

        if should_cleanup {
            self.clean_up_task(task_id).await;
            return;
        }
        let Some(worker_addr) = worker_addr else {
            error!("{} cann't get worker addr", task_id);
            return;
        };

        let tasks = self
            .get_pod_task_states_with_retry(&worker_pod_name, &worker_addr)
            .await;

        let mut worker_pod = locked_worker_pod.write().await;
        worker_pod.update_task_states(
            tasks,
            now_timestamp,
            self.config.pod_warm_up_sec,
            self.config.cancelled_task_expire_sec,
            self.config.finished_task_expire_sec,
            self.config.idle_task_expire_sec,
        );
    }

    async fn clean_up_task(&self, task_id: &str) {
        info!("{} task is being cleaned up in scaler", task_id);
        let reservation = self.worker_pod(task_id);
        if let Some(locked_worker_pod) = &reservation {
            locked_worker_pod.write().await.request_cleanup();
        }

        match self.delete_sts(task_id).await {
            StatefulSetDeleteStatus::Deleted => {
                self.delete_svc(task_id).await;
                self.delete_pvc(task_id).await;
                if let Some(reservation) = reservation {
                    self.pods_map
                        .remove_if(task_id, |_, current| Arc::ptr_eq(current, &reservation));
                }
            }
            StatefulSetDeleteStatus::InProgress => {
                info!(
                    "{} task reservation is retained while StatefulSet deletion is in progress",
                    task_id
                );
            }
            StatefulSetDeleteStatus::Failed => {
                warn!(
                    "{} task reservation is retained because StatefulSet deletion failed",
                    task_id
                );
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
        if worker_pod.cleanup || !worker_pod.is_ready() {
            return None;
        }
        let svc_name = worker_pod.svc_name.as_str();
        self.security_mgr
            .build_uri(format!(
                "{}.{}.svc.cluster.local:{}/load_data",
                svc_name, &self.config.namespace, self.config.worker_port,
            ))
            .ok()
            .map(|uri| uri.to_string())
    }

    async fn get_dedicated_worker_addr_by_task_id(&self, task_id: &str) -> Option<String> {
        self.get_dedicated_worker_addr_by_task_id_with_timeout(
            task_id,
            Duration::from_secs(DEFAULT_WAIT_POD_READY_TIMEOUT),
        )
        .await
    }

    async fn cached_dedicated_worker_addr(&self, task_id: &str) -> Option<String> {
        let locked_worker_pod = self.worker_pod(task_id)?;
        let worker_pod = locked_worker_pod.read().await;
        self.get_worker_addr(&worker_pod)
    }

    async fn get_dedicated_worker_addr_by_task_id_with_timeout(
        &self,
        task_id: &str,
        timeout: Duration,
    ) -> Option<String> {
        let start = Instant::now();
        loop {
            if let Some(addr) = self.cached_dedicated_worker_addr(task_id).await {
                return Some(addr);
            }
            if self.worker_cleanup_requested(task_id).await {
                return None;
            }
            if !self.pods_map.contains_key(task_id) {
                return None;
            }
            if start.saturating_elapsed() > timeout {
                warn!("{} wait for load data worker timeout", task_id);
                return None;
            }
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
    }

    /// Waits for a tracked dedicated worker without creating a new reservation.
    ///
    /// `Ok(None)` means no reservation exists or it was removed while waiting.
    pub(crate) async fn wait_for_existing_dedicated_worker(
        &self,
        task_id: &str,
    ) -> Result<Option<String>> {
        self.wait_for_existing_dedicated_worker_with_timeout(
            task_id,
            Duration::from_secs(DEFAULT_WAIT_POD_READY_TIMEOUT),
        )
        .await
    }

    async fn wait_for_existing_dedicated_worker_with_timeout(
        &self,
        task_id: &str,
        timeout: Duration,
    ) -> Result<Option<String>> {
        if !self.pods_map.contains_key(task_id) {
            return Ok(None);
        }
        if let Some(addr) = self
            .get_dedicated_worker_addr_by_task_id_with_timeout(task_id, timeout)
            .await
        {
            return Ok(Some(addr));
        }
        if self.pods_map.contains_key(task_id) {
            return Err(Error::CheckError(format!(
                "dedicated worker {} is not ready",
                task_id
            )));
        }
        Ok(None)
    }

    pub(crate) async fn get_worker_addr_by_task_id(&self, task_id: &str) -> Option<String> {
        self.get_worker_addr_by_task_id_with_dedicated_timeout(
            task_id,
            Duration::from_secs(DEFAULT_WAIT_POD_READY_TIMEOUT),
        )
        .await
    }

    pub(crate) async fn try_get_worker_addr_by_task_id(&self, task_id: &str) -> Option<String> {
        if self.pods_map.contains_key(task_id) {
            return self.cached_dedicated_worker_addr(task_id).await;
        }
        if !self.config.shared_pool_enabled {
            return None;
        }
        let pod_name = self
            .shared_task_map
            .get(task_id)
            .map(|entry| entry.value().clone())?;
        self.get_shared_worker_addr_by_pod_name_if_ready(&pod_name)
            .await
    }

    async fn get_worker_addr_by_task_id_with_dedicated_timeout(
        &self,
        task_id: &str,
        dedicated_timeout: Duration,
    ) -> Option<String> {
        match self
            .wait_for_existing_dedicated_worker_with_timeout(task_id, dedicated_timeout)
            .await
        {
            Ok(Some(addr)) => return Some(addr),
            Ok(None) => {}
            Err(_) => return None,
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
        self.assign_worker_with_fallback_with_dedicated_timeout(
            task_id,
            data_size_gb,
            Duration::from_secs(DEFAULT_WAIT_POD_READY_TIMEOUT),
        )
        .await
    }

    async fn assign_worker_with_fallback_with_dedicated_timeout(
        &self,
        task_id: &str,
        data_size_gb: usize,
        dedicated_timeout: Duration,
    ) -> Result<String> {
        if let Some(addr) = self
            .wait_for_existing_dedicated_worker_with_timeout(task_id, dedicated_timeout)
            .await?
        {
            return Ok(addr);
        }

        if self.config.shared_pool_enabled {
            if let Some(addr) = self.get_shared_worker_addr_by_task_id(task_id).await {
                return Ok(addr);
            }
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

fn worker_pod_ready_condition(pod: &Pod) -> Option<&PodCondition> {
    if pod.metadata.deletion_timestamp.is_some() {
        return None;
    }
    pod.status
        .as_ref()?
        .conditions
        .as_ref()?
        .iter()
        .find(|condition| condition.type_ == "Ready" && condition.status == "True")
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
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use http::{Method, Request, Response, StatusCode};
    use hyper::Body;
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
    use tokio::sync::RwLock;
    use tower::service_fn;

    use crate::worker_scaler::{
        DEFAULT_NAMESPACE, DEFAULT_WORKER_PENDING_TIMEOUT_SEC, SharedWorkerPod, StsConfig,
        WORKER_SCALER_QUERY_FAILURES_LIMIT, WorkerPod, WorkerPodState, WorkerScaler,
        WorkerScalerConfig, WorkerScalerCore, find_sts_config, gen_default_shared_sts_configs,
        gen_default_sts_configs, get_shared_sts_config, new_worker_pod_name, new_worker_sts_name,
        new_worker_svc_name, parse_task_id_by_pod_name, parse_task_id_by_pvc_name,
        shared_desired_replicas, worker_pod_ready_condition,
    };

    #[derive(Clone, Debug)]
    struct RecordedKubeRequest {
        method: Method,
        uri: String,
    }

    fn json_response(status: StatusCode, body: Value) -> Response<Body> {
        Response::builder()
            .status(status)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&body).unwrap()))
            .unwrap()
    }

    fn already_exists_response() -> Response<Body> {
        json_response(
            StatusCode::CONFLICT,
            json!({
                "apiVersion": "v1",
                "kind": "Status",
                "status": "Failure",
                "message": "resource already exists",
                "reason": "AlreadyExists",
                "code": 409,
            }),
        )
    }

    fn kube_error_response(status: StatusCode, reason: &str) -> Response<Body> {
        json_response(
            status,
            json!({
                "apiVersion": "v1",
                "kind": "Status",
                "status": "Failure",
                "message": reason,
                "reason": reason,
                "code": status.as_u16(),
            }),
        )
    }

    fn kube_success_response() -> Response<Body> {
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

    fn deleting_sts_response(sts_name: &str) -> Response<Body> {
        json_response(
            StatusCode::OK,
            json!({
                "apiVersion": "apps/v1",
                "kind": "StatefulSet",
                "metadata": {
                    "name": sts_name,
                    "deletionTimestamp": chrono::Utc::now().to_rfc3339(),
                },
            }),
        )
    }

    fn empty_pvc_list_response() -> Response<Body> {
        json_response(
            StatusCode::OK,
            json!({
                "apiVersion": "v1",
                "kind": "PersistentVolumeClaimList",
                "metadata": {},
                "items": [],
            }),
        )
    }

    fn ready_pod_json(pod_name: &str) -> Value {
        json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": pod_name,
                "uid": format!("{}-uid", pod_name),
            },
            "status": {
                "conditions": [{
                    "status": "True",
                    "type": "Ready",
                }],
            },
        })
    }

    fn terminating_ready_pod_json(pod_name: &str) -> Value {
        let mut pod = ready_pod_json(pod_name);
        pod["metadata"]["deletionTimestamp"] = json!(chrono::Utc::now().to_rfc3339());
        pod
    }

    fn worker_sts_template() -> StatefulSet {
        serde_json::from_value(json!({
            "apiVersion": "apps/v1",
            "kind": "StatefulSet",
            "metadata": {
                "name": "worker-template",
            },
            "spec": {
                "serviceName": "worker-template",
                "selector": {
                    "matchLabels": {
                        "app": "worker-template",
                    },
                },
                "template": {
                    "metadata": {
                        "labels": {
                            "app": "worker-template",
                        },
                    },
                    "spec": {
                        "containers": [{
                            "name": "worker",
                            "image": "worker",
                            "env": [],
                            "volumeMounts": [{
                                "name": "data",
                                "mountPath": "/data",
                            }],
                        }],
                    },
                },
                "volumeClaimTemplates": [{
                    "metadata": {
                        "name": "data",
                    },
                    "spec": {
                        "accessModes": ["ReadWriteOnce"],
                        "resources": {
                            "requests": {
                                "storage": "1Gi",
                            },
                        },
                    },
                }],
            },
        }))
        .unwrap()
    }

    fn new_mock_worker_scaler<F>(
        mut config: WorkerScalerConfig,
        responder: F,
    ) -> (WorkerScaler, Arc<Mutex<Vec<RecordedKubeRequest>>>)
    where
        F: Fn(&RecordedKubeRequest) -> Response<Body> + Send + Sync + 'static,
    {
        config.merge_sts_configs(gen_default_sts_configs());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let recorded_requests = requests.clone();
        let responder = Arc::new(responder);
        let service = service_fn(move |request: Request<Body>| {
            let requests = recorded_requests.clone();
            let responder = responder.clone();
            async move {
                let request = RecordedKubeRequest {
                    method: request.method().clone(),
                    uri: request.uri().to_string(),
                };
                requests.lock().unwrap().push(request.clone());
                Ok::<_, Infallible>(responder(&request))
            }
        });
        let client = KubeClient::new(service, DEFAULT_NAMESPACE);
        let security_mgr = Arc::new(SecurityManager::default());
        let worker_scaler = WorkerScaler {
            core: Arc::new(WorkerScalerCore {
                sts_template: worker_sts_template(),
                svc_api: Api::namespaced(client.clone(), DEFAULT_NAMESPACE),
                sts_api: Api::namespaced(client.clone(), DEFAULT_NAMESPACE),
                pvc_api: Api::<PersistentVolumeClaim>::namespaced(
                    client.clone(),
                    DEFAULT_NAMESPACE,
                ),
                pod_api: Api::namespaced(client, DEFAULT_NAMESPACE),
                config,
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

    fn ready_pod(pod_name: &str) -> Pod {
        let mut pod = Pod::default();
        pod.metadata.name = Some(pod_name.to_string());
        pod.metadata.uid = Some(format!("{}-uid", pod_name));
        pod.status = Some(Default::default());
        pod.status.as_mut().unwrap().conditions = Some(vec![PodCondition {
            status: "True".to_string(),
            type_: "Ready".to_string(),
            ..Default::default()
        }]);
        pod
    }

    fn ready_pod_with_uid(
        pod_name: &str,
        pod_uid: &str,
        ready_at: chrono::DateTime<chrono::Utc>,
    ) -> Pod {
        let mut pod = ready_pod(pod_name);
        pod.metadata.uid = Some(pod_uid.to_string());
        pod.status.as_mut().unwrap().conditions.as_mut().unwrap()[0].last_transition_time =
            Some(Time(ready_at));
        pod
    }

    fn new_worker_pvc_name(pvc_template_name: &str, task_id: &str) -> String {
        format!("{}-ldw-{}-0", pvc_template_name, task_id)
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
    fn test_worker_pod_init_uses_local_ready_observation_time() {
        let task_id = "1-task-ready-local-time-0";
        let pod_name = new_worker_pod_name(task_id);
        let mut pod = ready_pod(&pod_name);
        let start_time = chrono::Utc::now() - chrono::Duration::hours(1);
        pod.status.as_mut().unwrap().start_time = Some(Time(start_time));
        pod.metadata.creation_timestamp =
            Some(Time(chrono::Utc::now() - chrono::Duration::hours(2)));
        let before_init = chrono::Utc::now().timestamp();
        let mut worker_pod = WorkerPod::new(pod_name);

        worker_pod.init(task_id, &pod);

        let after_init = chrono::Utc::now().timestamp();
        assert!(worker_pod.started_at >= before_init);
        assert!(worker_pod.started_at <= after_init);
        assert_eq!(worker_pod.updated_at, worker_pod.started_at);
        assert_eq!(worker_pod.svc_name, new_worker_svc_name(task_id));
    }

    #[test]
    fn test_worker_pod_ready_observation_time_preserves_warm_up() {
        let task_id = "1-task-ready-warm-up-0";
        let pod_name = new_worker_pod_name(task_id);
        let mut pod = ready_pod(&pod_name);
        pod.status.as_mut().unwrap().start_time =
            Some(Time(chrono::Utc::now() - chrono::Duration::hours(1)));
        pod.metadata.creation_timestamp =
            Some(Time(chrono::Utc::now() - chrono::Duration::hours(2)));
        let mut worker_pod = WorkerPod::new(pod_name);

        worker_pod.init(task_id, &pod);
        worker_pod.update_task_states(Some(vec![]), worker_pod.started_at + 599, 600, 150, 50, 200);

        assert!(!worker_pod.cleanup);
    }

    #[test]
    fn test_recovered_worker_arms_pending_deadline_after_unready_observation() {
        let now_timestamp = chrono::Utc::now().timestamp();
        let mut worker_pod = WorkerPod::from_existing("recovered-worker".to_string());

        assert!(!worker_pod.pending_expired(
            now_timestamp + DEFAULT_WORKER_PENDING_TIMEOUT_SEC,
            DEFAULT_WORKER_PENDING_TIMEOUT_SEC
        ));

        worker_pod.mark_pending(now_timestamp);

        assert!(!worker_pod.pending_expired(
            now_timestamp + DEFAULT_WORKER_PENDING_TIMEOUT_SEC - 1,
            DEFAULT_WORKER_PENDING_TIMEOUT_SEC
        ));
        assert!(worker_pod.pending_expired(
            now_timestamp + DEFAULT_WORKER_PENDING_TIMEOUT_SEC,
            DEFAULT_WORKER_PENDING_TIMEOUT_SEC
        ));
    }

    #[test]
    fn test_worker_pod_ready_condition_rejects_non_ready_pod() {
        let pod_name = new_worker_pod_name("1-task-not-ready-0");
        let mut pod = ready_pod(&pod_name);
        pod.status.as_mut().unwrap().conditions.as_mut().unwrap()[0].status = "False".to_string();

        assert!(worker_pod_ready_condition(&pod).is_none());
    }

    #[test]
    fn test_worker_pod_ready_condition_rejects_terminating_pod() {
        let pod_name = new_worker_pod_name("1-task-terminating-0");
        let mut pod = ready_pod(&pod_name);
        assert!(worker_pod_ready_condition(&pod).is_some());

        pod.metadata.deletion_timestamp = Some(Time(chrono::Utc::now()));

        assert!(worker_pod_ready_condition(&pod).is_none());
    }

    #[test]
    fn test_worker_pod_reinitializes_for_replacement_uid() {
        let task_id = "1-task-replaced-pod-0";
        let pod_name = new_worker_pod_name(task_id);
        let first_ready_at = chrono::Utc::now() - chrono::Duration::minutes(10);
        let mut worker_pod = WorkerPod::new(pod_name.clone());
        worker_pod.init(
            task_id,
            &ready_pod_with_uid(&pod_name, "first-uid", first_ready_at),
        );
        worker_pod.query_failures = 3;

        let same_pod_ready_at = chrono::Utc::now() - chrono::Duration::minutes(5);
        worker_pod.init(
            task_id,
            &ready_pod_with_uid(&pod_name, "first-uid", same_pod_ready_at),
        );
        assert_eq!(worker_pod.started_at, first_ready_at.timestamp());
        assert_eq!(worker_pod.query_failures, 3);

        let replacement_ready_at = chrono::Utc::now();
        worker_pod.init(
            task_id,
            &ready_pod_with_uid(&pod_name, "replacement-uid", replacement_ready_at),
        );
        assert_eq!(worker_pod.started_at, replacement_ready_at.timestamp());
        assert_eq!(worker_pod.updated_at, replacement_ready_at.timestamp());
        assert_eq!(worker_pod.query_failures, 0);
        assert!(matches!(
            worker_pod.state,
            WorkerPodState::Ready { ref pod_uid } if pod_uid.as_deref() == Some("replacement-uid")
        ));
    }

    #[tokio::test]
    async fn test_create_worker_failure_removes_new_reservation() {
        let task_id = "1-task-create-failed-0";
        let (worker_scaler, requests) =
            new_mock_worker_scaler(Default::default(), move |request| match request.method {
                Method::POST if request.uri.contains("/statefulsets") => {
                    kube_error_response(StatusCode::INTERNAL_SERVER_ERROR, "InternalError")
                }
                Method::DELETE => kube_success_response(),
                Method::GET if request.uri.contains("/persistentvolumeclaims") => {
                    empty_pvc_list_response()
                }
                _ => panic!("unexpected kubernetes request: {:?}", request),
            });

        let result = worker_scaler.create_worker(task_id, 1).await;

        assert!(result.is_err());
        assert!(!worker_scaler.pods_map.contains_key(task_id));
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 4);
        assert_eq!(requests[0].method, Method::POST);
        assert_eq!(requests[1].method, Method::DELETE);
        assert_eq!(requests[2].method, Method::DELETE);
        assert_eq!(requests[3].method, Method::GET);
    }

    #[tokio::test]
    async fn test_service_creation_failure_removes_new_reservation() {
        let task_id = "1-task-service-create-failed-0";
        let (worker_scaler, requests) =
            new_mock_worker_scaler(Default::default(), move |request| match request.method {
                Method::POST if request.uri.contains("/statefulsets") => already_exists_response(),
                Method::POST if request.uri.contains("/services") => {
                    kube_error_response(StatusCode::INTERNAL_SERVER_ERROR, "InternalError")
                }
                Method::DELETE => kube_success_response(),
                Method::GET if request.uri.contains("/persistentvolumeclaims") => {
                    empty_pvc_list_response()
                }
                _ => panic!("unexpected kubernetes request: {:?}", request),
            });

        let result = worker_scaler.create_worker(task_id, 1).await;

        assert!(result.is_err());
        assert!(!worker_scaler.pods_map.contains_key(task_id));
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 5);
        assert_eq!(requests[0].method, Method::POST);
        assert_eq!(requests[1].method, Method::POST);
        assert_eq!(requests[2].method, Method::DELETE);
        assert_eq!(requests[3].method, Method::DELETE);
        assert_eq!(requests[4].method, Method::GET);
    }

    #[tokio::test]
    async fn test_cleanup_failure_retains_dedicated_reservation() {
        let task_id = "1-task-cleanup-failed-0";
        let (worker_scaler, requests) =
            new_mock_worker_scaler(Default::default(), move |request| match request.method {
                Method::POST if request.uri.contains("/statefulsets") => {
                    kube_error_response(StatusCode::INTERNAL_SERVER_ERROR, "InternalError")
                }
                Method::DELETE if request.uri.contains("/statefulsets") => {
                    kube_error_response(StatusCode::INTERNAL_SERVER_ERROR, "InternalError")
                }
                _ => panic!("unexpected kubernetes request: {:?}", request),
            });

        let result = worker_scaler.create_worker(task_id, 1).await;

        assert!(result.is_err());
        assert!(worker_scaler.pods_map.contains_key(task_id));
        let worker_pod = worker_scaler.worker_pod(task_id).unwrap();
        let worker_pod = worker_pod.read().await;
        assert!(worker_pod.cleanup);
        assert!(worker_scaler.get_worker_addr(&worker_pod).is_none());
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].method, Method::POST);
        assert_eq!(requests[1].method, Method::DELETE);
    }

    #[tokio::test]
    async fn test_cleanup_failure_is_retried_before_deleting_dependents() {
        let task_id = "1-task-cleanup-retry-0";
        let delete_attempts = Arc::new(AtomicUsize::new(0));
        let delete_attempts_for_responder = delete_attempts.clone();
        let (worker_scaler, requests) =
            new_mock_worker_scaler(Default::default(), move |request| match request.method {
                Method::DELETE if request.uri.contains("/statefulsets") => {
                    if delete_attempts_for_responder.fetch_add(1, Ordering::SeqCst) == 0 {
                        kube_error_response(StatusCode::INTERNAL_SERVER_ERROR, "InternalError")
                    } else {
                        kube_success_response()
                    }
                }
                Method::DELETE if request.uri.contains("/services") => kube_success_response(),
                Method::GET if request.uri.contains("/persistentvolumeclaims") => {
                    empty_pvc_list_response()
                }
                _ => panic!("unexpected kubernetes request: {:?}", request),
            });
        let mut worker_pod = WorkerPod::new(new_worker_pod_name(task_id));
        worker_pod.request_cleanup();
        worker_scaler
            .pods_map
            .insert(task_id.to_string(), Arc::new(RwLock::new(worker_pod)));

        worker_scaler.maybe_clean_up(task_id).await;

        assert!(worker_scaler.pods_map.contains_key(task_id));
        assert_eq!(delete_attempts.load(Ordering::SeqCst), 1);
        assert_eq!(requests.lock().unwrap().len(), 1);

        worker_scaler.maybe_clean_up(task_id).await;

        assert!(!worker_scaler.pods_map.contains_key(task_id));
        assert_eq!(delete_attempts.load(Ordering::SeqCst), 2);
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 4);
        assert!(requests[0].uri.contains("/statefulsets/"));
        assert!(requests[1].uri.contains("/statefulsets/"));
        assert!(requests[2].uri.contains("/services/"));
        assert!(requests[3].uri.contains("/persistentvolumeclaims"));
    }

    #[tokio::test]
    async fn test_cleanup_waits_until_statefulset_is_deleted() {
        let task_id = "1-task-cleanup-in-progress-0";
        let sts_name = new_worker_sts_name(task_id);
        let delete_attempts = Arc::new(AtomicUsize::new(0));
        let delete_attempts_for_responder = delete_attempts.clone();
        let (worker_scaler, requests) =
            new_mock_worker_scaler(Default::default(), move |request| match request.method {
                Method::DELETE if request.uri.contains("/statefulsets") => {
                    if delete_attempts_for_responder.fetch_add(1, Ordering::SeqCst) == 0 {
                        deleting_sts_response(&sts_name)
                    } else {
                        kube_success_response()
                    }
                }
                Method::DELETE if request.uri.contains("/services") => kube_success_response(),
                Method::GET if request.uri.contains("/persistentvolumeclaims") => {
                    empty_pvc_list_response()
                }
                _ => panic!("unexpected kubernetes request: {:?}", request),
            });
        let mut worker_pod = WorkerPod::new(new_worker_pod_name(task_id));
        worker_pod.request_cleanup();
        worker_scaler
            .pods_map
            .insert(task_id.to_string(), Arc::new(RwLock::new(worker_pod)));

        worker_scaler.maybe_clean_up(task_id).await;

        assert!(worker_scaler.pods_map.contains_key(task_id));
        assert_eq!(requests.lock().unwrap().len(), 1);
        let result = worker_scaler.create_worker(task_id, 1).await;
        assert!(matches!(result, Err(crate::error::Error::CheckError(_))));
        assert_eq!(requests.lock().unwrap().len(), 1);

        worker_scaler.maybe_clean_up(task_id).await;

        assert!(!worker_scaler.pods_map.contains_key(task_id));
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 4);
        assert!(requests[0].uri.contains("/statefulsets/"));
        assert!(requests[1].uri.contains("/statefulsets/"));
        assert!(requests[2].uri.contains("/services/"));
        assert!(requests[3].uri.contains("/persistentvolumeclaims"));
    }

    #[tokio::test]
    async fn test_terminating_dedicated_worker_invalidates_cached_address() {
        let task_id = "1-task-terminating-ready-0";
        let pod_name = new_worker_pod_name(task_id);
        let expected_pod_path = format!("/pods/{}", pod_name);
        let response_pod_name = pod_name.clone();
        let (worker_scaler, requests) =
            new_mock_worker_scaler(Default::default(), move |request| match request.method {
                Method::GET if request.uri.contains(&expected_pod_path) => json_response(
                    StatusCode::OK,
                    terminating_ready_pod_json(&response_pod_name),
                ),
                _ => panic!("unexpected kubernetes request: {:?}", request),
            });
        let mut worker_pod = WorkerPod::new(pod_name);
        worker_pod.init(task_id, &ready_pod(&new_worker_pod_name(task_id)));
        assert!(worker_scaler.get_worker_addr(&worker_pod).is_some());
        worker_scaler
            .pods_map
            .insert(task_id.to_string(), Arc::new(RwLock::new(worker_pod)));

        worker_scaler.maybe_clean_up(task_id).await;
        let worker_addr = worker_scaler
            .get_dedicated_worker_addr_by_task_id_with_timeout(task_id, Duration::ZERO)
            .await;

        assert!(worker_addr.is_none());
        let worker_pod = worker_scaler.worker_pod(task_id).unwrap();
        let worker_pod = worker_pod.read().await;
        assert!(!worker_pod.is_ready());
        assert!(worker_pod.svc_name.is_empty());
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].method, Method::GET);
    }

    #[tokio::test]
    async fn test_missing_dedicated_worker_invalidates_cached_address() {
        let task_id = "1-task-missing-ready-0";
        let pod_name = new_worker_pod_name(task_id);
        let expected_pod_path = format!("/pods/{}", pod_name);
        let (worker_scaler, requests) =
            new_mock_worker_scaler(Default::default(), move |request| match request.method {
                Method::GET if request.uri.contains(&expected_pod_path) => {
                    kube_error_response(StatusCode::NOT_FOUND, "NotFound")
                }
                _ => panic!("unexpected kubernetes request: {:?}", request),
            });
        let mut worker_pod = WorkerPod::new(pod_name);
        worker_pod.init(task_id, &ready_pod(&new_worker_pod_name(task_id)));
        worker_scaler
            .pods_map
            .insert(task_id.to_string(), Arc::new(RwLock::new(worker_pod)));

        worker_scaler.maybe_clean_up(task_id).await;
        let worker_addr = worker_scaler
            .get_dedicated_worker_addr_by_task_id_with_timeout(task_id, Duration::ZERO)
            .await;

        assert!(worker_addr.is_none());
        let worker_pod = worker_scaler.worker_pod(task_id).unwrap();
        let worker_pod = worker_pod.read().await;
        assert!(!worker_pod.is_ready());
        assert!(worker_pod.svc_name.is_empty());
        assert!(worker_scaler.pods_map.contains_key(task_id));
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].method, Method::GET);
    }

    #[tokio::test]
    async fn test_kubernetes_get_error_does_not_trigger_pending_cleanup() {
        let task_id = "1-task-kubernetes-get-error-0";
        let pod_name = new_worker_pod_name(task_id);
        let expected_pod_path = format!("/pods/{}", pod_name);
        let (worker_scaler, requests) =
            new_mock_worker_scaler(Default::default(), move |request| match request.method {
                Method::GET if request.uri.contains(&expected_pod_path) => {
                    kube_error_response(StatusCode::INTERNAL_SERVER_ERROR, "InternalError")
                }
                _ => panic!("unexpected kubernetes request: {:?}", request),
            });
        let mut worker_pod = WorkerPod::new(pod_name);
        worker_pod.state = WorkerPodState::Pending {
            since: chrono::Utc::now().timestamp() - DEFAULT_WORKER_PENDING_TIMEOUT_SEC - 1,
        };
        worker_scaler
            .pods_map
            .insert(task_id.to_string(), Arc::new(RwLock::new(worker_pod)));

        worker_scaler.maybe_clean_up(task_id).await;

        let worker_pod = worker_scaler.worker_pod(task_id).unwrap();
        let worker_pod = worker_pod.read().await;
        assert!(!worker_pod.cleanup);
        assert!(worker_scaler.pods_map.contains_key(task_id));
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].method, Method::GET);
    }

    #[tokio::test]
    async fn test_try_get_pending_dedicated_worker_does_not_fall_back_to_shared_pool() {
        let task_id = "1-task-pending-probe-0";
        let pod_name = new_worker_pod_name(task_id);
        let config = WorkerScalerConfig {
            shared_pool_enabled: true,
            ..Default::default()
        };
        let (worker_scaler, requests) = new_mock_worker_scaler(config, move |request| {
            panic!("unexpected kubernetes request: {:?}", request)
        });
        worker_scaler.pods_map.insert(
            task_id.to_string(),
            Arc::new(RwLock::new(WorkerPod::new(pod_name))),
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

        let worker_addr = worker_scaler.try_get_worker_addr_by_task_id(task_id).await;

        assert!(worker_addr.is_none());
        assert!(worker_scaler.pods_map.contains_key(task_id));
        let requests = requests.lock().unwrap();
        assert!(requests.is_empty());
    }

    #[tokio::test]
    async fn test_pending_dedicated_worker_timeout_does_not_start_a_second_wait() {
        let task_id = "1-task-pending-timeout-0";
        let pod_name = new_worker_pod_name(task_id);
        let config = WorkerScalerConfig {
            shared_pool_enabled: true,
            ..Default::default()
        };
        let (worker_scaler, requests) = new_mock_worker_scaler(config, move |request| {
            panic!("unexpected kubernetes request: {:?}", request)
        });
        worker_scaler.pods_map.insert(
            task_id.to_string(),
            Arc::new(RwLock::new(WorkerPod::new(pod_name))),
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

        let result = worker_scaler
            .assign_worker_with_fallback_with_dedicated_timeout(task_id, 1, Duration::ZERO)
            .await;

        assert!(matches!(result, Err(crate::error::Error::CheckError(_))));
        assert!(worker_scaler.pods_map.contains_key(task_id));
        let requests = requests.lock().unwrap();
        assert!(requests.is_empty());
    }

    #[tokio::test]
    async fn test_pending_dedicated_worker_remains_owned_when_shared_pool_disabled() {
        let task_id = "1-task-pending-shared-disabled-0";
        let pod_name = new_worker_pod_name(task_id);
        let (worker_scaler, requests) =
            new_mock_worker_scaler(Default::default(), move |request| {
                panic!("unexpected kubernetes request: {:?}", request)
            });
        worker_scaler.pods_map.insert(
            task_id.to_string(),
            Arc::new(RwLock::new(WorkerPod::new(pod_name))),
        );

        let result = worker_scaler
            .wait_for_existing_dedicated_worker_with_timeout(task_id, Duration::ZERO)
            .await;

        assert!(matches!(result, Err(crate::error::Error::CheckError(_))));
        assert!(worker_scaler.pods_map.contains_key(task_id));
        assert!(requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_expired_pending_dedicated_worker_falls_back_to_shared_pool() {
        let task_id = "1-task-pending-expired-0";
        let pod_name = new_worker_pod_name(task_id);
        let expected_pod_path = format!("/pods/{}", pod_name);
        let config = WorkerScalerConfig {
            shared_pool_enabled: true,
            ..Default::default()
        };
        let (worker_scaler, requests) =
            new_mock_worker_scaler(config, move |request| match request.method {
                Method::GET if request.uri.contains(&expected_pod_path) => {
                    kube_error_response(StatusCode::NOT_FOUND, "NotFound")
                }
                Method::DELETE => kube_success_response(),
                Method::GET if request.uri.contains("/persistentvolumeclaims") => {
                    empty_pvc_list_response()
                }
                _ => panic!("unexpected kubernetes request: {:?}", request),
            });
        let mut worker_pod = WorkerPod::new(pod_name);
        worker_pod.state = WorkerPodState::Pending {
            since: chrono::Utc::now().timestamp() - DEFAULT_WORKER_PENDING_TIMEOUT_SEC - 1,
        };
        worker_scaler
            .pods_map
            .insert(task_id.to_string(), Arc::new(RwLock::new(worker_pod)));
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

        worker_scaler.maybe_clean_up(task_id).await;
        let worker_addr = worker_scaler
            .get_worker_addr_by_task_id_with_dedicated_timeout(task_id, Duration::ZERO)
            .await
            .unwrap();

        assert!(worker_addr.contains(shared_pod_name));
        assert!(!worker_scaler.pods_map.contains_key(task_id));
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 4);
        assert_eq!(requests[0].method, Method::GET);
        assert_eq!(requests[1].method, Method::DELETE);
        assert_eq!(requests[2].method, Method::DELETE);
        assert_eq!(requests[3].method, Method::GET);
    }

    #[tokio::test]
    async fn test_ready_dedicated_worker_retry_does_not_fall_back_to_shared_pool() {
        let task_id = "1-task-ready-dedicated-retry-0";
        let mut config = WorkerScalerConfig {
            shared_pool_enabled: true,
            worker_count_limit: 1,
            ..Default::default()
        };
        config.shared_min_replicas = 1;
        let (worker_scaler, requests) = new_mock_worker_scaler(config, move |request| {
            panic!("unexpected kubernetes request: {:?}", request)
        });
        let mut worker_pod = WorkerPod::new(new_worker_pod_name(task_id));
        worker_pod.init(task_id, &ready_pod(&new_worker_pod_name(task_id)));
        worker_scaler
            .pods_map
            .insert(task_id.to_string(), Arc::new(RwLock::new(worker_pod)));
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

        let worker_addr = worker_scaler
            .assign_worker_with_fallback_with_dedicated_timeout(task_id, 1, Duration::ZERO)
            .await
            .unwrap();

        assert!(worker_addr.contains(&new_worker_svc_name(task_id)));
        assert!(!worker_addr.contains(shared_pod_name));
        let requests = requests.lock().unwrap();
        assert!(requests.is_empty());
    }

    #[tokio::test]
    async fn test_cached_dedicated_worker_lookup_does_not_query_kubernetes() {
        let task_id = "1-task-cached-ready-0";
        let (worker_scaler, requests) =
            new_mock_worker_scaler(Default::default(), move |request| {
                panic!("unexpected kubernetes request: {:?}", request)
            });
        let mut worker_pod = WorkerPod::new(new_worker_pod_name(task_id));
        worker_pod.init(task_id, &ready_pod(&new_worker_pod_name(task_id)));
        worker_scaler
            .pods_map
            .insert(task_id.to_string(), Arc::new(RwLock::new(worker_pod)));

        let immediate_addr = worker_scaler.try_get_worker_addr_by_task_id(task_id).await;
        let waiting_addr = worker_scaler
            .get_dedicated_worker_addr_by_task_id_with_timeout(task_id, Duration::ZERO)
            .await;

        assert_eq!(immediate_addr, waiting_addr);
        assert!(immediate_addr.is_some());
        assert!(requests.lock().unwrap().is_empty());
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
        }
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
