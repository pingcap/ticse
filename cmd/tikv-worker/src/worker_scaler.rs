// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{hash_map::Entry, HashMap},
    default::Default,
    fs,
    ops::Deref,
    str::FromStr,
    sync::Arc,
    time::Duration,
};

use futures::StreamExt;
use http::Uri;
use hyper::client::HttpConnector;
use k8s_openapi::{
    api::{
        apps::v1::StatefulSet,
        core::v1::{EnvVar, PersistentVolumeClaim, Pod},
    },
    serde_json,
};
use kube::{
    api::{Api, AttachParams, AttachedProcess, ListParams, PostParams, ResourceExt},
    Client as KubeClient,
};
use load_data::task::LoadTaskStates;
use serde_json::json;
use tikv_util::{box_err, error, info, time::Instant, warn};
use tokio::sync::Mutex;

const EXPIRE_CHECK_SECONDS: i64 = 60 * 10;
const EXPIRE_PVC_SECONDS: i64 = 60 * 10;
const CLEAN_UP_WORKER_TICK_INTERVAL: u64 = 30;
const DEFAULT_LOAD_DATA_WORKER_NAME: &str = "load-data-worker";
const DEFAULT_LOAD_DATA_WORKER_PORT: u16 = 19500;
const DEFAULT_SPAWN_MIN_SIZE: u64 = 2 * 1024 * 1024 * 1024;
const DEFAULT_SPAWN_RUNNING_TASKS: usize = 4;
const DEFAULT_NAMESPACE: &str = "tidb-serverless";
const DEFAULT_TEMPLATE_STS_NAME: &str = "tikv-api";

const K8S_LABEL_NAME: &str = "app.kubernetes.io/name";
const K8S_NAMESPACE_PATH: &str = "/var/run/secrets/kubernetes.io/serviceaccount/namespace";

pub const LOAD_DATA_WORKER_ENV: &str = "TIKV_LOAD_DATA_WORKER";

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct WorkerScalerConfig {
    pub run: bool,
    pub namespace: String,
    pub template_sts_name: String,
    pub name: String,
    pub worker_port: u16,
    pub spawn_min_size: u64,
    pub spawn_min_running_tasks: usize,
}

impl Default for WorkerScalerConfig {
    fn default() -> Self {
        Self {
            run: true,
            namespace: DEFAULT_NAMESPACE.to_string(),
            template_sts_name: DEFAULT_TEMPLATE_STS_NAME.to_string(),
            name: DEFAULT_LOAD_DATA_WORKER_NAME.to_string(),
            worker_port: DEFAULT_LOAD_DATA_WORKER_PORT,
            spawn_min_size: DEFAULT_SPAWN_MIN_SIZE,
            spawn_min_running_tasks: DEFAULT_SPAWN_RUNNING_TASKS,
        }
    }
}

impl WorkerScalerConfig {
    fn label_selector(&self) -> String {
        format!("{}={}", K8S_LABEL_NAME, self.name)
    }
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
    pvc_api: Api<PersistentVolumeClaim>,
    pod_api: Api<Pod>,
    config: WorkerScalerConfig,
    pvc_template_name: String,
    cluster_id: u64,
    in_k8s: bool,
    http_client: hyper::Client<HttpConnector>,
    pods_map: Mutex<HashMap<u64, WorkerPod>>, // task_id -> WorkerPod
}

#[derive(Clone, Debug, Default)]
pub(crate) struct WorkerPod {
    name: String,
    started_at: i64,
    ip: Option<String>,
    canceled: bool,
    finished_at: i64,
}

impl WorkerPod {
    fn new(pod: &Pod) -> Self {
        let mut worker_pod = Self::default();
        worker_pod.name = pod.name_any();
        if let Some(status) = &pod.status {
            if let Some(start) = &status.start_time {
                worker_pod.started_at = start.0.timestamp();
            }
            worker_pod.ip = status.pod_ip.clone();
        }
        worker_pod
    }
}

impl WorkerScaler {
    pub(crate) async fn new(cfg: &WorkerScalerConfig, cluster_id: u64) -> kube::Result<Self> {
        let kube_client = KubeClient::try_default().await?;
        let pvc_api: Api<PersistentVolumeClaim> =
            Api::namespaced(kube_client.clone(), &cfg.namespace);
        let sts_api: Api<StatefulSet> = Api::namespaced(kube_client.clone(), &cfg.namespace);
        let pod_api: Api<Pod> = Api::namespaced(kube_client.clone(), &cfg.namespace);
        let sts_template = sts_api.get(&cfg.template_sts_name).await?;
        let pvc_template_name = sts_template
            .spec
            .as_ref()
            .unwrap()
            .volume_claim_templates
            .as_ref()
            .unwrap()
            .first()
            .unwrap()
            .metadata
            .name
            .as_ref()
            .unwrap()
            .clone();
        let in_k8s = fs::read(K8S_NAMESPACE_PATH).is_ok();
        let worker_scaler = Self {
            core: Arc::new(WorkerScalerCore {
                sts_template,
                sts_api,
                pvc_api,
                pod_api,
                pods_map: Mutex::new(HashMap::new()),
                config: cfg.clone(),
                pvc_template_name,
                cluster_id,
                in_k8s,
                http_client: hyper::Client::new(),
            }),
        };
        worker_scaler.init().await?;
        Ok(worker_scaler)
    }

    pub(crate) async fn run(&self) {
        info!("worker scaler started");
        let interval = Duration::from_secs(CLEAN_UP_WORKER_TICK_INTERVAL);
        let mut timer = tokio::time::interval(interval);
        let pvc_ticks = EXPIRE_PVC_SECONDS as u64 / CLEAN_UP_WORKER_TICK_INTERVAL;
        let mut tick_cnt = 0;
        loop {
            timer.tick().await;
            self.clean_up_finished_workers().await;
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
        let mut pods = self.pod_api.list(&list_params).await?;
        let mut pods_map = self.pods_map.lock().await;
        for pod in pods.items.drain(..) {
            let name = pod.name_any();
            let task_id = parse_task_id_by_pod_name(name.as_str());
            info!("load pod {} task {}", name, task_id);
            pods_map.insert(task_id, WorkerPod::new(&pod));
        }
        Ok(())
    }

    async fn clean_up_finished_workers(&self) {
        let task_ids: Vec<u64> = self.pods_map.lock().await.keys().cloned().collect();
        for task_id in task_ids {
            self.maybe_clean_up(task_id).await;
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
        let pods_map = self.pods_map.lock().await;
        for pvc in pvcs.items.drain(..) {
            let name = pvc.name_any();
            let task_id = parse_task_id_by_pvc_name(&name);
            if task_id == 0 {
                error!("failed to parse task id from pvc name {}", name);
                continue;
            }
            if pods_map.contains_key(&task_id) {
                continue;
            }
            if let Some(creation_ts) = pvc.metadata.creation_timestamp {
                let creation_timestamp = creation_ts.0.timestamp();
                let creation_duration_secs = chrono::Utc::now().timestamp() - creation_timestamp;
                if creation_duration_secs > EXPIRE_PVC_SECONDS {
                    info!("delete orphan pvc {}", task_id);
                    self.delete_pvc(task_id).await;
                }
            }
        }
    }

    pub(crate) async fn create_worker(
        &self,
        task_id: u64,
        mut num_gb: usize,
    ) -> kube::Result<WorkerPod> {
        {
            let mut pods_map = self.pods_map.lock().await;
            match pods_map.entry(task_id) {
                Entry::Occupied(e) => {
                    if e.get().ip.is_some() {
                        return Ok(e.get().clone());
                    }
                }
                Entry::Vacant(e) => {
                    if num_gb < 4 {
                        num_gb = 4;
                    }
                    let sts_name = new_worker_sts_name(task_id);
                    self.create_sts(sts_name.clone(), num_gb).await?;
                    info!("created sts {:?}", sts_name);
                    let mut worker_pod = WorkerPod::default();
                    worker_pod.name = new_worker_pod_name(task_id);
                    e.insert(worker_pod);
                }
            }
        }
        let worker_pod = self
            .wait_worker_pod_ready(task_id, Duration::from_secs(60 * 5))
            .await?;
        let mut pods_map = self.pods_map.lock().await;
        pods_map.insert(task_id, worker_pod.clone());
        Ok(worker_pod)
    }

    async fn create_sts(&self, sts_name: String, num_gb: usize) -> kube::Result<()> {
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
        pod_metadata.labels = Some(
            serde_json::from_value(json!({
                K8S_LABEL_NAME: self.config.name.clone()
            }))
            .unwrap(),
        );
        let num_cores = if num_gb > 256 {
            16
        } else if num_gb > 64 {
            8
        } else if num_gb > 16 {
            4
        } else {
            2
        };
        let pod_template_spec = pod_template.spec.as_mut().unwrap();
        let pod_container = pod_template_spec.containers.first_mut().unwrap();
        let cpu = format!("{}", num_cores);
        let memory = format!("{}Gi", num_cores * 2);
        pod_container.resources = Some(
            serde_json::from_value(json!({
                "requests": {
                    "cpu": cpu,
                    "memory": memory
                },
                "limits": {
                    "cpu": cpu,
                    "memory": memory
                },
            }))
            .unwrap(),
        );
        let env = pod_container.env.as_mut().unwrap();
        env.push(EnvVar {
            name: LOAD_DATA_WORKER_ENV.to_string(),
            value: Some("true".to_string()),
            value_from: None,
        });
        let pvc_template = spec
            .volume_claim_templates
            .as_mut()
            .unwrap()
            .first_mut()
            .unwrap();
        pvc_template.metadata.labels = Some(
            serde_json::from_value(json!({
                K8S_LABEL_NAME: self.config.name.clone()
            }))
            .unwrap(),
        );
        let pvc_template_spec = pvc_template.spec.as_mut().unwrap();
        pvc_template_spec.resources = Some(
            serde_json::from_value(json!({
                "requests": {
                    "storage": format!("{}Gi", num_gb)
                }
            }))
            .unwrap(),
        );
        info!("create sts {:?}", sts_name);
        self.sts_api.create(&PostParams::default(), &sts).await?;
        Ok(())
    }

    async fn wait_worker_pod_ready(
        &self,
        task_id: u64,
        timeout: Duration,
    ) -> kube::Result<WorkerPod> {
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

            let pod = self.pod_api.get(&pod_name).await?;
            if pod.status.is_none() {
                continue;
            }
            let status = pod.status.as_ref().unwrap();
            if status.phase == Some("Running".into()) {
                return Ok(WorkerPod::new(&pod));
            }
        }
    }

    async fn delete_sts(&self, task_id: u64) {
        let sts_name = new_worker_sts_name(task_id);
        if let Err(err) = self.sts_api.delete(&sts_name, &Default::default()).await {
            warn!("delete sts {} err {:?}", sts_name, err);
        }
    }

    async fn delete_pvc(&self, task_id: u64) {
        let pvc_name = new_worker_pvc_name(&self.pvc_template_name, task_id);
        if let Err(err) = self.pvc_api.delete(&pvc_name, &Default::default()).await {
            warn!("delete pvc {} err {:?}", pvc_name, err);
        }
    }

    async fn get_pod_task_states(&self, worker_pod: &WorkerPod) -> Option<Vec<LoadTaskStates>> {
        let worker_addr = self.get_worker_addr(worker_pod)?;
        let load_data_url = self.get_worker_tasks_url(worker_addr);
        let resp_body = if self.in_k8s {
            let uri = Uri::from_str(load_data_url.as_str()).unwrap();
            let resp_fut = self.http_client.get(uri);
            let timeout_dur = Duration::from_secs(3);
            let result = tokio::time::timeout(timeout_dur, resp_fut).await.ok()?;
            let resp = result.ok()?;
            if !resp.status().is_success() {
                error!("pod task status error: {}", resp.status());
                return None;
            }
            let body = hyper::body::to_bytes(resp.into_body()).await.ok()?;
            String::from_utf8(body.to_vec()).ok()?
        } else {
            let ap = AttachParams::default();
            let proc = self
                .pod_api
                .exec(&worker_pod.name, vec!["curl", load_data_url.as_str()], &ap)
                .await
                .ok()?;
            get_proc_output(proc).await
        };
        let tasks: Vec<LoadTaskStates> = serde_json::from_str(&resp_body).ok()?;
        Some(tasks)
    }

    async fn get_pod_task_states_with_retry(
        &self,
        worker_pod: &WorkerPod,
    ) -> Option<Vec<LoadTaskStates>> {
        for _ in 0..6 {
            let tasks = self.get_pod_task_states(worker_pod).await;
            if tasks.is_some() {
                return tasks;
            }
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
        None
    }

    async fn maybe_clean_up(&self, task_id: u64) {
        let mut pods_map = self.pods_map.lock().await;
        let worker_pod_opt = pods_map.get_mut(&task_id);
        if worker_pod_opt.is_none() || worker_pod_opt.as_ref().unwrap().ip.is_none() {
            return;
        }
        let worker_pod = worker_pod_opt.unwrap();
        let now_timestamp = chrono::Utc::now().timestamp();
        if worker_pod.started_at > 0 {
            let start_duration_secs = now_timestamp - worker_pod.started_at;
            if start_duration_secs < EXPIRE_CHECK_SECONDS {
                return;
            }
        }
        let tasks = self.get_pod_task_states_with_retry(worker_pod).await;
        if tasks.is_none() {
            warn!("failed get pod task states for task {}", task_id);
            worker_pod.canceled = true;
        } else {
            let tasks = tasks.unwrap();
            if tasks.is_empty() {
                // the task is cleaned up by client and GCed by the load data worker.
                worker_pod.canceled = true;
            } else {
                let task = &tasks[0];
                if task.canceled {
                    // the task is cleaned up by client.
                    worker_pod.canceled = true;
                }
                if task.finished && worker_pod.finished_at == 0 {
                    worker_pod.finished_at = now_timestamp;
                }
            }
        }
        if worker_pod.finished_at > 0 {
            let finished_duration = now_timestamp - worker_pod.finished_at;
            if finished_duration > EXPIRE_CHECK_SECONDS {
                // The client finished the task but failed to explicit clean up.
                worker_pod.canceled = true;
            }
        }
        if worker_pod.canceled {
            info!("clean up task {}", task_id);
            self.delete_sts(task_id).await;
            self.delete_pvc(task_id).await;
            pods_map.remove(&task_id);
        }
    }

    pub(crate) fn get_worker_addr(&self, worker_pod: &WorkerPod) -> Option<String> {
        let ip = worker_pod.ip.as_ref()?;
        Some(format!(
            "http://{}.{}.pod.cluster.local:{}/load_data",
            ip.replace('.', "-"),
            &self.config.namespace,
            self.config.worker_port,
        ))
    }

    pub(crate) fn get_worker_tasks_url(&self, worker_addr: String) -> String {
        format!("{}?cluster_id={}", worker_addr, self.cluster_id)
    }
}

fn parse_task_id_by_pod_name(pod_name: &str) -> u64 {
    let fields: Vec<&str> = pod_name.split('-').collect();
    if fields.len() == 5 {
        return fields[3].parse::<u64>().unwrap_or(0);
    }
    0
}

fn parse_task_id_by_pvc_name(pvc_name: &str) -> u64 {
    let fields: Vec<&str> = pvc_name.split('-').collect();
    if fields.len() == 6 {
        return fields[4].parse::<u64>().unwrap_or(0);
    }
    0
}

fn new_worker_sts_name(task_id: u64) -> String {
    format!("load-data-worker-{}", task_id)
}

fn new_worker_pod_name(task_id: u64) -> String {
    format!("load-data-worker-{}-0", task_id)
}

fn new_worker_pvc_name(pvc_template_name: &str, task_id: u64) -> String {
    format!("{}-load-data-worker-{}-0", pvc_template_name, task_id)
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


