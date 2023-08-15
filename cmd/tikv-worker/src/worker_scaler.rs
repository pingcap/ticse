// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{HashMap, VecDeque},
    default::Default,
    fs,
    str::FromStr,
    time::Duration,
};

use async_trait::async_trait;
use futures::StreamExt;
use http::Uri;
use hyper::client::HttpConnector;
use k8s_openapi::{
    api::{apps::v1::Deployment, core::v1::Pod},
    serde_json,
};
use kube::{
    api::{Api, AttachParams, AttachedProcess, ListParams, Patch, PatchParams, ResourceExt},
    Client as KubeClient, Resource,
};
use tikv_util::{error, info};

const WORKER_SCALE_OUT_SAMPLES: usize = 3;
const WORKER_SCALE_IN_SAMPLES: usize = 30;

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct WorkerScalerConfig {
    pub run: bool,
    pub namespace: String,
    pub label: String,
    pub worker_port: u16,
    pub cpu_max_ratio: f64,
    pub cpu_min_ratio: f64,
    pub sample_interval: f64,
    pub max_replicas: usize,
}

impl Default for WorkerScalerConfig {
    fn default() -> Self {
        Self {
            run: false,
            namespace: "tidb-serverless".to_string(),
            label: "app.kubernetes.io/name=tikv-worker".to_string(),
            worker_port: 19000,
            cpu_max_ratio: 0.7,
            cpu_min_ratio: 0.5,
            sample_interval: 10.0,
            max_replicas: 64,
        }
    }
}

pub(crate) async fn new_worker_scaler(cfg: &WorkerScalerConfig) -> kube::Result<WorkerScaler> {
    let kube_client = KubeClient::try_default().await?;
    let pods: Api<Pod> = Api::namespaced(kube_client.clone(), &cfg.namespace);
    let worker_pods = WorkerPods::new(pods, cfg);
    let deploy: Api<Deployment> = Api::namespaced(kube_client.clone(), &cfg.namespace);
    let worker_deploy = WorkerDeploy::new(deploy);
    let worker_scaler =
        WorkerScaler::new(cfg, Box::new(worker_pods), Box::new(worker_deploy)).await?;
    Ok(worker_scaler)
}

pub struct WorkerScaler {
    pods: Box<dyn WorkerPodsApi>,
    deploy: Box<dyn WorkerDeployApi>,
    config: WorkerScalerConfig,
    cpu_usages: HashMap<String, CpuUsage>,
    cpu_usages_samples: VecDeque<(f64, usize)>,
    current_replicas: usize,
}

impl WorkerScaler {
    pub(crate) async fn new(
        cfg: &WorkerScalerConfig,
        pods: Box<dyn WorkerPodsApi>,
        deploy: Box<dyn WorkerDeployApi>,
    ) -> kube::Result<Self> {
        let current_replicas = deploy.get_replica().await?;
        Ok(Self {
            pods,
            deploy,
            config: cfg.clone(),
            cpu_usages: HashMap::default(),
            cpu_usages_samples: VecDeque::default(),
            current_replicas,
        })
    }

    pub(crate) async fn run(&mut self) {
        info!("worker scaler started");
        let interval = Duration::from_secs(self.config.sample_interval as u64);
        let mut timer = tokio::time::interval(interval);
        loop {
            timer.tick().await;
            if let Err(err) = self.update_cpu_usage().await {
                error!("update cpu usage error: {}", err);
                continue;
            }
            if let Err(err) = self.update_replica().await {
                error!("update replica error: {}", err);
            }
        }
    }

    async fn update_cpu_usage(&mut self) -> kube::Result<()> {
        let mut total_cpu_quota = 0.0;
        let mut total_cpu_delta = 0.0;
        let mut replicas = 0;
        let mut max_pod_ratio = 0.0;
        let pods = self.pods.get_pods().await?;
        for pod in &pods {
            let pod_cpu_usage = self.pods.get_pod_cpu_usage(pod).await;
            if pod_cpu_usage.is_none() {
                continue;
            }
            let cpu_usage = pod_cpu_usage.unwrap();
            total_cpu_quota += cpu_usage.cpu_quota;
            let pod_name = pod.name_any();
            if let Some(last) = self.cpu_usages.get(&pod_name) {
                if last.cpu_seconds > 0.0 && last.cpu_seconds < cpu_usage.cpu_seconds {
                    let pod_cpu_delta = cpu_usage.cpu_seconds - last.cpu_seconds;
                    let pod_cpu_ratio =
                        pod_cpu_delta / (cpu_usage.cpu_quota * self.config.sample_interval);
                    total_cpu_delta += pod_cpu_delta;
                    if max_pod_ratio < pod_cpu_ratio {
                        max_pod_ratio = pod_cpu_ratio;
                    }
                }
            }
            self.cpu_usages.insert(pod_name, cpu_usage);
            replicas += 1;
        }
        let cpu_usage_ratio = total_cpu_delta / (total_cpu_quota * self.config.sample_interval);
        info!(
            "total cpu usage ratio: {}, max cpu usage ratio: {}, replicas: {}",
            cpu_usage_ratio, max_pod_ratio, replicas
        );
        self.cpu_usages_samples
            .push_back((cpu_usage_ratio, replicas));
        if self.cpu_usages_samples.len() > WORKER_SCALE_IN_SAMPLES {
            self.cpu_usages_samples.pop_front();
        }
        self.current_replicas = self.deploy.get_replica().await?;
        Ok(())
    }

    async fn update_replica(&self) -> kube::Result<()> {
        let new_replicas = if self.need_scale_out() {
            self.current_replicas + 1
        } else if self.need_scale_in() {
            self.current_replicas - 1
        } else {
            self.current_replicas
        };
        if new_replicas != self.current_replicas {
            info!(
                "scale tikv-worker to {} replicas, samples: {:?}",
                new_replicas, self.cpu_usages_samples
            );
            self.deploy.update_replica(new_replicas).await?;
        }
        Ok(())
    }

    fn need_scale_out(&self) -> bool {
        let num_samples = self.cpu_usages_samples.len();
        if num_samples < WORKER_SCALE_OUT_SAMPLES {
            // didn't get enough data.
            return false;
        }
        if self.current_replicas >= self.config.max_replicas {
            // already reached max replicas.
            return false;
        }
        if self
            .cpu_usages_samples
            .iter()
            .skip(num_samples - 3)
            .any(|&(ratio, _)| ratio < self.config.cpu_max_ratio)
        {
            // any sample ratio didn't reach max cpu usage, we will not scale out.
            return false;
        }
        // the last sample replica count reached current.
        let &(_, replicas) = self.cpu_usages_samples.back().unwrap();
        replicas == self.current_replicas
    }

    fn need_scale_in(&self) -> bool {
        if self.current_replicas <= 1 {
            // no need to scale in.
            return false;
        }
        if self.cpu_usages_samples.len() < WORKER_SCALE_IN_SAMPLES {
            // didn't get enough data.
            return false;
        }
        self.cpu_usages_samples.iter().all(|&(ratio, _)| {
            // All samples reached min cpu usage, we will scale in.
            ratio < self.config.cpu_min_ratio
        })
    }
}

#[async_trait]
pub(crate) trait WorkerPodsApi: Send + Sync {
    async fn get_pods(&self) -> kube::Result<Vec<Pod>>;
    async fn get_pod_cpu_usage(&self, pod: &Pod) -> Option<CpuUsage>;
}

struct WorkerPods {
    pods: Api<Pod>,
    in_cluster: bool,
    http_client: hyper::Client<HttpConnector>,
    port: u16,
}

impl WorkerPods {
    fn new(pods: Api<Pod>, cfg: &WorkerScalerConfig) -> Self {
        let in_cluster =
            fs::read("/var/run/secrets/kubernetes.io/serviceaccount/namespace").is_ok();
        Self {
            pods,
            in_cluster,
            http_client: hyper::Client::new(),
            port: cfg.worker_port,
        }
    }
}

#[async_trait]
impl WorkerPodsApi for WorkerPods {
    async fn get_pods(&self) -> kube::Result<Vec<Pod>> {
        let list_params = ListParams::default().labels("app.kubernetes.io/name=tikv-worker");
        let pods = self.pods.list(&list_params).await?;
        Ok(pods.items)
    }

    async fn get_pod_cpu_usage(&self, pod: &Pod) -> Option<CpuUsage> {
        let metrics_url = metrics_url(pod, self.port)?;
        let metrics_string = if self.in_cluster {
            let uri = Uri::from_str(metrics_url.as_str()).unwrap();
            let resp = self.http_client.get(uri).await.ok()?;
            let body = hyper::body::to_bytes(resp.into_body()).await.ok()?;
            String::from_utf8(body.to_vec()).ok()?
        } else {
            let ap = AttachParams::default();
            let proc = self
                .pods
                .exec(&pod.name_any(), vec!["curl", metrics_url.as_str()], &ap)
                .await
                .ok()?;
            get_proc_output(proc).await
        };
        let proc_metrics = metrics_string.split('\n').collect::<Vec<_>>();
        let mut cpu_usage = CpuUsage::default();
        for proc_metric in proc_metrics {
            if proc_metric.starts_with("process_cpu_seconds_total") {
                cpu_usage.cpu_seconds = parse_second_field_f64(proc_metric);
            } else if proc_metric.starts_with("tikv_worker_cpu_cores_quota") {
                cpu_usage.cpu_quota = parse_second_field_f64(proc_metric);
            }
        }
        if cpu_usage.cpu_quota == 0.0 {
            // in case CPU quota metrics is not supported.
            cpu_usage.cpu_quota = 2.0;
        }
        Some(cpu_usage)
    }
}

#[async_trait]
pub(crate) trait WorkerDeployApi: Send + Sync {
    async fn get_replica(&self) -> kube::Result<usize>;
    async fn update_replica(&self, replicas: usize) -> kube::Result<()>;
}

struct WorkerDeploy {
    deploy: Api<Deployment>,
}

impl WorkerDeploy {
    fn new(deploy: Api<Deployment>) -> Self {
        Self { deploy }
    }
}

#[async_trait]
impl WorkerDeployApi for WorkerDeploy {
    async fn get_replica(&self) -> kube::Result<usize> {
        let worker = self.deploy.get("tikv-worker").await?;
        Ok(worker.spec.as_ref().unwrap().replicas.unwrap() as usize)
    }

    async fn update_replica(&self, replicas: usize) -> kube::Result<()> {
        let patch = Patch::Merge(serde_json::json!({
            "spec": {
                "replicas": replicas
            }
        }));
        self.deploy
            .patch("tikv-worker", &PatchParams::default(), &patch)
            .await?;
        Ok(())
    }
}

#[derive(Debug, Default, Clone)]
pub(crate) struct CpuUsage {
    cpu_seconds: f64,
    cpu_quota: f64,
}

fn parse_second_field_f64(line: &str) -> f64 {
    let fields: Vec<&str> = line.split_whitespace().collect();
    if fields.len() == 2 {
        return fields[1].parse::<f64>().unwrap_or(0.0);
    }
    0.0
}

fn metrics_url(pod: &Pod, port: u16) -> Option<String> {
    let status = pod.status.as_ref()?;
    let ip = status.pod_ip.as_ref()?;
    let namespace = pod.meta().namespace.as_ref()?;
    Some(format!(
        "http://{}.{}.pod.cluster.local:{}/metrics",
        ip.replace('.', "-"),
        namespace,
        port
    ))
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
