// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use async_trait::async_trait;
use k8s_openapi::api::{
    apps::v1::StatefulSet,
    core::v1::{PersistentVolumeClaim, Service},
};
use kube::Api;
use pd_client::PdClient;
use resolved_ts::Resolver;
use tikv_util::warn;

use crate::{ChangefeedRequest, Error, Result, TaskService, TaskStates};

pub(crate) const K8S_LABEL_NAME: &str = "app.kubernetes.io/name";
pub(crate) const K8S_LABEL_SERVICE: &str = "app.kubernetes.io/service";
pub(crate) const K8S_LABEL_COMPONENT: &str = "app.kubernetes.io/component";
pub(crate) const K8S_NAMESPACE_PATH: &str =
    "/var/run/secrets/kubernetes.io/serviceaccount/namespace";

pub(crate) struct TaskKubeService {
    keyspace_id: u32,
    namespace: String,
    kube_api: Option<KubeApi>,
}

impl TaskKubeService {
    pub(crate) fn new(keyspace_id: u32, namespace: String) -> Self {
        Self {
            keyspace_id,
            namespace,
            kube_api: None,
        }
    }
}

#[async_trait]
impl TaskService for TaskKubeService {
    async fn start(&mut self) -> Result<()> {
        todo!()
    }

    async fn destroy(&mut self) -> Result<()> {
        todo!()
    }

    fn get_states(&self) -> &TaskStates {
        todo!()
    }

    fn get_states_mut(&mut self) -> &mut TaskStates {
        todo!()
    }

    fn get_pd_client(&self) -> Arc<dyn PdClient> {
        todo!()
    }

    fn get_resolver(&mut self) -> &mut Resolver {
        todo!()
    }
}

pub(crate) struct KubeApi {
    sts_api: Api<StatefulSet>,
    svc_api: Api<Service>,
    pvc_api: Api<PersistentVolumeClaim>,
}

impl KubeApi {
    pub(crate) async fn new(namespace: &str) -> Self {
        let client = kube::Client::try_default().await.unwrap();
        let sts_api = Api::namespaced(client.clone(), namespace);
        let svc_api = Api::namespaced(client.clone(), namespace);
        let pvc_api = Api::namespaced(client.clone(), namespace);
        Self {
            sts_api,
            svc_api,
            pvc_api,
        }
    }
}

pub(crate) fn is_in_k8s() -> bool {
    std::fs::metadata(K8S_NAMESPACE_PATH).is_ok()
}

fn new_cdc_server_sts_name(keyspace_id: u32) -> String {
    format!("cdc-server-{}", keyspace_id)
}

fn new_cdc_server_svc_name(keyspace_id: u32) -> String {
    format!("{}-service", new_cdc_server_sts_name(keyspace_id))
}

fn new_cdc_server_pod_name(keyspace_id: u32) -> String {
    format!("{}-0", new_cdc_server_sts_name(keyspace_id))
}

fn new_cdc_pd_sts_name(keyspace_id: u32) -> String {
    format!("cdc-pd-{}", keyspace_id)
}

fn new_cdc_pd_svc_name(keyspace_id: u32) -> String {
    format!("{}-service", new_cdc_pd_sts_name(keyspace_id))
}

fn new_cdc_pd_pod_name(keyspace_id: u32) -> String {
    format!("{}-0", new_cdc_pd_sts_name(keyspace_id))
}
