// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
use std::{error::Error, result::Result, str::FromStr, sync::Arc};

use bstr::ByteSlice;
use bytes::Bytes;
use etcd_client::ConnectOptions;
use grpcio::EnvBuilder;
use http::{Request, Uri};
use hyper::Body;
use kvproto::metapb::Store;
use pd_client::{PdClient, RpcClient};
use security::{SecurityConfig, SecurityManager};

pub(crate) fn create_pd_client(
    security_conf: &SecurityConfig,
    pd_conf: &pd_client::Config,
) -> RpcClient {
    let security_mgr = Arc::new(
        SecurityManager::new(security_conf)
            .unwrap_or_else(|e| panic!("failed to create security manager: {:?}", e)),
    );
    let env = Arc::new(EnvBuilder::new().cq_count(1).build());
    RpcClient::new(pd_conf, Some(env), security_mgr)
        .unwrap_or_else(|e| panic!("failed to create rpc client: {:?}", e))
}

pub(crate) fn get_all_stores_except_tiflash(
    pd_client: &dyn PdClient,
) -> Result<Vec<Store>, pd_client::Error> {
    Ok(pd_client
        .get_all_stores(true)?
        .into_iter()
        .filter(|s| {
            !s.get_labels().iter().any(|l| {
                // including "tiflash" & "tiflash_compute"
                l.key.to_lowercase() == "engine" && l.value.to_lowercase().starts_with("tiflash")
            })
        })
        .collect())
}

pub(crate) async fn send_request_to_store(
    req: Request<Body>,
    store: &Store,
) -> Result<Bytes, String> {
    let client = hyper::Client::new();
    let resp = client.request(req).await;
    if resp.is_err() {
        return Err(format!("{:?} {:?}", store, resp.unwrap_err()));
    }
    let resp = resp.unwrap();
    if !resp.status().is_success() {
        let status = resp.status();
        let body = hyper::body::to_bytes(resp.into_body()).await.unwrap();
        return Err(format!("{:?} {:?}: {:?}", store, status, body));
    }
    match hyper::body::to_bytes(resp.into_body()).await {
        Ok(body) => Ok(body),
        Err(e) => Err(format!("{:?} {:?}", store, e)),
    }
}

pub(crate) fn generate_etcd_connect_opt(
    security: &SecurityConfig,
) -> Result<ConnectOptions, Box<dyn Error>> {
    let option = ConnectOptions::new();
    if !security.ca_path.is_empty() {
        // TODO: add tls support, the etcd-client tls has issue
        // See: https://github.com/etcdv3/etcd-client/issues/49
    }
    Ok(option)
}

pub(crate) async fn send_request_to_pd_restful(
    query: String,
    post_data: Option<Vec<u8>>,
    pd: &pd_client::Config,
    _security: &SecurityConfig, // TODO: support https
) -> Result<Bytes, String> {
    let client = hyper::Client::new();
    let mut err_msg = String::new();
    for endpoint in &pd.endpoints {
        let uri = if !endpoint.starts_with("http") {
            format!("http://{endpoint}{query}")
        } else {
            format!("{endpoint}/{query}")
        };
        let uri = Uri::from_str(&uri).unwrap();
        let resp = match post_data {
            Some(ref post_data) => {
                let req = Request::post(uri)
                    .body(Body::from(post_data.to_vec()))
                    .unwrap();
                client.request(req).await
            }
            None => client.get(uri).await,
        };
        match resp {
            Err(e) => err_msg = e.to_string(),
            Ok(resp) => {
                let status = resp.status();
                let body = hyper::body::to_bytes(resp.into_body()).await.unwrap();
                if status.is_success() {
                    return Ok(body);
                } else {
                    err_msg = format!("{endpoint}: {} {}", status, body.to_str_lossy());
                }
            }
        }
    }
    return Err(err_msg);
}

pub(crate) fn get_keyspace_range(keyspace_id: u32) -> (Vec<u8>, Vec<u8>) {
    let mut start_key = keyspace_id.to_be_bytes();
    start_key[0] = b'x';

    let mut end_key = (keyspace_id + 1).to_be_bytes();
    end_key[0] = b'x';

    (start_key.to_vec(), end_key.to_vec())
}

#[derive(Default, Serialize, Deserialize, Debug)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct KeyspaceMeta {
    pub id: u32,
    pub name: String,
    pub state: String,
    pub created_at: u64,
    pub state_changed_at: u64,
}
