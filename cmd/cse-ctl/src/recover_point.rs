// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashMap, path::PathBuf, str::FromStr, sync::mpsc::SyncSender};

use clap::Args;
use http::{Request, Uri};
use hyper::Body;
use kvproto::metapb::Store;
use pd_client::PdClient;
use security::SecurityConfig;
use slog_global::{error, info};

use crate::common::{create_pd_client, send_request_to_store};

#[derive(Args)]
pub struct RecoverPointArgs {
    /// The path of the config file.
    #[clap(long)]
    pub config: PathBuf,
    /// The recover point
    #[clap(long)]
    pub recover_ts: u64,
}

pub(crate) fn execute_recover_point(args: RecoverPointArgs) {
    let result = std::fs::read(args.config);
    if result.is_err() {
        error!("failed to read config file {:?}", result.unwrap_err());
        return;
    }
    let data = result.unwrap();
    let config: RecoverPointConfig = toml::from_slice(&data).unwrap();
    let pd_client = create_pd_client(&config.security, &config.pd);
    let stores = pd_client.get_all_stores(true).unwrap();
    let recover_ts = args.recover_ts;
    let cluster_id = pd_client.get_cluster_id().unwrap();
    info!(
        "cluster recover point cluster_id:{}, backup_ts:{}.",
        cluster_id, recover_ts,
    );

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()
        .unwrap();
    let num_stores = stores.len();
    let (tx, rx) = std::sync::mpsc::sync_channel(num_stores);
    for store in stores {
        runtime.spawn(request_recover_point_store(
            cluster_id,
            store,
            recover_ts,
            tx.clone(),
        ));
    }
    let mut errs = vec![];
    for _ in 0..num_stores {
        match rx.recv().unwrap() {
            Ok(store_id) => {
                info!("recover store {:?} in point succeed.", store_id)
            }
            Err(err) => {
                errs.push(err);
            }
        }
    }
    if errs.len() > 0 {
        error!("recover in point errors {:?}", errs);
    }
}

pub(crate) async fn request_recover_point_store(
    cluster_id: u64,
    store: Store,
    recover_ts: u64,
    tx: SyncSender<Result<u64, String>>,
) {
    let uri = Uri::from_str(&format!(
        "http://{}/kvengine/recover-point",
        &store.status_address
    ))
    .unwrap();
    let store_id = store.get_id();
    let mut body_map = HashMap::new();
    body_map.insert("cluster_id".to_string(), cluster_id.to_string());
    body_map.insert("recover_ts".to_string(), recover_ts.to_string());
    let json_string = serde_json::to_string(&body_map).unwrap();
    let req = Request::post(uri).body(Body::from(json_string)).unwrap();
    match send_request_to_store(req, store).await {
        Ok(_) => tx.send(Ok(store_id)).unwrap(),
        Err(e) => tx.send(Err(format!("Store {:?} failed, {:?}", store_id, e))).unwrap(),
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, Default)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct RecoverPointConfig {
    pub pd: pd_client::Config,
    pub security: SecurityConfig,
}
