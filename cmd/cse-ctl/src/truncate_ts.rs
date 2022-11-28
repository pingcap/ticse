// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashMap, path::PathBuf, str::FromStr, sync::mpsc::SyncSender, time::Duration};

use bytes::Bytes;
use clap::Args;
use http::{Request, Uri};
use hyper::Body;
use kvengine::EngineStats;
use kvproto::metapb::Store;
use pd_client::PdClient;
use security::SecurityConfig;
use slog_global::{error, info};

use crate::common::{create_pd_client, send_request_to_store};

const MAX_TRUNCATE_TS_RETRY_CNT: usize = 3;
const TRUNCATE_TS_RETRY_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Args)]
pub struct TruncateTsArgs {
    /// The path of the config file.
    #[clap(long)]
    pub config: PathBuf,
    /// The truncate ts
    #[clap(long)]
    pub truncate_ts: u64,
}

pub(crate) fn execute_truncate_ts(args: TruncateTsArgs) {
    let result = std::fs::read(args.config);
    if result.is_err() {
        error!("failed to read config file {:?}", result.unwrap_err());
        return;
    }
    let data = result.unwrap();
    let config: TruncateTsConfig = toml::from_slice(&data).unwrap();
    let pd_client = create_pd_client(&config.security, &config.pd);
    let stores = pd_client.get_all_stores(true).unwrap();
    let truncate_ts = args.truncate_ts;
    let cluster_id = pd_client.get_cluster_id().unwrap();
    info!(
        "Cluster truncate ts cluster_id:{}, backup_ts:{}.",
        cluster_id, truncate_ts,
    );

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()
        .unwrap();
    let num_stores = stores.len();
    let mut remain_stores = HashMap::new();
    for store in stores {
        remain_stores.insert(store.id, store);
    }
    let (tx, rx) = std::sync::mpsc::sync_channel(num_stores);
    for _ in 0..MAX_TRUNCATE_TS_RETRY_CNT {
        let remain_cnt = remain_stores.len();
        for (_, store) in &remain_stores {
            runtime.spawn(request_truncate_ts_store(
                cluster_id,
                store.clone(),
                truncate_ts,
                tx.clone(),
            ));
        }
        let mut errs = vec![];
        for _ in 0..remain_cnt {
            match rx.recv().unwrap() {
                Ok((store_id, resp)) => {
                    info!("Request store {:?} to truncate ts succeed, {:?}", store_id, resp)
                }
                Err(err) => {
                    errs.push(err);
                }
            }
        }
        if errs.len() > 0 {
            error!("Request to truncate ts failed {:?}", errs);
            return;
        } else {
            info!("Send requests to all stores to truncate ts {:?} succeed", truncate_ts);
        }

        std::thread::sleep(TRUNCATE_TS_RETRY_INTERVAL);

        let (tx, rx) = std::sync::mpsc::sync_channel(num_stores);
        for (_, store) in &remain_stores {
            runtime.spawn(query_max_ts_store(
                cluster_id,
                store.clone(),
                tx.clone(),
            ));
        }
        for _ in 0..remain_cnt {
            match rx.recv().unwrap() {
                Ok((store_id, max_ts)) => {
                    if max_ts <= truncate_ts {
                        remain_stores.remove(&store_id);
                        info!("Store {:?} truncate to ts {:?} succeed, cur max ts {:?}", store_id, truncate_ts, max_ts)
                    } else {
                        info!("Store {:?}'s max ts {:?} is still larger than truncate ts {:?}", store_id, max_ts, truncate_ts)
                    }
                }
                Err(err) => {
                    info!("Query store max ts failed, {:?}", err);
                }
            }
        }
        if remain_stores.is_empty() {
            info!("All stores truncate ts to {:?} succeed", truncate_ts);
            return;
        }
    }
    error!("Check truncate ts timeout.");
}

pub(crate) async fn request_truncate_ts_store(
    cluster_id: u64,
    store: Store,
    truncate_ts: u64,
    tx: SyncSender<Result<(u64, Bytes), String>>,
) {
    let uri = Uri::from_str(&format!("http://{}/truncate-ts", &store.status_address)).unwrap();
    let store_id = store.get_id();
    let mut body_map = HashMap::new();
    body_map.insert("cluster_id".to_string(), cluster_id.to_string());
    body_map.insert("truncate_ts".to_string(), truncate_ts.to_string());
    let json_string = serde_json::to_string(&body_map).unwrap();
    let req = Request::post(uri).body(Body::from(json_string)).unwrap();
    match send_request_to_store(req, store).await {
        Ok(resp) => tx.send(Ok((store_id, resp))).unwrap(),
        Err(e) => tx
            .send(Err(format!("Store {:?} failed, {:?}", store_id, e)))
            .unwrap(),
    }
}

pub(crate) async fn query_max_ts_store(
    cluster_id: u64,
    store: Store,
    tx: SyncSender<Result<(u64, u64), String>>,
) {
    let uri = Uri::from_str(&format!("http://{}/kvengine", &store.status_address)).unwrap();
    let store_id = store.get_id();
    let mut body_map = HashMap::new();
    body_map.insert("cluster_id".to_string(), cluster_id.to_string());
    let json_string = serde_json::to_string(&body_map).unwrap();
    let req = Request::get(uri).body(Body::from(json_string)).unwrap();
    match send_request_to_store(req, store).await {
        Ok(resp) => {
            let engine_stats: EngineStats = serde_json::from_slice(&resp.to_vec()).unwrap();
            tx.send(Ok((store_id, engine_stats.max_ts))).unwrap()
        }
        Err(e) => tx
            .send(Err(format!("Store {:?} failed, {:?}", store_id, e)))
            .unwrap(),
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, Default)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct TruncateTsConfig {
    pub pd: pd_client::Config,
    pub security: SecurityConfig,
}
