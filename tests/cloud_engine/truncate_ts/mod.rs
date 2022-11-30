// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashMap, str::FromStr, sync::mpsc::SyncSender, time::Duration};

use futures::executor::block_on;
use hyper::{Body, Request, Uri};
use kvengine::{EngineStats, ShardTruncateTsStats};
use kvproto::metapb::Store;
use pd_client::PdClient;
use test_cloud_server::{client::ClusterClient, ServerCluster};
use tikv_util::{info, time::Instant};
use tokio::runtime::Runtime;
use txn_types::TimeStamp;

use crate::alloc_node_id;

#[test]
fn test_truncate_ts() {
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, _| {});
    let mut client = cluster.new_client();

    let test_number = 10;
    let batch_cnt = 1000;
    let start = 0;
    let mut batch_start = start;
    for _ in 0..test_number {
        let batch_end = batch_start + batch_cnt;
        client.put_kv(batch_start..batch_end, i_to_key, i_to_val);

        let saved_tso = must_get_tso(&client);
        info!("get tso for pitr {}", saved_tso);

        let put_time = Instant::now();
        // verification is done in put_kv, no need verify again.
        client.put_kv(batch_start..batch_end, i_to_key, i_to_new_val);

        // truncate ts with saved_tso.
        execute_truncate_ts(&client, saved_tso.into_inner());

        // All data newer than truncate ts should be truncated.
        for idx in start..batch_end {
            client.verify_key_value(&i_to_key(idx), &i_to_val(idx), put_time);
        }
        batch_start += batch_cnt;
    }

    cluster.stop();
}

fn must_get_tso(client: &ClusterClient) -> TimeStamp {
    block_on(client.pd_client.get_tso()).unwrap()
}

fn execute_truncate_ts(client: &ClusterClient, ts: u64) {
    let cluster_id = client.pd_client.get_cluster_id().unwrap();

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()
        .unwrap();
    let stores = client.pd_client.get_all_stores(true).unwrap();
    let mut remain_stores = HashMap::new();
    for store in stores {
        remain_stores.insert(store.id, store);
    }
    let shard_cnt =
        request_truncate_ts_on_all_stores(cluster_id, &remain_stores, ts, &runtime).unwrap();
    info!("{} shards begin truncate ts to {}", shard_cnt, ts);

    let start = Instant::now();
    // wait 200 * 50ms at maximum
    wait_truncate_ts_finish(
        &mut remain_stores,
        ts,
        &runtime,
        Duration::from_millis(50),
        200,
    )
    .unwrap();
    info!(
        "Truncate ts takes {:?} ",
        Instant::now().duration_since(start)
    );

    if !remain_stores.is_empty() {
        panic!("Some stores failed to truncate ts, {:?}", remain_stores);
    }
}

// send truncate ts request and return the count of shard which execute truncate ts.
fn request_truncate_ts_on_all_stores(
    cluster_id: u64,
    stores: &HashMap<u64, Store>,
    truncate_ts: u64,
    runtime: &Runtime,
) -> Result<usize, String> {
    let mut shard_cnt = 0;
    let store_cnt = stores.len();
    let (tx, rx) = std::sync::mpsc::sync_channel(store_cnt);
    for (_, store) in stores {
        runtime.spawn(request_truncate_ts_store(
            cluster_id,
            store.clone(),
            truncate_ts,
            tx.clone(),
        ));
    }
    let mut errs = vec![];
    for _ in 0..store_cnt {
        match rx.recv().unwrap() {
            Ok((_, resp)) => {
                shard_cnt += resp.len();
            }
            Err(err) => {
                errs.push(err);
            }
        }
    }
    if errs.len() > 0 {
        return Err(errs.join(";"));
    }
    Ok(shard_cnt)
}

async fn request_truncate_ts_store(
    cluster_id: u64,
    store: Store,
    truncate_ts: u64,
    tx: SyncSender<Result<(u64, Vec<ShardTruncateTsStats>), String>>,
) {
    let uri = Uri::from_str(&format!("http://{}/truncate-ts", &store.status_address)).unwrap();
    let store_id = store.get_id();
    let mut body_map = HashMap::new();
    body_map.insert("cluster_id".to_string(), cluster_id.to_string());
    body_map.insert("truncate_ts".to_string(), truncate_ts.to_string());
    let json_string = serde_json::to_string(&body_map).unwrap();
    let req = Request::post(uri).body(Body::from(json_string)).unwrap();
    let client = hyper::Client::new();
    let resp = client.request(req).await.unwrap();
    if !resp.status().is_success() {
        tx.send(Err(format!("Request to store {:?} failed", store_id)))
            .unwrap();
    }
    let body = hyper::body::to_bytes(resp.into_body()).await.unwrap();
    let resp: Vec<ShardTruncateTsStats> = serde_json::from_slice(&body.to_vec()).unwrap();
    tx.send(Ok((store_id, resp))).unwrap();
}

// query max ts on all stores and remove the finished store in stores.
fn wait_truncate_ts_finish(
    stores: &mut HashMap<u64, Store>,
    truncate_ts: u64,
    runtime: &Runtime,
    interval: Duration,
    max_retry_cnt: u64,
) -> Result<(), String> {
    for _ in 0..max_retry_cnt {
        // wait a while for truncate finish.
        std::thread::sleep(interval);

        let cnt = stores.len();
        let (tx, rx) = std::sync::mpsc::sync_channel(cnt);
        for (_, store) in stores.clone() {
            runtime.spawn(query_max_ts_store(store, tx.clone()));
        }
        let mut errs = vec![];
        for _ in 0..cnt {
            match rx.recv().unwrap() {
                Ok((store_id, max_ts)) => {
                    if max_ts <= truncate_ts {
                        stores.remove(&store_id);
                    }
                }
                Err(err) => {
                    errs.push(err);
                }
            }
        }
        if !errs.is_empty() {
            return Err(errs.join(";"));
        }
        if stores.is_empty() {
            return Ok(());
        }
    }
    Ok(())
}

async fn query_max_ts_store(store: Store, tx: SyncSender<Result<(u64, u64), String>>) {
    let uri = Uri::from_str(&format!("http://{}/kvengine", &store.status_address)).unwrap();
    let store_id = store.get_id();
    let client = hyper::Client::new();
    match client.get(uri).await {
        Ok(resp) => {
            let body = hyper::body::to_bytes(resp.into_body()).await.unwrap();
            let engine_stats: EngineStats = serde_json::from_slice(&body.to_vec()).unwrap();
            tx.send(Ok((store_id, engine_stats.max_ts))).unwrap()
        }
        Err(e) => tx
            .send(Err(format!("Store {:?} failed, {:?}", store_id, e)))
            .unwrap(),
    }
}

fn i_to_key(i: usize) -> Vec<u8> {
    format!("key_{:03}", i).into_bytes()
}

fn i_to_val(i: usize) -> Vec<u8> {
    format!("val_{:03}", i).into_bytes()
}

fn i_to_new_val(i: usize) -> Vec<u8> {
    format!("val_n_{:03}", i).into_bytes()
}
