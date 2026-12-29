// Copyright 2024 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use http::{StatusCode, Uri};
use hyper::{Body, body::HttpBody, client::HttpConnector};
use kvengine::{
    dfs,
    dfs::{Dfs, FileType, Options},
};
use kvproto::metapb::{PeerRole, Region, Store};
use pd_client::PdClient;
use rand::seq::SliceRandom;
use serde::{Deserialize, Serialize};
use tikv_util::{HandyRwLock, debug, error, sys::thread::ThreadBuildWrapper, time::Instant, warn};
use tokio::runtime::Runtime;

/// File metadata returned by meta query API.
///
/// Unlike S3 which returns file size in the Content-Length header with empty
/// body, we return metadata as JSON in the response body. This is because the
/// hyper HTTP framework automatically sets Content-Length based on actual body
/// size, making it impossible to set Content-Length to the file size while
/// keeping the body empty. Using JSON body provides better extensibility for
/// future metadata fields.
#[derive(Serialize, Deserialize, Debug)]
pub struct BuiltinDfsFileMeta {
    pub size: u64,
}
const PD_CLIENT_INTERVAL: Duration = Duration::from_secs(2);
const PD_CLIENT_TIMEOUT: Duration = Duration::from_secs(30);
const READ_FILE_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const READ_FILE_BODY_IDLE_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy)]
enum RegionStoreMode {
    Read,
    Write,
}

impl RegionStoreMode {
    fn should_exclude_learner(self) -> bool {
        matches!(self, Self::Write)
    }

    fn should_retry(self) -> bool {
        matches!(self, Self::Write)
    }
}

pub struct BuiltinDfs {
    pd: Arc<dyn PdClient>,
    runtime: Runtime,
    http_client: Arc<hyper::Client<HttpConnector>>,
    store_cache: RwLock<HashMap<u64, Store>>,
    region_cache: RwLock<HashMap<u64, Region>>,
    // update_all_stores_single_flight ensure update_all_stores is not executed concurrently.
    update_all_stores_single_flight: tokio::sync::Mutex<dfs::Result<()>>,
}

fn collect_region_stores(region: &Region, mode: RegionStoreMode) -> Vec<u64> {
    if mode.should_exclude_learner() {
        region
            .get_peers()
            .iter()
            .filter(|p| p.role != PeerRole::Learner)
            .map(|p| p.store_id)
            .collect()
    } else {
        region.get_peers().iter().map(|p| p.store_id).collect()
    }
}

async fn get_with_timeout(
    http_client: &hyper::Client<HttpConnector>,
    uri: Uri,
    timeout: Duration,
) -> dfs::Result<hyper::Response<Body>> {
    tokio::time::timeout(timeout, http_client.get(uri))
        .await
        .map_err(|_| {
            dfs::Error::Other(format!(
                "DFS file read request timed out after {:?}",
                timeout
            ))
        })?
        .map_err(Into::into)
}

async fn next_body_chunk(body: &mut Body, timeout: Duration) -> dfs::Result<Option<Bytes>> {
    match tokio::time::timeout(timeout, body.data())
        .await
        .map_err(|_| dfs::Error::Other(format!("DFS file read body stalled for {:?}", timeout)))?
    {
        Some(Ok(chunk)) => Ok(Some(chunk)),
        Some(Err(err)) => Err(err.into()),
        None => Ok(None),
    }
}

async fn read_body_with_timeout(mut body: Body, timeout: Duration) -> dfs::Result<Bytes> {
    let Some(first) = next_body_chunk(&mut body, timeout).await? else {
        return Ok(Bytes::new());
    };
    let Some(second) = next_body_chunk(&mut body, timeout).await? else {
        return Ok(first);
    };

    let remaining = (body.size_hint().lower() as usize).min(16 * 1024);
    let capacity = first
        .len()
        .saturating_add(second.len())
        .saturating_add(remaining);
    let mut data = Vec::with_capacity(capacity);
    data.extend_from_slice(&first);
    data.extend_from_slice(&second);
    while let Some(chunk) = next_body_chunk(&mut body, timeout).await? {
        data.extend_from_slice(&chunk);
    }
    Ok(data.into())
}

impl BuiltinDfs {
    pub fn new(pd: Arc<dyn PdClient>) -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .thread_name("builtin-dfs")
            .enable_all()
            .worker_threads(2)
            .with_sys_hooks()// TODO: add IO type
            .build()
            .unwrap();
        Self {
            pd,
            runtime,
            http_client: Arc::new(hyper::Client::new()),
            store_cache: RwLock::new(HashMap::new()),
            region_cache: RwLock::new(HashMap::new()),
            update_all_stores_single_flight: tokio::sync::Mutex::new(Ok(())),
        }
    }

    async fn get_store_addr(&self, store_id: u64) -> dfs::Result<String> {
        {
            let guard = self.store_cache.rl();
            if let Some(store) = guard.get(&store_id) {
                // TODO: handle store address refresh.
                return Ok(store.get_status_address().to_string());
            }
        }

        let start_time = Instant::now_coarse();
        let mut retry_count = 0;
        loop {
            match self.pd.get_store_async(store_id).await {
                Err(err) => {
                    debug!(
                        "pd client get store {} failed {} retry {}",
                        store_id, err, retry_count
                    );
                }
                Ok(store) => {
                    let status_address = store.get_status_address().to_string();
                    {
                        let mut guard = self.store_cache.wl();
                        guard.insert(store_id, store);
                    }
                    return Ok(status_address);
                }
            }

            if start_time.saturating_elapsed() > PD_CLIENT_TIMEOUT {
                break;
            }

            retry_count += 1;
            tokio::time::sleep(PD_CLIENT_INTERVAL).await;
        }

        error!(
            "pd client get store {} timed out, retry {}",
            store_id, retry_count
        );
        Err(dfs::Error::Other("get store timed out".to_string()))
    }

    async fn update_all_stores(&self) -> dfs::Result<()> {
        let Ok(mut guard) = self.update_all_stores_single_flight.try_lock() else {
            // If try_lock fails, another thread is already running update_all_stores.
            // Reuse its result directly.
            return self.update_all_stores_single_flight.lock().await.clone();
        };

        let start_time = Instant::now_coarse();
        let mut retry_count = 0;
        loop {
            // retrieves information of all kv stores from PD,
            // excluding Tombstone stores and TiFlash.
            match pd_client::util::get_all_stores_except_tiflash_async(self.pd.as_ref(), true).await
            {
                Err(err) => {
                    debug!(
                        "pd client get all stores failed {} retry {}",
                        err, retry_count
                    );
                }
                Ok(stores) => {
                    {
                        let mut store_cache = self.store_cache.wl();
                        for store in stores {
                            store_cache.insert(store.id, store);
                        }
                    }
                    *guard = Ok(());
                    return Ok(());
                }
            }

            if start_time.saturating_elapsed() > PD_CLIENT_TIMEOUT {
                break;
            }

            retry_count += 1;
            tokio::time::sleep(PD_CLIENT_INTERVAL).await;
        }

        error!("pd client get all stores timed out, retry {}", retry_count);
        *guard = Err(dfs::Error::Other("get all stores timed out".to_string()));
        guard.clone()
    }

    async fn get_all_stores(&self, force_update: bool) -> dfs::Result<Vec<u64>> {
        if force_update || self.store_cache.rl().is_empty() {
            self.update_all_stores().await?;
        }
        let store_ids: Vec<u64> = self.store_cache.rl().keys().cloned().collect();
        Ok(store_ids)
    }

    async fn get_read_region_stores(&self, opts: &Options) -> dfs::Result<Vec<u64>> {
        self.get_region_stores(opts, RegionStoreMode::Read).await
    }

    async fn get_write_region_stores(&self, opts: &Options) -> dfs::Result<Vec<u64>> {
        self.get_region_stores(opts, RegionStoreMode::Write).await
    }

    async fn get_region_stores(
        &self,
        opts: &Options,
        mode: RegionStoreMode,
    ) -> dfs::Result<Vec<u64>> {
        let region_id = opts.shard_id;

        if region_id == 0 {
            // opts.end_off.is_some(): IA segments.
            // EncryptionDict files are per-keyspace metadata files and are not
            // tied to a specific region, so they also legitimately use a zero
            // shard id here.
            debug_assert!(
                opts.file_type == FileType::TxnChunk
                    || opts.file_type == FileType::Schema
                    || opts.file_type == FileType::EncryptionDict
                    || opts.end_off.is_some(),
                "shard_id is missing: {:?}",
                opts
            );
            let mut store_ids = self.get_all_stores(false).await?;
            store_ids.sort();
            store_ids.truncate(3);
            return Ok(store_ids);
        }

        {
            let guard = self.region_cache.rl();
            if let Some(region) = guard.get(&region_id) {
                let region_ver = region.get_region_epoch().get_version();
                if region_ver >= opts.shard_ver {
                    return Ok(collect_region_stores(region, mode));
                }
            }
        }

        // update region cache
        let start_time = Instant::now_coarse();
        let mut retry_count = 0;
        loop {
            match self.pd.get_region_by_id(region_id).await {
                Err(err) => {
                    debug!(
                        "pd client get region {} failed {}, retry {}",
                        region_id, err, retry_count
                    );
                }
                Ok(None) => {
                    return Err(dfs::Error::Other(format!("region {} not found", region_id)));
                }
                Ok(Some(region)) => {
                    let result = collect_region_stores(&region, mode);
                    self.region_cache.wl().insert(region_id, region);
                    return Ok(result);
                }
            }

            if !mode.should_retry() || start_time.saturating_elapsed() > PD_CLIENT_TIMEOUT {
                break;
            }

            retry_count += 1;
            tokio::time::sleep(PD_CLIENT_INTERVAL).await;
        }

        error!(
            "pd client update region {} timed out, retry {}",
            region_id, retry_count
        );
        Err(dfs::Error::Other("get region timed out".to_string()))
    }

    async fn read_file_from_store(
        &self,
        file_id: u64,
        opts: Options,
        store_id: u64,
    ) -> dfs::Result<Bytes> {
        let store_addr = self.get_store_addr(store_id).await?;
        let end_off = opts
            .end_off
            .map(|end| format!("&end_off={}", end))
            .unwrap_or_default();
        let uri = Uri::try_from(format!(
            "http://{}/dfs/{}?file_type={}&start_off={}{}",
            store_addr, file_id, opts.file_type, opts.start_off, end_off
        ))
        .unwrap();
        let resp = get_with_timeout(&self.http_client, uri, READ_FILE_REQUEST_TIMEOUT).await?;
        if !resp.status().is_success() {
            return Err(dfs::Error::Other(format!(
                "read file failed: {}",
                resp.status()
            )));
        }
        let data = read_body_with_timeout(resp.into_body(), READ_FILE_BODY_IDLE_TIMEOUT).await?;
        Ok(data)
    }

    async fn read_file_inner(&self, file_id: u64, opts: Options) -> dfs::Result<Bytes> {
        let mut errs = vec![];
        // First try to read the file from the store where the peer is located
        match self.get_read_region_stores(&opts).await {
            Ok(mut stores) => {
                stores.shuffle(&mut rand::thread_rng());
                for &store_id in &stores {
                    match self.read_file_from_store(file_id, opts, store_id).await {
                        Ok(data) => return Ok(data),
                        Err(err) => errs.push(format!("read file failed: {}", err)),
                    }
                }
                warn!(
                    "builtin_dfs get file from region {} stores failed, read from all stores",
                    opts.shard_id
                );
            }
            Err(_) => {
                warn!(
                    "builtin_dfs get region {} failed, read from all stores",
                    opts.shard_id
                );
            }
        }

        // Concurrently query all stores for the existence of the file,
        // and then read the file from the stores where the file exists in sequence.
        // Since it is possible that the store has not been recorded yet,
        // it is necessary to force update the stores' information.
        let stores = self.get_all_stores(true).await?;
        let (tx, mut rx) = tokio::sync::mpsc::channel(stores.len());
        for &store_id in &stores {
            let store_addr = self.get_store_addr(store_id).await?;
            let uri = Uri::try_from(format!(
                "http://{}/dfs/{}?file_type={}&check_exists_only=true",
                store_addr, file_id, opts.file_type
            ))
            .unwrap();
            let http_client = self.http_client.clone();
            let tx = tx.clone();
            let resp_store_id = store_id;
            self.get_runtime().spawn(async move {
                let res = get_with_timeout(&http_client, uri, READ_FILE_REQUEST_TIMEOUT).await;
                let _ = tx.send((resp_store_id, res)).await;
            });
        }
        for _ in 0..stores.len() {
            let (store_id, res) = rx.recv().await.unwrap();
            match res {
                Ok(resp) => {
                    if !resp.status().is_success() {
                        errs.push(format!("read file failed: {}", resp.status()));
                    } else {
                        match self.read_file_from_store(file_id, opts, store_id).await {
                            Ok(data) => return Ok(data),
                            Err(err) => errs.push(format!("read file failed: {}", err)),
                        }
                    }
                }
                Err(err) => errs.push(format!("read file failed: {}", err)),
            }
        }
        Err(dfs::Error::Other(errs.join(", ")))
    }

    async fn create_file_inner(&self, file_id: u64, data: Bytes, opts: Options) -> dfs::Result<()> {
        let stores = match self.get_write_region_stores(&opts).await {
            Ok(stores) => stores,
            Err(_) => {
                warn!(
                    "builtin_dfs get region {} failed, write to the first 3 stores",
                    opts.shard_id
                );
                let mut store_ids = self.get_all_stores(false).await?;
                store_ids.sort();
                store_ids.truncate(3);
                store_ids
            }
        };
        let (tx, mut rx) = tokio::sync::mpsc::channel(stores.len());
        for &store_id in &stores {
            let store_addr = self.get_store_addr(store_id).await?;
            let url = format!(
                "http://{}/dfs/{}?file_type={}",
                store_addr, file_id, opts.file_type
            );
            let req = hyper::Request::builder()
                .method("POST")
                .uri(url)
                .body(data.clone().into())
                .unwrap();
            let http_client = self.http_client.clone();
            let tx = tx.clone();
            self.get_runtime().spawn(async move {
                let res = http_client.request(req).await;
                let _ = tx.send(res).await;
            });
        }
        let mut errors = vec![];
        let mut remaining_success_cnt = stores.len() / 2 + 1;
        for _ in 0..stores.len() {
            let resp = match rx.recv().await.unwrap() {
                Ok(resp) => resp,
                Err(err) => {
                    errors.push(dfs::Error::Other(format!("create file failed: {}", err)));
                    continue;
                }
            };
            let status = resp.status();
            if !status.is_success() {
                let err_msg = hyper::body::to_bytes(resp.into_body())
                    .await
                    .map(|b| String::from_utf8_lossy(&b).to_string())?;
                errors.push(dfs::Error::Other(format!(
                    "create file failed: {}:{}",
                    status, err_msg,
                )));
            } else {
                remaining_success_cnt -= 1;
                if remaining_success_cnt == 0 {
                    break;
                }
            }
        }
        if remaining_success_cnt > 0 {
            return Err(errors.pop().unwrap_or_else(|| {
                dfs::Error::Other("no writable stores for DFS file".to_owned())
            }));
        }
        Ok(())
    }
}

impl BuiltinDfs {
    /// Query file metadata from the status server.
    async fn query_meta(&self, file_id: u64, opts: &Options) -> dfs::Result<BuiltinDfsFileMeta> {
        let mut stores = match self.get_read_region_stores(opts).await {
            Ok(stores) => stores,
            Err(_) => self.get_all_stores(true).await?,
        };
        stores.shuffle(&mut rand::thread_rng());
        let mut errors = Vec::new();

        for store_id in stores {
            let store_addr = self.get_store_addr(store_id).await?;
            let uri = Uri::try_from(format!(
                "http://{}/dfs/{}?file_type={}&meta=true",
                store_addr, file_id, opts.file_type
            ))
            .unwrap();

            match self.http_client.get(uri).await {
                Ok(resp) => {
                    let status = resp.status();
                    if status.is_success() {
                        let body = hyper::body::to_bytes(resp.into_body()).await?;
                        let meta =
                            serde_json::from_slice::<BuiltinDfsFileMeta>(&body).map_err(|e| {
                                dfs::Error::Other(format!("failed to parse meta response: {e}"))
                            })?;
                        return Ok(meta);
                    }
                    if status == StatusCode::NOT_FOUND {
                        continue;
                    }
                    let err_msg = hyper::body::to_bytes(resp.into_body())
                        .await
                        .map(|b| String::from_utf8_lossy(&b).to_string())
                        .unwrap_or_else(|e| format!("failed to read error message: {e}"));
                    errors.push(dfs::Error::Other(format!(
                        "meta query failed: {}:{}",
                        status, err_msg
                    )));
                }
                Err(e) => errors.push(dfs::Error::Other(format!("meta request failed: {e}"))),
            }
        }

        if errors.is_empty() {
            match opts.file_type {
                FileType::TxnChunk => Err(dfs::Error::TxnChunkNotExists(file_id)),
                _ => Err(dfs::Error::NotExists(file_id)),
            }
        } else {
            Err(errors.pop().unwrap())
        }
    }
}

#[async_trait]
impl Dfs for BuiltinDfs {
    async fn exists(&self, file_id: u64, opts: Options) -> dfs::Result<bool> {
        let mut stores = match self.get_read_region_stores(&opts).await {
            Ok(stores) => stores,
            Err(_) => self.get_all_stores(true).await?,
        };
        stores.shuffle(&mut rand::thread_rng());
        let mut errors = Vec::new();

        for store_id in stores {
            let store_addr = self.get_store_addr(store_id).await?;
            let uri = Uri::try_from(format!(
                "http://{}/dfs/{}?file_type={}&check_exists_only=true",
                store_addr, file_id, opts.file_type
            ))
            .unwrap();

            match self.http_client.get(uri).await {
                Ok(resp) => {
                    let status = resp.status();
                    if status.is_success() {
                        // File exists on this store.
                        return Ok(true);
                    }
                    if status != StatusCode::NOT_FOUND {
                        let err_msg = hyper::body::to_bytes(resp.into_body())
                            .await
                            .map(|b| String::from_utf8_lossy(&b).to_string())?;
                        errors.push(dfs::Error::Other(format!(
                            "check file existence failed: {}:{}",
                            status, err_msg,
                        )));
                    }
                }
                Err(e) => {
                    errors.push(dfs::Error::Other(format!(
                        "check file existence failed: {}",
                        e
                    )));
                }
            }
        }

        if errors.is_empty() {
            Ok(false)
        } else {
            Err(errors.pop().unwrap())
        }
    }

    async fn size(&self, file_id: u64, opts: Options) -> dfs::Result<u64> {
        Ok(self.query_meta(file_id, &opts).await?.size)
    }

    async fn read_file(&self, file_id: u64, opts: Options) -> dfs::Result<Bytes> {
        self.read_file_inner(file_id, opts).await
    }

    async fn create(&self, file_id: u64, data: Bytes, opts: Options) -> dfs::Result<()> {
        // Builtin DFS writes to the KVEngine local file store, which has no
        // path for Raft-log archive files.
        if matches!(
            opts.file_type,
            FileType::RaftLogSegmentMeta | FileType::RaftLogSegment
        ) {
            return Err(dfs::Error::Other(
                "Raft-log archives are unsupported by Builtin DFS".to_owned(),
            ));
        }
        self.create_file_inner(file_id, data, opts).await
    }

    async fn remove(&self, _file_id: u64, _file_len: Option<u64>, _opts: Options) {
        // Do nothing, file is removed by GC.
    }

    async fn permanently_remove(&self, _file_id: u64, _opts: Options) -> dfs::Result<()> {
        // Do nothing, file is removed by GC.
        Ok(())
    }

    fn get_runtime(&self) -> &Runtime {
        &self.runtime
    }

    fn get_prefix(&self) -> String {
        "builtin_dfs".to_string()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use http::Uri;
    use hyper::{Body, Client};
    use kvproto::metapb::Region;
    use tikv_util::store::{new_learner_peer, new_peer};
    use tokio::net::TcpListener;

    use super::{RegionStoreMode, collect_region_stores, get_with_timeout, read_body_with_timeout};

    #[test]
    fn test_collect_region_stores_can_filter_by_access() {
        let mut region = Region::default();
        region.mut_peers().push(new_peer(11, 101));
        region.mut_peers().push(new_learner_peer(12, 102));
        region.mut_peers().push(new_peer(13, 103));

        assert_eq!(
            collect_region_stores(&region, RegionStoreMode::Read),
            vec![11, 12, 13]
        );
        assert_eq!(
            collect_region_stores(&region, RegionStoreMode::Write),
            vec![11, 13]
        );
    }

    #[tokio::test]
    async fn test_get_with_timeout_when_response_headers_stall() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (_socket, _) = listener.accept().await.unwrap();
            std::future::pending::<()>().await;
        });

        let client = Client::new();
        let uri = Uri::try_from(format!("http://{}/dfs/1", addr)).unwrap();
        let err = get_with_timeout(&client, uri, Duration::from_millis(50))
            .await
            .unwrap_err();

        assert!(err.to_string().contains("request timed out"));
        server.abort();
    }

    #[tokio::test]
    async fn test_read_body_with_timeout_when_body_stalls() {
        let (sender, body) = Body::channel();

        let err = read_body_with_timeout(body, Duration::from_millis(50))
            .await
            .unwrap_err();

        assert!(err.to_string().contains("body stalled"));
        drop(sender);
    }
}
