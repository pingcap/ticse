// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{convert::TryFrom, sync::Arc, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use http::{Error as HttpError, Uri};
use security::HttpClient;
use serde::Deserialize;
use tokio::runtime::Runtime;
use txn_types::TimeStamp;

use crate::dfs::{Dfs, Options};

pub const DFS_REMOTE_CACHE_ADDR_HEADER: &str = "x-dfs-remote-cache-addr";
const READ_REMOTE_CACHE_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Deserialize)]
struct RemoteCacheFileMeta {
    size: u64,
}

pub struct RemoteCachedDfs {
    inner: Arc<dyn Dfs>,
    remote_cache_addr: String,
    remote_cache_ttl: Duration,
    http_client: Arc<HttpClient>,
    scheme: &'static str,
}

impl RemoteCachedDfs {
    pub fn new(
        inner: Arc<dyn Dfs>,
        remote_cache_addr: String,
        http_client: Arc<HttpClient>,
        cache_ttl: Duration,
    ) -> Self {
        let scheme = match http_client.as_ref() {
            HttpClient::Http(_) => "http",
            HttpClient::Https(_) => "https",
        };
        Self {
            inner,
            remote_cache_addr,
            http_client,
            remote_cache_ttl: cache_ttl,
            scheme,
        }
    }

    // We only read the recent files to mitigate compaction/flush caused cache
    // misses. If the file is too old, it means the file is not frequently
    // accessed, we read the file from the inner Dfs directly to void
    // overloading the cache.
    fn cache_expired(&self, file_id: u64) -> bool {
        let now = TimeStamp::physical_now();
        let file_ts = TimeStamp::new(file_id).physical();
        now.saturating_sub(file_ts) > self.remote_cache_ttl.as_millis() as u64
    }

    fn build_remote_cache_read_uri(&self, file_id: u64, opts: Options) -> Result<Uri, HttpError> {
        let end_off = opts
            .end_off
            .map(|end| format!("&end_off={}", end))
            .unwrap_or_default();
        Ok(Uri::try_from(format!(
            "{}://{}/dfs/{}?file_type={}&start_off={}{}",
            self.scheme, self.remote_cache_addr, file_id, opts.file_type, opts.start_off, end_off
        ))?)
    }

    fn build_remote_cache_meta_uri(&self, file_id: u64, opts: Options) -> Result<Uri, HttpError> {
        Ok(Uri::try_from(format!(
            "{}://{}/dfs/{}?file_type={}&meta=true",
            self.scheme, self.remote_cache_addr, file_id, opts.file_type
        ))?)
    }

    async fn try_get_remote_cache_body(
        &self,
        file_id: u64,
        uri: Uri,
        purpose: &str,
    ) -> Option<Bytes> {
        let res = tokio::time::timeout(READ_REMOTE_CACHE_TIMEOUT, self.http_client.get(uri)).await;
        if res.is_err() {
            warn!("read from cache timeout"; "file_id" => file_id, "purpose" => purpose);
            return None;
        }
        let resp_res = res.unwrap();
        if resp_res.is_err() {
            warn!("read cache failed";
                "file_id" => file_id,
                "purpose" => purpose,
                "err" => ?resp_res.err(),
            );
            return None;
        }
        let resp = resp_res.unwrap();
        if !resp.status().is_success() {
            warn!("read cache failed";
                "file_id" => file_id,
                "purpose" => purpose,
                "status" => ?resp.status(),
            );
            return None;
        }
        let res = tokio::time::timeout(
            READ_REMOTE_CACHE_TIMEOUT,
            hyper::body::to_bytes(resp.into_body()),
        )
        .await;
        if res.is_err() {
            warn!("read body from cache timeout"; "file_id" => file_id, "purpose" => purpose);
            return None;
        }
        let body_res = res.unwrap();
        if body_res.is_err() {
            warn!("read cache body failed";
                "file_id" => file_id,
                "purpose" => purpose,
                "err" => ?body_res.err(),
            );
            return None;
        }
        Some(body_res.unwrap())
    }

    async fn try_get_expected_remote_cache_len(&self, file_id: u64, opts: Options) -> Option<u64> {
        let end_off = match opts.end_off {
            Some(end_off) => end_off,
            None => {
                let meta_uri = match self.build_remote_cache_meta_uri(file_id, opts) {
                    Ok(uri) => uri,
                    Err(err) => {
                        warn!("build cache meta uri failed";
                            "file_id" => file_id,
                            "err" => ?err,
                        );
                        return None;
                    }
                };
                let body = self
                    .try_get_remote_cache_body(file_id, meta_uri, "meta")
                    .await?;
                let meta = match serde_json::from_slice::<RemoteCacheFileMeta>(&body) {
                    Ok(meta) => meta,
                    Err(err) => {
                        warn!("parse cache meta failed";
                            "file_id" => file_id,
                            "body" => ?body,
                            "err" => ?err,
                        );
                        return None;
                    }
                };
                meta.size
            }
        };
        match end_off.checked_sub(opts.start_off) {
            Some(len) => Some(len),
            None => {
                warn!("read cache invalid range";
                    "file_id" => file_id,
                    "start_off" => opts.start_off,
                    "end_off" => ?opts.end_off,
                );
                None
            }
        }
    }

    async fn try_read_remote_cache(&self, file_id: u64, opts: Options) -> Option<Bytes> {
        if self.cache_expired(file_id) {
            debug!("cache expired"; "file_id" => file_id);
            return None;
        }
        let data_uri = match self.build_remote_cache_read_uri(file_id, opts) {
            Ok(uri) => uri,
            Err(err) => {
                warn!("build cache read uri failed";
                    "file_id" => file_id,
                    "err" => ?err,
                );
                return None;
            }
        };
        let body = self
            .try_get_remote_cache_body(file_id, data_uri, "data")
            .await?;
        let expected_len = self
            .try_get_expected_remote_cache_len(file_id, opts)
            .await?;
        if body.len() as u64 != expected_len {
            warn!("read cache returned unexpected length";
                "file_id" => file_id,
                "start_off" => opts.start_off,
                "end_off" => ?opts.end_off,
                "expected_len" => expected_len,
                "actual_len" => body.len(),
            );
            return None;
        }
        Some(body)
    }
}

#[async_trait]
impl Dfs for RemoteCachedDfs {
    async fn exists(&self, _: u64, _: Options) -> crate::dfs::Result<bool> {
        unreachable!()
    }

    async fn size(&self, file_id: u64, opts: Options) -> crate::dfs::Result<u64> {
        self.inner.size(file_id, opts).await
    }

    async fn read_file(&self, file_id: u64, opts: Options) -> crate::dfs::Result<Bytes> {
        if let Some(data) = self.try_read_remote_cache(file_id, opts).await {
            return Ok(data);
        }
        self.inner.read_file(file_id, opts).await
    }

    async fn create(&self, _: u64, _: Bytes, _: Options) -> crate::dfs::Result<()> {
        unreachable!()
    }

    async fn remove(&self, _: u64, _: Option<u64>, _: Options) {
        unreachable!()
    }

    async fn permanently_remove(&self, _: u64, _: Options) -> crate::dfs::Result<()> {
        unreachable!()
    }

    fn get_runtime(&self) -> &Runtime {
        self.inner.get_runtime()
    }
}

#[cfg(test)]
mod tests {
    use std::{
        io::{Read, Write},
        net::TcpListener,
        sync::Arc,
        thread,
    };

    use hyper::Client;

    use super::*;
    use crate::dfs::InMemFs;

    struct ExpectedRequest {
        target: String,
        body: Vec<u8>,
    }

    fn recent_file_id() -> u64 {
        TimeStamp::compose(TimeStamp::physical_now(), 1).into_inner()
    }

    fn spawn_http_server(
        expected_requests: Vec<ExpectedRequest>,
    ) -> (String, thread::JoinHandle<()>) {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = thread::spawn(move || {
            for expected in expected_requests {
                let (mut stream, _) = listener.accept().unwrap();
                let mut request = Vec::new();
                let mut buf = [0; 1024];
                loop {
                    let n = stream.read(&mut buf).unwrap();
                    if n == 0 {
                        break;
                    }
                    request.extend_from_slice(&buf[..n]);
                    if request.windows(4).any(|window| window == b"\r\n\r\n") {
                        break;
                    }
                }
                let request = String::from_utf8(request).unwrap();
                assert!(
                    request.starts_with(&format!("GET {} HTTP/1.1\r\n", expected.target)),
                    "unexpected request: {}",
                    request
                );

                stream
                    .write_all(
                        b"HTTP/1.1 200 OK\r\n\
Connection: close\r\n\
Content-Type: application/octet-stream\r\n\
\r\n",
                    )
                    .unwrap();
                stream.write_all(&expected.body).unwrap();
            }
        });
        (addr.to_string(), handle)
    }

    fn new_remote_cached_dfs(inner: Arc<InMemFs>, remote_cache_addr: String) -> RemoteCachedDfs {
        RemoteCachedDfs::new(
            inner,
            remote_cache_addr,
            Arc::new(HttpClient::Http(Client::new())),
            Duration::from_secs(60),
        )
    }

    #[test]
    fn test_remote_cached_dfs_uses_cache_when_length_matches() {
        test_util::init_log_for_test();

        let inner = Arc::new(InMemFs::new());
        let runtime = inner.get_runtime();
        let file_id = recent_file_id();
        runtime
            .block_on(inner.create(file_id, Bytes::from_static(b"wxyz"), Options::default()))
            .unwrap();

        let opts = Options::default().with_end_off(4);
        let (addr, server) = spawn_http_server(vec![ExpectedRequest {
            target: format!("/dfs/{file_id}?file_type=sst&start_off=0&end_off=4"),
            body: b"abcd".to_vec(),
        }]);
        let remote_cached = new_remote_cached_dfs(inner.clone(), addr);

        let data = runtime
            .block_on(remote_cached.read_file(file_id, opts))
            .unwrap();

        assert_eq!(data.as_ref(), b"abcd");
        server.join().unwrap();
    }

    #[test]
    fn test_remote_cached_dfs_falls_back_on_short_range_response() {
        test_util::init_log_for_test();

        let inner = Arc::new(InMemFs::new());
        let runtime = inner.get_runtime();
        let file_id = recent_file_id();
        let inner_data = Bytes::from_static(b"abcdefgh");
        runtime
            .block_on(inner.create(file_id, inner_data.clone(), Options::default()))
            .unwrap();

        let opts = Options::default().with_end_off(8);
        let (addr, server) = spawn_http_server(vec![ExpectedRequest {
            target: format!("/dfs/{file_id}?file_type=sst&start_off=0&end_off=8"),
            body: b"abcd".to_vec(),
        }]);
        let remote_cached = new_remote_cached_dfs(inner.clone(), addr);

        let data = runtime
            .block_on(remote_cached.read_file(file_id, opts))
            .unwrap();

        assert_eq!(data, inner_data);
        server.join().unwrap();
    }

    #[test]
    fn test_remote_cached_dfs_falls_back_on_short_full_response() {
        test_util::init_log_for_test();

        let inner = Arc::new(InMemFs::new());
        let runtime = inner.get_runtime();
        let file_id = recent_file_id();
        let inner_data = Bytes::from_static(b"abcdefgh");
        runtime
            .block_on(inner.create(file_id, inner_data.clone(), Options::default()))
            .unwrap();

        let opts = Options::default();
        let (addr, server) = spawn_http_server(vec![
            ExpectedRequest {
                target: format!("/dfs/{file_id}?file_type=sst&start_off=0"),
                body: b"abcd".to_vec(),
            },
            ExpectedRequest {
                target: format!("/dfs/{file_id}?file_type=sst&meta=true"),
                body: br#"{"size":8}"#.to_vec(),
            },
        ]);
        let remote_cached = new_remote_cached_dfs(inner.clone(), addr);

        let data = runtime
            .block_on(remote_cached.read_file(file_id, opts))
            .unwrap();

        assert_eq!(data, inner_data);
        server.join().unwrap();
    }
}
