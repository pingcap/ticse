// Copyright 2025 PingCAP, Inc.

use std::{convert::TryFrom, sync::Arc, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use http::{StatusCode, Uri};
use security::HttpClient;
use tikv_util::time::Instant;
use tokio::runtime::Runtime;
use txn_types::TimeStamp;

use crate::dfs::{
    Dfs, KVENGINE_DFS_REMOTE_CACHE_FALLBACK_TOTAL, ListObjectContent, MultipartUploadPart, Options,
};

pub const DFS_REMOTE_CACHE_ADDR_HEADER: &str = "x-dfs-remote-cache-addr";
const READ_REMOTE_CACHE_TIMEOUT: Duration = Duration::from_secs(10);
const FALLBACK_CACHE_EXPIRED: &str = "cache_expired";
const FALLBACK_REQUEST_TIMEOUT: &str = "request_timeout";
const FALLBACK_REQUEST_ERROR: &str = "request_error";
const FALLBACK_HTTP_503: &str = "http_503";
const FALLBACK_HTTP_OTHER: &str = "http_other";
const FALLBACK_BODY_TIMEOUT: &str = "body_timeout";
const FALLBACK_BODY_ERROR: &str = "body_error";

fn record_fallback(reason: &'static str) {
    KVENGINE_DFS_REMOTE_CACHE_FALLBACK_TOTAL
        .with_label_values(&[reason])
        .inc();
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

    async fn try_read_remote_cache(&self, file_id: u64, opts: Options) -> Option<Bytes> {
        if self.cache_expired(file_id) {
            record_fallback(FALLBACK_CACHE_EXPIRED);
            debug!("cache expired"; "file_id" => file_id);
            return None;
        }
        let start = Instant::now_coarse();
        let end_off = opts
            .end_off
            .map(|end| format!("&end_off={}", end))
            .unwrap_or_default();
        let uri = Uri::try_from(format!(
            "{}://{}/dfs/{}?file_type={}&start_off={}{}",
            self.scheme, &self.remote_cache_addr, file_id, opts.file_type, opts.start_off, end_off
        ))
        .unwrap();
        let res = tokio::time::timeout(READ_REMOTE_CACHE_TIMEOUT, self.http_client.get(uri)).await;
        if res.is_err() {
            record_fallback(FALLBACK_REQUEST_TIMEOUT);
            warn!("read from cache timeout";
                "file_id" => file_id,
                "addr" => &self.remote_cache_addr,
            );
            return None;
        }
        let resp_res = res.unwrap();
        if resp_res.is_err() {
            record_fallback(FALLBACK_REQUEST_ERROR);
            warn!("read cache failed";
                "file_id" => file_id,
                "addr" => &self.remote_cache_addr,
                "err" => ?resp_res.err(),
            );
            return None;
        }
        let resp = resp_res.unwrap();
        if !resp.status().is_success() {
            let status = resp.status();
            if status == StatusCode::SERVICE_UNAVAILABLE {
                record_fallback(FALLBACK_HTTP_503);
                debug!("remote cache admission rejected";
                    "file_id" => file_id,
                    "addr" => &self.remote_cache_addr,
                    "status" => ?status,
                );
            } else {
                record_fallback(FALLBACK_HTTP_OTHER);
                warn!("read cache failed";
                    "file_id" => file_id,
                    "addr" => &self.remote_cache_addr,
                    "status" => ?status,
                );
            }
            return None;
        }
        let res = tokio::time::timeout(
            READ_REMOTE_CACHE_TIMEOUT,
            hyper::body::to_bytes(resp.into_body()),
        )
        .await;
        if res.is_err() {
            record_fallback(FALLBACK_BODY_TIMEOUT);
            warn!("read body from cache timeout";
                "file_id" => file_id,
                "addr" => &self.remote_cache_addr,
            );
            return None;
        }
        let body_res = res.unwrap();
        if body_res.is_err() {
            record_fallback(FALLBACK_BODY_ERROR);
            warn!("read cache body failed";
                "file_id" => file_id,
                "addr" => &self.remote_cache_addr,
                "err" => ?body_res.err(),
            );
            return None;
        }
        let body = body_res.unwrap();
        info!(
            "read file from remote cache";
            "file_id" => file_id,
            "addr" => &self.remote_cache_addr,
            "size" => body.len(),
            "takes" => ?start.saturating_elapsed(),
        );
        Some(body)
    }
}

#[async_trait]
impl Dfs for RemoteCachedDfs {
    async fn exists(&self, file_id: u64, opts: Options) -> crate::dfs::Result<bool> {
        self.inner.exists(file_id, opts).await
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

    fn get_prefix(&self) -> String {
        self.inner.get_prefix()
    }

    fn list_objects(
        &self,
        start_after: &str,
        prefix: Option<&str>,
        max_keys: Option<u32>,
    ) -> std::result::Result<(Vec<ListObjectContent>, Option<String>), String> {
        self.inner.list_objects(start_after, prefix, max_keys)
    }

    fn put_objects(&self, objects: Vec<(String, Bytes)>) -> std::result::Result<(), String> {
        self.inner.put_objects(objects)
    }

    async fn begin_upload(&self, key: &str) -> std::result::Result<String, String> {
        self.inner.begin_upload(key).await
    }

    async fn upload_part(
        &self,
        key: &str,
        upload_id: &str,
        part_number: u64,
        data: Bytes,
    ) -> std::result::Result<MultipartUploadPart, String> {
        self.inner
            .upload_part(key, upload_id, part_number, data)
            .await
    }

    async fn complete_multipart_upload(
        &self,
        key: &str,
        upload_id: &str,
        parts: Vec<MultipartUploadPart>,
    ) -> std::result::Result<(), String> {
        self.inner
            .complete_multipart_upload(key, upload_id, parts)
            .await
    }

    async fn abort_multipart_upload(
        &self,
        key: &str,
        upload_id: &str,
    ) -> std::result::Result<(), String> {
        self.inner.abort_multipart_upload(key, upload_id).await
    }
}

#[cfg(test)]
mod tests {
    use std::{convert::Infallible, net::TcpListener};

    use hyper::{
        Body, Response, Server,
        service::{make_service_fn, service_fn},
    };
    use tokio::sync::oneshot;

    use super::*;
    use crate::dfs::InMemFs;

    #[test]
    fn test_remote_cache_503_falls_back_to_inner_dfs() {
        let inner = Arc::new(InMemFs::new());
        let runtime = inner.get_runtime().handle().clone();
        runtime.block_on(async {
            let file_id = TimeStamp::compose(TimeStamp::physical_now(), 0).into_inner();
            let expected = Bytes::from_static(b"inner dfs data");
            inner
                .create(file_id, expected.clone(), Options::default())
                .await
                .unwrap();

            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let make_service = make_service_fn(|_| async {
                Ok::<_, Infallible>(service_fn(|_| async {
                    Ok::<_, Infallible>(
                        Response::builder()
                            .status(StatusCode::SERVICE_UNAVAILABLE)
                            .body(Body::empty())
                            .unwrap(),
                    )
                }))
            });
            let (shutdown_tx, shutdown_rx) = oneshot::channel();
            let server = Server::from_tcp(listener)
                .unwrap()
                .serve(make_service)
                .with_graceful_shutdown(async {
                    let _ = shutdown_rx.await;
                });
            let server_task = tokio::spawn(server);

            let fallback_counter =
                KVENGINE_DFS_REMOTE_CACHE_FALLBACK_TOTAL.with_label_values(&[FALLBACK_HTTP_503]);
            let fallback_before = fallback_counter.get();
            let cached = RemoteCachedDfs::new(
                inner.clone(),
                addr.to_string(),
                Arc::new(HttpClient::Http(hyper::Client::new())),
                Duration::from_secs(60),
            );
            let actual = cached.read_file(file_id, Options::default()).await.unwrap();

            assert_eq!(actual, expected);
            assert_eq!(fallback_counter.get(), fallback_before + 1);

            drop(cached);
            let _ = shutdown_tx.send(());
            server_task.await.unwrap().unwrap();
        });
    }
}
