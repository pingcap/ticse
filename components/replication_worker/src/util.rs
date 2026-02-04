// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, time::Duration};

use api_version::{ApiV2, api_v2::KEYSPACE_PREFIX_LEN};
use bytes::{BufMut, Bytes, BytesMut};
use futures::StreamExt;
use http::{Request, StatusCode, Uri};
use hyper::Body;
use kvengine::{GLOBAL_SHARD_END_KEY, dfs::ReservableWriter};
use kvproto::cdcpb::ChangeDataRequest;
use pd_client::RpcClient;
use security::{HttpClient, SecurityConfig, SecurityManager};
use tikv_util::{
    box_err,
    codec::bytes::decode_bytes,
    debug, error, info,
    time::{Instant, Limiter},
    warn,
};
use txn_types::TimeStamp;

use crate::{Error, ticdc_util, ticdc_util::TiCdcError};

pub(crate) const DISPATCH_CDC_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub(crate) enum WriterWritePolicy {
    Inline,
    Blocking(Option<Limiter>),
}

const INLINE_WRITE_YIELD_THRESHOLD_BYTES: u64 = 4 * 1024 * 1024;
const BLOCKING_WRITE_CHANNEL_CAPACITY: usize = 16;

async fn read_hyper_body_to_writer_inline<W: ReservableWriter>(
    mut body: Body,
    timeout: Duration,
    mut writer: W,
    timeout_err: String,
) -> crate::Result<(W, u64 /* read_len */)> {
    let mut read_len: u64 = 0;
    let mut bytes_since_yield = 0;
    while let Some(res) = tokio::time::timeout(timeout, body.next())
        .await
        .map_err(|_| Error::StoreTimeout(timeout_err.clone()))?
    {
        let chunk = res?;
        let chunk_len = chunk.len() as u64;
        read_len += chunk_len;
        writer
            .write_all(&chunk)
            .map_err(|e| -> Error { box_err!("write response body failed: {:?}", e) })?;
        bytes_since_yield += chunk_len;
        if bytes_since_yield >= INLINE_WRITE_YIELD_THRESHOLD_BYTES {
            tokio::task::yield_now().await;
            bytes_since_yield = 0;
        }
    }
    writer
        .flush()
        .map_err(|e| -> Error { box_err!("flush response body failed: {:?}", e) })?;
    Ok((writer, read_len))
}

async fn read_hyper_body_to_writer_blocking<W>(
    mut body: Body,
    timeout: Duration,
    writer: W,
    speed_limiter: Option<Limiter>,
    timeout_err: String,
) -> crate::Result<(W, u64 /* read_len */)>
where
    W: ReservableWriter + Send + 'static,
{
    let (tx, rx) = tokio::sync::mpsc::channel::<Bytes>(BLOCKING_WRITE_CHANNEL_CAPACITY);
    let writer_handle = tokio::task::spawn_blocking(move || -> crate::Result<(W, u64)> {
        let mut writer = writer;
        let mut read_len: u64 = 0;
        let mut rx = rx;
        while let Some(chunk) = rx.blocking_recv() {
            read_len += chunk.len() as u64;
            writer
                .write_all(&chunk)
                .map_err(|e| -> Error { box_err!("write response body failed: {:?}", e) })?;
            if let Some(speed_limiter) = speed_limiter.as_ref() {
                speed_limiter.blocking_consume(chunk.len());
            }
        }
        writer
            .flush()
            .map_err(|e| -> Error { box_err!("flush response body failed: {:?}", e) })?;
        Ok((writer, read_len))
    });

    let mut read_err: Option<Error> = None;
    let mut send_failed = false;
    loop {
        let next = match tokio::time::timeout(timeout, body.next()).await {
            Ok(next) => next,
            Err(_) => {
                read_err = Some(Error::StoreTimeout(timeout_err.clone()));
                break;
            }
        };

        match next {
            None => break,
            Some(Ok(chunk)) => {
                if tx.send(chunk).await.is_err() {
                    // `send` fails only when the receiver is dropped, which indicates the
                    // blocking writer task has exited early (usually due to write error).
                    // Stop reading further to avoid unbounded buffering and await the writer
                    // task to return the actual error.
                    send_failed = true;
                    break;
                }
            }
            Some(Err(err)) => {
                read_err = Some(err.into());
                break;
            }
        }
    }

    drop(tx);
    let write_res = writer_handle
        .await
        .map_err(|e| -> Error { box_err!("write response body task join failed: {:?}", e) })?;

    match write_res {
        Ok((writer, read_len)) => {
            if let Some(err) = read_err {
                return Err(err);
            }
            if send_failed {
                return Err(box_err!(
                    "write response body channel unexpectedly closed without returning an error"
                ));
            }
            Ok((writer, read_len))
        }
        Err(err) => Err(err),
    }
}

async fn read_hyper_body_to_writer<W>(
    body: Body,
    timeout: Duration,
    writer: W,
    timeout_err: String,
    write_policy: WriterWritePolicy,
) -> crate::Result<(W, u64 /* read_len */)>
where
    W: ReservableWriter + Send + 'static,
{
    match write_policy {
        WriterWritePolicy::Inline => {
            read_hyper_body_to_writer_inline(body, timeout, writer, timeout_err).await
        }
        WriterWritePolicy::Blocking(speed_limiter) => {
            read_hyper_body_to_writer_blocking(body, timeout, writer, speed_limiter, timeout_err)
                .await
        }
    }
}

pub(crate) async fn send_request_to_store_with_writer<W, F>(
    req: Request<Body>,
    client: &HttpClient,
    timeout: Duration,
    write_policy: WriterWritePolicy,
    build_writer: F,
) -> crate::Result<(StatusCode, W, u64 /* read_len */)>
where
    W: ReservableWriter + Send + 'static,
    F: FnOnce() -> crate::Result<W>,
{
    debug_assert!(!timeout.is_zero());
    let uri_str = format!("{}", req.uri());
    let resp_res = tokio::time::timeout(timeout, client.request(req))
        .await
        .map_err(|_| Error::StoreTimeout(format!("send request to {uri_str}")))?;
    let resp = resp_res?;
    let status = resp.status();

    let mut writer = build_writer()?;
    if let Some(cap) = resp
        .headers()
        .get(http::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
    {
        writer.reserve_capacity(cap);
    }

    let (writer, read_len) = read_hyper_body_to_writer(
        resp.into_body(),
        timeout,
        writer,
        format!("read response from {uri_str}"),
        write_policy,
    )
    .await?;
    Ok((status, writer, read_len))
}

pub(crate) async fn send_request_to_store(
    req: Request<Body>,
    client: &HttpClient,
    timeout: Duration,
) -> crate::Result<(StatusCode, Bytes)> {
    let (status, writer, _) =
        send_request_to_store_with_writer(req, client, timeout, WriterWritePolicy::Inline, || {
            Ok(BytesMut::new().writer())
        })
        .await?;
    Ok((status, writer.into_inner().freeze()))
}

async fn dispatch_http_post_with_retry(
    client: &HttpClient,
    uri: &Uri,
    body: Bytes,
    timeout: Duration,
) -> crate::Result<(StatusCode, Bytes)> {
    let mut last_err: Option<Error> = None;
    let start_time = Instant::now_coarse();
    while start_time.saturating_elapsed() < timeout {
        match dispatch_http_post(client, uri, body.clone()).await {
            Ok(resp) => {
                return Ok(resp);
            }
            Err(err) => {
                last_err = Some(err);
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
    Err(last_err.unwrap_or(box_err!("timeout")))
}

async fn dispatch_http_post(
    client: &HttpClient,
    uri: &Uri,
    req_body: Bytes,
) -> crate::Result<(StatusCode, Bytes)> {
    let req = http::Request::builder()
        .uri(uri)
        .method("POST")
        .body(req_body.into())
        .unwrap();
    let resp = client.request(req).await?;
    let status = resp.status();
    let body = hyper::body::to_bytes(resp.into_body()).await?;
    Ok((status, body))
}

pub(crate) async fn post_to_ticdc<F>(
    tag: &str,
    client: &HttpClient,
    uri: &Uri,
    body: Bytes,
    is_err_retryable: F,
) -> crate::Result<(StatusCode, Bytes)>
where
    F: Fn(&TiCdcError) -> bool,
{
    info!("{} post_to_ticdc", tag;
        "uri" => ?uri, "body" => String::from_utf8_lossy(&body).as_ref());
    let mut last_resp: Option<(StatusCode, Bytes)> = None;
    let start_time = Instant::now_coarse();
    while start_time.saturating_elapsed() < DISPATCH_CDC_TIMEOUT {
        let (status, resp) =
            dispatch_http_post_with_retry(client, uri, body.clone(), DISPATCH_CDC_TIMEOUT / 2)
                .await?;
        if !status.is_success() {
            let ticdc_err = ticdc_util::parse_ticdc_response(&resp);
            if is_err_retryable(&ticdc_err) {
                warn!("{} post_to_ticdc error", tag; "resp" => String::from_utf8_lossy(&resp).as_ref());
                last_resp = Some((status, resp));
                tokio::time::sleep(Duration::from_millis(500)).await;
                continue;
            }
        }
        info!("{} post_to_ticdc success", tag; "resp" => String::from_utf8_lossy(&resp).as_ref());
        return Ok((status, resp));
    }
    let (status, resp) = last_resp.ok_or(Error::TiCdcTimeout)?;
    error!("{} post_to_ticdc error", tag; "status" => ?status, "resp" => String::from_utf8_lossy(&resp).as_ref());
    Ok((status, resp))
}

pub(crate) async fn read_from_ticdc<F>(
    tag: &str,
    http_client: &HttpClient,
    uri: Uri,
    timeout: Duration,
    retry_interval: Duration,
    is_err_retryable: F,
) -> crate::Result<Bytes>
where
    F: Fn(&TiCdcError) -> bool,
{
    let mut last_err = None;
    let start_time = Instant::now_coarse();
    while start_time.saturating_elapsed() < timeout {
        let resp = match tokio::time::timeout(timeout / 2, http_client.get(uri.clone())).await {
            Err(_) => {
                warn!("{} read_from_ticdc timeout", tag; "uri" => ?uri);
                last_err = Some(Error::TiCdcTimeout);
                tokio::time::sleep(retry_interval).await;
                continue;
            }
            Ok(Err(e)) => {
                warn!("{} read_from_ticdc error: {:?}", tag, e; "uri" => ?uri);
                last_err = Some(e.into());
                tokio::time::sleep(retry_interval).await;
                continue;
            }
            Ok(Ok(resp)) => resp,
        };

        let status = resp.status();
        if !status.is_success() {
            let body = hyper::body::to_bytes(resp.into_body())
                .await
                .unwrap_or_default();
            let ticdc_err = ticdc_util::parse_ticdc_response(&body);
            if is_err_retryable(&ticdc_err) {
                warn!("{} read_from_ticdc error: {:?}", tag, ticdc_err; "uri" => ?uri);
                tokio::time::sleep(retry_interval).await;
                continue;
            } else {
                return Err(ticdc_err.into());
            }
        }

        match tokio::time::timeout(timeout / 2, hyper::body::to_bytes(resp.into_body())).await {
            Err(_) => {
                warn!("{} read_from_ticdc body timeout", tag; "uri" => ?uri);
                last_err = Some(Error::TiCdcTimeout);
                tokio::time::sleep(retry_interval).await;
                continue;
            }
            Ok(Err(e)) => {
                warn!("{} read_from_ticdc body error: {:?}", tag, e; "uri" => ?uri);
                last_err = Some(e.into());
                tokio::time::sleep(retry_interval).await;
                continue;
            }
            Ok(Ok(body)) => {
                debug!("{} read_from_ticdc success", tag;
                    "body" => String::from_utf8_lossy(&body).as_ref(), "uri" => ?uri);
                return Ok(body);
            }
        }
    }

    let err = last_err.unwrap_or(Error::TiCdcTimeout);
    error!("{} read_from_ticdc error: {:?}", tag, err; "uri" => ?uri);
    Err(err)
}

pub(crate) fn build_request_range(request: &ChangeDataRequest) -> (Vec<u8>, Vec<u8>) {
    let mut encoded_start_key = request.get_start_key();
    let start_key = decode_bytes(&mut encoded_start_key, false).unwrap_or_default();
    let end_key = if request.get_end_key().is_empty() {
        GLOBAL_SHARD_END_KEY.to_vec()
    } else {
        let mut encoded_end_key = request.get_end_key();
        decode_bytes(&mut encoded_end_key, false).unwrap_or_default()
    };
    (start_key, end_key)
}

pub(crate) fn build_request_range_for_keyspace(
    keyspace_id: u32,
    request: &ChangeDataRequest,
) -> (Vec<u8>, Vec<u8>) {
    let (start_key, end_key) = build_request_range(request);
    let mut prepended_start_key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    prepended_start_key.extend_from_slice(&start_key);
    let mut prepended_end_key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    prepended_end_key.extend_from_slice(&end_key);
    (prepended_start_key, prepended_end_key)
}

pub(crate) async fn new_keyspace_pd_client(
    pd_url: String,
    sec_conf: &SecurityConfig,
) -> Arc<RpcClient> {
    let sec_mgr = Arc::new(SecurityManager::new(sec_conf).unwrap());
    Arc::new(
        RpcClient::new_async(&pd_client::Config::new(vec![pd_url]), None, sec_mgr)
            .await
            .unwrap(),
    )
}

pub(crate) fn keyspace_prefix_len(keyspace_id: u32) -> usize {
    if keyspace_id > 0 {
        KEYSPACE_PREFIX_LEN
    } else {
        0
    }
}

#[derive(Default)]
pub(crate) struct ResolvedTsStats {
    pub(crate) resolved_regions: usize,
    /// Count of regions are still scanning locks.
    pub(crate) unresolved_regions: usize,

    pub(crate) min_ts: TimeStamp,
    pub(crate) min_ts_region_id: u64,
}

impl ResolvedTsStats {
    pub(crate) fn record_resolved_region(&mut self, region_id: u64, resolved_ts: TimeStamp) {
        self.resolved_regions += 1;
        if self.min_ts.is_zero() || self.min_ts > resolved_ts {
            self.min_ts = resolved_ts;
            self.min_ts_region_id = region_id;
        }
    }

    pub(crate) fn record_unresolved_region(&mut self, _region_id: u64) {
        self.unresolved_regions += 1;
    }
}

#[cfg(test)]
mod tests {
    use std::{
        convert::Infallible,
        io,
        net::{SocketAddr, TcpListener},
        sync::Arc,
        time::Duration,
    };

    use bytes::{BufMut, Bytes, BytesMut};
    use futures::stream;
    use hyper::{
        Body, Response, Server,
        service::{make_service_fn, service_fn},
    };
    use kvengine::dfs::ReservableWriter;
    use native_br::common::TempLocalObjectWriter;

    use super::{WriterWritePolicy, read_hyper_body_to_writer, send_request_to_store_with_writer};
    use crate::Error;

    fn start_test_server(
        handler: impl Fn(hyper::Request<Body>) -> Response<Body> + Send + Sync + 'static,
    ) -> (SocketAddr, tokio::sync::oneshot::Sender<()>) {
        let handler = Arc::new(handler);
        let make_svc = make_service_fn(move |_conn| {
            let handler = handler.clone();
            async move {
                Ok::<_, Infallible>(service_fn(move |req| {
                    let handler = handler.clone();
                    async move { Ok::<_, Infallible>((handler)(req)) }
                }))
            }
        });

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        let server = Server::from_tcp(listener).unwrap().serve(make_svc);
        let server = server.with_graceful_shutdown(async move {
            let _ = shutdown_rx.await;
        });
        tokio::spawn(server);
        (addr, shutdown_tx)
    }

    struct FailingWriter {
        fail_on_write: bool,
    }

    impl io::Write for FailingWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            if self.fail_on_write {
                return Err(io::Error::new(io::ErrorKind::Other, "write failed"));
            }
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl ReservableWriter for FailingWriter {
        fn reserve_capacity(&mut self, _additional: u64) {}
    }

    #[tokio::test]
    async fn test_read_hyper_body_to_writer_blocking_temp_file_cleanup_on_timeout() {
        let dir = test_util::temp_dir(Some("read_hyper_body_to_writer_timeout"), false);
        let path = dir.path().join("tmp.wal");
        let writer = TempLocalObjectWriter::new(
            native_br::common::TempLocalObject::create(path.clone()).unwrap(),
        );
        let body = Body::wrap_stream(stream::unfold(0, |state| async move {
            match state {
                0 => Some((Ok::<Bytes, hyper::Error>(Bytes::from_static(b"abc")), 1)),
                1 => {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    Some((Ok::<Bytes, hyper::Error>(Bytes::from_static(b"def")), 2))
                }
                _ => None,
            }
        }));

        let res = read_hyper_body_to_writer(
            body,
            Duration::from_millis(50),
            writer,
            "read response body".to_string(),
            WriterWritePolicy::Blocking(None),
        )
        .await;
        assert!(matches!(res, Err(Error::StoreTimeout(_))));
        assert!(!path.exists());
    }

    #[rstest::rstest]
    #[case(WriterWritePolicy::Inline)]
    #[case(WriterWritePolicy::Blocking(None))]
    #[tokio::test]
    async fn test_send_request_to_store_with_writer_network_error(
        #[case] write_policy: WriterWritePolicy,
    ) {
        let client = security::HttpClient::Http(hyper::Client::new());
        let req = http::Request::get("http://127.0.0.1:0/")
            .body(Body::empty())
            .unwrap();
        let res = send_request_to_store_with_writer(
            req,
            &client,
            Duration::from_millis(200),
            write_policy,
            || Ok(BytesMut::new().writer()),
        )
        .await;
        assert!(matches!(res, Err(Error::HyperError(_))));
    }

    #[rstest::rstest]
    #[case(WriterWritePolicy::Inline)]
    #[case(WriterWritePolicy::Blocking(None))]
    #[tokio::test]
    async fn test_send_request_to_store_with_writer_timeout(
        #[case] write_policy: WriterWritePolicy,
    ) {
        let (addr, shutdown_tx) = start_test_server(|_req| {
            let body = Body::wrap_stream(stream::unfold(0, |state| async move {
                match state {
                    0 => Some((Ok::<Bytes, hyper::Error>(Bytes::from_static(b"abc")), 1)),
                    1 => {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        Some((Ok::<Bytes, hyper::Error>(Bytes::from_static(b"def")), 2))
                    }
                    _ => None,
                }
            }));
            Response::new(body)
        });

        let client = security::HttpClient::Http(hyper::Client::new());
        let req = http::Request::get(format!("http://{addr}/"))
            .body(Body::empty())
            .unwrap();
        let res = send_request_to_store_with_writer(
            req,
            &client,
            Duration::from_millis(50),
            write_policy,
            || Ok(BytesMut::new().writer()),
        )
        .await;
        let _ = shutdown_tx.send(());

        assert!(matches!(res, Err(Error::StoreTimeout(_))));
    }

    #[rstest::rstest]
    #[case(WriterWritePolicy::Inline)]
    #[case(WriterWritePolicy::Blocking(None))]
    #[tokio::test]
    async fn test_send_request_to_store_with_writer_write_error(
        #[case] write_policy: WriterWritePolicy,
    ) {
        let (addr, shutdown_tx) =
            start_test_server(|_req| Response::new(Body::from(Bytes::from_static(b"abcdef"))));

        let client = security::HttpClient::Http(hyper::Client::new());
        let req = http::Request::get(format!("http://{addr}/"))
            .body(Body::empty())
            .unwrap();
        let res = send_request_to_store_with_writer(
            req,
            &client,
            Duration::from_secs(5),
            write_policy,
            || {
                Ok(FailingWriter {
                    fail_on_write: true,
                })
            },
        )
        .await;
        let _ = shutdown_tx.send(());

        assert!(matches!(res, Err(Error::OtherError(_))));
    }

    #[rstest::rstest]
    #[case(WriterWritePolicy::Inline)]
    #[case(WriterWritePolicy::Blocking(None))]
    #[tokio::test]
    async fn test_send_request_to_store_with_writer_success(
        #[case] write_policy: WriterWritePolicy,
    ) {
        let (addr, shutdown_tx) =
            start_test_server(|_req| Response::new(Body::from(Bytes::from_static(b"abcdef"))));

        let client = security::HttpClient::Http(hyper::Client::new());
        let req = http::Request::get(format!("http://{addr}/"))
            .body(Body::empty())
            .unwrap();
        let (status, writer, read_len) = send_request_to_store_with_writer(
            req,
            &client,
            Duration::from_secs(5),
            write_policy,
            || Ok(BytesMut::new().writer()),
        )
        .await
        .unwrap();
        let _ = shutdown_tx.send(());

        assert!(status.is_success());
        assert_eq!(read_len, 6);
        assert_eq!(writer.into_inner().freeze(), Bytes::from_static(b"abcdef"));
    }

    #[tokio::test]
    async fn test_send_request_to_store_with_writer_success_blocking_temp_file() {
        let (addr, shutdown_tx) =
            start_test_server(|_req| Response::new(Body::from(Bytes::from_static(b"abcdef"))));

        let client = security::HttpClient::Http(hyper::Client::new());
        let req = http::Request::get(format!("http://{addr}/"))
            .body(Body::empty())
            .unwrap();

        let dir = test_util::temp_dir(Some("send_request_to_store_with_writer_blocking"), false);
        let path = dir.path().join("tmp.wal");

        let (status, writer, read_len) = send_request_to_store_with_writer(
            req,
            &client,
            Duration::from_secs(5),
            WriterWritePolicy::Blocking(None),
            || {
                Ok(TempLocalObjectWriter::new(
                    native_br::common::TempLocalObject::create(path.clone()).unwrap(),
                ))
            },
        )
        .await
        .unwrap();
        let _ = shutdown_tx.send(());

        assert!(status.is_success());
        assert_eq!(read_len, 6);

        let obj = match writer.into_inner() {
            Ok(obj) => obj,
            Err(err) => panic!("extract TempLocalObject failed: {}", err.into_error()),
        };
        assert_eq!(std::fs::read(obj.path.as_ref()).unwrap(), b"abcdef");
        drop(obj);
        assert!(!path.exists());
    }
}
