// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    convert::Infallible,
    error::Error,
    fs,
    io::{self, Write},
    os::unix::fs::{FileTypeExt, MetadataExt},
    path::{Path, PathBuf},
    sync::Arc,
};

use bytes::Bytes;
use hyper::{
    Body, Method, Request, Response, StatusCode,
    header::{CONTENT_TYPE, HeaderValue, TRAILER},
    server::conn::Http,
    service::service_fn,
};
use tokio::net::UnixListener;

use crate::packed_reader::{PackedBackupReader, PackedScan, PackedScanBatch, PackedScanPool};

type HttpResult<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

const SCAN_PATH: &str = "/scan";
const SAMPLE_PATH: &str = "/sample";
const METRICS_PATH: &str = "/metrics";
const SCAN_CONTENT_TYPE: &str = "application/octet-stream";
const JSON_CONTENT_TYPE: &str = "application/json";
const PROMETHEUS_CONTENT_TYPE: &str = "text/plain; version=0.0.4";
const SCAN_STATUS_TRAILER: &str = "x-cse-scan-status";
const SCAN_ERROR_TRAILER: &str = "x-cse-scan-error";
const SCAN_STATUS_COMPLETE: &str = "complete";
const SCAN_STATUS_FAILED: &str = "failed";

#[derive(Deserialize)]
struct PackedScanRequest {
    start_key_hex: String,
    end_key_hex: String,
}

#[derive(Serialize)]
struct PackedSampleResponse {
    ranges: Vec<PackedSampleRange>,
}

#[derive(Serialize)]
struct PackedSampleRange {
    start_key_hex: String,
    end_key_hex: String,
}

/// An HTTP/2 server that scans one packed backup over a Unix socket.
pub struct PackedReaderHttpServer {
    reader: PackedBackupReader,
    scan_pool: PackedScanPool,
}

impl PackedReaderHttpServer {
    /// Creates a server backed by an initialized packed reader and scan pool.
    pub fn new(reader: PackedBackupReader, scan_pool: PackedScanPool) -> Self {
        Self { reader, scan_pool }
    }

    /// Binds `socket_path` and serves requests until the returned future stops.
    pub async fn serve_unix_socket(self, socket_path: PathBuf) -> io::Result<()> {
        let (listener, _socket_path_guard) = bind_unix_socket(&socket_path)?;
        serve_listener(listener, Arc::new(self)).await
    }
}

fn bind_unix_socket(socket_path: &Path) -> io::Result<(UnixListener, UnixSocketPathGuard)> {
    let listener = UnixListener::bind(socket_path)?;
    let guard = UnixSocketPathGuard::new(socket_path)?;
    Ok((listener, guard))
}

struct UnixSocketPathGuard {
    path: PathBuf,
    device: u64,
    inode: u64,
}

impl UnixSocketPathGuard {
    fn new(path: &Path) -> io::Result<Self> {
        let metadata = fs::symlink_metadata(path)?;
        if !metadata.file_type().is_socket() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Unix socket path is not a socket: {}", path.display()),
            ));
        }
        Ok(Self {
            path: path.to_owned(),
            device: metadata.dev(),
            inode: metadata.ino(),
        })
    }
}

impl Drop for UnixSocketPathGuard {
    fn drop(&mut self) {
        let Ok(metadata) = fs::symlink_metadata(&self.path) else {
            return;
        };
        if metadata.file_type().is_socket()
            && metadata.dev() == self.device
            && metadata.ino() == self.inode
        {
            let _ = fs::remove_file(&self.path);
        }
    }
}

async fn serve_listener(
    listener: UnixListener,
    server: Arc<PackedReaderHttpServer>,
) -> io::Result<()> {
    loop {
        let (stream, _) = listener.accept().await?;
        let server = server.clone();
        tokio::spawn(async move {
            let connection = Http::new().http2_only(true).serve_connection(
                stream,
                service_fn(move |request| handle_request(server.clone(), request)),
            );
            if let Err(error) = connection.await {
                eprintln!("CSE packed HTTP/2 connection failed: {error}");
            }
        });
    }
}

async fn handle_request(
    server: Arc<PackedReaderHttpServer>,
    request: Request<Body>,
) -> std::result::Result<Response<Body>, Infallible> {
    let response = match (request.method(), request.uri().path()) {
        (&Method::POST, SCAN_PATH) => handle_scan(server, request).await,
        (&Method::POST, SAMPLE_PATH) => handle_sample(server, request).await,
        (&Method::GET, METRICS_PATH) => Ok(metrics_response()),
        (_, SCAN_PATH | SAMPLE_PATH | METRICS_PATH) => Ok(text_response(
            StatusCode::METHOD_NOT_ALLOWED,
            "method not allowed",
        )),
        _ => Ok(text_response(StatusCode::NOT_FOUND, "not found")),
    }
    .unwrap_or_else(|error| text_response(StatusCode::BAD_REQUEST, &error.to_string()));
    Ok(response)
}

async fn handle_scan(
    server: Arc<PackedReaderHttpServer>,
    request: Request<Body>,
) -> HttpResult<Response<Body>> {
    let body = hyper::body::to_bytes(request.into_body()).await?;
    let request: PackedScanRequest = serde_json::from_slice(&body)?;
    let (start_key, end_key) = decode_range(&request.start_key_hex, &request.end_key_hex)?;
    let scan = server
        .scan_pool
        .scan_range(&server.reader, &start_key, &end_key)?;
    let (sender, body) = Body::channel();
    tokio::spawn(stream_scan(scan, sender));

    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, SCAN_CONTENT_TYPE)
        .header(
            TRAILER,
            format!("{SCAN_STATUS_TRAILER}, {SCAN_ERROR_TRAILER}"),
        )
        .body(body)?)
}

async fn handle_sample(
    server: Arc<PackedReaderHttpServer>,
    request: Request<Body>,
) -> HttpResult<Response<Body>> {
    let body = hyper::body::to_bytes(request.into_body()).await?;
    let request: PackedScanRequest = serde_json::from_slice(&body)?;
    let (start_key, end_key) = decode_range(&request.start_key_hex, &request.end_key_hex)?;
    let ranges = server
        .reader
        .sample_range(&start_key, &end_key)?
        .into_iter()
        .map(|range| PackedSampleRange {
            start_key_hex: hex::encode(range.start),
            end_key_hex: hex::encode(range.end),
        })
        .collect();
    let body = serde_json::to_vec(&PackedSampleResponse { ranges })?;
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, JSON_CONTENT_TYPE)
        .body(Body::from(body))?)
}

async fn stream_scan(mut scan: PackedScan, mut sender: hyper::body::Sender) {
    loop {
        match scan.next_batch().await {
            Ok(Some(batch)) => match encode_batch(&batch) {
                Ok(data) => {
                    if sender.send_data(data).await.is_err() {
                        return;
                    }
                }
                Err(error) => {
                    drop(scan);
                    send_failed_trailers(&mut sender, &error.to_string()).await;
                    return;
                }
            },
            Ok(None) => {
                let mut trailers = hyper::HeaderMap::new();
                trailers.insert(
                    SCAN_STATUS_TRAILER,
                    HeaderValue::from_static(SCAN_STATUS_COMPLETE),
                );
                let _ = sender.send_trailers(trailers).await;
                return;
            }
            Err(error) => {
                send_failed_trailers(&mut sender, &error.to_string()).await;
                return;
            }
        }
    }
}

async fn send_failed_trailers(sender: &mut hyper::body::Sender, error: &str) {
    let encoded_error: String = url::form_urlencoded::byte_serialize(error.as_bytes()).collect();
    let mut trailers = hyper::HeaderMap::new();
    trailers.insert(
        SCAN_STATUS_TRAILER,
        HeaderValue::from_static(SCAN_STATUS_FAILED),
    );
    let error = HeaderValue::from_str(&encoded_error)
        .expect("percent-encoded scan error must be a valid header value");
    trailers.insert(SCAN_ERROR_TRAILER, error);
    let _ = sender.send_trailers(trailers).await;
}

fn encode_batch(batch: &PackedScanBatch) -> io::Result<Bytes> {
    let mut output = Vec::new();
    batch.for_each(|key, value| write_row(&mut output, key, value))?;
    Ok(Bytes::from(output))
}

fn metrics_response() -> Response<Body> {
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, PROMETHEUS_CONTENT_TYPE)
        .body(Body::from(tikv_util::metrics::dump(true)))
        .expect("static Prometheus response must be valid")
}

fn text_response(status: StatusCode, message: &str) -> Response<Body> {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(Body::from(message.to_owned()))
        .expect("static text response must be valid")
}

fn decode_range(start_key_hex: &str, end_key_hex: &str) -> HttpResult<(Vec<u8>, Vec<u8>)> {
    let start_key = hex::decode(start_key_hex).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid start_key_hex: {err}"),
        )
    })?;
    let end_key = hex::decode(end_key_hex).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid end_key_hex: {err}"),
        )
    })?;
    if start_key.is_empty() || end_key.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "CSE dumper range keys must not be empty",
        )
        .into());
    }
    if start_key >= end_key {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "CSE dumper start key must be less than end key",
        )
        .into());
    }
    Ok((start_key, end_key))
}

fn write_row(output: &mut impl Write, key: &[u8], value: &[u8]) -> io::Result<()> {
    let key_len = u32::try_from(key.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "packed row key exceeds 4 GiB"))?;
    let value_len = u32::try_from(value.len()).map_err(|_| {
        io::Error::new(io::ErrorKind::InvalidData, "packed row value exceeds 4 GiB")
    })?;
    write_u32(output, key_len)?;
    write_u32(output, value_len)?;
    output.write_all(key)?;
    output.write_all(value)
}

fn write_u32(output: &mut impl Write, value: u32) -> io::Result<()> {
    output.write_all(&value.to_le_bytes())
}

#[cfg(test)]
mod tests {
    use api_version::ApiV2;
    use cloud_encryption::MasterKey;
    use hyper::body::HttpBody;
    use kvengine::dfs::InMemFs;
    use kvenginepb::{ChangeSet, L0Create, PackedBackup};
    use tokio::net::UnixStream;

    use super::*;

    fn test_server(with_missing_file: bool) -> Arc<PackedReaderHttpServer> {
        let keyspace_id = 2;
        let prefix = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
        let mut start = prefix.clone();
        start.push(b'a');
        let mut end = prefix;
        end.push(b'c');

        let mut shard = ChangeSet::default();
        shard.shard_id = 1;
        shard.shard_ver = 1;
        shard.sequence = 1;
        let snapshot = shard.mut_snapshot();
        snapshot.inner_key_off = start.len() as u32 - 1;
        snapshot.outer_start = start;
        snapshot.outer_end = end.clone();
        if with_missing_file {
            snapshot.l0_creates.push(L0Create {
                id: 99,
                size: 1,
                ..Default::default()
            });
        }

        let mut next_shard = ChangeSet::default();
        next_shard.shard_id = 2;
        next_shard.shard_ver = 1;
        next_shard.sequence = 1;
        let next_snapshot = next_shard.mut_snapshot();
        next_snapshot.inner_key_off = end.len() as u32 - 1;
        next_snapshot.outer_start = end;
        let mut next_end = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
        next_end.push(b'e');
        next_snapshot.outer_end = next_end;

        let mut packed = PackedBackup::default();
        packed.keyspace_id = keyspace_id;
        packed.backup_ts = 10;
        packed.shards.push(shard);
        packed.shards.push(next_shard);
        let reader =
            PackedBackupReader::new(&packed, Arc::new(InMemFs::new()), MasterKey::new(&[]))
                .unwrap();
        Arc::new(PackedReaderHttpServer::new(
            reader,
            PackedScanPool::new(2).unwrap(),
        ))
    }

    fn scan_request() -> Request<Body> {
        Request::post(SCAN_PATH)
            .body(Body::from(r#"{"start_key_hex":"61","end_key_hex":"62"}"#))
            .unwrap()
    }

    fn sample_request() -> Request<Body> {
        Request::post(SAMPLE_PATH)
            .body(Body::from(r#"{"start_key_hex":"62","end_key_hex":"64"}"#))
            .unwrap()
    }

    async fn read_scan_response(response: Response<Body>) -> (Vec<u8>, hyper::HeaderMap) {
        assert_eq!(response.status(), StatusCode::OK);
        let mut body = response.into_body();
        let mut data = Vec::new();
        while let Some(chunk) = body.data().await {
            data.extend_from_slice(&chunk.unwrap());
        }
        let trailers = body.trailers().await.unwrap().unwrap();
        (data, trailers)
    }

    #[test]
    fn packed_scan_accepts_only_ordered_non_empty_hex_ranges() {
        assert_eq!(decode_range("6d", "6e").unwrap(), (vec![b'm'], vec![b'n']));
        for (start, end) in [
            ("", "01"),
            ("01", ""),
            ("zz", "02"),
            ("02", "01"),
            ("01", "01"),
        ] {
            assert!(
                decode_range(start, end).is_err(),
                "accepted [{start},{end})"
            );
        }
    }

    #[tokio::test]
    async fn unix_socket_cleans_up_when_stopped() {
        let temp_dir = tempfile::tempdir().unwrap();
        let socket_path = temp_dir.path().join("packed.sock");

        let (listener, socket_path_guard) = bind_unix_socket(&socket_path).unwrap();
        UnixStream::connect(&socket_path).await.unwrap();

        drop(listener);
        drop(socket_path_guard);
        assert!(!socket_path.exists());
    }

    #[tokio::test]
    async fn unix_socket_reports_stale_path_conflict() {
        let temp_dir = tempfile::tempdir().unwrap();
        let socket_path = temp_dir.path().join("packed.sock");
        let stale_listener = UnixListener::bind(&socket_path).unwrap();
        drop(stale_listener);

        let error = match bind_unix_socket(&socket_path) {
            Ok(_) => panic!("stale Unix socket path was replaced"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
        assert!(socket_path.exists());

        fs::remove_file(&socket_path).unwrap();
    }

    #[tokio::test]
    async fn unix_socket_reports_live_path_conflict() {
        let temp_dir = tempfile::tempdir().unwrap();
        let socket_path = temp_dir.path().join("packed.sock");
        let live_listener = UnixListener::bind(&socket_path).unwrap();

        let error = match bind_unix_socket(&socket_path) {
            Ok(_) => panic!("live Unix socket was replaced"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
        UnixStream::connect(&socket_path).await.unwrap();

        drop(live_listener);
        fs::remove_file(&socket_path).unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn http2_connection_multiplexes_scans_and_metrics() {
        let temp_dir = tempfile::tempdir().unwrap();
        let socket_path = temp_dir.path().join("packed.sock");
        let listener = UnixListener::bind(&socket_path).unwrap();
        let fixture = test_server(false);
        let server = tokio::spawn(serve_listener(listener, fixture.clone()));

        let stream = UnixStream::connect(&socket_path).await.unwrap();
        let (mut sender, connection) = hyper::client::conn::Builder::new()
            .http2_only(true)
            .handshake(stream)
            .await
            .unwrap();
        let connection = tokio::spawn(connection);

        let first_scan = sender.send_request(scan_request()).await.unwrap();
        let second_scan = sender.send_request(scan_request()).await.unwrap();
        let metrics = sender
            .send_request(Request::get(METRICS_PATH).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let sample = sender.send_request(sample_request()).await.unwrap();

        let (first_scan, second_scan) = tokio::join!(
            read_scan_response(first_scan),
            read_scan_response(second_scan)
        );
        let (first_data, first_trailers) = first_scan;
        let (second_data, second_trailers) = second_scan;
        assert!(first_data.is_empty());
        assert!(second_data.is_empty());
        assert_eq!(
            first_trailers.get(SCAN_STATUS_TRAILER).unwrap(),
            SCAN_STATUS_COMPLETE
        );
        assert_eq!(
            second_trailers.get(SCAN_STATUS_TRAILER).unwrap(),
            SCAN_STATUS_COMPLETE
        );

        assert_eq!(metrics.status(), StatusCode::OK);
        let _ = hyper::body::to_bytes(metrics.into_body()).await.unwrap();
        assert_eq!(sample.status(), StatusCode::OK);
        assert_eq!(
            sample.headers().get(CONTENT_TYPE).unwrap(),
            JSON_CONTENT_TYPE
        );
        let sample = hyper::body::to_bytes(sample.into_body()).await.unwrap();
        assert_eq!(
            sample.as_ref(),
            br#"{"ranges":[{"start_key_hex":"62","end_key_hex":"63"},{"start_key_hex":"63","end_key_hex":"64"}]}"#
        );
        let metrics = sender
            .send_request(Request::get(METRICS_PATH).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let metrics = hyper::body::to_bytes(metrics.into_body()).await.unwrap();
        assert!(
            String::from_utf8(metrics.to_vec())
                .unwrap()
                .contains("native_br_packed_reader_scanned_shards_total")
        );

        drop(sender);
        connection.await.unwrap().unwrap();
        server.abort();
        let _ = server.await;

        // InMemFs owns a runtime that must be dropped outside async context.
        tokio::task::spawn_blocking(move || drop(fixture))
            .await
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failed_scan_returns_meaningful_trailers() {
        let fixture = test_server(true);
        let response = handle_request(fixture.clone(), scan_request())
            .await
            .unwrap();
        let (data, trailers) = read_scan_response(response).await;
        assert!(data.is_empty());
        assert_eq!(
            trailers.get(SCAN_STATUS_TRAILER).unwrap(),
            SCAN_STATUS_FAILED
        );
        let encoded_error = trailers.get(SCAN_ERROR_TRAILER).unwrap().to_str().unwrap();
        let encoded_parameter = format!("error={encoded_error}");
        let error = url::form_urlencoded::parse(encoded_parameter.as_bytes())
            .next()
            .unwrap()
            .1
            .into_owned();
        assert!(error.contains("no object key for file 99"), "{error}");

        // InMemFs owns a runtime that must be dropped outside async context.
        tokio::task::spawn_blocking(move || drop(fixture))
            .await
            .unwrap();
    }
}
