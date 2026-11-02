// Copyright 2026 PingCAP, Inc.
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

//! HTTP/2 server that exposes one packed backup over a Unix socket.

use std::{
    convert::Infallible,
    error::Error,
    fs, io,
    os::unix::fs::{FileTypeExt, MetadataExt},
    path::{Path, PathBuf},
    sync::Arc,
};

use futures::TryStreamExt;
use hyper::{
    Body, Method, Request, Response, StatusCode,
    header::{CONTENT_TYPE, HeaderValue},
    server::conn::Http,
    service::service_fn,
};
use tikv_util::worker_pool::WorkerPool;
use tokio::net::UnixListener;

use super::{PackedBackupReader, PackedScan};

type HttpResult<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

const DATA_PATH: &str = "/data";
const SHARDS_PATH: &str = "/shards";
const METRICS_PATH: &str = "/metrics";
const START_KEY_QUERY: &str = "start_key_hex";
const END_KEY_QUERY: &str = "end_key_hex";
const SCAN_CONTENT_TYPE: &str = "application/octet-stream";
const JSON_CONTENT_TYPE: &str = "application/json";
const PROMETHEUS_CONTENT_TYPE: &str = "text/plain; version=0.0.4";
const SCAN_STATUS_TRAILER: &str = "x-dumper-scan-status";
const SCAN_ERROR_TRAILER: &str = "x-dumper-scan-error";
const SCAN_STATUS_COMPLETE: &str = "complete";
const SCAN_STATUS_FAILED: &str = "failed";

#[derive(Serialize)]
struct PackedShardsResponse {
    ranges: Vec<PackedShardRange>,
}

#[derive(Serialize)]
struct PackedShardRange {
    start_key_hex: String,
    end_key_hex: String,
}

/// An HTTP/2 server that scans one packed backup over a Unix socket.
pub struct PackedReaderHttpServer {
    reader: PackedBackupReader,
    scan_workers: WorkerPool,
}

impl PackedReaderHttpServer {
    /// Create a server with a dedicated runtime for polling scan streams.
    /// `scan_concurrency` limits worker threads, not live shard snapshots.
    pub fn new(reader: PackedBackupReader, scan_concurrency: usize) -> io::Result<Self> {
        if scan_concurrency == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "packed scan concurrency must be greater than zero",
            ));
        }
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(scan_concurrency)
            .thread_name("packed-scan")
            .enable_all()
            .build()?;
        Ok(Self {
            reader,
            scan_workers: WorkerPool::from(runtime),
        })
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
            // Scan completion is carried in HTTP trailers, and hyper 0.14 only
            // writes response trailers for HTTP/2. Its HTTP/1.1 codec drops them
            // silently, which would let a client mistake a truncated scan for a
            // finished one, so reject HTTP/1.1 until trailers work there.
            let connection = Http::new().http2_only(true).serve_connection(
                stream,
                service_fn(move |request| handle_request(server.clone(), request)),
            );
            if let Err(error) = connection.await {
                eprintln!("CSE packed HTTP connection failed: {error}");
            }
        });
    }
}

async fn handle_request(
    server: Arc<PackedReaderHttpServer>,
    request: Request<Body>,
) -> std::result::Result<Response<Body>, Infallible> {
    let path = request.uri().path();
    let query = request.uri().query();
    let response = match (request.method(), path) {
        (&Method::GET, DATA_PATH) => handle_data(server, query).await,
        (&Method::GET, SHARDS_PATH) => handle_shards(server, query).await,
        (&Method::GET, METRICS_PATH) => Ok(metrics_response()),
        (_, DATA_PATH | SHARDS_PATH | METRICS_PATH) => Ok(text_response(
            StatusCode::METHOD_NOT_ALLOWED,
            "method not allowed",
        )),
        _ => Ok(text_response(StatusCode::NOT_FOUND, "not found")),
    }
    .unwrap_or_else(|error| text_response(StatusCode::BAD_REQUEST, &error.to_string()));
    Ok(response)
}

async fn handle_data(
    server: Arc<PackedReaderHttpServer>,
    query: Option<&str>,
) -> HttpResult<Response<Body>> {
    let (start_key, end_key) = decode_query_range(query)?;
    let scan = server.reader.scan_range(&start_key, &end_key)?;
    let (sender, body) = Body::channel();
    server.scan_workers.spawn(stream_scan(scan, sender));

    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, SCAN_CONTENT_TYPE)
        .body(body)?)
}

async fn handle_shards(
    server: Arc<PackedReaderHttpServer>,
    query: Option<&str>,
) -> HttpResult<Response<Body>> {
    let (start_key, end_key) = decode_query_range(query)?;
    let ranges = server
        .reader
        .shard_ranges(&start_key, &end_key)?
        .into_iter()
        .map(|range| PackedShardRange {
            start_key_hex: hex::encode(range.start),
            end_key_hex: hex::encode(range.end),
        })
        .collect();
    let body = serde_json::to_vec(&PackedShardsResponse { ranges })?;
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, JSON_CONTENT_TYPE)
        .body(Body::from(body))?)
}

async fn stream_scan(mut scan: PackedScan, mut sender: hyper::body::Sender) {
    loop {
        match scan.try_next().await {
            Ok(Some(batch)) => {
                if sender.send_data(batch.into_bytes()).await.is_err() {
                    return;
                }
            }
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

/// Decode the `start_key_hex` and `end_key_hex` query parameters.
fn decode_query_range(query: Option<&str>) -> HttpResult<(Vec<u8>, Vec<u8>)> {
    let mut start_key_hex = None;
    let mut end_key_hex = None;
    for (name, value) in url::form_urlencoded::parse(query.unwrap_or_default().as_bytes()) {
        match name.as_ref() {
            START_KEY_QUERY => start_key_hex = Some(value.into_owned()),
            END_KEY_QUERY => end_key_hex = Some(value.into_owned()),
            _ => {}
        }
    }
    let start_key_hex = start_key_hex.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "missing start_key_hex query parameter",
        )
    })?;
    let end_key_hex = end_key_hex.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "missing end_key_hex query parameter",
        )
    })?;
    decode_range(&start_key_hex, &end_key_hex)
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

#[cfg(test)]
mod tests {
    use api_version::ApiV2;
    use cloud_encryption::MasterKey;
    use hyper::body::HttpBody;
    use kvengine::dfs::InMemFs;
    use kvenginepb::{ChangeSet, L0Create, PackedBackup};
    use tokio::net::UnixStream;

    use super::{super::PackedReaderConfig, *};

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
                smallest: b"a".to_vec(),
                biggest: b"b".to_vec(),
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
        let reader = PackedBackupReader::new(
            &packed,
            Arc::new(InMemFs::new()),
            MasterKey::new(&[]),
            None,
            PackedReaderConfig::default(),
        )
        .unwrap();
        Arc::new(PackedReaderHttpServer::new(reader, 2).unwrap())
    }

    #[test]
    fn test_scan_runtime_rejects_zero_worker_threads() {
        let server = test_server(false);
        let error = PackedReaderHttpServer::new(server.reader.clone(), 0)
            .err()
            .expect("zero scan concurrency must be rejected");
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }

    fn data_request() -> Request<Body> {
        Request::get(format!("{DATA_PATH}?start_key_hex=61&end_key_hex=62"))
            .body(Body::empty())
            .unwrap()
    }

    fn shards_request() -> Request<Body> {
        Request::get(format!("{SHARDS_PATH}?start_key_hex=62&end_key_hex=64"))
            .body(Body::empty())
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

    #[test]
    fn packed_query_requires_both_hex_bounds() {
        assert_eq!(
            decode_query_range(Some("start_key_hex=6d&end_key_hex=6e")).unwrap(),
            (vec![b'm'], vec![b'n'])
        );
        for query in [
            None,
            Some("start_key_hex=6d"),
            Some("end_key_hex=6e"),
            Some("start_key_hex=&end_key_hex=6e"),
        ] {
            assert!(
                decode_query_range(query).is_err(),
                "accepted query {query:?}"
            );
        }
    }

    #[tokio::test]
    async fn non_get_method_is_rejected() {
        let fixture = test_server(false);
        let response = handle_request(
            fixture.clone(),
            Request::post(DATA_PATH).body(Body::empty()).unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);

        // InMemFs owns a runtime that must be dropped outside async context.
        tokio::task::spawn_blocking(move || drop(fixture))
            .await
            .unwrap();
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

        let first_scan = sender.send_request(data_request()).await.unwrap();
        let second_scan = sender.send_request(data_request()).await.unwrap();
        let metrics = sender
            .send_request(Request::get(METRICS_PATH).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let shards = sender.send_request(shards_request()).await.unwrap();

        let (first_scan, second_scan) = tokio::join!(
            read_scan_response(first_scan),
            read_scan_response(second_scan)
        );
        let (first_data, first_trailers) = first_scan;
        let (second_data, second_trailers) = second_scan;
        assert!(first_data.is_empty());
        assert!(second_data.is_empty());
        assert_eq!(
            first_trailers.get("x-dumper-scan-status").unwrap(),
            SCAN_STATUS_COMPLETE
        );
        assert_eq!(
            second_trailers.get("x-dumper-scan-status").unwrap(),
            SCAN_STATUS_COMPLETE
        );

        assert_eq!(metrics.status(), StatusCode::OK);
        let _ = hyper::body::to_bytes(metrics.into_body()).await.unwrap();
        assert_eq!(shards.status(), StatusCode::OK);
        assert_eq!(
            shards.headers().get(CONTENT_TYPE).unwrap(),
            JSON_CONTENT_TYPE
        );
        let shards = hyper::body::to_bytes(shards.into_body()).await.unwrap();
        assert_eq!(
            shards.as_ref(),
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
        let response = handle_request(fixture.clone(), data_request())
            .await
            .unwrap();
        let (data, trailers) = read_scan_response(response).await;
        assert!(data.is_empty());
        assert_eq!(
            trailers.get("x-dumper-scan-status").unwrap(),
            SCAN_STATUS_FAILED
        );
        let encoded_error = trailers
            .get("x-dumper-scan-error")
            .unwrap()
            .to_str()
            .unwrap();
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
