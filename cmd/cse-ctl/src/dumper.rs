// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    convert::Infallible,
    error::Error,
    fs,
    io::{self, Write},
    os::unix::fs::{FileTypeExt, MetadataExt},
    path::{Component, Path, PathBuf},
    sync::Arc,
};

use bytes::Bytes;
use clap::Args;
use cloud_encryption::{MasterKey, MasterKeyConfig};
use engine_traits::GetObjectOptions;
use hyper::{
    Body, Method, Request, Response, StatusCode,
    header::{CONTENT_TYPE, HeaderValue, TRAILER},
    server::conn::Http,
    service::service_fn,
};
use kvengine::dfs::{DFSConfig, Dfs, new_dfs_from_config};
use kvenginepb::PackedBackup;
use native_br::packed_reader::{
    DEFAULT_PACKED_SCAN_CONCURRENCY, PackedBackupReader, PackedScan, PackedScanBatch,
    PackedScanPool,
};
use protobuf::Message;
use tokio::net::UnixListener;

#[path = "dumper_observability.rs"]
mod observability;

use observability::{DumperPerfContext, DumperPerfStep};

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

#[derive(Args)]
/// Serve raw KV scans from one packed backup over an HTTP/2 Unix socket.
pub struct DumperArgs {
    /// Packed backup metadata path as
    /// `<bucket-or-container>/<meta-object-key>`. Configure DFS through the
    /// DFS_* environment variables.
    #[clap(long)]
    pub metadata_url: String,

    /// Listen for HTTP/2 requests on this Unix socket.
    #[clap(long)]
    pub unix_socket: PathBuf,

    /// Decrypt legacy-encrypted content using the CSE_MASTER_KEY_* environment
    /// configuration.
    #[clap(long)]
    pub legacy_encryption: bool,

    /// Maximum number of packed shards scanned concurrently. Each active
    /// shard owns one snapshot, so lower this value to reduce peak memory.
    #[clap(long, default_value_t = DEFAULT_PACKED_SCAN_CONCURRENCY)]
    pub scan_concurrency: usize,
}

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

#[derive(Clone)]
/// An HTTP/2 service that scans one packed backup over a Unix socket.
pub struct DumperService {
    reader: PackedBackupReader,
    scan_pool: PackedScanPool,
}

impl DumperService {
    /// Create a service backed by an initialized packed reader and scan pool.
    pub fn new(reader: PackedBackupReader, scan_pool: PackedScanPool) -> Self {
        Self { reader, scan_pool }
    }

    /// Bind `socket_path` and serve requests until the returned future stops.
    pub async fn serve_unix_socket(self: Arc<Self>, socket_path: PathBuf) -> Result<()> {
        let (listener, _socket_path_guard) = bind_unix_socket(&socket_path)?;
        serve_listener(listener, self).await
    }
}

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
/// Serve packed-backup ranges as repeated
/// `(u32_le key_len, u32_le value_len, key, value)` frames.
pub fn execute_dumper(args: DumperArgs) -> Result<()> {
    let mut perf = DumperPerfContext::new();
    let service = initialize_service(&args, &mut perf)?;
    perf.emit();

    let service = Arc::new(service);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .thread_name("packed-http")
        .enable_all()
        .build()?;
    runtime.block_on(async {
        tokio::select! {
            result = service.clone().serve_unix_socket(args.unix_socket.clone()) => result,
            result = shutdown_signal() => result.map_err(Into::into),
        }
    })
}

async fn shutdown_signal() -> io::Result<()> {
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        _ = interrupt.recv() => Ok(()),
        _ = terminate.recv() => Ok(()),
    }
}

fn initialize_service(args: &DumperArgs, perf: &mut DumperPerfContext) -> Result<DumperService> {
    if args.scan_concurrency == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--scan-concurrency must be greater than zero",
        )
        .into());
    }
    let mut config = DFSConfig::default();
    config.override_from_env();
    config.read_only = true;
    let dfs = new_dfs_from_config(config);
    let metadata_key = metadata_object_key(&args.metadata_url, &dfs.get_storage_name())?;
    let (packed, manifest_bytes) = perf.measure(DumperPerfStep::Manifest, || {
        load_manifest(dfs.as_ref(), metadata_key)
    })?;
    perf.record_manifest(manifest_bytes);

    let legacy_master_key = perf.measure(DumperPerfStep::LegacyKey, || {
        load_legacy_master_key(dfs.as_ref(), args.legacy_encryption)
    })?;

    let reader = perf.measure(DumperPerfStep::Reader, || {
        PackedBackupReader::new(&packed, dfs, legacy_master_key)
    })?;
    let scan_pool = PackedScanPool::new(args.scan_concurrency)?;
    Ok(DumperService::new(reader, scan_pool))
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

async fn serve_listener(listener: UnixListener, service: Arc<DumperService>) -> Result<()> {
    loop {
        let (stream, _) = listener.accept().await?;
        let service = service.clone();
        tokio::spawn(async move {
            let connection = Http::new().http2_only(true).serve_connection(
                stream,
                service_fn(move |request| handle_request(service.clone(), request)),
            );
            if let Err(error) = connection.await {
                eprintln!("CSE packed HTTP/2 connection failed: {error}");
            }
        });
    }
}

async fn handle_request(
    service: Arc<DumperService>,
    request: Request<Body>,
) -> std::result::Result<Response<Body>, Infallible> {
    let response = match (request.method(), request.uri().path()) {
        (&Method::POST, SCAN_PATH) => handle_scan(service, request).await,
        (&Method::POST, SAMPLE_PATH) => handle_sample(service, request).await,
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
    service: Arc<DumperService>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    let body = hyper::body::to_bytes(request.into_body()).await?;
    let request: PackedScanRequest = serde_json::from_slice(&body)?;
    let (start_key, end_key) = decode_range(&request.start_key_hex, &request.end_key_hex)?;
    let scan = service
        .scan_pool
        .scan_range(&service.reader, &start_key, &end_key)?;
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
    service: Arc<DumperService>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    let body = hyper::body::to_bytes(request.into_body()).await?;
    let request: PackedScanRequest = serde_json::from_slice(&body)?;
    let (start_key, end_key) = decode_range(&request.start_key_hex, &request.end_key_hex)?;
    let ranges = service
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

fn load_legacy_master_key(dfs: &dyn Dfs, enabled: bool) -> Result<MasterKey> {
    if !enabled {
        return Ok(MasterKey::new(&[]));
    }
    let mut config = MasterKeyConfig::default();
    config.override_from_env();
    let master_key = dfs
        .get_runtime()
        .block_on(config.decrypt(true))
        .map_err(|err| io::Error::other(format!("decrypt legacy master key: {err}")))?;
    if !master_key.is_valid() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--legacy-encryption requires CSE_MASTER_KEY_* environment configuration",
        )
        .into());
    }
    Ok(master_key)
}

fn load_manifest(dfs: &dyn Dfs, metadata_key: &str) -> Result<(PackedBackup, usize)> {
    let data = dfs.get_runtime().block_on(dfs.get_object(
        metadata_key.to_owned(),
        metadata_key.to_owned(),
        GetObjectOptions::default(),
    ))?;
    let mut packed = PackedBackup::default();
    packed.merge_from_bytes(&data).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("decode packed backup metadata {metadata_key}: {err}"),
        )
    })?;
    Ok((packed, data.len()))
}

fn decode_range(start_key_hex: &str, end_key_hex: &str) -> Result<(Vec<u8>, Vec<u8>)> {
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

fn metadata_object_key<'a>(metadata_path: &'a str, storage_name: &str) -> Result<&'a str> {
    let is_relative_path = !metadata_path.is_empty()
        && !metadata_path.contains("://")
        && !metadata_path.contains('?')
        && !metadata_path.contains('#')
        && Path::new(metadata_path)
            .components()
            .all(|component| matches!(component, Component::Normal(_)));
    if !is_relative_path {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--metadata-url must use the relative path format \
             <bucket-or-container>/<meta-object-key>",
        )
        .into());
    }

    let Some((path_storage_name, object_key)) = metadata_path.split_once('/') else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--metadata-url must use the relative path format \
             <bucket-or-container>/<meta-object-key>",
        )
        .into());
    };
    if object_key.is_empty() || object_key.starts_with('/') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--metadata-url must contain a non-empty relative metadata object key",
        )
        .into());
    }
    if path_storage_name != storage_name {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "--metadata-url storage {path_storage_name:?} does not match configured DFS \
                 storage {storage_name:?}"
            ),
        )
        .into());
    }
    Ok(object_key)
}

#[cfg(test)]
mod tests {
    use api_version::ApiV2;
    use hyper::body::HttpBody;
    use kvengine::dfs::InMemFs;
    use kvenginepb::{ChangeSet, L0Create};
    use tokio::net::UnixStream;

    use super::*;

    fn test_service(with_missing_file: bool) -> Arc<DumperService> {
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
        Arc::new(DumperService::new(reader, PackedScanPool::new(2).unwrap()))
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
    fn metadata_url_uses_cloud_worker_exotic_path_format() {
        for (path, expected_key) in [
            ("bucket/backup.meta", "backup.meta"),
            (
                "bucket/prefix/packed_backup/backup.meta",
                "prefix/packed_backup/backup.meta",
            ),
        ] {
            assert_eq!(metadata_object_key(path, "bucket").unwrap(), expected_key);
        }
        for path in [
            "",
            "backup.meta",
            "/bucket/backup.meta",
            "bucket/",
            "bucket//backup.meta",
            "./bucket/backup.meta",
            "../bucket/backup.meta",
            "bucket/packed/../backup.meta",
            "s3://bucket/backup.meta",
            "https://localhost/bucket/backup.meta",
            "bucket/backup.meta?region=test",
            "bucket/backup.meta#fragment",
        ] {
            assert!(
                metadata_object_key(path, "bucket").is_err(),
                "accepted {path:?}"
            );
        }
        let error = metadata_object_key("other/backup.meta", "bucket").unwrap_err();
        assert!(
            error
                .to_string()
                .contains("does not match configured DFS storage")
        );
    }

    #[test]
    fn dumper_ranges_are_hex_encoded_non_empty_and_ordered() {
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

        let err = execute_dumper(DumperArgs {
            metadata_url: "bucket/backup.meta".to_owned(),
            unix_socket: PathBuf::from("/tmp/cse-packed-test.sock"),
            legacy_encryption: false,
            scan_concurrency: 0,
        })
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("--scan-concurrency must be greater than zero")
        );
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
        let server = tokio::spawn(serve_listener(listener, test_service(false)));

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
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failed_scan_returns_meaningful_trailers() {
        let response = handle_request(test_service(true), scan_request())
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
    }
}
