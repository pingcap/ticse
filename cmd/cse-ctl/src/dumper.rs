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
use url::Url;

#[path = "dumper_observability.rs"]
mod observability;

use observability::{DumperPerfContext, DumperPerfStep};

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

#[derive(Args)]
/// Serve raw KV scans from one packed backup over an HTTP/2 Unix socket.
pub struct DumperArgs {
    /// Exact packed backup metadata URL. S3 URLs accept endpoint, access-key,
    /// secret-access-key, and region query parameters.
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

struct PackedSource {
    config: DFSConfig,
    metadata_key: String,
}

#[derive(Deserialize)]
struct PackedScanRequest {
    start_key_hex: String,
    end_key_hex: String,
}

#[derive(Clone)]
struct DumperService {
    reader: PackedBackupReader,
    scan_pool: PackedScanPool,
}

const SCAN_PATH: &str = "/scan";
const METRICS_PATH: &str = "/metrics";
const SCAN_CONTENT_TYPE: &str = "application/octet-stream";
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
            result = serve_unix_socket(&args.unix_socket, service.clone()) => result,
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
    let source = parse_source(&args.metadata_url)?;

    let metadata_dfs = new_dfs_from_config(source.config.clone());
    let (packed, manifest_bytes) = perf.measure(DumperPerfStep::Manifest, || {
        load_manifest(metadata_dfs.as_ref(), &source.metadata_key)
    })?;
    perf.record_manifest(manifest_bytes);

    let legacy_master_key = perf.measure(DumperPerfStep::LegacyKey, || {
        load_legacy_master_key(metadata_dfs.as_ref(), args.legacy_encryption)
    })?;

    let mut content_config = source.config;
    if !packed.content_bucket.is_empty() {
        content_config.s3_bucket.clone_from(&packed.content_bucket);
    }
    let content_dfs = new_dfs_from_config(content_config);
    let reader = perf.measure(DumperPerfStep::Reader, || {
        PackedBackupReader::new(&packed, content_dfs, legacy_master_key)
    })?;
    let scan_pool = PackedScanPool::new(args.scan_concurrency)?;
    Ok(DumperService { reader, scan_pool })
}

async fn serve_unix_socket(socket_path: &Path, service: Arc<DumperService>) -> Result<()> {
    let (listener, _socket_path_guard) = bind_unix_socket(socket_path)?;
    serve_listener(listener, service).await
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
        (&Method::GET, METRICS_PATH) => Ok(metrics_response()),
        (_, SCAN_PATH | METRICS_PATH) => Ok(text_response(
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

async fn stream_scan(mut scan: PackedScan, mut sender: hyper::body::Sender) {
    loop {
        match scan.next_batch().await {
            Ok(Some(batch)) => match encode_batch(&batch) {
                Ok(data) => {
                    if sender.send_data(data).await.is_err() {
                        scan.cancel().await;
                        return;
                    }
                }
                Err(error) => {
                    scan.cancel().await;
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
        .block_on(config.decrypt())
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

fn parse_source(raw: &str) -> Result<PackedSource> {
    let url = Url::parse(raw).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid packed backup metadata URL: {err}"),
        )
    })?;
    let mut config = DFSConfig::default();
    config.override_from_env();
    config.read_only = true;

    let metadata_key = match url.scheme() {
        "s3" => {
            config.s3_bucket = required_host(&url, "S3 bucket")?.to_owned();
            trimmed_path(&url)?
        }
        "http" | "https" => {
            config.s3_endpoint = format!(
                "{}://{}",
                url.scheme(),
                required_host_with_port(&url, "object-store endpoint")?
            );
            let path = trimmed_path(&url)?;
            let (bucket, key) = path.split_once('/').ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "HTTP packed backup URL must include /<bucket>/<metadata-key>",
                )
            })?;
            config.s3_bucket = bucket.to_owned();
            key.to_owned()
        }
        scheme => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("unsupported packed backup URL scheme {scheme:?}"),
            )
            .into());
        }
    };

    if !url.username().is_empty() {
        config.s3_key_id = url.username().to_owned();
    }
    if let Some(password) = url.password() {
        config.s3_secret_key = password.to_owned();
    }
    for (name, value) in url.query_pairs() {
        match name.as_ref() {
            "endpoint" => config.s3_endpoint = value.into_owned(),
            "access-key" => config.s3_key_id = value.into_owned(),
            "secret-access-key" => config.s3_secret_key = value.into_owned(),
            "region" => config.s3_region = value.into_owned(),
            // Accepted for compatibility with TiDB object-store URLs. CSE
            // infers path style from endpoints with an explicit port.
            "force-path-style" => {}
            _ => {}
        }
    }
    if config.s3_region.is_empty() {
        config.s3_region = "us-east-1".to_owned();
    }
    Ok(PackedSource {
        config,
        metadata_key,
    })
}

fn required_host<'a>(url: &'a Url, description: &str) -> Result<&'a str> {
    url.host_str().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("packed backup URL has no {description}"),
        )
        .into()
    })
}

fn required_host_with_port(url: &Url, description: &str) -> Result<String> {
    let host = required_host(url, description)?;
    Ok(match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    })
}

fn trimmed_path(url: &Url) -> Result<String> {
    let path = url.path().trim_matches('/');
    if path.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "packed backup URL does not name a metadata object",
        )
        .into());
    }
    Ok(path.to_owned())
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
        snapshot.outer_end = end;
        if with_missing_file {
            snapshot.l0_creates.push(L0Create {
                id: 99,
                size: 1,
                ..Default::default()
            });
        }

        let mut packed = PackedBackup::default();
        packed.keyspace_id = keyspace_id;
        packed.backup_ts = 10;
        packed.shards.push(shard);
        let reader =
            PackedBackupReader::new(&packed, Arc::new(InMemFs::new()), MasterKey::new(&[]))
                .unwrap();
        Arc::new(DumperService {
            reader,
            scan_pool: PackedScanPool::new(2).unwrap(),
        })
    }

    fn scan_request() -> Request<Body> {
        Request::post(SCAN_PATH)
            .body(Body::from(r#"{"start_key_hex":"61","end_key_hex":"62"}"#))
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
    fn metadata_urls_map_to_read_only_dfs_sources() {
        let cases = [
            (
                "s3://bucket/path/to/meta?endpoint=http%3A%2F%2Flocalhost%3A9000&access-key=user&secret-access-key=pass&region=test",
                "bucket",
                "path/to/meta",
                "http://localhost:9000",
                "user",
                "pass",
            ),
            (
                "http://user:pass@localhost:9000/bucket/path/to/meta",
                "bucket",
                "path/to/meta",
                "http://localhost:9000",
                "user",
                "pass",
            ),
        ];
        for (raw, bucket, key, endpoint, access_key, secret_key) in cases {
            let source = parse_source(raw).unwrap();
            assert!(source.config.read_only);
            assert_eq!(source.config.s3_bucket, bucket);
            assert_eq!(source.metadata_key, key);
            assert_eq!(source.config.s3_endpoint, endpoint);
            assert_eq!(source.config.s3_key_id, access_key);
            assert_eq!(source.config.s3_secret_key, secret_key);
        }
        assert!(parse_source("file:///tmp/packed.meta").is_err());
        assert!(parse_source("http://localhost:9000/bucket").is_err());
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
            metadata_url: "s3://bucket/backup.meta".to_owned(),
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
