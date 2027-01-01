// Copyright 2023 PingCAP, Inc.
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
// TODO(iosmanthus): introduce TLS support for the whole integration test.

use std::{
    convert::TryFrom,
    error::Error as StdError,
    fmt, fs,
    future::{Future, poll_fn},
    io,
    pin::Pin,
    result::Result as StdResult,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, SystemTime},
};

use bstr::ByteSlice;
use bytes::Bytes;
use futures_util::{StreamExt, TryFutureExt, ready};
use http::{Method, Request, StatusCode, Version};
use http_body::Frame;
use http_body_util::{BodyStream, StreamBody};
use hyper::{
    Body, Uri,
    client::HttpConnector,
    server::conn::{AddrIncoming, AddrStream},
};
use hyper_rustls::HttpsConnector;
use hyper_util::{client::legacy::Client as Hyper1Client, rt::TokioExecutor};
use rustls::{
    ServerConnection, SignatureScheme,
    client::ResolvesClientCert,
    crypto::ring::sign::any_supported_type,
    pki_types::{CertificateDer, PrivateKeyDer},
    server::{ClientHello, ResolvesServerCert, WebPkiClientVerifier},
    sign::CertifiedKey,
};
use tikv_util::{Either, box_err, debug, error, time::Instant};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use x509_parser::{certificate::X509Certificate, parse_x509_certificate};

use crate::{
    SecurityConfig, SecurityManager, match_peer_names, metrics::HYPER_RELOAD_CERT_COUNTER,
};

type Hyper1HttpConnector = hyper_util::client::legacy::connect::HttpConnector;
type Hyper1HttpsConnector = HttpsConnector<Hyper1HttpConnector>;
type Hyper1Body = StreamBody<futures_util::stream::BoxStream<'static, Result<Frame<Bytes>>>>;
type Hyper1HttpsClient = Hyper1Client<Hyper1HttpsConnector, Hyper1Body>;
type ResponseFuture = Pin<Box<dyn Future<Output = Result<hyper::Response<Body>>> + Send>>;

#[derive(Clone, Copy, Default)]
/// Options supported by both the hyper 0.14 HTTP client path and the hyper 1
/// HTTPS client path.
pub struct HttpClientOptions {
    pool_max_idle_per_host: Option<usize>,
    connect_timeout: Option<Duration>,
    tcp_keepalive: Option<Duration>,
}

impl HttpClientOptions {
    /// Sets the maximum idle connections per host kept in the pool.
    pub fn pool_max_idle_per_host(mut self, max_idle: usize) -> Self {
        self.pool_max_idle_per_host = Some(max_idle);
        self
    }

    /// Bounds the TCP connect, shared among the resolved addresses so that one
    /// dead address cannot use it up. Name resolution and the TLS handshake
    /// are not included, see [`HttpClient::request_unless_cancelled`].
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = Some(timeout);
        self
    }

    /// Enables TCP keepalive after `idle`. The probe interval and count stay at
    /// the system defaults, because hyper 0.14 cannot set them for HTTP.
    pub fn tcp_keepalive(mut self, idle: Duration) -> Self {
        self.tcp_keepalive = Some(idle);
        self
    }

    fn build_http_client(&self) -> hyper::Client<HttpConnector> {
        let mut builder = hyper::Client::builder();
        if let Some(max_idle) = self.pool_max_idle_per_host {
            builder.pool_max_idle_per_host(max_idle);
        }
        let mut connector = HttpConnector::new();
        connector.set_connect_timeout(self.connect_timeout);
        connector.set_keepalive(self.tcp_keepalive);
        builder.build(connector)
    }

    fn build_hyper1_client(&self, connector: Hyper1HttpsConnector) -> Hyper1HttpsClient {
        let mut builder = Hyper1Client::builder(TokioExecutor::new());
        if let Some(max_idle) = self.pool_max_idle_per_host {
            builder.pool_max_idle_per_host(max_idle);
        }
        builder.build(connector)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("HTTP error: {0}:{1}")]
    Http(StatusCode, String),
    #[error("request timeout: {0}")]
    Timeout(String),
    #[error(transparent)]
    Hyper(#[from] hyper::Error),
    #[error("HTTP client error: {0}")]
    HyperUtil(#[from] hyper_util::client::legacy::Error),
    #[error("HTTP compatibility error: {0}")]
    Compatibility(String),
    #[error(transparent)]
    InvalidUri(#[from] http::uri::InvalidUri),
    #[error(transparent)]
    Tls(#[from] rustls::Error),
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Other(#[from] Box<dyn StdError + Sync + Send>),
}

impl Error {
    /// Whether the connect ended because the host gave no answer: it timed out,
    /// by [`HttpClientOptions`] or by the system, or found no route. A refused
    /// connection is an answer.
    pub fn is_unreachable(&self) -> bool {
        let is_connect = match self {
            Error::Hyper(err) => err.is_connect(),
            Error::HyperUtil(err) => err.is_connect(),
            _ => false,
        };
        let mut source = self.source().filter(|_| is_connect);
        while let Some(err) = source {
            if let Some(err) = err.downcast_ref::<io::Error>() {
                return matches!(
                    err.kind(),
                    io::ErrorKind::TimedOut
                        | io::ErrorKind::HostUnreachable
                        | io::ErrorKind::NetworkUnreachable
                );
            }
            source = err.source();
        }
        false
    }
}

pub type Result<T> = std::result::Result<T, Error>;

impl SecurityManager {
    /// Builds an HTTP acceptor with optional, verified client certificates.
    /// HTTP handlers must authorize protected requests using the peer identity.
    pub fn acceptor(&self, incoming: AddrIncoming) -> Result<Either<AddrIncoming, TlsAcceptor>> {
        if self.cfg.ca_path.is_empty() {
            Ok(Either::Left(incoming))
        } else {
            Ok(Either::Right(self.tls_acceptor(incoming)?))
        }
    }

    pub fn build_uri<T: AsRef<str>>(&self, rest: T) -> Result<Uri> {
        let scheme = if self.cfg.ca_path.is_empty() {
            "http"
        } else {
            "https"
        };
        Ok(Uri::try_from(format!("{}://{}", scheme, rest.as_ref()))?)
    }

    fn tls_acceptor(&self, incoming: AddrIncoming) -> Result<TlsAcceptor> {
        let ca = load_root_store(&self.cfg.ca_path)?;
        let cert_resolver = ReloadWhenChanged::new(self.cfg.clone())?;

        let provider = rustls_crypto_provider();
        let client_verifier =
            WebPkiClientVerifier::builder_with_provider(Arc::new(ca), provider.clone())
                .allow_unauthenticated()
                .build()
                .map_err(|e| {
                    Error::Other(box_err!("failed to build client cert verifier: {}", e))
                })?;
        let tls_config = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .with_client_cert_verifier(client_verifier)
            .with_cert_resolver(cert_resolver);

        let mut tls_config = tls_config;
        // Match the HTTP/1-only status and worker listeners on both transports.
        tls_config.alpn_protocols = vec![b"http/1.1".to_vec()];
        let acceptor = TlsAcceptor::new(incoming, tls_config);

        Ok(acceptor)
    }

    pub fn http_client(&self, client_builder: hyper::client::Builder) -> Result<HttpClient> {
        if self.cfg.ca_path.is_empty() {
            Ok(HttpClient::Http(client_builder.build_http()))
        } else {
            self.http_client_with_options(HttpClientOptions::default())
        }
    }

    /// Builds an HTTP client with options that are preserved across HTTP and
    /// HTTPS modes.
    pub fn http_client_with_options(&self, options: HttpClientOptions) -> Result<HttpClient> {
        if self.cfg.ca_path.is_empty() {
            Ok(HttpClient::Http(options.build_http_client()))
        } else {
            let ca = load_root_store(&self.cfg.ca_path)?;
            let cert_resolver = ReloadWhenChanged::new(self.cfg.clone())?;
            let tls_config = rustls::ClientConfig::builder_with_provider(rustls_crypto_provider())
                .with_safe_default_protocol_versions()?
                .with_root_certificates(ca)
                .with_client_cert_resolver(cert_resolver);

            let mut http = Hyper1HttpConnector::new();
            // The TLS connector enforces the scheme.
            http.enforce_http(false);
            http.set_connect_timeout(options.connect_timeout);
            http.set_keepalive(options.tcp_keepalive);
            let connector = hyper_rustls::HttpsConnectorBuilder::new()
                .with_tls_config(tls_config)
                .https_only()
                .enable_http1()
                .wrap_connector(http);
            let client = options.build_hyper1_client(connector);
            Ok(HttpClient::Https(client))
        }
    }
}

pub struct TlsAcceptor {
    incoming: AddrIncoming,
    config: Arc<rustls::ServerConfig>,
}

impl TlsAcceptor {
    fn new(incoming: AddrIncoming, config: rustls::ServerConfig) -> Self {
        Self {
            incoming,
            config: Arc::new(config),
        }
    }
}

impl hyper::server::accept::Accept for TlsAcceptor {
    type Conn = TlsStream<hyper::server::conn::AddrStream>;
    type Error = io::Error;

    fn poll_accept(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<Self::Conn, Self::Error>>> {
        match Pin::new(&mut self.incoming).poll_accept(cx) {
            Poll::Ready(Some(Ok(stream))) => {
                Poll::Ready(Some(Ok(TlsStream::new(stream, self.config.clone()))))
            }
            Poll::Ready(Some(Err(err))) => Poll::Ready(Some(Err(err))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Peer identity shared with HTTP services created before the TLS handshake.
#[derive(Clone, Default)]
pub struct TlsPeerIdentity {
    certificate: Arc<OnceLock<Option<PeerCertificate>>>,
}

struct PeerCertificate {
    common_name: Option<String>,
}

impl TlsPeerIdentity {
    /// Returns whether the peer presented a certificate verified by the TLS
    /// handshake. A pending handshake or absent certificate yields `false`.
    pub fn is_authenticated(&self) -> bool {
        self.certificate.get().is_some_and(Option::is_some)
    }

    /// Returns the verified peer's subject CN after the handshake completes.
    /// A pending handshake, absent certificate, or unsupported CN yields
    /// `None`.
    pub fn common_name(&self) -> Option<&str> {
        self.certificate.get()?.as_ref()?.common_name.as_deref()
    }

    fn set_from_connection(&self, connection: &ServerConnection) {
        self.certificate.get_or_init(|| {
            let cert = connection.peer_certificates()?.first()?;
            let common_name = parse_x509_certificate(cert.as_ref())
                .ok()
                .and_then(|(_, cert)| certificate_common_name(&cert).map(str::to_owned));
            Some(PeerCertificate { common_name })
        });
    }
}

/// Captures peer identity before Hyper drives the lazy TLS handshake.
pub trait HttpServerConnection {
    /// Returns a shared TLS identity for per-request authentication and CN
    /// checks.
    fn peer_identity(&self) -> Option<TlsPeerIdentity>;
}

impl HttpServerConnection for TlsStream<AddrStream> {
    fn peer_identity(&self) -> Option<TlsPeerIdentity> {
        Some(TlsStream::peer_identity(self))
    }
}

impl HttpServerConnection for AddrStream {
    fn peer_identity(&self) -> Option<TlsPeerIdentity> {
        None
    }
}

/// Requires a trusted client certificate and enforces the optional CN allowlist
/// when TLS is enabled. HTTP handlers may exempt their public routes.
pub fn is_http_client_authorized(
    config: &SecurityConfig,
    peer_identity: Option<&TlsPeerIdentity>,
) -> bool {
    if config.ca_path.is_empty() {
        return true;
    }
    let Some(identity) = peer_identity.filter(|identity| identity.is_authenticated()) else {
        return false;
    };
    config.cert_allowed_cn.is_empty()
        || identity
            .common_name()
            .is_some_and(|cn| match_peer_names(&config.cert_allowed_cn, cn))
}

fn certificate_common_name<'a>(cert: &'a X509Certificate<'_>) -> Option<&'a str> {
    // Supported client certificates, including renewals, must encode CNs as
    // UTF8String or PrintableString. `as_str()` does not decode legacy
    // DirectoryString encodings (BMPString, TeletexString, UniversalString),
    // so they are rejected even when the CN text would match the allowlist.
    cert.subject()
        .iter_common_name()
        .next()
        .and_then(|cn| cn.as_str().ok())
}

pub struct TlsStream<S> {
    state: TlsStreamState<S>,
    peer_identity: TlsPeerIdentity,
}

enum TlsStreamState<S> {
    Handshaking(tokio_rustls::Accept<S>),
    Streaming(tokio_rustls::server::TlsStream<S>),
}

impl<S> TlsStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    fn new(stream: S, config: Arc<rustls::ServerConfig>) -> Self {
        let accept = tokio_rustls::TlsAcceptor::from(config).accept(stream);
        Self {
            state: TlsStreamState::Handshaking(accept),
            peer_identity: TlsPeerIdentity::default(),
        }
    }

    /// Returns the TLS connection's shared identity for per-request client
    /// authentication and CN checks.
    /// The handle is available before the first read or write and is populated
    /// only after the lazy handshake completes.
    pub fn peer_identity(&self) -> TlsPeerIdentity {
        self.peer_identity.clone()
    }

    /// Returns the underlying TCP stream when it is still available.
    pub fn io(&self) -> Option<&S> {
        match &self.state {
            TlsStreamState::Handshaking(accept) => accept.get_ref(),
            TlsStreamState::Streaming(stream) => Some(stream.get_ref().0),
        }
    }

    /// Returns the negotiated TLS connection after the handshake has completed.
    pub fn connection(&self) -> Option<&ServerConnection> {
        match &self.state {
            TlsStreamState::Handshaking(_) => None,
            TlsStreamState::Streaming(stream) => Some(stream.get_ref().1),
        }
    }
}

impl<S> AsyncRead for TlsStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let accept = match &mut this.state {
            TlsStreamState::Handshaking(accept) => accept,
            TlsStreamState::Streaming(stream) => return Pin::new(stream).poll_read(cx, buf),
        };

        let mut stream = ready!(Pin::new(accept).poll(cx))?;
        this.peer_identity.set_from_connection(stream.get_ref().1);
        let result = Pin::new(&mut stream).poll_read(cx, buf);
        this.state = TlsStreamState::Streaming(stream);
        result
    }
}

impl<S> AsyncWrite for TlsStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let accept = match &mut this.state {
            TlsStreamState::Handshaking(accept) => accept,
            TlsStreamState::Streaming(stream) => return Pin::new(stream).poll_write(cx, buf),
        };

        let mut stream = ready!(Pin::new(accept).poll(cx))?;
        this.peer_identity.set_from_connection(stream.get_ref().1);
        let result = Pin::new(&mut stream).poll_write(cx, buf);
        this.state = TlsStreamState::Streaming(stream);
        result
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut self.state {
            TlsStreamState::Handshaking(_) => Poll::Ready(Ok(())),
            TlsStreamState::Streaming(stream) => Pin::new(stream).poll_flush(cx),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut self.state {
            TlsStreamState::Handshaking(_) => Poll::Ready(Ok(())),
            TlsStreamState::Streaming(stream) => Pin::new(stream).poll_shutdown(cx),
        }
    }
}

struct ReloadWhenChanged {
    cfg: Arc<SecurityConfig>,
    latest: Mutex<CertState>,
}

impl fmt::Debug for ReloadWhenChanged {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReloadWhenChanged").finish_non_exhaustive()
    }
}

struct CertState {
    key: Arc<CertifiedKey>,
    atime: SystemTime,
    mtime: SystemTime,
}

#[derive(Debug)]
enum CertType {
    Server,
    Client,
}

impl ReloadWhenChanged {
    fn new(cfg: Arc<SecurityConfig>) -> StdResult<Arc<Self>, Box<dyn StdError + Sync + Send>> {
        let mtime = fs::metadata(&cfg.cert_path)?.modified()?;
        Ok(Arc::new(Self {
            cfg: cfg.clone(),
            latest: Mutex::new(CertState {
                key: Self::load_certified_key(&cfg)?,
                atime: SystemTime::now(),
                mtime,
            }),
        }))
    }

    fn load_certified_key(
        cfg: &SecurityConfig,
    ) -> std::result::Result<Arc<CertifiedKey>, Box<dyn StdError + Sync + Send>> {
        let cert = load_certs(&cfg.cert_path)?;
        let key = load_key(&cfg.key_path)?;
        Ok(Arc::new(CertifiedKey::new(cert, any_supported_type(&key)?)))
    }

    fn resolve_impl(&self, cert_type: CertType) -> Arc<CertifiedKey> {
        let mut latest = self.latest.lock().unwrap();
        let old_key = latest.key.clone();
        if SystemTime::now()
            .duration_since(latest.atime)
            .unwrap_or_default()
            < self.cfg.cert_reload_interval.0
        {
            return old_key;
        }

        // Update the access time of the cert state.
        latest.atime = SystemTime::now();
        let mut mtime = Some(latest.mtime);
        match self.cfg.is_modified(&mut mtime) {
            Ok(false) => {
                return old_key;
            }
            Err(e) => {
                HYPER_RELOAD_CERT_COUNTER
                    .with_label_values(&["fail", &format!("{:?}", cert_type)])
                    .inc();
                error!( "fail to check mtime of certificates"; "err"=>?e, "cert_type"=>?cert_type);
                return old_key;
            }
            _ => {}
        }

        match Self::load_certified_key(&self.cfg) {
            Ok(new_key) => {
                latest.key = new_key;
                latest.mtime = mtime.unwrap();
                HYPER_RELOAD_CERT_COUNTER
                    .with_label_values(&["success", &format!("{:?}", cert_type)])
                    .inc();
                latest.key.clone()
            }
            Err(e) => {
                HYPER_RELOAD_CERT_COUNTER
                    .with_label_values(&["fail", &format!("{:?}", cert_type)])
                    .inc();
                error!("fail to load certificates";"err"=>?e,"cert_type"=>?cert_type);
                old_key
            }
        }
    }
}

impl ResolvesServerCert for ReloadWhenChanged {
    fn resolve(&self, _: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(self.resolve_impl(CertType::Server))
    }
}

impl ResolvesClientCert for ReloadWhenChanged {
    fn resolve(
        &self,
        _acceptable_issuers: &[&[u8]],
        _sigschemes: &[SignatureScheme],
    ) -> Option<Arc<CertifiedKey>> {
        Some(self.resolve_impl(CertType::Client))
    }

    fn has_certs(&self) -> bool {
        true
    }
}

fn error<E>(err: E) -> io::Error
where
    E: Into<Box<dyn StdError + Send + Sync>>,
{
    io::Error::other(err)
}

fn load_certs(filename: &str) -> io::Result<Vec<CertificateDer<'static>>> {
    let certfile = fs::File::open(filename)?;
    let mut reader = io::BufReader::new(certfile);
    rustls_pemfile::certs(&mut reader).collect()
}

fn load_key(filename: &str) -> io::Result<PrivateKeyDer<'static>> {
    let keyfile = fs::File::open(filename)?;
    let mut reader = io::BufReader::new(keyfile);
    rustls_pemfile::private_key(&mut reader)?.ok_or_else(|| error("no private keys found"))
}

fn load_root_store(filename: &str) -> io::Result<rustls::RootCertStore> {
    let ca_certs = load_certs(filename)?;
    let mut store = rustls::RootCertStore::empty();
    for cert in ca_certs {
        store.add(cert).map_err(error)?;
    }
    Ok(store)
}

fn rustls_crypto_provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

fn map_http1_version(version: Version) -> http1::Version {
    match version {
        Version::HTTP_09 => http1::Version::HTTP_09,
        Version::HTTP_10 => http1::Version::HTTP_10,
        Version::HTTP_11 => http1::Version::HTTP_11,
        Version::HTTP_2 => http1::Version::HTTP_2,
        Version::HTTP_3 => http1::Version::HTTP_3,
        _ => http1::Version::HTTP_11,
    }
}

fn map_hyper_version(version: http1::Version) -> Version {
    match version {
        http1::Version::HTTP_09 => Version::HTTP_09,
        http1::Version::HTTP_10 => Version::HTTP_10,
        http1::Version::HTTP_11 => Version::HTTP_11,
        http1::Version::HTTP_2 => Version::HTTP_2,
        http1::Version::HTTP_3 => Version::HTTP_3,
        _ => Version::HTTP_11,
    }
}

fn convert_request(req: hyper::Request<Body>) -> Result<http1::Request<Hyper1Body>> {
    let (parts, body) = req.into_parts();
    let method = http1::Method::from_bytes(parts.method.as_str().as_bytes())
        .map_err(|err| Error::Compatibility(format!("invalid method: {err}")))?;
    let uri = parts
        .uri
        .to_string()
        .parse::<http1::Uri>()
        .map_err(|err| Error::Compatibility(format!("invalid URI: {err}")))?;

    let mut builder = http1::Request::builder()
        .method(method)
        .uri(uri)
        .version(map_http1_version(parts.version));
    for (name, value) in parts.headers.iter() {
        let name = http1::header::HeaderName::from_bytes(name.as_str().as_bytes())
            .map_err(|err| Error::Compatibility(format!("invalid header name: {err}")))?;
        let value = http1::HeaderValue::from_bytes(value.as_bytes())
            .map_err(|err| Error::Compatibility(format!("invalid header value: {err}")))?;
        builder = builder.header(name, value);
    }

    // StreamBody loses the byte size hint, so preserve known framing first.
    if !parts.headers.contains_key(http::header::CONTENT_LENGTH)
        && !parts.headers.contains_key(http::header::TRANSFER_ENCODING)
    {
        if let Some(length) = hyper::body::HttpBody::size_hint(&body).exact() {
            builder = builder.header(http1::header::CONTENT_LENGTH, length);
        }
    }
    let body = StreamBody::new(
        body.map(|chunk| chunk.map(Frame::data).map_err(Error::Hyper))
            .boxed(),
    );
    builder
        .body(body)
        .map_err(|err| Error::Compatibility(format!("failed to build request: {err}")))
}

fn convert_headers(headers: &http1::HeaderMap, target: &mut http::HeaderMap) -> Result<()> {
    for (name, value) in headers.iter() {
        let name = http::header::HeaderName::from_bytes(name.as_str().as_bytes())
            .map_err(|err| Error::Compatibility(format!("invalid response header name: {err}")))?;
        let value = http::HeaderValue::from_bytes(value.as_bytes())
            .map_err(|err| Error::Compatibility(format!("invalid response header value: {err}")))?;
        target.append(name, value);
    }
    Ok(())
}

fn convert_response(
    resp: http1::Response<hyper1::body::Incoming>,
) -> Result<hyper::Response<Body>> {
    let (parts, body) = resp.into_parts();
    let status = StatusCode::from_u16(parts.status.as_u16())
        .map_err(|err| Error::Compatibility(format!("invalid response status: {err}")))?;
    let hyper_body = convert_body(body);

    let mut builder = hyper::Response::builder()
        .status(status)
        .version(map_hyper_version(parts.version));
    let headers = builder
        .headers_mut()
        .ok_or_else(|| Error::Compatibility("missing response headers".to_owned()))?;
    convert_headers(&parts.headers, headers)?;
    builder
        .body(hyper_body)
        .map_err(|err| Error::Compatibility(format!("failed to build response: {err}")))
}

fn convert_body<B>(body: B) -> Body
where
    B: http_body::Body<Data = Bytes, Error = hyper1::Error> + Send + Unpin + 'static,
{
    // Lazily bridge the hyper 1.x body into a hyper 0.14 Body, mirroring
    // convert_request. No detached task, so dropping the consumer drops the
    // upstream body and releases the connection.
    Body::wrap_stream(
        BodyStream::new(body)
            .filter_map(|frame| async move {
                match frame {
                    Ok(frame) => frame.into_data().ok().map(Ok),
                    Err(e) => Some(Err(e)),
                }
            })
            .boxed(),
    )
}

#[derive(Clone)]
pub enum HttpClient {
    Http(hyper::Client<HttpConnector>),
    Https(Hyper1HttpsClient),
}

impl HttpClient {
    pub fn get(&self, uri: Uri) -> ResponseFuture {
        match self {
            HttpClient::Http(client) => {
                let client = client.clone();
                Box::pin(async move { Ok(client.get(uri).await?) })
            }
            HttpClient::Https(_) => {
                let req = hyper::Request::builder()
                    .method(Method::GET)
                    .uri(uri)
                    .body(Body::empty())
                    .unwrap();
                self.request(req)
            }
        }
    }

    pub fn request(&self, req: hyper::http::Request<hyper::Body>) -> ResponseFuture {
        match self {
            HttpClient::Http(client) => {
                let client = client.clone();
                Box::pin(async move { Ok(client.request(req).await?) })
            }
            HttpClient::Https(client) => {
                let client = client.clone();
                Box::pin(async move {
                    let req = convert_request(req)?;
                    let resp = client.request(req).await?;
                    convert_response(resp)
                })
            }
        }
    }

    /// Sends `req`, or returns the output of `cancelled` as the outer error if
    /// it completes before the request gets a connection, which includes name
    /// resolution and the TLS handshake. A connected request calls
    /// `on_connected` and runs to completion, since the server may already be
    /// working on it. `on_connected` also runs if the connected request fails
    /// at once.
    pub async fn request_unless_cancelled<C>(
        &self,
        mut req: hyper::Request<Body>,
        cancelled: impl Future<Output = C>,
        on_connected: impl FnOnce(),
    ) -> StdResult<Result<hyper::Response<Body>>, C> {
        match self {
            HttpClient::Http(client) => {
                let connection = hyper::client::connect::capture_connection(&mut req);
                let response = client.request(req).map_err(Error::Hyper);
                let is_connected = || connection.connection_metadata().is_some();
                cancel_before_connected(response, cancelled, is_connected, on_connected).await
            }
            HttpClient::Https(client) => {
                let mut req = match convert_request(req) {
                    Ok(req) => req,
                    Err(err) => return Ok(Err(err)),
                };
                let connection = hyper_util::client::legacy::connect::capture_connection(&mut req);
                let response = async { convert_response(client.request(req).await?) };
                let is_connected = || connection.connection_metadata().is_some();
                cancel_before_connected(response, cancelled, is_connected, on_connected).await
            }
        }
    }
}

/// Hyper records the connection in the same poll that starts sending the
/// request, so checking right after each poll of `response` is exact. Polling
/// `cancelled` first keeps a visible cancellation from sending the request.
async fn cancel_before_connected<T, C>(
    response: impl Future<Output = T>,
    cancelled: impl Future<Output = C>,
    is_connected: impl Fn() -> bool,
    on_connected: impl FnOnce(),
) -> StdResult<T, C> {
    tokio::pin!(response);
    // Needs no waker, since only a poll of `response` changes it.
    let connected = poll_fn(|_| match is_connected() {
        true => Poll::Ready(()),
        false => Poll::Pending,
    });
    tokio::select! {
        biased;
        cancellation = cancelled => return Err(cancellation),
        response = &mut response => {
            // Both can happen in one poll.
            if is_connected() {
                on_connected();
            }
            return Ok(response);
        }
        _ = connected => on_connected(),
    }
    Ok(response.await)
}

pub struct RestfulClient {
    tag: String,
    security_mgr: Arc<SecurityManager>,
    endpoints: Vec<String>,
    last_endpoint_idx: Option<AtomicUsize>,
    req_timeout: Duration,
    retry_timeout: Duration,
    retry_on_server_error: bool,
}

impl Clone for RestfulClient {
    fn clone(&self) -> Self {
        Self {
            tag: self.tag.clone(),
            security_mgr: self.security_mgr.clone(),
            endpoints: self.endpoints.clone(),
            last_endpoint_idx: self
                .last_endpoint_idx
                .as_ref()
                .map(|idx| AtomicUsize::new(idx.load(Ordering::Relaxed))),
            req_timeout: self.req_timeout,
            retry_timeout: self.retry_timeout,
            retry_on_server_error: self.retry_on_server_error,
        }
    }
}

impl RestfulClient {
    pub fn new(
        tag: impl AsRef<str>,
        endpoints: Vec<String>,
        security_mgr: Arc<SecurityManager>,
    ) -> Result<Self> {
        let endpoints = Self::trim_schema(endpoints);
        if endpoints.is_empty() {
            return Err(box_err!("{}: no endpoints configured", tag.as_ref()));
        }
        let endpoint_idx = (endpoints.len() > 1).then(|| AtomicUsize::new(0));
        Ok(Self {
            tag: tag.as_ref().to_owned(),
            endpoints,
            security_mgr,
            last_endpoint_idx: endpoint_idx,
            req_timeout: Duration::from_secs(3),
            retry_timeout: Duration::from_secs(6),
            retry_on_server_error: true,
        })
    }

    pub fn set_timeout(&mut self, req_timeout: Duration, retry_timeout: Duration) {
        self.req_timeout = req_timeout;
        self.retry_timeout = retry_timeout;
    }

    pub fn set_retry_on_server_error(&mut self, retry: bool) {
        self.retry_on_server_error = retry;
    }

    pub async fn request(
        &self,
        path: impl AsRef<str>,
        method: Method,
        body_data: Option<Bytes>,
    ) -> Result<Bytes> {
        let path = path.as_ref();
        let client = self.security_mgr.http_client(hyper::Client::builder())?;
        let mut err = None;
        let last_ep_idx = self.last_endpoint_idx();
        let mut idx = 0;
        let start_time = Instant::now_coarse();
        while start_time.saturating_elapsed() < self.retry_timeout {
            let current_ep_idx = (last_ep_idx + idx) % self.endpoints.len();
            idx += 1;
            let endpoint = &self.endpoints[current_ep_idx];

            let uri = self.security_mgr.build_uri(format!("{endpoint}/{path}"))?;
            let tag = format!("{}:{}:{}", self.tag, method.as_str(), uri);
            let req = Request::builder()
                .method(method.clone())
                .uri(uri)
                .body(match body_data {
                    Some(ref data) => Body::from(data.clone()),
                    None => Body::empty(),
                })
                .unwrap();
            let resp = tokio::time::timeout(self.req_timeout, client.request(req)).await;
            match resp {
                Err(_elapsed) => err = Some(Error::Timeout(format!("{}: request timeout", tag))),
                Ok(Err(e)) => err = Some(e),
                Ok(Ok(resp)) => {
                    let status = resp.status();
                    let body_res = tokio::time::timeout(
                        self.req_timeout,
                        hyper::body::to_bytes(resp.into_body()),
                    )
                    .await;
                    if status.is_success() {
                        let Ok(body) = body_res else {
                            err = Some(Error::Timeout(format!("{}: read body timeout", tag)));
                            continue;
                        };
                        let body = match body {
                            Ok(body) => body,
                            Err(e) => {
                                err = Some(Error::Hyper(e));
                                continue;
                            }
                        };
                        debug!("{}: success: {}", tag, body.to_str_lossy());
                        if current_ep_idx != last_ep_idx {
                            self.set_last_endpoint_idx(current_ep_idx);
                        }
                        return Ok(body);
                    } else {
                        // Body is only used for the error message, so a read
                        // failure falls back to an empty message.
                        let body = body_res.ok().and_then(|body| body.ok()).unwrap_or_default();
                        let msg = body.to_str_lossy();
                        error!("{}: http client error: {}: {}", tag, status, msg.as_ref());
                        let this_err = Error::Http(status, msg.to_string());
                        if status.is_client_error() || !self.retry_on_server_error {
                            return Err(this_err);
                        } else {
                            err = Some(this_err);
                        }
                    }
                }
            }
        }
        Err(err.unwrap_or_else(|| {
            box_err!(
                "{}:{}:{}: request failed within retry timeout {:?}",
                self.tag,
                method.as_str(),
                path,
                self.retry_timeout
            )
        }))
    }

    pub async fn request_with_status(
        &self,
        path: impl AsRef<str>,
        method: Method,
        body_data: Option<Bytes>,
    ) -> Result<(StatusCode, Bytes)> {
        let path = path.as_ref();
        let client = self.security_mgr.http_client(hyper::Client::builder())?;
        let mut err = None;
        let last_ep_idx = self.last_endpoint_idx();
        let mut idx = 0;
        let start_time = Instant::now_coarse();
        while start_time.saturating_elapsed() < self.retry_timeout {
            let current_ep_idx = (last_ep_idx + idx) % self.endpoints.len();
            idx += 1;
            let endpoint = &self.endpoints[current_ep_idx];

            let uri = self.security_mgr.build_uri(format!("{endpoint}/{path}"))?;
            let tag = format!("{}:{}:{}", self.tag, method.as_str(), uri);
            let req = Request::builder()
                .method(method.clone())
                .uri(uri)
                .body(match body_data {
                    Some(ref data) => Body::from(data.clone()),
                    None => Body::empty(),
                })
                .unwrap();
            let resp = tokio::time::timeout(self.req_timeout, client.request(req)).await;
            match resp {
                Err(_elapsed) => err = Some(Error::Timeout(format!("{}: request timeout", tag))),
                Ok(Err(e)) => err = Some(box_err!("{tag}: return error: {}", e.to_string())),
                Ok(Ok(resp)) => {
                    let status = resp.status();
                    let body_res = tokio::time::timeout(
                        self.req_timeout,
                        hyper::body::to_bytes(resp.into_body()),
                    )
                    .await;
                    if status.is_success() {
                        // A success needs the full body, so a read failure is
                        // retryable.
                        let Ok(body) = body_res else {
                            err = Some(Error::Timeout(format!("{}: read body timeout", tag)));
                            continue;
                        };
                        let body = match body {
                            Ok(body) => body,
                            Err(e) => {
                                err = Some(Error::Hyper(e));
                                continue;
                            }
                        };
                        debug!("{}: success: {}", tag, body.to_str_lossy());
                        if current_ep_idx != last_ep_idx {
                            self.set_last_endpoint_idx(current_ep_idx);
                        }
                        return Ok((status, body));
                    } else if status.is_client_error() {
                        // The status is authoritative, so a body-read failure
                        // falls back to an empty body.
                        let body = body_res.ok().and_then(|body| body.ok()).unwrap_or_default();
                        debug!("{}: client error: {}", tag, body.to_str_lossy());
                        return Ok((status, body));
                    } else {
                        let body = body_res.ok().and_then(|body| body.ok()).unwrap_or_default();
                        err = Some(box_err!(
                            "{tag}: return error: {status}: {}",
                            body.to_str_lossy()
                        ));
                    }
                }
            }
        }
        Err(err.unwrap_or_else(|| {
            box_err!(
                "{}:{}:{}: request_with_status failed within retry timeout {:?}",
                self.tag,
                method.as_str(),
                path,
                self.retry_timeout
            )
        }))
    }

    pub async fn get_with_status<T>(&self, path: impl AsRef<str>) -> Result<(StatusCode, Option<T>)>
    where
        T: std::fmt::Debug + for<'a> serde::de::Deserialize<'a>,
    {
        let path = path.as_ref();
        let (status, resp) = self.request_with_status(path, Method::GET, None).await?;
        if status.is_success() {
            let t: T = serde_json::from_slice(&resp)?;
            debug!("{}: get", self.tag; "path" => path, "resp" => ?t);
            Ok((status, Some(t)))
        } else {
            Ok((status, None))
        }
    }

    pub async fn get<T>(&self, path: impl AsRef<str>) -> Result<T>
    where
        T: std::fmt::Debug + for<'a> serde::de::Deserialize<'a>,
    {
        let path = path.as_ref();
        match self.request(path, Method::GET, None).await {
            Ok(resp) => {
                let t: T = serde_json::from_slice(&resp)?;
                debug!("{}: get", self.tag; "path" => path, "resp" => ?t);
                Ok(t)
            }
            Err(err) => Err(err),
        }
    }

    pub async fn post<Req, Resp>(&self, path: impl AsRef<str>, data: &Req) -> Result<Resp>
    where
        Req: serde::ser::Serialize,
        Resp: std::fmt::Debug + for<'a> serde::de::Deserialize<'a>,
    {
        self.post_or_put(Method::POST, path, data).await
    }

    pub async fn put<Req, Resp>(&self, path: impl AsRef<str>, data: &Req) -> Result<Resp>
    where
        Req: serde::ser::Serialize,
        Resp: std::fmt::Debug + for<'a> serde::de::Deserialize<'a>,
    {
        self.post_or_put(Method::PUT, path, data).await
    }

    async fn post_or_put<Req, Resp>(
        &self,
        method: Method,
        path: impl AsRef<str>,
        data: &Req,
    ) -> Result<Resp>
    where
        Req: serde::ser::Serialize,
        Resp: std::fmt::Debug + for<'a> serde::de::Deserialize<'a>,
    {
        let path = path.as_ref();
        let body_data = Bytes::from(serde_json::to_vec(data)?);
        match self.request(path, method, Some(body_data)).await {
            Ok(resp) => {
                let t: Resp = serde_json::from_slice(&resp)?;
                debug!("{}: post", self.tag; "path" => path, "resp" => ?t);
                Ok(t)
            }
            Err(err) => Err(err),
        }
    }

    pub async fn delete(&self, path: impl AsRef<str>) -> Result<Bytes> {
        let path = path.as_ref();
        match self.request(path, Method::DELETE, None).await {
            Ok(resp) => {
                debug!("{}: delete", self.tag; "path" => path, "resp" => resp.to_str_lossy().as_ref());
                Ok(resp)
            }
            Err(err) => Err(err),
        }
    }

    fn trim_schema(mut endpoints: Vec<String>) -> Vec<String> {
        endpoints.iter_mut().for_each(|endpoint| {
            for prefix in &["http://", "https://"] {
                if endpoint.starts_with(prefix) {
                    endpoint.replace_range(0..prefix.len(), "");
                    break;
                }
            }
        });
        endpoints
    }

    fn last_endpoint_idx(&self) -> usize {
        self.last_endpoint_idx
            .as_ref()
            .map_or(0, |idx| idx.load(Ordering::Relaxed))
    }

    fn set_last_endpoint_idx(&self, ep_idx: usize) {
        if let Some(idx) = self.last_endpoint_idx.as_ref() {
            idx.store(ep_idx, Ordering::Relaxed);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        convert::TryInto,
        io::{Read, Write},
        net::{SocketAddr, TcpListener, TcpStream},
        sync::atomic::AtomicBool,
        thread,
    };

    use rcgen::{
        BasicConstraints, Certificate, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa,
        KeyPair, KeyUsagePurpose,
    };

    use super::*;

    #[test]
    fn test_convert_request_preserves_body_framing() {
        let unknown = Body::wrap_stream(Body::from("test"));
        for (body, header, expected_length) in [
            (Body::from("test"), None, Some("4")),
            (Body::from("test"), Some(("content-length", "9")), Some("9")),
            (
                Body::from("test"),
                Some(("transfer-encoding", "chunked")),
                None,
            ),
            (unknown, None, None),
        ] {
            let mut request = Request::post("https://localhost/coprocessor");
            if let Some((name, value)) = header {
                request = request.header(name, value);
            }
            let converted = convert_request(request.body(body).unwrap()).unwrap();
            assert_eq!(
                converted
                    .headers()
                    .get(http1::header::CONTENT_LENGTH)
                    .map(|value| value.to_str().unwrap()),
                expected_length,
            );
            if let Some((name, value)) = header {
                assert_eq!(converted.headers()[name], value);
            }
        }
    }

    // Generate certificates at test time so validity never depends on checked-in
    // fixture dates. Every leaf has a localhost SAN independent of its subject CN.
    fn test_certificate(
        issuer: Option<&(Certificate, KeyPair)>,
        cn: Option<&str>,
    ) -> (Certificate, KeyPair) {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
        params.distinguished_name = rcgen::DistinguishedName::new();
        params
            .distinguished_name
            .push(DnType::OrganizationName, "TiKV test");
        if let Some(cn) = cn {
            params.distinguished_name.push(DnType::CommonName, cn);
        }
        let cert = match issuer {
            Some((ca, ca_key)) => {
                params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
                params.extended_key_usages = vec![
                    ExtendedKeyUsagePurpose::ClientAuth,
                    ExtendedKeyUsagePurpose::ServerAuth,
                ];
                params.signed_by(&key, ca, ca_key).unwrap()
            }
            None => {
                params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
                params.key_usages = vec![KeyUsagePurpose::KeyCertSign];
                params.self_signed(&key).unwrap()
            }
        };
        (cert, key)
    }

    fn write_tls_config(
        dir: &tempfile::TempDir,
        ca: &(Certificate, KeyPair),
        cert: &(Certificate, KeyPair),
    ) -> SecurityConfig {
        let ca_path = dir.path().join("ca.pem");
        let cert_path = dir.path().join("cert.pem");
        let key_path = dir.path().join("key.pem");
        fs::write(&ca_path, ca.0.pem()).unwrap();
        fs::write(&cert_path, cert.0.pem()).unwrap();
        fs::write(&key_path, cert.1.serialize_pem()).unwrap();
        SecurityConfig {
            ca_path: ca_path.to_str().unwrap().to_owned(),
            cert_path: cert_path.to_str().unwrap().to_owned(),
            key_path: key_path.to_str().unwrap().to_owned(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn test_peer_identity_is_populated_on_first_read_and_write() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let ca = test_certificate(None, Some("test CA"));
        let cert = test_certificate(Some(&ca), Some("allowed"));
        let dir = tempfile::tempdir().unwrap();
        let cfg = write_tls_config(&dir, &ca, &cert);
        let mgr = SecurityManager::new(&cfg).unwrap();

        for version in [&rustls::version::TLS12, &rustls::version::TLS13] {
            for (write_first, capture_before) in
                [(false, false), (false, true), (true, false), (true, true)]
            {
                let incoming = AddrIncoming::bind(&"127.0.0.1:0".parse().unwrap()).unwrap();
                let Either::Right(acceptor) = mgr.acceptor(incoming).unwrap() else {
                    panic!("TLS acceptor expected");
                };
                let mut config =
                    rustls::ClientConfig::builder_with_provider(rustls_crypto_provider())
                        .with_protocol_versions(&[version])
                        .unwrap()
                        .with_root_certificates(load_root_store(&cfg.ca_path).unwrap())
                        .with_client_auth_cert(
                            vec![cert.0.der().clone()],
                            PrivateKeyDer::try_from(cert.1.serialize_der()).unwrap(),
                        )
                        .unwrap();
                assert_eq!(acceptor.config.alpn_protocols, [b"http/1.1"]);
                config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
                let (server_io, client_io) = tokio::io::duplex(4096);
                let mut server = TlsStream::new(server_io, acceptor.config);
                let identity = capture_before.then(|| server.peer_identity());
                if let Some(identity) = &identity {
                    assert!(!identity.is_authenticated());
                    assert!(identity.common_name().is_none());
                }
                let connector = tokio_rustls::TlsConnector::from(Arc::new(config));

                // Identity handles work both before and after the handshake.
                tokio::time::timeout(Duration::from_secs(5), async {
                    tokio::join!(
                        async {
                            if write_first {
                                server.write_all(b"x").await.unwrap();
                            } else {
                                server.read_exact(&mut [0]).await.unwrap();
                            }
                            let identity = identity.unwrap_or_else(|| server.peer_identity());
                            assert!(identity.is_authenticated());
                            assert_eq!(identity.common_name(), Some("allowed"));
                        },
                        async {
                            let mut client = connector
                                .connect("localhost".try_into().unwrap(), client_io)
                                .await
                                .unwrap();
                            assert_eq!(client.get_ref().1.alpn_protocol(), Some(&b"http/1.1"[..]));
                            if write_first {
                                client.read_exact(&mut [0]).await.unwrap();
                            } else {
                                client.write_all(b"x").await.unwrap();
                            }
                            client
                        }
                    );
                })
                .await
                .unwrap();
            }
        }
    }

    // A hyper 1.x body that never yields a frame and flips a flag when dropped.
    struct StallBody(Arc<AtomicBool>);

    impl Drop for StallBody {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    impl http_body::Body for StallBody {
        type Data = Bytes;
        type Error = hyper1::Error;

        fn poll_frame(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<StdResult<Frame<Bytes>, hyper1::Error>>> {
            Poll::Pending
        }
    }

    // Dropping the converted body must drop the upstream body. Otherwise a
    // stalled HTTPS response leaks the bridge that owns the upstream connection.
    #[tokio::test]
    async fn test_convert_body_releases_upstream_when_consumer_dropped() {
        let dropped = Arc::new(AtomicBool::new(false));
        let hyper_body = convert_body(StallBody(dropped.clone()));
        drop(hyper_body);
        tokio::task::yield_now().await;
        assert!(
            dropped.load(Ordering::SeqCst),
            "converting the body must not leak a task that owns the upstream body"
        );
    }

    #[test]
    fn test_restful_client() {
        let endpoints = vec![
            "127.0.0.1".to_string(),
            "http://127.0.0.2:4379".to_string(),
            "https://127.0.0.3:4380".to_string(),
        ];
        let endpoints = RestfulClient::trim_schema(endpoints);
        assert_eq!(
            endpoints,
            vec![
                "127.0.0.1".to_string(),
                "127.0.0.2:4379".to_string(),
                "127.0.0.3:4380".to_string(),
            ]
        );
    }

    // Runs `respond` for each accepted connection and returns the server
    // address. Body-read tests use it to send crafted or stalled responses.
    fn spawn_server(respond: impl Fn(&mut TcpStream) + Send + 'static) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { break };
                let mut buf = [0u8; 1024];
                let _ = stream.read(&mut buf);
                respond(&mut stream);
            }
        });
        addr
    }

    fn test_client(
        addr: SocketAddr,
        req_timeout: Duration,
        retry_timeout: Duration,
    ) -> RestfulClient {
        let mgr = Arc::new(SecurityManager::new(&SecurityConfig::default()).unwrap());
        let mut client = RestfulClient::new("test", vec![addr.to_string()], mgr).unwrap();
        client.set_timeout(req_timeout, retry_timeout);
        client
    }

    // Promise 100 body bytes but write 5 then close, so the body read fails with
    // an incomplete-message error.
    const TRUNCATED_200: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nshort";

    // A truncated response body must surface as Err, not panic the caller.
    // ServiceLimitFetcher runs request_with_status on a production background
    // thread, so a body-read failure there previously crashed that thread.
    #[tokio::test]
    async fn test_request_with_status_truncated_body_returns_err_not_panic() {
        let addr = spawn_server(|s| {
            let _ = s.write_all(TRUNCATED_200);
        });
        let client = test_client(addr, Duration::from_secs(1), Duration::from_millis(200));
        let res = client.request_with_status("path", Method::GET, None).await;
        assert!(
            matches!(res, Err(Error::Hyper(_))),
            "truncated body should return a Hyper body error, got {:?}",
            res
        );
    }

    // request() shares the same body-read path and must also return Err.
    #[tokio::test]
    async fn test_request_truncated_body_returns_err_not_panic() {
        let addr = spawn_server(|s| {
            let _ = s.write_all(TRUNCATED_200);
        });
        let client = test_client(addr, Duration::from_secs(1), Duration::from_millis(200));
        let res = client.request("path", Method::GET, None).await;
        assert!(
            matches!(res, Err(Error::Hyper(_))),
            "truncated body should return a Hyper body error, got {:?}",
            res
        );
    }

    // A non-success status whose body then fails must not panic while building
    // the error message from that body.
    #[tokio::test]
    async fn test_request_error_status_truncated_body_returns_err_not_panic() {
        let addr = spawn_server(|s| {
            let _ = s
                .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 100\r\n\r\nshort");
        });
        let client = test_client(addr, Duration::from_secs(1), Duration::from_millis(200));
        let res = client.request("path", Method::GET, None).await;
        assert!(
            matches!(res, Err(Error::Http(status, _)) if status == StatusCode::SERVICE_UNAVAILABLE),
            "5xx with truncated body should return the HTTP status error, got {:?}",
            res
        );
    }

    // A body that never arrives must time out, not hang the caller.
    #[tokio::test]
    async fn test_request_with_status_stalled_body_times_out() {
        // Send headers promising a body, then hold the connection without
        // sending it; without the read timeout the caller would hang.
        let addr = spawn_server(|s| {
            let _ = s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n");
            thread::sleep(Duration::from_secs(3));
        });
        let client = test_client(addr, Duration::from_millis(300), Duration::from_millis(50));
        let start = Instant::now_coarse();
        let res = client.request_with_status("path", Method::GET, None).await;
        assert!(
            matches!(res, Err(Error::Timeout(_))),
            "stalled body should time out, got {:?}",
            res
        );
        assert!(
            start.saturating_elapsed() < Duration::from_secs(2),
            "body read must time out instead of hanging"
        );
    }

    // A peer that accepts the request but never sends response headers must time
    // out at the request phase, not hang the caller before the body is reached.
    #[tokio::test]
    async fn test_request_with_status_no_response_headers_times_out() {
        let addr = spawn_server(|_s| {
            // Read the request but send nothing back, holding the connection so
            // the client waits for response headers that never arrive.
            thread::sleep(Duration::from_secs(3));
        });
        let client = test_client(addr, Duration::from_millis(300), Duration::from_millis(50));
        let start = Instant::now_coarse();
        let res = client.request_with_status("path", Method::GET, None).await;
        assert!(
            matches!(res, Err(Error::Timeout(_))),
            "missing response headers should time out, got {:?}",
            res
        );
        assert!(
            start.saturating_elapsed() < Duration::from_secs(2),
            "request must time out instead of hanging"
        );
    }

    // A client-error status must be preserved even if its body read fails, since
    // get_with_status treats a status like 404 as data, not an error to retry.
    #[tokio::test]
    async fn test_request_with_status_client_error_truncated_body_preserves_status() {
        let addr = spawn_server(|s| {
            let _ = s.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 100\r\n\r\nshort");
        });
        let client = test_client(addr, Duration::from_secs(1), Duration::from_millis(200));
        let res = client.request_with_status("path", Method::GET, None).await;
        assert!(
            matches!(res, Ok((status, _)) if status == StatusCode::NOT_FOUND),
            "client-error status must be preserved on body failure, got {:?}",
            res
        );
    }

    fn https_test_manager(dir: &tempfile::TempDir) -> SecurityManager {
        let ca = test_certificate(None, Some("test CA"));
        let cert = test_certificate(Some(&ca), Some("allowed"));
        SecurityManager::new(&write_tls_config(dir, &ca, &cert)).unwrap()
    }

    // Fills the accept queue so that the kernel leaves further connects pending.
    async fn stalled_listener() -> (tokio::net::TcpListener, Vec<tokio::net::TcpStream>) {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = socket.listen(1).unwrap();
        let addr = listener.local_addr().unwrap();
        let mut queued = vec![];
        while let Ok(stream) = tokio::time::timeout(
            Duration::from_millis(200),
            tokio::net::TcpStream::connect(addr),
        )
        .await
        {
            queued.push(stream.unwrap());
        }
        (listener, queued)
    }

    // Serves empty responses, each after `delay`.
    fn spawn_slow_server(mgr: &SecurityManager, delay: Duration) -> SocketAddr {
        use hyper::service::{make_service_fn, service_fn};

        let incoming = AddrIncoming::bind(&"127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = incoming.local_addr();
        let respond = move |_: Request<Body>| async move {
            tokio::time::sleep(delay).await;
            Ok::<_, hyper::Error>(hyper::Response::new(Body::empty()))
        };
        match mgr.acceptor(incoming).unwrap() {
            Either::Left(http) => {
                let service = make_service_fn(move |_: &AddrStream| async move {
                    Ok::<_, hyper::Error>(service_fn(respond))
                });
                tokio::spawn(hyper::Server::builder(http).serve(service));
            }
            Either::Right(tls) => {
                let service = make_service_fn(move |_: &TlsStream<AddrStream>| async move {
                    Ok::<_, hyper::Error>(service_fn(respond))
                });
                tokio::spawn(hyper::Server::builder(tls).serve(service));
            }
        }
        addr
    }

    #[tokio::test]
    async fn test_connected_callback_runs_when_request_ends_in_same_poll() {
        for connects in [false, true] {
            let connected = std::cell::Cell::new(false);
            let called = std::cell::Cell::new(false);
            let response = async { connected.set(connects) };
            let cancelled = std::future::pending::<()>();
            cancel_before_connected(response, cancelled, || connected.get(), || called.set(true))
                .await
                .unwrap();
            assert_eq!(called.get(), connects);
        }
    }

    #[tokio::test]
    async fn test_connect_timeout_and_cancel_stop_only_unconnected_requests() {
        let dir = tempfile::tempdir().unwrap();
        for mgr in [SecurityManager::default(), https_test_manager(&dir)] {
            let client = mgr
                .http_client_with_options(
                    HttpClientOptions::default()
                        .pool_max_idle_per_host(0)
                        .connect_timeout(Duration::from_secs(1)),
                )
                .unwrap();
            let connected = std::cell::Cell::new(false);
            let get = |port, cancel_after| {
                let uri = mgr.build_uri(format!("localhost:{port}/")).unwrap();
                let request = Request::get(uri).body(Body::empty()).unwrap();
                tokio::time::timeout(
                    Duration::from_secs(10),
                    client.request_unless_cancelled(
                        request,
                        tokio::time::sleep(cancel_after),
                        || connected.set(true),
                    ),
                )
            };

            // A cancellation before or during the connect stops the request.
            let (listener, queued) = stalled_listener().await;
            let port = listener.local_addr().unwrap().port();
            for cancel_after in [Duration::ZERO, Duration::from_millis(100)] {
                get(port, cancel_after).await.unwrap().unwrap_err();
            }

            // Without a cancellation, the connect timeout ends the request.
            let result = get(port, Duration::from_secs(5)).await.unwrap();
            assert!(result.unwrap().unwrap_err().is_unreachable());
            assert!(!connected.get());

            // Linux has no route for a TCP connect to a multicast address.
            let uri = mgr.build_uri("224.0.0.1:1").unwrap();
            assert!(client.get(uri).await.unwrap_err().is_unreachable());

            // A refused connection is an answer.
            drop((listener, queued));
            let result = get(port, Duration::from_secs(5)).await.unwrap();
            assert!(!result.unwrap().unwrap_err().is_unreachable());

            // TCP connects, but the peer never answers the TLS handshake.
            if matches!(client, HttpClient::Https(_)) {
                let listener = TcpListener::bind("127.0.0.1:0").unwrap();
                let port = listener.local_addr().unwrap().port();
                let result = get(port, Duration::from_millis(100)).await.unwrap();
                result.unwrap_err();
            }

            // Neither ends a request while the server prepares its response.
            let addr = spawn_slow_server(&mgr, Duration::from_secs(2));
            let response = get(addr.port(), Duration::from_secs(1)).await.unwrap();
            assert_eq!(response.unwrap().unwrap().status(), StatusCode::OK);
            assert!(connected.get());
        }
    }

    // A cancellation becomes visible together with hyper being ready to send, or
    // together with the response.
    #[tokio::test]
    async fn test_ready_cancellation_wins_only_before_sending() {
        use futures_util::poll;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        const SETTLE: Duration = Duration::from_millis(50);

        for responded in [false, true] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let uri = format!("http://{}/", listener.local_addr().unwrap());
            let client = SecurityManager::default()
                .http_client_with_options(HttpClientOptions::default().pool_max_idle_per_host(0))
                .unwrap();
            let (cancel, cancelled) = tokio::sync::oneshot::channel::<()>();
            let request = Request::post(uri).body(Body::from("{}")).unwrap();
            let mut send = Box::pin(client.request_unless_cancelled(request, cancelled, || {}));

            // Connect, then let hyper's connection task get ready to send.
            assert!(poll!(&mut send).is_pending());
            let (mut peer, _) = listener.accept().await.unwrap();
            tokio::time::sleep(SETTLE).await;
            assert!(poll!(&mut send).is_pending());
            tokio::time::sleep(SETTLE).await;

            let mut buf = [0; 512];
            if responded {
                assert!(poll!(&mut send).is_pending());
                assert!(peer.read(&mut buf).await.unwrap() > 0);
                peer.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
                    .await
                    .unwrap();
                tokio::time::sleep(SETTLE).await;
            }

            // A sent request no longer listens to the cancellation.
            assert_eq!(cancel.send(()).is_err(), responded);
            let result = tokio::time::timeout(Duration::from_secs(5), send)
                .await
                .unwrap();
            if responded {
                assert_eq!(result.unwrap().unwrap().status(), StatusCode::OK);
            } else {
                result.unwrap_err().unwrap();
                assert_eq!(peer.read(&mut buf).await.unwrap(), 0);
            }
        }
    }

    // Remaining time of the keepalive timer, `None` if keepalive is off.
    #[cfg(target_os = "linux")]
    fn keepalive_timer(client: SocketAddr, server: SocketAddr) -> Option<Duration> {
        let sockets = fs::read_to_string("/proc/net/tcp").unwrap();
        let (local, remote) = (
            format!(":{:04X}", client.port()),
            format!(":{:04X}", server.port()),
        );
        let socket: Vec<_> = sockets
            .lines()
            .map(|line| line.split_whitespace().collect::<Vec<_>>())
            .find(|socket| socket[1].ends_with(&local) && socket[2].ends_with(&remote))
            .unwrap();
        // Timer 2 is keepalive, and its expiry is in units of 1/100 s.
        let expiry = socket[5].strip_prefix("02:")?;
        Some(Duration::from_millis(
            u64::from_str_radix(expiry, 16).unwrap() * 10,
        ))
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn test_tcp_keepalive_is_enabled_on_connected_socket() {
        let dir = tempfile::tempdir().unwrap();
        let idle = Duration::from_secs(60);
        let default = HttpClientOptions::default().pool_max_idle_per_host(0);
        for mgr in [SecurityManager::default(), https_test_manager(&dir)] {
            for (options, enabled) in [(default, false), (default.tcp_keepalive(idle), true)] {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let server = listener.local_addr().unwrap();
                let client = mgr.http_client_with_options(options).unwrap();
                let request = tokio::spawn(client.get(mgr.build_uri(server.to_string()).unwrap()));
                let (_peer, client) = listener.accept().await.unwrap();
                // The retransmission timer hides keepalive until all data is acknowledged.
                tokio::time::sleep(Duration::from_millis(500)).await;

                let timer = keepalive_timer(client, server);
                assert_eq!(timer.is_some(), enabled);
                if let Some(timer) = timer {
                    assert!(timer <= idle && timer > idle / 2, "{:?}", timer);
                }
                request.abort();
            }
        }
    }
}
