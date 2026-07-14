// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

// TODO(iosmanthus): introduce TLS support for the whole integration test.

use std::{
    convert::TryFrom,
    error::Error,
    fs,
    future::Future,
    io, iter,
    pin::Pin,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    task::{Context, Poll},
    time::Duration,
};

use bstr::ByteSlice;
use bytes::Bytes;
use http::{Method, Request, StatusCode};
use hyper::{
    client::HttpConnector,
    server::conn::{AddrIncoming, AddrStream},
    Body, Uri,
};
use hyper_rustls::HttpsConnector;
use rustls::server::AllowAnyAnonymousOrAuthenticatedClient;
use rustls_pemfile::Item;
use tikv_util::{box_err, debug, time::Instant, Either};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_rustls::server::TlsStream as RustlsServerStream;

use crate::SecurityManager;

pub type Result<T> = std::result::Result<T, Box<dyn Error + Sync + Send>>;

impl SecurityManager {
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
        let cert = load_certs(&self.cfg.cert_path)?;
        let key = load_key(&self.cfg.key_path)?;

        let mut tls_config = rustls::ServerConfig::builder()
            .with_safe_defaults()
            .with_client_cert_verifier(AllowAnyAnonymousOrAuthenticatedClient::new(ca).boxed())
            .with_single_cert(cert, key)?;
        // Set ALPN on the config directly since we no longer use hyper-rustls's
        // acceptor builder.
        tls_config.alpn_protocols = vec![b"http/1.1".to_vec(), b"h2".to_vec()];

        Ok(TlsAcceptor {
            incoming,
            acceptor: tokio_rustls::TlsAcceptor::from(Arc::new(tls_config)),
        })
    }

    pub fn http_client(&self, client_builder: hyper::client::Builder) -> Result<HttpClient> {
        if self.cfg.ca_path.is_empty() {
            Ok(HttpClient::Http(hyper::Client::new()))
        } else {
            let ca = load_root_store(&self.cfg.ca_path)?;
            let cert = load_certs(&self.cfg.cert_path)?;
            let key = load_key(&self.cfg.key_path)?;
            let tls_config = rustls::ClientConfig::builder()
                .with_safe_defaults()
                .with_root_certificates(ca)
                .with_client_auth_cert(cert, key)?;

            let connector = hyper_rustls::HttpsConnectorBuilder::new()
                .with_tls_config(tls_config)
                .https_only()
                .enable_http1()
                .build();
            Ok(HttpClient::Https(client_builder.build(connector)))
        }
    }
}

/// A TLS acceptor built directly on tokio-rustls instead of hyper-rustls.
///
/// It exists so the connection stream can return clean EOF once the peer sends
/// a close_notify. tokio-rustls 0.24 would otherwise self-wake forever on a
/// read after close_notify and pin CPU. See [`TlsStream::poll_read`].
pub struct TlsAcceptor {
    incoming: AddrIncoming,
    acceptor: tokio_rustls::TlsAcceptor,
}

impl hyper::server::accept::Accept for TlsAcceptor {
    type Conn = TlsStream;
    type Error = io::Error;

    fn poll_accept(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<Self::Conn>>> {
        match Pin::new(&mut self.incoming).poll_accept(cx) {
            Poll::Ready(Some(Ok(sock))) => {
                Poll::Ready(Some(Ok(TlsStream::Handshaking(self.acceptor.accept(sock)))))
            }
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// A server-side TLS connection stream that transitions from handshake to
/// streaming and guards reads against the tokio-rustls close_notify self-wake.
pub enum TlsStream {
    Handshaking(tokio_rustls::Accept<AddrStream>),
    Streaming(RustlsServerStream<AddrStream>),
}

impl TlsStream {
    /// Drives the handshake to completion and moves to the streaming state.
    ///
    /// Returns the streaming stream, or `Pending`/`Err` while the handshake is
    /// still in progress or has failed.
    fn poll_streaming(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<&mut RustlsServerStream<AddrStream>>> {
        if let TlsStream::Handshaking(accept) = self {
            let stream = match Pin::new(accept).poll(cx) {
                Poll::Ready(Ok(stream)) => stream,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => return Poll::Pending,
            };
            *self = TlsStream::Streaming(stream);
        }
        match self {
            TlsStream::Streaming(stream) => Poll::Ready(Ok(stream)),
            TlsStream::Handshaking(_) => unreachable!("handshake was just completed"),
        }
    }
}

impl AsyncRead for TlsStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let inner = match self.get_mut().poll_streaming(cx) {
            Poll::Ready(Ok(stream)) => stream,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Pending => return Poll::Pending,
        };
        let r = Pin::new(&mut *inner).poll_read(cx, buf);
        // Guard the tokio-rustls 0.24 self-wake: after the handshake, rustls
        // only stops wanting reads once the peer sent close_notify. Return clean
        // EOF so hyper closes the conn instead of spinning on Pending re-wakes.
        if r.is_pending() {
            let (_io, conn) = inner.get_ref();
            if !conn.is_handshaking() && !conn.wants_read() {
                return Poll::Ready(Ok(()));
            }
        }
        r
    }
}

impl AsyncWrite for TlsStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let inner = match self.get_mut().poll_streaming(cx) {
            Poll::Ready(Ok(stream)) => stream,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Pending => return Poll::Pending,
        };
        Pin::new(inner).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let inner = match self.get_mut().poll_streaming(cx) {
            Poll::Ready(Ok(stream)) => stream,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Pending => return Poll::Pending,
        };
        Pin::new(inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let inner = match self.get_mut().poll_streaming(cx) {
            Poll::Ready(Ok(stream)) => stream,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Pending => return Poll::Pending,
        };
        Pin::new(inner).poll_shutdown(cx)
    }
}

fn error<E>(err: E) -> io::Error
where
    E: Into<Box<dyn Error + Send + Sync>>,
{
    io::Error::new(io::ErrorKind::Other, err)
}

fn load_certs(filename: &str) -> io::Result<Vec<rustls::Certificate>> {
    let certfile = fs::File::open(filename)?;
    let mut reader = io::BufReader::new(certfile);
    let certs = rustls_pemfile::certs(&mut reader)?;
    Ok(certs.into_iter().map(rustls::Certificate).collect())
}

fn load_key(filename: &str) -> io::Result<rustls::PrivateKey> {
    let keyfile = fs::File::open(filename)?;
    let mut reader = io::BufReader::new(keyfile);
    if let Some(item) = iter::from_fn(|| rustls_pemfile::read_one(&mut reader).transpose()).next() {
        let key = match item? {
            Item::RSAKey(key) => key,
            Item::PKCS8Key(key) => key,
            Item::ECKey(key) => key,
            _ => return Err(error("unsupported private key type")),
        };
        return Ok(rustls::PrivateKey(key));
    }
    Err(error("no private keys found"))
}

fn load_root_store(filename: &str) -> io::Result<rustls::RootCertStore> {
    let ca_certs = load_certs(filename)?;
    let mut store = rustls::RootCertStore::empty();
    for cert in ca_certs.iter() {
        store.add(cert).map_err(error)?;
    }
    Ok(store)
}

#[derive(Clone)]
pub enum HttpClient {
    Http(hyper::Client<HttpConnector>),
    Https(hyper::Client<HttpsConnector<HttpConnector>>),
}

impl HttpClient {
    pub fn get(&self, uri: Uri) -> hyper::client::ResponseFuture {
        match self {
            HttpClient::Http(client) => client.get(uri),
            HttpClient::Https(client) => client.get(uri),
        }
    }

    pub fn request(&self, req: hyper::http::Request<hyper::Body>) -> hyper::client::ResponseFuture {
        match self {
            HttpClient::Http(client) => client.request(req),
            HttpClient::Https(client) => client.request(req),
        }
    }
}

pub struct RestfulClient {
    tag: String,
    security_mgr: Arc<SecurityManager>,
    endpoints: Vec<String>,
    last_endpoint_idx: Option<AtomicUsize>,
    retry_timeout: Duration,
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
            retry_timeout: self.retry_timeout,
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
            retry_timeout: Duration::from_secs(3),
        })
    }

    pub fn set_retry_timeout(&mut self, timeout: Duration) {
        self.retry_timeout = timeout;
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
            let resp = client.request(req).await;
            match resp {
                Err(e) => err = Some(box_err!("{tag}: return error: {}", e.to_string())),
                Ok(resp) => {
                    let status = resp.status();
                    let body = hyper::body::to_bytes(resp.into_body()).await.unwrap();
                    if status.is_success() {
                        debug!("{}: success: {}", tag, body.to_str_lossy());
                        if current_ep_idx != last_ep_idx {
                            self.set_last_endpoint_idx(current_ep_idx);
                        }
                        return Ok(body);
                    } else if status.is_client_error() {
                        return Err(box_err!(
                            "{tag}: return error: {status}: {}",
                            body.to_str_lossy()
                        ));
                    } else {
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
            let resp = client.request(req).await;
            match resp {
                Err(e) => err = Some(box_err!("{tag}: return error: {}", e.to_string())),
                Ok(resp) => {
                    let status = resp.status();
                    let body = hyper::body::to_bytes(resp.into_body()).await.unwrap();
                    if status.is_success() {
                        debug!("{}: success: {}", tag, body.to_str_lossy());
                        if current_ep_idx != last_ep_idx {
                            self.set_last_endpoint_idx(current_ep_idx);
                        }
                        return Ok((status, body));
                    } else if status.is_client_error() {
                        debug!("{}: client error: {}", tag, body.to_str_lossy());
                        return Ok((status, body));
                    } else {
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
        io::Write,
        net::{SocketAddr, TcpStream},
        thread,
    };

    use hyper::server::accept::Accept;
    use tokio::io::AsyncReadExt;

    use super::*;

    // Writes a self-signed cert (SANs 127.0.0.1 / localhost) plus its key into a
    // temp dir and returns a SecurityManager built from those files. The cert is
    // its own CA, so the same PEM is used for both ca_path and cert_path.
    fn self_signed_security_mgr(dir: &std::path::Path) -> (SecurityManager, Vec<u8>) {
        let cert = rcgen::generate_simple_self_signed(vec![
            "127.0.0.1".to_string(),
            "localhost".to_string(),
        ])
        .unwrap();
        let cert_pem = cert.serialize_pem().unwrap();
        let key_pem = cert.serialize_private_key_pem();
        let cert_der = cert.serialize_der().unwrap();

        let ca_path = dir.join("ca.pem");
        let cert_path = dir.join("server.pem");
        let key_path = dir.join("key.pem");
        fs::write(&ca_path, &cert_pem).unwrap();
        fs::write(&cert_path, &cert_pem).unwrap();
        fs::write(&key_path, &key_pem).unwrap();

        let cfg = crate::SecurityConfig {
            ca_path: ca_path.display().to_string(),
            cert_path: cert_path.display().to_string(),
            key_path: key_path.display().to_string(),
            ..Default::default()
        };
        (SecurityManager::new(&cfg).unwrap(), cert_der)
    }

    // Completes a real TLS handshake as an anonymous client, then triggers the
    // tokio-rustls 0.24 self-wake: send close_notify followed by a partial
    // app-data record header so the rustls deframer stays pending. The socket is
    // returned to the caller and kept open so the server never sees a TCP FIN.
    fn wedge_server_with_close_notify(addr: SocketAddr, ca_der: Vec<u8>) -> TcpStream {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(&rustls::Certificate(ca_der)).unwrap();
        let config = rustls::ClientConfig::builder()
            .with_safe_defaults()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let server_name = rustls::ServerName::try_from("127.0.0.1").unwrap();
        let mut conn = rustls::ClientConnection::new(Arc::new(config), server_name).unwrap();

        let mut sock = TcpStream::connect(addr).unwrap();
        conn.complete_io(&mut sock).unwrap();

        // Trigger: close_notify + trailing partial record header.
        conn.send_close_notify();
        let mut out = Vec::new();
        while conn.wants_write() {
            conn.write_tls(&mut out).unwrap();
        }
        out.extend_from_slice(&[0x17, 0x03, 0x03]);
        sock.write_all(&out).unwrap();
        sock.flush().unwrap();
        sock
    }

    // Proves the TlsStream::poll_read guard against the tokio-rustls 0.24
    // self-wake (rustls#959 / tokio-rustls#72). After the client sends
    // close_notify plus a trailing partial app-data record and holds the socket
    // open, the server read must return clean EOF. With the guard it returns
    // Ok(0) fast; without it poll_read spins on Pending re-wakes and the read
    // never completes, so the timeout below elapses and the test fails.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_read_after_close_notify_returns_eof_not_spin() {
        let dir = tempfile::tempdir().unwrap();
        let (security_mgr, ca_der) = self_signed_security_mgr(dir.path());

        // Build the acceptor through the production path.
        let incoming = AddrIncoming::bind(&"127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = incoming.local_addr();
        let mut acceptor = match security_mgr.acceptor(incoming).unwrap() {
            Either::Right(acceptor) => acceptor,
            // Certs are configured above, so acceptor() always returns the TLS arm.
            Either::Left(_) => unreachable!("acceptor must be TLS when certs are set"),
        };

        // Client handshakes then wedges the connection; keep the socket alive.
        let client = thread::spawn(move || wedge_server_with_close_notify(addr, ca_der));

        // Accept one connection and read; the first read drives the handshake.
        let mut stream = std::future::poll_fn(|cx| Pin::new(&mut acceptor).poll_accept(cx))
            .await
            .unwrap()
            .unwrap();
        let mut buf = [0u8; 64];
        let r = tokio::time::timeout(Duration::from_secs(3), stream.read(&mut buf)).await;

        assert!(
            matches!(r, Ok(Ok(0))),
            "read hung after close_notify (self-wake spin); the guard is missing: {:?}",
            r
        );

        let _sock = client.join().unwrap();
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
}
