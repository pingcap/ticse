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

use std::{
    convert::TryFrom,
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use futures::{FutureExt, future::BoxFuture};
use hyper::{
    Uri,
    client::connect::{Connected, Connection, HttpConnector},
    service::Service,
};
use hyper_rustls::ConfigBuilderExt;
use rustls::pki_types::ServerName;
use tikv_util::errors::BoxError;
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream,
};
use tokio_rustls::TlsConnector;

/// Connects Rusoto's Hyper 0.14 client through the workspace's rustls backend.
#[derive(Clone)]
pub struct S3HttpsConnector {
    http: HttpConnector,
    tls: TlsConnector,
}

impl S3HttpsConnector {
    /// Loads system roots, including `SSL_CERT_FILE` and `SSL_CERT_DIR`
    /// overrides.
    pub fn new(http: HttpConnector) -> Self {
        let config = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .expect("invalid S3 TLS protocol configuration")
        .with_native_roots()
        .expect("failed to load trusted CA certificates for S3")
        .with_no_client_auth();
        Self {
            http,
            tls: TlsConnector::from(Arc::new(config)),
        }
    }
}

impl Service<Uri> for S3HttpsConnector {
    type Response = S3TlsStream;
    type Error = BoxError;
    type Future = BoxFuture<'static, Result<S3TlsStream, BoxError>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.http.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        let mut http = self.http.clone();
        let tls = self.tls.clone();
        async move {
            if uri.scheme_str() != Some("https") {
                return Err(io::Error::other("S3 TLS connector requires HTTPS").into());
            }
            let host = uri
                .host()
                .ok_or_else(|| io::Error::other("S3 endpoint has no hostname"))?;
            // URI hosts retain brackets around IPv6 literals; ServerName does not.
            let host = host
                .strip_prefix('[')
                .and_then(|h| h.strip_suffix(']'))
                .unwrap_or(host);
            let name = ServerName::try_from(host.to_owned())?;
            futures::future::poll_fn(|cx| http.poll_ready(cx)).await?;
            let tcp = http.call(uri).await?;
            Ok(S3TlsStream(tls.connect(name, tcp).await?))
        }
        .boxed()
    }
}

/// Supplies Hyper 0.14's connection metadata for a tokio-rustls client stream.
pub struct S3TlsStream(tokio_rustls::client::TlsStream<TcpStream>);

impl Connection for S3TlsStream {
    fn connected(&self) -> Connected {
        self.0.get_ref().0.connected()
    }
}

impl AsyncRead for S3TlsStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_read(cx, buf)
    }
}

impl AsyncWrite for S3TlsStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().0).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_shutdown(cx)
    }

    fn is_write_vectored(&self) -> bool {
        self.0.is_write_vectored()
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().0).poll_write_vectored(cx, bufs)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use rcgen::{CertifiedKey, generate_simple_self_signed};
    use rustls::{ClientConfig, RootCertStore, ServerConfig, pki_types::PrivatePkcs8KeyDer};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    use tokio_rustls::TlsAcceptor;

    use super::*;

    async fn check_server_certificate(
        trusted: bool,
        hostname: &str,
        clean_shutdown: bool,
    ) -> Result<(), BoxError> {
        let CertifiedKey { cert, key_pair } =
            generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let server = ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![cert.der().clone()],
                PrivatePkcs8KeyDer::from(key_pair.serialize_der()).into(),
            )
            .unwrap();
        let mut roots = RootCertStore::empty();
        if trusted {
            roots.add(cert.der().clone()).unwrap();
        }
        let client = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        // Leave spare capacity in the final read when EOF follows the payload.
        let payload = vec![42; 256 * 1024 + 17];
        let expected = payload.clone();
        let server_task = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let acceptor = TlsAcceptor::from(Arc::new(server));
            if let Ok(mut stream) = acceptor.accept(tcp).await {
                let mut request = [0; 4];
                stream.read_exact(&mut request).await.unwrap();
                assert_eq!(&request, b"read");
                // A partial response must reach the client without waiting for a full batch.
                stream.write_all(&payload[..32]).await.unwrap();
                stream.flush().await.unwrap();
                stream.read_exact(&mut request).await.unwrap();
                assert_eq!(&request, b"next");
                stream.write_all(&payload[32..]).await.unwrap();
                stream.flush().await.unwrap();
                if clean_shutdown {
                    stream.shutdown().await.unwrap();
                }
            }
        });
        let mut http = HttpConnector::new();
        http.enforce_http(false);
        let mut connector = S3HttpsConnector {
            http,
            tls: TlsConnector::from(Arc::new(client)),
        };
        let result = async {
            let uri = format!("https://{}:{}/", hostname, port).parse().unwrap();
            let mut stream = connector.call(uri).await?;
            stream.write_all(b"read").await?;
            let mut prefix = [0; 128];
            let read =
                tokio::time::timeout(Duration::from_secs(5), stream.read(&mut prefix)).await??;
            assert_eq!(read, 32);
            let mut response = prefix[..read].to_vec();
            stream.write_all(b"next").await?;
            let result = stream.read_to_end(&mut response).await;
            assert_eq!(response, expected);
            result?;
            Ok(())
        }
        .await;
        server_task.await.unwrap();
        result
    }

    fn certificate_error(error: BoxError) -> rustls::CertificateError {
        let error = error
            .downcast::<io::Error>()
            .unwrap()
            .into_inner()
            .unwrap()
            .downcast::<rustls::Error>()
            .unwrap();
        match *error {
            rustls::Error::InvalidCertificate(error) => error,
            error => panic!("expected a certificate error, got {:?}", error),
        }
    }

    #[tokio::test]
    async fn test_trusted_server_reads_and_writes() {
        check_server_certificate(true, "localhost", true)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_untrusted_server_is_rejected() {
        let error = check_server_certificate(false, "localhost", true)
            .await
            .unwrap_err();
        assert_eq!(
            certificate_error(error),
            rustls::CertificateError::UnknownIssuer
        );
    }

    #[tokio::test]
    async fn test_truncated_tls_stream_returns_error_after_data() {
        let error = check_server_certificate(true, "localhost", false)
            .await
            .unwrap_err();
        assert_eq!(
            error.downcast::<io::Error>().unwrap().kind(),
            io::ErrorKind::UnexpectedEof
        );
    }

    #[tokio::test]
    async fn test_wrong_server_name_is_rejected() {
        let error = check_server_certificate(true, "127.0.0.1", true)
            .await
            .unwrap_err();
        assert!(matches!(
            certificate_error(error),
            rustls::CertificateError::NotValidForName
                | rustls::CertificateError::NotValidForNameContext { .. }
        ));
    }
}
