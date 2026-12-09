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

#[cfg(test)]
mod tests {
    use std::{io, sync::Arc, time::Duration};

    use hyper::service::Service;
    use rcgen::{CertifiedKey, generate_simple_self_signed};
    use rustls::{ClientConfig, RootCertStore, ServerConfig, pki_types::PrivatePkcs8KeyDer};
    use tikv_util::errors::BoxError;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    use tokio_rustls::TlsAcceptor;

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
        let mut http = hyper_util::client::legacy::connect::HttpConnector::new();
        http.enforce_http(false);
        let mut connector = hyper_rustls::HttpsConnectorBuilder::new()
            .with_tls_config(client)
            .https_only()
            .enable_http1()
            .wrap_connector(http);
        let result = async {
            let uri = format!("https://{}:{}/", hostname, port).parse().unwrap();
            let mut stream = hyper_util::rt::TokioIo::new(connector.call(uri).await?);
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
        // hyper-rustls adds an IO-error wrapper around the TLS handshake error.
        let error = error
            .downcast::<io::Error>()
            .unwrap()
            .into_inner()
            .unwrap()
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
