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

use hyper::{Method, server::conn::AddrStream};
use security::{SecurityConfig, TlsPeerIdentity, TlsStream, match_peer_names};

/// Captures peer identity before Hyper drives the lazy TLS handshake.
pub trait ServerConnection {
    /// Returns a shared TLS identity when per-request CN checks are enabled.
    fn peer_identity(&self) -> Option<TlsPeerIdentity>;
}

impl ServerConnection for TlsStream<AddrStream> {
    fn peer_identity(&self) -> Option<TlsPeerIdentity> {
        TlsStream::peer_identity(self)
    }
}

impl ServerConnection for AddrStream {
    fn peer_identity(&self) -> Option<TlsPeerIdentity> {
        None
    }
}

/// Enforces the CN allowlist on protected routes when TLS is enabled.
pub fn is_authorized(
    config: &SecurityConfig,
    peer_identity: Option<&TlsPeerIdentity>,
    method: &Method,
    path: &str,
) -> bool {
    if config.ca_path.is_empty() || config.cert_allowed_cn.is_empty() {
        return true;
    }
    // Keep the existing public GET routes available to probes and scrapers.
    // Other routes can change configuration or expose user data in region keys.
    if matches!(
        (method, path),
        (&Method::GET, "/metrics")
            | (&Method::GET, "/status")
            | (&Method::GET, "/config")
            | (&Method::GET, "/debug/pprof/profile")
    ) {
        return true;
    }
    peer_identity
        .and_then(TlsPeerIdentity::common_name)
        .is_some_and(|cn| match_peer_names(&config.cert_allowed_cn, cn))
}

#[cfg(test)]
mod tests {
    use std::{
        convert::{Infallible, TryFrom, TryInto},
        fs, io,
        sync::Arc,
        time::Duration,
    };

    use hyper::{
        Body, Request, Response, Server, StatusCode,
        client::conn::SendRequest,
        server::{accept::Accept, conn::AddrIncoming},
        service::{make_service_fn, service_fn},
    };
    use rcgen::{
        BasicConstraints, BmpString, Certificate, CertificateParams, DnType, DnValue,
        ExtendedKeyUsagePurpose, IsCa, KeyPair, KeyUsagePurpose, PrintableString,
    };
    use rustls::{ClientConfig, RootCertStore, pki_types::PrivateKeyDer};
    use security::SecurityManager;
    use tikv_util::Either;
    use tokio::{
        io::{AsyncRead, AsyncWrite},
        net::TcpStream,
        sync::oneshot,
        task::JoinHandle,
        time::timeout,
    };

    use super::*;

    fn certificate(
        issuer: Option<&(Certificate, KeyPair)>,
        cn: Option<DnValue>,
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
                    ExtendedKeyUsagePurpose::ServerAuth,
                    ExtendedKeyUsagePurpose::ClientAuth,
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

    fn serve<I, C>(
        incoming: I,
        config: SecurityConfig,
        gc_engines: Option<(kvengine::Engine, rfengine::RfEngine)>,
    ) -> (oneshot::Sender<()>, JoinHandle<()>)
    where
        I: Accept<Conn = C, Error = io::Error> + Send + 'static,
        C: ServerConnection + AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let config = Arc::new(config);
        let server = Server::builder(incoming).serve(make_service_fn(move |conn: &C| {
            let peer_identity = conn.peer_identity();
            if let Some(identity) = &peer_identity {
                // Hyper captures the handle before the lazy handshake runs.
                assert!(identity.common_name().is_none());
            }
            let config = config.clone();
            let gc_engines = gc_engines.clone();
            std::future::ready(Ok::<_, Infallible>(service_fn(
                move |req: Request<Body>| {
                    let config = config.clone();
                    let peer_identity = peer_identity.clone();
                    let gc_engines = gc_engines.clone();
                    async move {
                        if !is_authorized(
                            &config,
                            peer_identity.as_ref(),
                            req.method(),
                            req.uri().path(),
                        ) {
                            return Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::FORBIDDEN)
                                    .body(Body::empty())
                                    .unwrap(),
                            );
                        }
                        if let Some((kv, raft)) = gc_engines {
                            if req.method() == Method::GET
                                && matches!(
                                    req.uri().path(),
                                    "/kvengine/gc_file_refs" | "/kvengine/files"
                                )
                            {
                                return Ok(super::super::StatusServer::dump_kvengine_stats(
                                    req, &kv, &raft,
                                )
                                .await
                                .unwrap());
                            }
                        }
                        Ok(Response::new(Body::empty()))
                    }
                },
            )))
        }));
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            server
                .with_graceful_shutdown(async move {
                    let _ = shutdown_rx.await;
                })
                .await
                .unwrap();
        });
        (shutdown_tx, task)
    }

    async fn request_with_body(
        sender: &mut SendRequest<Body>,
        method: Method,
        path: &str,
    ) -> (StatusCode, hyper::body::Bytes) {
        let request = Request::builder()
            .method(method)
            .uri(path)
            .body(Body::empty())
            .unwrap();
        let response = timeout(Duration::from_secs(5), sender.send_request(request))
            .await
            .unwrap()
            .unwrap();
        let status = response.status();
        let body = hyper::body::to_bytes(response.into_body()).await.unwrap();
        (status, body)
    }

    async fn request(sender: &mut SendRequest<Body>, method: Method, path: &str) -> StatusCode {
        request_with_body(sender, method, path).await.0
    }

    #[tokio::test]
    async fn test_tls_status_routes_require_allowed_cn_except_public_gets() {
        let ca = certificate(None, Some("test CA".into()));
        let allowed = certificate(Some(&ca), Some("allowed".into()));
        let wrong = certificate(Some(&ca), Some("other".into()));
        let missing = certificate(Some(&ca), None);
        let nul = certificate(Some(&ca), Some("allowed\0other".into()));
        let case_mismatch = certificate(Some(&ca), Some("Allowed".into()));
        let printable = certificate(
            Some(&ca),
            Some(DnValue::PrintableString(
                PrintableString::try_from("allowed").unwrap(),
            )),
        );
        let legacy = certificate(
            Some(&ca),
            Some(DnValue::BmpString(BmpString::try_from("allowed").unwrap())),
        );
        let other_ca = certificate(None, Some("other CA".into()));
        let untrusted = certificate(Some(&other_ca), Some("allowed".into()));

        let dir = tempfile::tempdir().unwrap();
        let ca_path = dir.path().join("ca.pem");
        let cert_path = dir.path().join("server.pem");
        let key_path = dir.path().join("server.key");
        fs::write(&ca_path, ca.0.pem()).unwrap();
        fs::write(&cert_path, allowed.0.pem()).unwrap();
        fs::write(&key_path, allowed.1.serialize_pem()).unwrap();

        #[cfg(feature = "testexport")]
        let (engine, _apply_sender) = kvengine::test_engine::new_test_engine();
        #[cfg(feature = "testexport")]
        let raft_dir = tempfile::tempdir().unwrap();
        #[cfg(feature = "testexport")]
        let gc_engines = {
            let raft = rfengine::RfEngine::open(
                raft_dir.path(),
                &rfengine::RfEngineConfig::default(),
                None,
                None,
            )
            .unwrap();
            let mut ident = kvproto::raft_serverpb::StoreIdent::default();
            ident.set_cluster_id(11);
            ident.set_store_id(22);
            rfengine::save_store_ident(&raft, &ident);
            let mut wb = rfengine::WriteBatch::new();
            wb.set_state(0, 0, 0, rfengine::WITNESS_DFS_GC_FENCE_KEY, b"1");
            raft.write(wb).unwrap();
            Some((engine.engine.clone(), raft))
        };
        #[cfg(not(feature = "testexport"))]
        let gc_engines = None;

        for enforce_cn in [true, false] {
            let config = SecurityConfig {
                ca_path: ca_path.to_str().unwrap().to_owned(),
                cert_path: cert_path.to_str().unwrap().to_owned(),
                key_path: key_path.to_str().unwrap().to_owned(),
                cert_allowed_cn: if enforce_cn {
                    ["unused", "allowed"]
                        .iter()
                        .map(|cn| (*cn).to_owned())
                        .collect()
                } else {
                    Default::default()
                },
                ..Default::default()
            };
            let incoming = AddrIncoming::bind(&"127.0.0.1:0".parse().unwrap()).unwrap();
            let addr = incoming.local_addr();
            let Either::Right(acceptor) = SecurityManager::new(&config)
                .unwrap()
                .acceptor(incoming)
                .unwrap()
            else {
                panic!("TLS acceptor expected");
            };
            let (shutdown_tx, server) = serve(acceptor, config, gc_engines.clone());

            for version in [&rustls::version::TLS12, &rustls::version::TLS13] {
                let cases = [
                    ("allowed", Some(&allowed), true),
                    ("PrintableString", Some(&printable), true),
                    ("wrong CN", Some(&wrong), false),
                    ("missing CN", Some(&missing), false),
                    ("no certificate", None, false),
                    ("embedded NUL", Some(&nul), false),
                    ("case mismatch", Some(&case_mismatch), false),
                    ("legacy BMPString", Some(&legacy), false),
                    ("untrusted CA", Some(&untrusted), false),
                ];
                for (name, client_cert, cn_matches) in cases {
                    let mut roots = RootCertStore::empty();
                    roots.add(ca.0.der().clone()).unwrap();
                    let builder = ClientConfig::builder_with_provider(Arc::new(
                        rustls::crypto::ring::default_provider(),
                    ))
                    .with_protocol_versions(&[version])
                    .unwrap()
                    .with_root_certificates(roots);
                    let config = match client_cert {
                        Some((cert, key)) => builder
                            .with_client_auth_cert(
                                vec![cert.der().clone()],
                                PrivateKeyDer::try_from(key.serialize_der()).unwrap(),
                            )
                            .unwrap(),
                        None => builder.with_no_client_auth(),
                    };
                    let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
                    let stream = TcpStream::connect(addr).await.unwrap();
                    let connection = timeout(Duration::from_secs(5), async {
                        let tls = connector
                            .connect("localhost".try_into().unwrap(), stream)
                            .await?;
                        let (mut sender, connection) = hyper::client::conn::handshake(tls).await?;
                        let task = tokio::spawn(connection);
                        // Untrusted certificates must fail even on a public route.
                        let response = sender
                            .send_request(Request::get("/status").body(Body::empty()).unwrap())
                            .await;
                        match response {
                            Ok(response) => {
                                assert_eq!(response.status(), StatusCode::OK);
                                hyper::body::to_bytes(response.into_body()).await?;
                                Ok((sender, task))
                            }
                            Err(err) => {
                                let _ = task.await.unwrap();
                                Err(Box::<dyn std::error::Error>::from(err))
                            }
                        }
                    })
                    .await
                    .unwrap();
                    if name == "untrusted CA" {
                        assert!(connection.is_err(), "{}, {:?}", name, version);
                        continue;
                    }
                    let (mut sender, task) = connection.unwrap();
                    let protected_status = if !enforce_cn || cn_matches {
                        StatusCode::OK
                    } else {
                        StatusCode::FORBIDDEN
                    };
                    // Reuse one connection across protected and public requests.
                    for (method, path, expected) in [
                        (Method::POST, "/config", protected_status),
                        (Method::GET, "/metrics", StatusCode::OK),
                        (Method::GET, "/config?full=true", StatusCode::OK),
                        (Method::GET, "/debug/pprof/profile", StatusCode::OK),
                        (Method::GET, "/region/1", protected_status),
                        (Method::POST, "/metrics", protected_status),
                        (Method::GET, "/status/", protected_status),
                        (Method::PUT, "/fail/test", protected_status),
                    ] {
                        assert_eq!(
                            request(&mut sender, method, path).await,
                            expected,
                            "{name}, {version:?}, enforce_cn={enforce_cn}, {path}"
                        );
                    }
                    #[cfg(feature = "testexport")]
                    {
                        let (status, body) =
                            request_with_body(&mut sender, Method::GET, "/kvengine/gc_file_refs")
                                .await;
                        assert_eq!(status, protected_status, "{name}, {version:?}");
                        if status == StatusCode::OK {
                            let refs: rfstore::store::file_refs::GcFileReferences =
                                serde_json::from_slice(&body).unwrap();
                            assert_eq!(
                                refs.version,
                                rfstore::store::file_refs::GC_FILE_REFERENCES_VERSION
                            );
                            assert_eq!((refs.cluster_id, refs.store_id), (11, 22));
                            assert!(refs.gc_fenced);
                        }
                        assert_eq!(
                            request(&mut sender, Method::GET, "/kvengine/files").await,
                            if protected_status == StatusCode::OK {
                                StatusCode::SERVICE_UNAVAILABLE
                            } else {
                                StatusCode::FORBIDDEN
                            },
                            "{name}, {version:?}"
                        );
                    }
                    drop(sender);
                    task.await.unwrap().unwrap();
                }
            }
            shutdown_tx.send(()).unwrap();
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_plain_status_routes_keep_allowlist_disabled() {
        let config = SecurityConfig {
            cert_allowed_cn: ["allowed"].iter().map(|cn| (*cn).to_owned()).collect(),
            ..Default::default()
        };
        let incoming = AddrIncoming::bind(&"127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = incoming.local_addr();
        let (shutdown_tx, server) = serve(incoming, config, None);
        let stream = TcpStream::connect(addr).await.unwrap();
        let (mut sender, connection) = hyper::client::conn::handshake(stream).await.unwrap();
        let task = tokio::spawn(connection);
        assert_eq!(
            request(&mut sender, Method::POST, "/config").await,
            StatusCode::OK
        );
        drop(sender);
        task.await.unwrap().unwrap();
        shutdown_tx.send(()).unwrap();
        server.await.unwrap();
    }
}
