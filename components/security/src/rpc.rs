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

//! TLS for gRPC connections that run on the store's own tasks.
//!
//! Certificates follow the rules of [`SecurityManager::bind`] and
//! [`SecurityManager::connect`], which do the same for grpcio's connections:
//! both sides need a certificate of the configured CA, and a new connection
//! uses new files as soon as the certificate file changes.

use std::{
    convert::TryFrom,
    io,
    sync::{Arc, Mutex},
    time::SystemTime,
};

use rustls::{ClientConfig, ServerConfig, pki_types::ServerName, server::WebPkiClientVerifier};
use tikv_util::{error, info};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_rustls::{TlsAcceptor, TlsConnector, client, server};
use x509_parser::parse_x509_certificate;

use crate::{
    SecurityConfig, SecurityManager,
    http::{
        certificate_common_name, load_certs, load_key, load_root_store, rustls_crypto_provider,
    },
    match_peer_names,
};

const ALPN: &[u8] = b"h2";

/// What is made from the certificate files, made again after they change.
struct Reloaded<C> {
    cfg: Arc<SecurityConfig>,
    load: fn(&SecurityConfig) -> io::Result<C>,
    latest: Mutex<Option<(SystemTime, Arc<C>)>>,
}

impl<C> Reloaded<C> {
    fn new(cfg: Arc<SecurityConfig>, load: fn(&SecurityConfig) -> io::Result<C>) -> Self {
        Self {
            cfg,
            load,
            latest: Mutex::new(None),
        }
    }

    /// Keeps the previous files' result if the new ones can't be used, and
    /// tries again at the next call. The three files don't change at once.
    fn get(&self) -> io::Result<Arc<C>> {
        let mut latest = self.latest.lock().unwrap();
        let fresh = std::fs::metadata(&self.cfg.cert_path)
            .and_then(|file| file.modified())
            .and_then(|modified| match &*latest {
                Some((seen, made)) if *seen == modified => Ok((modified, made.clone())),
                seen => {
                    let made = Arc::new((self.load)(&self.cfg)?);
                    if seen.is_some() {
                        info!("reloaded the certificates of gRPC connections");
                    }
                    Ok((modified, made))
                }
            });
        let err = match fresh {
            Ok(fresh) => return Ok(latest.insert(fresh).1.clone()),
            Err(err) => err,
        };
        let Some((_, made)) = &*latest else {
            return Err(err);
        };
        error!("failed to reload the certificates of gRPC connections"; "err" => ?err);
        Ok(made.clone())
    }
}

/// The server's side of TLS.
pub struct RpcAcceptor(Reloaded<ServerConfig>);

impl RpcAcceptor {
    /// Returns the connection, and whether its client may use the store. A
    /// client that may not still gets a connection, to be told so.
    pub async fn accept<S>(&self, io: S) -> io::Result<(server::TlsStream<S>, Result<(), String>)>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let stream = TlsAcceptor::from(self.0.get()?).accept(io).await?;
        let allowed = check_peer(&self.0.cfg, stream.get_ref().1);
        Ok((stream, allowed))
    }
}

fn check_peer(cfg: &SecurityConfig, connection: &rustls::ServerConnection) -> Result<(), String> {
    let allowed = &cfg.cert_allowed_cn;
    if allowed.is_empty() {
        return Ok(());
    }
    let cert = connection.peer_certificates().and_then(<[_]>::first);
    let cert = cert.and_then(|cert| parse_x509_certificate(cert).ok());
    let reason = match cert.as_ref().and_then(|(_, c)| certificate_common_name(c)) {
        Some(name) if match_peer_names(allowed, name) => return Ok(()),
        Some(name) => format!("x509_common_name from peer is {name}"),
        None => "x509_common_name doesn't exist".to_owned(),
    };
    Err(format!(
        "Common name check fail, reason: {reason}, cert_allowed_cn: {allowed:?}"
    ))
}

/// The client's side of TLS.
pub struct RpcConnector(Reloaded<ClientConfig>);

impl RpcConnector {
    /// `host` is what the server's certificate must name: a host name or an IP
    /// address.
    pub async fn connect<S>(&self, io: S, host: &str) -> io::Result<client::TlsStream<S>>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let name = match self.0.cfg.override_ssl_target.as_str() {
            "" => host.trim_start_matches('[').trim_end_matches(']'),
            name => name,
        };
        let name = ServerName::try_from(name.to_owned()).map_err(io::Error::other)?;
        TlsConnector::from(self.0.get()?).connect(name, io).await
    }
}

impl SecurityManager {
    /// Returns `None` if the store doesn't use TLS, or an error if it can't use
    /// the configured files.
    pub fn rpc_acceptor(&self) -> io::Result<Option<RpcAcceptor>> {
        if self.cfg.ca_path.is_empty() {
            return Ok(None);
        }
        let acceptor = RpcAcceptor(Reloaded::new(self.cfg.clone(), |cfg| {
            let provider = rustls_crypto_provider();
            let roots = Arc::new(load_root_store(&cfg.ca_path)?);
            let verifier = WebPkiClientVerifier::builder_with_provider(roots, provider.clone())
                .build()
                .map_err(io::Error::other)?;
            let mut tls = ServerConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .map_err(io::Error::other)?
                .with_client_cert_verifier(verifier)
                .with_single_cert(load_certs(&cfg.cert_path)?, load_key(&cfg.key_path)?)
                .map_err(io::Error::other)?;
            tls.alpn_protocols = vec![ALPN.to_vec()];
            Ok(tls)
        }));
        acceptor.0.get()?;
        Ok(Some(acceptor))
    }

    /// Returns `None` if the store doesn't use TLS.
    pub fn rpc_connector(&self) -> Option<RpcConnector> {
        if self.cfg.ca_path.is_empty() {
            return None;
        }
        Some(RpcConnector(Reloaded::new(self.cfg.clone(), |cfg| {
            let mut tls = ClientConfig::builder_with_provider(rustls_crypto_provider())
                .with_safe_default_protocol_versions()
                .map_err(io::Error::other)?
                .with_root_certificates(load_root_store(&cfg.ca_path)?)
                .with_client_auth_cert(load_certs(&cfg.cert_path)?, load_key(&cfg.key_path)?)
                .map_err(io::Error::other)?;
            tls.alpn_protocols = vec![ALPN.to_vec()];
            Ok(tls)
        })))
    }
}

#[cfg(test)]
mod tests {
    use std::{fs, path::Path, time::Duration};

    use tempfile::TempDir;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

    use super::*;
    use crate::http::tests::test_certificate;

    type Issued = (rcgen::Certificate, rcgen::KeyPair);

    /// Writes the files with a certificate time that no earlier call used.
    fn write(dir: &Path, ca: &Issued, cert: &Issued, key: &Issued, time: u64) {
        fs::write(dir.join("ca.pem"), ca.0.pem()).unwrap();
        fs::write(dir.join("key.pem"), key.1.serialize_pem()).unwrap();
        let path = dir.join("cert.pem");
        fs::write(&path, cert.0.pem()).unwrap();
        let file = fs::File::options().write(true).open(path).unwrap();
        file.set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(time))
            .unwrap();
    }

    fn manager(dir: &Path, allowed: &[&str]) -> SecurityManager {
        let path = |name| dir.join(name).to_str().unwrap().to_owned();
        SecurityManager::new(&SecurityConfig {
            ca_path: path("ca.pem"),
            cert_path: path("cert.pem"),
            key_path: path("key.pem"),
            cert_allowed_cn: allowed.iter().map(|cn| (*cn).to_owned()).collect(),
            ..Default::default()
        })
        .unwrap()
    }

    /// A manager whose certificate has this name and issuer.
    fn issued(ca: &Issued, cn: &str, allowed: &[&str]) -> (TempDir, SecurityManager) {
        let dir = tempfile::tempdir().unwrap();
        let cert = test_certificate(Some(ca), Some(cn));
        write(dir.path(), ca, &cert, &cert, 1);
        let manager = manager(dir.path(), allowed);
        (dir, manager)
    }

    /// Sends a byte each way. Returns what the server decided about the client.
    async fn talk(
        server: &RpcAcceptor,
        client: &RpcConnector,
        host: &str,
    ) -> io::Result<Result<(), String>> {
        let (a, b) = duplex(4096);
        let serve = async {
            let (mut io, allowed) = server.accept(a).await?;
            assert_eq!(io.get_ref().1.alpn_protocol(), Some(ALPN));
            let byte = io.read_u8().await?;
            io.write_u8(byte + 1).await?;
            io.flush().await?;
            Ok::<_, io::Error>(allowed)
        };
        let call = async {
            let mut io = client.connect(b, host).await?;
            io.write_u8(1).await?;
            io.flush().await?;
            assert_eq!(io.read_u8().await?, 2);
            Ok::<_, io::Error>(())
        };
        let (allowed, called) = tokio::join!(serve, call);
        called.and(allowed)
    }

    #[tokio::test]
    async fn test_both_sides_need_a_certificate_of_the_ca() {
        let ca = test_certificate(None, Some("CA"));
        let other = test_certificate(None, Some("other CA"));
        let (_a, store) = issued(&ca, "store", &["tidb", "store"]);
        let (_b, tidb) = issued(&ca, "tidb", &[]);
        let (_c, guest) = issued(&ca, "guest", &[]);
        let (dir, stranger) = issued(&other, "tidb", &[]);
        let server = store.rpc_acceptor().unwrap().unwrap();
        let connector = |m: &SecurityManager| m.rpc_connector().unwrap();

        assert_eq!(
            talk(&server, &connector(&tidb), "localhost").await.unwrap(),
            Ok(())
        );
        let refused = talk(&server, &connector(&guest), "localhost").await;
        let reason = refused.unwrap().unwrap_err();
        assert!(reason.contains("from peer is guest"), "{}", reason);

        // The certificate names localhost only.
        talk(&server, &connector(&tidb), "127.0.0.1")
            .await
            .unwrap_err();
        // Neither side trusts the other.
        talk(&server, &connector(&stranger), "localhost")
            .await
            .unwrap_err();
        // The client trusts the server, but not the other way around.
        fs::write(dir.path().join("ca.pem"), ca.0.pem()).unwrap();
        talk(&server, &connector(&stranger), "localhost")
            .await
            .unwrap_err();

        let plain = SecurityManager::default();
        assert!(plain.rpc_acceptor().unwrap().is_none());
        assert!(plain.rpc_connector().is_none());
    }

    #[tokio::test]
    async fn test_new_connections_use_new_files() {
        let old = test_certificate(None, Some("old CA"));
        let new = test_certificate(None, Some("new CA"));
        let (dir, store) = issued(&old, "store", &[]);
        let server = store.rpc_acceptor().unwrap().unwrap();
        let same = store.rpc_connector().unwrap();
        let (_a, before) = issued(&old, "tidb", &[]);
        let (_b, after) = issued(&new, "tidb", &[]);
        let before = before.rpc_connector().unwrap();
        let after = after.rpc_connector().unwrap();
        for client in [&before, &same] {
            talk(&server, client, "localhost").await.unwrap().unwrap();
        }
        talk(&server, &after, "localhost").await.unwrap_err();

        // The new key hasn't been written yet, so the old files stay in use.
        let cert = test_certificate(Some(&new), Some("store"));
        let wrong = test_certificate(Some(&new), Some("store"));
        write(dir.path(), &new, &cert, &wrong, 2);
        for client in [&before, &same] {
            talk(&server, client, "localhost").await.unwrap().unwrap();
        }

        // Only the key changes now, and not the certificate's time.
        write(dir.path(), &new, &cert, &cert, 2);
        for client in [&after, &same] {
            talk(&server, client, "localhost").await.unwrap().unwrap();
        }
        talk(&server, &before, "localhost").await.unwrap_err();
    }

    #[test]
    fn test_unusable_files_are_found_at_startup() {
        let ca = test_certificate(None, Some("CA"));
        let (dir, store) = issued(&ca, "store", &[]);
        fs::write(dir.path().join("key.pem"), "").unwrap();
        assert!(store.rpc_acceptor().is_err());
    }
}
