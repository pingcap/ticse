// Copyright 2017 TiKV Project Authors. Licensed under Apache-2.0.

#[macro_use]
extern crate serde_derive;

use std::{
    borrow::Cow,
    error::Error,
    fs::{self, File},
    io::Read,
    net::{AddrParseError, SocketAddr},
    ops::Deref,
    str::FromStr,
    sync::{Arc, Mutex},
    time::SystemTime,
};

use cloud::KmsProvider;
use cloud_encryption::MasterKey;
use collections::HashSet;
use encryption::EncryptionConfig;
use grpcio::{
    CertificateRequestType, Channel, ChannelBuilder, ChannelCredentialsBuilder, CheckResult,
    RpcContext, RpcStatus, RpcStatusCode, ServerBuilder, ServerChecker, ServerCredentialsBuilder,
    ServerCredentialsFetcher,
};
use kvproto::encryptionpb::MasterKeyKms;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Default)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct SecurityConfig {
    pub tls: TlsConfig,
    // Test purpose only.
    #[serde(skip)]
    pub override_ssl_target: String,
    pub cert_allowed_cn: HashSet<String>,
    pub redact_info_log: Option<bool>,
    pub encryption: EncryptionConfig,
    pub master_key: cloud_encryption::MasterKeyConfig,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Default)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct TlsConfig {
    pub options: TlsOptions,
    pub ca_path: String,
    pub cert_path: String,
    pub key_path: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Default)]
#[serde(tag = "mode")]
#[serde(rename_all = "kebab-case")]
pub enum TlsOptions {
    #[default]
    Disabled,
    Permissive(PermissiveConfig),
    Strict,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Default)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct PermissiveConfig {
    pub addr: String,
    pub allowed_endpoints: HashSet<Endpoint>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Default, Eq, Hash)]
#[serde(rename_all = "kebab-case")]
pub enum Endpoint {
    #[default]
    Tikv,
    TiflashProxy,
    Pd,
}

/// Checks and opens key file. Returns `Ok(None)` if the path is empty.
///
///  # Arguments
///
///  - `tag`: only used in the error message, like "ca key", "cert key",
///    "private key", etc.
fn check_key_file(tag: &str, path: &str) -> Result<Option<File>, Box<dyn Error>> {
    if path.is_empty() {
        return Ok(None);
    }
    match File::open(path) {
        Err(e) => Err(format!("failed to open {} to load {}: {:?}", path, tag, e).into()),
        Ok(f) => Ok(Some(f)),
    }
}

/// Loads key file content. Returns `Ok(vec![])` if the path is empty.
fn load_key(tag: &str, path: &str) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut key = vec![];
    let f = check_key_file(tag, path)?;
    match f {
        None => return Ok(vec![]),
        Some(mut f) => {
            if let Err(e) = f.read_to_end(&mut key) {
                return Err(format!("failed to load {} from path {}: {:?}", tag, path, e).into());
            }
        }
    }
    Ok(key)
}

type CertResult = Result<(Vec<u8>, Vec<u8>, Vec<u8>), Box<dyn Error>>;

type Pem = Box<[u8]>;

pub struct Secret(pub Pem);

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Secret").finish()
    }
}

#[derive(Debug)]
pub struct ClientSuite {
    pub ca: Pem,
    pub client_cert: Pem,
    pub client_key: Secret,
}

impl SecurityConfig {
    /// Validates ca, cert and private key.
    pub fn validate(&self) -> Result<(), Box<dyn Error>> {
        if self.tls.options == TlsOptions::Disabled {
            return Ok(());
        }

        let ca_path = &self.tls.ca_path;
        let cert_path = &self.tls.cert_path;
        let key_path = &self.tls.key_path;
        check_key_file("ca key", ca_path)?;
        check_key_file("cert key", cert_path)?;
        check_key_file("private key", key_path)?;

        // TODO: validate whether ca, cert and private key match.
        if ca_path.is_empty() || cert_path.is_empty() || key_path.is_empty() {
            return Err("ca, cert and private key should be all configured.".into());
        }

        Ok(())
    }

    /// Load certificates from the given file path.
    /// Return ca, cert, key after successful read.
    pub fn load_certs(&self) -> CertResult {
        let ca = load_key("CA", &self.tls.ca_path)?;
        let cert = load_key("certificate", &self.tls.cert_path)?;
        let key = load_key("private key", &self.tls.key_path)?;
        if ca.is_empty() || cert.is_empty() || key.is_empty() {
            return Err("ca, cert and private key should be all configured.".into());
        }
        Ok((ca, cert, key))
    }

    /// Determine if the cert file has been modified.
    /// If modified, update the timestamp of this modification.
    pub fn is_modified(&self, last: &mut Option<SystemTime>) -> Result<bool, Box<dyn Error>> {
        let this = fs::metadata(&self.tls.cert_path)?.modified()?;
        if let Some(last) = last {
            if *last == this {
                return Ok(false);
            }
        }
        *last = Some(this);
        Ok(true)
    }

    pub async fn new_master_key(&self) -> MasterKey {
        if self.master_key.vendor == "aws" {
            let mut kms_cfg = MasterKeyKms::default();
            kms_cfg.key_id = self.master_key.key_id.clone();
            kms_cfg.vendor = self.master_key.vendor.clone();
            kms_cfg.endpoint = self.master_key.endpoint.clone();
            kms_cfg.region = self.master_key.region.clone();
            let conf = cloud::kms::Config::from_proto(kms_cfg).unwrap();
            let aws_kms = aws::AwsKms::new(conf).unwrap();
            let encrypted_key =
                cloud::EncryptedKey::new(base64::decode(&self.master_key.cipher_text).unwrap())
                    .unwrap();
            let master_key_plain_text = aws_kms.decrypt_data_key(&encrypted_key).await.unwrap();
            return MasterKey::new(&master_key_plain_text);
        } else if self.master_key.vendor == "test" {
            let mut master_key = self.master_key.key_id.as_bytes().to_vec();
            master_key.resize(32, 11);
            return MasterKey::new(&master_key);
        }
        // use a fixed master key for test.
        let master_key = vec![1u8; 32];
        MasterKey::new(&master_key)
    }
}

#[derive(Default)]
pub struct SecurityManager {
    cfg: Arc<SecurityConfig>,
}

#[derive(Clone, PartialEq)]
pub struct Address<'a> {
    inner: Cow<'a, str>,
    ty: Endpoint,
}

impl<'a> Deref for Address<'a> {
    type Target = str;

    fn deref(&self) -> &str {
        self.inner.as_ref()
    }
}

impl<'a> Address<'a> {
    pub fn new<T: 'a + AsRef<str> + ?Sized>(addr: &'a T, ty: Endpoint) -> Self {
        Self {
            inner: Cow::Borrowed(addr.as_ref()),
            ty,
        }
    }

    pub fn owned(addr: String, ty: Endpoint) -> Self {
        Self {
            inner: Cow::Owned(addr),
            ty,
        }
    }

    pub fn get(&self) -> &str {
        self.inner.as_ref()
    }

    pub fn take(self) -> String {
        self.inner.into_owned()
    }

    pub fn endpoint(&self) -> Endpoint {
        self.ty
    }
}

impl SecurityManager {
    pub fn new(cfg: &SecurityConfig) -> Result<SecurityManager, Box<dyn Error>> {
        Ok(SecurityManager {
            cfg: Arc::new(cfg.clone()),
        })
    }

    pub fn client_suite(&self) -> Result<ClientSuite, Box<dyn Error>> {
        let (ca, cert, key) = self.cfg.load_certs()?;
        Ok(ClientSuite {
            ca: ca.into_boxed_slice(),
            client_cert: cert.into_boxed_slice(),
            client_key: Secret(key.into_boxed_slice()),
        })
    }

    pub fn connect(&self, cb: ChannelBuilder, addr: Address<'_>) -> Channel {
        let dest = &addr.inner;
        match self.cfg.tls.options {
            TlsOptions::Disabled => cb.connect(dest),
            TlsOptions::Permissive(ref c) => {
                if c.allowed_endpoints.contains(&addr.ty) {
                    self.connect_with_tls(cb, dest)
                } else {
                    cb.connect(dest)
                }
            }
            TlsOptions::Strict => self.connect_with_tls(cb, dest),
        }
    }

    fn connect_with_tls(&self, mut cb: ChannelBuilder, addr: &str) -> Channel {
        if !self.cfg.override_ssl_target.is_empty() {
            cb = cb.override_ssl_target(self.cfg.override_ssl_target.clone());
        }
        // Fill in empty certificate information if read fails.
        // Returning empty certificates delays error processing until
        // actual connection in grpc.
        let (ca, cert, key) = self.cfg.load_certs().unwrap_or_default();

        let cred = ChannelCredentialsBuilder::new()
            .root_cert(ca)
            .cert(cert, key)
            .build();
        cb.secure_connect(addr, cred)
    }

    pub fn bind(
        &self,
        mut sb: ServerBuilder,
        addr: &str,
        port: u16,
    ) -> Result<ServerBuilder, AddrParseError> {
        match self.cfg.tls.options {
            TlsOptions::Disabled => Ok(sb.bind(addr, port)),
            TlsOptions::Permissive(ref c) => {
                sb = sb.bind(addr, port);
                let secure_addr = SocketAddr::from_str(&c.addr)?;
                Ok(self.bind_with_tls(sb, &secure_addr.ip().to_string(), secure_addr.port()))
            }
            TlsOptions::Strict => Ok(self.bind_with_tls(sb, addr, port)),
        }
    }

    fn bind_with_tls(&self, mut sb: ServerBuilder, addr: &str, port: u16) -> ServerBuilder {
        if !self.cfg.cert_allowed_cn.is_empty() {
            let cn_checker = CnChecker {
                allowed_cn: Arc::new(self.cfg.cert_allowed_cn.clone()),
            };
            sb = sb.add_checker(cn_checker);
        }
        let fetcher = Box::new(Fetcher {
            cfg: self.cfg.clone(),
            last_modified_time: Arc::new(Mutex::new(None)),
        });
        sb.bind_with_fetcher(
            addr,
            port,
            fetcher,
            CertificateRequestType::RequestAndRequireClientCertificateAndVerify,
        )
    }
}

#[derive(Clone)]
struct CnChecker {
    allowed_cn: Arc<HashSet<String>>,
}

impl ServerChecker for CnChecker {
    fn check(&mut self, ctx: &RpcContext<'_>) -> CheckResult {
        match check_common_name(&self.allowed_cn, ctx) {
            Ok(()) => CheckResult::Continue,
            Err(reason) => CheckResult::Abort(RpcStatus::with_message(
                RpcStatusCode::UNAUTHENTICATED,
                format!(
                    "Common name check fail, reason: {}, cert_allowed_cn: {:?}",
                    reason, self.allowed_cn
                ),
            )),
        }
    }

    fn box_clone(&self) -> Box<dyn ServerChecker> {
        Box::new(self.clone())
    }
}

struct Fetcher {
    cfg: Arc<SecurityConfig>,
    last_modified_time: Arc<Mutex<Option<SystemTime>>>,
}

impl ServerCredentialsFetcher for Fetcher {
    // Retrieves updated credentials. When returning `None` or
    // error, gRPC will continue to use the previous certificates
    // returned by the method.
    fn fetch(&self) -> Result<Option<ServerCredentialsBuilder>, Box<dyn Error>> {
        if let Ok(mut last) = self.last_modified_time.try_lock() {
            // Reload only when cert is modified.
            if self.cfg.is_modified(&mut last)? {
                let (ca, cert, key) = self.cfg.load_certs()?;
                let new_cred = ServerCredentialsBuilder::new()
                    .add_cert(cert, key)
                    .root_cert(
                        ca,
                        CertificateRequestType::RequestAndRequireClientCertificateAndVerify,
                    );
                Ok(Some(new_cred))
            } else {
                Ok(None)
            }
        } else {
            Ok(None)
        }
    }
}

/// Check peer CN with cert-allowed-cn field.
/// Return true when the match is successful (support wildcard pattern).
/// Skip the check when the secure channel is not used.
fn check_common_name(
    cert_allowed_cn: &HashSet<String>,
    ctx: &RpcContext<'_>,
) -> Result<(), String> {
    if let Some(auth_ctx) = ctx.auth_context() {
        if let Some(auth_property) = auth_ctx
            .into_iter()
            .find(|x| x.name() == "x509_common_name")
        {
            let peer_cn = auth_property.value_str().unwrap();
            if match_peer_names(cert_allowed_cn, peer_cn) {
                Ok(())
            } else {
                Err(format!("x509_common_name from peer is {}", peer_cn))
            }
        } else {
            Err("x509_common_name doesn't exist".to_owned())
        }
    } else {
        Ok(())
    }
}

/// Check peer CN with a set of allowed CN.
pub fn match_peer_names(allowed_cn: &HashSet<String>, name: &str) -> bool {
    for cn in allowed_cn {
        if cn == name {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use std::{fs, io::Write};

    use tempfile::Builder;

    use super::*;

    #[test]
    fn test_security() {
        let cfg = SecurityConfig::default();
        // default is disable secure connection.
        cfg.validate().unwrap();
        let mgr = SecurityManager::new(&cfg).unwrap();
        assert!(mgr.cfg.ca_path.is_empty());
        assert!(mgr.cfg.cert_path.is_empty());
        assert!(mgr.cfg.key_path.is_empty());

        let assert_cfg = |c: fn(&mut SecurityConfig), valid: bool| {
            let mut invalid_cfg = cfg.clone();
            c(&mut invalid_cfg);
            assert_eq!(invalid_cfg.validate().is_ok(), valid);
        };

        // invalid path should be rejected.
        assert_cfg(
            |c| {
                c.ca_path = "invalid ca path".to_owned();
                c.cert_path = "invalid cert path".to_owned();
                c.key_path = "invalid key path".to_owned();
            },
            false,
        );

        let temp = Builder::new().prefix("test_cred").tempdir().unwrap();
        let example_ca = temp.path().join("ca");
        let example_cert = temp.path().join("cert");
        let example_key = temp.path().join("key");
        for (id, f) in [&example_ca, &example_cert, &example_key]
            .iter()
            .enumerate()
        {
            fs::write(f, [id as u8]).unwrap();
        }

        let mut c = cfg.clone();
        c.cert_path = format!("{}", example_cert.display());
        c.key_path = format!("{}", example_key.display());
        // incomplete configuration.
        c.validate().unwrap_err();

        // data should be loaded from file after validating.
        c.ca_path = format!("{}", example_ca.display());
        c.validate().unwrap();

        let (ca, cert, key) = c.load_certs().unwrap_or_default();
        assert_eq!(ca, vec![0]);
        assert_eq!(cert, vec![1]);
        assert_eq!(key, vec![2]);
    }

    #[test]
    fn test_modify_file() {
        let mut file = Builder::new().prefix("test_modify").tempfile().unwrap();
        let cfg = SecurityConfig {
            cert_path: file.path().to_str().unwrap().to_owned(),
            ..Default::default()
        };

        let mut last = None;
        assert!(cfg.is_modified(&mut last).unwrap());
        assert!(!cfg.is_modified(&mut last).unwrap());

        std::thread::sleep(std::time::Duration::from_millis(10));
        writeln!(file, "something").unwrap();
        assert!(cfg.is_modified(&mut last).unwrap());
        assert!(!cfg.is_modified(&mut last).unwrap());
    }
}
