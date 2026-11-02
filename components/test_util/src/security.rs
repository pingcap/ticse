// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2023 PingCAP, Inc.

#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::{fs, io::Write, path::Path, sync::OnceLock};

use chrono::{Datelike, Duration, Utc};
use collections::HashSet;
use encryption_export::EncryptionConfig;
use grpcio::{ChannelCredentials, ChannelCredentialsBuilder};
use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa,
    KeyPair, KeyUsagePurpose, date_time_ymd,
};
use security::SecurityConfig;
use tempfile::TempDir;
use tikv_util::config::ReadableDuration;

/// Returns a TLS configuration backed by certificates shared by this test
/// process.
pub fn new_security_cfg(cn: Option<HashSet<String>>) -> SecurityConfig {
    let p = test_certificates_dir();
    SecurityConfig {
        ca_path: p.join("ca.pem").display().to_string(),
        cert_path: p.join("server.pem").display().to_string(),
        key_path: p.join("key.pem").display().to_string(),
        cert_reload_interval: ReadableDuration::ZERO,
        override_ssl_target: "".to_owned(),
        cert_allowed_cn: cn.unwrap_or_default(),
        encryption: EncryptionConfig::default(),
        redact_info_log: Some(true),
        master_key: Default::default(),
    }
}

/// Builds client credentials using the same certificates as `new_security_cfg`.
pub fn new_channel_cred() -> ChannelCredentials {
    let (ca, cert, key) = new_security_cfg(None)
        .load_certs()
        .expect("load generated test certificates");
    ChannelCredentialsBuilder::new()
        .root_cert(ca)
        .cert(cert, key)
        .build()
}

fn test_certificates_dir() -> &'static Path {
    // SecurityConfig owns only paths. Keep the shared directory alive for the
    // process so configurations remain valid across calls and threads.
    static CERTIFICATES: OnceLock<TempDir> = OnceLock::new();
    CERTIFICATES.get_or_init(generate_test_certificates).path()
}

fn certificate_params(names: Vec<String>, cn: &str) -> CertificateParams {
    let now = Utc::now();
    let not_before = now - Duration::days(1);
    let not_after = now + Duration::days(7);
    let mut params = CertificateParams::new(names).expect("valid test certificate SANs");
    params.not_before = date_time_ymd(
        not_before.year(),
        not_before.month() as u8,
        not_before.day() as u8,
    );
    params.not_after = date_time_ymd(
        not_after.year(),
        not_after.month() as u8,
        not_after.day() as u8,
    );
    params.distinguished_name = DistinguishedName::new();
    params.distinguished_name.push(DnType::CommonName, cn);
    params
}

fn generate_test_certificates() -> TempDir {
    let ca_key = KeyPair::generate().expect("generate test CA key");
    let mut ca_params = certificate_params(Vec::new(), "TiKV test CA");
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign];
    let ca = ca_params.self_signed(&ca_key).expect("sign test CA");

    let key = KeyPair::generate().expect("generate test certificate key");
    let mut params = certificate_params(
        vec![
            "localhost".to_owned(),
            "127.0.0.1".to_owned(),
            "172.16.5.40".to_owned(),
        ],
        "tikv-server",
    );
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    params.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ServerAuth,
        ExtendedKeyUsagePurpose::ClientAuth,
    ];
    let cert = params
        .signed_by(&key, &ca, &ca_key)
        .expect("sign test certificate");

    let mut builder = tempfile::Builder::new();
    builder.prefix("tikv-test-tls-");
    #[cfg(unix)]
    builder.permissions(fs::Permissions::from_mode(0o700));
    let dir = builder
        .tempdir()
        .expect("create test certificate directory");
    fs::write(dir.path().join("ca.pem"), ca.pem()).expect("write test CA");
    fs::write(dir.path().join("server.pem"), cert.pem()).expect("write test certificate");
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o600);
    options
        .open(dir.path().join("key.pem"))
        .expect("create test private key file")
        .write_all(key.serialize_pem().as_bytes())
        .expect("write test private key");
    dir
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, thread, time::Duration};

    use grpcio::{CallOption, ChannelBuilder, Environment, RpcContext, ServerBuilder, UnarySink};
    use kvproto::pdpb::{GetMembersRequest, GetMembersResponse, Pd, PdClient, create_pd};
    use security::SecurityManager;

    use super::*;

    #[derive(Clone)]
    struct TestPd;

    impl Pd for TestPd {
        fn get_members(
            &mut self,
            ctx: RpcContext<'_>,
            _: GetMembersRequest,
            sink: UnarySink<GetMembersResponse>,
        ) {
            ctx.spawn(async move {
                sink.success(GetMembersResponse::default()).await.unwrap();
            });
        }
    }

    #[test]
    fn test_generated_certificates_support_mutual_tls_across_threads() {
        let cfg = thread::spawn(|| {
            let allowed_cn = std::iter::once("tikv-server".to_owned()).collect();
            new_security_cfg(Some(allowed_cn))
        })
        .join()
        .unwrap();
        cfg.validate().unwrap();
        let env = Arc::new(Environment::new(1));
        let manager = SecurityManager::new(&cfg).unwrap();
        let builder = ServerBuilder::new(env.clone()).register_service(create_pd(TestPd));
        let mut server = manager.bind(builder, "127.0.0.1", 0).build().unwrap();
        server.start();
        let (_, port) = server.bind_addrs().next().unwrap();
        let channel = ChannelBuilder::new(env)
            .secure_connect(&format!("127.0.0.1:{port}"), new_channel_cred());
        let client = PdClient::new(channel);

        client
            .get_members_opt(
                &GetMembersRequest::default(),
                CallOption::default().timeout(Duration::from_secs(10)),
            )
            .expect("generated client and server certificates should authenticate");
    }

    #[test]
    fn test_generated_fixtures_have_distinct_private_keys() {
        let first = generate_test_certificates();
        let second = generate_test_certificates();
        // Avoid including private key material in assertion output.
        assert!(
            fs::read(first.path().join("key.pem")).unwrap()
                != fs::read(second.path().join("key.pem")).unwrap()
        );
    }

    #[cfg(unix)]
    #[test]
    fn test_generated_private_key_permissions_are_owner_only() {
        use std::os::unix::fs::PermissionsExt;

        let dir = generate_test_certificates();
        let key_mode = fs::metadata(dir.path().join("key.pem"))
            .unwrap()
            .permissions()
            .mode();
        let dir_mode = fs::metadata(dir.path()).unwrap().permissions().mode();
        assert_eq!(key_mode & 0o777, 0o600);
        assert_eq!(dir_mode & 0o777, 0o700);
    }
}
