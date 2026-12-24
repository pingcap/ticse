// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2023 PingCAP, Inc.

use std::{fs, sync::LazyLock};

use collections::HashSet;
use encryption_export::EncryptionConfig;
use grpcio::{ChannelCredentials, ChannelCredentialsBuilder};
use security::SecurityConfig;
use tempfile::TempDir;
use tikv_util::config::ReadableDuration;

mod certs;

// Clients and servers in a test process must share a CA. Keep the files alive
// because SecurityConfig stores paths rather than owning the certificates.
static TEST_CERTIFICATES: LazyLock<TempDir> = LazyLock::new(certs::generate);

pub fn new_security_cfg(cn: Option<HashSet<String>>) -> SecurityConfig {
    let p = TEST_CERTIFICATES.path();
    SecurityConfig {
        ca_path: format!("{}", p.join("ca.pem").display()),
        cert_path: format!("{}", p.join("server.pem").display()),
        key_path: format!("{}", p.join("key.pem").display()),
        cert_reload_interval: ReadableDuration::ZERO,
        override_ssl_target: "".to_owned(),
        cert_allowed_cn: cn.unwrap_or_default(),
        encryption: EncryptionConfig::default(),
        redact_info_log: Some(true),
        master_key: Default::default(),
        trusted_kms_endpoints: Vec::new(),
    }
}

pub fn new_channel_cred() -> ChannelCredentials {
    let (ca, cert, key) = load_certs();
    ChannelCredentialsBuilder::new()
        .root_cert(ca)
        .cert(cert, key)
        .build()
}

fn load_certs() -> (Vec<u8>, Vec<u8>, Vec<u8>) {
    let p = TEST_CERTIFICATES.path();
    (
        fs::read(p.join("ca.pem")).unwrap(),
        fs::read(p.join("server.pem")).unwrap(),
        fs::read(p.join("key.pem")).unwrap(),
    )
}
