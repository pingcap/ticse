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

use std::{fs, io::Write};

use openssl::{
    asn1::Asn1Time,
    bn::BigNum,
    hash::MessageDigest,
    pkey::PKey,
    rsa::Rsa,
    x509::{
        X509, X509NameBuilder,
        extension::{BasicConstraints, ExtendedKeyUsage, KeyUsage, SubjectAlternativeName},
    },
};
use tempfile::{NamedTempFile, TempDir};

/// Generates a fresh test CA and a certificate usable by both TLS peers.
pub(super) fn generate() -> TempDir {
    let ca_key = PKey::from_rsa(Rsa::generate(2048).unwrap()).unwrap();
    let mut ca_name = X509NameBuilder::new().unwrap();
    ca_name.append_entry_by_text("CN", "TiKV test CA").unwrap();
    let ca_name = ca_name.build();
    let not_before = Asn1Time::days_from_now(0).unwrap();
    let not_after = Asn1Time::days_from_now(7).unwrap();

    let mut ca = X509::builder().unwrap();
    ca.set_version(2).unwrap();
    ca.set_serial_number(&BigNum::from_u32(1).unwrap().to_asn1_integer().unwrap())
        .unwrap();
    ca.set_subject_name(&ca_name).unwrap();
    ca.set_issuer_name(&ca_name).unwrap();
    ca.set_pubkey(&ca_key).unwrap();
    ca.set_not_before(&not_before).unwrap();
    ca.set_not_after(&not_after).unwrap();
    ca.append_extension(BasicConstraints::new().critical().ca().build().unwrap())
        .unwrap();
    ca.append_extension(KeyUsage::new().critical().key_cert_sign().build().unwrap())
        .unwrap();
    ca.sign(&ca_key, MessageDigest::sha256()).unwrap();
    let ca = ca.build();

    let key = PKey::from_rsa(Rsa::generate(2048).unwrap()).unwrap();
    let mut name = X509NameBuilder::new().unwrap();
    name.append_entry_by_text("CN", "tikv-server").unwrap();
    let name = name.build();

    let mut cert = X509::builder().unwrap();
    cert.set_version(2).unwrap();
    cert.set_serial_number(&BigNum::from_u32(2).unwrap().to_asn1_integer().unwrap())
        .unwrap();
    cert.set_subject_name(&name).unwrap();
    cert.set_issuer_name(ca.subject_name()).unwrap();
    cert.set_pubkey(&key).unwrap();
    cert.set_not_before(&not_before).unwrap();
    cert.set_not_after(&not_after).unwrap();
    cert.append_extension(BasicConstraints::new().critical().build().unwrap())
        .unwrap();
    cert.append_extension(
        KeyUsage::new()
            .critical()
            .digital_signature()
            .key_encipherment()
            .build()
            .unwrap(),
    )
    .unwrap();
    cert.append_extension(
        ExtendedKeyUsage::new()
            .server_auth()
            .client_auth()
            .build()
            .unwrap(),
    )
    .unwrap();
    let san = SubjectAlternativeName::new()
        .dns("localhost")
        .ip("127.0.0.1")
        .build(&cert.x509v3_context(Some(&ca), None))
        .unwrap();
    cert.append_extension(san).unwrap();
    cert.sign(&ca_key, MessageDigest::sha256()).unwrap();

    let dir = tempfile::Builder::new()
        .prefix("tikv-test-certs-")
        .tempdir()
        .unwrap();
    fs::write(dir.path().join("ca.pem"), ca.to_pem().unwrap()).unwrap();
    fs::write(
        dir.path().join("server.pem"),
        cert.build().to_pem().unwrap(),
    )
    .unwrap();
    // NamedTempFile creates the private key with owner-only permissions on Unix.
    let mut key_file = NamedTempFile::new_in(dir.path()).unwrap();
    key_file
        .write_all(&key.private_key_to_pem_pkcs8().unwrap())
        .unwrap();
    key_file.persist(dir.path().join("key.pem")).unwrap();
    dir
}

#[cfg(test)]
mod tests {
    use std::{
        io::Read,
        net::{TcpListener, TcpStream},
        thread,
    };

    use openssl::ssl::{SslAcceptor, SslConnector, SslFiletype, SslMethod, SslVerifyMode};

    use super::*;

    #[test]
    fn test_certificates_support_mutual_tls() {
        let dir = generate();
        let mut server = SslAcceptor::mozilla_intermediate(SslMethod::tls()).unwrap();
        server.set_ca_file(dir.path().join("ca.pem")).unwrap();
        server
            .set_certificate_file(dir.path().join("server.pem"), SslFiletype::PEM)
            .unwrap();
        server
            .set_private_key_file(dir.path().join("key.pem"), SslFiletype::PEM)
            .unwrap();
        server.set_verify(SslVerifyMode::PEER | SslVerifyMode::FAIL_IF_NO_PEER_CERT);
        let server = server.build();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = thread::spawn(move || {
            for _ in 0..2 {
                let (stream, _) = listener.accept().unwrap();
                let mut stream = server.accept(stream).unwrap();
                let peer = stream.ssl().peer_certificate().unwrap();
                let cn = peer
                    .subject_name()
                    .entries_by_nid(openssl::nid::Nid::COMMONNAME)
                    .next()
                    .unwrap();
                assert_eq!(cn.data().as_slice(), b"tikv-server");
                let mut request = [0];
                stream.read_exact(&mut request).unwrap();
                assert_eq!(request, [1]);
                stream.write_all(&[2]).unwrap();
            }
        });

        let mut client = SslConnector::builder(SslMethod::tls()).unwrap();
        client.set_ca_file(dir.path().join("ca.pem")).unwrap();
        client
            .set_certificate_file(dir.path().join("server.pem"), SslFiletype::PEM)
            .unwrap();
        client
            .set_private_key_file(dir.path().join("key.pem"), SslFiletype::PEM)
            .unwrap();
        let client = client.build();
        for hostname in ["localhost", "127.0.0.1"] {
            let mut stream = client
                .connect(hostname, TcpStream::connect(addr).unwrap())
                .unwrap();
            stream.write_all(&[1]).unwrap();
            let mut response = [0];
            stream.read_exact(&mut response).unwrap();
            assert_eq!(response, [2]);
        }
        handle.join().unwrap();
    }

    #[test]
    fn test_certificates_use_fresh_keys() {
        let first = generate();
        let second = generate();
        let read_cert = |dir: &TempDir, name| {
            X509::from_pem(&fs::read(dir.path().join(name)).unwrap()).unwrap()
        };
        for name in ["ca.pem", "server.pem"] {
            let first_key = read_cert(&first, name).public_key().unwrap();
            let second_key = read_cert(&second, name).public_key().unwrap();
            assert!(!first_key.public_eq(&second_key));
        }
    }
}
