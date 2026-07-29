// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    convert::TryFrom,
    fmt::{self, Debug, Display, Formatter},
    fs::File,
    io::Read,
};

use rand::{Rng, rngs::OsRng};
use sha1::{Digest, Sha1};

use super::{
    config::Config,
    error::{Error, Result},
    types::ConfigurationError,
};

pub(crate) const AUTH_SALT_BYTES: usize = 20;
const NATIVE_PASSWORD_BYTES: usize = 20;
const MAX_PASSWORD_FILE_BYTES: u64 = 1024;
const SALT_ALPHABET: &[u8] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789!#%&()*+,-./:;<=>?@[]^_{}~";

#[derive(Clone)]
pub(crate) struct CredentialVerifier {
    username: Box<[u8]>,
    policy: CredentialPolicy,
}

#[derive(Clone)]
enum CredentialPolicy {
    Empty,
    NativePassword { double_sha1: [u8; 20] },
}

impl CredentialVerifier {
    pub(crate) fn from_config(config: &Config) -> Result<Self> {
        config.validate()?;
        let policy = if config.allow_empty_password {
            CredentialPolicy::Empty
        } else {
            let mut password = read_password_file(&config.password_file)?;
            let double_sha1 = sha1_digest(&sha1_digest(&password));
            password.fill(0);
            CredentialPolicy::NativePassword { double_sha1 }
        };
        Ok(Self {
            username: config.username.as_bytes().into(),
            policy,
        })
    }

    pub(crate) fn verify(&self, username: &[u8], salt: &[u8], auth_data: &[u8]) -> bool {
        if username != self.username.as_ref() || salt.len() != AUTH_SALT_BYTES {
            return false;
        }
        match &self.policy {
            CredentialPolicy::Empty => auth_data.is_empty(),
            CredentialPolicy::NativePassword { double_sha1 } => {
                verify_native_password(double_sha1, salt, auth_data)
            }
        }
    }
}

impl Debug for CredentialVerifier {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("CredentialVerifier { redacted: true }")
    }
}

impl Display for CredentialVerifier {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("embedded SQL credential verifier")
    }
}

pub(crate) fn random_salt() -> [u8; AUTH_SALT_BYTES] {
    let mut salt = [0; AUTH_SALT_BYTES];
    let mut rng = OsRng;
    for byte in &mut salt {
        *byte = SALT_ALPHABET[rng.gen_range(0..SALT_ALPHABET.len())];
    }
    salt
}

fn read_password_file(path: &str) -> Result<Vec<u8>> {
    let file = File::open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.len() > MAX_PASSWORD_FILE_BYTES {
        return Err(invalid_password_file());
    }

    let mut password = Vec::with_capacity(metadata.len() as usize);
    file.take(MAX_PASSWORD_FILE_BYTES + 1)
        .read_to_end(&mut password)?;
    if password.len() as u64 > MAX_PASSWORD_FILE_BYTES {
        password.fill(0);
        return Err(invalid_password_file());
    }
    if password.last() == Some(&b'\n') {
        password.pop();
        if password.last() == Some(&b'\r') {
            password.pop();
        }
    }
    if password.is_empty()
        || password
            .iter()
            .any(|byte| matches!(byte, b'\0' | b'\r' | b'\n'))
    {
        password.fill(0);
        return Err(invalid_password_file());
    }
    Ok(password)
}

fn verify_native_password(
    double_sha1: &[u8; NATIVE_PASSWORD_BYTES],
    salt: &[u8],
    auth_data: &[u8],
) -> bool {
    let Ok(auth_data) = <&[u8; NATIVE_PASSWORD_BYTES]>::try_from(auth_data) else {
        return false;
    };

    let mut hasher = Sha1::new();
    hasher.update(salt);
    hasher.update(double_sha1);
    let challenge = hasher.finalize();

    let mut candidate_sha1 = [0; NATIVE_PASSWORD_BYTES];
    for (index, candidate) in candidate_sha1.iter_mut().enumerate() {
        *candidate = auth_data[index] ^ challenge[index];
    }
    constant_time_equal(&sha1_digest(&candidate_sha1), double_sha1)
}

fn sha1_digest(value: &[u8]) -> [u8; NATIVE_PASSWORD_BYTES] {
    Sha1::digest(value).into()
}

fn constant_time_equal(left: &[u8; 20], right: &[u8; 20]) -> bool {
    let mut difference = 0;
    for index in 0..left.len() {
        difference |= left[index] ^ right[index];
    }
    difference == 0
}

fn invalid_password_file() -> Error {
    Error::InvalidConfiguration {
        reason: ConfigurationError::MissingAuthentication,
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use tempfile::{NamedTempFile, tempdir};

    use super::*;

    fn enabled_config() -> Config {
        Config {
            enabled: true,
            region_id: 1,
            ..Config::default()
        }
    }

    fn password_config(password: &[u8]) -> (NamedTempFile, Config) {
        let mut file = NamedTempFile::new().unwrap();
        file.write_all(password).unwrap();
        let mut config = enabled_config();
        config.password_file = file.path().to_str().unwrap().to_owned();
        (file, config)
    }

    fn native_response(password: &[u8], salt: &[u8]) -> [u8; 20] {
        let password_sha1 = sha1_digest(password);
        let double_sha1 = sha1_digest(&password_sha1);
        let mut hasher = Sha1::new();
        hasher.update(salt);
        hasher.update(double_sha1);
        let challenge = hasher.finalize();
        let mut response = [0; 20];
        for index in 0..response.len() {
            response[index] = password_sha1[index] ^ challenge[index];
        }
        response
    }

    #[test]
    fn verifies_native_password_without_retaining_or_displaying_secrets() {
        let password = b"super-secret-password";
        let (_file, config) = password_config(password);
        let verifier = CredentialVerifier::from_config(&config).unwrap();
        let salt = random_salt();
        let response = native_response(password, &salt);

        assert!(verifier.verify(b"root", &salt, &response));
        assert!(!verifier.verify(b"other", &salt, &response));
        assert!(!verifier.verify(b"root", b"short", &response));
        assert!(!verifier.verify(b"root", &salt, b"short"));
        assert!(!verifier.verify(b"root", &salt, &[0; 20]));
        for rendered in [format!("{verifier:?}"), verifier.to_string()] {
            assert!(!rendered.contains("root"));
            assert!(!rendered.contains("super-secret-password"));
            assert!(!rendered.contains(&config.password_file));
        }
    }

    #[test]
    fn verifies_only_explicit_empty_password_mode() {
        let mut config = enabled_config();
        config.allow_empty_password = true;
        let verifier = CredentialVerifier::from_config(&config).unwrap();
        let salt = random_salt();

        assert!(verifier.verify(b"root", &salt, b""));
        assert!(!verifier.verify(b"root", &salt, &[1]));
        assert!(!verifier.verify(b"other", &salt, b""));
    }

    #[test]
    fn verifies_known_mysql_native_password_vector() {
        let (_file, config) = password_config(b"secret");
        let verifier = CredentialVerifier::from_config(&config).unwrap();
        let salt = b"12345678901234567890";
        let response = [
            0x0f, 0x8b, 0x90, 0x33, 0xe0, 0x89, 0x7c, 0x0a, 0x83, 0x38, 0xeb, 0xe3, 0xde, 0xa9,
            0x01, 0x0d, 0xda, 0x47, 0xab, 0x56,
        ];

        assert!(verifier.verify(b"root", salt, &response));
    }

    #[test]
    fn accepts_one_trailing_line_ending_and_rejects_malformed_files() {
        for password in [b"password\n".as_slice(), b"password\r\n".as_slice()] {
            let (_file, config) = password_config(password);
            CredentialVerifier::from_config(&config).unwrap();
        }

        for password in [
            b"".as_slice(),
            b"first\nsecond".as_slice(),
            b"first\rsecond".as_slice(),
            b"first\0second".as_slice(),
        ] {
            let (_file, config) = password_config(password);
            assert_eq!(
                CredentialVerifier::from_config(&config)
                    .unwrap_err()
                    .class(),
                crate::embedded_sql::ErrorClass::Configuration
            );
        }

        let directory = tempdir().unwrap();
        let mut config = enabled_config();
        config.password_file = directory.path().to_str().unwrap().to_owned();
        CredentialVerifier::from_config(&config).unwrap_err();
    }

    #[test]
    fn rejects_password_files_above_the_fixed_bound() {
        let password = vec![b'x'; MAX_PASSWORD_FILE_BYTES as usize + 1];
        let (_file, config) = password_config(&password);
        let error = CredentialVerifier::from_config(&config).unwrap_err();

        assert_eq!(
            error.class(),
            crate::embedded_sql::ErrorClass::Configuration
        );
        assert!(!error.to_string().contains(&config.password_file));
    }

    #[test]
    fn salts_are_protocol_valid_and_connection_unique() {
        let first = random_salt();
        let second = random_salt();

        assert_ne!(first, second);
        for salt in [first, second] {
            assert_eq!(salt.len(), AUTH_SALT_BYTES);
            assert!(salt.iter().all(|byte| *byte != b'\0' && *byte != b'$'));
        }
    }
}
