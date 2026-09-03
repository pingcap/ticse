// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Request-scoped credentials and source encryption material.

use std::fmt;

use serde::{Serialize, Serializer, ser::SerializeStruct};

use super::{
    codec::Base64Display,
    error::WorkerProtocolError,
    limits::MAX_RUNTIME_ACCESS_BYTES,
    validation::{checked_request_size_add, validate_nonempty_runtime_string},
};

/// Temporary S3 credentials scoped to one request.
#[derive(Clone, PartialEq, Eq)]
pub struct S3Credentials {
    access_key: String,
    secret_access_key: String,
    session_token: Option<String>,
}

impl fmt::Debug for S3Credentials {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("S3Credentials(<redacted>)")
    }
}

impl S3Credentials {
    /// Creates a complete temporary key pair and optional session token.
    pub fn new(
        access_key: String,
        secret_access_key: String,
        session_token: Option<String>,
    ) -> Result<Self, WorkerProtocolError> {
        validate_nonempty_runtime_string(&access_key)?;
        validate_nonempty_runtime_string(&secret_access_key)?;
        if let Some(token) = &session_token {
            validate_nonempty_runtime_string(token)?;
        }
        Ok(Self {
            access_key,
            secret_access_key,
            session_token,
        })
    }

    /// Returns the temporary access key.
    pub fn access_key(&self) -> &str {
        &self.access_key
    }

    /// Returns the temporary secret key.
    pub fn secret_access_key(&self) -> &str {
        &self.secret_access_key
    }

    /// Returns the optional temporary session token.
    pub fn session_token(&self) -> Option<&str> {
        self.session_token.as_deref()
    }
}

impl Serialize for S3Credentials {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut state = serializer.serialize_struct(
            "S3Credentials",
            3 + usize::from(self.session_token.is_some()),
        )?;
        state.serialize_field("type", "s3")?;
        state.serialize_field("access_key", &self.access_key)?;
        state.serialize_field("secret_access_key", &self.secret_access_key)?;
        if let Some(token) = &self.session_token {
            state.serialize_field("session_token", token)?;
        }
        state.end()
    }
}

/// Supported source cipher algorithm.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CipherType {
    /// AES-128 in CTR mode.
    Aes128Ctr,
    /// AES-192 in CTR mode.
    Aes192Ctr,
    /// AES-256 in CTR mode.
    Aes256Ctr,
    /// SM4 in CTR mode.
    Sm4Ctr,
}

impl CipherType {
    pub(super) fn from_wire(value: &str) -> Result<Self, WorkerProtocolError> {
        match value {
            "aes128_ctr" => Ok(Self::Aes128Ctr),
            "aes192_ctr" => Ok(Self::Aes192Ctr),
            "aes256_ctr" => Ok(Self::Aes256Ctr),
            "sm4_ctr" => Ok(Self::Sm4Ctr),
            _ => Err(WorkerProtocolError::unsupported_request()),
        }
    }

    fn as_wire(self) -> &'static str {
        match self {
            Self::Aes128Ctr => "aes128_ctr",
            Self::Aes192Ctr => "aes192_ctr",
            Self::Aes256Ctr => "aes256_ctr",
            Self::Sm4Ctr => "sm4_ctr",
        }
    }

    fn key_length(self) -> usize {
        match self {
            Self::Aes128Ctr | Self::Sm4Ctr => 16,
            Self::Aes192Ctr => 24,
            Self::Aes256Ctr => 32,
        }
    }
}

/// Source encryption material scoped to one request.
#[derive(Clone, PartialEq, Eq)]
pub struct Cipher {
    cipher_type: CipherType,
    key: Vec<u8>,
}

impl fmt::Debug for Cipher {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Cipher")
            .field("type", &self.cipher_type)
            .field("key", &"<redacted>")
            .finish()
    }
}

impl Cipher {
    /// Creates source encryption material with the exact algorithm key size.
    pub fn new(cipher_type: CipherType, key: Vec<u8>) -> Result<Self, WorkerProtocolError> {
        if key.len() != cipher_type.key_length() {
            return Err(WorkerProtocolError::malformed_request());
        }
        Ok(Self { cipher_type, key })
    }

    /// Returns the source cipher algorithm.
    pub fn cipher_type(&self) -> CipherType {
        self.cipher_type
    }

    /// Returns the source cipher key.
    pub fn key(&self) -> &[u8] {
        &self.key
    }
}

impl Serialize for Cipher {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut state = serializer.serialize_struct("Cipher", 2)?;
        state.serialize_field("type", self.cipher_type.as_wire())?;
        state.serialize_field("key", &Base64Display(&self.key))?;
        state.end()
    }
}

/// Refreshable access material for one physical Worker invocation.
#[derive(Clone, Default, PartialEq, Eq, Serialize)]
pub struct RuntimeAccess {
    #[serde(skip_serializing_if = "Option::is_none")]
    source_credentials: Option<S3Credentials>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cipher: Option<Cipher>,
}

impl fmt::Debug for RuntimeAccess {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RuntimeAccess")
            .field(
                "source_credentials",
                &self.source_credentials.as_ref().map(|_| "<redacted>"),
            )
            .field("cipher", &self.cipher.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

impl RuntimeAccess {
    /// Creates bounded request-scoped access material.
    pub fn new(
        source_credentials: Option<S3Credentials>,
        cipher: Option<Cipher>,
    ) -> Result<Self, WorkerProtocolError> {
        let value = Self {
            source_credentials,
            cipher,
        };
        if value.decoded_size()? > MAX_RUNTIME_ACCESS_BYTES {
            return Err(WorkerProtocolError::request_too_large());
        }
        Ok(value)
    }

    /// Returns optional temporary S3 credentials.
    pub fn source_credentials(&self) -> Option<&S3Credentials> {
        self.source_credentials.as_ref()
    }

    /// Returns optional source encryption material.
    pub fn cipher(&self) -> Option<&Cipher> {
        self.cipher.as_ref()
    }

    fn decoded_size(&self) -> Result<usize, WorkerProtocolError> {
        let mut size = 0usize;
        if let Some(credentials) = &self.source_credentials {
            size = checked_request_size_add(size, "s3".len())?;
            size = checked_request_size_add(size, credentials.access_key.len())?;
            size = checked_request_size_add(size, credentials.secret_access_key.len())?;
            if let Some(token) = &credentials.session_token {
                size = checked_request_size_add(size, token.len())?;
            }
        }
        if let Some(cipher) = &self.cipher {
            size = checked_request_size_add(size, cipher.cipher_type.as_wire().len())?;
            size = checked_request_size_add(size, cipher.key.len())?;
        }
        Ok(size)
    }
}
