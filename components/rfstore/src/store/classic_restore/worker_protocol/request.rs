// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Store-to-Worker Prepare request and boundary validation.

use std::{
    collections::HashSet,
    fmt,
    ops::Bound,
    path::{Component, Path},
};

use kvproto::encryptionpb::EncryptionMethod;
use serde::{Deserialize, Serialize};

use super::{
    error::WorkerProtocolError,
    json::{base64_bytes, optional_base64_bytes},
    limits::MAX_SOURCE_SSTS,
};

/// Capabilities selected by trusted Worker configuration while decoding.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PrepareRequestDecodePolicy {
    allow_local_source: bool,
}

impl PrepareRequestDecodePolicy {
    /// Production policy accepting only S3-compatible source storage.
    pub const fn production() -> Self {
        Self {
            allow_local_source: false,
        }
    }

    /// Debug/test policy additionally accepting a Local source path.
    ///
    /// Optimized production builds keep the capability disabled even if a
    /// caller selects this policy by mistake.
    pub const fn with_test_local_source() -> Self {
        Self {
            allow_local_source: cfg!(any(test, debug_assertions)),
        }
    }
}

/// Transactional API version selected for the rewritten target data.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ApiVersion {
    /// Legacy TiDB key encoding.
    V1,
    /// Keyspace-aware key encoding.
    V2,
}

/// Legacy source column family accepted by Classic Restore.
#[derive(Clone, Copy, Debug, Deserialize, Hash, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum SourceCf {
    /// MVCC Write records.
    Write,
    /// Long MVCC values referenced by Write records.
    Default,
}

/// Full Region epoch bound into a Prepare request.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct RegionEpoch {
    pub conf_ver: u64,
    pub version: u64,
}

/// Inclusive/exclusive logical crop range after rewrite.
#[derive(Clone, Deserialize, PartialEq, Eq, Serialize)]
pub struct KeyRange {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "optional_base64_bytes"
    )]
    pub start: Option<Vec<u8>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "optional_base64_bytes"
    )]
    pub end: Option<Vec<u8>>,
}

impl fmt::Debug for KeyRange {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("KeyRange(<redacted>)")
    }
}

/// Prefix and timestamp rewrite applied by the existing importer.
#[derive(Clone, Deserialize, PartialEq, Eq, Serialize)]
pub struct RewriteRule {
    #[serde(with = "base64_bytes")]
    pub old_key_prefix: Vec<u8>,
    #[serde(with = "base64_bytes")]
    pub new_key_prefix: Vec<u8>,
    pub new_timestamp: u64,
}

impl fmt::Debug for RewriteRule {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RewriteRule")
            .field("prefixes", &"<redacted>")
            .field("new_timestamp", &self.new_timestamp)
            .finish()
    }
}

/// Credential-free source storage selected by the task.
#[derive(Clone, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SourceBackend {
    /// S3 or an S3-compatible service.
    S3 {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        endpoint: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        region: Option<String>,
        bucket: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        prefix: Option<String>,
        /// `None` and `Some(false)` both mean virtual-host addressing is
        /// allowed. Keeping this optional also accepts JSON `null`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        force_path_style: Option<bool>,
    },
    /// Local fixture storage, gated by trusted Worker configuration.
    Local { path: String },
}

impl SourceBackend {
    /// Returns the effective S3 path-style setting.
    pub fn force_path_style(&self) -> bool {
        match self {
            Self::S3 {
                force_path_style, ..
            } => force_path_style.unwrap_or(false),
            Self::Local { .. } => false,
        }
    }
}

impl fmt::Debug for SourceBackend {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SourceBackend")
            .field(
                "type",
                &match self {
                    Self::S3 { .. } => "s3",
                    Self::Local { .. } => "local",
                },
            )
            .field("locator", &"<redacted>")
            .finish()
    }
}

/// Temporary S3 credentials scoped to one request.
#[derive(Clone, Deserialize, PartialEq, Eq, Serialize)]
pub struct S3Credentials {
    pub access_key: String,
    pub secret_access_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_token: Option<String>,
}

impl fmt::Debug for S3Credentials {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("S3Credentials(<redacted>)")
    }
}

/// Supported source cipher algorithm.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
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
    fn encryption_method(self) -> EncryptionMethod {
        match self {
            Self::Aes128Ctr => EncryptionMethod::Aes128Ctr,
            Self::Aes192Ctr => EncryptionMethod::Aes192Ctr,
            Self::Aes256Ctr => EncryptionMethod::Aes256Ctr,
            Self::Sm4Ctr => EncryptionMethod::Sm4Ctr,
        }
    }
}

/// Source encryption material scoped to one request.
#[derive(Clone, Deserialize, PartialEq, Eq, Serialize)]
pub struct Cipher {
    #[serde(rename = "type")]
    pub cipher_type: CipherType,
    #[serde(with = "base64_bytes")]
    pub key: Vec<u8>,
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

/// Refreshable access material for one physical Worker invocation.
#[derive(Clone, Default, Deserialize, PartialEq, Eq, Serialize)]
pub struct RuntimeAccess {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_credentials: Option<S3Credentials>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cipher: Option<Cipher>,
}

impl fmt::Debug for RuntimeAccess {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RuntimeAccess")
            .field("has_source_credentials", &self.source_credentials.is_some())
            .field("has_cipher", &self.cipher.is_some())
            .finish()
    }
}

/// One Legacy SST source descriptor.
#[derive(Clone, Deserialize, PartialEq, Eq, Serialize)]
pub struct SourceSst {
    pub name: String,
    pub length: u64,
    pub cf: SourceCf,
    pub range: KeyRange,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "optional_base64_bytes"
    )]
    pub cipher_iv: Option<Vec<u8>>,
    pub rewrite_rule: RewriteRule,
}

impl fmt::Debug for SourceSst {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SourceSst")
            .field("name", &"<redacted>")
            .field("length", &self.length)
            .field("cf", &self.cf)
            .field("range", &"<redacted>")
            .field("has_cipher_iv", &self.cipher_iv.is_some())
            .field("rewrite_rule", &self.rewrite_rule)
            .finish()
    }
}

/// Data plan for one Region-scoped Prepare operation.
#[derive(Clone, Deserialize, PartialEq, Eq, Serialize)]
pub struct TaskSpec {
    pub target_cluster_id: u64,
    pub region_id: u64,
    pub region_epoch: RegionEpoch,
    pub api_version: ApiVersion,
    pub source_backend: SourceBackend,
    pub source_ssts: Vec<SourceSst>,
}

impl fmt::Debug for TaskSpec {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TaskSpec")
            .field("target_cluster_id", &self.target_cluster_id)
            .field("region_id", &self.region_id)
            .field("region_epoch", &self.region_epoch)
            .field("api_version", &self.api_version)
            .field("source_backend", &self.source_backend)
            .field("source_count", &self.source_ssts.len())
            .finish()
    }
}

/// Complete synchronous Store-to-Worker Prepare request.
#[derive(Clone, Deserialize, PartialEq, Eq, Serialize)]
pub struct PrepareTaskRequest {
    pub task_spec: TaskSpec,
    pub runtime_access: RuntimeAccess,
}

impl fmt::Debug for PrepareTaskRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PrepareTaskRequest")
            .field("target_cluster_id", &self.task_spec.target_cluster_id)
            .field("region_id", &self.task_spec.region_id)
            .field("region_epoch", &self.task_spec.region_epoch)
            .field("api_version", &self.task_spec.api_version)
            .field("source_count", &self.task_spec.source_ssts.len())
            .field("runtime_access", &self.runtime_access)
            .finish()
    }
}

impl PrepareTaskRequest {
    /// Validates the complete request at the untrusted JSON boundary.
    pub fn validate(&self, policy: PrepareRequestDecodePolicy) -> Result<(), WorkerProtocolError> {
        let task = &self.task_spec;
        if task.target_cluster_id == 0
            || task.region_id == 0
            || task.region_epoch.conf_ver == 0
            || task.region_epoch.version == 0
            || task.source_ssts.is_empty()
        {
            return Err(WorkerProtocolError::malformed_request());
        }
        if task.source_ssts.len() > MAX_SOURCE_SSTS {
            return Err(WorkerProtocolError::request_too_large());
        }

        match &task.source_backend {
            SourceBackend::S3 { .. } => {}
            SourceBackend::Local { .. } if !policy.allow_local_source => {
                return Err(WorkerProtocolError::unsupported_request());
            }
            SourceBackend::Local { .. } if self.runtime_access.source_credentials.is_some() => {
                return Err(WorkerProtocolError::malformed_request());
            }
            SourceBackend::Local { .. } => {}
        }

        validate_runtime_access(&self.runtime_access)?;

        let encrypted = self.runtime_access.cipher.is_some();
        let local_source = matches!(&task.source_backend, SourceBackend::Local { .. });
        let mut has_write = false;
        let mut seen = HashSet::with_capacity(task.source_ssts.len());
        let mut total_source_bytes = 0u64;
        for source in &task.source_ssts {
            if source.name.is_empty() || source.length == 0 {
                return Err(WorkerProtocolError::malformed_request());
            }
            if local_source && !is_safe_local_object_name(&source.name) {
                return Err(WorkerProtocolError::malformed_request());
            }
            if !seen.insert((source.name.as_str(), source.cf)) {
                return Err(WorkerProtocolError::malformed_request());
            }
            has_write |= source.cf == SourceCf::Write;
            total_source_bytes = total_source_bytes
                .checked_add(source.length)
                .ok_or_else(WorkerProtocolError::malformed_request)?;

            let start = source.range.start.as_deref().filter(|key| !key.is_empty());
            let end = source.range.end.as_deref().filter(|key| !key.is_empty());
            if matches!((start, end), (Some(start), Some(end)) if start >= end) {
                return Err(WorkerProtocolError::malformed_request());
            }
            validate_rewrite_range(start, end, &source.rewrite_rule)?;

            let iv = source.cipher_iv.as_deref().filter(|iv| !iv.is_empty());
            if iv.is_some() != encrypted || iv.is_some_and(|iv| iv.len() != 16) {
                return Err(WorkerProtocolError::malformed_request());
            }
        }
        if !has_write {
            return Err(WorkerProtocolError::malformed_request());
        }
        Ok(())
    }
}

fn validate_runtime_access(access: &RuntimeAccess) -> Result<(), WorkerProtocolError> {
    if let Some(credentials) = &access.source_credentials {
        if credentials.access_key.is_empty()
            || credentials.secret_access_key.is_empty()
            || credentials
                .session_token
                .as_ref()
                .is_some_and(String::is_empty)
        {
            return Err(WorkerProtocolError::malformed_request());
        }
    }
    if let Some(cipher) = &access.cipher {
        encryption::verify_encryption_config(cipher.cipher_type.encryption_method(), &cipher.key)
            .map_err(|_| WorkerProtocolError::malformed_request())?;
    }
    Ok(())
}

fn validate_rewrite_range(
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    rewrite: &RewriteRule,
) -> Result<(), WorkerProtocolError> {
    let start = start.map_or(Bound::Unbounded, Bound::Included);
    let end = end.map_or(Bound::Unbounded, Bound::Excluded);
    keys::rewrite::rewrite_prefix_of_start_bound(
        &rewrite.new_key_prefix,
        &rewrite.old_key_prefix,
        start,
    )
    .map_err(|_| WorkerProtocolError::malformed_request())?;
    keys::rewrite::rewrite_prefix_of_end_bound(
        &rewrite.new_key_prefix,
        &rewrite.old_key_prefix,
        end,
    )
    .map_err(|_| WorkerProtocolError::malformed_request())?;
    Ok(())
}

fn is_safe_local_object_name(name: &str) -> bool {
    let path = Path::new(name);
    !path.is_absolute()
        && !path.components().any(|component| {
            matches!(
                component,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        })
}
