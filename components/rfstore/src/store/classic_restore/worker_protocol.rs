// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Strict JSON protocol shared by a Store and a Classic Restore Worker.
//!
//! The types in this module are valid by construction. JSON is decoded through
//! the bounded functions below instead of exposing unchecked serde structs.

use std::{
    collections::HashSet,
    fmt,
    io::{self, Write},
    ops::Bound,
    path::Path,
};

use serde::{Deserialize, Serialize, Serializer, ser::SerializeStruct};
use thiserror::Error;
use url::Url;

/// Maximum encoded size of one Worker Prepare request.
pub const MAX_PREPARE_REQUEST_BYTES: usize = 16 * 1024 * 1024;
/// Maximum encoded size of one successful Worker response.
pub const MAX_BUILD_RESULT_BYTES: usize = 16 * 1024 * 1024;
/// Maximum encoded size of one Worker error response.
pub const MAX_ERROR_RESPONSE_BYTES: usize = 4 * 1024;
/// Maximum decoded bytes held by request-scoped access material.
pub const MAX_RUNTIME_ACCESS_BYTES: usize = 256 * 1024;
/// Maximum source descriptors accepted by one Prepare request.
pub const MAX_SOURCE_SSTS: usize = 16_384;
/// Maximum output descriptors returned by one Prepare request.
pub const MAX_BUILD_OUTPUTS: usize = 100_000;

const MAX_STRING_COMPONENT_BYTES: usize = 4 * 1024;
const MAX_KEY_BYTES: usize = 8 * 1024;
const MAX_BASE64_KEY_BYTES: usize = MAX_KEY_BYTES.div_ceil(3) * 4;

const INVALID_REQUEST: &str = "invalid classic restore worker request";
const REQUEST_TOO_LARGE: &str = "classic restore worker request is too large";
const UNSUPPORTED_REQUEST: &str = "unsupported classic restore worker request";
const INVALID_RESULT: &str = "invalid classic restore worker result";
const RESULT_TOO_LARGE: &str = "classic restore worker result is too large";
const INVALID_ERROR_RESPONSE: &str = "invalid classic restore worker error response";
const ERROR_RESPONSE_TOO_LARGE: &str = "classic restore worker error response is too large";
const ENCODING_FAILED: &str = "classic restore worker protocol encoding failed";

/// Stable category used by the HTTP layer without inspecting error text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkerProtocolErrorKind {
    /// JSON syntax, schema, or a supported domain value is invalid.
    Malformed,
    /// A fixed protocol resource limit was exceeded.
    TooLarge,
    /// The request is well formed but selects an unsupported capability.
    Unsupported,
    /// A valid domain value could not be serialized.
    Internal,
}

/// Redacted protocol failure safe to return through the Worker API.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("{safe_message}")]
pub struct WorkerProtocolError {
    kind: WorkerProtocolErrorKind,
    safe_message: &'static str,
}

impl WorkerProtocolError {
    /// Returns the transport-independent error category.
    pub fn kind(&self) -> WorkerProtocolErrorKind {
        self.kind
    }

    /// Returns a fixed message containing no request or result values.
    pub fn safe_message(&self) -> &'static str {
        self.safe_message
    }

    fn new(kind: WorkerProtocolErrorKind, safe_message: &'static str) -> Self {
        Self { kind, safe_message }
    }

    fn malformed_request() -> Self {
        Self::new(WorkerProtocolErrorKind::Malformed, INVALID_REQUEST)
    }

    fn request_too_large() -> Self {
        Self::new(WorkerProtocolErrorKind::TooLarge, REQUEST_TOO_LARGE)
    }

    fn unsupported_request() -> Self {
        Self::new(WorkerProtocolErrorKind::Unsupported, UNSUPPORTED_REQUEST)
    }

    fn malformed_result() -> Self {
        Self::new(WorkerProtocolErrorKind::Malformed, INVALID_RESULT)
    }

    fn result_too_large() -> Self {
        Self::new(WorkerProtocolErrorKind::TooLarge, RESULT_TOO_LARGE)
    }

    fn malformed_error_response() -> Self {
        Self::new(WorkerProtocolErrorKind::Malformed, INVALID_ERROR_RESPONSE)
    }

    fn error_response_too_large() -> Self {
        Self::new(WorkerProtocolErrorKind::TooLarge, ERROR_RESPONSE_TOO_LARGE)
    }

    fn internal() -> Self {
        Self::new(WorkerProtocolErrorKind::Internal, ENCODING_FAILED)
    }
}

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

/// Transactional key encoding used by the source backup.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ApiVersion {
    /// Legacy TiDB key encoding.
    V1,
    /// Keyspace-aware key encoding.
    V2,
}

impl ApiVersion {
    fn from_wire(value: &str) -> Result<Self, WorkerProtocolError> {
        match value {
            "v1" => Ok(Self::V1),
            "v2" => Ok(Self::V2),
            _ => Err(WorkerProtocolError::unsupported_request()),
        }
    }
}

/// Legacy source column family accepted by Classic Restore.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum SourceCf {
    /// MVCC Write records.
    Write,
    /// Long MVCC values referenced by Write records.
    Default,
}

impl SourceCf {
    fn from_wire(value: &str) -> Result<Self, WorkerProtocolError> {
        match value {
            "write" => Ok(Self::Write),
            "default" => Ok(Self::Default),
            _ => Err(WorkerProtocolError::malformed_request()),
        }
    }
}

/// Full Region epoch bound into a Prepare request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct RegionEpoch {
    conf_ver: u64,
    version: u64,
}

impl RegionEpoch {
    /// Creates a nonzero full Region epoch.
    pub fn new(conf_ver: u64, version: u64) -> Result<Self, WorkerProtocolError> {
        if conf_ver == 0 || version == 0 {
            return Err(WorkerProtocolError::malformed_request());
        }
        Ok(Self { conf_ver, version })
    }

    /// Returns the Region configuration version.
    pub fn conf_ver(&self) -> u64 {
        self.conf_ver
    }

    /// Returns the Region data version.
    pub fn version(&self) -> u64 {
        self.version
    }
}

/// Validated S3-compatible source namespace without credentials.
#[derive(Clone, PartialEq, Eq)]
pub struct S3SourceBackend {
    endpoint: Option<String>,
    region: Option<String>,
    bucket: String,
    prefix: Option<String>,
    force_path_style: bool,
    provider: Option<String>,
}

impl fmt::Debug for S3SourceBackend {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("S3SourceBackend")
            .field("locator", &"<redacted>")
            .finish()
    }
}

impl S3SourceBackend {
    /// Creates a validated S3-compatible source namespace.
    pub fn new(
        endpoint: Option<String>,
        region: Option<String>,
        bucket: String,
        prefix: Option<String>,
        force_path_style: bool,
        provider: Option<String>,
    ) -> Result<Self, WorkerProtocolError> {
        validate_required_component(&bucket)?;
        validate_optional_component(endpoint.as_deref())?;
        validate_optional_component(region.as_deref())?;
        validate_optional_component(prefix.as_deref())?;
        validate_optional_component(provider.as_deref())?;
        if let Some(value) = endpoint.as_deref() {
            validate_s3_endpoint(value)?;
        }
        if provider.as_deref().is_some_and(|value| value != "aws") && endpoint.is_none() {
            return Err(WorkerProtocolError::malformed_request());
        }
        Ok(Self {
            endpoint,
            region,
            bucket,
            prefix,
            force_path_style,
            provider,
        })
    }

    /// Returns the optional S3 endpoint.
    pub fn endpoint(&self) -> Option<&str> {
        self.endpoint.as_deref()
    }

    /// Returns the optional S3 region.
    pub fn region(&self) -> Option<&str> {
        self.region.as_deref()
    }

    /// Returns the S3 bucket.
    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    /// Returns the optional object prefix.
    pub fn prefix(&self) -> Option<&str> {
        self.prefix.as_deref()
    }

    /// Returns whether path-style S3 requests are required.
    pub fn force_path_style(&self) -> bool {
        self.force_path_style
    }

    /// Returns the optional provider name.
    pub fn provider(&self) -> Option<&str> {
        self.provider.as_deref()
    }
}

/// Validated Local source path available only under a trusted test policy.
#[derive(Clone, PartialEq, Eq)]
pub struct LocalSourceBackend {
    path: String,
}

impl fmt::Debug for LocalSourceBackend {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LocalSourceBackend")
            .field("path", &"<redacted>")
            .finish()
    }
}

impl LocalSourceBackend {
    /// Creates a validated absolute Local fixture path.
    pub fn new(path: String) -> Result<Self, WorkerProtocolError> {
        if path.is_empty() {
            return Err(WorkerProtocolError::malformed_request());
        }
        if path.len() > MAX_STRING_COMPONENT_BYTES {
            return Err(WorkerProtocolError::request_too_large());
        }
        if path.contains('\0') || !Path::new(&path).is_absolute() {
            return Err(WorkerProtocolError::malformed_request());
        }
        if path
            .split('/')
            .any(|component| component == "." || component == "..")
        {
            return Err(WorkerProtocolError::malformed_request());
        }
        Ok(Self { path })
    }

    /// Returns the absolute fixture path.
    pub fn path(&self) -> &str {
        &self.path
    }
}

#[derive(Clone, PartialEq, Eq)]
enum SourceBackendKind {
    S3(S3SourceBackend),
    Local(LocalSourceBackend),
}

/// Validated credential-free source namespace.
#[derive(Clone, PartialEq, Eq)]
pub struct SourceBackend {
    kind: SourceBackendKind,
}

/// Borrowed view of a validated source backend.
pub enum SourceBackendRef<'a> {
    /// An S3-compatible namespace.
    S3(&'a S3SourceBackend),
    /// A debug/test Local namespace.
    Local(&'a LocalSourceBackend),
}

impl fmt::Debug for SourceBackend {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SourceBackend")
            .field(
                "type",
                &match &self.kind {
                    SourceBackendKind::S3(_) => "s3",
                    SourceBackendKind::Local(_) => "local",
                },
            )
            .field("locator", &"<redacted>")
            .finish()
    }
}

impl SourceBackend {
    /// Wraps a validated S3-compatible namespace.
    pub fn s3(backend: S3SourceBackend) -> Self {
        Self {
            kind: SourceBackendKind::S3(backend),
        }
    }

    /// Wraps a validated debug/test Local namespace.
    pub fn local(backend: LocalSourceBackend) -> Self {
        Self {
            kind: SourceBackendKind::Local(backend),
        }
    }

    /// Returns a borrowed backend view.
    pub fn as_ref(&self) -> SourceBackendRef<'_> {
        match &self.kind {
            SourceBackendKind::S3(backend) => SourceBackendRef::S3(backend),
            SourceBackendKind::Local(backend) => SourceBackendRef::Local(backend),
        }
    }
}

impl Serialize for SourceBackend {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match &self.kind {
            SourceBackendKind::S3(backend) => {
                let mut field_count = 2;
                field_count += usize::from(backend.endpoint.is_some());
                field_count += usize::from(backend.region.is_some());
                field_count += usize::from(backend.prefix.is_some());
                field_count += usize::from(backend.force_path_style);
                field_count += usize::from(backend.provider.is_some());
                let mut state = serializer.serialize_struct("SourceBackend", field_count)?;
                state.serialize_field("type", "s3")?;
                if let Some(endpoint) = &backend.endpoint {
                    state.serialize_field("endpoint", endpoint)?;
                }
                if let Some(region) = &backend.region {
                    state.serialize_field("region", region)?;
                }
                state.serialize_field("bucket", &backend.bucket)?;
                if let Some(prefix) = &backend.prefix {
                    state.serialize_field("prefix", prefix)?;
                }
                if backend.force_path_style {
                    state.serialize_field("force_path_style", &true)?;
                }
                if let Some(provider) = &backend.provider {
                    state.serialize_field("provider", provider)?;
                }
                state.end()
            }
            SourceBackendKind::Local(backend) => {
                let mut state = serializer.serialize_struct("SourceBackend", 2)?;
                state.serialize_field("type", "local")?;
                state.serialize_field("path", &backend.path)?;
                state.end()
            }
        }
    }
}

/// Inclusive/exclusive logical crop range after rewrite.
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct KeyRange {
    #[serde(serialize_with = "serialize_optional_bytes")]
    start: Option<Vec<u8>>,
    #[serde(serialize_with = "serialize_optional_bytes")]
    end: Option<Vec<u8>>,
}

impl fmt::Debug for KeyRange {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("KeyRange(<redacted>)")
    }
}

impl KeyRange {
    /// Creates a logical `[start, end)` range. `None` is unbounded.
    pub fn new(start: Option<Vec<u8>>, end: Option<Vec<u8>>) -> Result<Self, WorkerProtocolError> {
        validate_optional_nonempty_key(start.as_deref())?;
        validate_optional_nonempty_key(end.as_deref())?;
        if matches!((&start, &end), (Some(start), Some(end)) if start >= end) {
            return Err(WorkerProtocolError::malformed_request());
        }
        Ok(Self { start, end })
    }

    /// Returns the inclusive lower bound, or `None` when unbounded.
    pub fn start(&self) -> Option<&[u8]> {
        self.start.as_deref()
    }

    /// Returns the exclusive upper bound, or `None` when unbounded.
    pub fn end(&self) -> Option<&[u8]> {
        self.end.as_deref()
    }
}

/// Prefix and timestamp rewrite applied by the existing importer.
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct RewriteRule {
    #[serde(serialize_with = "serialize_bytes")]
    old_key_prefix: Vec<u8>,
    #[serde(serialize_with = "serialize_bytes")]
    new_key_prefix: Vec<u8>,
    new_timestamp: u64,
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

impl RewriteRule {
    /// Creates a bounded rewrite rule. Empty prefixes are valid.
    pub fn new(
        old_key_prefix: Vec<u8>,
        new_key_prefix: Vec<u8>,
        new_timestamp: u64,
    ) -> Result<Self, WorkerProtocolError> {
        validate_key_size(&old_key_prefix)?;
        validate_key_size(&new_key_prefix)?;
        Ok(Self {
            old_key_prefix,
            new_key_prefix,
            new_timestamp,
        })
    }

    /// Returns the source prefix.
    pub fn old_key_prefix(&self) -> &[u8] {
        &self.old_key_prefix
    }

    /// Returns the target prefix.
    pub fn new_key_prefix(&self) -> &[u8] {
        &self.new_key_prefix
    }

    /// Returns the replacement MVCC timestamp, or zero to preserve it.
    pub fn new_timestamp(&self) -> u64 {
        self.new_timestamp
    }
}

/// One validated Legacy SST source descriptor.
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct SourceSst {
    name: String,
    length: u64,
    cf: SourceCf,
    range: KeyRange,
    #[serde(serialize_with = "serialize_optional_bytes")]
    cipher_iv: Option<Vec<u8>>,
    rewrite_rule: RewriteRule,
}

impl fmt::Debug for SourceSst {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SourceSst")
            .field("name", &"<redacted>")
            .field("length", &self.length)
            .field("cf", &self.cf)
            .field("range", &"<redacted>")
            .field("cipher_iv", &self.cipher_iv.as_ref().map(|_| "<redacted>"))
            .field("rewrite_rule", &self.rewrite_rule)
            .finish()
    }
}

impl SourceSst {
    /// Creates one source descriptor and proves its range can be reversed by
    /// the existing importer rewrite logic.
    pub fn new(
        name: String,
        length: u64,
        cf: SourceCf,
        range: KeyRange,
        cipher_iv: Option<Vec<u8>>,
        rewrite_rule: RewriteRule,
    ) -> Result<Self, WorkerProtocolError> {
        validate_object_name(&name)?;
        if length == 0 {
            return Err(WorkerProtocolError::malformed_request());
        }
        if let Some(iv) = &cipher_iv {
            if iv.len() > MAX_KEY_BYTES {
                return Err(WorkerProtocolError::request_too_large());
            }
            if iv.len() != 16 {
                return Err(WorkerProtocolError::malformed_request());
            }
        }
        validate_rewrite_range(&range, &rewrite_rule)?;
        Ok(Self {
            name,
            length,
            cf,
            range,
            cipher_iv,
            rewrite_rule,
        })
    }

    /// Returns the backend-relative object name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the expected source object length.
    pub fn length(&self) -> u64 {
        self.length
    }

    /// Returns the source column family.
    pub fn cf(&self) -> SourceCf {
        self.cf
    }

    /// Returns the logical crop range.
    pub fn range(&self) -> &KeyRange {
        &self.range
    }

    /// Returns the per-file cipher IV, when encrypted.
    pub fn cipher_iv(&self) -> Option<&[u8]> {
        self.cipher_iv.as_deref()
    }

    /// Returns the importer rewrite rule.
    pub fn rewrite_rule(&self) -> &RewriteRule {
        &self.rewrite_rule
    }
}

/// Immutable data plan for one Region-scoped Prepare operation.
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct TaskSpec {
    target_cluster_id: u64,
    region_id: u64,
    region_epoch: RegionEpoch,
    api_version: ApiVersion,
    source_backend: SourceBackend,
    source_ssts: Vec<SourceSst>,
    #[serde(skip)]
    total_source_bytes: u64,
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
            .field("total_source_bytes", &self.total_source_bytes)
            .finish()
    }
}

impl TaskSpec {
    /// Creates and validates an immutable Region data plan.
    pub fn new(
        target_cluster_id: u64,
        region_id: u64,
        region_epoch: RegionEpoch,
        api_version: ApiVersion,
        source_backend: SourceBackend,
        source_ssts: Vec<SourceSst>,
    ) -> Result<Self, WorkerProtocolError> {
        if target_cluster_id == 0 || region_id == 0 || source_ssts.is_empty() {
            return Err(WorkerProtocolError::malformed_request());
        }
        if source_ssts.len() > MAX_SOURCE_SSTS {
            return Err(WorkerProtocolError::request_too_large());
        }
        let mut seen = HashSet::with_capacity(source_ssts.len());
        let mut has_write = false;
        let mut total_source_bytes = 0u64;
        for source in &source_ssts {
            if !seen.insert((source.name.as_str(), source.cf)) {
                return Err(WorkerProtocolError::malformed_request());
            }
            has_write |= source.cf == SourceCf::Write;
            total_source_bytes = total_source_bytes
                .checked_add(source.length)
                .ok_or_else(WorkerProtocolError::malformed_request)?;
        }
        if !has_write {
            return Err(WorkerProtocolError::malformed_request());
        }
        Ok(Self {
            target_cluster_id,
            region_id,
            region_epoch,
            api_version,
            source_backend,
            source_ssts,
            total_source_bytes,
        })
    }

    /// Returns the target cluster identity.
    pub fn target_cluster_id(&self) -> u64 {
        self.target_cluster_id
    }

    /// Returns the target Region identity.
    pub fn region_id(&self) -> u64 {
        self.region_id
    }

    /// Returns the full target Region epoch.
    pub fn region_epoch(&self) -> RegionEpoch {
        self.region_epoch
    }

    /// Returns the source API version.
    pub fn api_version(&self) -> ApiVersion {
        self.api_version
    }

    /// Returns the credential-free source namespace.
    pub fn source_backend(&self) -> &SourceBackend {
        &self.source_backend
    }

    /// Returns the ordered source descriptors.
    pub fn source_ssts(&self) -> &[SourceSst] {
        &self.source_ssts
    }

    /// Returns the checked sum of declared source lengths.
    pub fn total_source_bytes(&self) -> u64 {
        self.total_source_bytes
    }
}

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
    fn from_wire(value: &str) -> Result<Self, WorkerProtocolError> {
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

/// Complete synchronous Store-to-Worker Prepare request.
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct PrepareTaskRequest {
    task_spec: TaskSpec,
    runtime_access: RuntimeAccess,
}

impl fmt::Debug for PrepareTaskRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PrepareTaskRequest")
            .field("task_spec", &self.task_spec)
            .field("runtime_access", &self.runtime_access)
            .finish()
    }
}

impl PrepareTaskRequest {
    /// Creates a request and validates cross-field access/cipher constraints.
    pub fn new(
        task_spec: TaskSpec,
        runtime_access: RuntimeAccess,
    ) -> Result<Self, WorkerProtocolError> {
        match task_spec.source_backend.as_ref() {
            SourceBackendRef::S3(_) => {}
            SourceBackendRef::Local(_) if runtime_access.source_credentials.is_some() => {
                return Err(WorkerProtocolError::malformed_request());
            }
            SourceBackendRef::Local(_) => {}
        }
        let encrypted = runtime_access.cipher.is_some();
        if task_spec
            .source_ssts
            .iter()
            .any(|source| source.cipher_iv.is_some() != encrypted)
        {
            return Err(WorkerProtocolError::malformed_request());
        }
        Ok(Self {
            task_spec,
            runtime_access,
        })
    }

    /// Returns the immutable Region data plan.
    pub fn task_spec(&self) -> &TaskSpec {
        &self.task_spec
    }

    /// Returns request-scoped access material.
    pub fn runtime_access(&self) -> &RuntimeAccess {
        &self.runtime_access
    }
}

/// One verified and uploaded regular CSE SST descriptor.
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct BuiltSst {
    file_id: u64,
    #[serde(serialize_with = "serialize_bytes")]
    smallest: Vec<u8>,
    #[serde(serialize_with = "serialize_bytes")]
    biggest: Vec<u8>,
    meta_offset: u32,
}

impl fmt::Debug for BuiltSst {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BuiltSst")
            .field("file_id", &self.file_id)
            .field("bounds", &"<redacted>")
            .field("meta_offset", &self.meta_offset)
            .finish()
    }
}

impl BuiltSst {
    /// Creates a structurally valid regular CSE SST descriptor.
    pub fn new(
        file_id: u64,
        smallest: Vec<u8>,
        biggest: Vec<u8>,
        meta_offset: u32,
    ) -> Result<Self, WorkerProtocolError> {
        if file_id == 0 || meta_offset == 0 || smallest.as_slice() > biggest.as_slice() {
            return Err(WorkerProtocolError::malformed_result());
        }
        validate_result_key_size(&smallest)?;
        validate_result_key_size(&biggest)?;
        Ok(Self {
            file_id,
            smallest,
            biggest,
            meta_offset,
        })
    }

    /// Returns the target CSE file identity.
    pub fn file_id(&self) -> u64 {
        self.file_id
    }

    /// Returns the inclusive smallest CSE inner key.
    pub fn smallest(&self) -> &[u8] {
        &self.smallest
    }

    /// Returns the inclusive biggest CSE inner key.
    pub fn biggest(&self) -> &[u8] {
        &self.biggest
    }

    /// Returns the regular CSE metadata offset.
    pub fn meta_offset(&self) -> u32 {
        self.meta_offset
    }
}

/// Bounded result of one physical Worker Prepare execution.
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct BuildResult {
    outputs: Vec<BuiltSst>,
    max_ts: u64,
}

impl fmt::Debug for BuildResult {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BuildResult")
            .field("output_count", &self.outputs.len())
            .field("max_ts", &self.max_ts)
            .finish()
    }
}

impl BuildResult {
    /// Creates and validates a complete result received from a Worker.
    pub fn new(outputs: Vec<BuiltSst>, max_ts: u64) -> Result<Self, WorkerProtocolError> {
        validate_build_outputs(&outputs, max_ts)?;
        ensure_build_result_size(&outputs, max_ts)?;
        Ok(Self { outputs, max_ts })
    }

    /// Returns ordered, non-overlapping output descriptors.
    pub fn outputs(&self) -> &[BuiltSst] {
        &self.outputs
    }

    /// Returns the maximum MVCC timestamp across all outputs.
    pub fn max_ts(&self) -> u64 {
        self.max_ts
    }
}

/// Incremental Worker-side result builder enforcing response limits before an
/// output is published.
pub struct BuildResultBuilder {
    outputs: Vec<BuiltSst>,
    file_ids: HashSet<u64>,
    encoded_output_bytes: usize,
    max_ts: u64,
}

impl fmt::Debug for BuildResultBuilder {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BuildResultBuilder")
            .field("output_count", &self.outputs.len())
            .field("max_ts", &self.max_ts)
            .finish()
    }
}

impl Default for BuildResultBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl BuildResultBuilder {
    /// Creates an empty result builder.
    pub fn new() -> Self {
        Self {
            outputs: Vec::new(),
            file_ids: HashSet::new(),
            encoded_output_bytes: 0,
            max_ts: 0,
        }
    }

    /// Checks that another output may be built before its file ID is
    /// allocated.
    ///
    /// The descriptor-dependent response budget is checked by [`Self::push`]
    /// after the completed SST has been verified, but before it is uploaded.
    pub fn ensure_output_slot(&self) -> Result<(), WorkerProtocolError> {
        if self.outputs.len() >= MAX_BUILD_OUTPUTS {
            return Err(WorkerProtocolError::result_too_large());
        }
        Ok(())
    }

    /// Adds one verified descriptor and its independently derived file max-ts.
    ///
    /// On error the descriptor is not retained, so the caller can fail before
    /// uploading that file.
    pub fn push(&mut self, output: BuiltSst, file_max_ts: u64) -> Result<(), WorkerProtocolError> {
        self.ensure_output_slot()?;
        if self.file_ids.contains(&output.file_id) {
            return Err(WorkerProtocolError::malformed_result());
        }
        if self
            .outputs
            .last()
            .is_some_and(|previous| previous.biggest.as_slice() >= output.smallest.as_slice())
        {
            return Err(WorkerProtocolError::malformed_result());
        }
        let output_size = encoded_size(&output)?;
        let next_output_bytes = self
            .encoded_output_bytes
            .checked_add(output_size)
            .ok_or_else(WorkerProtocolError::result_too_large)?;
        let next_max_ts = self.max_ts.max(file_max_ts);
        let next_count = self.outputs.len() + 1;
        ensure_result_document_size(next_count, next_output_bytes, next_max_ts)?;
        self.file_ids.insert(output.file_id);
        self.outputs.push(output);
        self.encoded_output_bytes = next_output_bytes;
        self.max_ts = next_max_ts;
        Ok(())
    }

    /// Finishes a result whose invariants were checked incrementally.
    pub fn finish(self) -> BuildResult {
        BuildResult {
            outputs: self.outputs,
            max_ts: self.max_ts,
        }
    }
}

/// Small diagnostic response. Its text is never a machine-readable category.
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct ErrorResponse {
    error: String,
}

impl fmt::Debug for ErrorResponse {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ErrorResponse(<redacted>)")
    }
}

impl ErrorResponse {
    /// Creates a diagnostic response from a fixed, reviewed message.
    ///
    /// Dynamic dependency errors must be mapped to a redacted static message
    /// before crossing this boundary.
    pub fn from_safe_message(error: &'static str) -> Result<Self, WorkerProtocolError> {
        Self::from_wire(error.to_owned())
    }

    fn from_wire(error: String) -> Result<Self, WorkerProtocolError> {
        if error.is_empty() {
            return Err(WorkerProtocolError::malformed_error_response());
        }
        let value = Self { error };
        ensure_encoded_size(
            &value,
            MAX_ERROR_RESPONSE_BYTES,
            ErrorSubject::ErrorResponse,
        )?;
        Ok(value)
    }

    /// Returns the human-readable diagnostic message.
    pub fn error(&self) -> &str {
        &self.error
    }
}

/// Decodes and validates a bounded JSON Prepare request.
pub fn decode_prepare_task_request(
    bytes: &[u8],
    policy: PrepareRequestDecodePolicy,
) -> Result<PrepareTaskRequest, WorkerProtocolError> {
    ensure_decode_size(bytes, MAX_PREPARE_REQUEST_BYTES, ErrorSubject::Request)?;
    let raw: RawPrepareTaskRequest =
        serde_json::from_slice(bytes).map_err(|_| WorkerProtocolError::malformed_request())?;
    raw.into_domain(policy)
}

/// Serializes a validated Prepare request without exceeding the body cap.
pub fn encode_prepare_task_request(
    request: &PrepareTaskRequest,
) -> Result<Vec<u8>, WorkerProtocolError> {
    encode_bounded(request, MAX_PREPARE_REQUEST_BYTES, ErrorSubject::Request)
}

/// Decodes and validates a bounded JSON BuildResult.
pub fn decode_build_result(bytes: &[u8]) -> Result<BuildResult, WorkerProtocolError> {
    ensure_decode_size(bytes, MAX_BUILD_RESULT_BYTES, ErrorSubject::Result)?;
    let raw: RawBuildResult =
        serde_json::from_slice(bytes).map_err(|_| WorkerProtocolError::malformed_result())?;
    raw.into_domain()
}

/// Serializes a validated BuildResult without exceeding the body cap.
pub fn encode_build_result(result: &BuildResult) -> Result<Vec<u8>, WorkerProtocolError> {
    encode_bounded(result, MAX_BUILD_RESULT_BYTES, ErrorSubject::Result)
}

/// Decodes and validates a bounded JSON ErrorResponse.
pub fn decode_error_response(bytes: &[u8]) -> Result<ErrorResponse, WorkerProtocolError> {
    ensure_decode_size(bytes, MAX_ERROR_RESPONSE_BYTES, ErrorSubject::ErrorResponse)?;
    let raw: RawErrorResponse = serde_json::from_slice(bytes)
        .map_err(|_| WorkerProtocolError::malformed_error_response())?;
    ErrorResponse::from_wire(raw.error)
}

/// Serializes an ErrorResponse without exceeding its small diagnostic cap.
pub fn encode_error_response(response: &ErrorResponse) -> Result<Vec<u8>, WorkerProtocolError> {
    encode_bounded(
        response,
        MAX_ERROR_RESPONSE_BYTES,
        ErrorSubject::ErrorResponse,
    )
}

#[derive(Clone, Copy)]
enum ErrorSubject {
    Request,
    Result,
    ErrorResponse,
}

impl ErrorSubject {
    fn too_large(self) -> WorkerProtocolError {
        match self {
            Self::Request => WorkerProtocolError::request_too_large(),
            Self::Result => WorkerProtocolError::result_too_large(),
            Self::ErrorResponse => WorkerProtocolError::error_response_too_large(),
        }
    }
}

struct BoundedWriter {
    bytes: Vec<u8>,
    limit: usize,
    exceeded: bool,
}

impl BoundedWriter {
    fn new(limit: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(limit.min(4096)),
            limit,
            exceeded: false,
        }
    }
}

impl Write for BoundedWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let Some(new_len) = self.bytes.len().checked_add(bytes.len()) else {
            self.exceeded = true;
            return Err(io::Error::other("protocol body limit exceeded"));
        };
        if new_len > self.limit {
            self.exceeded = true;
            return Err(io::Error::other("protocol body limit exceeded"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn encode_bounded<T: Serialize>(
    value: &T,
    limit: usize,
    subject: ErrorSubject,
) -> Result<Vec<u8>, WorkerProtocolError> {
    let mut writer = BoundedWriter::new(limit);
    if serde_json::to_writer(&mut writer, value).is_err() {
        return if writer.exceeded {
            Err(subject.too_large())
        } else {
            Err(WorkerProtocolError::internal())
        };
    }
    Ok(writer.bytes)
}

fn ensure_decode_size(
    bytes: &[u8],
    limit: usize,
    subject: ErrorSubject,
) -> Result<(), WorkerProtocolError> {
    if bytes.len() > limit {
        return Err(subject.too_large());
    }
    if bytes.is_empty() {
        return Err(match subject {
            ErrorSubject::Request => WorkerProtocolError::malformed_request(),
            ErrorSubject::Result => WorkerProtocolError::malformed_result(),
            ErrorSubject::ErrorResponse => WorkerProtocolError::malformed_error_response(),
        });
    }
    Ok(())
}

fn ensure_encoded_size<T: Serialize>(
    value: &T,
    limit: usize,
    subject: ErrorSubject,
) -> Result<(), WorkerProtocolError> {
    encode_bounded(value, limit, subject).map(|_| ())
}

struct CountingWriter {
    len: usize,
    overflowed: bool,
}

impl Write for CountingWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let Some(len) = self.len.checked_add(bytes.len()) else {
            self.overflowed = true;
            return Err(io::Error::other("encoded length overflow"));
        };
        self.len = len;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn encoded_size<T: Serialize>(value: &T) -> Result<usize, WorkerProtocolError> {
    let mut writer = CountingWriter {
        len: 0,
        overflowed: false,
    };
    serde_json::to_writer(&mut writer, value).map_err(|_| WorkerProtocolError::internal())?;
    if writer.overflowed {
        return Err(WorkerProtocolError::result_too_large());
    }
    Ok(writer.len)
}

fn validate_build_outputs(outputs: &[BuiltSst], max_ts: u64) -> Result<(), WorkerProtocolError> {
    if outputs.len() > MAX_BUILD_OUTPUTS {
        return Err(WorkerProtocolError::result_too_large());
    }
    if outputs.is_empty() && max_ts != 0 {
        return Err(WorkerProtocolError::malformed_result());
    }
    let mut ids = HashSet::with_capacity(outputs.len());
    for (index, output) in outputs.iter().enumerate() {
        if !ids.insert(output.file_id) {
            return Err(WorkerProtocolError::malformed_result());
        }
        if index > 0 && outputs[index - 1].biggest.as_slice() >= output.smallest.as_slice() {
            return Err(WorkerProtocolError::malformed_result());
        }
    }
    Ok(())
}

fn ensure_build_result_size(outputs: &[BuiltSst], max_ts: u64) -> Result<(), WorkerProtocolError> {
    let mut output_bytes = 0usize;
    for output in outputs {
        output_bytes = output_bytes
            .checked_add(encoded_size(output)?)
            .ok_or_else(WorkerProtocolError::result_too_large)?;
    }
    ensure_result_document_size(outputs.len(), output_bytes, max_ts)
}

fn ensure_result_document_size(
    output_count: usize,
    output_bytes: usize,
    max_ts: u64,
) -> Result<(), WorkerProtocolError> {
    let comma_bytes = output_count.saturating_sub(1);
    let encoded_size = b"{\"outputs\":["
        .len()
        .checked_add(output_bytes)
        .and_then(|size| size.checked_add(comma_bytes))
        .and_then(|size| size.checked_add(b"],\"max_ts\":".len()))
        .and_then(|size| size.checked_add(decimal_digits(max_ts)))
        .and_then(|size| size.checked_add(1))
        .ok_or_else(WorkerProtocolError::result_too_large)?;
    if encoded_size > MAX_BUILD_RESULT_BYTES {
        return Err(WorkerProtocolError::result_too_large());
    }
    Ok(())
}

fn decimal_digits(mut value: u64) -> usize {
    let mut digits = 1;
    while value >= 10 {
        value /= 10;
        digits += 1;
    }
    digits
}

fn validate_required_component(value: &str) -> Result<(), WorkerProtocolError> {
    if value.is_empty() || value.contains('\0') {
        return Err(WorkerProtocolError::malformed_request());
    }
    if value.len() > MAX_STRING_COMPONENT_BYTES {
        return Err(WorkerProtocolError::request_too_large());
    }
    Ok(())
}

fn validate_optional_component(value: Option<&str>) -> Result<(), WorkerProtocolError> {
    if let Some(value) = value {
        validate_required_component(value)?;
    }
    Ok(())
}

fn validate_s3_endpoint(endpoint: &str) -> Result<(), WorkerProtocolError> {
    let url = Url::parse(endpoint).map_err(|_| WorkerProtocolError::malformed_request())?;
    let authority = endpoint
        .split_once("://")
        .and_then(|(_, remainder)| remainder.split(['/', '?', '#']).next())
        .ok_or_else(WorkerProtocolError::malformed_request)?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || authority.is_empty()
        || authority.contains('@')
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(WorkerProtocolError::malformed_request());
    }
    Ok(())
}

fn validate_object_name(name: &str) -> Result<(), WorkerProtocolError> {
    if name.is_empty()
        || name.starts_with('/')
        || name.ends_with('/')
        || name.contains('\0')
        || name.contains('\\')
        || name
            .split('/')
            .any(|component| component.is_empty() || component == "." || component == "..")
    {
        return Err(WorkerProtocolError::malformed_request());
    }
    if name.len() > MAX_STRING_COMPONENT_BYTES {
        return Err(WorkerProtocolError::request_too_large());
    }
    Ok(())
}

fn validate_key_size(key: &[u8]) -> Result<(), WorkerProtocolError> {
    if key.len() > MAX_KEY_BYTES {
        return Err(WorkerProtocolError::request_too_large());
    }
    Ok(())
}

fn validate_optional_nonempty_key(key: Option<&[u8]>) -> Result<(), WorkerProtocolError> {
    if let Some(key) = key {
        if key.is_empty() {
            return Err(WorkerProtocolError::malformed_request());
        }
        validate_key_size(key)?;
    }
    Ok(())
}

fn validate_result_key_size(key: &[u8]) -> Result<(), WorkerProtocolError> {
    if key.len() > MAX_KEY_BYTES {
        return Err(WorkerProtocolError::result_too_large());
    }
    Ok(())
}

fn validate_nonempty_runtime_string(value: &str) -> Result<(), WorkerProtocolError> {
    if value.is_empty() || value.contains('\0') {
        return Err(WorkerProtocolError::malformed_request());
    }
    Ok(())
}

fn checked_request_size_add(size: usize, value: usize) -> Result<usize, WorkerProtocolError> {
    size.checked_add(value)
        .ok_or_else(WorkerProtocolError::request_too_large)
}

fn validate_rewrite_range(
    range: &KeyRange,
    rewrite: &RewriteRule,
) -> Result<(), WorkerProtocolError> {
    let start = match range.start() {
        Some(start) => Bound::Included(start),
        None => Bound::Unbounded,
    };
    let end = match range.end() {
        Some(end) => Bound::Excluded(end),
        None => Bound::Unbounded,
    };
    keys::rewrite::rewrite_prefix_of_start_bound(
        rewrite.new_key_prefix(),
        rewrite.old_key_prefix(),
        start,
    )
    .map_err(|_| WorkerProtocolError::malformed_request())?;
    keys::rewrite::rewrite_prefix_of_end_bound(
        rewrite.new_key_prefix(),
        rewrite.old_key_prefix(),
        end,
    )
    .map_err(|_| WorkerProtocolError::malformed_request())?;
    Ok(())
}

fn serialize_bytes<S>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    serializer.serialize_str(&base64::encode_config(bytes, base64::STANDARD))
}

fn serialize_optional_bytes<S>(bytes: &Option<Vec<u8>>, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    match bytes {
        Some(bytes) => serializer.serialize_some(&Base64Display(bytes)),
        None => serializer.serialize_none(),
    }
}

struct Base64Display<'a>(&'a [u8]);

impl Serialize for Base64Display<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serialize_bytes(self.0, serializer)
    }
}

#[derive(Deserialize)]
#[serde(transparent)]
struct EncodedBytes(String);

impl EncodedBytes {
    fn decode_request(self) -> Result<Vec<u8>, WorkerProtocolError> {
        if self.0.len() > MAX_BASE64_KEY_BYTES {
            return Err(WorkerProtocolError::request_too_large());
        }
        let bytes = base64::decode_config(&self.0, base64::STANDARD)
            .map_err(|_| WorkerProtocolError::malformed_request())?;
        if base64::encode_config(&bytes, base64::STANDARD) != self.0 {
            return Err(WorkerProtocolError::malformed_request());
        }
        validate_key_size(&bytes)?;
        Ok(bytes)
    }

    fn decode_result(self) -> Result<Vec<u8>, WorkerProtocolError> {
        if self.0.len() > MAX_BASE64_KEY_BYTES {
            return Err(WorkerProtocolError::result_too_large());
        }
        let bytes = base64::decode_config(&self.0, base64::STANDARD)
            .map_err(|_| WorkerProtocolError::malformed_result())?;
        if base64::encode_config(&bytes, base64::STANDARD) != self.0 {
            return Err(WorkerProtocolError::malformed_result());
        }
        validate_result_key_size(&bytes)?;
        Ok(bytes)
    }
}

fn deserialize_present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPrepareTaskRequest {
    task_spec: RawTaskSpec,
    runtime_access: RawRuntimeAccess,
}

impl RawPrepareTaskRequest {
    fn into_domain(
        self,
        policy: PrepareRequestDecodePolicy,
    ) -> Result<PrepareTaskRequest, WorkerProtocolError> {
        PrepareTaskRequest::new(
            self.task_spec.into_domain(policy)?,
            self.runtime_access.into_domain()?,
        )
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTaskSpec {
    target_cluster_id: u64,
    region_id: u64,
    region_epoch: RawRegionEpoch,
    api_version: String,
    source_backend: RawSourceBackend,
    source_ssts: Vec<RawSourceSst>,
}

impl RawTaskSpec {
    fn into_domain(
        self,
        policy: PrepareRequestDecodePolicy,
    ) -> Result<TaskSpec, WorkerProtocolError> {
        if self.source_ssts.len() > MAX_SOURCE_SSTS {
            return Err(WorkerProtocolError::request_too_large());
        }
        let source_ssts = self
            .source_ssts
            .into_iter()
            .map(RawSourceSst::into_domain)
            .collect::<Result<Vec<_>, _>>()?;
        TaskSpec::new(
            self.target_cluster_id,
            self.region_id,
            self.region_epoch.into_domain()?,
            ApiVersion::from_wire(&self.api_version)?,
            self.source_backend.into_domain(policy)?,
            source_ssts,
        )
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRegionEpoch {
    conf_ver: u64,
    version: u64,
}

impl RawRegionEpoch {
    fn into_domain(self) -> Result<RegionEpoch, WorkerProtocolError> {
        RegionEpoch::new(self.conf_ver, self.version)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSourceBackend {
    #[serde(rename = "type")]
    backend_type: String,
    #[serde(default, deserialize_with = "deserialize_present")]
    endpoint: Option<String>,
    #[serde(default, deserialize_with = "deserialize_present")]
    region: Option<String>,
    #[serde(default, deserialize_with = "deserialize_present")]
    bucket: Option<String>,
    #[serde(default, deserialize_with = "deserialize_present")]
    prefix: Option<String>,
    #[serde(default, deserialize_with = "deserialize_present")]
    force_path_style: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_present")]
    provider: Option<String>,
    #[serde(default, deserialize_with = "deserialize_present")]
    path: Option<String>,
}

impl RawSourceBackend {
    fn into_domain(
        self,
        policy: PrepareRequestDecodePolicy,
    ) -> Result<SourceBackend, WorkerProtocolError> {
        match self.backend_type.as_str() {
            "s3" => {
                if self.path.is_some() {
                    return Err(WorkerProtocolError::malformed_request());
                }
                let bucket = self
                    .bucket
                    .ok_or_else(WorkerProtocolError::malformed_request)?;
                Ok(SourceBackend::s3(S3SourceBackend::new(
                    self.endpoint,
                    self.region,
                    bucket,
                    self.prefix,
                    self.force_path_style.unwrap_or(false),
                    self.provider,
                )?))
            }
            "local" => {
                if self.endpoint.is_some()
                    || self.region.is_some()
                    || self.bucket.is_some()
                    || self.prefix.is_some()
                    || self.force_path_style.is_some()
                    || self.provider.is_some()
                {
                    return Err(WorkerProtocolError::malformed_request());
                }
                let path = self
                    .path
                    .ok_or_else(WorkerProtocolError::malformed_request)?;
                let backend = LocalSourceBackend::new(path)?;
                if !policy.allow_local_source {
                    return Err(WorkerProtocolError::unsupported_request());
                }
                Ok(SourceBackend::local(backend))
            }
            _ => Err(WorkerProtocolError::unsupported_request()),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSourceSst {
    name: String,
    length: u64,
    cf: String,
    range: RawKeyRange,
    #[serde(
        default,
        deserialize_with = "serde_with::rust::double_option::deserialize"
    )]
    cipher_iv: Option<Option<EncodedBytes>>,
    rewrite_rule: RawRewriteRule,
}

impl RawSourceSst {
    fn into_domain(self) -> Result<SourceSst, WorkerProtocolError> {
        SourceSst::new(
            self.name,
            self.length,
            SourceCf::from_wire(&self.cf)?,
            self.range.into_domain()?,
            self.cipher_iv
                .ok_or_else(WorkerProtocolError::malformed_request)?
                .map(EncodedBytes::decode_request)
                .transpose()?,
            self.rewrite_rule.into_domain()?,
        )
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawKeyRange {
    #[serde(
        default,
        deserialize_with = "serde_with::rust::double_option::deserialize"
    )]
    start: Option<Option<EncodedBytes>>,
    #[serde(
        default,
        deserialize_with = "serde_with::rust::double_option::deserialize"
    )]
    end: Option<Option<EncodedBytes>>,
}

impl RawKeyRange {
    fn into_domain(self) -> Result<KeyRange, WorkerProtocolError> {
        KeyRange::new(
            self.start
                .ok_or_else(WorkerProtocolError::malformed_request)?
                .map(EncodedBytes::decode_request)
                .transpose()?,
            self.end
                .ok_or_else(WorkerProtocolError::malformed_request)?
                .map(EncodedBytes::decode_request)
                .transpose()?,
        )
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRewriteRule {
    old_key_prefix: EncodedBytes,
    new_key_prefix: EncodedBytes,
    new_timestamp: u64,
}

impl RawRewriteRule {
    fn into_domain(self) -> Result<RewriteRule, WorkerProtocolError> {
        RewriteRule::new(
            self.old_key_prefix.decode_request()?,
            self.new_key_prefix.decode_request()?,
            self.new_timestamp,
        )
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRuntimeAccess {
    #[serde(default, deserialize_with = "deserialize_present")]
    source_credentials: Option<RawSourceCredentials>,
    #[serde(default, deserialize_with = "deserialize_present")]
    cipher: Option<RawCipher>,
}

impl RawRuntimeAccess {
    fn into_domain(self) -> Result<RuntimeAccess, WorkerProtocolError> {
        RuntimeAccess::new(
            self.source_credentials
                .map(RawSourceCredentials::into_domain)
                .transpose()?,
            self.cipher.map(RawCipher::into_domain).transpose()?,
        )
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSourceCredentials {
    #[serde(rename = "type")]
    credential_type: String,
    #[serde(default, deserialize_with = "deserialize_present")]
    access_key: Option<String>,
    #[serde(default, deserialize_with = "deserialize_present")]
    secret_access_key: Option<String>,
    #[serde(default, deserialize_with = "deserialize_present")]
    session_token: Option<String>,
}

impl RawSourceCredentials {
    fn into_domain(self) -> Result<S3Credentials, WorkerProtocolError> {
        if self.credential_type != "s3" {
            return Err(WorkerProtocolError::unsupported_request());
        }
        let access_key = self
            .access_key
            .ok_or_else(WorkerProtocolError::malformed_request)?;
        let secret_access_key = self
            .secret_access_key
            .ok_or_else(WorkerProtocolError::malformed_request)?;
        S3Credentials::new(access_key, secret_access_key, self.session_token)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawCipher {
    #[serde(rename = "type")]
    cipher_type: String,
    #[serde(default, deserialize_with = "deserialize_present")]
    key: Option<EncodedBytes>,
}

impl RawCipher {
    fn into_domain(self) -> Result<Cipher, WorkerProtocolError> {
        let cipher_type = CipherType::from_wire(&self.cipher_type)?;
        let key = self
            .key
            .ok_or_else(WorkerProtocolError::malformed_request)?
            .decode_request()?;
        Cipher::new(cipher_type, key)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawBuildResult {
    outputs: Vec<RawBuiltSst>,
    max_ts: u64,
}

impl RawBuildResult {
    fn into_domain(self) -> Result<BuildResult, WorkerProtocolError> {
        if self.outputs.len() > MAX_BUILD_OUTPUTS {
            return Err(WorkerProtocolError::result_too_large());
        }
        BuildResult::new(
            self.outputs
                .into_iter()
                .map(RawBuiltSst::into_domain)
                .collect::<Result<Vec<_>, _>>()?,
            self.max_ts,
        )
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawBuiltSst {
    file_id: u64,
    smallest: EncodedBytes,
    biggest: EncodedBytes,
    meta_offset: u32,
}

impl RawBuiltSst {
    fn into_domain(self) -> Result<BuiltSst, WorkerProtocolError> {
        BuiltSst::new(
            self.file_id,
            self.smallest.decode_result()?,
            self.biggest.decode_result()?,
            self.meta_offset,
        )
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawErrorResponse {
    error: String,
}

#[cfg(test)]
mod tests;
