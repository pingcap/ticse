// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Strict untrusted JSON DTOs and public codec entry points.

use serde::Deserialize;

use super::{
    access::{Cipher, CipherType, RuntimeAccess, S3Credentials},
    backend::{LocalSourceBackend, S3SourceBackend, SourceBackend},
    codec::{EncodedBytes, ErrorSubject, deserialize_present, encode_bounded, ensure_decode_size},
    error::WorkerProtocolError,
    error_response::ErrorResponse,
    limits::{
        MAX_BUILD_OUTPUTS, MAX_BUILD_RESULT_BYTES, MAX_ERROR_RESPONSE_BYTES,
        MAX_PREPARE_REQUEST_BYTES, MAX_SOURCE_SSTS,
    },
    request::{
        ApiVersion, KeyRange, PrepareTaskRequest, RegionEpoch, RewriteRule, SourceCf, SourceSst,
        TaskSpec,
    },
    result::{BuildResult, BuiltSst},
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
