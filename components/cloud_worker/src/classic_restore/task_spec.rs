// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    collections::HashSet,
    convert::{TryFrom, TryInto},
    fmt,
    ops::Bound,
};

use engine_traits::{CF_DEFAULT, CF_WRITE};
use kvproto::{
    brpb::{CipherInfo, S3, StorageBackend, StorageBackend_oneof_backend as StorageBackendKind},
    classic_restorepb as wire,
    encryptionpb::EncryptionMethod,
    import_sstpb::{DownloadRequestType, SstMeta},
    kvrpcpb::ApiVersion,
};
use protobuf::{Message, ProtobufEnum};
use thiserror::Error;
use url::Url;
use uuid::Uuid;

use super::{
    DfsWriteHint, LegacySourceContext, LegacySstDownloadInput, LegacySstDownloadPlan,
    MAX_PREPARED_ID_BYTES, PREPARED_RESULT_SHA256_LENGTH, PrepareExecutionIdentity,
};

/// Maximum accepted size of one serialized HTTP prepare request.
pub const MAX_PREPARE_REQUEST_BYTES: usize = 16 * 1024 * 1024;
/// Maximum accepted size of the immutable TaskSpec bytes in one request.
pub const MAX_TASK_SPEC_BYTES: usize = 15 * 1024 * 1024;
/// Maximum accepted serialized size of request-scoped runtime access.
pub const MAX_RUNTIME_ACCESS_BYTES: usize = 256 * 1024;
/// Maximum number of source SST descriptors in one Region task.
pub const MAX_SOURCE_SSTS: usize = 16_384;
/// Maximum number of protobuf field occurrences inspected before TaskSpec
/// parse.
pub const MAX_TASK_SPEC_WIRE_FIELDS: usize = 200_000;

const MAX_SOURCE_SST_WIRE_BYTES: usize = 64 * 1024;
const MAX_OBJECT_NAME_BYTES: usize = 4 * 1024;
const MAX_BACKEND_COMPONENT_BYTES: usize = 4 * 1024;
const MAX_KEY_BYTES: usize = 8 * 1024;
const MAX_PROTOBUF_FIELD_NUMBER: u64 = (1 << 29) - 1;
const TASK_SPEC_HASH_DOMAIN: &[u8] = b"tikv/classic-restore/task-spec/v1\0";

/// Stable error categories produced before a prepare execution is admitted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PrepareRequestErrorKind {
    /// The request is malformed or violates the V1 contract.
    InvalidArgument,
    /// The request selects a profile that V1 deliberately does not implement.
    Unsupported,
    /// Runtime source access does not identify the immutable bound namespace.
    SourceBackendMismatch,
    /// A local dependency failed while deriving immutable request identity.
    Internal,
}

/// A redacted TaskSpec/request validation failure.
///
/// The display text is intentionally fixed and never contains protobuf values,
/// storage locations, credentials, cipher material, or source object names.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("{safe_message}")]
pub struct PrepareRequestError {
    kind: PrepareRequestErrorKind,
    safe_message: &'static str,
}

impl PrepareRequestError {
    /// Returns the transport-independent category used by the service layer.
    pub fn kind(&self) -> PrepareRequestErrorKind {
        self.kind
    }

    /// Returns a message safe to place in a wire error response.
    pub fn safe_message(&self) -> &'static str {
        self.safe_message
    }

    fn invalid() -> Self {
        Self {
            kind: PrepareRequestErrorKind::InvalidArgument,
            safe_message: "invalid classic restore prepare request",
        }
    }

    fn unsupported() -> Self {
        Self {
            kind: PrepareRequestErrorKind::Unsupported,
            safe_message: "unsupported classic restore prepare request",
        }
    }

    fn source_backend_mismatch() -> Self {
        Self {
            kind: PrepareRequestErrorKind::SourceBackendMismatch,
            safe_message: "classic restore source backend does not match runtime access",
        }
    }

    fn internal() -> Self {
        Self {
            kind: PrepareRequestErrorKind::Internal,
            safe_message: "classic restore prepare request validation failed internally",
        }
    }
}

/// Source backend capabilities selected by trusted Worker configuration.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SourceBackendCapability {
    allow_local: bool,
}

impl SourceBackendCapability {
    /// Returns the production V1 capability, which accepts only S3 sources.
    pub const fn production() -> Self {
        Self { allow_local: false }
    }

    /// Returns the development/test capability that additionally accepts Local.
    ///
    /// The Stage 6 service configuration is responsible for rejecting this
    /// capability in release deployments.
    pub const fn with_test_local() -> Self {
        Self { allow_local: true }
    }
}

/// Pure, validated input consumed by the Stage 6 service/runtime factory.
///
/// This value owns no importer, PD, or DFS handle and constructing it performs
/// no external IO. Its custom Debug implementation reveals only bounded
/// counts and non-secret numeric routing metadata.
pub struct ValidatedPrepareTask {
    identity: PrepareExecutionIdentity,
    target_cluster_id: u64,
    api_version: ApiVersion,
    download_plan: LegacySstDownloadPlan,
    dfs_write_hint: DfsWriteHint,
    total_input_bytes: u64,
}

impl fmt::Debug for ValidatedPrepareTask {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ValidatedPrepareTask")
            .field("identity", &self.identity)
            .field("target_cluster_id", &self.target_cluster_id)
            .field("api_version", &self.api_version)
            .field("source_count", &self.download_plan.ssts.len())
            .field("total_input_bytes", &self.total_input_bytes)
            .finish_non_exhaustive()
    }
}

impl ValidatedPrepareTask {
    /// Returns the exact Task and physical execution identity.
    pub fn identity(&self) -> &PrepareExecutionIdentity {
        &self.identity
    }

    /// Returns the target cluster bound by the immutable TaskSpec.
    pub fn target_cluster_id(&self) -> u64 {
        self.target_cluster_id
    }

    /// Returns the transactional key codec required by the importer.
    pub fn api_version(&self) -> ApiVersion {
        self.api_version
    }

    /// Returns the validated Stage 4 source download plan.
    pub fn download_plan(&self) -> &LegacySstDownloadPlan {
        &self.download_plan
    }

    /// Returns the Region hint that the trusted target factory combines with
    /// its fixed namespace and build profile.
    pub fn dfs_write_hint(&self) -> DfsWriteHint {
        self.dfs_write_hint
    }

    /// Returns the checked sum of all declared source object lengths.
    pub fn total_input_bytes(&self) -> u64 {
        self.total_input_bytes
    }
}

/// Decodes and validates a complete protobuf prepare request without IO.
///
/// The TaskSpec digest is calculated from the exact received bytes before the
/// TaskSpec protobuf is parsed. Every source gets a fresh importer UUID only
/// after all request, TaskSpec, backend, and cipher validation has succeeded.
pub fn decode_prepare_task_request(
    request_bytes: &[u8],
    source_capability: SourceBackendCapability,
) -> Result<ValidatedPrepareTask, PrepareRequestError> {
    preflight_request_wire(request_bytes)?;
    let mut request = protobuf::parse_from_bytes::<wire::PrepareTaskRequestV1>(request_bytes)
        .map_err(|_| PrepareRequestError::invalid())?;
    reject_unknown(&request)?;
    if request.get_prepare_execution_id() == 0
        || request.get_task_spec().is_empty()
        || !request.has_runtime_access()
    {
        return Err(PrepareRequestError::invalid());
    }

    let task_spec_hash = hash_task_spec(request.get_task_spec())?;
    preflight_task_spec_wire(request.get_task_spec())?;
    let mut task_spec =
        protobuf::parse_from_bytes::<wire::ClassicRestoreTaskSpecV1>(request.get_task_spec())
            .map_err(|_| PrepareRequestError::invalid())?;
    reject_unknown_task_spec(&task_spec)?;

    let runtime_access = request.mut_runtime_access();
    reject_unknown_runtime_access(runtime_access)?;
    validate_task_spec_shape(&task_spec)?;
    let api_version = validate_api_version(task_spec.get_api_version())?;
    let cipher = validate_cipher(runtime_access)?;
    validate_source_ssts(task_spec.get_source_ssts(), cipher.as_ref())?;

    let runtime_backend = validate_source_backend(
        task_spec.get_source_backend_binding(),
        runtime_access.get_storage_backend(),
        source_capability,
    )?;

    let identity = PrepareExecutionIdentity::new(
        task_spec.take_restore_id(),
        task_spec.take_task_id(),
        request.get_prepare_execution_id(),
        task_spec_hash,
    )
    .map_err(|_| PrepareRequestError::invalid())?;
    let dfs_write_hint = DfsWriteHint::new(
        task_spec.get_region_id(),
        task_spec.get_region_epoch().get_version(),
    )
    .map_err(|_| PrepareRequestError::invalid())?;
    let target_cluster_id = task_spec.get_target_cluster_id();
    let total_input_bytes = checked_source_length(task_spec.get_source_ssts())?;
    let download_plan = build_download_plan(task_spec, runtime_backend, cipher, api_version);

    Ok(ValidatedPrepareTask {
        identity,
        target_cluster_id,
        api_version,
        download_plan,
        dfs_write_hint,
        total_input_bytes,
    })
}

fn hash_task_spec(
    task_spec_bytes: &[u8],
) -> Result<[u8; PREPARED_RESULT_SHA256_LENGTH], PrepareRequestError> {
    let capacity = TASK_SPEC_HASH_DOMAIN
        .len()
        .checked_add(task_spec_bytes.len())
        .ok_or_else(PrepareRequestError::invalid)?;
    let mut input = Vec::with_capacity(capacity);
    input.extend_from_slice(TASK_SPEC_HASH_DOMAIN);
    input.extend_from_slice(task_spec_bytes);
    let digest = file_system::sha256(&input).map_err(|_| PrepareRequestError::internal())?;
    digest
        .as_slice()
        .try_into()
        .map_err(|_| PrepareRequestError::internal())
}

fn validate_task_spec_shape(
    task_spec: &wire::ClassicRestoreTaskSpecV1,
) -> Result<(), PrepareRequestError> {
    if task_spec.get_restore_id().is_empty()
        || task_spec.get_restore_id().len() > MAX_PREPARED_ID_BYTES
        || task_spec.get_task_id().is_empty()
        || task_spec.get_task_id().len() > MAX_PREPARED_ID_BYTES
        || task_spec.get_target_cluster_id() == 0
        || task_spec.get_region_id() == 0
        || !task_spec.has_region_epoch()
        || task_spec.get_region_epoch().get_conf_ver() == 0
        || task_spec.get_region_epoch().get_version() == 0
        || !task_spec.has_source_backend_binding()
        || task_spec.get_source_ssts().is_empty()
        || task_spec.get_source_ssts().len() > MAX_SOURCE_SSTS
    {
        return Err(PrepareRequestError::invalid());
    }
    Ok(())
}

fn validate_api_version(api_version: ApiVersion) -> Result<ApiVersion, PrepareRequestError> {
    match api_version {
        ApiVersion::V1 | ApiVersion::V2 => Ok(api_version),
        ApiVersion::V1ttl => Err(PrepareRequestError::unsupported()),
    }
}

fn validate_cipher(
    runtime_access: &wire::RuntimeAccessV1,
) -> Result<Option<CipherInfo>, PrepareRequestError> {
    if !runtime_access.has_cipher_info() {
        return Ok(None);
    }
    let cipher = runtime_access.get_cipher_info();
    reject_unknown(cipher)?;
    let expected_key_length = match cipher.get_cipher_type() {
        EncryptionMethod::Plaintext => 0,
        EncryptionMethod::Aes128Ctr | EncryptionMethod::Sm4Ctr => 16,
        EncryptionMethod::Aes192Ctr => 24,
        EncryptionMethod::Aes256Ctr => 32,
        EncryptionMethod::Unknown => return Err(PrepareRequestError::invalid()),
    };
    if cipher.get_cipher_key().len() != expected_key_length {
        return Err(PrepareRequestError::invalid());
    }
    if cipher.get_cipher_type() == EncryptionMethod::Plaintext {
        Ok(None)
    } else {
        Ok(Some(cipher.clone()))
    }
}

fn validate_source_ssts(
    source_ssts: &[wire::SourceSstV1],
    cipher: Option<&CipherInfo>,
) -> Result<(), PrepareRequestError> {
    let mut seen = HashSet::with_capacity(source_ssts.len());
    let mut has_write_sst = false;
    for source in source_ssts {
        if source.get_name().is_empty()
            || source.get_name().len() > MAX_OBJECT_NAME_BYTES
            || !is_safe_object_name(source.get_name())
            || source.get_length() == 0
            || (source.get_cf_name() != CF_WRITE && source.get_cf_name() != CF_DEFAULT)
            || !source.has_range()
            || !source.has_rewrite_rule()
            || source.get_range().get_start().len() > MAX_KEY_BYTES
            || source.get_range().get_end().len() > MAX_KEY_BYTES
            || (!source.get_range().get_start().is_empty()
                && !source.get_range().get_end().is_empty()
                && source.get_range().get_start() >= source.get_range().get_end())
            || source.get_rewrite_rule().get_old_key_prefix().len() > MAX_KEY_BYTES
            || source.get_rewrite_rule().get_new_key_prefix().len() > MAX_KEY_BYTES
            || source.get_cipher_iv().len() > MAX_KEY_BYTES
        {
            return Err(PrepareRequestError::invalid());
        }
        reject_unknown(source)?;
        reject_unknown(source.get_range())?;
        reject_unknown(source.get_rewrite_rule())?;
        if source.get_rewrite_rule().get_ignore_after_timestamp() != 0
            || source.get_rewrite_rule().get_ignore_before_timestamp() != 0
        {
            return Err(PrepareRequestError::unsupported());
        }
        if !seen.insert((source.get_name(), source.get_cf_name())) {
            return Err(PrepareRequestError::invalid());
        }
        validate_rewrite_range(source)?;
        has_write_sst |= source.get_cf_name() == CF_WRITE;
        if cipher.is_some() && source.get_cipher_iv().len() != 16 {
            return Err(PrepareRequestError::invalid());
        }
        if cipher.is_none() && !source.get_cipher_iv().is_empty() {
            return Err(PrepareRequestError::invalid());
        }
    }
    if !has_write_sst {
        return Err(PrepareRequestError::invalid());
    }
    checked_source_length(source_ssts)?;
    Ok(())
}

fn validate_rewrite_range(source: &wire::SourceSstV1) -> Result<(), PrepareRequestError> {
    let range = source.get_range();
    let rewrite = source.get_rewrite_rule();
    let start = if range.get_start().is_empty() {
        Bound::Unbounded
    } else {
        Bound::Included(range.get_start())
    };
    let end = if range.get_end().is_empty() {
        Bound::Unbounded
    } else {
        Bound::Excluded(range.get_end())
    };

    // download_ext reverses the Region range from the rewritten keyspace back
    // into the source keyspace before iterating the downloaded SST. Prove that
    // operation can succeed while request validation is still pure and IO-free.
    keys::rewrite::rewrite_prefix_of_start_bound(
        rewrite.get_new_key_prefix(),
        rewrite.get_old_key_prefix(),
        start,
    )
    .map_err(|_| PrepareRequestError::invalid())?;
    keys::rewrite::rewrite_prefix_of_end_bound(
        rewrite.get_new_key_prefix(),
        rewrite.get_old_key_prefix(),
        end,
    )
    .map_err(|_| PrepareRequestError::invalid())?;
    Ok(())
}

fn checked_source_length(source_ssts: &[wire::SourceSstV1]) -> Result<u64, PrepareRequestError> {
    source_ssts.iter().try_fold(0u64, |sum, source| {
        sum.checked_add(source.get_length())
            .ok_or_else(PrepareRequestError::invalid)
    })
}

fn is_safe_object_name(name: &str) -> bool {
    !name.starts_with('/')
        && !name.ends_with('/')
        && !name.contains('\0')
        && !name.contains('\\')
        && name
            .split('/')
            .all(|component| !component.is_empty() && component != "." && component != "..")
}

fn validate_source_backend(
    binding: &StorageBackend,
    runtime: &StorageBackend,
    capability: SourceBackendCapability,
) -> Result<StorageBackend, PrepareRequestError> {
    reject_unknown_storage_backend(binding)?;
    reject_unknown_storage_backend(runtime)?;
    match &binding.backend {
        Some(StorageBackendKind::S3(binding_s3)) => {
            // Validate the checkpointed identity before comparing it with
            // refreshable access. An invalid binding makes the task itself
            // unusable; changing only RuntimeAccess must not appear to fix it.
            validate_s3_binding(binding_s3)?;
            match &runtime.backend {
                Some(StorageBackendKind::S3(runtime_s3)) => {
                    validate_s3_runtime(runtime_s3)?;
                    if !same_s3_locator(binding_s3, runtime_s3) {
                        return Err(PrepareRequestError::source_backend_mismatch());
                    }
                    Ok(runtime.clone())
                }
                _ => Err(PrepareRequestError::source_backend_mismatch()),
            }
        }
        Some(StorageBackendKind::Local(binding_local)) if capability.allow_local => {
            reject_unknown(binding_local)?;
            if binding_local.get_path().is_empty()
                || binding_local.get_path().len() > MAX_BACKEND_COMPONENT_BYTES
            {
                return Err(PrepareRequestError::invalid());
            }
            match &runtime.backend {
                Some(StorageBackendKind::Local(runtime_local)) => {
                    reject_unknown(runtime_local)?;
                    if binding_local.get_path() != runtime_local.get_path() {
                        return Err(PrepareRequestError::source_backend_mismatch());
                    }
                    Ok(runtime.clone())
                }
                _ => Err(PrepareRequestError::source_backend_mismatch()),
            }
        }
        Some(StorageBackendKind::Local(_))
        | Some(StorageBackendKind::Noop(_))
        | Some(StorageBackendKind::Gcs(_))
        | Some(StorageBackendKind::CloudDynamic(_))
        | Some(StorageBackendKind::Hdfs(_))
        | Some(StorageBackendKind::AzureBlobStorage(_)) => Err(PrepareRequestError::unsupported()),
        None => Err(PrepareRequestError::invalid()),
    }
}

fn validate_s3_binding(s3: &S3) -> Result<(), PrepareRequestError> {
    reject_unknown(s3)?;
    if s3.get_bucket().is_empty()
        || s3.get_bucket().len() > MAX_BACKEND_COMPONENT_BYTES
        || !s3.get_storage_class().is_empty()
        || !s3.get_sse().is_empty()
        || !s3.get_acl().is_empty()
        || !s3.get_access_key().is_empty()
        || !s3.get_secret_access_key().is_empty()
        || !s3.get_sse_kms_key_id().is_empty()
        || !s3.get_role_arn().is_empty()
        || !s3.get_external_id().is_empty()
        || s3.get_object_lock_enabled()
        || !s3.get_session_token().is_empty()
        || !s3.get_profile().is_empty()
        || !valid_s3_locator_lengths(s3)
        || !valid_s3_provider_endpoint(s3)
        || !valid_s3_endpoint(s3.get_endpoint())
    {
        return Err(PrepareRequestError::invalid());
    }
    Ok(())
}

fn validate_s3_runtime(s3: &S3) -> Result<(), PrepareRequestError> {
    reject_unknown(s3)?;
    let has_access_key = !s3.get_access_key().is_empty();
    let has_secret_access_key = !s3.get_secret_access_key().is_empty();
    // V1 accepts only access fields that the current importer S3 adapter
    // consumes. In particular, `profile` must stay empty rather than silently
    // falling back to the Worker's ambient credentials.
    if !s3.get_storage_class().is_empty()
        || !s3.get_sse().is_empty()
        || !s3.get_acl().is_empty()
        || !s3.get_sse_kms_key_id().is_empty()
        || s3.get_object_lock_enabled()
        || !s3.get_profile().is_empty()
        || has_access_key != has_secret_access_key
        || (!s3.get_session_token().is_empty() && !has_access_key)
        || (!s3.get_external_id().is_empty() && s3.get_role_arn().is_empty())
        || !valid_s3_locator_lengths(s3)
        || !valid_s3_provider_endpoint(s3)
    {
        return Err(PrepareRequestError::invalid());
    }
    Ok(())
}

fn valid_s3_locator_lengths(s3: &S3) -> bool {
    [
        s3.get_endpoint(),
        s3.get_region(),
        s3.get_bucket(),
        s3.get_prefix(),
        s3.get_provider(),
    ]
    .iter()
    .all(|value| value.len() <= MAX_BACKEND_COMPONENT_BYTES)
}

fn valid_s3_provider_endpoint(s3: &S3) -> bool {
    // brpb defines an empty provider as the default AWS implementation. Every
    // non-AWS provider needs an explicit endpoint to identify its namespace.
    s3.get_provider().is_empty() || s3.get_provider() == "aws" || !s3.get_endpoint().is_empty()
}

fn valid_s3_endpoint(endpoint: &str) -> bool {
    if endpoint.is_empty() {
        return true;
    }
    let Ok(url) = Url::parse(endpoint) else {
        return false;
    };
    matches!(url.scheme(), "http" | "https")
        && url.host_str().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none()
}

fn same_s3_locator(binding: &S3, runtime: &S3) -> bool {
    binding.get_endpoint() == runtime.get_endpoint()
        && binding.get_region() == runtime.get_region()
        && binding.get_bucket() == runtime.get_bucket()
        && binding.get_prefix() == runtime.get_prefix()
        && binding.get_force_path_style() == runtime.get_force_path_style()
        && binding.get_provider() == runtime.get_provider()
}

fn build_download_plan(
    mut task_spec: wire::ClassicRestoreTaskSpecV1,
    runtime_backend: StorageBackend,
    cipher: Option<CipherInfo>,
    api_version: ApiVersion,
) -> LegacySstDownloadPlan {
    let region_id = task_spec.get_region_id();
    let region_epoch = task_spec.get_region_epoch().clone();
    let mut ssts = Vec::with_capacity(task_spec.get_source_ssts().len());
    for mut source in task_spec.take_source_ssts().into_vec() {
        let importer_range = source.take_range();
        // Classic restore crops transactional source SSTs to a logical
        // [start, end) Region range. An empty end is the unbounded sentinel;
        // every nonempty end is passed to download_ext as an explicit
        // exclusive bound before Keyspace MVCC encoding.
        let importer_end_exclusive = !importer_range.get_end().is_empty();
        let mut importer_meta = SstMeta::new();
        importer_meta.set_uuid(Uuid::new_v4().as_bytes().to_vec());
        importer_meta.set_range(importer_range);
        importer_meta.set_length(source.get_length());
        importer_meta.set_cf_name(source.take_cf_name());
        importer_meta.set_region_id(region_id);
        importer_meta.set_region_epoch(region_epoch.clone());
        importer_meta.set_end_key_exclusive(importer_end_exclusive);
        importer_meta.set_api_version(api_version);
        importer_meta.set_cipher_iv(source.take_cipher_iv());
        ssts.push(LegacySstDownloadInput {
            importer_meta,
            object_name: source.take_name(),
            rewrite_rule: source.take_rewrite_rule(),
        });
    }
    LegacySstDownloadPlan {
        source: LegacySourceContext {
            backend: runtime_backend,
            cipher,
            request_type: DownloadRequestType::Keyspace,
        },
        ssts,
    }
}

fn reject_unknown(message: &impl Message) -> Result<(), PrepareRequestError> {
    if message.get_unknown_fields().iter().next().is_some() {
        Err(PrepareRequestError::invalid())
    } else {
        Ok(())
    }
}

fn reject_unknown_runtime_access(
    runtime_access: &wire::RuntimeAccessV1,
) -> Result<(), PrepareRequestError> {
    reject_unknown(runtime_access)?;
    if !runtime_access.has_storage_backend() {
        return Err(PrepareRequestError::invalid());
    }
    reject_unknown_storage_backend(runtime_access.get_storage_backend())?;
    if runtime_access.has_cipher_info() {
        reject_unknown(runtime_access.get_cipher_info())?;
    }
    Ok(())
}

fn reject_unknown_task_spec(
    task_spec: &wire::ClassicRestoreTaskSpecV1,
) -> Result<(), PrepareRequestError> {
    reject_unknown(task_spec)?;
    if task_spec.has_region_epoch() {
        reject_unknown(task_spec.get_region_epoch())?;
    }
    if task_spec.has_source_backend_binding() {
        reject_unknown_storage_backend(task_spec.get_source_backend_binding())?;
    }
    for source in task_spec.get_source_ssts() {
        reject_unknown(source)?;
        if source.has_range() {
            reject_unknown(source.get_range())?;
        }
        if source.has_rewrite_rule() {
            reject_unknown(source.get_rewrite_rule())?;
        }
    }
    Ok(())
}

fn reject_unknown_storage_backend(backend: &StorageBackend) -> Result<(), PrepareRequestError> {
    reject_unknown(backend)?;
    match &backend.backend {
        Some(StorageBackendKind::Noop(value)) => reject_unknown(value),
        Some(StorageBackendKind::Local(value)) => reject_unknown(value),
        Some(StorageBackendKind::S3(value)) => reject_unknown(value),
        Some(StorageBackendKind::Gcs(value)) => reject_unknown(value),
        Some(StorageBackendKind::CloudDynamic(value)) => reject_unknown(value),
        Some(StorageBackendKind::Hdfs(value)) => reject_unknown(value),
        Some(StorageBackendKind::AzureBlobStorage(value)) => reject_unknown(value),
        None => Ok(()),
    }
}

#[derive(Default)]
struct WireBudget {
    fields: usize,
    sources: usize,
}

impl WireBudget {
    fn record_field(&mut self) -> Result<(), PrepareRequestError> {
        self.fields = self
            .fields
            .checked_add(1)
            .ok_or_else(PrepareRequestError::invalid)?;
        if self.fields > MAX_TASK_SPEC_WIRE_FIELDS {
            return Err(PrepareRequestError::invalid());
        }
        Ok(())
    }

    fn record_source(&mut self) -> Result<(), PrepareRequestError> {
        self.sources = self
            .sources
            .checked_add(1)
            .ok_or_else(PrepareRequestError::invalid)?;
        if self.sources > MAX_SOURCE_SSTS {
            return Err(PrepareRequestError::invalid());
        }
        Ok(())
    }
}

struct WireCursor<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> WireCursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }

    fn is_empty(&self) -> bool {
        self.position == self.bytes.len()
    }

    fn read_varint(&mut self) -> Result<u64, PrepareRequestError> {
        let mut value = 0u64;
        for byte_index in 0..10 {
            let byte = *self
                .bytes
                .get(self.position)
                .ok_or_else(PrepareRequestError::invalid)?;
            self.position += 1;
            if byte_index == 9 && byte > 1 {
                return Err(PrepareRequestError::invalid());
            }
            value |= u64::from(byte & 0x7f) << (byte_index * 7);
            if byte & 0x80 == 0 {
                return Ok(value);
            }
        }
        Err(PrepareRequestError::invalid())
    }

    fn read_length_delimited(&mut self) -> Result<&'a [u8], PrepareRequestError> {
        let length =
            usize::try_from(self.read_varint()?).map_err(|_| PrepareRequestError::invalid())?;
        let end = self
            .position
            .checked_add(length)
            .filter(|end| *end <= self.bytes.len())
            .ok_or_else(PrepareRequestError::invalid)?;
        let value = &self.bytes[self.position..end];
        self.position = end;
        Ok(value)
    }
}

fn read_field(
    cursor: &mut WireCursor<'_>,
    budget: &mut WireBudget,
) -> Result<(u64, u8), PrepareRequestError> {
    let tag = cursor.read_varint()?;
    let field_number = tag >> 3;
    if field_number == 0 || field_number > MAX_PROTOBUF_FIELD_NUMBER {
        return Err(PrepareRequestError::invalid());
    }
    let wire_type = (tag & 0x07) as u8;
    if wire_type > 2 {
        return Err(PrepareRequestError::invalid());
    }
    budget.record_field()?;
    Ok((field_number, wire_type))
}

fn read_varint_field(
    cursor: &mut WireCursor<'_>,
    wire_type: u8,
) -> Result<u64, PrepareRequestError> {
    if wire_type != 0 {
        return Err(PrepareRequestError::invalid());
    }
    cursor.read_varint()
}

fn read_bytes_field<'a>(
    cursor: &mut WireCursor<'a>,
    wire_type: u8,
    max_length: usize,
) -> Result<&'a [u8], PrepareRequestError> {
    if wire_type != 2 {
        return Err(PrepareRequestError::invalid());
    }
    let bytes = cursor.read_length_delimited()?;
    if bytes.len() > max_length {
        return Err(PrepareRequestError::invalid());
    }
    Ok(bytes)
}

fn record_unique(seen: &mut u32, field_number: u64) -> Result<(), PrepareRequestError> {
    let bit = 1u32
        .checked_shl(u32::try_from(field_number).map_err(|_| PrepareRequestError::invalid())?)
        .ok_or_else(PrepareRequestError::invalid)?;
    if *seen & bit != 0 {
        return Err(PrepareRequestError::invalid());
    }
    *seen |= bit;
    Ok(())
}

fn preflight_request_wire(bytes: &[u8]) -> Result<(), PrepareRequestError> {
    if bytes.is_empty() || bytes.len() > MAX_PREPARE_REQUEST_BYTES {
        return Err(PrepareRequestError::invalid());
    }
    let mut cursor = WireCursor::new(bytes);
    let mut budget = WireBudget::default();
    let mut seen = 0u32;
    while !cursor.is_empty() {
        let (field, wire_type) = read_field(&mut cursor, &mut budget)?;
        record_unique(&mut seen, field)?;
        match field {
            1 => {
                read_varint_field(&mut cursor, wire_type)?;
            }
            2 => {
                read_bytes_field(&mut cursor, wire_type, MAX_TASK_SPEC_BYTES)?;
            }
            3 => {
                let runtime = read_bytes_field(&mut cursor, wire_type, MAX_RUNTIME_ACCESS_BYTES)?;
                scan_runtime_access(runtime, &mut budget)?;
            }
            _ => return Err(PrepareRequestError::invalid()),
        }
    }
    Ok(())
}

fn scan_runtime_access(bytes: &[u8], budget: &mut WireBudget) -> Result<(), PrepareRequestError> {
    let mut cursor = WireCursor::new(bytes);
    let mut seen = 0u32;
    while !cursor.is_empty() {
        let (field, wire_type) = read_field(&mut cursor, budget)?;
        record_unique(&mut seen, field)?;
        let message = read_bytes_field(&mut cursor, wire_type, MAX_RUNTIME_ACCESS_BYTES)?;
        match field {
            1 => scan_storage_backend(message, BackendWireProfile::Runtime, budget)?,
            2 => scan_cipher_info(message, budget)?,
            _ => return Err(PrepareRequestError::invalid()),
        }
    }
    Ok(())
}

fn preflight_task_spec_wire(bytes: &[u8]) -> Result<(), PrepareRequestError> {
    if bytes.is_empty() || bytes.len() > MAX_TASK_SPEC_BYTES {
        return Err(PrepareRequestError::invalid());
    }
    let mut cursor = WireCursor::new(bytes);
    let mut budget = WireBudget::default();
    let mut binding_count = 0usize;
    while !cursor.is_empty() {
        let (field, wire_type) = read_field(&mut cursor, &mut budget)?;
        match field {
            1 | 2 => {
                read_bytes_field(&mut cursor, wire_type, MAX_PREPARED_ID_BYTES)?;
            }
            3 | 4 => {
                read_varint_field(&mut cursor, wire_type)?;
            }
            5 => {
                let epoch = read_bytes_field(&mut cursor, wire_type, MAX_KEY_BYTES)?;
                scan_region_epoch(epoch, &mut budget)?;
            }
            6 => {
                let raw = read_varint_field(&mut cursor, wire_type)?;
                if raw != ApiVersion::V1.value() as u64 && raw != ApiVersion::V2.value() as u64 {
                    return Err(PrepareRequestError::unsupported());
                }
            }
            7 => {
                binding_count = binding_count
                    .checked_add(1)
                    .ok_or_else(PrepareRequestError::invalid)?;
                if binding_count != 1 {
                    return Err(PrepareRequestError::invalid());
                }
                let binding = read_bytes_field(&mut cursor, wire_type, MAX_RUNTIME_ACCESS_BYTES)?;
                scan_storage_backend(binding, BackendWireProfile::Binding, &mut budget)?;
            }
            8 => {
                budget.record_source()?;
                let source = read_bytes_field(&mut cursor, wire_type, MAX_SOURCE_SST_WIRE_BYTES)?;
                scan_source_sst(source, &mut budget)?;
            }
            _ => return Err(PrepareRequestError::invalid()),
        }
    }
    Ok(())
}

fn scan_region_epoch(bytes: &[u8], budget: &mut WireBudget) -> Result<(), PrepareRequestError> {
    let mut cursor = WireCursor::new(bytes);
    while !cursor.is_empty() {
        let (field, wire_type) = read_field(&mut cursor, budget)?;
        match field {
            1 | 2 => {
                read_varint_field(&mut cursor, wire_type)?;
            }
            _ => return Err(PrepareRequestError::invalid()),
        }
    }
    Ok(())
}

fn scan_source_sst(bytes: &[u8], budget: &mut WireBudget) -> Result<(), PrepareRequestError> {
    let mut cursor = WireCursor::new(bytes);
    while !cursor.is_empty() {
        let (field, wire_type) = read_field(&mut cursor, budget)?;
        match field {
            1 => {
                read_bytes_field(&mut cursor, wire_type, MAX_OBJECT_NAME_BYTES)?;
            }
            2 => {
                read_varint_field(&mut cursor, wire_type)?;
            }
            3 => {
                read_bytes_field(&mut cursor, wire_type, MAX_OBJECT_NAME_BYTES)?;
            }
            4 => {
                let range = read_bytes_field(&mut cursor, wire_type, 2 * MAX_KEY_BYTES + 32)?;
                scan_range(range, budget)?;
            }
            5 => {
                read_bytes_field(&mut cursor, wire_type, MAX_KEY_BYTES)?;
            }
            6 => {
                let rule = read_bytes_field(&mut cursor, wire_type, 2 * MAX_KEY_BYTES + 64)?;
                scan_rewrite_rule(rule, budget)?;
            }
            _ => return Err(PrepareRequestError::invalid()),
        }
    }
    Ok(())
}

fn scan_range(bytes: &[u8], budget: &mut WireBudget) -> Result<(), PrepareRequestError> {
    let mut cursor = WireCursor::new(bytes);
    while !cursor.is_empty() {
        let (field, wire_type) = read_field(&mut cursor, budget)?;
        match field {
            1 | 2 => {
                read_bytes_field(&mut cursor, wire_type, MAX_KEY_BYTES)?;
            }
            _ => return Err(PrepareRequestError::invalid()),
        }
    }
    Ok(())
}

fn scan_rewrite_rule(bytes: &[u8], budget: &mut WireBudget) -> Result<(), PrepareRequestError> {
    let mut cursor = WireCursor::new(bytes);
    while !cursor.is_empty() {
        let (field, wire_type) = read_field(&mut cursor, budget)?;
        match field {
            1 | 2 => {
                read_bytes_field(&mut cursor, wire_type, MAX_KEY_BYTES)?;
            }
            3..=5 => {
                read_varint_field(&mut cursor, wire_type)?;
            }
            _ => return Err(PrepareRequestError::invalid()),
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum BackendWireProfile {
    Binding,
    Runtime,
}

fn scan_storage_backend(
    bytes: &[u8],
    profile: BackendWireProfile,
    budget: &mut WireBudget,
) -> Result<(), PrepareRequestError> {
    let mut cursor = WireCursor::new(bytes);
    let mut backend_count = 0usize;
    while !cursor.is_empty() {
        let (field, wire_type) = read_field(&mut cursor, budget)?;
        backend_count = backend_count
            .checked_add(1)
            .ok_or_else(PrepareRequestError::invalid)?;
        if backend_count != 1 {
            return Err(PrepareRequestError::invalid());
        }
        let backend = read_bytes_field(&mut cursor, wire_type, MAX_RUNTIME_ACCESS_BYTES)?;
        match field {
            1 => scan_noop(backend, budget)?,
            2 => scan_local(backend, budget)?,
            3 => scan_s3(backend, profile, budget)?,
            4 => scan_gcs(backend, budget)?,
            5 => scan_cloud_dynamic(backend, budget)?,
            6 => scan_hdfs(backend, budget)?,
            7 => scan_azure(backend, budget)?,
            _ => return Err(PrepareRequestError::invalid()),
        }
    }
    Ok(())
}

fn scan_noop(bytes: &[u8], budget: &mut WireBudget) -> Result<(), PrepareRequestError> {
    let mut cursor = WireCursor::new(bytes);
    if cursor.is_empty() {
        return Ok(());
    }
    read_field(&mut cursor, budget)?;
    Err(PrepareRequestError::invalid())
}

fn scan_local(bytes: &[u8], budget: &mut WireBudget) -> Result<(), PrepareRequestError> {
    scan_string_fields(bytes, &[1], budget)
}

fn scan_s3(
    bytes: &[u8],
    profile: BackendWireProfile,
    budget: &mut WireBudget,
) -> Result<(), PrepareRequestError> {
    let mut cursor = WireCursor::new(bytes);
    let mut seen = 0u32;
    while !cursor.is_empty() {
        let (field, wire_type) = read_field(&mut cursor, budget)?;
        // S3 contains only singular scalar fields. Reject duplicates so an
        // earlier credential-bearing locator cannot disappear through
        // protobuf last-one-wins parsing while remaining in exact TaskSpec
        // bytes/checkpoints.
        record_unique(&mut seen, field)?;
        match field {
            1..=9 | 11..=13 | 15..=17 => {
                let value = read_bytes_field(&mut cursor, wire_type, MAX_BACKEND_COMPONENT_BYTES)?;
                let forbidden = match profile {
                    BackendWireProfile::Binding => {
                        matches!(field, 5..=9 | 11..=13 | 15 | 17)
                    }
                    BackendWireProfile::Runtime => matches!(field, 5..=7 | 11 | 17),
                };
                if forbidden && !value.is_empty() {
                    return Err(PrepareRequestError::invalid());
                }
            }
            10 => {
                if read_varint_field(&mut cursor, wire_type)? > 1 {
                    return Err(PrepareRequestError::invalid());
                }
            }
            14 => {
                let value = read_varint_field(&mut cursor, wire_type)?;
                if value != 0 {
                    return Err(PrepareRequestError::invalid());
                }
            }
            _ => return Err(PrepareRequestError::invalid()),
        }
    }
    Ok(())
}

fn scan_cipher_info(bytes: &[u8], budget: &mut WireBudget) -> Result<(), PrepareRequestError> {
    let mut cursor = WireCursor::new(bytes);
    while !cursor.is_empty() {
        let (field, wire_type) = read_field(&mut cursor, budget)?;
        match field {
            1 => match read_varint_field(&mut cursor, wire_type)? {
                1..=5 => {}
                _ => return Err(PrepareRequestError::invalid()),
            },
            2 => {
                read_bytes_field(&mut cursor, wire_type, MAX_BACKEND_COMPONENT_BYTES)?;
            }
            _ => return Err(PrepareRequestError::invalid()),
        }
    }
    Ok(())
}

fn scan_gcs(bytes: &[u8], budget: &mut WireBudget) -> Result<(), PrepareRequestError> {
    scan_string_fields(bytes, &[1, 2, 3, 4, 5, 6], budget)
}

fn scan_hdfs(bytes: &[u8], budget: &mut WireBudget) -> Result<(), PrepareRequestError> {
    scan_string_fields(bytes, &[1], budget)
}

fn scan_azure(bytes: &[u8], budget: &mut WireBudget) -> Result<(), PrepareRequestError> {
    let mut cursor = WireCursor::new(bytes);
    while !cursor.is_empty() {
        let (field, wire_type) = read_field(&mut cursor, budget)?;
        match field {
            1..=6 | 8 | 9 => {
                read_bytes_field(&mut cursor, wire_type, MAX_BACKEND_COMPONENT_BYTES)?;
            }
            10 => {
                let key = read_bytes_field(&mut cursor, wire_type, MAX_RUNTIME_ACCESS_BYTES)?;
                scan_string_fields(key, &[1, 2], budget)?;
            }
            _ => return Err(PrepareRequestError::invalid()),
        }
    }
    Ok(())
}

fn scan_cloud_dynamic(bytes: &[u8], budget: &mut WireBudget) -> Result<(), PrepareRequestError> {
    let mut cursor = WireCursor::new(bytes);
    while !cursor.is_empty() {
        let (field, wire_type) = read_field(&mut cursor, budget)?;
        match field {
            1 => {
                let bucket = read_bytes_field(&mut cursor, wire_type, MAX_RUNTIME_ACCESS_BYTES)?;
                scan_string_fields(bucket, &[1, 3, 4, 5, 6], budget)?;
            }
            2 => {
                read_bytes_field(&mut cursor, wire_type, MAX_BACKEND_COMPONENT_BYTES)?;
            }
            3 => {
                let entry = read_bytes_field(&mut cursor, wire_type, MAX_RUNTIME_ACCESS_BYTES)?;
                scan_string_fields(entry, &[1, 2], budget)?;
            }
            _ => return Err(PrepareRequestError::invalid()),
        }
    }
    Ok(())
}

fn scan_string_fields(
    bytes: &[u8],
    allowed_fields: &[u64],
    budget: &mut WireBudget,
) -> Result<(), PrepareRequestError> {
    let mut cursor = WireCursor::new(bytes);
    while !cursor.is_empty() {
        let (field, wire_type) = read_field(&mut cursor, budget)?;
        if !allowed_fields.contains(&field) {
            return Err(PrepareRequestError::invalid());
        }
        read_bytes_field(&mut cursor, wire_type, MAX_BACKEND_COMPONENT_BYTES)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use kvproto::{
        brpb::{AzureBlobStorage, CloudDynamic, Gcs, Hdfs, Local, Noop},
        import_sstpb::{Range, RewriteRule},
        metapb::RegionEpoch,
    };

    use super::*;

    const EXECUTION_ID: u64 = 0x0102_0304_0506_0708;
    const CLUSTER_ID: u64 = 42;
    const REGION_ID: u64 = 81;

    fn s3_backend(with_runtime_credentials: bool) -> StorageBackend {
        let mut s3 = S3::new();
        s3.set_endpoint("https://s3.example.test".to_owned());
        s3.set_region("test-1".to_owned());
        s3.set_bucket("backup-bucket".to_owned());
        s3.set_prefix("restore/source".to_owned());
        s3.set_force_path_style(true);
        s3.set_provider("aws".to_owned());
        if with_runtime_credentials {
            s3.set_access_key("temporary-access".to_owned());
            s3.set_secret_access_key("temporary-secret".to_owned());
            s3.set_session_token("temporary-session".to_owned());
            s3.set_role_arn("temporary-role".to_owned());
            s3.set_external_id("temporary-external".to_owned());
        }
        let mut backend = StorageBackend::new();
        backend.set_s3(s3);
        backend
    }

    fn source_sst(name: &str, cf_name: &str, length: u64) -> wire::SourceSstV1 {
        let mut range = Range::new();
        range.set_start(b"new/a".to_vec());
        range.set_end(b"new/z".to_vec());
        let mut rewrite = RewriteRule::new();
        rewrite.set_old_key_prefix(b"old/".to_vec());
        rewrite.set_new_key_prefix(b"new/".to_vec());
        rewrite.set_new_timestamp(99);

        let mut source = wire::SourceSstV1::new();
        source.set_name(name.to_owned());
        source.set_length(length);
        source.set_cf_name(cf_name.to_owned());
        source.set_range(range);
        source.set_rewrite_rule(rewrite);
        source
    }

    fn task_spec(api_version: ApiVersion) -> wire::ClassicRestoreTaskSpecV1 {
        let mut epoch = RegionEpoch::new();
        epoch.set_conf_ver(7);
        epoch.set_version(9);

        let mut task = wire::ClassicRestoreTaskSpecV1::new();
        task.set_restore_id(b"restore-id".to_vec());
        task.set_task_id(b"region-task-id".to_vec());
        task.set_target_cluster_id(CLUSTER_ID);
        task.set_region_id(REGION_ID);
        task.set_region_epoch(epoch);
        task.set_api_version(api_version);
        task.set_source_backend_binding(s3_backend(false));
        task.mut_source_ssts()
            .push(source_sst("data/write.sst", CF_WRITE, 101));
        task.mut_source_ssts()
            .push(source_sst("data/default.sst", CF_DEFAULT, 202));
        task
    }

    fn request_for_task(task: &wire::ClassicRestoreTaskSpecV1) -> wire::PrepareTaskRequestV1 {
        let mut runtime = wire::RuntimeAccessV1::new();
        runtime.set_storage_backend(s3_backend(true));
        let mut request = wire::PrepareTaskRequestV1::new();
        request.set_prepare_execution_id(EXECUTION_ID);
        request.set_task_spec(task.write_to_bytes().unwrap());
        request.set_runtime_access(runtime);
        request
    }

    fn decode_request(
        request: &wire::PrepareTaskRequestV1,
    ) -> Result<ValidatedPrepareTask, PrepareRequestError> {
        decode_prepare_task_request(
            &request.write_to_bytes().unwrap(),
            SourceBackendCapability::production(),
        )
    }

    fn assert_error_kind(request: &wire::PrepareTaskRequestV1, expected: PrepareRequestErrorKind) {
        assert_eq!(decode_request(request).unwrap_err().kind(), expected);
    }

    fn append_varint(bytes: &mut Vec<u8>, mut value: u64) {
        while value >= 0x80 {
            bytes.push((value as u8 & 0x7f) | 0x80);
            value >>= 7;
        }
        bytes.push(value as u8);
    }

    fn append_varint_field(bytes: &mut Vec<u8>, field: u64, value: u64) {
        append_varint(bytes, field << 3);
        append_varint(bytes, value);
    }

    fn encrypted_request(
        method: EncryptionMethod,
        key_length: usize,
    ) -> wire::PrepareTaskRequestV1 {
        let mut task = task_spec(ApiVersion::V1);
        for source in task.mut_source_ssts().iter_mut() {
            source.set_cipher_iv(vec![0x55; 16]);
        }
        let mut request = request_for_task(&task);
        let mut cipher = CipherInfo::new();
        cipher.set_cipher_type(method);
        cipher.set_cipher_key(vec![0x44; key_length]);
        request.mut_runtime_access().set_cipher_info(cipher);
        request
    }

    #[test]
    fn test_decode_maps_v1_and_v2_to_stage4_plan() {
        for api_version in [ApiVersion::V1, ApiVersion::V2] {
            let request = request_for_task(&task_spec(api_version));
            let decoded = decode_request(&request).unwrap();
            assert_eq!(decoded.identity().restore_id(), b"restore-id");
            assert_eq!(decoded.identity().task_id(), b"region-task-id");
            assert_eq!(decoded.identity().prepare_execution_id(), EXECUTION_ID);
            assert_eq!(decoded.target_cluster_id(), CLUSTER_ID);
            assert_eq!(decoded.api_version(), api_version);
            assert_eq!(decoded.dfs_write_hint().region_id(), REGION_ID);
            assert_eq!(decoded.dfs_write_hint().region_version(), 9);
            assert_eq!(decoded.total_input_bytes(), 303);

            let plan = decoded.download_plan();
            assert_eq!(plan.source.request_type, DownloadRequestType::Keyspace);
            assert!(plan.source.backend.has_s3());
            assert_eq!(
                plan.source.backend.get_s3().get_access_key(),
                "temporary-access"
            );
            assert!(plan.source.cipher.is_none());
            assert_eq!(plan.ssts.len(), 2);
            assert_ne!(
                plan.ssts[0].importer_meta.get_uuid(),
                plan.ssts[1].importer_meta.get_uuid()
            );
            for input in &plan.ssts {
                let meta = &input.importer_meta;
                assert_eq!(meta.get_uuid().len(), 16);
                assert_eq!(meta.get_region_id(), REGION_ID);
                assert_eq!(meta.get_region_epoch().get_conf_ver(), 7);
                assert_eq!(meta.get_region_epoch().get_version(), 9);
                assert_eq!(meta.get_api_version(), api_version);
                assert!(meta.get_end_key_exclusive());
                assert_eq!(meta.get_range().get_start(), b"new/a");
                assert_eq!(meta.get_range().get_end(), b"new/z");
                assert_eq!(input.rewrite_rule.get_old_key_prefix(), b"old/");
                assert_eq!(input.rewrite_rule.get_new_key_prefix(), b"new/");
                assert_eq!(input.rewrite_rule.get_new_timestamp(), 99);
            }
            assert_eq!(plan.ssts[0].object_name, "data/write.sst");
            assert_eq!(plan.ssts[0].importer_meta.get_cf_name(), CF_WRITE);
            assert_eq!(plan.ssts[0].importer_meta.get_length(), 101);
            assert_eq!(plan.ssts[1].object_name, "data/default.sst");
            assert_eq!(plan.ssts[1].importer_meta.get_cf_name(), CF_DEFAULT);
            assert_eq!(plan.ssts[1].importer_meta.get_length(), 202);
        }
    }

    #[test]
    fn test_decode_keeps_empty_crop_bounds_unbounded_for_importer() {
        let mut task = task_spec(ApiVersion::V2);
        for source in task.mut_source_ssts().iter_mut() {
            source.mut_range().clear_start();
            source.mut_range().clear_end();
        }
        let decoded = decode_request(&request_for_task(&task)).unwrap();

        for input in &decoded.download_plan().ssts {
            assert!(input.importer_meta.get_range().get_start().is_empty());
            assert!(input.importer_meta.get_range().get_end().is_empty());
            assert!(!input.importer_meta.get_end_key_exclusive());
        }
    }

    #[test]
    fn test_decode_accepts_rewrite_successor_and_one_sided_unbounded_ranges() {
        let mut successor = task_spec(ApiVersion::V1);
        for source in successor.mut_source_ssts().iter_mut() {
            let end = keys::next_key(source.get_rewrite_rule().get_new_key_prefix());
            source.mut_range().set_end(end);
        }
        decode_request(&request_for_task(&successor)).unwrap();

        for clear_start in [true, false] {
            let mut task = task_spec(ApiVersion::V1);
            for source in task.mut_source_ssts().iter_mut() {
                if clear_start {
                    source.mut_range().clear_start();
                } else {
                    source.mut_range().clear_end();
                }
            }
            decode_request(&request_for_task(&task)).unwrap();
        }
    }

    #[test]
    fn test_task_spec_hash_uses_exact_received_bytes() {
        let task = task_spec(ApiVersion::V1);
        let canonical = task.write_to_bytes().unwrap();
        let mut alternate = canonical.clone();
        append_varint_field(&mut alternate, 3, CLUSTER_ID);

        let mut canonical_request = request_for_task(&task);
        canonical_request.set_task_spec(canonical);
        let mut alternate_request = canonical_request.clone();
        alternate_request.set_task_spec(alternate);

        let canonical = decode_request(&canonical_request).unwrap();
        let alternate = decode_request(&alternate_request).unwrap();
        assert_eq!(
            hex::encode(canonical.identity().task_spec_hash()),
            "5c05126a2f9f364f2b1063fca1a792ce659e7b6e27b281f776d484ae5afa2a24"
        );
        assert_eq!(canonical.target_cluster_id(), alternate.target_cluster_id());
        assert_ne!(
            canonical.identity().task_spec_hash(),
            alternate.identity().task_spec_hash()
        );
    }

    #[test]
    fn test_rejects_missing_and_invalid_identity_fields() {
        let mut request = request_for_task(&task_spec(ApiVersion::V1));
        request.set_prepare_execution_id(0);
        assert_error_kind(&request, PrepareRequestErrorKind::InvalidArgument);

        let mut task = task_spec(ApiVersion::V1);
        task.clear_restore_id();
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );
        let mut task = task_spec(ApiVersion::V1);
        task.set_task_id(vec![0; MAX_PREPARED_ID_BYTES + 1]);
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );
        let mut task = task_spec(ApiVersion::V1);
        task.set_target_cluster_id(0);
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );
        let mut task = task_spec(ApiVersion::V1);
        task.mut_region_epoch().set_conf_ver(0);
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );
        let mut task = task_spec(ApiVersion::V1);
        task.mut_region_epoch().set_version(0);
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );
    }

    #[test]
    fn test_rejects_unsupported_and_unknown_api_versions_before_parse() {
        let request = request_for_task(&task_spec(ApiVersion::V1ttl));
        assert_error_kind(&request, PrepareRequestErrorKind::Unsupported);

        let mut task_bytes = task_spec(ApiVersion::V1).write_to_bytes().unwrap();
        append_varint_field(&mut task_bytes, 6, 99);
        let mut request = request_for_task(&task_spec(ApiVersion::V1));
        request.set_task_spec(task_bytes);
        assert_error_kind(&request, PrepareRequestErrorKind::Unsupported);
    }

    #[test]
    fn test_rejects_source_shape_and_length_errors() {
        let mut task = task_spec(ApiVersion::V1);
        task.clear_source_ssts();
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );

        let mut task = task_spec(ApiVersion::V1);
        task.mut_source_ssts()[0].set_length(0);
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );
        let mut task = task_spec(ApiVersion::V1);
        task.mut_source_ssts()[0].set_cf_name("lock".to_owned());
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );
        let mut task = task_spec(ApiVersion::V1);
        task.mut_source_ssts()[0].clear_range();
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );
        let mut task = task_spec(ApiVersion::V1);
        task.mut_source_ssts()[0].clear_rewrite_rule();
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );
        let mut task = task_spec(ApiVersion::V1);
        task.mut_source_ssts()[0]
            .mut_range()
            .set_start(b"new/z".to_vec());
        task.mut_source_ssts()[0]
            .mut_range()
            .set_end(b"new/a".to_vec());
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );
        let mut task = task_spec(ApiVersion::V1);
        task.mut_source_ssts()[0]
            .mut_range()
            .set_end(b"new/a".to_vec());
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );
        let mut task = task_spec(ApiVersion::V1);
        task.mut_source_ssts()[0]
            .mut_range()
            .set_start(b"a".to_vec());
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );
        let mut task = task_spec(ApiVersion::V1);
        task.mut_source_ssts()[0].mut_range().set_end(b"z".to_vec());
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );
        let mut task = task_spec(ApiVersion::V1);
        task.mut_source_ssts()[0]
            .mut_rewrite_rule()
            .set_ignore_after_timestamp(1);
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::Unsupported,
        );
        let mut task = task_spec(ApiVersion::V1);
        task.mut_source_ssts()[0]
            .mut_rewrite_rule()
            .set_ignore_before_timestamp(1);
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::Unsupported,
        );
        let mut task = task_spec(ApiVersion::V1);
        for source in task.mut_source_ssts().iter_mut() {
            source.set_cf_name(CF_DEFAULT.to_owned());
        }
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );
        let mut task = task_spec(ApiVersion::V1);
        task.mut_source_ssts()[0].set_length(u64::MAX);
        task.mut_source_ssts()[1].set_length(1);
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );
        let mut task = task_spec(ApiVersion::V1);
        let duplicate = task.get_source_ssts()[0].clone();
        task.mut_source_ssts().push(duplicate);
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );
    }

    #[test]
    fn test_rejects_object_name_traversal() {
        for name in [
            "",
            "/absolute.sst",
            "../escape.sst",
            "dir/../escape.sst",
            "./source.sst",
            "dir//source.sst",
            "dir/source.sst/",
            "dir\\source.sst",
            "dir/\0source.sst",
        ] {
            let mut task = task_spec(ApiVersion::V1);
            task.mut_source_ssts()[0].set_name(name.to_owned());
            assert_error_kind(
                &request_for_task(&task),
                PrepareRequestErrorKind::InvalidArgument,
            );
        }
    }

    #[test]
    fn test_allows_runtime_s3_credentials_but_rejects_binding_credentials() {
        let request = request_for_task(&task_spec(ApiVersion::V1));
        decode_request(&request).unwrap();

        let mut ambient = request_for_task(&task_spec(ApiVersion::V1));
        ambient
            .mut_runtime_access()
            .set_storage_backend(s3_backend(false));
        decode_request(&ambient).unwrap();

        let mut task = task_spec(ApiVersion::V1);
        task.mut_source_backend_binding()
            .mut_s3()
            .set_access_key("must-not-be-checkpointed".to_owned());
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );
    }

    #[test]
    fn test_rejects_runtime_write_options() {
        type SetOption = fn(&mut S3);
        let setters: [SetOption; 6] = [
            |s3| s3.set_storage_class("STANDARD".to_owned()),
            |s3| s3.set_sse("AES256".to_owned()),
            |s3| s3.set_acl("private".to_owned()),
            |s3| s3.set_sse_kms_key_id("key".to_owned()),
            |s3| s3.set_object_lock_enabled(true),
            |s3| s3.set_profile("ignored-profile".to_owned()),
        ];
        for set_option in setters {
            let mut request = request_for_task(&task_spec(ApiVersion::V1));
            set_option(request.mut_runtime_access().mut_storage_backend().mut_s3());
            assert_error_kind(&request, PrepareRequestErrorKind::InvalidArgument);
        }
    }

    #[test]
    fn test_rejects_each_s3_locator_drift() {
        type Drift = fn(&mut S3);
        let drifts: [Drift; 6] = [
            |s3| s3.set_endpoint("https://other.example.test".to_owned()),
            |s3| s3.set_region("other-1".to_owned()),
            |s3| s3.set_bucket("other-bucket".to_owned()),
            |s3| s3.set_prefix("other-prefix".to_owned()),
            |s3| s3.set_force_path_style(false),
            |s3| s3.set_provider("other-provider".to_owned()),
        ];
        for drift in drifts {
            let mut request = request_for_task(&task_spec(ApiVersion::V1));
            drift(request.mut_runtime_access().mut_storage_backend().mut_s3());
            assert_error_kind(&request, PrepareRequestErrorKind::SourceBackendMismatch);
        }
    }

    #[test]
    fn test_rejects_credentialed_endpoint() {
        for endpoint in [
            "https://user:password@s3.example.test",
            "https://s3.example.test?signature=secret",
            "https://s3.example.test#credential",
            "ftp://s3.example.test",
            "file:///tmp/s3",
            "not a url",
        ] {
            let mut task = task_spec(ApiVersion::V1);
            task.mut_source_backend_binding()
                .mut_s3()
                .set_endpoint(endpoint.to_owned());
            let mut request = request_for_task(&task);
            request
                .mut_runtime_access()
                .mut_storage_backend()
                .mut_s3()
                .set_endpoint(endpoint.to_owned());
            assert_error_kind(&request, PrepareRequestErrorKind::InvalidArgument);
        }
    }

    #[test]
    fn test_non_aws_s3_provider_requires_endpoint() {
        for provider in ["", "aws"] {
            let mut task = task_spec(ApiVersion::V1);
            let binding = task.mut_source_backend_binding().mut_s3();
            binding.set_provider(provider.to_owned());
            binding.clear_endpoint();
            let mut request = request_for_task(&task);
            let runtime = request.mut_runtime_access().mut_storage_backend().mut_s3();
            runtime.set_provider(provider.to_owned());
            runtime.clear_endpoint();
            decode_request(&request).unwrap();
        }

        let mut task = task_spec(ApiVersion::V1);
        let binding = task.mut_source_backend_binding().mut_s3();
        binding.set_provider("minio".to_owned());
        binding.clear_endpoint();
        let mut request = request_for_task(&task);
        let runtime = request.mut_runtime_access().mut_storage_backend().mut_s3();
        runtime.set_provider("minio".to_owned());
        runtime.clear_endpoint();
        assert_error_kind(&request, PrepareRequestErrorKind::InvalidArgument);
    }

    #[test]
    fn test_invalid_s3_binding_precedes_runtime_mismatch() {
        let mut task = task_spec(ApiVersion::V1);
        let binding = task.mut_source_backend_binding().mut_s3();
        binding.set_provider("minio".to_owned());
        binding.clear_endpoint();
        let mut request = request_for_task(&task);
        request
            .mut_runtime_access()
            .mut_storage_backend()
            .set_noop(Noop::new());
        assert_error_kind(&request, PrepareRequestErrorKind::InvalidArgument);
    }

    #[test]
    fn test_local_source_requires_explicit_capability_and_exact_path() {
        let mut local = Local::new();
        local.set_path("/tmp/classic-restore-source".to_owned());
        let mut backend = StorageBackend::new();
        backend.set_local(local);
        let mut task = task_spec(ApiVersion::V1);
        task.set_source_backend_binding(backend.clone());
        let mut request = request_for_task(&task);
        request.mut_runtime_access().set_storage_backend(backend);
        let bytes = request.write_to_bytes().unwrap();

        assert_eq!(
            decode_prepare_task_request(&bytes, SourceBackendCapability::production())
                .unwrap_err()
                .kind(),
            PrepareRequestErrorKind::Unsupported
        );
        decode_prepare_task_request(&bytes, SourceBackendCapability::with_test_local()).unwrap();

        request
            .mut_runtime_access()
            .mut_storage_backend()
            .mut_local()
            .set_path("/tmp/other-source".to_owned());
        assert_eq!(
            decode_prepare_task_request(
                &request.write_to_bytes().unwrap(),
                SourceBackendCapability::with_test_local(),
            )
            .unwrap_err()
            .kind(),
            PrepareRequestErrorKind::SourceBackendMismatch
        );
    }

    #[test]
    fn test_rejects_unsupported_source_backends() {
        let backends = [
            {
                let mut backend = StorageBackend::new();
                backend.set_noop(Noop::new());
                backend
            },
            {
                let mut backend = StorageBackend::new();
                backend.set_gcs(Gcs::new());
                backend
            },
            {
                let mut backend = StorageBackend::new();
                backend.set_cloud_dynamic(CloudDynamic::new());
                backend
            },
            {
                let mut backend = StorageBackend::new();
                backend.set_hdfs(Hdfs::new());
                backend
            },
            {
                let mut backend = StorageBackend::new();
                backend.set_azure_blob_storage(AzureBlobStorage::new());
                backend
            },
        ];
        for backend in backends {
            let mut task = task_spec(ApiVersion::V1);
            task.set_source_backend_binding(backend.clone());
            let mut request = request_for_task(&task);
            request.mut_runtime_access().set_storage_backend(backend);
            assert_error_kind(&request, PrepareRequestErrorKind::Unsupported);
        }
    }

    #[test]
    fn test_validates_cipher_before_building_plan() {
        for (method, key_length) in [
            (EncryptionMethod::Aes128Ctr, 16),
            (EncryptionMethod::Aes192Ctr, 24),
            (EncryptionMethod::Aes256Ctr, 32),
            (EncryptionMethod::Sm4Ctr, 16),
        ] {
            let request = encrypted_request(method, key_length);
            let decoded = decode_request(&request).unwrap();
            assert_eq!(
                decoded
                    .download_plan()
                    .source
                    .cipher
                    .as_ref()
                    .unwrap()
                    .get_cipher_key()
                    .len(),
                key_length
            );
            assert_eq!(
                decoded.download_plan().ssts[0]
                    .importer_meta
                    .get_cipher_iv()
                    .len(),
                16
            );
        }

        let invalid = encrypted_request(EncryptionMethod::Aes256Ctr, 16);
        assert_error_kind(&invalid, PrepareRequestErrorKind::InvalidArgument);
        let invalid = encrypted_request(EncryptionMethod::Unknown, 0);
        assert_error_kind(&invalid, PrepareRequestErrorKind::InvalidArgument);

        let mut invalid_iv = encrypted_request(EncryptionMethod::Aes256Ctr, 32);
        let mut task = protobuf::parse_from_bytes::<wire::ClassicRestoreTaskSpecV1>(
            invalid_iv.get_task_spec(),
        )
        .unwrap();
        task.mut_source_ssts()[0].set_cipher_iv(vec![0; 12]);
        invalid_iv.set_task_spec(task.write_to_bytes().unwrap());
        assert_error_kind(&invalid_iv, PrepareRequestErrorKind::InvalidArgument);

        let mut plaintext = request_for_task(&task_spec(ApiVersion::V1));
        let mut cipher = CipherInfo::new();
        cipher.set_cipher_type(EncryptionMethod::Plaintext);
        plaintext.mut_runtime_access().set_cipher_info(cipher);
        let decoded = decode_request(&plaintext).unwrap();
        assert!(decoded.download_plan().source.cipher.is_none());

        let mut invalid_plaintext = plaintext;
        let mut task = protobuf::parse_from_bytes::<wire::ClassicRestoreTaskSpecV1>(
            invalid_plaintext.get_task_spec(),
        )
        .unwrap();
        task.mut_source_ssts()[0].set_cipher_iv(vec![0; 16]);
        invalid_plaintext.set_task_spec(task.write_to_bytes().unwrap());
        assert_error_kind(&invalid_plaintext, PrepareRequestErrorKind::InvalidArgument);
    }

    #[test]
    fn test_rejects_incomplete_runtime_s3_credentials() {
        type Mutate = fn(&mut S3);
        let mutations: [Mutate; 4] = [
            |s3| s3.clear_secret_access_key(),
            |s3| s3.clear_access_key(),
            |s3| {
                s3.clear_access_key();
                s3.clear_secret_access_key();
            },
            |s3| s3.clear_role_arn(),
        ];
        for (index, mutate) in mutations.iter().copied().enumerate() {
            let mut request = request_for_task(&task_spec(ApiVersion::V1));
            let s3 = request.mut_runtime_access().mut_storage_backend().mut_s3();
            mutate(s3);
            if index == 2 {
                // A session token without its access-key pair is invalid.
                assert!(!s3.get_session_token().is_empty());
            }
            if index == 3 {
                // An external ID without a role ARN is invalid.
                assert!(!s3.get_external_id().is_empty());
            }
            assert_error_kind(&request, PrepareRequestErrorKind::InvalidArgument);
        }
    }

    #[test]
    fn test_raw_scanner_rejects_unknown_fields_at_every_supported_level() {
        let mut request = request_for_task(&task_spec(ApiVersion::V1));
        request.mut_unknown_fields().add_varint(99, 1);
        assert_error_kind(&request, PrepareRequestErrorKind::InvalidArgument);

        let mut request = request_for_task(&task_spec(ApiVersion::V1));
        request
            .mut_runtime_access()
            .mut_unknown_fields()
            .add_varint(99, 1);
        assert_error_kind(&request, PrepareRequestErrorKind::InvalidArgument);

        let mut request = request_for_task(&task_spec(ApiVersion::V1));
        request
            .mut_runtime_access()
            .mut_storage_backend()
            .mut_unknown_fields()
            .add_varint(99, 1);
        assert_error_kind(&request, PrepareRequestErrorKind::InvalidArgument);

        let mut request = request_for_task(&task_spec(ApiVersion::V1));
        request
            .mut_runtime_access()
            .mut_storage_backend()
            .mut_s3()
            .mut_unknown_fields()
            .add_varint(99, 1);
        assert_error_kind(&request, PrepareRequestErrorKind::InvalidArgument);

        let mut task = task_spec(ApiVersion::V1);
        task.mut_unknown_fields().add_varint(99, 1);
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );
        let mut task = task_spec(ApiVersion::V1);
        task.mut_region_epoch()
            .mut_unknown_fields()
            .add_varint(99, 1);
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );
        let mut task = task_spec(ApiVersion::V1);
        task.mut_source_backend_binding()
            .mut_unknown_fields()
            .add_varint(99, 1);
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );
        let mut task = task_spec(ApiVersion::V1);
        task.mut_source_backend_binding()
            .mut_s3()
            .mut_unknown_fields()
            .add_varint(99, 1);
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );
        let mut task = task_spec(ApiVersion::V1);
        task.mut_source_ssts()[0]
            .mut_unknown_fields()
            .add_varint(99, 1);
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );
        let mut task = task_spec(ApiVersion::V1);
        task.mut_source_ssts()[0]
            .mut_range()
            .mut_unknown_fields()
            .add_varint(99, 1);
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );
        let mut task = task_spec(ApiVersion::V1);
        task.mut_source_ssts()[0]
            .mut_rewrite_rule()
            .mut_unknown_fields()
            .add_varint(99, 1);
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );
    }

    #[test]
    fn test_raw_scanner_rejects_unknown_cipher_enum_and_fields() {
        let mut request = request_for_task(&task_spec(ApiVersion::V1));
        let mut cipher = CipherInfo::new();
        cipher.mut_unknown_fields().add_varint(1, 99);
        request.mut_runtime_access().set_cipher_info(cipher);
        assert_error_kind(&request, PrepareRequestErrorKind::InvalidArgument);

        let mut request = request_for_task(&task_spec(ApiVersion::V1));
        let mut cipher = CipherInfo::new();
        cipher.set_cipher_type(EncryptionMethod::Plaintext);
        cipher.mut_unknown_fields().add_varint(99, 1);
        request.mut_runtime_access().set_cipher_info(cipher);
        assert_error_kind(&request, PrepareRequestErrorKind::InvalidArgument);
    }

    #[test]
    fn test_raw_scanner_enforces_wire_and_payload_size_limits() {
        let mut group = request_for_task(&task_spec(ApiVersion::V1))
            .write_to_bytes()
            .unwrap();
        append_varint(&mut group, (99 << 3) | 3);
        append_varint(&mut group, (99 << 3) | 4);
        assert_eq!(
            decode_prepare_task_request(&group, SourceBackendCapability::production())
                .unwrap_err()
                .kind(),
            PrepareRequestErrorKind::InvalidArgument
        );

        let mut request = request_for_task(&task_spec(ApiVersion::V1));
        request.set_task_spec(vec![0; MAX_TASK_SPEC_BYTES + 1]);
        assert_error_kind(&request, PrepareRequestErrorKind::InvalidArgument);

        let mut request = request_for_task(&task_spec(ApiVersion::V1));
        request
            .mut_runtime_access()
            .mut_unknown_fields()
            .add_length_delimited(99, vec![0; MAX_RUNTIME_ACCESS_BYTES]);
        assert_error_kind(&request, PrepareRequestErrorKind::InvalidArgument);

        let oversized_request = vec![0; MAX_PREPARE_REQUEST_BYTES + 1];
        assert_eq!(
            decode_prepare_task_request(&oversized_request, SourceBackendCapability::production(),)
                .unwrap_err()
                .kind(),
            PrepareRequestErrorKind::InvalidArgument
        );
    }

    #[test]
    fn test_raw_scanner_rejects_last_one_wins_backend_smuggling() {
        let clean_s3 = s3_backend(false).take_s3().write_to_bytes().unwrap();
        let mut credentialed_binding = s3_backend(false);
        credentialed_binding
            .mut_s3()
            .set_access_key("hidden-before-last-one-wins".to_owned());
        credentialed_binding
            .mut_unknown_fields()
            .add_length_delimited(3, clean_s3);
        let mut task = task_spec(ApiVersion::V1);
        task.set_source_backend_binding(credentialed_binding);
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );

        let mut task = task_spec(ApiVersion::V1);
        let binding = task.mut_source_backend_binding().mut_s3();
        binding.set_endpoint("https://user:password@s3.example.test".to_owned());
        binding
            .mut_unknown_fields()
            .add_length_delimited(1, b"https://s3.example.test".to_vec());
        // The generated parser would retain only the second, clean endpoint.
        // The raw scanner must reject the duplicate before that overwrite.
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );
    }

    #[test]
    fn test_raw_scanner_enforces_source_count_and_field_budget() {
        let mut task = task_spec(ApiVersion::V1);
        let source = task.get_source_ssts()[0].clone();
        task.clear_source_ssts();
        for index in 0..=MAX_SOURCE_SSTS {
            let mut item = source.clone();
            item.set_name(format!("data/{index}.sst"));
            task.mut_source_ssts().push(item);
        }
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );

        let mut task_bytes = task_spec(ApiVersion::V1).write_to_bytes().unwrap();
        for _ in 0..=MAX_TASK_SPEC_WIRE_FIELDS {
            append_varint_field(&mut task_bytes, 3, CLUSTER_ID);
        }
        let mut request = request_for_task(&task_spec(ApiVersion::V1));
        request.set_task_spec(task_bytes);
        assert_error_kind(&request, PrepareRequestErrorKind::InvalidArgument);
    }

    #[test]
    fn test_raw_scanner_rejects_oversized_source_message() {
        let mut task = task_spec(ApiVersion::V1);
        let source = &mut task.mut_source_ssts()[0];
        for _ in 0..=MAX_SOURCE_SST_WIRE_BYTES / MAX_OBJECT_NAME_BYTES {
            source
                .mut_unknown_fields()
                .add_length_delimited(1, vec![b'x'; MAX_OBJECT_NAME_BYTES]);
        }
        assert!(source.write_to_bytes().unwrap().len() > MAX_SOURCE_SST_WIRE_BYTES);
        assert_error_kind(
            &request_for_task(&task),
            PrepareRequestErrorKind::InvalidArgument,
        );
    }

    #[test]
    fn test_redacted_debug_and_error_do_not_expose_secrets_or_object_names() {
        let request = request_for_task(&task_spec(ApiVersion::V1));
        let decoded = decode_request(&request).unwrap();
        let debug = format!("{decoded:?}");
        assert!(!debug.contains("temporary-secret"));
        assert!(!debug.contains("data/write.sst"));

        let mut invalid = request;
        invalid
            .mut_runtime_access()
            .mut_storage_backend()
            .mut_s3()
            .set_bucket("wrong-bucket-containing-secret".to_owned());
        let error = decode_request(&invalid).unwrap_err();
        assert!(!format!("{error:?}").contains("wrong-bucket-containing-secret"));
        assert!(!error.to_string().contains("wrong-bucket-containing-secret"));
    }
}
