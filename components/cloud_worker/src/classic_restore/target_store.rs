// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    convert::{TryFrom, TryInto},
    fmt,
    sync::Arc,
};

use async_trait::async_trait;
use bytes::Bytes;
use engine_traits::GetObjectOptions;
use kvengine::{
    IdAllocator, LegacyIngestFileBuildOptions,
    dfs::{self, Dfs, FileType, Options},
    table::ChecksumType,
};
use thiserror::Error;

use super::prepared_result::{
    MAX_PREPARED_RESULT_BYTES, CanonicalPreparedResultV1, PrepareExecutionIdentity,
    PreparedResultRelativePath, PreparedSstV1, decode_prepared_result,
    prepared_result_relative_path,
};

const TARGET_NAMESPACE_FINGERPRINT_DOMAIN: &[u8] =
    b"tikv/classic-restore/target-dfs-namespace/v1\0";
const CONTROL_OBJECT_FILE_NAME: &str = "classic-restore-prepared-result-v1";
const MAX_NAMESPACE_COMPONENT_BYTES: usize = 4 * 1024;

/// File-ID and control-object layout implemented by Stage 5 V1.
pub const TARGET_NAMESPACE_LAYOUT_REVISION_V1: u64 = 1;

/// Stable error categories for the transport-independent prepare pipeline.
///
/// The error messages intentionally identify only the failed boundary. They do
/// not include credentials, object keys, or SST contents. Stage 6 owns the
/// mapping from these categories to transport status and retry policy. Raw
/// dependency errors are discarded at construction, so generic error-chain
/// reporters cannot recover sensitive endpoint or object-key details.
#[derive(Error)]
pub enum PrepareExecutionError {
    /// The caller supplied a structurally invalid contract or descriptor.
    #[error("invalid classic restore prepare input: {reason}")]
    InvalidInput { reason: &'static str },
    /// The target selected by the task does not match the injected runtime.
    #[error("classic restore target does not match runtime: {target}")]
    TargetMismatch { target: &'static str },
    /// The requested profile needs a capability not implemented by V1.
    #[error("classic restore prepare feature is unsupported: {feature}")]
    Unsupported { feature: &'static str },
    /// An object already exists at an identity that must be byte stable.
    #[error("classic restore output conflicts with an existing {object}")]
    Conflict { object: &'static str },
    /// A visible object violates its declared or required representation.
    #[error("classic restore output is corrupt: {object} {reason}")]
    Corruption {
        object: &'static str,
        reason: &'static str,
    },
    /// Cooperative cancellation was observed before manifest commit.
    #[error("classic restore prepare execution was cancelled")]
    Cancelled,
    /// A target PD/DFS dependency failed or returned an unconfirmable result.
    #[error("classic restore dependency failed during {operation}")]
    Dependency { operation: &'static str },
    /// Source conversion, CSE building, or local output hashing failed.
    #[error("classic restore source or build failed during {operation}")]
    SourceOrBuild { operation: &'static str },
}

impl fmt::Debug for PrepareExecutionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = formatter.debug_struct("PrepareExecutionError");
        match self {
            Self::InvalidInput { reason } => debug
                .field("category", &"InvalidInput")
                .field("reason", reason),
            Self::TargetMismatch { target } => debug
                .field("category", &"TargetMismatch")
                .field("target", target),
            Self::Unsupported { feature } => debug
                .field("category", &"Unsupported")
                .field("feature", feature),
            Self::Conflict { object } => debug
                .field("category", &"Conflict")
                .field("object", object),
            Self::Corruption { object, reason } => debug
                .field("category", &"Corruption")
                .field("object", object)
                .field("reason", reason),
            Self::Cancelled => debug.field("category", &"Cancelled"),
            Self::Dependency { operation } => debug
                .field("category", &"Dependency")
                .field("operation", operation),
            Self::SourceOrBuild { operation } => debug
                .field("category", &"SourceOrBuild")
                .field("operation", operation),
        };
        debug.finish()
    }
}

impl PrepareExecutionError {
    fn invalid(reason: &'static str) -> Self {
        Self::InvalidInput { reason }
    }

    pub(super) fn dependency<T>(operation: &'static str, _source: T) -> Self {
        Self::Dependency { operation }
    }

    pub(super) fn source_or_build<T>(operation: &'static str, _source: T) -> Self {
        Self::SourceOrBuild { operation }
    }
}

#[derive(Debug, Error)]
#[error("target file ID allocator returned an invalid response")]
struct InvalidFileIdAllocation;

#[derive(Debug, Error)]
#[error("target PUT result could not be confirmed")]
struct UnconfirmedPut;

/// Backend families supported by the Stage 5 target namespace contract.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TargetBackend {
    /// An S3 or S3-compatible target namespace.
    S3,
    /// An Azure Blob Storage target namespace.
    Azure,
}

impl TargetBackend {
    fn canonical_name(self) -> &'static str {
        match self {
            Self::S3 => "s3",
            Self::Azure => "azure",
        }
    }
}

impl TryFrom<&str> for TargetBackend {
    type Error = PrepareExecutionError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        match value {
            "s3" => Ok(Self::S3),
            "azure" => Ok(Self::Azure),
            _ => Err(PrepareExecutionError::Unsupported {
                feature: "target DFS backend",
            }),
        }
    }
}

/// Secret-free identity of one target DFS namespace and file layout.
///
/// `endpoint_identity` is an opaque, already-normalized value supplied by the
/// Stage 6 configuration factory. This layer neither derives it from secrets
/// nor rewrites it. The descriptor is deliberately not printable because an
/// endpoint can still be operationally sensitive even when it contains no
/// credential.
#[derive(Clone, PartialEq, Eq)]
pub struct TargetNamespaceDescriptor {
    backend: TargetBackend,
    endpoint_identity: String,
    storage_name: String,
    effective_prefix: String,
    layout_revision: u64,
    fingerprint: [u8; 32],
}

impl fmt::Debug for TargetNamespaceDescriptor {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TargetNamespaceDescriptor")
            .field("backend", &self.backend)
            .field("endpoint_identity", &"<redacted>")
            .field("storage_name", &"<redacted>")
            .field("effective_prefix", &"<redacted>")
            .field("layout_revision", &self.layout_revision)
            .field("fingerprint", &hex::encode(self.fingerprint))
            .finish()
    }
}

impl TargetNamespaceDescriptor {
    /// Creates a descriptor from normalized, secret-free runtime identity.
    ///
    /// An empty configured prefix has the same effective value (`default`) as
    /// the existing S3 and Azure constructors. Non-empty prefixes are accepted
    /// verbatim and must not have a leading or trailing slash.
    pub fn new(
        backend: TargetBackend,
        endpoint_identity: String,
        storage_name: String,
        configured_prefix: String,
        layout_revision: u64,
    ) -> Result<Self, PrepareExecutionError> {
        validate_namespace_component(&endpoint_identity, "target endpoint identity is invalid")?;
        validate_namespace_component(&storage_name, "target storage name is invalid")?;
        if layout_revision != TARGET_NAMESPACE_LAYOUT_REVISION_V1 {
            return Err(PrepareExecutionError::Unsupported {
                feature: "target DFS namespace layout revision",
            });
        }

        let effective_prefix = if configured_prefix.is_empty() {
            "default".to_owned()
        } else {
            if configured_prefix.starts_with('/') || configured_prefix.ends_with('/') {
                return Err(PrepareExecutionError::invalid(
                    "target DFS prefix must not have a leading or trailing slash",
                ));
            }
            validate_namespace_component(&configured_prefix, "target DFS prefix is invalid")?;
            configured_prefix
        };

        let fingerprint = namespace_fingerprint(
            backend,
            &endpoint_identity,
            &storage_name,
            &effective_prefix,
            layout_revision,
        )?;
        Ok(Self {
            backend,
            endpoint_identity,
            storage_name,
            effective_prefix,
            layout_revision,
            fingerprint,
        })
    }

    /// Returns the exact allowlisted backend family.
    pub fn backend(&self) -> TargetBackend {
        self.backend
    }

    /// Returns the exact prefix used by both file-ID and control-object I/O.
    pub fn effective_prefix(&self) -> &str {
        &self.effective_prefix
    }

    /// Returns the version of the file-ID-to-object-key layout.
    pub fn layout_revision(&self) -> u64 {
        self.layout_revision
    }

    /// Returns the canonical secret-free namespace digest.
    pub fn fingerprint(&self) -> [u8; 32] {
        self.fingerprint
    }
}

fn validate_namespace_component(
    value: &str,
    reason: &'static str,
) -> Result<(), PrepareExecutionError> {
    if value.is_empty() || value.len() > MAX_NAMESPACE_COMPONENT_BYTES {
        return Err(PrepareExecutionError::invalid(reason));
    }
    Ok(())
}

fn namespace_fingerprint(
    backend: TargetBackend,
    endpoint_identity: &str,
    storage_name: &str,
    effective_prefix: &str,
    layout_revision: u64,
) -> Result<[u8; 32], PrepareExecutionError> {
    let mut input = Vec::with_capacity(
        TARGET_NAMESPACE_FINGERPRINT_DOMAIN.len()
            + endpoint_identity.len()
            + storage_name.len()
            + effective_prefix.len()
            + 32,
    );
    input.extend_from_slice(TARGET_NAMESPACE_FINGERPRINT_DOMAIN);
    append_length_prefixed(&mut input, backend.canonical_name().as_bytes())?;
    append_length_prefixed(&mut input, endpoint_identity.as_bytes())?;
    append_length_prefixed(&mut input, storage_name.as_bytes())?;
    append_length_prefixed(&mut input, effective_prefix.as_bytes())?;
    input.extend_from_slice(&layout_revision.to_be_bytes());

    let hash = file_system::sha256(&input).map_err(|error| {
        PrepareExecutionError::source_or_build("compute target namespace fingerprint", error)
    })?;
    hash.try_into().map_err(|_| {
        PrepareExecutionError::invalid("target namespace fingerprint has an invalid length")
    })
}

fn append_length_prefixed(
    output: &mut Vec<u8>,
    value: &[u8],
) -> Result<(), PrepareExecutionError> {
    let len = u32::try_from(value.len())
        .map_err(|_| PrepareExecutionError::invalid("namespace component is too large"))?;
    output.extend_from_slice(&len.to_be_bytes());
    output.extend_from_slice(value);
    Ok(())
}

/// Region metadata used only to route an existing DFS file-ID write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DfsWriteHint {
    region_id: u64,
    region_version: u64,
}

impl DfsWriteHint {
    /// Creates the routing hint required by the existing DFS file-ID API.
    pub fn new(region_id: u64, region_version: u64) -> Result<Self, PrepareExecutionError> {
        if region_id == 0 || region_version == 0 {
            return Err(PrepareExecutionError::invalid(
                "target DFS write hint must use a nonzero Region ID and version",
            ));
        }
        Ok(Self {
            region_id,
            region_version,
        })
    }

    /// Returns the target Region ID.
    pub fn region_id(self) -> u64 {
        self.region_id
    }

    /// Returns the target Region epoch version.
    pub fn region_version(self) -> u64 {
        self.region_version
    }
}

/// Versioned compatibility boundary for the regular CSE table builder.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BuilderCompatibility {
    /// Initial classic-restore offload builder contract.
    V1,
}

/// Physical regular-table format understood by the future TiKV commit path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CseTableFormat {
    /// Current regular CSE SST format without an L0 footer.
    RegularV1,
}

/// Value representation written into one regular CSE table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CseValueFormat {
    /// Current CSE transactional value representation.
    TxnV1,
}

/// Deterministic logical output-segmentation algorithm.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SegmentationAlgorithm {
    /// Split after the first complete entry that exceeds the target size.
    TargetSizeV1,
}

/// Compression algorithm and producer input used for regular tables.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompressionProfile {
    /// Zstd compression. The underlying builder validates the requested level;
    /// a library-level rejection remains a `SourceOrBuild` failure.
    Zstd {
        /// Zstd compression level passed unchanged to the existing builder.
        level: i32,
    },
}

/// Per-block checksum embedded in the CSE SST.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InternalChecksum {
    /// Do not embed a block checksum.
    None,
    /// Embed CRC32C checksums.
    Crc32c,
    /// Embed CRC32 checksums.
    Crc32,
}

impl From<InternalChecksum> for ChecksumType {
    fn from(value: InternalChecksum) -> Self {
        match value {
            InternalChecksum::None => Self::None,
            InternalChecksum::Crc32c => Self::Crc32c,
            InternalChecksum::Crc32 => Self::Crc32,
        }
    }
}

/// Stable format and logical-segmentation inputs for regular CSE SSTs.
///
/// The current CSE builder may use randomized auxiliary structures, so this
/// profile does not promise byte-identical files across prepare executions.
/// Each execution binds its actual physical bytes with SHA-256.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegularTableBuildProfile {
    builder_compatibility: BuilderCompatibility,
    table_format: CseTableFormat,
    value_format: CseValueFormat,
    block_size: u64,
    segmentation_algorithm: SegmentationAlgorithm,
    target_sst_size: u64,
    compression: CompressionProfile,
    internal_checksum: InternalChecksum,
}

impl RegularTableBuildProfile {
    /// Creates a fully explicit V1 regular-table build profile.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        builder_compatibility: BuilderCompatibility,
        table_format: CseTableFormat,
        value_format: CseValueFormat,
        block_size: u64,
        segmentation_algorithm: SegmentationAlgorithm,
        target_sst_size: u64,
        compression: CompressionProfile,
        internal_checksum: InternalChecksum,
    ) -> Result<Self, PrepareExecutionError> {
        let profile = Self {
            builder_compatibility,
            table_format,
            value_format,
            block_size,
            segmentation_algorithm,
            target_sst_size,
            compression,
            internal_checksum,
        };
        profile.validate()?;
        Ok(profile)
    }

    fn validate(&self) -> Result<(), PrepareExecutionError> {
        if self.builder_compatibility != BuilderCompatibility::V1
            || self.table_format != CseTableFormat::RegularV1
            || self.value_format != CseValueFormat::TxnV1
            || self.segmentation_algorithm != SegmentationAlgorithm::TargetSizeV1
        {
            return Err(PrepareExecutionError::Unsupported {
                feature: "regular CSE build profile",
            });
        }
        if self.block_size == 0 || self.target_sst_size == 0 {
            return Err(PrepareExecutionError::invalid(
                "CSE block size and target SST size must be nonzero",
            ));
        }
        usize::try_from(self.block_size).map_err(|_| {
            PrepareExecutionError::invalid("CSE block size does not fit this Worker")
        })?;
        usize::try_from(self.target_sst_size).map_err(|_| {
            PrepareExecutionError::invalid("target CSE SST size does not fit this Worker")
        })?;
        Ok(())
    }

    fn build_options(&self) -> Result<LegacyIngestFileBuildOptions, PrepareExecutionError> {
        self.validate()?;
        let block_size = usize::try_from(self.block_size)
            .map_err(|_| PrepareExecutionError::invalid("CSE block size is too large"))?;
        let target_sst_size = usize::try_from(self.target_sst_size)
            .map_err(|_| PrepareExecutionError::invalid("target CSE SST size is too large"))?;
        let CompressionProfile::Zstd { level } = self.compression;
        Ok(LegacyIngestFileBuildOptions::new(
            block_size,
            target_sst_size,
            level,
            self.internal_checksum.into(),
            None,
        ))
    }
}

/// Target-side encryption profile supported by the application contract.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TargetEncryptionProfile {
    /// Produce plaintext CSE SSTs, the only Stage 5 profile.
    Disabled,
    /// Reserved request shape rejected before any side effect in Stage 5.
    Enabled,
}

/// Stable target ownership and byte-build requirements selected by TaskSpec.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TargetBuildContract {
    expected_cluster_id: u64,
    expected_namespace_fingerprint: [u8; 32],
    expected_namespace_revision: u64,
    dfs_write_hint: DfsWriteHint,
    regular_table_build_profile: RegularTableBuildProfile,
    target_encryption_profile: TargetEncryptionProfile,
}

impl TargetBuildContract {
    /// Creates the stable target contract derived from a validated TaskSpec.
    pub fn new(
        expected_cluster_id: u64,
        expected_namespace_fingerprint: [u8; 32],
        expected_namespace_revision: u64,
        dfs_write_hint: DfsWriteHint,
        regular_table_build_profile: RegularTableBuildProfile,
        target_encryption_profile: TargetEncryptionProfile,
    ) -> Result<Self, PrepareExecutionError> {
        if expected_cluster_id == 0 {
            return Err(PrepareExecutionError::invalid(
                "target cluster ID must be nonzero",
            ));
        }
        if expected_namespace_revision != TARGET_NAMESPACE_LAYOUT_REVISION_V1 {
            return Err(PrepareExecutionError::Unsupported {
                feature: "target DFS namespace layout revision",
            });
        }
        regular_table_build_profile.validate()?;
        Ok(Self {
            expected_cluster_id,
            expected_namespace_fingerprint,
            expected_namespace_revision,
            dfs_write_hint,
            regular_table_build_profile,
            target_encryption_profile,
        })
    }
}

/// Explicit backend properties required by the Stage 5 publisher.
///
/// This is a capability token, not a property inferred from `dyn Dfs`. The
/// trusted Stage 6 configuration factory may grant it only after binding a
/// supported S3/Azure client to its normalized namespace. It must withhold the
/// token from builtin, in-memory, and otherwise unverified DFS clients.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TargetStoreCapabilities {
    sst_file_id_io: bool,
    control_object_io: bool,
    bounded_control_object_read: bool,
    atomic_whole_object_visibility: bool,
    strong_read_after_write: bool,
}

impl TargetStoreCapabilities {
    /// Records capabilities proven by the Stage 6 target configuration factory.
    pub(super) fn new(
        sst_file_id_io: bool,
        control_object_io: bool,
        bounded_control_object_read: bool,
        atomic_whole_object_visibility: bool,
        strong_read_after_write: bool,
    ) -> Self {
        Self {
            sst_file_id_io,
            control_object_io,
            bounded_control_object_read,
            atomic_whole_object_visibility,
            strong_read_after_write,
        }
    }

    /// Returns the complete capability set required by Stage 5 V1.
    pub(super) fn stage5_v1() -> Self {
        Self::new(true, true, true, true, true)
    }

    fn supports_stage5_v1(self) -> bool {
        self.sst_file_id_io
            && self.control_object_io
            && self.bounded_control_object_read
            && self.atomic_whole_object_visibility
            && self.strong_read_after_write
    }
}

/// A typed target object key. Its `Debug` representation never reveals the key.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct FullObjectKey(String);

impl FullObjectKey {
    /// Returns the complete key for a narrow object-store adapter.
    ///
    /// Callers must not include this value in logs or transport errors.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for FullObjectKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("FullObjectKey(<redacted>)")
    }
}

/// Errors emitted by the narrow target object-store boundary.
#[derive(Error)]
pub enum TargetStoreError {
    /// The exact requested object does not exist.
    #[error("target object was not found")]
    NotFound,
    /// The backend failed without proving whether a preceding write committed.
    #[error("target object-store dependency failed")]
    Dependency,
}

impl fmt::Debug for TargetStoreError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound => formatter.write_str("TargetStoreError::NotFound"),
            Self::Dependency => formatter.write_str("TargetStoreError::Dependency"),
        }
    }
}

impl TargetStoreError {
    fn dependency<T>(_source: T) -> Self {
        Self::Dependency
    }
}

/// Minimal target DFS operations used by classic restore prepare publication.
#[async_trait]
pub trait TargetOutputStore: Send + Sync {
    /// Writes one SST through the canonical file-ID layout.
    async fn put_sst(
        &self,
        file_id: u64,
        data: Bytes,
        hint: DfsWriteHint,
    ) -> Result<(), TargetStoreError>;

    /// Reads at most `max_bytes` from one SST through the canonical file-ID
    /// layout.
    ///
    /// Implementations must enforce the bound while receiving the object, not
    /// only truncate a fully allocated response afterwards.
    async fn read_sst(
        &self,
        file_id: u64,
        max_bytes: u64,
        hint: DfsWriteHint,
    ) -> Result<Bytes, TargetStoreError>;

    /// Reads the exact physical size of one canonical SST object.
    async fn size_sst(
        &self,
        file_id: u64,
        hint: DfsWriteHint,
    ) -> Result<u64, TargetStoreError>;

    /// Writes one complete typed control object.
    async fn put_control(
        &self,
        key: &FullObjectKey,
        data: Bytes,
    ) -> Result<(), TargetStoreError>;

    /// Reads at most `max_bytes` from the start of one typed control object.
    ///
    /// Implementations must enforce the bound while receiving the object, not
    /// only truncate a fully allocated response afterwards.
    async fn read_control(
        &self,
        key: &FullObjectKey,
        max_bytes: u64,
    ) -> Result<Bytes, TargetStoreError>;

    /// Reads the exact size of one typed control object.
    async fn size_control(&self, key: &FullObjectKey) -> Result<u64, TargetStoreError>;
}

/// Production adapter from the existing DFS file-ID and object APIs.
struct DfsTargetOutputStore {
    dfs: Arc<dyn Dfs>,
}

impl DfsTargetOutputStore {
    fn new(dfs: Arc<dyn Dfs>) -> Self {
        Self { dfs }
    }

    fn sst_options(hint: DfsWriteHint) -> Options {
        Options::default()
            .with_type(FileType::Sst)
            .with_shard(hint.region_id(), hint.region_version())
    }
}

#[async_trait]
impl TargetOutputStore for DfsTargetOutputStore {
    async fn put_sst(
        &self,
        file_id: u64,
        data: Bytes,
        hint: DfsWriteHint,
    ) -> Result<(), TargetStoreError> {
        self.dfs
            .create(file_id, data, Self::sst_options(hint))
            .await
            .map_err(map_dfs_error)
    }

    async fn read_sst(
        &self,
        file_id: u64,
        max_bytes: u64,
        hint: DfsWriteHint,
    ) -> Result<Bytes, TargetStoreError> {
        if max_bytes == 0 {
            return Ok(Bytes::new());
        }
        self.dfs
            .read_file(
                file_id,
                Self::sst_options(hint)
                    .with_start_off(0)
                    .with_end_off(max_bytes),
            )
            .await
            .map_err(map_dfs_error)
    }

    async fn size_sst(
        &self,
        file_id: u64,
        hint: DfsWriteHint,
    ) -> Result<u64, TargetStoreError> {
        self.dfs
            .size(file_id, Self::sst_options(hint))
            .await
            .map_err(map_dfs_error)
    }

    async fn put_control(
        &self,
        key: &FullObjectKey,
        data: Bytes,
    ) -> Result<(), TargetStoreError> {
        self.dfs
            .put_object(
                key.as_str().to_owned(),
                data,
                CONTROL_OBJECT_FILE_NAME.to_owned(),
            )
            .await
            .map_err(map_dfs_error)
    }

    async fn read_control(
        &self,
        key: &FullObjectKey,
        max_bytes: u64,
    ) -> Result<Bytes, TargetStoreError> {
        self.dfs
            .get_object(
                key.as_str().to_owned(),
                CONTROL_OBJECT_FILE_NAME.to_owned(),
                GetObjectOptions {
                    start_off: Some(0),
                    end_off: Some(max_bytes),
                },
            )
            .await
            .map_err(map_dfs_error)
    }

    async fn size_control(&self, key: &FullObjectKey) -> Result<u64, TargetStoreError> {
        self.dfs
            .object_size(
                key.as_str().to_owned(),
                CONTROL_OBJECT_FILE_NAME.to_owned(),
            )
            .await
            .map_err(map_dfs_error)
    }
}

fn map_dfs_error(error: dfs::Error) -> TargetStoreError {
    match error {
        dfs::Error::NotExists(_) | dfs::Error::TxnChunkNotExists(_) | dfs::Error::NoSuchKey(_) => {
            TargetStoreError::NotFound
        }
        error => TargetStoreError::dependency(error),
    }
}

/// Narrow file-ID allocator used by the prepare execution pipeline.
#[async_trait]
pub trait TargetFileIdAllocator: Send + Sync {
    /// Allocates exactly one fresh, nonzero target-cluster file ID.
    async fn allocate_file_id(&self) -> Result<u64, PrepareExecutionError>;
}

/// Production adapter over the existing target-PD-backed `IdAllocator`.
pub struct KvengineTargetFileIdAllocator {
    allocator: Arc<dyn IdAllocator>,
}

impl KvengineTargetFileIdAllocator {
    /// Wraps the target PD-backed allocator used elsewhere in kvengine.
    pub fn new(allocator: Arc<dyn IdAllocator>) -> Self {
        Self { allocator }
    }
}

#[async_trait]
impl TargetFileIdAllocator for KvengineTargetFileIdAllocator {
    async fn allocate_file_id(&self) -> Result<u64, PrepareExecutionError> {
        let ids = self
            .allocator
            .alloc_id_async(1)
            .await
            .map_err(|error| PrepareExecutionError::dependency("allocate target file ID", error))?;
        if ids.len() != 1 || ids[0] == 0 {
            return Err(PrepareExecutionError::dependency(
                "allocate target file ID",
                InvalidFileIdAllocation,
            ));
        }
        Ok(ids[0])
    }
}

/// Runtime-resolved target DFS namespace and output implementation.
pub struct TargetDfsAccess {
    namespace: TargetNamespaceDescriptor,
    capabilities: TargetStoreCapabilities,
    output_store: Arc<dyn TargetOutputStore>,
}

impl TargetDfsAccess {
    /// Creates access from a namespace binding and capabilities already proven
    /// by the Stage 6 configuration factory.
    pub(super) fn new(
        namespace: TargetNamespaceDescriptor,
        capabilities: TargetStoreCapabilities,
        output_store: Arc<dyn TargetOutputStore>,
    ) -> Self {
        Self {
            namespace,
            capabilities,
            output_store,
        }
    }

    /// Wraps an existing DFS after checking the externally verified namespace
    /// binding against the client values visible through `Dfs`.
    ///
    /// Backend identity and consistency capabilities are supplied by the Stage
    /// 6 configuration factory. They are not inferred from the trait object.
    pub(super) fn from_dfs(
        namespace: TargetNamespaceDescriptor,
        capabilities: TargetStoreCapabilities,
        dfs: Arc<dyn Dfs>,
    ) -> Result<Self, PrepareExecutionError> {
        if dfs.get_prefix().as_str() != namespace.effective_prefix.as_str()
            || dfs.get_storage_name().as_str() != namespace.storage_name.as_str()
        {
            return Err(PrepareExecutionError::TargetMismatch {
                target: "target DFS namespace",
            });
        }
        Ok(Self::new(
            namespace,
            capabilities,
            Arc::new(DfsTargetOutputStore::new(dfs)),
        ))
    }

    fn prepared_result_key(
        &self,
        relative_path: &PreparedResultRelativePath,
    ) -> FullObjectKey {
        FullObjectKey(format!(
            "{}/{}",
            self.namespace.effective_prefix,
            relative_path.as_str()
        ))
    }
}

/// Process-local target handles resolved by the future Stage 6 service layer.
pub struct TargetRuntimeAccess {
    actual_cluster_id: u64,
    file_id_allocator: Arc<dyn TargetFileIdAllocator>,
    dfs: TargetDfsAccess,
}

impl TargetRuntimeAccess {
    /// Creates process-local handles for one resolved target cluster.
    pub(super) fn new(
        actual_cluster_id: u64,
        file_id_allocator: Arc<dyn TargetFileIdAllocator>,
        dfs: TargetDfsAccess,
    ) -> Result<Self, PrepareExecutionError> {
        if actual_cluster_id == 0 {
            return Err(PrepareExecutionError::invalid(
                "runtime target cluster ID must be nonzero",
            ));
        }
        Ok(Self {
            actual_cluster_id,
            file_id_allocator,
            dfs,
        })
    }
}

/// Capability-checked target access. Only `preflight_target` can construct it.
pub struct ValidatedTargetRuntime<'a> {
    file_id_allocator: &'a dyn TargetFileIdAllocator,
    dfs: &'a TargetDfsAccess,
    dfs_write_hint: DfsWriteHint,
    build_options: LegacyIngestFileBuildOptions,
}

impl fmt::Debug for ValidatedTargetRuntime<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ValidatedTargetRuntime")
            .field("dfs_write_hint", &self.dfs_write_hint)
            .finish_non_exhaustive()
    }
}

impl<'a> ValidatedTargetRuntime<'a> {
    /// Allocates one fresh target file ID after target preflight succeeded.
    pub async fn allocate_file_id(&self) -> Result<u64, PrepareExecutionError> {
        self.file_id_allocator.allocate_file_id().await
    }

    /// Returns the exact CSE builder inputs validated by preflight.
    pub fn build_options(&self) -> &LegacyIngestFileBuildOptions {
        &self.build_options
    }
}

/// Validates all stable target requirements before any allocator or DFS call.
pub fn preflight_target<'a>(
    contract: &TargetBuildContract,
    runtime: &'a TargetRuntimeAccess,
) -> Result<ValidatedTargetRuntime<'a>, PrepareExecutionError> {
    if contract.target_encryption_profile != TargetEncryptionProfile::Disabled {
        return Err(PrepareExecutionError::Unsupported {
            feature: "target CSE encryption",
        });
    }
    if contract.expected_cluster_id != runtime.actual_cluster_id {
        return Err(PrepareExecutionError::TargetMismatch {
            target: "target PD cluster ID",
        });
    }
    if contract.expected_namespace_fingerprint != runtime.dfs.namespace.fingerprint
        || contract.expected_namespace_revision != runtime.dfs.namespace.layout_revision
    {
        return Err(PrepareExecutionError::TargetMismatch {
            target: "target DFS namespace",
        });
    }
    if !runtime.dfs.capabilities.supports_stage5_v1() {
        return Err(PrepareExecutionError::Unsupported {
            feature: "target DFS publication capability",
        });
    }

    let build_options = contract.regular_table_build_profile.build_options()?;
    Ok(ValidatedTargetRuntime {
        file_id_allocator: runtime.file_id_allocator.as_ref(),
        dfs: &runtime.dfs,
        dfs_write_hint: contract.dfs_write_hint,
        build_options,
    })
}

/// Publishes one frozen regular CSE SST and returns its manifest descriptor.
///
/// A successful first PUT is followed only by an exact size check. A failed
/// PUT is ambiguous: the publisher reads at most the expected size plus one
/// byte and accepts the object only when size and SHA-256 match. NotFound
/// permits one retry with the same file ID and identical `Bytes`; no other
/// result is retried.
pub async fn publish_sst(
    runtime: &ValidatedTargetRuntime<'_>,
    file_id: u64,
    data: Bytes,
) -> Result<PreparedSstV1, PrepareExecutionError> {
    if file_id == 0 || data.is_empty() {
        return Err(PrepareExecutionError::invalid(
            "published SST must have a nonzero file ID and size",
        ));
    }
    let size = u64::try_from(data.len())
        .map_err(|_| PrepareExecutionError::invalid("published SST is too large"))?;
    let physical_sha256 = physical_sha256(&data)?;
    let prepared_sst = PreparedSstV1::new(file_id, size, physical_sha256).map_err(|_| {
        PrepareExecutionError::invalid("published SST descriptor is invalid")
    })?;

    if runtime
        .dfs
        .output_store
        .put_sst(file_id, data.clone(), runtime.dfs_write_hint)
        .await
        .is_ok()
    {
        verify_sst_size(runtime, &prepared_sst).await?;
        return Ok(prepared_sst);
    }

    match read_back_sst(runtime, &prepared_sst).await? {
        ReadBack::Matching => return Ok(prepared_sst),
        ReadBack::NotFound => {}
    }

    match runtime
        .dfs
        .output_store
        .put_sst(file_id, data, runtime.dfs_write_hint)
        .await
    {
        Ok(()) => verify_sst_size(runtime, &prepared_sst).await?,
        Err(_) => match read_back_sst(runtime, &prepared_sst).await? {
            ReadBack::Matching => {}
            ReadBack::NotFound => {
                return Err(PrepareExecutionError::dependency(
                    "confirm target SST PUT",
                    UnconfirmedPut,
                ));
            }
        },
    }
    Ok(prepared_sst)
}

enum ReadBack {
    Matching,
    NotFound,
}

async fn read_back_sst(
    runtime: &ValidatedTargetRuntime<'_>,
    expected: &PreparedSstV1,
) -> Result<ReadBack, PrepareExecutionError> {
    let max_read = expected
        .size()
        .checked_add(1)
        .ok_or_else(|| PrepareExecutionError::invalid("target SST read bound overflowed"))?;
    let bytes = match runtime
        .dfs
        .output_store
        .read_sst(expected.file_id(), max_read, runtime.dfs_write_hint)
        .await
    {
        Ok(bytes) => bytes,
        Err(TargetStoreError::NotFound) => return Ok(ReadBack::NotFound),
        Err(TargetStoreError::Dependency) => {
            return Err(PrepareExecutionError::Dependency {
                operation: "read back target SST",
            });
        }
    };

    let actual_size = u64::try_from(bytes.len())
        .map_err(|_| PrepareExecutionError::invalid("target SST is too large"))?;
    if actual_size != expected.size() {
        return Err(PrepareExecutionError::Conflict {
            object: "target SST",
        });
    }
    let actual_sha256 = physical_sha256(&bytes)?;
    if actual_sha256 != *expected.physical_sha256() {
        return Err(PrepareExecutionError::Conflict {
            object: "target SST",
        });
    }
    Ok(ReadBack::Matching)
}

/// Verifies that a published or manifest-referenced target SST has exact size.
pub async fn verify_sst_size(
    runtime: &ValidatedTargetRuntime<'_>,
    expected: &PreparedSstV1,
) -> Result<(), PrepareExecutionError> {
    match runtime
        .dfs
        .output_store
        .size_sst(expected.file_id(), runtime.dfs_write_hint)
        .await
    {
        Ok(actual) if actual == expected.size() => Ok(()),
        Ok(_) => Err(PrepareExecutionError::Corruption {
            object: "target SST",
            reason: "size does not match the prepared descriptor",
        }),
        Err(TargetStoreError::NotFound) => Err(PrepareExecutionError::Corruption {
            object: "target SST",
            reason: "object is missing",
        }),
        Err(TargetStoreError::Dependency) => Err(PrepareExecutionError::Dependency {
            operation: "read target SST size",
        }),
    }
}

fn physical_sha256(bytes: &[u8]) -> Result<[u8; 32], PrepareExecutionError> {
    let digest = file_system::sha256(bytes).map_err(|error| {
        PrepareExecutionError::source_or_build("compute physical SST SHA-256", error)
    })?;
    digest.try_into().map_err(|_| {
        PrepareExecutionError::invalid("physical SST SHA-256 has an invalid length")
    })
}

/// Reads the exact execution-scoped manifest object with a bounded allocation.
pub async fn read_prepared_result_bytes(
    runtime: &ValidatedTargetRuntime<'_>,
    identity: &PrepareExecutionIdentity,
) -> Result<Option<Bytes>, PrepareExecutionError> {
    let relative_path = prepared_result_relative_path(identity).map_err(|_| {
        PrepareExecutionError::invalid("prepared result path identity is invalid")
    })?;
    let key = runtime.dfs.prepared_result_key(&relative_path);
    read_control_object(runtime.dfs.output_store.as_ref(), &key).await
}

async fn read_control_object(
    store: &dyn TargetOutputStore,
    key: &FullObjectKey,
) -> Result<Option<Bytes>, PrepareExecutionError> {
    let announced_size = match store.size_control(key).await {
        Ok(size) => size,
        Err(TargetStoreError::NotFound) => return Ok(None),
        Err(TargetStoreError::Dependency) => {
            return Err(PrepareExecutionError::Dependency {
                operation: "read prepared result size",
            });
        }
    };
    if announced_size > MAX_PREPARED_RESULT_BYTES as u64 {
        return Err(PrepareExecutionError::Corruption {
            object: "prepared result",
            reason: "object exceeds the protocol size limit",
        });
    }
    if announced_size == 0 {
        return Err(PrepareExecutionError::Corruption {
            object: "prepared result",
            reason: "object is empty",
        });
    }
    let max_read = announced_size.checked_add(1).ok_or_else(|| {
        PrepareExecutionError::invalid("prepared result read bound overflowed")
    })?;

    let bytes = match store.read_control(key, max_read).await {
        Ok(bytes) => bytes,
        Err(TargetStoreError::NotFound) => {
            return Err(PrepareExecutionError::Corruption {
                object: "prepared result",
                reason: "object disappeared after its size was observed",
            });
        }
        Err(TargetStoreError::Dependency) => {
            return Err(PrepareExecutionError::Dependency {
                operation: "read prepared result",
            });
        }
    };
    if bytes.len() as u64 != announced_size {
        return Err(PrepareExecutionError::Corruption {
            object: "prepared result",
            reason: "object size changed while it was read",
        });
    }
    Ok(Some(bytes))
}

/// Publishes canonical PreparedResult bytes as the final control object.
///
/// Existing exact bytes are an idempotent success. Existing malformed or
/// different bytes are never overwritten. As with SST publication, an
/// ambiguous PUT is read back and permits at most one byte-identical retry.
pub async fn publish_prepared_result(
    runtime: &ValidatedTargetRuntime<'_>,
    identity: &PrepareExecutionIdentity,
    prepared_result: &CanonicalPreparedResultV1,
) -> Result<[u8; 32], PrepareExecutionError> {
    decode_prepared_result(prepared_result.as_bytes(), identity).map_err(|_| {
        PrepareExecutionError::invalid("canonical prepared result does not match its identity")
    })?;
    let relative_path = prepared_result_relative_path(identity).map_err(|_| {
        PrepareExecutionError::invalid("prepared result path identity is invalid")
    })?;
    let key = runtime.dfs.prepared_result_key(&relative_path);
    let frozen = prepared_result.bytes();

    if let Some(existing) = read_control_object(runtime.dfs.output_store.as_ref(), &key).await? {
        verify_existing_prepared_result(&existing, &frozen, identity)?;
        return Ok(prepared_result.hash());
    }

    if runtime
        .dfs
        .output_store
        .put_control(&key, frozen.clone())
        .await
        .is_ok()
    {
        return Ok(prepared_result.hash());
    }

    if let Some(existing) = read_control_object(runtime.dfs.output_store.as_ref(), &key).await? {
        verify_existing_prepared_result(&existing, &frozen, identity)?;
        return Ok(prepared_result.hash());
    }

    match runtime.dfs.output_store.put_control(&key, frozen).await {
        Ok(()) => Ok(prepared_result.hash()),
        Err(_) => {
            if let Some(existing) =
                read_control_object(runtime.dfs.output_store.as_ref(), &key).await?
            {
                verify_existing_prepared_result(
                    &existing,
                    prepared_result.as_bytes(),
                    identity,
                )?;
                Ok(prepared_result.hash())
            } else {
                Err(PrepareExecutionError::dependency(
                    "confirm prepared result PUT",
                    UnconfirmedPut,
                ))
            }
        }
    }
}

fn verify_existing_prepared_result(
    existing: &[u8],
    expected: &[u8],
    identity: &PrepareExecutionIdentity,
) -> Result<(), PrepareExecutionError> {
    if existing == expected {
        return Ok(());
    }
    if decode_prepared_result(existing, identity).is_err() {
        return Err(PrepareExecutionError::Corruption {
            object: "prepared result",
            reason: "object is not canonical for the expected execution",
        });
    }
    Err(PrepareExecutionError::Conflict {
        object: "prepared result",
    })
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{HashMap, VecDeque},
        sync::{
            Mutex,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use super::*;
    use crate::classic_restore::{PreparedResultV1, encode_prepared_result};

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum PutAction {
        Success,
        FailBeforeCommit,
        CommitThenFail,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum SizeAction {
        Actual,
        Value(u64),
        Dependency,
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    enum StoreEvent {
        PutSst {
            file_id: u64,
            data: Bytes,
            hint: DfsWriteHint,
        },
        ReadSst {
            file_id: u64,
            max_bytes: u64,
            hint: DfsWriteHint,
        },
        SizeSst {
            file_id: u64,
            hint: DfsWriteHint,
        },
        PutControl {
            key: FullObjectKey,
            data: Bytes,
        },
        ReadControl {
            key: FullObjectKey,
            max_bytes: u64,
        },
        SizeControl(FullObjectKey),
    }

    #[derive(Debug, Error)]
    #[error("scripted target-store failure")]
    struct ScriptedStoreFailure;

    #[derive(Default)]
    struct ScriptedStoreState {
        data: HashMap<u64, Bytes>,
        control: HashMap<String, Bytes>,
        events: Vec<StoreEvent>,
        sst_put_actions: VecDeque<PutAction>,
        control_put_actions: VecDeque<PutAction>,
        sst_size_actions: VecDeque<SizeAction>,
        control_size_actions: VecDeque<SizeAction>,
    }

    #[derive(Default)]
    struct ScriptedStore {
        state: Mutex<ScriptedStoreState>,
    }

    impl ScriptedStore {
        fn push_sst_put_actions(&self, actions: impl IntoIterator<Item = PutAction>) {
            self.state
                .lock()
                .unwrap()
                .sst_put_actions
                .extend(actions);
        }

        fn push_control_put_actions(&self, actions: impl IntoIterator<Item = PutAction>) {
            self.state
                .lock()
                .unwrap()
                .control_put_actions
                .extend(actions);
        }

        fn push_sst_size_actions(&self, actions: impl IntoIterator<Item = SizeAction>) {
            self.state
                .lock()
                .unwrap()
                .sst_size_actions
                .extend(actions);
        }

        fn push_control_size_actions(&self, actions: impl IntoIterator<Item = SizeAction>) {
            self.state
                .lock()
                .unwrap()
                .control_size_actions
                .extend(actions);
        }

        fn seed_sst(&self, file_id: u64, data: Bytes) {
            self.state.lock().unwrap().data.insert(file_id, data);
        }

        fn seed_control(&self, key: &FullObjectKey, data: Bytes) {
            self.state
                .lock()
                .unwrap()
                .control
                .insert(key.as_str().to_owned(), data);
        }

        fn events(&self) -> Vec<StoreEvent> {
            self.state.lock().unwrap().events.clone()
        }
    }

    #[async_trait]
    impl TargetOutputStore for ScriptedStore {
        async fn put_sst(
            &self,
            file_id: u64,
            data: Bytes,
            hint: DfsWriteHint,
        ) -> Result<(), TargetStoreError> {
            let mut state = self.state.lock().unwrap();
            state.events.push(StoreEvent::PutSst {
                file_id,
                data: data.clone(),
                hint,
            });
            match state.sst_put_actions.pop_front().unwrap_or(PutAction::Success) {
                PutAction::Success => {
                    state.data.insert(file_id, data);
                    Ok(())
                }
                PutAction::FailBeforeCommit => {
                    Err(TargetStoreError::dependency(ScriptedStoreFailure))
                }
                PutAction::CommitThenFail => {
                    state.data.insert(file_id, data);
                    Err(TargetStoreError::dependency(ScriptedStoreFailure))
                }
            }
        }

        async fn read_sst(
            &self,
            file_id: u64,
            max_bytes: u64,
            hint: DfsWriteHint,
        ) -> Result<Bytes, TargetStoreError> {
            let mut state = self.state.lock().unwrap();
            state.events.push(StoreEvent::ReadSst {
                file_id,
                max_bytes,
                hint,
            });
            let data = state
                .data
                .get(&file_id)
                .cloned()
                .ok_or(TargetStoreError::NotFound)?;
            let end = std::cmp::min(data.len() as u64, max_bytes) as usize;
            Ok(data.slice(..end))
        }

        async fn size_sst(
            &self,
            file_id: u64,
            hint: DfsWriteHint,
        ) -> Result<u64, TargetStoreError> {
            let mut state = self.state.lock().unwrap();
            state.events.push(StoreEvent::SizeSst { file_id, hint });
            match state
                .sst_size_actions
                .pop_front()
                .unwrap_or(SizeAction::Actual)
            {
                SizeAction::Actual => state
                    .data
                    .get(&file_id)
                    .map(|data| data.len() as u64)
                    .ok_or(TargetStoreError::NotFound),
                SizeAction::Value(size) => Ok(size),
                SizeAction::Dependency => {
                    Err(TargetStoreError::dependency(ScriptedStoreFailure))
                }
            }
        }

        async fn put_control(
            &self,
            key: &FullObjectKey,
            data: Bytes,
        ) -> Result<(), TargetStoreError> {
            let mut state = self.state.lock().unwrap();
            state.events.push(StoreEvent::PutControl {
                key: key.clone(),
                data: data.clone(),
            });
            match state
                .control_put_actions
                .pop_front()
                .unwrap_or(PutAction::Success)
            {
                PutAction::Success => {
                    state.control.insert(key.as_str().to_owned(), data);
                    Ok(())
                }
                PutAction::FailBeforeCommit => {
                    Err(TargetStoreError::dependency(ScriptedStoreFailure))
                }
                PutAction::CommitThenFail => {
                    state.control.insert(key.as_str().to_owned(), data);
                    Err(TargetStoreError::dependency(ScriptedStoreFailure))
                }
            }
        }

        async fn read_control(
            &self,
            key: &FullObjectKey,
            max_bytes: u64,
        ) -> Result<Bytes, TargetStoreError> {
            let mut state = self.state.lock().unwrap();
            state.events.push(StoreEvent::ReadControl {
                key: key.clone(),
                max_bytes,
            });
            let data = state
                .control
                .get(key.as_str())
                .cloned()
                .ok_or(TargetStoreError::NotFound)?;
            let end = std::cmp::min(data.len() as u64, max_bytes) as usize;
            Ok(data.slice(..end))
        }

        async fn size_control(&self, key: &FullObjectKey) -> Result<u64, TargetStoreError> {
            let mut state = self.state.lock().unwrap();
            state.events.push(StoreEvent::SizeControl(key.clone()));
            match state
                .control_size_actions
                .pop_front()
                .unwrap_or(SizeAction::Actual)
            {
                SizeAction::Actual => state
                    .control
                    .get(key.as_str())
                    .map(|data| data.len() as u64)
                    .ok_or(TargetStoreError::NotFound),
                SizeAction::Value(size) => Ok(size),
                SizeAction::Dependency => {
                    Err(TargetStoreError::dependency(ScriptedStoreFailure))
                }
            }
        }
    }

    struct ScriptedAllocator {
        ids: Mutex<VecDeque<u64>>,
        calls: AtomicUsize,
    }

    impl ScriptedAllocator {
        fn new(ids: impl IntoIterator<Item = u64>) -> Self {
            Self {
                ids: Mutex::new(ids.into_iter().collect()),
                calls: AtomicUsize::new(0),
            }
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }

    #[async_trait]
    impl TargetFileIdAllocator for ScriptedAllocator {
        async fn allocate_file_id(&self) -> Result<u64, PrepareExecutionError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.ids.lock().unwrap().pop_front().ok_or_else(|| {
                PrepareExecutionError::dependency("allocate scripted file ID", InvalidFileIdAllocation)
            })
        }
    }

    fn namespace(prefix: &str) -> TargetNamespaceDescriptor {
        TargetNamespaceDescriptor::new(
            TargetBackend::S3,
            "https://s3.example.invalid".to_owned(),
            "target-bucket".to_owned(),
            prefix.to_owned(),
            1,
        )
        .unwrap()
    }

    fn build_profile() -> RegularTableBuildProfile {
        RegularTableBuildProfile::new(
            BuilderCompatibility::V1,
            CseTableFormat::RegularV1,
            CseValueFormat::TxnV1,
            4 * 1024,
            SegmentationAlgorithm::TargetSizeV1,
            8 * 1024 * 1024,
            CompressionProfile::Zstd { level: 1 },
            InternalChecksum::Crc32c,
        )
        .unwrap()
    }

    fn contract(
        namespace: &TargetNamespaceDescriptor,
        cluster_id: u64,
        encryption: TargetEncryptionProfile,
    ) -> TargetBuildContract {
        TargetBuildContract::new(
            cluster_id,
            namespace.fingerprint(),
            namespace.layout_revision(),
            DfsWriteHint::new(42, 7).unwrap(),
            build_profile(),
            encryption,
        )
        .unwrap()
    }

    fn runtime(
        namespace: TargetNamespaceDescriptor,
        cluster_id: u64,
        capabilities: TargetStoreCapabilities,
        store: Arc<ScriptedStore>,
        allocator: Arc<ScriptedAllocator>,
    ) -> TargetRuntimeAccess {
        TargetRuntimeAccess::new(
            cluster_id,
            allocator,
            TargetDfsAccess::new(namespace, capabilities, store),
        )
        .unwrap()
    }

    fn identity() -> PrepareExecutionIdentity {
        PrepareExecutionIdentity::new(b"restore-a".to_vec(), b"task-a".to_vec(), 3, [9; 32])
            .unwrap()
    }

    fn canonical_result(
        identity: &PrepareExecutionIdentity,
        outputs: Vec<PreparedSstV1>,
    ) -> CanonicalPreparedResultV1 {
        let result = PreparedResultV1::new(identity.clone(), outputs).unwrap();
        encode_prepared_result(&result).unwrap()
    }

    #[test]
    fn test_namespace_descriptor_uses_exact_backend_and_effective_prefix() {
        let implicit_default = namespace("");
        let explicit_default = namespace("default");
        assert_eq!(implicit_default.backend(), TargetBackend::S3);
        assert_eq!(implicit_default.effective_prefix(), "default");
        assert_eq!(implicit_default.fingerprint(), explicit_default.fingerprint());
        assert_eq!(
            hex::encode(implicit_default.fingerprint()),
            "c7abf8b7fc9bcabef2444ed797d5a708c13d82d8b39c4291c139086b47ffbe2e"
        );

        let changed_prefix = namespace("another-prefix");
        assert_ne!(implicit_default.fingerprint(), changed_prefix.fingerprint());
        assert!(TargetBackend::try_from("S3").is_err());
        assert!(TargetBackend::try_from("local").is_err());
        assert!(TargetNamespaceDescriptor::new(
            TargetBackend::S3,
            "endpoint-secret-free".to_owned(),
            "bucket".to_owned(),
            "/bad".to_owned(),
            1,
        )
        .is_err());
        assert!(matches!(
            TargetNamespaceDescriptor::new(
                TargetBackend::S3,
                "endpoint-secret-free".to_owned(),
                "bucket".to_owned(),
                "prefix".to_owned(),
                2,
            ),
            Err(PrepareExecutionError::Unsupported { .. })
        ));

        let debug = format!("{implicit_default:?}");
        assert!(!debug.contains("s3.example.invalid"));
        assert!(!debug.contains("target-bucket"));
    }

    #[test]
    fn test_error_reporting_does_not_expose_dependency_details() {
        #[derive(Debug, Error)]
        #[error("sensitive endpoint and object key: secret/key")]
        struct SensitiveDependency;

        let prepare_error = PrepareExecutionError::dependency(
            "publish target object",
            SensitiveDependency,
        );
        let debug = format!("{prepare_error:?}");
        assert!(debug.contains("Dependency"));
        assert!(debug.contains("publish target object"));
        assert!(!debug.contains("sensitive"));
        assert!(!debug.contains("secret/key"));
        let display = prepare_error.to_string();
        assert!(!display.contains("sensitive"));
        assert!(!display.contains("secret/key"));
        assert!(std::error::Error::source(&prepare_error).is_none());

        let build_error = PrepareExecutionError::source_or_build(
            "convert source SST",
            SensitiveDependency,
        );
        assert!(!format!("{build_error:?}").contains("secret/key"));
        assert!(!build_error.to_string().contains("secret/key"));
        assert!(std::error::Error::source(&build_error).is_none());

        let store_error = TargetStoreError::dependency(SensitiveDependency);
        let debug = format!("{store_error:?}");
        assert_eq!(debug, "TargetStoreError::Dependency");
        assert!(!debug.contains("secret/key"));
        assert!(!store_error.to_string().contains("secret/key"));
        assert!(std::error::Error::source(&store_error).is_none());
    }

    #[test]
    fn test_preflight_rejects_before_allocator_or_store_side_effects() {
        fn assert_untouched(store: &ScriptedStore, allocator: &ScriptedAllocator) {
            assert!(store.events().is_empty());
            assert_eq!(allocator.calls(), 0);
        }

        let ns = namespace("restore-target");
        let store = Arc::new(ScriptedStore::default());
        let allocator = Arc::new(ScriptedAllocator::new([101]));
        let target_runtime = runtime(
            ns.clone(),
            8,
            TargetStoreCapabilities::stage5_v1(),
            store.clone(),
            allocator.clone(),
        );
        let error = preflight_target(
            &contract(&ns, 7, TargetEncryptionProfile::Disabled),
            &target_runtime,
        )
        .unwrap_err();
        assert!(matches!(error, PrepareExecutionError::TargetMismatch { .. }));
        assert_untouched(&store, &allocator);

        let error = preflight_target(
            &contract(&ns, 8, TargetEncryptionProfile::Enabled),
            &target_runtime,
        )
        .unwrap_err();
        assert!(matches!(error, PrepareExecutionError::Unsupported { .. }));
        assert_untouched(&store, &allocator);

        let other_ns = namespace("other-target");
        let error = preflight_target(
            &contract(&other_ns, 8, TargetEncryptionProfile::Disabled),
            &target_runtime,
        )
        .unwrap_err();
        assert!(matches!(error, PrepareExecutionError::TargetMismatch { .. }));
        assert_untouched(&store, &allocator);

        let unsupported_store = Arc::new(ScriptedStore::default());
        let unsupported_allocator = Arc::new(ScriptedAllocator::new([102]));
        let unsupported_runtime = runtime(
            ns.clone(),
            8,
            TargetStoreCapabilities::new(true, false, true, true, true),
            unsupported_store.clone(),
            unsupported_allocator.clone(),
        );
        let error = preflight_target(
            &contract(&ns, 8, TargetEncryptionProfile::Disabled),
            &unsupported_runtime,
        )
        .unwrap_err();
        assert!(matches!(error, PrepareExecutionError::Unsupported { .. }));
        assert_untouched(&unsupported_store, &unsupported_allocator);
    }

    #[test]
    fn test_preflight_rejects_store_when_factory_withholds_capability_token() {
        let ns = namespace("restore-target");
        let store = Arc::new(ScriptedStore::default());
        let allocator = Arc::new(ScriptedAllocator::new([101]));

        // The publisher intentionally does not guess a concrete `dyn Dfs`
        // type. A trusted factory must represent builtin/InMem or any other
        // unverified client by withholding the capability token.
        let target_runtime = runtime(
            ns.clone(),
            8,
            TargetStoreCapabilities::new(false, false, false, false, false),
            store.clone(),
            allocator.clone(),
        );
        let error = preflight_target(
            &contract(&ns, 8, TargetEncryptionProfile::Disabled),
            &target_runtime,
        )
        .unwrap_err();

        assert!(matches!(error, PrepareExecutionError::Unsupported { .. }));
        assert!(store.events().is_empty());
        assert_eq!(allocator.calls(), 0);
    }

    #[tokio::test]
    async fn test_publish_sst_explicit_success_only_verifies_size() {
        let ns = namespace("restore-target");
        let store = Arc::new(ScriptedStore::default());
        let allocator = Arc::new(ScriptedAllocator::new([101]));
        let target_runtime = runtime(
            ns.clone(),
            8,
            TargetStoreCapabilities::stage5_v1(),
            store.clone(),
            allocator,
        );
        let target = preflight_target(
            &contract(&ns, 8, TargetEncryptionProfile::Disabled),
            &target_runtime,
        )
        .unwrap();
        let data = Bytes::from_static(b"regular-cse-sst");

        let output = publish_sst(&target, 7001, data.clone()).await.unwrap();

        assert_eq!(output.file_id(), 7001);
        assert_eq!(output.size(), data.len() as u64);
        assert_eq!(
            &output.physical_sha256()[..],
            file_system::sha256(&data).unwrap().as_slice()
        );
        assert_eq!(
            store.events(),
            vec![
                StoreEvent::PutSst {
                    file_id: 7001,
                    data,
                    hint: DfsWriteHint::new(42, 7).unwrap(),
                },
                StoreEvent::SizeSst {
                    file_id: 7001,
                    hint: DfsWriteHint::new(42, 7).unwrap(),
                },
            ]
        );
    }

    #[tokio::test]
    async fn test_publish_sst_accepts_matching_commit_then_error_readback() {
        let ns = namespace("restore-target");
        let store = Arc::new(ScriptedStore::default());
        store.push_sst_put_actions([PutAction::CommitThenFail]);
        let target_runtime = runtime(
            ns.clone(),
            8,
            TargetStoreCapabilities::stage5_v1(),
            store.clone(),
            Arc::new(ScriptedAllocator::new([101])),
        );
        let target = preflight_target(
            &contract(&ns, 8, TargetEncryptionProfile::Disabled),
            &target_runtime,
        )
        .unwrap();
        let data = Bytes::from_static(b"regular-cse-sst");

        publish_sst(&target, 7001, data.clone()).await.unwrap();

        assert_eq!(
            store.events(),
            vec![
                StoreEvent::PutSst {
                    file_id: 7001,
                    data,
                    hint: DfsWriteHint::new(42, 7).unwrap(),
                },
                StoreEvent::ReadSst {
                    file_id: 7001,
                    max_bytes: 16,
                    hint: DfsWriteHint::new(42, 7).unwrap(),
                },
            ]
        );
    }

    #[tokio::test]
    async fn test_publish_sst_retries_same_id_and_bytes_once_after_not_found() {
        let ns = namespace("restore-target");
        let store = Arc::new(ScriptedStore::default());
        store.push_sst_put_actions([PutAction::FailBeforeCommit, PutAction::Success]);
        let target_runtime = runtime(
            ns.clone(),
            8,
            TargetStoreCapabilities::stage5_v1(),
            store.clone(),
            Arc::new(ScriptedAllocator::new([101])),
        );
        let target = preflight_target(
            &contract(&ns, 8, TargetEncryptionProfile::Disabled),
            &target_runtime,
        )
        .unwrap();
        let data = Bytes::from_static(b"regular-cse-sst");

        publish_sst(&target, 7001, data.clone()).await.unwrap();

        let put_payloads = store
            .events()
            .into_iter()
            .filter_map(|event| match event {
                StoreEvent::PutSst { file_id, data, .. } => Some((file_id, data)),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(put_payloads, vec![(7001, data.clone()), (7001, data)]);
        assert_eq!(store.events().len(), 4);
        assert!(matches!(store.events()[1], StoreEvent::ReadSst { .. }));
        assert!(matches!(store.events()[3], StoreEvent::SizeSst { .. }));
    }

    #[tokio::test]
    async fn test_publish_sst_fails_closed_after_two_unconfirmed_puts() {
        let ns = namespace("restore-target");
        let store = Arc::new(ScriptedStore::default());
        store.push_sst_put_actions([
            PutAction::FailBeforeCommit,
            PutAction::FailBeforeCommit,
        ]);
        let target_runtime = runtime(
            ns.clone(),
            8,
            TargetStoreCapabilities::stage5_v1(),
            store.clone(),
            Arc::new(ScriptedAllocator::new([101])),
        );
        let target = preflight_target(
            &contract(&ns, 8, TargetEncryptionProfile::Disabled),
            &target_runtime,
        )
        .unwrap();

        let error = publish_sst(&target, 7001, Bytes::from_static(b"regular-cse-sst"))
            .await
            .unwrap_err();

        assert!(matches!(error, PrepareExecutionError::Dependency { .. }));
        assert_eq!(store.events().len(), 4);
        assert_eq!(
            store
                .events()
                .iter()
                .filter(|event| matches!(event, StoreEvent::PutSst { .. }))
                .count(),
            2
        );
    }

    #[tokio::test]
    async fn test_publish_sst_rejects_conflict_and_wrong_size() {
        let ns = namespace("restore-target");
        let store = Arc::new(ScriptedStore::default());
        store.seed_sst(7001, Bytes::from_static(b"conflict"));
        store.push_sst_put_actions([PutAction::FailBeforeCommit]);
        let target_runtime = runtime(
            ns.clone(),
            8,
            TargetStoreCapabilities::stage5_v1(),
            store.clone(),
            Arc::new(ScriptedAllocator::new([101])),
        );
        let target = preflight_target(
            &contract(&ns, 8, TargetEncryptionProfile::Disabled),
            &target_runtime,
        )
        .unwrap();
        let error = publish_sst(&target, 7001, Bytes::from_static(b"expected"))
            .await
            .unwrap_err();
        assert!(matches!(error, PrepareExecutionError::Conflict { .. }));

        let wrong_size_store = Arc::new(ScriptedStore::default());
        wrong_size_store.push_sst_size_actions([SizeAction::Value(999)]);
        let wrong_size_runtime = runtime(
            ns.clone(),
            8,
            TargetStoreCapabilities::stage5_v1(),
            wrong_size_store,
            Arc::new(ScriptedAllocator::new([102])),
        );
        let target = preflight_target(
            &contract(&ns, 8, TargetEncryptionProfile::Disabled),
            &wrong_size_runtime,
        )
        .unwrap();
        let error = publish_sst(&target, 7002, Bytes::from_static(b"expected"))
            .await
            .unwrap_err();
        assert!(matches!(error, PrepareExecutionError::Corruption { .. }));
    }

    #[tokio::test]
    async fn test_publish_sst_bounds_oversized_conflict_readback_to_expected_plus_one() {
        let ns = namespace("restore-target");
        let store = Arc::new(ScriptedStore::default());
        store.seed_sst(7001, Bytes::from_static(b"oversized-object"));
        store.push_sst_put_actions([PutAction::FailBeforeCommit]);
        let target_runtime = runtime(
            ns.clone(),
            8,
            TargetStoreCapabilities::stage5_v1(),
            store.clone(),
            Arc::new(ScriptedAllocator::new([101])),
        );
        let target = preflight_target(
            &contract(&ns, 8, TargetEncryptionProfile::Disabled),
            &target_runtime,
        )
        .unwrap();
        let expected = Bytes::from_static(b"expected");

        let error = publish_sst(&target, 7001, expected.clone())
            .await
            .unwrap_err();

        assert!(matches!(error, PrepareExecutionError::Conflict { .. }));
        assert_eq!(
            store.events(),
            vec![
                StoreEvent::PutSst {
                    file_id: 7001,
                    data: expected.clone(),
                    hint: DfsWriteHint::new(42, 7).unwrap(),
                },
                StoreEvent::ReadSst {
                    file_id: 7001,
                    max_bytes: expected.len() as u64 + 1,
                    hint: DfsWriteHint::new(42, 7).unwrap(),
                },
            ]
        );
    }

    #[tokio::test]
    async fn test_publish_prepared_result_explicit_success_has_no_post_read() {
        let ns = namespace("restore-target");
        let store = Arc::new(ScriptedStore::default());
        let target_runtime = runtime(
            ns.clone(),
            8,
            TargetStoreCapabilities::stage5_v1(),
            store.clone(),
            Arc::new(ScriptedAllocator::new([101])),
        );
        let target = preflight_target(
            &contract(&ns, 8, TargetEncryptionProfile::Disabled),
            &target_runtime,
        )
        .unwrap();
        let identity = identity();
        let canonical = canonical_result(&identity, Vec::new());

        let hash = publish_prepared_result(&target, &identity, &canonical)
            .await
            .unwrap();

        assert_eq!(hash, canonical.hash());
        let events = store.events();
        assert_eq!(events.len(), 2);
        assert!(matches!(events[0], StoreEvent::SizeControl(_)));
        let StoreEvent::PutControl { key, data } = &events[1] else {
            panic!("expected the manifest PUT after the exact pre-read");
        };
        assert_eq!(data.as_ref(), canonical.as_bytes());
        assert!(key.as_str().starts_with("restore-target/restore-staging/v1/"));
        assert!(!key.as_str().contains("restore-target/restore-target/"));
    }

    #[tokio::test]
    async fn test_publish_prepared_result_replays_existing_exact_bytes_without_put() {
        let ns = namespace("restore-target");
        let store = Arc::new(ScriptedStore::default());
        let target_runtime = runtime(
            ns.clone(),
            8,
            TargetStoreCapabilities::stage5_v1(),
            store.clone(),
            Arc::new(ScriptedAllocator::new([101])),
        );
        let target = preflight_target(
            &contract(&ns, 8, TargetEncryptionProfile::Disabled),
            &target_runtime,
        )
        .unwrap();
        let identity = identity();
        let canonical = canonical_result(&identity, Vec::new());
        let path = prepared_result_relative_path(&identity).unwrap();
        let key = target.dfs.prepared_result_key(&path);
        store.seed_control(&key, canonical.bytes());

        publish_prepared_result(&target, &identity, &canonical)
            .await
            .unwrap();

        assert_eq!(
            store.events(),
            vec![
                StoreEvent::SizeControl(key.clone()),
                StoreEvent::ReadControl {
                    key,
                    max_bytes: canonical.as_bytes().len() as u64 + 1,
                },
            ]
        );
    }

    #[tokio::test]
    async fn test_publish_prepared_result_confirms_ambiguous_put_by_readback() {
        let ns = namespace("restore-target");
        let store = Arc::new(ScriptedStore::default());
        store.push_control_put_actions([PutAction::CommitThenFail]);
        let target_runtime = runtime(
            ns.clone(),
            8,
            TargetStoreCapabilities::stage5_v1(),
            store.clone(),
            Arc::new(ScriptedAllocator::new([101])),
        );
        let target = preflight_target(
            &contract(&ns, 8, TargetEncryptionProfile::Disabled),
            &target_runtime,
        )
        .unwrap();
        let identity = identity();
        let canonical = canonical_result(&identity, Vec::new());

        publish_prepared_result(&target, &identity, &canonical)
            .await
            .unwrap();

        let events = store.events();
        assert_eq!(events.len(), 4);
        assert!(matches!(events[0], StoreEvent::SizeControl(_)));
        assert!(matches!(events[1], StoreEvent::PutControl { .. }));
        assert!(matches!(events[2], StoreEvent::SizeControl(_)));
        assert!(matches!(events[3], StoreEvent::ReadControl { .. }));
    }

    #[tokio::test]
    async fn test_publish_prepared_result_retries_identical_bytes_once() {
        let ns = namespace("restore-target");
        let store = Arc::new(ScriptedStore::default());
        store.push_control_put_actions([PutAction::FailBeforeCommit, PutAction::Success]);
        let target_runtime = runtime(
            ns.clone(),
            8,
            TargetStoreCapabilities::stage5_v1(),
            store.clone(),
            Arc::new(ScriptedAllocator::new([101])),
        );
        let target = preflight_target(
            &contract(&ns, 8, TargetEncryptionProfile::Disabled),
            &target_runtime,
        )
        .unwrap();
        let identity = identity();
        let canonical = canonical_result(&identity, Vec::new());

        publish_prepared_result(&target, &identity, &canonical)
            .await
            .unwrap();

        let puts = store
            .events()
            .into_iter()
            .filter_map(|event| match event {
                StoreEvent::PutControl { key, data } => Some((key, data)),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(puts.len(), 2);
        assert_eq!(puts[0], puts[1]);
        assert_eq!(puts[0].1.as_ref(), canonical.as_bytes());
    }

    #[tokio::test]
    async fn test_publish_prepared_result_fails_after_two_unconfirmed_puts() {
        let ns = namespace("restore-target");
        let store = Arc::new(ScriptedStore::default());
        store.push_control_put_actions([
            PutAction::FailBeforeCommit,
            PutAction::FailBeforeCommit,
        ]);
        let target_runtime = runtime(
            ns.clone(),
            8,
            TargetStoreCapabilities::stage5_v1(),
            store.clone(),
            Arc::new(ScriptedAllocator::new([101])),
        );
        let target = preflight_target(
            &contract(&ns, 8, TargetEncryptionProfile::Disabled),
            &target_runtime,
        )
        .unwrap();
        let identity = identity();
        let canonical = canonical_result(&identity, Vec::new());

        let error = publish_prepared_result(&target, &identity, &canonical)
            .await
            .unwrap_err();

        assert!(matches!(error, PrepareExecutionError::Dependency { .. }));
        assert_eq!(
            store
                .events()
                .iter()
                .filter(|event| matches!(event, StoreEvent::PutControl { .. }))
                .count(),
            2
        );
    }

    #[tokio::test]
    async fn test_publish_prepared_result_does_not_overwrite_corrupt_or_conflicting_object() {
        let ns = namespace("restore-target");
        let identity = identity();
        let expected = canonical_result(&identity, Vec::new());

        let corrupt_store = Arc::new(ScriptedStore::default());
        let corrupt_runtime = runtime(
            ns.clone(),
            8,
            TargetStoreCapabilities::stage5_v1(),
            corrupt_store.clone(),
            Arc::new(ScriptedAllocator::new([101])),
        );
        let corrupt_target = preflight_target(
            &contract(&ns, 8, TargetEncryptionProfile::Disabled),
            &corrupt_runtime,
        )
        .unwrap();
        let key = corrupt_target
            .dfs
            .prepared_result_key(&prepared_result_relative_path(&identity).unwrap());
        corrupt_store.seed_control(&key, Bytes::from_static(b"not-protobuf"));
        let error = publish_prepared_result(&corrupt_target, &identity, &expected)
            .await
            .unwrap_err();
        assert!(matches!(error, PrepareExecutionError::Corruption { .. }));
        assert!(!corrupt_store
            .events()
            .iter()
            .any(|event| matches!(event, StoreEvent::PutControl { .. })));

        let conflicting_store = Arc::new(ScriptedStore::default());
        let conflicting_runtime = runtime(
            ns.clone(),
            8,
            TargetStoreCapabilities::stage5_v1(),
            conflicting_store.clone(),
            Arc::new(ScriptedAllocator::new([102])),
        );
        let conflicting_target = preflight_target(
            &contract(&ns, 8, TargetEncryptionProfile::Disabled),
            &conflicting_runtime,
        )
        .unwrap();
        let key = conflicting_target
            .dfs
            .prepared_result_key(&prepared_result_relative_path(&identity).unwrap());
        let different = canonical_result(
            &identity,
            vec![PreparedSstV1::new(999, 1, [7; 32]).unwrap()],
        );
        conflicting_store.seed_control(&key, different.bytes());
        let error = publish_prepared_result(&conflicting_target, &identity, &expected)
            .await
            .unwrap_err();
        assert!(matches!(error, PrepareExecutionError::Conflict { .. }));
        assert!(!conflicting_store
            .events()
            .iter()
            .any(|event| matches!(event, StoreEvent::PutControl { .. })));
    }

    #[tokio::test]
    async fn test_read_prepared_result_bytes_checks_size_before_get() {
        let ns = namespace("restore-target");
        let store = Arc::new(ScriptedStore::default());
        store.push_control_size_actions([SizeAction::Value(
            MAX_PREPARED_RESULT_BYTES as u64 + 1,
        )]);
        let target_runtime = runtime(
            ns.clone(),
            8,
            TargetStoreCapabilities::stage5_v1(),
            store.clone(),
            Arc::new(ScriptedAllocator::new([101])),
        );
        let target = preflight_target(
            &contract(&ns, 8, TargetEncryptionProfile::Disabled),
            &target_runtime,
        )
        .unwrap();

        let error = read_prepared_result_bytes(&target, &identity())
            .await
            .unwrap_err();

        assert!(matches!(error, PrepareExecutionError::Corruption { .. }));
        assert_eq!(store.events().len(), 1);
        assert!(matches!(store.events()[0], StoreEvent::SizeControl(_)));
    }

    #[tokio::test]
    async fn test_read_prepared_result_bytes_bounds_head_to_get_growth() {
        let ns = namespace("restore-target");
        let store = Arc::new(ScriptedStore::default());
        store.push_control_size_actions([SizeAction::Value(3)]);
        let target_runtime = runtime(
            ns.clone(),
            8,
            TargetStoreCapabilities::stage5_v1(),
            store.clone(),
            Arc::new(ScriptedAllocator::new([101])),
        );
        let target = preflight_target(
            &contract(&ns, 8, TargetEncryptionProfile::Disabled),
            &target_runtime,
        )
        .unwrap();
        let identity = identity();
        let key = target
            .dfs
            .prepared_result_key(&prepared_result_relative_path(&identity).unwrap());
        store.seed_control(&key, Bytes::from_static(b"object-grew-after-head"));

        let error = read_prepared_result_bytes(&target, &identity)
            .await
            .unwrap_err();

        assert!(matches!(error, PrepareExecutionError::Corruption { .. }));
        assert_eq!(
            store.events(),
            vec![
                StoreEvent::SizeControl(key.clone()),
                StoreEvent::ReadControl { key, max_bytes: 4 },
            ]
        );
    }

    struct RawAllocator {
        response: Vec<u64>,
        async_calls: AtomicUsize,
    }

    #[async_trait]
    impl IdAllocator for RawAllocator {
        fn alloc_id(&self, _count: usize) -> kvengine::Result<Vec<u64>> {
            panic!("the target adapter must use the asynchronous allocator")
        }

        async fn alloc_id_async(&self, count: usize) -> kvengine::Result<Vec<u64>> {
            assert_eq!(count, 1);
            self.async_calls.fetch_add(1, Ordering::SeqCst);
            Ok(self.response.clone())
        }
    }

    #[tokio::test]
    async fn test_kvengine_allocator_adapter_requests_exactly_one_nonzero_id() {
        let raw = Arc::new(RawAllocator {
            response: vec![88],
            async_calls: AtomicUsize::new(0),
        });
        let adapter = KvengineTargetFileIdAllocator::new(raw.clone());
        assert_eq!(adapter.allocate_file_id().await.unwrap(), 88);
        assert_eq!(raw.async_calls.load(Ordering::SeqCst), 1);

        let invalid = KvengineTargetFileIdAllocator::new(Arc::new(RawAllocator {
            response: vec![0],
            async_calls: AtomicUsize::new(0),
        }));
        assert!(matches!(
            invalid.allocate_file_id().await.unwrap_err(),
            PrepareExecutionError::Dependency { .. }
        ));
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    enum DfsEvent {
        Create {
            file_id: u64,
            data: Bytes,
            file_type: FileType,
            shard_id: u64,
            shard_ver: u64,
        },
        Read {
            file_id: u64,
            file_type: FileType,
            shard_id: u64,
            shard_ver: u64,
            start_off: u64,
            end_off: Option<u64>,
        },
        Size {
            file_id: u64,
            file_type: FileType,
            shard_id: u64,
            shard_ver: u64,
        },
        PutControl { key: String, file_name: String },
        ReadControl {
            key: String,
            file_name: String,
            start_off: Option<u64>,
            end_off: Option<u64>,
        },
        SizeControl { key: String, file_name: String },
    }

    struct RecordingDfs {
        prefix: String,
        storage_name: String,
        sst_data: Bytes,
        events: Mutex<Vec<DfsEvent>>,
    }

    #[async_trait]
    impl Dfs for RecordingDfs {
        async fn exists(&self, _file_id: u64, _opts: Options) -> dfs::Result<bool> {
            Ok(false)
        }

        async fn size(&self, file_id: u64, opts: Options) -> dfs::Result<u64> {
            self.events.lock().unwrap().push(DfsEvent::Size {
                file_id,
                file_type: opts.file_type,
                shard_id: opts.shard_id,
                shard_ver: opts.shard_ver,
            });
            Ok(self.sst_data.len() as u64)
        }

        async fn read_file(&self, file_id: u64, opts: Options) -> dfs::Result<Bytes> {
            self.events.lock().unwrap().push(DfsEvent::Read {
                file_id,
                file_type: opts.file_type,
                shard_id: opts.shard_id,
                shard_ver: opts.shard_ver,
                start_off: opts.start_off,
                end_off: opts.end_off,
            });
            let start = usize::try_from(opts.start_off).unwrap();
            let end = usize::try_from(opts.end_off.unwrap_or(self.sst_data.len() as u64)).unwrap();
            Ok(self.sst_data.slice(start..end.min(self.sst_data.len())))
        }

        async fn create(&self, file_id: u64, data: Bytes, opts: Options) -> dfs::Result<()> {
            self.events.lock().unwrap().push(DfsEvent::Create {
                file_id,
                data,
                file_type: opts.file_type,
                shard_id: opts.shard_id,
                shard_ver: opts.shard_ver,
            });
            Ok(())
        }

        async fn remove(&self, _file_id: u64, _file_len: Option<u64>, _opts: Options) {}

        async fn permanently_remove(&self, _file_id: u64, _opts: Options) -> dfs::Result<()> {
            Ok(())
        }

        fn get_runtime(&self) -> &tokio::runtime::Runtime {
            panic!("the narrow adapter must not access the DFS-owned runtime")
        }

        fn get_prefix(&self) -> String {
            self.prefix.clone()
        }

        fn get_storage_name(&self) -> String {
            self.storage_name.clone()
        }

        async fn put_object(
            &self,
            key: String,
            _data: Bytes,
            file_name: String,
        ) -> dfs::Result<()> {
            self.events
                .lock()
                .unwrap()
                .push(DfsEvent::PutControl { key, file_name });
            Ok(())
        }

        async fn get_object(
            &self,
            key: String,
            file_name: String,
            opts: GetObjectOptions,
        ) -> dfs::Result<Bytes> {
            self.events
                .lock()
                .unwrap()
                .push(DfsEvent::ReadControl {
                    key,
                    file_name,
                    start_off: opts.start_off,
                    end_off: opts.end_off,
                });
            Ok(Bytes::from_static(b"ctl"))
        }

        async fn object_size(&self, key: String, file_name: String) -> dfs::Result<u64> {
            self.events
                .lock()
                .unwrap()
                .push(DfsEvent::SizeControl { key, file_name });
            Ok(3)
        }
    }

    #[tokio::test]
    async fn test_dfs_adapter_uses_canonical_sst_api_and_typed_control_key() {
        let ns = namespace("restore-target");
        let dfs = Arc::new(RecordingDfs {
            prefix: ns.effective_prefix().to_owned(),
            storage_name: "target-bucket".to_owned(),
            sst_data: Bytes::from_static(b"sst"),
            events: Mutex::new(Vec::new()),
        });
        let access = TargetDfsAccess::from_dfs(
            ns,
            TargetStoreCapabilities::stage5_v1(),
            dfs.clone(),
        )
        .unwrap();
        let hint = DfsWriteHint::new(42, 7).unwrap();
        let key = FullObjectKey("restore-target/control/prepared.pb".to_owned());

        access
            .output_store
            .put_sst(77, Bytes::from_static(b"sst"), hint)
            .await
            .unwrap();
        access.output_store.read_sst(77, 4, hint).await.unwrap();
        access.output_store.size_sst(77, hint).await.unwrap();
        access
            .output_store
            .put_control(&key, Bytes::from_static(b"ctl"))
            .await
            .unwrap();
        access.output_store.read_control(&key, 4).await.unwrap();
        access.output_store.size_control(&key).await.unwrap();

        let events = dfs.events.lock().unwrap().clone();
        assert!(matches!(
            &events[0],
            DfsEvent::Create {
                file_id: 77,
                file_type: FileType::Sst,
                shard_id: 42,
                shard_ver: 7,
                ..
            }
        ));
        assert!(matches!(
            &events[1],
            DfsEvent::Read {
                file_type: FileType::Sst,
                shard_id: 42,
                shard_ver: 7,
                start_off: 0,
                end_off: Some(4),
                ..
            }
        ));
        assert!(matches!(
            &events[2],
            DfsEvent::Size {
                file_type: FileType::Sst,
                shard_id: 42,
                shard_ver: 7,
                ..
            }
        ));
        assert!(matches!(
            &events[4],
            DfsEvent::ReadControl {
                start_off: Some(0),
                end_off: Some(4),
                ..
            }
        ));
        for event in &events[3..] {
            match event {
                DfsEvent::PutControl { key, file_name }
                | DfsEvent::ReadControl {
                    key, file_name, ..
                }
                | DfsEvent::SizeControl { key, file_name } => {
                    assert_eq!(key, "restore-target/control/prepared.pb");
                    assert_eq!(file_name, CONTROL_OBJECT_FILE_NAME);
                }
                _ => panic!("unexpected data event after control calls"),
            }
        }
    }

    #[tokio::test]
    async fn test_dfs_adapter_caps_oversized_sst_read_at_the_requested_bound() {
        let ns = namespace("restore-target");
        let dfs = Arc::new(RecordingDfs {
            prefix: ns.effective_prefix().to_owned(),
            storage_name: "target-bucket".to_owned(),
            sst_data: Bytes::from_static(b"oversized-object"),
            events: Mutex::new(Vec::new()),
        });
        let access = TargetDfsAccess::from_dfs(
            ns,
            TargetStoreCapabilities::stage5_v1(),
            dfs.clone(),
        )
        .unwrap();
        let hint = DfsWriteHint::new(42, 7).unwrap();

        let bytes = access.output_store.read_sst(77, 9, hint).await.unwrap();

        assert_eq!(bytes, Bytes::from_static(b"oversized"));
        assert_eq!(
            dfs.events.lock().unwrap().as_slice(),
            [DfsEvent::Read {
                file_id: 77,
                file_type: FileType::Sst,
                shard_id: 42,
                shard_ver: 7,
                start_off: 0,
                end_off: Some(9),
            }]
        );
    }

    #[test]
    fn test_dfs_access_rejects_prefix_or_storage_binding_mismatch() {
        let ns = namespace("restore-target");
        let dfs = Arc::new(RecordingDfs {
            prefix: "wrong-prefix".to_owned(),
            storage_name: "target-bucket".to_owned(),
            sst_data: Bytes::from_static(b"sst"),
            events: Mutex::new(Vec::new()),
        });
        assert!(matches!(
            TargetDfsAccess::from_dfs(ns, TargetStoreCapabilities::stage5_v1(), dfs),
            Err(PrepareExecutionError::TargetMismatch { .. })
        ));
    }

    #[tokio::test]
    async fn test_size_dependency_errors_keep_their_typed_category() {
        let ns = namespace("restore-target");
        let store = Arc::new(ScriptedStore::default());
        store.push_sst_size_actions([SizeAction::Dependency]);
        let target_runtime = runtime(
            ns.clone(),
            8,
            TargetStoreCapabilities::stage5_v1(),
            store,
            Arc::new(ScriptedAllocator::new([101])),
        );
        let target = preflight_target(
            &contract(&ns, 8, TargetEncryptionProfile::Disabled),
            &target_runtime,
        )
        .unwrap();
        let error = publish_sst(&target, 7001, Bytes::from_static(b"regular-cse-sst"))
            .await
            .unwrap_err();
        assert!(matches!(error, PrepareExecutionError::Dependency { .. }));

        let control_store = Arc::new(ScriptedStore::default());
        control_store.push_control_size_actions([SizeAction::Dependency]);
        let control_runtime = runtime(
            ns.clone(),
            8,
            TargetStoreCapabilities::stage5_v1(),
            control_store,
            Arc::new(ScriptedAllocator::new([102])),
        );
        let target = preflight_target(
            &contract(&ns, 8, TargetEncryptionProfile::Disabled),
            &control_runtime,
        )
        .unwrap();
        let error = read_prepared_result_bytes(&target, &identity())
            .await
            .unwrap_err();
        assert!(matches!(error, PrepareExecutionError::Dependency { .. }));
    }
}
