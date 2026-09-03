// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Validated Region-scoped Prepare request and source SST plan.

use std::{collections::HashSet, fmt, ops::Bound};

use serde::Serialize;

use super::{
    access::RuntimeAccess,
    backend::{SourceBackend, SourceBackendRef},
    codec::{serialize_bytes, serialize_optional_bytes},
    error::WorkerProtocolError,
    limits::{MAX_KEY_BYTES, MAX_SOURCE_SSTS},
    validation::{validate_key_size, validate_object_name, validate_optional_nonempty_key},
};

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
    pub(super) fn from_wire(value: &str) -> Result<Self, WorkerProtocolError> {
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
    pub(super) fn from_wire(value: &str) -> Result<Self, WorkerProtocolError> {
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
        match task_spec.source_backend().as_ref() {
            SourceBackendRef::S3(_) => {}
            SourceBackendRef::Local(_) if runtime_access.source_credentials().is_some() => {
                return Err(WorkerProtocolError::malformed_request());
            }
            SourceBackendRef::Local(_) => {}
        }
        let encrypted = runtime_access.cipher().is_some();
        if task_spec
            .source_ssts()
            .iter()
            .any(|source| source.cipher_iv().is_some() != encrypted)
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
