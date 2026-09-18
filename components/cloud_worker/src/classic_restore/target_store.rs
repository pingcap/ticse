// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{convert::TryFrom, fmt, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use kvengine::{
    IdAllocator, LegacyIngestFileBuildOptions,
    dfs::{self, Dfs, FileType, Options},
    table::ChecksumType,
};
use rfstore::store::classic_restore::worker_protocol::ErrorReason;
use thiserror::Error;

/// Stable error categories for the transport-independent prepare pipeline.
///
/// The error messages intentionally identify only the failed boundary. They do
/// not include credentials, object keys, or SST contents. Stage 6 owns the
/// mapping from these categories to transport status and retry policy. Raw
/// dependency errors are discarded at construction, so generic error-chain
/// reporters cannot recover sensitive endpoint or object-key details.
#[derive(Error)]
pub enum PrepareExecutionError {
    /// A dependency error classified before its sensitive diagnostic is
    /// dropped.
    #[error("classic restore {reason:?} during {operation}")]
    Classified {
        reason: ErrorReason,
        operation: &'static str,
    },
    /// The caller supplied a structurally invalid contract or descriptor.
    #[error("invalid classic restore prepare input: {reason}")]
    InvalidInput { reason: &'static str },
    /// The target selected by the task does not match the injected runtime.
    #[error("classic restore target does not match runtime: {target}")]
    TargetMismatch { target: &'static str },
    /// The requested profile needs a capability not implemented by V1.
    #[error("classic restore prepare feature is unsupported: {feature}")]
    Unsupported { feature: &'static str },
    /// A visible object violates its declared or required representation.
    #[error("classic restore output is corrupt: {object} {reason}")]
    Corruption {
        object: &'static str,
        reason: &'static str,
    },
    /// Cooperative cancellation was observed before the result was returned.
    #[error("classic restore prepare execution was cancelled")]
    Cancelled,
    /// The generated descriptors cannot fit in one successful HTTP response.
    #[error("classic restore prepare result exceeds the response size limit")]
    ResultTooLarge,
    /// A target PD/DFS dependency failed or returned an unconfirmable result.
    #[error("classic restore dependency failed during {operation}")]
    Dependency { operation: &'static str },
    /// Source conversion or CSE building failed.
    #[error("classic restore source or build failed during {operation}")]
    SourceOrBuild { operation: &'static str },
}

impl fmt::Debug for PrepareExecutionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = formatter.debug_struct("PrepareExecutionError");
        match self {
            Self::Classified { reason, operation } => {
                debug.field("reason", reason).field("operation", operation)
            }
            Self::InvalidInput { reason } => debug
                .field("category", &"InvalidInput")
                .field("reason", reason),
            Self::TargetMismatch { target } => debug
                .field("category", &"TargetMismatch")
                .field("target", target),
            Self::Unsupported { feature } => debug
                .field("category", &"Unsupported")
                .field("feature", feature),
            Self::Corruption { object, reason } => debug
                .field("category", &"Corruption")
                .field("object", object)
                .field("reason", reason),
            Self::Cancelled => debug.field("category", &"Cancelled"),
            Self::ResultTooLarge => debug.field("category", &"ResultTooLarge"),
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

    pub(super) fn dependency<T: std::error::Error + 'static>(
        operation: &'static str,
        source: T,
    ) -> Self {
        let reason = super::classify_error::classify(&source);
        if reason == ErrorReason::Internal {
            Self::Dependency { operation }
        } else {
            Self::Classified { reason, operation }
        }
    }

    pub(super) fn source_or_build<T>(operation: &'static str, _source: T) -> Self {
        Self::SourceOrBuild { operation }
    }
}

#[derive(Debug, Error)]
#[error("target file ID allocator returned an invalid response")]
struct InvalidFileIdAllocation;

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

/// Creates the regular-table options once, from trusted Worker configuration.
///
/// Each physical Prepare still allocates fresh IDs: the builder does not
/// promise byte-identical output across executions.
pub(super) fn regular_table_build_options(
    block_size: u64,
    target_sst_size: u64,
    compression_level: i32,
    checksum_type: ChecksumType,
) -> Result<LegacyIngestFileBuildOptions, PrepareExecutionError> {
    if block_size == 0 || target_sst_size == 0 {
        return Err(PrepareExecutionError::invalid(
            "CSE block size and target SST size must be nonzero",
        ));
    }
    let block_size = usize::try_from(block_size)
        .map_err(|_| PrepareExecutionError::invalid("CSE block size does not fit this Worker"))?;
    let target_sst_size = usize::try_from(target_sst_size).map_err(|_| {
        PrepareExecutionError::invalid("target CSE SST size does not fit this Worker")
    })?;
    Ok(LegacyIngestFileBuildOptions::new(
        block_size,
        target_sst_size,
        compression_level,
        checksum_type,
        None,
    ))
}

/// Request-derived target cluster and Region routing information.
#[derive(Clone, Copy, Debug)]
pub struct TargetBuildContract {
    expected_cluster_id: u64,
    dfs_write_hint: DfsWriteHint,
}

impl TargetBuildContract {
    /// Binds one request to a nonzero target cluster and Region.
    pub fn new(
        expected_cluster_id: u64,
        dfs_write_hint: DfsWriteHint,
    ) -> Result<Self, PrepareExecutionError> {
        if expected_cluster_id == 0 {
            return Err(PrepareExecutionError::invalid(
                "target cluster ID must be nonzero",
            ));
        }
        Ok(Self {
            expected_cluster_id,
            dfs_write_hint,
        })
    }
}

/// Errors emitted by the narrow target object-store boundary.
#[derive(Error)]
pub enum TargetStoreError {
    /// A typed dependency failure with its diagnostic removed.
    #[error("target object-store {0:?}")]
    Classified(ErrorReason),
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
            Self::Classified(reason) => formatter
                .debug_tuple("TargetStoreError::Classified")
                .field(reason)
                .finish(),
            Self::NotFound => formatter.write_str("TargetStoreError::NotFound"),
            Self::Dependency => formatter.write_str("TargetStoreError::Dependency"),
        }
    }
}

impl TargetStoreError {
    fn dependency<T: std::error::Error + 'static>(source: T) -> Self {
        let reason = super::classify_error::classify(&source);
        if reason == ErrorReason::Internal {
            Self::Dependency
        } else {
            Self::Classified(reason)
        }
    }
}

/// Minimal target DFS operations used by classic restore SST publication.
#[async_trait]
pub trait TargetOutputStore: Send + Sync {
    /// Writes one SST through the canonical file-ID layout.
    async fn put_sst(
        &self,
        file_id: u64,
        data: Bytes,
        hint: DfsWriteHint,
    ) -> Result<(), TargetStoreError>;

    /// Reads the exact physical size of one canonical SST object.
    async fn size_sst(&self, file_id: u64, hint: DfsWriteHint) -> Result<u64, TargetStoreError>;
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

    async fn size_sst(&self, file_id: u64, hint: DfsWriteHint) -> Result<u64, TargetStoreError> {
        self.dfs
            .size(file_id, Self::sst_options(hint))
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
        let ids =
            self.allocator.alloc_id_async(1).await.map_err(|error| {
                PrepareExecutionError::dependency("allocate target file ID", error)
            })?;
        if ids.len() != 1 || ids[0] == 0 {
            return Err(PrepareExecutionError::dependency(
                "allocate target file ID",
                InvalidFileIdAllocation,
            ));
        }
        Ok(ids[0])
    }
}

/// Target output client bound to the trusted startup configuration.
pub struct TargetDfsAccess {
    output_store: Arc<dyn TargetOutputStore>,
}

impl TargetDfsAccess {
    #[cfg(test)]
    pub(super) fn new(output_store: Arc<dyn TargetOutputStore>) -> Self {
        Self { output_store }
    }

    /// Checks the actual client's namespace against the validated startup
    /// configuration before exposing any file-ID operations.
    pub(super) fn from_dfs(
        storage_name: &str,
        effective_prefix: &str,
        dfs: Arc<dyn Dfs>,
    ) -> Result<Self, PrepareExecutionError> {
        if dfs.get_prefix() != effective_prefix || dfs.get_storage_name() != storage_name {
            return Err(PrepareExecutionError::TargetMismatch {
                target: "target DFS namespace",
            });
        }
        Ok(Self {
            output_store: Arc::new(DfsTargetOutputStore::new(dfs)),
        })
    }
}

/// Process-local target handles and build options resolved at startup.
pub struct TargetRuntimeAccess {
    actual_cluster_id: u64,
    file_id_allocator: Arc<dyn TargetFileIdAllocator>,
    dfs: TargetDfsAccess,
    build_options: LegacyIngestFileBuildOptions,
}

impl TargetRuntimeAccess {
    /// Creates process-local handles for one resolved target cluster.
    pub(super) fn new(
        actual_cluster_id: u64,
        file_id_allocator: Arc<dyn TargetFileIdAllocator>,
        dfs: TargetDfsAccess,
        build_options: LegacyIngestFileBuildOptions,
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
            build_options,
        })
    }
}

/// Request-checked target access. Only `preflight_target` can construct it.
pub struct ValidatedTargetRuntime<'a> {
    file_id_allocator: &'a dyn TargetFileIdAllocator,
    dfs: &'a TargetDfsAccess,
    dfs_write_hint: DfsWriteHint,
    build_options: &'a LegacyIngestFileBuildOptions,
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

    /// Returns the exact CSE builder inputs validated at startup.
    pub fn build_options(&self) -> &LegacyIngestFileBuildOptions {
        self.build_options
    }
}

/// Validates all stable target requirements before any allocator or DFS call.
pub fn preflight_target<'a>(
    contract: &TargetBuildContract,
    runtime: &'a TargetRuntimeAccess,
) -> Result<ValidatedTargetRuntime<'a>, PrepareExecutionError> {
    if contract.expected_cluster_id != runtime.actual_cluster_id {
        return Err(PrepareExecutionError::TargetMismatch {
            target: "target PD cluster ID",
        });
    }
    Ok(ValidatedTargetRuntime {
        file_id_allocator: runtime.file_id_allocator.as_ref(),
        dfs: &runtime.dfs,
        dfs_write_hint: contract.dfs_write_hint,
        build_options: &runtime.build_options,
    })
}

/// Publishes one frozen regular CSE SST and checks its remote size.
///
/// A failed PUT ends this Prepare attempt, even when the object may already
/// exist. The Store owns Prepare retries; the DFS client retains its own I/O
/// retries. Unconfirmed outputs are not deleted here.
pub async fn publish_sst(
    runtime: &ValidatedTargetRuntime<'_>,
    file_id: u64,
    data: Bytes,
) -> Result<(), PrepareExecutionError> {
    if file_id == 0 || data.is_empty() {
        return Err(PrepareExecutionError::invalid(
            "published SST must have a nonzero file ID and size",
        ));
    }
    let size = u64::try_from(data.len())
        .map_err(|_| PrepareExecutionError::invalid("published SST is too large"))?;
    runtime
        .dfs
        .output_store
        .put_sst(file_id, data, runtime.dfs_write_hint)
        .await
        .map_err(|error| match error {
            TargetStoreError::Classified(reason) => PrepareExecutionError::Classified {
                reason,
                operation: "publish target SST",
            },
            TargetStoreError::NotFound | TargetStoreError::Dependency => {
                PrepareExecutionError::Dependency {
                    operation: "publish target SST",
                }
            }
        })?;
    verify_sst_size(runtime, file_id, size).await
}

/// Verifies that a successfully published target SST has the expected size.
async fn verify_sst_size(
    runtime: &ValidatedTargetRuntime<'_>,
    file_id: u64,
    expected_size: u64,
) -> Result<(), PrepareExecutionError> {
    match runtime
        .dfs
        .output_store
        .size_sst(file_id, runtime.dfs_write_hint)
        .await
    {
        Ok(actual) if actual == expected_size => Ok(()),
        Ok(_) => Err(PrepareExecutionError::Corruption {
            object: "target SST",
            reason: "size does not match the published bytes",
        }),
        Err(TargetStoreError::NotFound) => Err(PrepareExecutionError::Corruption {
            object: "target SST",
            reason: "object is missing",
        }),
        Err(TargetStoreError::Classified(reason)) => Err(PrepareExecutionError::Classified {
            reason,
            operation: "read target SST size",
        }),
        Err(TargetStoreError::Dependency) => Err(PrepareExecutionError::Dependency {
            operation: "read target SST size",
        }),
    }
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
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum PutAction {
        PermissionDenied,
        Unavailable,
        Success,
        FailBeforeCommit,
        CommitThenFail,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum SizeAction {
        Actual,
        Value(u64),
        Dependency,
        NotFound,
        Classified(ErrorReason),
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    enum StoreEvent {
        PutSst {
            file_id: u64,
            data: Bytes,
            hint: DfsWriteHint,
        },
        SizeSst {
            file_id: u64,
            hint: DfsWriteHint,
        },
    }

    #[derive(Debug, Error)]
    #[error("scripted target-store failure")]
    struct ScriptedStoreFailure;

    #[derive(Default)]
    struct ScriptedStoreState {
        data: HashMap<u64, Bytes>,
        events: Vec<StoreEvent>,
        sst_put_actions: VecDeque<PutAction>,
        sst_size_actions: VecDeque<SizeAction>,
    }

    #[derive(Default)]
    struct ScriptedStore {
        state: Mutex<ScriptedStoreState>,
    }

    impl ScriptedStore {
        fn push_sst_put_actions(&self, actions: impl IntoIterator<Item = PutAction>) {
            self.state.lock().unwrap().sst_put_actions.extend(actions);
        }

        fn push_sst_size_actions(&self, actions: impl IntoIterator<Item = SizeAction>) {
            self.state.lock().unwrap().sst_size_actions.extend(actions);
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
            match state
                .sst_put_actions
                .pop_front()
                .unwrap_or(PutAction::Success)
            {
                PutAction::Unavailable => Err(TargetStoreError::Classified(
                    ErrorReason::DependencyUnavailable,
                )),
                PutAction::PermissionDenied => {
                    Err(TargetStoreError::Classified(ErrorReason::PermissionDenied))
                }
                PutAction::Success => {
                    state.data.insert(file_id, data);
                    Ok(())
                }
                PutAction::FailBeforeCommit => {
                    Err(TargetStoreError::dependency(ScriptedStoreFailure))
                }
                PutAction::CommitThenFail => {
                    state.data.insert(file_id, data);
                    Err(TargetStoreError::Classified(
                        ErrorReason::DependencyUnavailable,
                    ))
                }
            }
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
                SizeAction::Dependency => Err(TargetStoreError::dependency(ScriptedStoreFailure)),
                SizeAction::NotFound => Err(TargetStoreError::NotFound),
                SizeAction::Classified(reason) => Err(TargetStoreError::Classified(reason)),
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
                PrepareExecutionError::dependency(
                    "allocate scripted file ID",
                    InvalidFileIdAllocation,
                )
            })
        }
    }

    fn contract(cluster_id: u64) -> TargetBuildContract {
        TargetBuildContract::new(cluster_id, DfsWriteHint::new(42, 7).unwrap()).unwrap()
    }

    fn runtime(
        cluster_id: u64,
        store: Arc<ScriptedStore>,
        allocator: Arc<ScriptedAllocator>,
    ) -> TargetRuntimeAccess {
        TargetRuntimeAccess::new(
            cluster_id,
            allocator,
            TargetDfsAccess::new(store),
            regular_table_build_options(4096, 8 * 1024 * 1024, 1, ChecksumType::Crc32c).unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn test_build_options_reject_zero_sizes() {
        for (block_size, target_size) in [(0, 1), (1, 0)] {
            assert!(matches!(
                regular_table_build_options(block_size, target_size, 1, ChecksumType::Crc32c),
                Err(PrepareExecutionError::InvalidInput { .. })
            ));
        }
    }

    #[test]
    fn test_error_reporting_does_not_expose_dependency_details() {
        #[derive(Debug, Error)]
        #[error("sensitive endpoint and object key: secret/key")]
        struct SensitiveDependency;

        let prepare_error =
            PrepareExecutionError::dependency("publish target object", SensitiveDependency);
        let debug = format!("{prepare_error:?}");
        assert!(debug.contains("Dependency"));
        assert!(debug.contains("publish target object"));
        assert!(!debug.contains("sensitive"));
        assert!(!debug.contains("secret/key"));
        let display = prepare_error.to_string();
        assert!(!display.contains("sensitive"));
        assert!(!display.contains("secret/key"));
        assert!(std::error::Error::source(&prepare_error).is_none());

        let build_error =
            PrepareExecutionError::source_or_build("convert source SST", SensitiveDependency);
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

        let store = Arc::new(ScriptedStore::default());
        let allocator = Arc::new(ScriptedAllocator::new([101]));
        let target_runtime = runtime(8, store.clone(), allocator.clone());
        let error = preflight_target(&contract(7), &target_runtime).unwrap_err();
        assert!(matches!(
            error,
            PrepareExecutionError::TargetMismatch { .. }
        ));
        assert_untouched(&store, &allocator);
    }

    #[tokio::test]
    async fn test_publish_permission_denied_stops_without_readback_or_reupload() {
        let store = Arc::new(ScriptedStore::default());
        store.push_sst_put_actions([PutAction::PermissionDenied]);
        let target_runtime = runtime(8, store.clone(), Arc::new(ScriptedAllocator::new([101])));
        let binding = contract(8);
        let target = preflight_target(&binding, &target_runtime).unwrap();
        let error = publish_sst(&target, 7001, Bytes::from_static(b"sst"))
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            PrepareExecutionError::Classified {
                reason: ErrorReason::PermissionDenied,
                ..
            }
        ));
        assert_eq!(store.events().len(), 1);
    }

    #[tokio::test]
    async fn test_publish_sst_explicit_success_only_verifies_size() {
        let store = Arc::new(ScriptedStore::default());
        let allocator = Arc::new(ScriptedAllocator::new([101]));
        let target_runtime = runtime(8, store.clone(), allocator);
        let target = preflight_target(&contract(8), &target_runtime).unwrap();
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
                StoreEvent::SizeSst {
                    file_id: 7001,
                    hint: DfsWriteHint::new(42, 7).unwrap(),
                },
            ]
        );
    }

    #[tokio::test]
    async fn test_publish_sst_returns_put_error_without_confirmation_or_retry() {
        for action in [
            PutAction::Unavailable,
            PutAction::FailBeforeCommit,
            PutAction::CommitThenFail,
        ] {
            let store = Arc::new(ScriptedStore::default());
            store.push_sst_put_actions([action]);
            let target_runtime = runtime(8, store.clone(), Arc::new(ScriptedAllocator::new([101])));
            let target = preflight_target(&contract(8), &target_runtime).unwrap();
            let data = Bytes::from_static(b"regular-cse-sst");

            let error = publish_sst(&target, 7001, data.clone()).await.unwrap_err();

            if action == PutAction::FailBeforeCommit {
                assert!(matches!(error, PrepareExecutionError::Dependency { .. }));
            } else {
                assert!(matches!(
                    error,
                    PrepareExecutionError::Classified {
                        reason: ErrorReason::DependencyUnavailable,
                        ..
                    }
                ));
            }
            assert_eq!(
                store.state.lock().unwrap().data.contains_key(&7001),
                action == PutAction::CommitThenFail
            );
            assert_eq!(
                store.events(),
                [StoreEvent::PutSst {
                    file_id: 7001,
                    data,
                    hint: DfsWriteHint::new(42, 7).unwrap(),
                }]
            );
        }
    }

    #[tokio::test]
    async fn test_publish_sst_rejects_wrong_size() {
        let store = Arc::new(ScriptedStore::default());
        store.push_sst_size_actions([SizeAction::Value(999)]);
        let target_runtime = runtime(8, store, Arc::new(ScriptedAllocator::new([102])));
        let target = preflight_target(&contract(8), &target_runtime).unwrap();
        let error = publish_sst(&target, 7002, Bytes::from_static(b"expected"))
            .await
            .unwrap_err();
        assert!(matches!(error, PrepareExecutionError::Corruption { .. }));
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
        Size {
            file_id: u64,
            file_type: FileType,
            shard_id: u64,
            shard_ver: u64,
        },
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

        async fn read_file(&self, _file_id: u64, _opts: Options) -> dfs::Result<Bytes> {
            panic!("SST publication must not read back the object")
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
    }

    #[tokio::test]
    async fn test_dfs_adapter_uses_only_canonical_sst_api() {
        let dfs = Arc::new(RecordingDfs {
            prefix: "restore-target".to_owned(),
            storage_name: "target-bucket".to_owned(),
            sst_data: Bytes::from_static(b"sst"),
            events: Mutex::new(Vec::new()),
        });
        let access =
            TargetDfsAccess::from_dfs("target-bucket", "restore-target", dfs.clone()).unwrap();
        let hint = DfsWriteHint::new(42, 7).unwrap();
        access
            .output_store
            .put_sst(77, Bytes::from_static(b"sst"), hint)
            .await
            .unwrap();
        access.output_store.size_sst(77, hint).await.unwrap();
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
            DfsEvent::Size {
                file_type: FileType::Sst,
                shard_id: 42,
                shard_ver: 7,
                ..
            }
        ));
        assert_eq!(events.len(), 2);
    }

    #[test]
    fn test_dfs_access_rejects_prefix_or_storage_binding_mismatch() {
        for (prefix, storage_name) in [
            ("wrong-prefix", "target-bucket"),
            ("restore-target", "wrong-bucket"),
        ] {
            let dfs = Arc::new(RecordingDfs {
                prefix: prefix.to_owned(),
                storage_name: storage_name.to_owned(),
                sst_data: Bytes::from_static(b"sst"),
                events: Mutex::new(Vec::new()),
            });
            assert!(matches!(
                TargetDfsAccess::from_dfs("target-bucket", "restore-target", dfs.clone()),
                Err(PrepareExecutionError::TargetMismatch { .. })
            ));
            assert!(dfs.events.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn test_size_errors_keep_their_category_after_successful_put() {
        for action in [
            SizeAction::Dependency,
            SizeAction::NotFound,
            SizeAction::Classified(ErrorReason::PermissionDenied),
            SizeAction::Classified(ErrorReason::DependencyUnavailable),
        ] {
            let store = Arc::new(ScriptedStore::default());
            store.push_sst_size_actions([action]);
            let target_runtime = runtime(8, store.clone(), Arc::new(ScriptedAllocator::new([101])));
            let target = preflight_target(&contract(8), &target_runtime).unwrap();
            let error = publish_sst(&target, 7001, Bytes::from_static(b"regular-cse-sst"))
                .await
                .unwrap_err();
            match action {
                SizeAction::Dependency => {
                    assert!(matches!(error, PrepareExecutionError::Dependency { .. }))
                }
                SizeAction::NotFound => assert!(matches!(
                    error,
                    PrepareExecutionError::Corruption {
                        reason: "object is missing",
                        ..
                    }
                )),
                SizeAction::Classified(expected) => assert!(
                    matches!(error, PrepareExecutionError::Classified { reason, .. } if reason == expected)
                ),
                _ => unreachable!(),
            }
            assert_eq!(store.events().len(), 2);
            assert!(matches!(
                store.events()[1],
                StoreEvent::SizeSst { file_id: 7001, .. }
            ));
        }
    }
}
