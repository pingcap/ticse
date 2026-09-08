// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    fmt, fs,
    path::{Component, Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use kvengine::{
    dfs::{DFSConfig, Dfs},
    table::ChecksumType,
};
use kvproto::kvrpcpb::ApiVersion;
use pd_client::PdClient;
use rfstore::store::{
    PdIdAllocator,
    classic_restore::worker_protocol::{PrepareRequestDecodePolicy, PrepareTaskResult},
};
use sst_importer::SstImporter;
use tikv_util::time::Limiter;
use tokio::runtime::Handle;
use tokio_util::sync::CancellationToken;
use url::Url;

use super::{
    BuilderCompatibility, CompressionProfile, CseTableFormat, CseValueFormat, InternalChecksum,
    KvengineTargetFileIdAllocator, PrepareExecutionError, RegularTableBuildProfile,
    SegmentationAlgorithm, TargetBackend, TargetBuildContract, TargetEncryptionProfile,
    TargetNamespaceDescriptor, TargetRuntimeAccess, ValidatedPrepareTask, prepare_task,
    service::{
        ClassicRestoreConfig, ClassicRestoreService, ClassicRestoreServiceError,
        ClassicRestoreShutdownOutcome, PrepareTaskRunner,
    },
    target_store::{TargetDfsAccess, TargetStoreCapabilities, preflight_target},
};
use crate::metrics::CLASSIC_RESTORE_STAGING_CLEANUP_TOTAL;

const IMPORTER_V1_DIR: &str = "v1";
const IMPORTER_V2_DIR: &str = "v2";
const MAX_TARGET_IDENTITY_COMPONENT_BYTES: usize = 4 * 1024;

/// A redacted failure to construct or clean the production Prepare runtime.
///
/// Dependency errors are deliberately discarded at this boundary because they
/// can contain target credentials, endpoints, or local paths. The static
/// message is sufficient to identify the failed startup boundary.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct ClassicRestoreRuntimeInitError {
    safe_message: &'static str,
}

impl ClassicRestoreRuntimeInitError {
    fn invalid_config() -> Self {
        Self {
            safe_message: "invalid classic restore runtime configuration",
        }
    }

    fn staging() -> Self {
        Self {
            safe_message: "cannot prepare classic restore importer staging",
        }
    }

    fn importer() -> Self {
        Self {
            safe_message: "cannot create classic restore importer",
        }
    }

    fn target() -> Self {
        Self {
            safe_message: "cannot create classic restore target runtime",
        }
    }
}

impl fmt::Debug for ClassicRestoreRuntimeInitError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ClassicRestoreRuntimeInitError")
            .field("safe_message", &self.safe_message)
            .finish()
    }
}

impl fmt::Display for ClassicRestoreRuntimeInitError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.safe_message)
    }
}

impl std::error::Error for ClassicRestoreRuntimeInitError {}

/// Narrow process-lifecycle owner for the Classic Restore Prepare service.
///
/// The Worker startup layer sees only this bundle; importer selection, target
/// capabilities, and the runner trait remain private to `classic_restore`.
/// Field order is intentional: the service releases its runner clone before
/// this bundle releases the final process-owned clone.
pub(crate) struct ClassicRestoreRuntime {
    service: ClassicRestoreService,
    runner: Arc<ProductionPrepareTaskRunner>,
}

impl ClassicRestoreRuntime {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        config: &ClassicRestoreConfig,
        cluster_id: u64,
        pd: Arc<dyn PdClient>,
        dfs: Arc<dyn Dfs>,
        dfs_config: &DFSConfig,
        block_size: u64,
        compression_level: i32,
        checksum_type: ChecksumType,
        worker_runtime: Handle,
    ) -> Result<Self, ClassicRestoreRuntimeInitError> {
        let runner = Arc::new(ProductionPrepareTaskRunner::new(
            config,
            cluster_id,
            pd,
            dfs,
            dfs_config,
            block_size,
            compression_level,
            checksum_type,
        )?);
        let service = ClassicRestoreService::new(config, worker_runtime, runner.clone())
            .map_err(|_| ClassicRestoreRuntimeInitError::invalid_config())?;
        Ok(Self { service, runner })
    }

    pub(crate) fn source_capability(&self) -> PrepareRequestDecodePolicy {
        self.runner.source_capability()
    }

    pub(crate) async fn prepare(
        &self,
        task: ValidatedPrepareTask,
    ) -> Result<PrepareTaskResult, ClassicRestoreServiceError> {
        self.service.prepare(task).await
    }

    /// Synchronously closes admission and cancels current executions.
    ///
    /// Process shutdown invokes this before creating any fallible thread or
    /// timer runtime so failures in that orchestration cannot leave the HTTP
    /// service accepting new work.
    pub(crate) fn begin_shutdown(&self) {
        self.service.begin_shutdown();
    }

    /// Stops admission and waits up to `grace` for detached owners.
    ///
    /// A `TimedOut` result does not permit staging cleanup.
    pub(crate) async fn shutdown(&self, grace: Duration) -> ClassicRestoreShutdownOutcome {
        self.service.shutdown(grace).await
    }

    /// Sweeps importer staging after a `Drained` shutdown result.
    ///
    /// The caller must not invoke this after a timed-out shutdown because a
    /// detached execution may still be using the importer directories.
    pub(crate) fn cleanup_after_quiescence(&self) -> Result<(), ClassicRestoreRuntimeInitError> {
        self.service
            .ensure_quiescent_for_cleanup()
            .map_err(|_| ClassicRestoreRuntimeInitError::staging())?;
        self.runner.cleanup_after_quiescence()
    }
}

struct ClassicRestoreImporterSet {
    v1: Arc<SstImporter>,
    v2: Arc<SstImporter>,
}

impl ClassicRestoreImporterSet {
    fn new(staging: &OwnedStagingDirectories) -> Result<Self, ClassicRestoreRuntimeInitError> {
        let mut importer_config = sst_importer::Config::default();
        importer_config
            .validate()
            .map_err(|_| ClassicRestoreRuntimeInitError::importer())?;

        // Application-level at-rest encryption for importer staging remains a
        // release P0. The dedicated owner-only directories and crash sweep are
        // containment for the development pipeline, not an encryption claim.
        let v1 = Arc::new(
            SstImporter::new(&importer_config, &staging.v1, None, ApiVersion::V1)
                .map_err(|_| ClassicRestoreRuntimeInitError::importer())?,
        );
        let v2 = Arc::new(
            SstImporter::new(&importer_config, &staging.v2, None, ApiVersion::V2)
                .map_err(|_| ClassicRestoreRuntimeInitError::importer())?,
        );
        Ok(Self { v1, v2 })
    }

    fn select(&self, api_version: ApiVersion) -> Result<Arc<SstImporter>, PrepareExecutionError> {
        match api_version {
            ApiVersion::V1 => Ok(self.v1.clone()),
            ApiVersion::V2 => Ok(self.v2.clone()),
            ApiVersion::V1ttl | ApiVersion::V3 => Err(PrepareExecutionError::Unsupported {
                feature: "classic restore importer API version",
            }),
        }
    }
}

/// The only local directories owned by the Classic Restore Prepare service.
#[derive(Debug)]
struct OwnedStagingDirectories {
    v1: PathBuf,
    v2: PathBuf,
}

impl OwnedStagingDirectories {
    fn prepare(configured_root: &str) -> Result<Self, ClassicRestoreRuntimeInitError> {
        let result = Self::prepare_inner(configured_root);
        if result.is_ok() {
            CLASSIC_RESTORE_STAGING_CLEANUP_TOTAL.startup.ok.inc();
        } else {
            CLASSIC_RESTORE_STAGING_CLEANUP_TOTAL.startup.error.inc();
        }
        result
    }

    fn prepare_inner(configured_root: &str) -> Result<Self, ClassicRestoreRuntimeInitError> {
        let root = prepare_staging_root(Path::new(configured_root))?;
        let staging = Self {
            v1: root.join(IMPORTER_V1_DIR),
            v2: root.join(IMPORTER_V2_DIR),
        };

        // Inspect both children before deleting either. A bad v2 must not turn
        // a failed startup into a partial sweep of an otherwise valid v1.
        inspect_owned_child(&staging.v1)?;
        inspect_owned_child(&staging.v2)?;
        recreate_owned_child(&staging.v1)?;
        recreate_owned_child(&staging.v2)?;
        Ok(staging)
    }

    /// Removes only the exact owned children after the service proved that no
    /// Prepare execution can still access its importer. No Drop implementation
    /// performs this operation because Drop cannot prove quiescence.
    fn cleanup_after_quiescence(&self) -> Result<(), ClassicRestoreRuntimeInitError> {
        inspect_owned_child(&self.v1)?;
        inspect_owned_child(&self.v2)?;
        remove_owned_child(&self.v1)?;
        remove_owned_child(&self.v2)?;
        Ok(())
    }
}

fn prepare_staging_root(root: &Path) -> Result<PathBuf, ClassicRestoreRuntimeInitError> {
    if !root.is_absolute()
        || root.as_os_str().is_empty()
        || root
            .components()
            .any(|component| matches!(component, Component::CurDir | Component::ParentDir))
    {
        return Err(ClassicRestoreRuntimeInitError::invalid_config());
    }

    match fs::symlink_metadata(root) {
        Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_dir() => {
            return Err(ClassicRestoreRuntimeInitError::staging());
        }
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            create_staging_root(root)?;
        }
        Err(_) => return Err(ClassicRestoreRuntimeInitError::staging()),
    }

    // Re-check after creation to close the missing-path replacement window.
    let root_metadata =
        fs::symlink_metadata(root).map_err(|_| ClassicRestoreRuntimeInitError::staging())?;
    if root_metadata.file_type().is_symlink() || !root_metadata.is_dir() {
        return Err(ClassicRestoreRuntimeInitError::staging());
    }

    // Resolve ancestor symlinks once and operate on the resulting stable root.
    // The configured root itself was checked with symlink_metadata above.
    let canonical =
        fs::canonicalize(root).map_err(|_| ClassicRestoreRuntimeInitError::staging())?;
    if canonical == Path::new("/") {
        return Err(ClassicRestoreRuntimeInitError::invalid_config());
    }
    validate_owned_directory(&canonical)?;
    Ok(canonical)
}

fn inspect_owned_child(path: &Path) -> Result<(), ClassicRestoreRuntimeInitError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_dir() => {
            Err(ClassicRestoreRuntimeInitError::staging())
        }
        Ok(_) => validate_owned_directory(path),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(_) => Err(ClassicRestoreRuntimeInitError::staging()),
    }
}

#[cfg(unix)]
fn validate_owned_directory(path: &Path) -> Result<(), ClassicRestoreRuntimeInitError> {
    use std::os::unix::fs::MetadataExt;

    let metadata = fs::metadata(path).map_err(|_| ClassicRestoreRuntimeInitError::staging())?;
    // Group/world writers could replace an inspected child between preflight
    // and sweep. Reject such roots and children instead of trying to repair an
    // ownership boundary that belongs to the operator.
    if metadata.uid() != unsafe { libc::geteuid() } || metadata.mode() & 0o022 != 0 {
        return Err(ClassicRestoreRuntimeInitError::staging());
    }
    Ok(())
}

#[cfg(not(unix))]
fn validate_owned_directory(_path: &Path) -> Result<(), ClassicRestoreRuntimeInitError> {
    Ok(())
}

fn recreate_owned_child(path: &Path) -> Result<(), ClassicRestoreRuntimeInitError> {
    remove_owned_child(path)?;
    create_owned_child(path)?;
    set_owner_only(path)
}

#[cfg(unix)]
fn create_staging_root(path: &Path) -> Result<(), ClassicRestoreRuntimeInitError> {
    use std::os::unix::fs::DirBuilderExt;

    let mut builder = fs::DirBuilder::new();
    builder.recursive(true).mode(0o700);
    builder
        .create(path)
        .map_err(|_| ClassicRestoreRuntimeInitError::staging())
}

#[cfg(not(unix))]
fn create_staging_root(path: &Path) -> Result<(), ClassicRestoreRuntimeInitError> {
    fs::create_dir_all(path).map_err(|_| ClassicRestoreRuntimeInitError::staging())
}

#[cfg(unix)]
fn create_owned_child(path: &Path) -> Result<(), ClassicRestoreRuntimeInitError> {
    use std::os::unix::fs::DirBuilderExt;

    let mut builder = fs::DirBuilder::new();
    builder.mode(0o700);
    builder
        .create(path)
        .map_err(|_| ClassicRestoreRuntimeInitError::staging())
}

#[cfg(not(unix))]
fn create_owned_child(path: &Path) -> Result<(), ClassicRestoreRuntimeInitError> {
    fs::create_dir(path).map_err(|_| ClassicRestoreRuntimeInitError::staging())
}

fn remove_owned_child(path: &Path) -> Result<(), ClassicRestoreRuntimeInitError> {
    match fs::remove_dir_all(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(_) => Err(ClassicRestoreRuntimeInitError::staging()),
    }
}

#[cfg(unix)]
fn set_owner_only(path: &Path) -> Result<(), ClassicRestoreRuntimeInitError> {
    use std::os::unix::fs::PermissionsExt;

    let permissions = fs::Permissions::from_mode(0o700);
    fs::set_permissions(path, permissions).map_err(|_| ClassicRestoreRuntimeInitError::staging())
}

#[cfg(not(unix))]
fn set_owner_only(_path: &Path) -> Result<(), ClassicRestoreRuntimeInitError> {
    Ok(())
}

struct TargetRuntimeFactory {
    namespace: TargetNamespaceDescriptor,
    runtime: TargetRuntimeAccess,
    build_profile: RegularTableBuildProfile,
}

impl TargetRuntimeFactory {
    #[allow(clippy::too_many_arguments)]
    fn new(
        cluster_id: u64,
        pd: Arc<dyn PdClient>,
        dfs: Arc<dyn Dfs>,
        dfs_config: &DFSConfig,
        block_size: u64,
        target_sst_size: u64,
        compression_level: i32,
        checksum_type: ChecksumType,
    ) -> Result<Self, ClassicRestoreRuntimeInitError> {
        let pd_cluster_id = pd
            .get_cluster_id()
            .map_err(|_| ClassicRestoreRuntimeInitError::target())?;
        if cluster_id == 0 || pd_cluster_id != cluster_id || dfs_config.read_only {
            return Err(ClassicRestoreRuntimeInitError::invalid_config());
        }

        let namespace = target_namespace_from_config(dfs_config)?;
        let build_profile = RegularTableBuildProfile::new(
            BuilderCompatibility::V1,
            CseTableFormat::RegularV1,
            CseValueFormat::TxnV1,
            block_size,
            SegmentationAlgorithm::TargetSizeV1,
            target_sst_size,
            CompressionProfile::Zstd {
                level: compression_level,
            },
            internal_checksum(checksum_type),
        )
        .map_err(|_| ClassicRestoreRuntimeInitError::target())?;

        // Capability is granted only after the configured backend was
        // allowlisted and its secret-free identity was validated above.
        let target_dfs = TargetDfsAccess::from_dfs(
            namespace.clone(),
            TargetStoreCapabilities::prepare_v1(),
            dfs,
        )
        .map_err(|_| ClassicRestoreRuntimeInitError::target())?;
        let allocator = Arc::new(KvengineTargetFileIdAllocator::new(Arc::new(
            PdIdAllocator::new(pd),
        )));
        let runtime = TargetRuntimeAccess::new(cluster_id, allocator, target_dfs)
            .map_err(|_| ClassicRestoreRuntimeInitError::target())?;
        Ok(Self {
            namespace,
            runtime,
            build_profile,
        })
    }

    fn contract_for(
        &self,
        task: &ValidatedPrepareTask,
    ) -> Result<TargetBuildContract, PrepareExecutionError> {
        TargetBuildContract::new(
            task.target_cluster_id(),
            self.namespace.fingerprint(),
            self.namespace.layout_revision(),
            task.dfs_write_hint(),
            self.build_profile.clone(),
            TargetEncryptionProfile::Disabled,
        )
    }
}

fn target_namespace_from_config(
    config: &DFSConfig,
) -> Result<TargetNamespaceDescriptor, ClassicRestoreRuntimeInitError> {
    let backend = config.backend.to_ascii_lowercase();
    let (backend, endpoint_identity, storage_name) = match backend.as_str() {
        "s3" => {
            if config.allow_fallback_local
                || !valid_identity_component(&config.s3_bucket)
                || config.s3_endpoint.is_empty()
            {
                return Err(ClassicRestoreRuntimeInitError::invalid_config());
            }
            // The existing target S3 client expands an empty endpoint to an
            // HTTP AWS URL. Require an explicit, validated endpoint rather
            // than granting Stage 5 write capability to that plaintext
            // fallback.
            let endpoint_identity = normalize_http_endpoint(&config.s3_endpoint)?;
            (
                TargetBackend::S3,
                endpoint_identity,
                config.s3_bucket.clone(),
            )
        }
        "azure" => {
            let azure = &config.azure;
            if !valid_identity_component(&azure.account_name)
                || !valid_identity_component(&azure.container)
                || (!azure.connection_string.is_empty() && azure.endpoint.is_empty())
            {
                return Err(ClassicRestoreRuntimeInitError::invalid_config());
            }
            let endpoint_identity = if azure.endpoint.is_empty() {
                format!("azure-public/{}", azure.account_name)
            } else {
                format!(
                    "azure-custom/{}/{}",
                    normalize_http_endpoint(&azure.endpoint)?,
                    azure.account_name
                )
            };
            (
                TargetBackend::Azure,
                endpoint_identity,
                azure.container.clone(),
            )
        }
        _ => return Err(ClassicRestoreRuntimeInitError::invalid_config()),
    };

    TargetNamespaceDescriptor::new(
        backend,
        endpoint_identity,
        storage_name,
        config.prefix.clone(),
        super::TARGET_NAMESPACE_LAYOUT_REVISION_V1,
    )
    .map_err(|_| ClassicRestoreRuntimeInitError::target())
}

fn valid_identity_component(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_TARGET_IDENTITY_COMPONENT_BYTES
        && !value
            .bytes()
            .any(|byte| byte == 0 || byte.is_ascii_control())
}

fn normalize_http_endpoint(raw: &str) -> Result<String, ClassicRestoreRuntimeInitError> {
    // The current S3 transport selects TLS with a case-sensitive prefix
    // check. Accepting an uppercase scheme here and normalizing only the
    // descriptor would claim HTTPS while the actual client used HTTP.
    if !valid_identity_component(raw)
        || !(raw.starts_with("http://") || raw.starts_with("https://"))
    {
        return Err(ClassicRestoreRuntimeInitError::invalid_config());
    }
    let mut endpoint =
        Url::parse(raw).map_err(|_| ClassicRestoreRuntimeInitError::invalid_config())?;
    if !matches!(endpoint.scheme(), "http" | "https")
        || endpoint.host_str().is_none()
        || !endpoint.username().is_empty()
        || endpoint.password().is_some()
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
        || !matches!(endpoint.path(), "" | "/")
    {
        return Err(ClassicRestoreRuntimeInitError::invalid_config());
    }

    endpoint.set_path("");
    let mut normalized = endpoint.to_string();
    while normalized.ends_with('/') {
        normalized.pop();
    }
    Ok(normalized)
}

fn internal_checksum(checksum_type: ChecksumType) -> InternalChecksum {
    match checksum_type {
        ChecksumType::None => InternalChecksum::None,
        ChecksumType::Crc32c => InternalChecksum::Crc32c,
        ChecksumType::Crc32 => InternalChecksum::Crc32,
    }
}

/// Production adapter from validated TaskSpec values to the Stage 5 pipeline.
pub(super) struct ProductionPrepareTaskRunner {
    importers: ClassicRestoreImporterSet,
    target: TargetRuntimeFactory,
    source_limiter: Limiter,
    source_capability: PrepareRequestDecodePolicy,
    staging: OwnedStagingDirectories,
}

impl ProductionPrepareTaskRunner {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        config: &ClassicRestoreConfig,
        cluster_id: u64,
        pd: Arc<dyn PdClient>,
        dfs: Arc<dyn Dfs>,
        dfs_config: &DFSConfig,
        block_size: u64,
        compression_level: i32,
        checksum_type: ChecksumType,
    ) -> Result<Self, ClassicRestoreRuntimeInitError> {
        if !config.enabled {
            return Err(ClassicRestoreRuntimeInitError::invalid_config());
        }
        config
            .validate()
            .map_err(|_| ClassicRestoreRuntimeInitError::invalid_config())?;

        // Validate every trusted target input before the first destructive
        // staging operation. A target mismatch must leave stale staging intact
        // for diagnosis or a later valid startup sweep.
        let target = TargetRuntimeFactory::new(
            cluster_id,
            pd,
            dfs,
            dfs_config,
            block_size,
            config.target_sst_size.0,
            compression_level,
            checksum_type,
        )?;
        let staging = OwnedStagingDirectories::prepare(&config.staging_dir)?;
        let importers = ClassicRestoreImporterSet::new(&staging)?;
        let source_capability = if config.test_only_allow_local_source {
            PrepareRequestDecodePolicy::with_test_local_source()
        } else {
            PrepareRequestDecodePolicy::production()
        };
        Ok(Self {
            importers,
            target,
            source_limiter: Limiter::new(f64::INFINITY),
            source_capability,
            staging,
        })
    }

    pub(super) fn source_capability(&self) -> PrepareRequestDecodePolicy {
        self.source_capability
    }

    /// Cleans only the owned importer children. The caller must have closed
    /// admission and proved that every execution has stopped before calling.
    pub(super) fn cleanup_after_quiescence(&self) -> Result<(), ClassicRestoreRuntimeInitError> {
        self.staging.cleanup_after_quiescence()
    }

    fn contract_for(
        &self,
        task: &ValidatedPrepareTask,
    ) -> Result<TargetBuildContract, PrepareExecutionError> {
        self.target.contract_for(task)
    }
}

#[async_trait]
impl PrepareTaskRunner for ProductionPrepareTaskRunner {
    fn preflight(&self, task: &ValidatedPrepareTask) -> Result<(), PrepareExecutionError> {
        let contract = self.contract_for(task)?;
        preflight_target(&contract, &self.target.runtime).map(|_| ())
    }

    async fn run(
        &self,
        task: ValidatedPrepareTask,
        cancellation: CancellationToken,
    ) -> Result<PrepareTaskResult, PrepareExecutionError> {
        let importer = self.importers.select(task.api_version())?;
        let contract = self.contract_for(&task)?;
        prepare_task(
            importer,
            task.download_plan(),
            self.source_limiter.clone(),
            &contract,
            &self.target.runtime,
            &cancellation,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use std::{fs, sync::Arc};

    use kvengine::{dfs::DFSConfig, table::ChecksumType};
    use kvproto::kvrpcpb::ApiVersion;

    use super::{
        ClassicRestoreImporterSet, OwnedStagingDirectories, internal_checksum,
        normalize_http_endpoint, target_namespace_from_config,
    };

    #[test]
    fn test_staging_sweeps_owned_children_and_preserves_sibling() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("classic-restore");
        fs::create_dir_all(root.join("v1/stale/nested")).unwrap();
        fs::write(root.join("v1/stale/nested/file"), b"stale").unwrap();
        fs::create_dir_all(root.join("v2")).unwrap();
        fs::write(root.join("v2/stale"), b"stale").unwrap();
        fs::write(root.join("sibling"), b"keep").unwrap();

        let staging = OwnedStagingDirectories::prepare(root.to_str().unwrap()).unwrap();

        assert!(staging.v1.is_dir());
        assert!(staging.v2.is_dir());
        assert!(!staging.v1.join("stale").exists());
        assert!(!staging.v2.join("stale").exists());
        assert_eq!(fs::read(root.join("sibling")).unwrap(), b"keep");
    }

    #[cfg(unix)]
    #[test]
    fn test_staging_children_are_owner_only() {
        use std::os::unix::fs::PermissionsExt;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("classic-restore");
        let staging = OwnedStagingDirectories::prepare(root.to_str().unwrap()).unwrap();

        assert_eq!(
            fs::metadata(staging.v1).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            fs::metadata(staging.v2).unwrap().permissions().mode() & 0o777,
            0o700
        );
    }

    #[cfg(unix)]
    #[test]
    fn test_staging_rejects_group_writable_root_or_owned_child() {
        use std::os::unix::fs::PermissionsExt;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("classic-restore");
        fs::create_dir(&root).unwrap();
        fs::set_permissions(&root, fs::Permissions::from_mode(0o770)).unwrap();
        OwnedStagingDirectories::prepare(root.to_str().unwrap()).unwrap_err();

        fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
        fs::create_dir(root.join("v1")).unwrap();
        fs::set_permissions(root.join("v1"), fs::Permissions::from_mode(0o770)).unwrap();
        OwnedStagingDirectories::prepare(root.to_str().unwrap()).unwrap_err();
    }

    #[cfg(unix)]
    #[test]
    fn test_staging_preflights_both_children_before_sweep() {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("classic-restore");
        fs::create_dir_all(root.join("v1")).unwrap();
        fs::write(root.join("v1/stale"), b"keep-on-error").unwrap();
        fs::create_dir_all(root.join("outside")).unwrap();
        symlink(root.join("outside"), root.join("v2")).unwrap();

        OwnedStagingDirectories::prepare(root.to_str().unwrap()).unwrap_err();
        assert_eq!(fs::read(root.join("v1/stale")).unwrap(), b"keep-on-error");
        assert!(root.join("outside").is_dir());
    }

    #[cfg(unix)]
    #[test]
    fn test_staging_rejects_symlink_root() {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir().unwrap();
        let outside = temp.path().join("outside");
        let root = temp.path().join("classic-restore");
        fs::create_dir(&outside).unwrap();
        symlink(&outside, &root).unwrap();

        OwnedStagingDirectories::prepare(root.to_str().unwrap()).unwrap_err();
        assert!(outside.is_dir());
    }

    #[test]
    fn test_staging_rejects_root_and_parent_components() {
        OwnedStagingDirectories::prepare("/").unwrap_err();

        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("child").join("..");
        OwnedStagingDirectories::prepare(path.to_str().unwrap()).unwrap_err();
    }

    #[test]
    fn test_cleanup_after_quiescence_removes_only_owned_children() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("classic-restore");
        let staging = OwnedStagingDirectories::prepare(root.to_str().unwrap()).unwrap();
        fs::write(root.join("sibling"), b"keep").unwrap();

        staging.cleanup_after_quiescence().unwrap();

        assert!(!root.join("v1").exists());
        assert!(!root.join("v2").exists());
        assert_eq!(fs::read(root.join("sibling")).unwrap(), b"keep");
    }

    #[test]
    fn test_importer_set_selects_isolated_api_versions() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("classic-restore");
        let staging = OwnedStagingDirectories::prepare(root.to_str().unwrap()).unwrap();
        let importers = ClassicRestoreImporterSet::new(&staging).unwrap();

        let v1 = importers.select(ApiVersion::V1).unwrap();
        let v2 = importers.select(ApiVersion::V2).unwrap();
        assert!(Arc::ptr_eq(&v1, &importers.v1));
        assert!(Arc::ptr_eq(&v2, &importers.v2));
        assert!(!Arc::ptr_eq(&v1, &v2));
        importers.select(ApiVersion::V1ttl).err().unwrap();
        importers.select(ApiVersion::V3).err().unwrap();
    }

    #[test]
    fn test_normalize_target_endpoint() {
        assert_eq!(
            normalize_http_endpoint("http://EXAMPLE.COM:9000/").unwrap(),
            "http://example.com:9000"
        );
        for endpoint in [
            "HTTPS://example.com",
            "ftp://example.com",
            "http://user@example.com",
            "http://example.com/base",
            "http://example.com?signature=secret",
            "http://example.com#fragment",
        ] {
            assert!(
                normalize_http_endpoint(endpoint).is_err(),
                "unexpectedly accepted endpoint: {}",
                endpoint
            );
        }
    }

    fn s3_config() -> DFSConfig {
        DFSConfig {
            backend: "s3".to_owned(),
            s3_endpoint: "http://minio.example:9000".to_owned(),
            s3_bucket: "target-bucket".to_owned(),
            s3_region: "us-east-1".to_owned(),
            prefix: "target-prefix".to_owned(),
            allow_fallback_local: false,
            ..DFSConfig::default()
        }
    }

    #[test]
    fn test_s3_target_namespace_is_normalized_and_fail_closed() {
        let expected = target_namespace_from_config(&s3_config()).unwrap();
        let mut equivalent = s3_config();
        equivalent.s3_endpoint = "http://MINIO.EXAMPLE:9000/".to_owned();
        let actual = target_namespace_from_config(&equivalent).unwrap();
        assert_eq!(actual.fingerprint(), expected.fingerprint());

        let mut config = s3_config();
        config.allow_fallback_local = true;
        target_namespace_from_config(&config).unwrap_err();
        let mut config = s3_config();
        config.backend = "s3-typo".to_owned();
        target_namespace_from_config(&config).unwrap_err();
        let mut config = s3_config();
        config.s3_bucket.clear();
        target_namespace_from_config(&config).unwrap_err();
        let mut config = s3_config();
        config.s3_endpoint.clear();
        target_namespace_from_config(&config).unwrap_err();
    }

    #[test]
    fn test_azure_target_requires_explicit_account_identity() {
        let mut config = DFSConfig::default();
        config.backend = "azure".to_owned();
        config.prefix = "target-prefix".to_owned();
        config.azure.container = "target-container".to_owned();
        config.azure.connection_string = "secret-connection-string".to_owned();
        target_namespace_from_config(&config).unwrap_err();

        config.azure.account_name = "target-account".to_owned();
        target_namespace_from_config(&config).unwrap_err();

        config.azure.endpoint = "https://target-account.example".to_owned();
        target_namespace_from_config(&config).unwrap();
    }

    #[test]
    fn test_internal_checksum_mapping_is_exact() {
        assert_eq!(
            internal_checksum(ChecksumType::None),
            super::InternalChecksum::None
        );
        assert_eq!(
            internal_checksum(ChecksumType::Crc32c),
            super::InternalChecksum::Crc32c
        );
        assert_eq!(
            internal_checksum(ChecksumType::Crc32),
            super::InternalChecksum::Crc32
        );
    }
}
