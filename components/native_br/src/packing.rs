// Copyright 2026 PingCAP, Inc.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fmt::Display,
    mem,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use chrono::Utc;
use cloud_encryption::{EncryptionMethod, KeyspaceEncryptionConfig, MasterKey};
use futures::{TryStreamExt, stream::FuturesUnordered};
use kvengine::{
    IdAllocator, TXN_FILE_REF,
    dfs::{DFSConfig, Dfs, FileType, OverlaidFs, new_dfs_from_config},
    util::TxnFileRefPropertyHelper,
};
use kvenginepb::{ChangeSet, FileRef, PackedBackup};
use pd_client::{
    PdClient,
    pd_control::{KeyspaceMeta, PdControl},
};
use protobuf::Message;
use regex::Regex;
use rfenginepb::ClusterBackupMeta;
use rfstore::store::PdIdAllocator;
use security::SecurityConfig;
use tempfile::{Builder as TempDirBuilder, TempDir};
use tikv_util::{box_err, box_try, config::ReadableSize, error, info, time::Instant, warn};
use tokio::runtime::RuntimeFlavor;
use txn_types::TimeStamp;
use uuid::Uuid;

use self::offline_pd::OfflinePd;
use crate::{
    Result,
    archive::ArchiveReader,
    backup::packed_backup_prefixed,
    common::create_pd_client,
    error::Error,
    limiter::{ByteLimiter, TABLE_SIZE_MULTIPLIER},
    lock::LockResolver,
    restore::RestoreConfig,
    restore_keyspace::{
        self, BackupCluster, BackupClusterOptions, ReportRestoreStepTrait, RestoredKeyspace,
        load_norm_backup_meta,
    },
};

const WORKING_PATH_PREFIX: &str = "pack";

const PHASE_SELECT_KEYSPACES: &str = "select_keyspaces";
const PHASE_BUILD_SHARED_BASELINE: &str = "build_shared_baseline";
const PHASE_RESET_KEYSPACE: &str = "reset_keyspace";
const PHASE_RESOLVE_LOCKS: &str = "resolve_locks";
const PHASE_FLUSH_SHARDS: &str = "flush_shards";
const PHASE_BUILD_MANIFEST: &str = "build_manifest";
const PHASE_PUBLISH_MANIFEST: &str = "publish_manifest";

const DEFAULT_UNKNOWN_FILE_SIZE_BYTES: u64 = 1024 * 1024; // 1MiB
const PACK_ID_TIME_FORMAT: &str = "%Y%m%dT%H%M%S%.9fZ";

fn elapsed_ms(start: &Instant) -> u64 {
    start
        .saturating_elapsed()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

fn format_pack_id(now: chrono::DateTime<Utc>, random: u64) -> String {
    format!("{}-{random:016x}", now.format(PACK_ID_TIME_FORMAT))
}

fn new_pack_id() -> String {
    format_pack_id(Utc::now(), rand::random())
}

fn resolve_pack_id(use_id: Option<&str>) -> Result<(String, bool)> {
    let Some(pack_id) = use_id else {
        return Ok((new_pack_id(), false));
    };
    if pack_id.is_empty()
        || !pack_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    {
        return Err(Error::Incompatible(format!(
            "invalid pack ID {pack_id:?}: expected one non-empty object-key segment"
        )));
    }
    Ok((pack_id.to_owned(), true))
}

fn packed_batch_path(prefix: &str, backup_name: &str, pack_id: &str) -> String {
    packed_backup_prefixed(prefix, &format!("native/{backup_name}/{pack_id}"))
}

fn packed_meta_prefix(prefix: &str, backup_name: &str, pack_id: &str) -> String {
    format!("{}/meta/", packed_batch_path(prefix, backup_name, pack_id))
}

fn packed_meta_path(prefix: &str, backup_name: &str, pack_id: &str, keyspace: &str) -> String {
    format!(
        "{}{keyspace}.packed.meta",
        packed_meta_prefix(prefix, backup_name, pack_id)
    )
}

fn list_completed_meta_paths(
    dfs: &dyn Dfs,
    backup_name: &str,
    pack_id: &str,
) -> Result<HashSet<String>> {
    // `Dfs::list_objects` prepends its configured DFS prefix. Supplying only
    // the path below that prefix keeps the listing scoped to this pack's
    // manifests and excludes both `new_tables/` and other pack IDs.
    let meta_prefix = packed_meta_prefix("", backup_name, pack_id)
        .trim_start_matches('/')
        .to_owned();
    let mut start_after = String::new();
    let mut completed = HashSet::new();
    loop {
        let (objects, next_start_after) = dfs
            .list_objects(&start_after, Some(&meta_prefix), None)
            .map_err(|err| {
                Error::Other(box_err!(
                    "list checkpoint manifests under {} failed: {}",
                    meta_prefix,
                    err
                ))
            })?;
        completed.extend(objects.into_iter().map(|object| object.key));
        let Some(next_start_after) = next_start_after else {
            break;
        };
        if next_start_after == start_after {
            return Err(Error::Other(box_err!(
                "list checkpoint manifests under {} did not advance",
                meta_prefix
            )));
        }
        start_after = next_start_after;
    }
    info!("pack backup checkpoint listed";
        "pack_id" => pack_id,
        "backup_name" => backup_name,
        "meta_prefix" => meta_prefix,
        "completed_meta_count" => completed.len(),
    );
    Ok(completed)
}

fn build_file_size_map(packed: &PackedBackup) -> HashMap<u64, u64> {
    let mut sizes = HashMap::new();
    for cs in packed.get_shards() {
        if !cs.has_snapshot() {
            continue;
        }
        let snap = cs.get_snapshot();

        for l0 in snap.get_l0_creates() {
            sizes.insert(l0.id, l0.size as u64);
        }
        for table in snap.get_table_creates() {
            let size = (table.meta_offset as f64 * TABLE_SIZE_MULTIPLIER) as u64;
            if size > 0 {
                sizes.insert(table.id, size);
            }
        }
        for blob in snap.get_blob_creates() {
            let size = blob.meta_offset as u64;
            if size > 0 {
                sizes.insert(blob.id, size);
            }
        }
        for col in snap.get_columnar_creates() {
            let size = (col.meta_offset as f64 * TABLE_SIZE_MULTIPLIER) as u64;
            if size > 0 {
                sizes.insert(col.id, size);
            }
        }
        for vec_idx in snap.get_vector_indexes() {
            for vfile in vec_idx.get_files() {
                let size = (vfile.meta_offset as f64 * TABLE_SIZE_MULTIPLIER) as u64;
                if size > 0 {
                    sizes.insert(vfile.id, size);
                }
            }
        }

        // TODO: Schema and TxnChunk files are not in the size map, so they
        // fall back to DEFAULT_UNKNOWN_FILE_SIZE_BYTES (1 MiB) at rate-limit
        // time. Schema files are typically ~360 KB so the default is
        // conservative enough; TxnChunk files may be larger depending on
        // TiDB-side txn_chunk_max_size config. To get accurate sizes,
        // either add a DFS::size_by_key() method, or store chunk size in
        // the backup metadata.
    }
    sizes
}

pub struct PackContext {
    dfs: Arc<OverlaidFs>,

    pack_id: String,
    backup_name: String,
    pack_start: Instant,
    cluster_backup: ClusterBackupMeta,
    cluster: BackupCluster,
    keyspace_metas: Vec<KeyspaceMeta>,
    reporter: Arc<dyn ReportPackBackupStepTrait>,

    _temp_dir: Option<TempDir>,
}

struct PackContextBuild {
    context: Option<PackContext>,
    batch_prefix: String,
    skipped_keyspaces: Vec<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct PackConfig {
    pub pd_config: pd_client::Config,
    pub dfs: DFSConfig,
    pub security: SecurityConfig,

    pub data_dir: Option<PathBuf>,
    pub backup_name: String,

    #[serde(default)]
    pub keyspace_name: String,
    #[serde(default)]
    pub keyspace_name_like: Option<String>,
    pub offline: bool,

    /// An existing pack ID whose published manifests should be treated as
    /// checkpoints by `pack_backups_with_cfg`.
    #[serde(skip)]
    pub use_id: Option<String>,
}

enum PackKeyspaceSelector {
    Exact(String),
    Like { pattern: String, regex: Regex },
}

impl PackKeyspaceSelector {
    fn from_config(config: &PackConfig) -> Result<Self> {
        match (
            config.keyspace_name.is_empty(),
            config.keyspace_name_like.as_deref(),
        ) {
            (false, None) => Ok(Self::Exact(config.keyspace_name.clone())),
            (true, Some(pattern)) if !pattern.is_empty() => Ok(Self::Like {
                pattern: pattern.to_owned(),
                regex: Regex::new(pattern).map_err(|err| {
                    Error::Incompatible(format!(
                        "invalid keyspace-name-like regexp {pattern:?}: {err}"
                    ))
                })?,
            }),
            (true, Some(_)) => Err(Error::Incompatible(
                "keyspace-name-like must not be empty".to_owned(),
            )),
            (false, Some(_)) => Err(Error::Incompatible(
                "keyspace-name and keyspace-name-like are mutually exclusive".to_owned(),
            )),
            (true, None) => Err(Error::Incompatible(
                "one of keyspace-name and keyspace-name-like is required".to_owned(),
            )),
        }
    }

    fn matches(&self, keyspace: &KeyspaceMeta) -> bool {
        match self {
            Self::Exact(name) => keyspace.name == *name,
            Self::Like { regex, .. } => regex.is_match(&keyspace.name),
        }
    }

    fn description(&self) -> &str {
        match self {
            Self::Exact(name) => name,
            Self::Like { pattern, .. } => pattern,
        }
    }
}

pub struct PackedBackupMeta {
    pub copyable_path: String,
    pub packed_content: PackedBackup,
}

/// The result of one new or resumed batch pack invocation.
pub struct PackedBackupBatch {
    /// Storage-qualified prefix containing this batch's `meta/` and
    /// `new_tables/` objects.
    pub batch_prefix: String,
    /// Manifests published by this invocation, in selector order.
    pub keyspaces: Vec<PackedBackupMeta>,
    /// Selected keyspaces skipped because their manifests already existed.
    pub skipped_keyspaces: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub enum PackBackupStep {
    CreateAdHocKvEngine,
    ResolveLock,
    FlushShard,
    CreateMeta,
}

pub struct NoopReporter;

pub trait ReportPackBackupStepTrait: Send + Sync + 'static {
    fn report_step(&self, _step: PackBackupStep) {}
}

impl ReportPackBackupStepTrait for NoopReporter {}

/// Packs selected keyspaces, skipping published manifests when `use_id` is
/// configured. The returned `keyspaces` contains only manifests published by
/// this invocation.
pub fn pack_backups_with_cfg(
    reporter: Arc<dyn ReportPackBackupStepTrait>,
    cfg: PackConfig,
) -> Result<PackedBackupBatch> {
    let (pack_id, use_checkpoint) = resolve_pack_id(cfg.use_id.as_deref())?;
    let pack_start = Instant::now();
    let (selector_type, selector) = match cfg.keyspace_name_like.as_deref() {
        Some(pattern) => ("regexp", pattern),
        None => ("exact", cfg.keyspace_name.as_str()),
    };
    info!("pack backup started";
        "pack_id" => pack_id.as_str(),
        "backup_name" => cfg.backup_name.as_str(),
        "selector_type" => selector_type,
        "selector" => selector,
        "offline" => cfg.offline,
        "dfs_backend" => cfg.dfs.backend.as_str(),
        "dfs_bucket" => cfg.dfs.s3_bucket.as_str(),
        "dfs_prefix" => cfg.dfs.prefix.as_str(),
    );
    // `ctx.execute` contains `load_tables_by_id` which is blocking.
    // If execute it in the dfs runtime, it may block the whole dfs runtime
    // which finally sticks the whole procedure.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let build = match PackContext::create_from_config_impl(
        &cfg,
        reporter,
        pack_id.clone(),
        pack_start,
        use_checkpoint,
    ) {
        Ok(build) => build,
        Err(err) => {
            error!("pack backup finished";
                "pack_id" => pack_id.as_str(),
                "backup_name" => cfg.backup_name.as_str(),
                "status" => "error",
                "completed_keyspaces" => 0,
                "total_elapsed_ms" => elapsed_ms(&pack_start),
                "error" => %err,
            );
            return Err(err);
        }
    };

    let PackContextBuild {
        context,
        batch_prefix,
        skipped_keyspaces,
    } = build;
    let keyspaces = match context {
        Some(mut ctx) => runtime
            .block_on(ctx.execute_batch(&cfg.backup_name))?
            .into_iter()
            .map(|(copyable_path, packed_content)| PackedBackupMeta {
                copyable_path,
                packed_content,
            })
            .collect(),
        None => {
            info!("pack backup finished";
                "pack_id" => pack_id.as_str(),
                "backup_name" => cfg.backup_name.as_str(),
                "status" => "success",
                "completed_keyspaces" => 0,
                "skipped_keyspaces" => skipped_keyspaces.len(),
                "total_elapsed_ms" => elapsed_ms(&pack_start),
            );
            Vec::new()
        }
    };
    Ok(PackedBackupBatch {
        batch_prefix,
        keyspaces,
        skipped_keyspaces,
    })
}

pub struct PackEnv {
    pub pd_client: Arc<dyn PdClient>,
    pub dfs: Arc<dyn Dfs>,
    pub tmpfs: Arc<dyn Dfs>,
    pub offline: bool,

    pub work_path: PathBuf,
    pub _temp_dir: Option<TempDir>,

    pub restore_conf: RestoreConfig,
    pub reporter: Arc<dyn ReportPackBackupStepTrait>,
}

pub fn maybe_block_in_place<T>(f: impl FnOnce() -> T) -> T {
    if let Ok(hnd) = tokio::runtime::Handle::try_current() {
        if hnd.runtime_flavor() == RuntimeFlavor::MultiThread {
            return tokio::task::block_in_place(f);
        }
    }
    f()
}

fn select_keyspaces(
    selector: &PackKeyspaceSelector,
    candidates: impl IntoIterator<Item = KeyspaceMeta>,
) -> Result<Vec<KeyspaceMeta>> {
    let mut selected = candidates
        .into_iter()
        .filter(|keyspace| selector.matches(keyspace))
        .collect::<Vec<_>>();
    selected.sort_by(|a, b| a.id.cmp(&b.id).then_with(|| a.name.cmp(&b.name)));
    selected.dedup_by_key(|keyspace| keyspace.id);
    if selected.is_empty() {
        return Err(Error::Incompatible(format!(
            "no keyspace matches selector {:?}",
            selector.description()
        )));
    }
    Ok(selected)
}

async fn list_keyspaces(pd_control: &PdControl) -> Result<Vec<KeyspaceMeta>> {
    const PAGE_SIZE: usize = 1000;

    let mut keyspaces = Vec::new();
    let mut next_page_token = None;
    loop {
        let page = pd_control
            .list_keyspaces(Some(PAGE_SIZE), next_page_token.take())
            .await?;
        let next = page.next_page_token;
        keyspaces.extend(page.keyspaces);
        if next.is_empty() {
            break;
        }
        next_page_token = Some(next);
    }
    Ok(keyspaces)
}

fn verify_packable_encryption(
    keyspace: &KeyspaceMeta,
    encryption: &KeyspaceEncryptionConfig,
) -> Result<()> {
    let method = encryption.intended_encryption_method().map_err(|err| {
        Error::Incompatible(format!(
            "invalid encryption config for keyspace {}: {}",
            keyspace.name, err
        ))
    })?;
    if method == Some(EncryptionMethod::Metadata) {
        return Err(Error::Incompatible(format!(
            "Keyspace {} uses metadata encryption hence cannot be packed for now.",
            keyspace.name
        )));
    }
    Ok(())
}

impl PackContext {
    pub fn overlay_fs(&self) -> &OverlaidFs {
        &self.dfs
    }

    fn packed_backup_path(&self, backup_name: &str, keyspace_meta: &KeyspaceMeta) -> String {
        packed_meta_path(
            &self.dfs.base_fs().get_prefix(),
            backup_name,
            &self.pack_id,
            &keyspace_meta.name,
        )
    }

    pub fn create_from_config(config: &PackConfig) -> Result<Self> {
        let build = Self::create_from_config_impl(
            config,
            Arc::new(NoopReporter),
            new_pack_id(),
            Instant::now(),
            false,
        )?;
        build.context.ok_or_else(|| {
            Error::Incompatible("pack context has no unprocessed keyspaces".to_owned())
        })
    }

    fn create_from_config_impl(
        config: &PackConfig,
        reporter: Arc<dyn ReportPackBackupStepTrait>,
        pack_id: String,
        pack_start: Instant,
        use_checkpoint: bool,
    ) -> Result<PackContextBuild> {
        let phase_start = Instant::now();
        info!("pack backup phase started";
            "pack_id" => pack_id.as_str(),
            "backup_name" => config.backup_name.as_str(),
            "phase" => PHASE_SELECT_KEYSPACES,
        );
        let selection = (|| {
            let selector = PackKeyspaceSelector::from_config(config)?;
            let dfs = new_dfs_from_config(config.dfs.clone());
            let hnd = dfs.get_runtime().handle();
            let completed_meta_paths = if use_checkpoint {
                list_completed_meta_paths(dfs.as_ref(), &config.backup_name, &pack_id)?
            } else {
                HashSet::new()
            };

            let (backup_meta, archive_reader) =
                load_norm_backup_meta(dfs.clone(), &config.backup_name)?;
            let (pd_client, mut keyspace_metas) = if config.offline {
                let pd_client = hnd.block_on(OfflinePd::new(
                    backup_meta.cluster_id,
                    backup_meta.keyspace_meta.clone(),
                ))?;
                let keyspaces = match &selector {
                    PackKeyspaceSelector::Exact(name) => {
                        let mut meta = KeyspaceMeta::default();
                        meta.name = name.clone();
                        meta.id = pd_client.keyspace_id(name)?;
                        vec![meta]
                    }
                    PackKeyspaceSelector::Like { .. } => {
                        pd_client.get_all_keyspaces()?.into_values().collect()
                    }
                };
                let keyspace_metas = select_keyspaces(&selector, keyspaces)?;
                (Arc::new(pd_client) as Arc<dyn PdClient>, keyspace_metas)
            } else {
                let pd_client = Arc::new(create_pd_client(&config.security, &config.pd_config))
                    as Arc<dyn PdClient>;
                let pd_ctl =
                    PdControl::new(config.pd_config.clone(), pd_client.get_security_mgr())?;
                let keyspaces = match &selector {
                    PackKeyspaceSelector::Exact(name) => {
                        vec![hnd.block_on(pd_ctl.get_keyspace_by_name(name))?]
                    }
                    PackKeyspaceSelector::Like { .. } => hnd.block_on(list_keyspaces(&pd_ctl))?,
                };
                let keyspace_metas = select_keyspaces(&selector, keyspaces)?;
                (pd_client, keyspace_metas)
            };

            let dfs_prefix = dfs.get_prefix();
            let mut skipped_keyspaces = Vec::new();
            keyspace_metas.retain(|keyspace_meta| {
                let completed = completed_meta_paths.contains(&packed_meta_path(
                    &dfs_prefix,
                    &config.backup_name,
                    &pack_id,
                    &keyspace_meta.name,
                ));
                if completed {
                    skipped_keyspaces.push(keyspace_meta.name.clone());
                }
                !completed
            });

            if !config.offline {
                for keyspace_meta in &keyspace_metas {
                    let enc = pd_client.get_keyspace_encryption(keyspace_meta.id)?;
                    verify_packable_encryption(keyspace_meta, &enc)?;
                }
            }
            Result::Ok((
                dfs,
                backup_meta,
                archive_reader,
                pd_client,
                keyspace_metas,
                skipped_keyspaces,
            ))
        })();
        let (dfs, backup_meta, archive_reader, pd_client, keyspace_metas, skipped_keyspaces) =
            match selection {
                Ok(selected) => selected,
                Err(err) => {
                    error!("pack backup phase finished";
                        "pack_id" => pack_id.as_str(),
                        "backup_name" => config.backup_name.as_str(),
                        "phase" => PHASE_SELECT_KEYSPACES,
                        "status" => "error",
                        "elapsed_ms" => elapsed_ms(&phase_start),
                        "error" => %err,
                    );
                    return Err(err);
                }
            };
        info!("pack backup phase finished";
            "pack_id" => pack_id.as_str(),
            "backup_name" => config.backup_name.as_str(),
            "phase" => PHASE_SELECT_KEYSPACES,
            "status" => "success",
            "elapsed_ms" => elapsed_ms(&phase_start),
            "keyspace_total" => keyspace_metas.len() + skipped_keyspaces.len(),
            "remaining_keyspaces" => keyspace_metas.len(),
            "skipped_keyspaces" => skipped_keyspaces.len(),
        );

        let batch_prefix = format!(
            "{}/{}/",
            dfs.get_storage_name(),
            packed_batch_path(&dfs.get_prefix(), &config.backup_name, &pack_id)
        );
        if keyspace_metas.is_empty() {
            return Ok(PackContextBuild {
                context: None,
                batch_prefix,
                skipped_keyspaces,
            });
        }

        let (work_path, _temp_dir) = match &config.data_dir {
            Some(path) => (path.clone(), None),
            None => {
                let dir = box_try!(TempDirBuilder::new().prefix(WORKING_PATH_PREFIX).tempdir());
                (dir.path().to_owned(), Some(dir))
            }
        };
        let restore_conf = RestoreConfig {
            security: config.security.clone(),
            ..Default::default()
        };

        let mut tmpfs_config = config.dfs.clone();
        tmpfs_config.prefix = format!(
            "{}/new_tables",
            packed_batch_path(&tmpfs_config.prefix, &config.backup_name, &pack_id)
        );
        let tmpfs = new_dfs_from_config(tmpfs_config);

        let env = PackEnv {
            pd_client,
            dfs,
            tmpfs,
            work_path,
            offline: config.offline,
            _temp_dir,
            restore_conf,
            reporter,
        };
        let context = Self::create_from_env_for_keyspaces_with_context(
            env,
            backup_meta,
            archive_reader,
            keyspace_metas,
            pack_id,
            config.backup_name.clone(),
            pack_start,
        )?;
        Ok(PackContextBuild {
            context: Some(context),
            batch_prefix,
            skipped_keyspaces,
        })
    }

    pub fn create_from_env(
        env: PackEnv,
        backup_meta: ClusterBackupMeta,
        archive_reader: Option<ArchiveReader>,
        keyspace_meta: KeyspaceMeta,
    ) -> Result<Self> {
        Self::create_from_env_for_keyspaces(env, backup_meta, archive_reader, vec![keyspace_meta])
    }

    /// Creates one pack context that restores the shared rfengine baseline for
    /// all selected keyspaces and processes their mutable KV state serially.
    pub fn create_from_env_for_keyspaces(
        env: PackEnv,
        backup_meta: ClusterBackupMeta,
        archive_reader: Option<ArchiveReader>,
        keyspace_metas: Vec<KeyspaceMeta>,
    ) -> Result<Self> {
        Self::create_from_env_for_keyspaces_with_context(
            env,
            backup_meta,
            archive_reader,
            keyspace_metas,
            new_pack_id(),
            String::new(),
            Instant::now(),
        )
    }

    fn create_from_env_for_keyspaces_with_context(
        env: PackEnv,
        backup_meta: ClusterBackupMeta,
        archive_reader: Option<ArchiveReader>,
        mut keyspace_metas: Vec<KeyspaceMeta>,
        pack_id: String,
        backup_name: String,
        pack_start: Instant,
    ) -> Result<Self> {
        keyspace_metas.sort_by(|a, b| a.id.cmp(&b.id).then_with(|| a.name.cmp(&b.name)));
        keyspace_metas.dedup_by_key(|keyspace| keyspace.id);
        let Some(first_keyspace) = keyspace_metas.first() else {
            return Err(Error::Incompatible(
                "batch pack requires at least one keyspace".to_owned(),
            ));
        };
        env.reporter
            .report_step(PackBackupStep::CreateAdHocKvEngine);
        let phase_start = Instant::now();
        info!("pack backup phase started";
            "pack_id" => pack_id.as_str(),
            "backup_name" => backup_name.as_str(),
            "phase" => PHASE_BUILD_SHARED_BASELINE,
            "keyspace_total" => keyspace_metas.len(),
        );
        let cluster_id = match env.pd_client.get_cluster_id() {
            Ok(cluster_id) => cluster_id,
            Err(err) => {
                error!("pack backup phase finished";
                    "pack_id" => pack_id.as_str(),
                    "backup_name" => backup_name.as_str(),
                    "phase" => PHASE_BUILD_SHARED_BASELINE,
                    "status" => "error",
                    "elapsed_ms" => elapsed_ms(&phase_start),
                    "error" => %err,
                );
                return Err(err.into());
            }
        };
        if !env.offline && backup_meta.cluster_id != cluster_id {
            let err = Error::Incompatible(format!(
                "cluster ID not match, backup meta: {}, current pd: {}",
                backup_meta.cluster_id, cluster_id
            ));
            error!("pack backup phase finished";
                "pack_id" => pack_id.as_str(),
                "backup_name" => backup_name.as_str(),
                "phase" => PHASE_BUILD_SHARED_BASELINE,
                "status" => "error",
                "elapsed_ms" => elapsed_ms(&phase_start),
                "error" => %err,
            );
            return Err(err);
        }

        let overlay_fs = Arc::new(OverlaidFs::new(
            Arc::clone(&env.dfs),
            Arc::clone(&env.tmpfs),
        ));
        let rfengine_keyspace_ids = keyspace_metas.iter().map(|keyspace| keyspace.id).collect();

        let opt = BackupClusterOptions {
            cluster_meta: backup_meta.clone(),
            path: env.work_path,
            pd_client: env.pd_client.clone(),
            // pack backup don't need pd-ctl
            pd_control: None,
            dfs: env.dfs.clone(),
            restore_conf: env.restore_conf,
            object_cache: None,
            rfengine_cache: None,
            keyspace_id: first_keyspace.id,
            target_keyspace_id: first_keyspace.id,
            truncate_ts: backup_meta.backup_ts,
            archiving: false,
            archive_reader,
            load_all_tables: false,
            override_dfs: Some(Arc::clone(&overlay_fs) as Arc<dyn Dfs>),
            offline_packing: env.offline,
            master_key: None,
        };
        let cluster = match maybe_block_in_place(|| {
            BackupCluster::new_opt_for_keyspaces(opt, rfengine_keyspace_ids)
        }) {
            Ok(cluster) => cluster,
            Err(err) => {
                error!("pack backup phase finished";
                    "pack_id" => pack_id.as_str(),
                    "backup_name" => backup_name.as_str(),
                    "phase" => PHASE_BUILD_SHARED_BASELINE,
                    "status" => "error",
                    "elapsed_ms" => elapsed_ms(&phase_start),
                    "error" => %err,
                );
                return Err(err);
            }
        };
        info!("pack backup phase finished";
            "pack_id" => pack_id.as_str(),
            "backup_name" => backup_name.as_str(),
            "phase" => PHASE_BUILD_SHARED_BASELINE,
            "status" => "success",
            "elapsed_ms" => elapsed_ms(&phase_start),
            "keyspace_total" => keyspace_metas.len(),
        );

        Ok(Self {
            dfs: overlay_fs,
            pack_id,
            backup_name,
            pack_start,
            cluster_backup: backup_meta,
            cluster,
            keyspace_metas,
            reporter: env.reporter,
            _temp_dir: env._temp_dir,
        })
    }

    pub fn set_reporter(&mut self, reporter: Arc<dyn ReportPackBackupStepTrait>) {
        self.reporter = reporter;
    }

    fn log_keyspace_phase_started(
        &self,
        phase: &'static str,
        keyspace_meta: &KeyspaceMeta,
        keyspace_index: usize,
        keyspace_total: usize,
    ) {
        info!("pack backup phase started";
            "pack_id" => self.pack_id.as_str(),
            "backup_name" => self.backup_name.as_str(),
            "phase" => phase,
            "keyspace_id" => keyspace_meta.id,
            "keyspace_name" => keyspace_meta.name.as_str(),
            "keyspace_index" => keyspace_index,
            "keyspace_total" => keyspace_total,
        );
    }

    fn log_keyspace_phase_failed(
        &self,
        phase: &'static str,
        keyspace_meta: &KeyspaceMeta,
        keyspace_index: usize,
        keyspace_total: usize,
        phase_start: &Instant,
        err: &Error,
    ) {
        error!("pack backup phase finished";
            "pack_id" => self.pack_id.as_str(),
            "backup_name" => self.backup_name.as_str(),
            "phase" => phase,
            "status" => "error",
            "elapsed_ms" => elapsed_ms(phase_start),
            "keyspace_id" => keyspace_meta.id,
            "keyspace_name" => keyspace_meta.name.as_str(),
            "keyspace_index" => keyspace_index,
            "keyspace_total" => keyspace_total,
            "error" => %err,
        );
    }

    fn log_keyspace_failed(
        &self,
        keyspace_meta: &KeyspaceMeta,
        keyspace_index: usize,
        keyspace_total: usize,
        keyspace_start: &Instant,
        err: &Error,
    ) {
        error!("pack backup keyspace finished";
            "pack_id" => self.pack_id.as_str(),
            "backup_name" => self.backup_name.as_str(),
            "status" => "error",
            "elapsed_ms" => elapsed_ms(keyspace_start),
            "keyspace_id" => keyspace_meta.id,
            "keyspace_name" => keyspace_meta.name.as_str(),
            "keyspace_index" => keyspace_index,
            "keyspace_total" => keyspace_total,
            "error" => %err,
        );
    }

    fn log_pack_failed(&self, completed: usize, total: usize, err: &Error) {
        error!("pack backup finished";
            "pack_id" => self.pack_id.as_str(),
            "backup_name" => self.backup_name.as_str(),
            "status" => "error",
            "completed_keyspaces" => completed,
            "keyspace_total" => total,
            "total_elapsed_ms" => elapsed_ms(&self.pack_start),
            "error" => %err,
        );
    }

    async fn create_pack(
        &mut self,
        keyspace_meta: &KeyspaceMeta,
        keyspace_index: usize,
        keyspace_total: usize,
    ) -> Result<PackedBackup> {
        self.reporter.report_step(PackBackupStep::ResolveLock);
        let phase_start = Instant::now();
        self.log_keyspace_phase_started(
            PHASE_RESOLVE_LOCKS,
            keyspace_meta,
            keyspace_index,
            keyspace_total,
        );
        let lock_resolver = LockResolver::new(
            self.cluster.tag(),
            self.cluster.get_kvengine(),
            self.cluster_backup.backup_ts,
            1024,
            self.cluster.get_shard_meta_getter(),
        );
        let resolved_locks = match lock_resolver.resolve_locks().await {
            Ok(resolved_locks) => resolved_locks,
            Err(err) => {
                self.log_keyspace_phase_failed(
                    PHASE_RESOLVE_LOCKS,
                    keyspace_meta,
                    keyspace_index,
                    keyspace_total,
                    &phase_start,
                    &err,
                );
                return Err(err);
            }
        };
        info!("pack backup phase finished";
            "pack_id" => self.pack_id.as_str(),
            "backup_name" => self.backup_name.as_str(),
            "phase" => PHASE_RESOLVE_LOCKS,
            "status" => "success",
            "elapsed_ms" => elapsed_ms(&phase_start),
            "keyspace_id" => keyspace_meta.id,
            "keyspace_name" => keyspace_meta.name.as_str(),
            "keyspace_index" => keyspace_index,
            "keyspace_total" => keyspace_total,
            "resolved_normal_locks" => resolved_locks.total_normal_locks_cnt,
            "resolved_txn_files" => resolved_locks.total_lock_txn_files_cnt,
            "resolved_shards" => resolved_locks.resolved_shards.len(),
        );
        self.cluster
            .add_shards_need_flush(&resolved_locks.resolved_shards);

        self.reporter.report_step(PackBackupStep::FlushShard);
        let phase_start = Instant::now();
        self.log_keyspace_phase_started(
            PHASE_FLUSH_SHARDS,
            keyspace_meta,
            keyspace_index,
            keyspace_total,
        );
        let flushed_shards = match self.cluster.flush_shards(Duration::MAX) {
            Ok(flushed_shards) => flushed_shards,
            Err(err) => {
                self.log_keyspace_phase_failed(
                    PHASE_FLUSH_SHARDS,
                    keyspace_meta,
                    keyspace_index,
                    keyspace_total,
                    &phase_start,
                    &err,
                );
                return Err(err);
            }
        };
        info!("pack backup phase finished";
            "pack_id" => self.pack_id.as_str(),
            "backup_name" => self.backup_name.as_str(),
            "phase" => PHASE_FLUSH_SHARDS,
            "status" => "success",
            "elapsed_ms" => elapsed_ms(&phase_start),
            "keyspace_id" => keyspace_meta.id,
            "keyspace_name" => keyspace_meta.name.as_str(),
            "keyspace_index" => keyspace_index,
            "keyspace_total" => keyspace_total,
            "flushed_shards" => flushed_shards,
        );

        self.reporter.report_step(PackBackupStep::CreateMeta);
        let phase_start = Instant::now();
        self.log_keyspace_phase_started(
            PHASE_BUILD_MANIFEST,
            keyspace_meta,
            keyspace_index,
            keyspace_total,
        );
        let vers = self.cluster.get_kvengine().get_all_shard_id_vers();
        let shard_count = vers.len();
        let mut packed = PackedBackup::new();
        packed.set_backup_ts(self.cluster_backup.backup_ts);
        packed.set_cluster_id(self.cluster_backup.cluster_id);
        packed.set_safe_ts(self.cluster_backup.safe_ts);
        packed.set_keyspace_id(keyspace_meta.id);
        packed.set_keyspace_name(keyspace_meta.name.clone());
        packed.set_keyspace_size({
            let mut size = 0;
            for shard in self.cluster_backup.stores.iter() {
                size += shard
                    .keyspace_size
                    .get(&keyspace_meta.id)
                    .unwrap_or_default()
                    .size;
            }
            size
        });
        packed.set_content_bucket(self.dfs.base_fs().get_storage_name());
        // Note: we need to get the actual size from the backup meta after they were
        // added. This size is probably not accurate.
        packed.set_engine_size(self.cluster.get_kvengine().size());
        packed.set_resolved_ts(
            resolved_locks
                .resolved_ts
                .map(TimeStamp::into_inner)
                .unwrap_or(self.cluster_backup.backup_ts),
        );
        for ver in vers {
            let shard = self.cluster.get_shard(ver.id).unwrap();
            packed.mut_shards().push(shard.meta.to_change_set());
        }
        let content_file_refs = self.engine_files();
        let content_file_count = content_file_refs.len();
        packed.set_content_file_refs(content_file_refs.into());
        info!("pack backup phase finished";
            "pack_id" => self.pack_id.as_str(),
            "backup_name" => self.backup_name.as_str(),
            "phase" => PHASE_BUILD_MANIFEST,
            "status" => "success",
            "elapsed_ms" => elapsed_ms(&phase_start),
            "keyspace_id" => keyspace_meta.id,
            "keyspace_name" => keyspace_meta.name.as_str(),
            "keyspace_index" => keyspace_index,
            "keyspace_total" => keyspace_total,
            "shards" => shard_count,
            "content_files" => content_file_count,
            "engine_size" => packed.engine_size,
        );
        Ok(packed)
    }

    pub fn engine_files(&self) -> Vec<FileRef> {
        let schema_files = self
            .cluster
            .shards
            .values()
            .filter(|v| v.meta.schema.is_valid())
            .map(|v| {
                let mut file_ref = FileRef::new();
                file_ref.file_abs_path = self
                    .dfs
                    .base_fs()
                    .file_key(v.meta.schema.file_id(), FileType::Schema);
                file_ref.file_id = v.meta.schema.file_id();
                file_ref.file_type = FileType::Schema as _;
                file_ref
            });
        let table_files = self
            .cluster
            .get_all_shard_files(None, None)
            .into_iter()
            .map(|f| {
                let mut file_ref = FileRef::new();
                file_ref.file_abs_path = if self.dfs.file_is_modified(f.ftype, f.id) {
                    self.dfs.overlay_fs().file_key(f.id, f.ftype)
                } else {
                    self.dfs.base_fs().file_key(f.id, f.ftype)
                };
                file_ref.file_id = f.id;
                file_ref.file_type = f.ftype as u32;
                file_ref
            });
        table_files.chain(schema_files).collect()
    }

    async fn execute_keyspace(
        &mut self,
        save_to: &str,
        keyspace_meta: &KeyspaceMeta,
        keyspace_index: usize,
        keyspace_total: usize,
    ) -> Result<(String, PackedBackup)> {
        let manifest = self
            .create_pack(keyspace_meta, keyspace_index, keyspace_total)
            .await?;
        let phase_start = Instant::now();
        self.log_keyspace_phase_started(
            PHASE_PUBLISH_MANIFEST,
            keyspace_meta,
            keyspace_index,
            keyspace_total,
        );
        let output_path = self.packed_backup_path(save_to, keyspace_meta);
        let json_content = protobuf::Message::write_to_bytes(&manifest).unwrap();
        if let Err(err) = self
            .dfs
            .base_fs()
            .put_object(
                output_path.clone(),
                json_content.into(),
                output_path.clone(),
            )
            .await
        {
            let err = Error::DfsError(err);
            self.log_keyspace_phase_failed(
                PHASE_PUBLISH_MANIFEST,
                keyspace_meta,
                keyspace_index,
                keyspace_total,
                &phase_start,
                &err,
            );
            return Err(err);
        }
        let abs_output_path = format!("{}/{}", self.dfs.base_fs().get_storage_name(), output_path);
        info!("pack backup phase finished";
            "pack_id" => self.pack_id.as_str(),
            "backup_name" => self.backup_name.as_str(),
            "phase" => PHASE_PUBLISH_MANIFEST,
            "status" => "success",
            "elapsed_ms" => elapsed_ms(&phase_start),
            "keyspace_id" => keyspace_meta.id,
            "keyspace_name" => keyspace_meta.name.as_str(),
            "keyspace_index" => keyspace_index,
            "keyspace_total" => keyspace_total,
            "output_path" => abs_output_path.as_str(),
        );
        Ok((abs_output_path, manifest))
    }

    /// Executes all selected keyspaces serially and saves one independent
    /// packed-backup manifest per keyspace.
    pub async fn execute_batch(&mut self, save_to: &str) -> Result<Vec<(String, PackedBackup)>> {
        let keyspace_metas = mem::take(&mut self.keyspace_metas);
        if keyspace_metas.is_empty() {
            let err = Error::Incompatible("pack context has no unprocessed keyspaces".to_owned());
            self.log_pack_failed(0, 0, &err);
            return Err(err);
        }

        if self.backup_name.is_empty() {
            self.backup_name = save_to.to_owned();
        }
        let keyspace_total = keyspace_metas.len();
        info!("pack backup execution started";
            "pack_id" => self.pack_id.as_str(),
            "backup_name" => self.backup_name.as_str(),
            "keyspace_total" => keyspace_total,
        );
        let mut packed = Vec::with_capacity(keyspace_total);
        for (index, keyspace_meta) in keyspace_metas.into_iter().enumerate() {
            let keyspace_index = index + 1;
            let keyspace_start = Instant::now();
            info!("pack backup keyspace started";
                "pack_id" => self.pack_id.as_str(),
                "backup_name" => self.backup_name.as_str(),
                "keyspace_id" => keyspace_meta.id,
                "keyspace_name" => keyspace_meta.name.as_str(),
                "keyspace_index" => keyspace_index,
                "keyspace_total" => keyspace_total,
                "completed_keyspaces" => packed.len(),
            );
            if index > 0 {
                self.reporter
                    .report_step(PackBackupStep::CreateAdHocKvEngine);
                let phase_start = Instant::now();
                self.log_keyspace_phase_started(
                    PHASE_RESET_KEYSPACE,
                    &keyspace_meta,
                    keyspace_index,
                    keyspace_total,
                );
                let reset_result = maybe_block_in_place(|| {
                    self.cluster
                        .reset_keyspace(keyspace_meta.id, keyspace_meta.id)
                });
                if let Err(err) = reset_result {
                    self.log_keyspace_phase_failed(
                        PHASE_RESET_KEYSPACE,
                        &keyspace_meta,
                        keyspace_index,
                        keyspace_total,
                        &phase_start,
                        &err,
                    );
                    self.log_keyspace_failed(
                        &keyspace_meta,
                        keyspace_index,
                        keyspace_total,
                        &keyspace_start,
                        &err,
                    );
                    self.log_pack_failed(packed.len(), keyspace_total, &err);
                    return Err(err);
                }
                info!("pack backup phase finished";
                    "pack_id" => self.pack_id.as_str(),
                    "backup_name" => self.backup_name.as_str(),
                    "phase" => PHASE_RESET_KEYSPACE,
                    "status" => "success",
                    "elapsed_ms" => elapsed_ms(&phase_start),
                    "keyspace_id" => keyspace_meta.id,
                    "keyspace_name" => keyspace_meta.name.as_str(),
                    "keyspace_index" => keyspace_index,
                    "keyspace_total" => keyspace_total,
                );
            }
            let packed_keyspace = match self
                .execute_keyspace(save_to, &keyspace_meta, keyspace_index, keyspace_total)
                .await
            {
                Ok(packed_keyspace) => packed_keyspace,
                Err(err) => {
                    self.log_keyspace_failed(
                        &keyspace_meta,
                        keyspace_index,
                        keyspace_total,
                        &keyspace_start,
                        &err,
                    );
                    self.log_pack_failed(packed.len(), keyspace_total, &err);
                    return Err(err);
                }
            };
            info!("pack backup keyspace finished";
                "pack_id" => self.pack_id.as_str(),
                "backup_name" => self.backup_name.as_str(),
                "status" => "success",
                "elapsed_ms" => elapsed_ms(&keyspace_start),
                "keyspace_id" => keyspace_meta.id,
                "keyspace_name" => keyspace_meta.name.as_str(),
                "keyspace_index" => keyspace_index,
                "keyspace_total" => keyspace_total,
                "completed_keyspaces" => packed.len() + 1,
                "output_path" => packed_keyspace.0.as_str(),
            );
            packed.push(packed_keyspace);
        }
        info!("pack backup finished";
            "pack_id" => self.pack_id.as_str(),
            "backup_name" => self.backup_name.as_str(),
            "status" => "success",
            "completed_keyspaces" => packed.len(),
            "keyspace_total" => keyspace_total,
            "total_elapsed_ms" => elapsed_ms(&self.pack_start),
        );
        Ok(packed)
    }

    /// Executes a context created for exactly one keyspace.
    ///
    /// # Returns
    ///
    /// A tuple contains the full path (`<bucket>/<key>`) to the saved backup
    /// meta and the content of backup meta.
    pub async fn execute(&mut self, save_to: &str) -> Result<(String, PackedBackup)> {
        if self.keyspace_metas.len() != 1 {
            return Err(Error::Incompatible(format!(
                "single-keyspace execute selected {} keyspaces",
                self.keyspace_metas.len()
            )));
        }
        Ok(self.execute_batch(save_to).await?.pop().unwrap())
    }
}

pub struct MigratePackEnv {
    dfs: Arc<dyn Dfs>,
    packed: PackedBackup,
    exotic_path: String,
    limiter: Option<Arc<ByteLimiter>>,
    file_sizes: HashMap<u64, u64>,
}

impl MigratePackEnv {
    pub fn get_packed_backup(&self) -> &PackedBackup {
        &self.packed
    }

    pub fn bucket(&self) -> String {
        let name = self.dfs.get_storage_name();
        if !name.is_empty() {
            return name;
        }
        self.packed.content_bucket.clone()
    }

    pub fn rel_file_key(&self, file_id: u64, file_type: FileType) -> String {
        let full_key = self.dfs.file_key(file_id, file_type);
        let prefix = self.dfs.get_prefix();
        let prefix = prefix.trim_matches('/');
        let full_key = full_key.trim_matches('/');
        full_key
            .strip_prefix(prefix)
            .and_then(|s| s.strip_prefix('/'))
            .unwrap_or(full_key)
            .to_string()
    }

    pub fn get_file_copy_source(&self, file: &FileRef) -> String {
        format!(
            "{}/{}",
            self.packed.content_bucket,
            file.get_file_abs_path()
        )
    }

    pub async fn save_patched_meta_to(
        &self,
        key: &str,
        patch: impl FnOnce(&mut PackedBackup),
    ) -> Result<()> {
        let mut packed = self.packed.clone();
        patch(&mut packed);
        let data = protobuf::Message::write_to_bytes(&packed).unwrap();
        self.dfs
            .put_object(key.to_owned(), data.into(), key.to_owned())
            .await?;
        Ok(())
    }

    pub async fn save_patched_meta_to_rel(
        &self,
        rel_key: &str,
        patch: impl FnOnce(&mut PackedBackup),
    ) -> Result<()> {
        let key = packed_backup_prefixed(&self.dfs.get_prefix(), rel_key);
        self.save_patched_meta_to(&key, patch).await
    }

    pub async fn load_exotic(dfs: Arc<dyn Dfs>, exotic_path: &str) -> Result<Self> {
        let uuid = Uuid::new_v4();
        let now = Utc::now();
        let tmp = packed_backup_prefixed(
            &dfs.get_prefix(),
            &format!("unpack_tmp/{}/{}.meta", now.format("%Y%m%d"), uuid),
        );

        // Don't reconfigurate the client but directly call `copy-object` to verify the
        // origin meta is accessible from this context.
        dfs.raw_copy_object(exotic_path, &tmp, None, None).await?;
        let packed_bytes = dfs
            .get_object(tmp.clone(), format!("temp({uuid})"), Default::default())
            .await?;
        let mut packed = PackedBackup::new();
        box_try!(packed.merge_from_bytes(&packed_bytes));

        // NOTE: actually, the tmp object won't be deleted but just tagged.
        // Perhaps a lifecycle rule at the whole `tmp` prefix is fine enough...
        if let Err(err) = dfs.delete_object(tmp, format!("temp({uuid})")).await {
            warn!("failed to delete tempfile during loading exotic packed backup."; "err" => ?err);
        }
        let file_sizes = build_file_size_map(&packed);
        Ok(Self {
            dfs,
            packed,
            exotic_path: exotic_path.to_owned(),
            limiter: None,
            file_sizes,
        })
    }

    pub fn with_rate_limit(
        mut self,
        max_throughput: ReadableSize,
        source: &'static str,
        request_id: u64,
    ) -> Self {
        self.limiter = (max_throughput.0 > 0)
            .then(|| Arc::new(ByteLimiter::new(max_throughput.0, source, request_id)));
        self
    }

    /// Sets an externally-created ByteLimiter (e.g. one sharing a global token
    /// bucket).
    pub fn with_byte_limiter(mut self, limiter: Arc<ByteLimiter>) -> Self {
        self.limiter = Some(limiter);
        self
    }

    pub fn limiter(&self) -> Option<Arc<ByteLimiter>> {
        self.limiter.clone()
    }

    pub fn estimate_file_size(&self, file: &FileRef) -> u64 {
        self.file_sizes
            .get(&file.file_id)
            .copied()
            .unwrap_or(DEFAULT_UNKNOWN_FILE_SIZE_BYTES)
    }
}

pub struct RestorePackEnv<'a> {
    pub dfs: Arc<dyn Dfs>,
    pub pd_client: Arc<dyn PdClient>,
    pub pd_control: Option<PdControl>,
    pub target_keyspace: u32,
    pub reporter: Arc<dyn ReportRestoreStepTrait>,
    pub restore_config: RestoreConfig,
    pub data_dir: &'a Path,
    pub truncate_ts: Option<u64>,
    pub master_key: Option<MasterKey>,
}

impl RestorePackEnv<'_> {
    pub fn execute(&mut self, packed: PackedBackup) -> Result<RestoredKeyspace> {
        if !packed.unpacked {
            return Err(Error::Incompatible(
                "the specified packed backup isn't ready, please `unpack` it first before restore"
                    .to_owned(),
            ));
        }
        info!("Restore Started.");
        let mut cluster = BackupCluster::of_packed(
            &packed,
            self.data_dir.to_owned(),
            self.pd_client.clone(),
            self.pd_control.clone(),
            self.dfs.clone(),
            self.restore_config.clone(),
            self.target_keyspace,
            self.truncate_ts.unwrap_or(packed.backup_ts),
            self.master_key.clone(),
        )?;

        let restored = restore_keyspace::prepare_and_restore_cluster(
            &mut cluster,
            self.restore_config.clone(),
            self.dfs.get_runtime(),
            self.reporter.clone(),
            None,
        )?;
        Ok(restored)
    }
}

#[derive(Serialize, Debug)]
#[serde(untagged)]
pub enum CopyStep {
    FetchMeta,
    CopySst {
        total: usize,
        running: usize,
        done: usize,
    },
    SaveMeta,
}

impl CopyStep {
    pub fn stage_name(&self) -> &'static str {
        match self {
            CopyStep::FetchMeta => "FetchMeta",
            CopyStep::CopySst { .. } => "CopySst",
            CopyStep::SaveMeta => "SaveMeta",
        }
    }
}

pub trait ReportCopyStepTrait: Send + Sync + 'static {
    fn report_step(&self, _step: CopyStep) {}
}

impl ReportCopyStepTrait for NoopReporter {}

#[derive(Debug, Serialize, Deserialize)]
pub struct CopiedPackedBackup {
    pub new_exotic_path: String,
    pub files_copied: usize,
}

pub struct CopyPackedRun {
    menv: MigratePackEnv,
    target_prefix: String,
    new_name: String,
    reporter: Arc<dyn ReportCopyStepTrait>,
}

impl CopyPackedRun {
    pub fn new(
        menv: MigratePackEnv,
        target_prefix: impl ToString,
        reporter: Arc<dyn ReportCopyStepTrait>,
    ) -> Self {
        Self {
            menv,
            target_prefix: target_prefix.to_string(),
            new_name: Utc::now().format("_meta/%Y%d%m/%H%M%S.meta").to_string(),
            reporter,
        }
    }

    fn prefixed(&self, pathlike: impl Display) -> String {
        let cluster_id = self.menv.get_packed_backup().cluster_id;
        format!(
            "{}/{}/{}/{}",
            self.menv.dfs.get_prefix().trim_matches('/'),
            self.target_prefix.trim_matches('/'),
            cluster_id,
            pathlike
        )
    }

    pub async fn execute(&mut self) -> Result<CopiedPackedBackup> {
        let new_files = self.copy_ssts().await?;

        self.reporter.report_step(CopyStep::SaveMeta);
        let files_copied = new_files.len();
        let new_meta_path = self.prefixed(&self.new_name);
        let new_content_bucket = self.menv.bucket();
        self.menv
            .save_patched_meta_to(&new_meta_path, move |meta| {
                meta.content_file_refs = new_files.into();
                meta.content_bucket = new_content_bucket;
            })
            .await?;
        let copied = CopiedPackedBackup {
            new_exotic_path: format!("{}/{}", self.menv.bucket(), new_meta_path),
            files_copied,
        };
        Ok(copied)
    }

    async fn copy_ssts(&self) -> Result<Vec<FileRef>> {
        let max_conc = 128;
        let mut futures = FuturesUnordered::new();
        let mut new_files = vec![];
        let total_ssts = self.menv.packed.content_file_refs.len();
        for file in self.menv.packed.get_content_file_refs() {
            self.reporter.report_step(CopyStep::CopySst {
                total: total_ssts,
                running: futures.len(),
                done: new_files.len(),
            });

            if futures.len() > max_conc {
                new_files.push(futures.try_next().await?.unwrap());
            }

            let source_key = self.menv.get_file_copy_source(file);
            let file_key = self.menv.rel_file_key(
                file.file_id,
                FileType::from_u8(file.file_type as u8).unwrap_or(FileType::Sst),
            );
            let target_key = self.prefixed(file_key);
            let mut new_file = file.clone();
            let file_size = self.menv.estimate_file_size(file);
            let limiter = self.menv.limiter();
            // NOTE: No unconsume on failure. raw_copy_object is a server-side
            // S3 copy — data never flows through this process, so we cannot
            // know how many bytes were actually transferred before the error.
            // Consuming the budget upfront and not rolling back is intentional:
            // it keeps the limiter conservative under transient S3 errors.
            futures.push(async move {
                if let Some(limiter) = limiter.as_ref() {
                    limiter.consume(file_size).await;
                }
                self.menv
                    .dfs
                    .raw_copy_object(&source_key, &target_key, None, None)
                    .await?;
                new_file.set_file_abs_path(target_key);
                Result::Ok(new_file)
            });
        }

        while let Some(file) = futures.try_next().await? {
            new_files.push(file);
            self.reporter.report_step(CopyStep::CopySst {
                total: total_ssts,
                running: futures.len(),
                done: new_files.len(),
            });
        }

        Ok(new_files)
    }
}

#[derive(Serialize, Debug)]
#[serde(untagged)]
pub enum UnpackStep {
    VerifyBackup { total: usize, finished: usize },
    AllocateNewIds,
    MoveTableFiles { total: usize, finished: usize },
    WriteNewMeta,
}

impl UnpackStep {
    pub fn stage_name(&self) -> &'static str {
        match self {
            UnpackStep::VerifyBackup { .. } => "VerifyBackup",
            UnpackStep::AllocateNewIds => "AllocateNewIds",
            UnpackStep::MoveTableFiles { .. } => "MoveTableFiles",
            UnpackStep::WriteNewMeta => "WriteNewMeta",
        }
    }
}

pub trait ReportUnpackStepTrait: Send + Sync + 'static {
    fn report_step(&self, _step: UnpackStep) {}
}

impl ReportUnpackStepTrait for NoopReporter {}

pub struct UnpackRun {
    menv: MigratePackEnv,
    pd_client: Arc<dyn PdClient>,
    id_remap: BTreeMap<u64, u64>,
    reporter: Arc<dyn ReportUnpackStepTrait>,
}

impl UnpackRun {
    pub fn new(
        env: MigratePackEnv,
        pd_client: Arc<dyn PdClient>,
        reporter: Arc<dyn ReportUnpackStepTrait>,
    ) -> Self {
        Self {
            menv: env,
            pd_client,
            id_remap: BTreeMap::new(),
            reporter,
        }
    }

    pub async fn execute(&mut self) -> Result<String> {
        if self.menv.packed.unpacked {
            return Err(Error::Incompatible(format!(
                "the backup is already unpacked, you may unpack {:?} instead",
                self.menv.packed.unpacked_from
            )));
        }
        self.unpack_ssts().await?;

        let packed_backup_name = Utc::now()
            .format("exotic/%Y%m%d/%H%M%S.packed.meta")
            .to_string();
        let cluster_id = self.pd_client.get_cluster_id()?;
        self.menv
            .save_patched_meta_to_rel(&packed_backup_name, |packed| {
                // Set to the current cluster id.
                // So we know the backup meta was deeply copied.
                packed.set_cluster_id(cluster_id);
                packed.set_unpacked(true);
                packed.set_unpacked_from(self.menv.exotic_path.clone());
                packed.clear_content_file_refs();
            })
            .await?;
        Ok(packed_backup_name)
    }

    pub async fn unpack_ssts(&mut self) -> Result<()> {
        let total = self.menv.packed.shards.len();
        let mut finished = 0usize;
        let max_conc = 128;
        let mut futures = FuturesUnordered::new();
        for cs in self.menv.packed.get_shards().iter() {
            self.reporter
                .report_step(UnpackStep::VerifyBackup { total, finished });
            futures.push(self.verify_changeset_recoverable(cs));
            if futures.len() >= max_conc {
                futures.try_next().await?;
                finished += 1;
            }
        }
        futures
            .try_for_each(|()| {
                finished += 1;
                self.reporter
                    .report_step(UnpackStep::VerifyBackup { total, finished });
                futures::future::ok(())
            })
            .await?;
        self.move_files().await?;
        let mut shards = self.menv.packed.take_shards();
        for shard in shards.iter_mut() {
            self.rewrite_changeset(shard)?;
        }
        self.menv.packed.set_shards(shards);
        Ok(())
    }

    async fn paged_allocate_new_ids(&self) -> Result<Vec<u64>> {
        let id_alloc = PdIdAllocator::new(self.pd_client.clone());
        let to_allocate = self.menv.packed.get_content_file_refs().len();
        let mut new_ids = Vec::with_capacity(to_allocate);
        while new_ids.len() < to_allocate {
            // PD's default configuration allows allocate 1 << 18 tso per `tso` call.
            // Leave a buffer here to avoid cannot allocate tso when tso server is busy.
            const MAX_ID_BATCH: usize = 1 << 15;
            let need_to_allocate = to_allocate - new_ids.len();
            let allocate_batch = Ord::min(MAX_ID_BATCH, need_to_allocate);
            new_ids.extend(id_alloc.alloc_id_async(allocate_batch).await?);
        }
        assert_eq!(
            new_ids.len(),
            self.menv.packed.get_content_file_refs().len()
        );
        Ok(new_ids)
    }

    async fn move_files(&mut self) -> Result<()> {
        let max_conc = 128;
        let mut futures = FuturesUnordered::new();
        self.reporter.report_step(UnpackStep::AllocateNewIds);
        let new_ids = self.paged_allocate_new_ids().await?;
        let total = self.menv.packed.content_file_refs.len();
        let mut finished = 0usize;

        for (file, new_id) in self
            .menv
            .packed
            .get_content_file_refs()
            .iter()
            .zip(new_ids.iter())
        {
            self.reporter
                .report_step(UnpackStep::MoveTableFiles { total, finished });
            if futures.len() > max_conc {
                futures.try_next().await?;
                finished += 1;
            }
            let source_key = format!(
                "{}/{}",
                self.menv.packed.content_bucket,
                file.get_file_abs_path()
            );
            let file_size = self.menv.estimate_file_size(file);
            let new_id = if file.file_type == FileType::Blob as u32 {
                file.file_id
            } else {
                self.id_remap.insert(file.file_id, *new_id);
                *new_id
            };
            let target_key = self.menv.dfs.file_key(
                new_id,
                FileType::from_u8(file.file_type as u8).ok_or_else(|| {
                    Error::Other(box_err!("unknown file type {}", file.file_type))
                })?,
            );
            let dfs = self.menv.dfs.as_ref();
            let limiter = self.menv.limiter();
            // NOTE: Same as copy — no unconsume on failure; see comment above.
            futures.push(async move {
                if let Some(limiter) = limiter.as_ref() {
                    limiter.consume(file_size).await;
                }
                dfs.raw_copy_object(&source_key, &target_key, None, None)
                    .await?;
                Result::Ok(())
            });
        }

        futures
            .try_for_each(|()| {
                finished += 1;
                self.reporter
                    .report_step(UnpackStep::MoveTableFiles { total, finished });

                futures::future::ok(())
            })
            .await?;
        Ok(())
    }

    async fn verify_changeset_recoverable(&self, changeset: &ChangeSet) -> Result<()> {
        macro_rules! zz_compatible_check {
            ($e:expr) => {
                if !$e {
                    return Err(Error::Incompatible(format!(
                        "requirement {} not satisfied",
                        stringify!($e)
                    )));
                }
            };
        }
        zz_compatible_check!(!changeset.has_compaction());
        zz_compatible_check!(!changeset.has_flush());
        zz_compatible_check!(!changeset.has_initial_flush());
        zz_compatible_check!(!changeset.has_split());
        zz_compatible_check!(!changeset.shard_delete);
        zz_compatible_check!(!changeset.has_ingest_files());
        zz_compatible_check!(!changeset.has_destroy_range());
        zz_compatible_check!(!changeset.has_truncate_ts());
        zz_compatible_check!(!changeset.has_trim_over_bound());
        zz_compatible_check!(!changeset.has_restore_shard());
        zz_compatible_check!(!changeset.has_major_compaction());
        zz_compatible_check!(!changeset.has_update_schema_meta());
        zz_compatible_check!(!changeset.has_columnar_compaction());
        zz_compatible_check!(!changeset.has_update_vector_index());
        zz_compatible_check!(!changeset.clear_columnar);

        // NOTE: maybe parallelize this? this might be slow once there are many blob
        // files.
        for blob_file in changeset.get_snapshot().get_blob_creates() {
            let key = self.menv.dfs.file_key(blob_file.id, FileType::Blob);
            let conflicting_blob = self.menv.dfs.exist(key.clone(), key).await?;
            if conflicting_blob {
                // Note: after a failed restoration this may make the backup cannot be
                // restored forever, perhaps we need to compare the sha256 between the files.
                return Err(Error::Incompatible(format!(
                    "the blob create {:?} conflicts",
                    blob_file
                )));
            }
        }
        Ok(())
    }

    fn rewrite_changeset(&self, changeset: &mut ChangeSet) -> Result<()> {
        // This changeset was generated by `to_pb`, it should contains a snapshot only.

        let shard_id = changeset.shard_id;
        let snap = changeset.snapshot.get_mut_ref();
        let remap = |id: &mut u64, ty: &str| -> Result<()> {
            let old_id = *id;
            let new_id = self.id_remap.get(&old_id).ok_or_else(|| {
                Error::Other(box_err!(
                    "remap of type {} with id {} not found",
                    ty,
                    old_id
                ))
            })?;
            info!("remapping table id."; "old_id" => old_id, "new_id" => *new_id, "type" => %ty);
            *id = *new_id;
            Ok(())
        };

        // Blob files cannot be rewritten as they are referenced by KV pairs directly.
        for table_create in snap.mut_table_creates().iter_mut() {
            remap(&mut table_create.id, "NormalTable")?;
        }
        for l0_create in snap.mut_l0_creates().iter_mut() {
            remap(&mut l0_create.id, "L0TableFile")?;
        }
        for unconverted_l0 in snap.mut_unconverted_l0s().iter_mut() {
            remap(unconverted_l0, "UnconvertedL0")?;
        }
        for columnar_create in snap.mut_columnar_creates().iter_mut() {
            remap(&mut columnar_create.id, "ColumnarTable")?;
        }
        for vector_index in snap.mut_vector_indexes().iter_mut() {
            for vfile in vector_index.mut_files().iter_mut() {
                remap(&mut vfile.id, "VectorIndexFile")?;
            }
        }

        let properties = kvengine::shard::Properties::new().apply_pb(snap.get_properties());
        let mut helper =
            TxnFileRefPropertyHelper::from_property(properties.get(TXN_FILE_REF)).unwrap();
        for tref in helper.mut_txn_file_refs() {
            for chunk_id in tref.mut_chunk_ids() {
                remap(chunk_id, "TxnFiles")?;
            }
        }
        properties.set(TXN_FILE_REF, &helper.marshall());
        snap.set_properties(properties.to_pb(shard_id));

        if changeset.has_parent() {
            self.rewrite_changeset(changeset.mut_parent())?;
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keyspace(id: u32, name: &str) -> KeyspaceMeta {
        KeyspaceMeta {
            id,
            name: name.to_owned(),
            ..Default::default()
        }
    }

    #[test]
    fn test_pack_id_is_sortable_and_safe_for_checkpoint_prefix() {
        let earlier = chrono::DateTime::parse_from_rfc3339("2026-07-18T12:30:45.123456789Z")
            .unwrap()
            .with_timezone(&Utc);
        let later = chrono::DateTime::parse_from_rfc3339("2026-07-18T12:30:45.123456790Z")
            .unwrap()
            .with_timezone(&Utc);

        let earlier_id = format_pack_id(earlier, 42);
        let later_id = format_pack_id(later, 0);
        assert_eq!(earlier_id, "20260718T123045.123456789Z-000000000000002a");
        assert!(earlier_id < later_id);
        assert_eq!(earlier_id.len(), later_id.len());
        assert_eq!(
            resolve_pack_id(Some(&earlier_id)).unwrap(),
            (earlier_id, true)
        );
        for invalid in ["", "../pack", "pack/meta", "pack id"] {
            assert!(resolve_pack_id(Some(invalid)).is_err(), "{invalid:?}");
        }
    }

    #[test]
    fn test_pack_keyspace_selector_validation_and_matching() {
        let candidates = vec![
            keyspace(20, "tenant-20"),
            keyspace(7, "system"),
            keyspace(3, "tenant-03"),
        ];

        let mut config = PackConfig {
            keyspace_name: "tenant-20".to_owned(),
            ..Default::default()
        };
        let selector = PackKeyspaceSelector::from_config(&config).unwrap();
        let exact = select_keyspaces(&selector, candidates.clone()).unwrap();
        assert_eq!(
            exact
                .iter()
                .map(|keyspace| (keyspace.id, keyspace.name.as_str()))
                .collect::<Vec<_>>(),
            vec![(20, "tenant-20")]
        );

        config.keyspace_name.clear();
        config.keyspace_name_like = Some(r"^tenant-\d+$".to_owned());
        let selector = PackKeyspaceSelector::from_config(&config).unwrap();
        let matched = select_keyspaces(&selector, candidates.clone()).unwrap();
        assert_eq!(
            matched
                .iter()
                .map(|keyspace| (keyspace.id, keyspace.name.as_str()))
                .collect::<Vec<_>>(),
            vec![(3, "tenant-03"), (20, "tenant-20")]
        );

        let invalid = [
            ("", None, "one of keyspace-name"),
            ("tenant-03", Some("tenant"), "mutually exclusive"),
            ("", Some(""), "must not be empty"),
            ("", Some("["), "invalid keyspace-name-like"),
        ];
        for (name, name_like, expected) in invalid {
            let config = PackConfig {
                keyspace_name: name.to_owned(),
                keyspace_name_like: name_like.map(str::to_owned),
                ..Default::default()
            };
            let err = PackKeyspaceSelector::from_config(&config)
                .err()
                .unwrap()
                .to_string();
            assert!(err.contains(expected), "{err:?}");
        }

        config.keyspace_name_like = Some("missing".to_owned());
        let selector = PackKeyspaceSelector::from_config(&config).unwrap();
        let err = select_keyspaces(&selector, candidates)
            .unwrap_err()
            .to_string();
        assert!(err.contains("no keyspace matches selector"), "{err:?}");
    }

    #[test]
    fn test_verify_packable_encryption() {
        let keyspace = keyspace(1, "tenant-1");
        let cases = [
            (KeyspaceEncryptionConfig::default(), true),
            (
                KeyspaceEncryptionConfig {
                    enabled: true,
                    ..Default::default()
                },
                true,
            ),
            (
                KeyspaceEncryptionConfig {
                    enabled: true,
                    cmek_id: Some("cmek-1".to_owned()),
                    vendor: Some("aws".to_owned()),
                    ..Default::default()
                },
                false,
            ),
            (
                KeyspaceEncryptionConfig {
                    enabled: true,
                    vendor: Some("aws".to_owned()),
                    ..Default::default()
                },
                false,
            ),
        ];

        for (encryption, expected_ok) in cases {
            assert_eq!(
                verify_packable_encryption(&keyspace, &encryption).is_ok(),
                expected_ok,
                "{encryption:?}"
            );
        }
    }
}

pub mod offline_pd {
    use std::{
        collections::{BTreeMap, HashMap},
        sync::{Arc, Mutex},
    };

    use async_trait::async_trait;
    use bstr::ByteSlice;
    use dashmap::DashMap;
    use futures::{FutureExt, future};
    use pd_client::{PdClient, PdFuture, pd_control::KeyspaceMeta};
    use security::GetSecurityManager;
    use tikv_util::box_err;
    use txn_types::TimeStamp;

    use crate::error::{Error, Result};

    #[derive(Default)]
    pub struct OfflinePd {
        cluster_id: u64,
        etcd: BTreeMap<Vec<u8>, Vec<u8>>,
        last_tso: Mutex<TimeStamp>,
    }

    impl GetSecurityManager for OfflinePd {}

    #[async_trait]
    impl PdClient for OfflinePd {
        fn batch_get_tso(&self, count: u32) -> PdFuture<TimeStamp> {
            let now = TimeStamp::compose(TimeStamp::physical_now(), 0);
            let mut last_tso = self.last_tso.lock().unwrap();
            if now > *last_tso {
                // Fast-forward tso when phsyical tso advanced.
                *last_tso = (now.into_inner() + count as u64).into();
            } else {
                *last_tso = (last_tso.into_inner() + count as u64).into();
            }
            future::ok(*last_tso).boxed()
        }

        fn get_keyspace_gc_safepoint_v2_cache(&self) -> Arc<DashMap<u32, u64>> {
            Arc::default()
        }

        fn get_cluster_id(&self) -> pd_client::Result<u64> {
            Ok(self.cluster_id)
        }
    }

    impl OfflinePd {
        pub async fn new(
            cluster_id: u64,
            keyspace_meta: HashMap<Vec<u8>, Vec<u8>>,
        ) -> Result<Self> {
            let tso = TimeStamp::compose(TimeStamp::physical_now(), 0).into_inner();
            Ok(Self {
                cluster_id,
                etcd: keyspace_meta.into_iter().collect(),
                last_tso: Mutex::new(tso.into()),
            })
        }

        pub fn keyspace_id(&self, keyspace: &str) -> Result<u32> {
            fail::fail_point!("offline_pd::mock_get_keyspace_by_name", |_| {
                let id: u32 = keyspace.strip_prefix("ks").unwrap().parse().unwrap();
                Ok(id)
            });
            self.etcd
                .get(&keyspace_id_key(keyspace, self.cluster_id))
                .ok_or_else(|| {
                    Error::Other(box_err!(
                        "keyspace {} not found in the backup PD meta; cluster id = {}",
                        keyspace,
                        self.cluster_id
                    ))
                })
                .and_then(|val| {
                    val.as_slice()
                        .to_str_lossy()
                        .parse()
                        .map_err(|err| Error::Other(box_err!("parse keyspace ID failed: {}", err)))
                })
        }

        pub fn get_all_keyspaces(&self) -> Result<HashMap<u32, KeyspaceMeta>> {
            let mut res = HashMap::new();

            fail::fail_point!("offline_pd::mock_get_keyspace_by_name", |_| {
                for i in 0..100 {
                    let mut meta = KeyspaceMeta::default();
                    meta.id = i;
                    meta.name = format!("ks{i}");
                    res.insert(i, meta);
                }
                Ok(res.clone())
            });

            let prefix = keyspace_prefix_key(self.cluster_id);
            for (k, v) in self.etcd.range(prefix.clone()..) {
                if !k.starts_with(&prefix) {
                    break;
                }
                let name = k[prefix.len()..].to_str_lossy();
                let id: u32 = match v.as_slice().to_str_lossy().parse() {
                    Ok(id) => id,
                    Err(err) => {
                        return Err(Error::Other(box_err!("parse keyspace ID failed: {}", err)));
                    }
                };
                let mut meta = KeyspaceMeta::default();
                meta.id = id;
                meta.name = name.to_string();
                meta.state = "UNKNOWN_BECAUSE_LOADED_FROM_BACKUP".to_owned();
                res.insert(id, meta);
            }

            Ok(res)
        }
    }

    fn keyspace_id_key(keyspace: &str, cluster_id: u64) -> Vec<u8> {
        format!("/pd/{}/keyspaces/id/{}", cluster_id, keyspace).into_bytes()
    }

    fn keyspace_prefix_key(cluster_id: u64) -> Vec<u8> {
        format!("/pd/{}/keyspaces/id/", cluster_id).into_bytes()
    }
}
