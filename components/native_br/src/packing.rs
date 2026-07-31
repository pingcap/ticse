// Copyright 2026 PingCAP, Inc.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fmt::Display,
    fs::File,
    io::{BufRead, BufReader},
    mem,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use api_version::ApiV2;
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
use tikv_util::{box_err, box_try, config::ReadableSize, info, time::Instant, warn};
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
const ENABLED_KEYSPACE_STATE: &str = "ENABLED";
const SERVERLESS_TENANT_ID: &str = "serverless_tenant_id";
const SERVERLESS_PROJECT_ID: &str = "serverless_project_id";
const SERVERLESS_CLUSTER_ID: &str = "serverless_cluster_id";
const DFS_CLUSTER_ID_FILE_PREFIX: &str = "dfs:";

fn elapsed_ms(start: &Instant) -> u64 {
    start
        .saturating_elapsed()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

#[derive(Clone)]
struct PackLogContext {
    logger: slog::Logger,
    pack_id: Arc<str>,
    backup_name: Arc<str>,
    started_at: Instant,
}

impl PackLogContext {
    fn new(pack_id: String, backup_name: String, started_at: Instant) -> Self {
        let pack_id = Arc::<str>::from(pack_id);
        let backup_name = Arc::<str>::from(backup_name);
        let logger = Self::new_logger(&pack_id, &backup_name);
        Self {
            logger,
            pack_id,
            backup_name,
            started_at,
        }
    }

    fn new_logger(pack_id: &str, backup_name: &str) -> slog::Logger {
        slog_global::get_global().new(slog::o!(
            "pack_id" => pack_id.to_owned(),
            "backup_name" => backup_name.to_owned(),
        ))
    }

    fn set_backup_name(&mut self, backup_name: &str) {
        self.backup_name = Arc::from(backup_name);
        self.logger = Self::new_logger(&self.pack_id, &self.backup_name);
    }

    fn pack_id(&self) -> &str {
        self.pack_id.as_ref()
    }

    fn backup_name(&self) -> &str {
        self.backup_name.as_ref()
    }

    fn phase(&self, phase: &'static str) -> PhaseLogContext {
        PhaseLogContext::new(&self.logger, phase)
    }

    fn phase_with<T>(&self, phase: &'static str, fields: slog::OwnedKV<T>) -> PhaseLogContext
    where
        T: slog::SendSyncRefUnwindSafeKV + 'static,
    {
        PhaseLogContext::new(&self.logger.new(fields), phase)
    }

    fn keyspace(
        &self,
        keyspace_meta: &KeyspaceMeta,
        keyspace_index: usize,
        keyspace_total: usize,
        completed_keyspaces: usize,
    ) -> KeyspaceLogContext {
        KeyspaceLogContext::new(
            self.clone(),
            keyspace_meta,
            keyspace_index,
            keyspace_total,
            completed_keyspaces,
        )
    }

    fn finished_logger(&self, status: &'static str) -> slog::Logger {
        self.logger.new(slog::o!(
            "status" => status,
            "total_elapsed_ms" => elapsed_ms(&self.started_at),
        ))
    }
}

struct KeyspaceLogContext {
    pack_context: PackLogContext,
    logger: slog::Logger,
    started_at: Instant,
    completed_keyspaces: usize,
    keyspace_total: usize,
}

impl KeyspaceLogContext {
    fn new(
        pack_context: PackLogContext,
        keyspace_meta: &KeyspaceMeta,
        keyspace_index: usize,
        keyspace_total: usize,
        completed_keyspaces: usize,
    ) -> Self {
        Self {
            logger: pack_context.logger.new(slog::o!(
                "keyspace_id" => keyspace_meta.id,
                "keyspace_name" => keyspace_meta.name.clone(),
                "keyspace_index" => keyspace_index,
                "keyspace_total" => keyspace_total,
            )),
            pack_context,
            started_at: Instant::now(),
            completed_keyspaces,
            keyspace_total,
        }
    }

    fn phase(&self, phase: &'static str) -> PhaseLogContext {
        PhaseLogContext::new(&self.logger, phase)
    }

    fn finished_logger(&self, status: &'static str) -> slog::Logger {
        self.logger.new(slog::o!(
            "status" => status,
            "elapsed_ms" => elapsed_ms(&self.started_at),
        ))
    }

    fn finished_pack_logger(&self, status: &'static str) -> slog::Logger {
        self.pack_context.finished_logger(status).new(slog::o!(
            "completed_keyspaces" => self.completed_keyspaces,
            "keyspace_total" => self.keyspace_total,
        ))
    }
}

struct PhaseLogContext {
    logger: slog::Logger,
    started_at: Instant,
}

impl PhaseLogContext {
    fn new(logger: &slog::Logger, phase: &'static str) -> Self {
        Self {
            logger: logger.new(slog::o!("phase" => phase)),
            started_at: Instant::now(),
        }
    }

    fn finished_logger(&self, status: &'static str) -> slog::Logger {
        self.logger.new(slog::o!(
            "status" => status,
            "elapsed_ms" => elapsed_ms(&self.started_at),
        ))
    }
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

fn packed_meta_path(
    prefix: &str,
    backup_name: &str,
    pack_id: &str,
    keyspace: &KeyspaceMeta,
) -> String {
    let cluster_id = keyspace
        .config
        .get(SERVERLESS_CLUSTER_ID)
        .map_or("", String::as_str);
    format!(
        "{}{}_{}.meta",
        packed_meta_prefix(prefix, backup_name, pack_id),
        cluster_id,
        keyspace.name,
    )
}

fn validate_packed_keyspace(packed: &PackedBackup, keyspace: &KeyspaceMeta) -> Result<()> {
    if packed.get_keyspace_id() != keyspace.id || packed.get_keyspace_name() != keyspace.name {
        return Err(Error::Incompatible(format!(
            "packed backup metadata does not match selected keyspace {}",
            keyspace.id
        )));
    }
    if packed.get_shards().is_empty() {
        return Err(Error::Incompatible(format!(
            "packed backup for keyspace {} contains no shards",
            keyspace.id
        )));
    }

    let (keyspace_start, keyspace_end) = ApiV2::get_keyspace_range_by_id(keyspace.id);
    for shard in packed.get_shards() {
        validate_packed_shard_range(shard, keyspace.id, &keyspace_start, &keyspace_end)?;
    }
    Ok(())
}

fn validate_and_encode_packed_keyspace(
    packed: &PackedBackup,
    keyspace: &KeyspaceMeta,
) -> Result<Vec<u8>> {
    validate_packed_keyspace(packed, keyspace)?;
    Ok(protobuf::Message::write_to_bytes(packed).unwrap())
}

fn validate_packed_shard_range(
    shard: &ChangeSet,
    keyspace_id: u32,
    keyspace_start: &[u8],
    keyspace_end: &[u8],
) -> Result<()> {
    let mut current = shard;
    loop {
        if !current.has_snapshot() {
            return Err(Error::Incompatible(format!(
                "packed shard {} has no canonical snapshot for keyspace {}",
                current.get_shard_id(),
                keyspace_id
            )));
        }
        let snapshot = current.get_snapshot();
        let outer_start = snapshot.get_outer_start();
        let outer_end = snapshot.get_outer_end();
        if outer_start >= outer_end || outer_start < keyspace_start || outer_end > keyspace_end {
            return Err(Error::Incompatible(format!(
                "packed shard {} has a range outside keyspace {}",
                current.get_shard_id(),
                keyspace_id
            )));
        }
        if !current.has_parent() {
            return Ok(());
        }
        current = current.get_parent();
    }
}

fn list_completed_meta_paths(
    dfs: &dyn Dfs,
    log_context: &PackLogContext,
) -> Result<HashSet<String>> {
    // `Dfs::list_objects` prepends its configured DFS prefix. Supplying only
    // the path below that prefix keeps the listing scoped to this pack's
    // manifests and excludes both `new_tables/` and other pack IDs.
    let meta_prefix = packed_meta_prefix("", log_context.backup_name(), log_context.pack_id())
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
    slog::info!(log_context.logger, "pack backup checkpoint listed";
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

    log_context: PackLogContext,
    cluster_backup: ClusterBackupMeta,
    cluster: BackupCluster,
    keyspaces: Vec<KeyspaceMeta>,
    empty_keyspaces: Vec<String>,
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
    pub keyspace_select: PackKeyspaceSelectorConfig,
    pub offline: bool,

    /// An existing pack ID whose published manifests should be treated as
    /// checkpoints by `pack_backups_with_cfg`.
    #[serde(skip)]
    pub use_id: Option<String>,
}

/// Composable keyspace filters for batch packing.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[serde(default)]
pub struct PackKeyspaceSelectorConfig {
    /// Regular expression matched against `serverless_tenant_id`.
    pub tenant_id_like: Option<String>,
    /// Regular expression matched against `serverless_project_id`.
    pub project_id_like: Option<String>,
    /// Regular expression matched against `serverless_cluster_id`.
    pub cluster_id_like: Option<String>,
    /// Local path, or `dfs:<object-key>`, to a file containing one exact
    /// `serverless_cluster_id` per line.
    pub cluster_id_in: Option<PathBuf>,
    /// Regular expression matched against the keyspace name.
    pub name_like: Option<String>,
    /// Selected remainder of `keyspace_id % shard_total`.
    pub shard_number: Option<u32>,
    /// Modulus used with `shard_number`.
    pub shard_total: Option<u32>,
}

impl PackKeyspaceSelectorConfig {
    /// Selects one exact keyspace name through the regular-expression filter.
    pub fn for_name(name: &str) -> Self {
        Self {
            name_like: Some(format!("^{}$", regex::escape(name))),
            ..Default::default()
        }
    }
}

#[derive(Debug)]
struct PackKeyspaceSelector {
    tenant_id_like: Option<Regex>,
    project_id_like: Option<Regex>,
    cluster_id_like: Option<Regex>,
    cluster_id_in: Option<HashSet<String>>,
    name_like: Option<Regex>,
    shard: Option<(u32, u32)>,
    description: String,
}

impl PackKeyspaceSelector {
    fn from_config(config: &PackConfig, dfs: &dyn Dfs) -> Result<Self> {
        let select = &config.keyspace_select;
        let tenant_id_like = compile_selector_regexp("tenant-id-like", &select.tenant_id_like)?;
        let project_id_like = compile_selector_regexp("project-id-like", &select.project_id_like)?;
        let cluster_id_like = compile_selector_regexp("cluster-id-like", &select.cluster_id_like)?;
        let cluster_id_in = select
            .cluster_id_in
            .as_deref()
            .map(|path| load_cluster_ids(path, dfs))
            .transpose()?;
        let name_like = compile_selector_regexp("name-like", &select.name_like)?;
        let shard = match (select.shard_number, select.shard_total) {
            (None, None) => None,
            (Some(_), Some(total)) if total == 0 => {
                return Err(Error::Incompatible(format!(
                    "keyspace-select.shard-total must be greater than zero; got {total}"
                )));
            }
            (Some(number), Some(total)) if number >= total => {
                return Err(Error::Incompatible(format!(
                    "keyspace-select.shard-number must be less than shard-total; got {number} >= {total}"
                )));
            }
            (Some(number), Some(total)) => Some((number, total)),
            _ => {
                return Err(Error::Incompatible(
                    "keyspace-select.shard-number and shard-total must be specified together"
                        .to_owned(),
                ));
            }
        };
        if tenant_id_like.is_none()
            && project_id_like.is_none()
            && cluster_id_like.is_none()
            && cluster_id_in.is_none()
            && name_like.is_none()
            && shard.is_none()
        {
            return Err(Error::Incompatible(
                "at least one keyspace-select filter is required".to_owned(),
            ));
        }
        Ok(Self {
            tenant_id_like,
            project_id_like,
            cluster_id_like,
            cluster_id_in,
            name_like,
            shard,
            description: format!("{:?}", select),
        })
    }

    fn matches(&self, keyspace: &KeyspaceMeta) -> bool {
        let cluster_id = keyspace.config.get(SERVERLESS_CLUSTER_ID);
        matches_optional_config(
            &self.tenant_id_like,
            keyspace.config.get(SERVERLESS_TENANT_ID),
        ) && matches_optional_config(
            &self.project_id_like,
            keyspace.config.get(SERVERLESS_PROJECT_ID),
        ) && matches_optional_config(&self.cluster_id_like, cluster_id)
            && self
                .cluster_id_in
                .as_ref()
                .is_none_or(|cluster_ids| cluster_id.is_some_and(|id| cluster_ids.contains(id)))
            && self
                .name_like
                .as_ref()
                .is_none_or(|regex| regex.is_match(&keyspace.name))
            && self
                .shard
                .is_none_or(|(number, total)| keyspace.id % total == number)
    }

    fn description(&self) -> &str {
        &self.description
    }
}

fn load_cluster_ids(path: &Path, dfs: &dyn Dfs) -> Result<HashSet<String>> {
    if let Some(object_key) = path
        .to_str()
        .and_then(|path| path.strip_prefix(DFS_CLUSTER_ID_FILE_PREFIX))
    {
        if object_key.is_empty() {
            return Err(Error::Incompatible(
                "keyspace-select.cluster-id-in DFS object key must not be empty".to_owned(),
            ));
        }
        let data = dfs
            .get_runtime()
            .block_on(dfs.get_object(
                object_key.to_owned(),
                object_key.to_owned(),
                Default::default(),
            ))
            .map_err(|err| {
                Error::Other(box_err!(
                    "read keyspace-select.cluster-id-in DFS object {:?} failed: {}",
                    object_key,
                    err
                ))
            })?;
        return parse_cluster_ids(
            BufReader::new(data.as_ref()),
            &format!("DFS object {object_key:?}"),
        );
    }

    let file = File::open(path).map_err(|err| {
        Error::Other(box_err!(
            "open keyspace-select.cluster-id-in file {:?} failed: {}",
            path,
            err
        ))
    })?;
    parse_cluster_ids(BufReader::new(file), &format!("file {path:?}"))
}

fn parse_cluster_ids(reader: impl BufRead, source: &str) -> Result<HashSet<String>> {
    let mut cluster_ids = HashSet::new();
    for (line_index, line) in reader.lines().enumerate() {
        let line = line.map_err(|err| {
            Error::Other(box_err!(
                "read keyspace-select.cluster-id-in {} line {} failed: {}",
                source,
                line_index + 1,
                err
            ))
        })?;
        let cluster_id = line.trim();
        if !cluster_id.is_empty() {
            cluster_ids.insert(cluster_id.to_owned());
        }
    }
    Ok(cluster_ids)
}

fn compile_selector_regexp(field: &str, pattern: &Option<String>) -> Result<Option<Regex>> {
    let Some(pattern) = pattern else {
        return Ok(None);
    };
    if pattern.is_empty() {
        return Err(Error::Incompatible(format!(
            "keyspace-select.{field} must not be empty"
        )));
    }
    Regex::new(pattern).map(Some).map_err(|err| {
        Error::Incompatible(format!(
            "invalid keyspace-select.{field} regexp {pattern:?}: {err}"
        ))
    })
}

fn matches_optional_config(regex: &Option<Regex>, value: Option<&String>) -> bool {
    regex
        .as_ref()
        .is_none_or(|regex| value.is_some_and(|value| regex.is_match(value)))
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
    /// Selected keyspaces skipped because the backup contained no shard for
    /// them.
    pub empty_keyspaces: Vec<String>,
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
    let log_context = PackLogContext::new(pack_id, cfg.backup_name.clone(), Instant::now());
    slog::info!(log_context.logger, "pack backup started";
        "keyspace_select" => ?cfg.keyspace_select,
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
    let build =
        match PackContext::create_from_config_impl(&cfg, reporter, &log_context, use_checkpoint) {
            Ok(build) => build,
            Err(err) => {
                slog::error!(log_context.finished_logger("error"), "pack backup finished";
                    "completed_keyspaces" => 0,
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
    let (keyspaces, empty_keyspaces) = match context {
        Some(mut ctx) => {
            let keyspaces = runtime
                .block_on(ctx.execute_batch(&cfg.backup_name))?
                .into_iter()
                .map(|(copyable_path, packed_content)| PackedBackupMeta {
                    copyable_path,
                    packed_content,
                })
                .collect();
            (keyspaces, mem::take(&mut ctx.empty_keyspaces))
        }
        None => {
            slog::info!(log_context.finished_logger("success"), "pack backup finished";
                "completed_keyspaces" => 0,
                "skipped_keyspaces" => skipped_keyspaces.len(),
            );
            (Vec::new(), Vec::new())
        }
    };
    Ok(PackedBackupBatch {
        batch_prefix,
        keyspaces,
        skipped_keyspaces,
        empty_keyspaces,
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
        .filter(|keyspace| keyspace.state == ENABLED_KEYSPACE_STATE && selector.matches(keyspace))
        .collect::<Vec<_>>();
    selected.sort_by(|a, b| a.id.cmp(&b.id).then_with(|| a.name.cmp(&b.name)));
    selected.dedup_by_key(|keyspace| keyspace.id);
    if selected.is_empty() {
        return Err(Error::Incompatible(format!(
            "no keyspace matches selector {}",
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

    fn packed_backup_path(&self, backup_name: &str, keyspace: &KeyspaceMeta) -> String {
        packed_meta_path(
            &self.dfs.base_fs().get_prefix(),
            backup_name,
            self.log_context.pack_id(),
            keyspace,
        )
    }

    pub fn create_from_config(config: &PackConfig) -> Result<Self> {
        let log_context =
            PackLogContext::new(new_pack_id(), config.backup_name.clone(), Instant::now());
        let build =
            Self::create_from_config_impl(config, Arc::new(NoopReporter), &log_context, false)?;
        build.context.ok_or_else(|| {
            Error::Incompatible("pack context has no unprocessed keyspaces".to_owned())
        })
    }

    fn create_from_config_impl(
        config: &PackConfig,
        reporter: Arc<dyn ReportPackBackupStepTrait>,
        log_context: &PackLogContext,
        use_checkpoint: bool,
    ) -> Result<PackContextBuild> {
        let phase_log = log_context.phase(PHASE_SELECT_KEYSPACES);
        slog::info!(phase_log.logger, "pack backup phase started");
        let selection = (|| {
            let dfs = new_dfs_from_config(config.dfs.clone());
            let selector = PackKeyspaceSelector::from_config(config, dfs.as_ref())?;
            let hnd = dfs.get_runtime().handle();
            let completed_meta_paths = if use_checkpoint {
                list_completed_meta_paths(dfs.as_ref(), log_context)?
            } else {
                HashSet::new()
            };

            let (backup_meta, archive_reader) =
                load_norm_backup_meta(dfs.clone(), &config.backup_name)?;
            let (pd_client, keyspace_metas) = if config.offline {
                let pd_client = hnd.block_on(OfflinePd::new(
                    backup_meta.cluster_id,
                    backup_meta.keyspace_meta.clone(),
                ))?;
                let keyspaces = pd_client.get_all_keyspaces()?.into_values();
                let keyspace_metas = select_keyspaces(&selector, keyspaces)?;
                (Arc::new(pd_client) as Arc<dyn PdClient>, keyspace_metas)
            } else {
                let pd_client = Arc::new(create_pd_client(&config.security, &config.pd_config))
                    as Arc<dyn PdClient>;
                let pd_ctl =
                    PdControl::new(config.pd_config.clone(), pd_client.get_security_mgr())?;
                let keyspaces = hnd.block_on(list_keyspaces(&pd_ctl))?;
                let keyspace_metas = select_keyspaces(&selector, keyspaces)?;
                (pd_client, keyspace_metas)
            };
            let mut keyspaces = keyspace_metas;

            let dfs_prefix = dfs.get_prefix();
            let mut skipped_keyspaces = Vec::new();
            keyspaces.retain(|keyspace| {
                let completed = completed_meta_paths.contains(&packed_meta_path(
                    &dfs_prefix,
                    &config.backup_name,
                    log_context.pack_id(),
                    keyspace,
                ));
                if completed {
                    skipped_keyspaces.push(keyspace.name.clone());
                }
                !completed
            });

            if !config.offline {
                for keyspace in &keyspaces {
                    let enc = pd_client.get_keyspace_encryption(keyspace.id)?;
                    verify_packable_encryption(keyspace, &enc)?;
                }
            }
            Result::Ok((
                dfs,
                backup_meta,
                archive_reader,
                pd_client,
                keyspaces,
                skipped_keyspaces,
            ))
        })();
        let (dfs, backup_meta, archive_reader, pd_client, keyspaces, skipped_keyspaces) =
            match selection {
                Ok(selected) => selected,
                Err(err) => {
                    slog::error!(phase_log.finished_logger("error"), "pack backup phase finished";
                        "error" => %err,
                    );
                    return Err(err);
                }
            };
        slog::info!(phase_log.finished_logger("success"), "pack backup phase finished";
            "keyspace_total" => keyspaces.len() + skipped_keyspaces.len(),
            "remaining_keyspaces" => keyspaces.len(),
            "skipped_keyspaces" => skipped_keyspaces.len(),
        );

        let batch_prefix = format!(
            "{}/{}/",
            dfs.get_storage_name(),
            packed_batch_path(
                &dfs.get_prefix(),
                &config.backup_name,
                log_context.pack_id()
            )
        );
        if keyspaces.is_empty() {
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
            packed_batch_path(
                &tmpfs_config.prefix,
                &config.backup_name,
                log_context.pack_id()
            )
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
            keyspaces,
            log_context.clone(),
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
        let log_context = PackLogContext::new(new_pack_id(), String::new(), Instant::now());
        Self::create_from_env_for_keyspaces_with_context(
            env,
            backup_meta,
            archive_reader,
            keyspace_metas,
            log_context,
        )
    }

    fn create_from_env_for_keyspaces_with_context(
        env: PackEnv,
        backup_meta: ClusterBackupMeta,
        archive_reader: Option<ArchiveReader>,
        mut keyspaces: Vec<KeyspaceMeta>,
        log_context: PackLogContext,
    ) -> Result<Self> {
        keyspaces.sort_by(|a, b| a.id.cmp(&b.id).then_with(|| a.name.cmp(&b.name)));
        keyspaces.dedup_by_key(|keyspace| keyspace.id);
        let Some(first_keyspace) = keyspaces.first() else {
            return Err(Error::Incompatible(
                "batch pack requires at least one keyspace".to_owned(),
            ));
        };
        let phase_log = log_context.phase_with(
            PHASE_BUILD_SHARED_BASELINE,
            slog::o!(
                "keyspace_total" => keyspaces.len(),
            ),
        );
        slog::info!(phase_log.logger, "pack backup phase started");
        let cluster_id = match env.pd_client.get_cluster_id() {
            Ok(cluster_id) => cluster_id,
            Err(err) => {
                slog::error!(phase_log.finished_logger("error"), "pack backup phase finished";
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
            slog::error!(phase_log.finished_logger("error"), "pack backup phase finished";
                "error" => %err,
            );
            return Err(err);
        }

        let overlay_fs = Arc::new(OverlaidFs::new(
            Arc::clone(&env.dfs),
            Arc::clone(&env.tmpfs),
        ));
        let rfengine_keyspace_ids = keyspaces.iter().map(|keyspace| keyspace.id).collect();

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
            BackupCluster::new_baseline_opt_for_keyspaces(opt, rfengine_keyspace_ids)
        }) {
            Ok(cluster) => cluster,
            Err(err) => {
                slog::error!(phase_log.finished_logger("error"), "pack backup phase finished";
                    "error" => %err,
                );
                return Err(err);
            }
        };
        slog::info!(
            phase_log.finished_logger("success"),
            "pack backup phase finished"
        );

        Ok(Self {
            dfs: overlay_fs,
            log_context,
            cluster_backup: backup_meta,
            cluster,
            keyspaces,
            empty_keyspaces: Vec::new(),
            reporter: env.reporter,
            _temp_dir: env._temp_dir,
        })
    }

    pub fn set_reporter(&mut self, reporter: Arc<dyn ReportPackBackupStepTrait>) {
        self.reporter = reporter;
    }

    async fn create_pack(
        &mut self,
        keyspace_meta: &KeyspaceMeta,
        log_context: &KeyspaceLogContext,
    ) -> Result<PackedBackup> {
        self.reporter.report_step(PackBackupStep::ResolveLock);
        let phase_log = log_context.phase(PHASE_RESOLVE_LOCKS);
        slog::info!(phase_log.logger, "pack backup phase started");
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
                slog::error!(phase_log.finished_logger("error"), "pack backup phase finished";
                    "error" => %err,
                );
                return Err(err);
            }
        };
        slog::info!(phase_log.finished_logger("success"), "pack backup phase finished";
            "resolved_normal_locks" => resolved_locks.total_normal_locks_cnt,
            "resolved_txn_files" => resolved_locks.total_lock_txn_files_cnt,
            "resolved_shards" => resolved_locks.resolved_shards.len(),
        );
        self.cluster
            .add_shards_need_flush(&resolved_locks.resolved_shards);

        self.reporter.report_step(PackBackupStep::FlushShard);
        let phase_log = log_context.phase(PHASE_FLUSH_SHARDS);
        slog::info!(phase_log.logger, "pack backup phase started");
        let flushed_shards = match self.cluster.flush_shards(Duration::MAX) {
            Ok(flushed_shards) => flushed_shards,
            Err(err) => {
                slog::error!(phase_log.finished_logger("error"), "pack backup phase finished";
                    "error" => %err,
                );
                return Err(err);
            }
        };
        slog::info!(phase_log.finished_logger("success"), "pack backup phase finished";
            "flushed_shards" => flushed_shards,
        );

        self.reporter.report_step(PackBackupStep::CreateMeta);
        let phase_log = log_context.phase(PHASE_BUILD_MANIFEST);
        slog::info!(phase_log.logger, "pack backup phase started");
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
        slog::info!(phase_log.finished_logger("success"), "pack backup phase finished";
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
        keyspace: &KeyspaceMeta,
        log_context: &KeyspaceLogContext,
    ) -> Result<(String, PackedBackup)> {
        let manifest = self.create_pack(keyspace, log_context).await?;
        let json_content = validate_and_encode_packed_keyspace(&manifest, keyspace)?;
        let phase_log = log_context.phase(PHASE_PUBLISH_MANIFEST);
        slog::info!(phase_log.logger, "pack backup phase started");
        let output_path = self.packed_backup_path(save_to, keyspace);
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
            slog::error!(phase_log.finished_logger("error"), "pack backup phase finished";
                "error" => %err,
            );
            return Err(err);
        }
        let abs_output_path = format!("{}/{}", self.dfs.base_fs().get_storage_name(), output_path);
        slog::info!(phase_log.finished_logger("success"), "pack backup phase finished";
            "output_path" => abs_output_path.as_str(),
        );
        Ok((abs_output_path, manifest))
    }

    /// Executes all selected keyspaces serially and saves one independent
    /// packed-backup manifest per keyspace.
    pub async fn execute_batch(&mut self, save_to: &str) -> Result<Vec<(String, PackedBackup)>> {
        let keyspaces = mem::take(&mut self.keyspaces);
        if keyspaces.is_empty() {
            let err = Error::Incompatible("pack context has no unprocessed keyspaces".to_owned());
            slog::error!(self.log_context.finished_logger("error"), "pack backup finished";
                "completed_keyspaces" => 0,
                "keyspace_total" => 0,
                "error" => %err,
            );
            return Err(err);
        }

        if self.log_context.backup_name().is_empty() {
            self.log_context.set_backup_name(save_to);
        }
        let keyspace_total = keyspaces.len();
        slog::info!(self.log_context.logger, "pack backup execution started";
            "keyspace_total" => keyspace_total,
        );
        let mut packed = Vec::with_capacity(keyspace_total);
        for (index, keyspace) in keyspaces.into_iter().enumerate() {
            let keyspace_index = index + 1;
            let keyspace_log =
                self.log_context
                    .keyspace(&keyspace, keyspace_index, keyspace_total, packed.len());
            slog::info!(keyspace_log.logger, "pack backup keyspace started";
                "completed_keyspaces" => keyspace_log.completed_keyspaces,
            );
            self.reporter
                .report_step(PackBackupStep::CreateAdHocKvEngine);
            let phase_log = keyspace_log.phase(PHASE_RESET_KEYSPACE);
            slog::info!(phase_log.logger, "pack backup phase started");
            let reset_result =
                maybe_block_in_place(|| self.cluster.reset_keyspace(keyspace.id, keyspace.id));
            match reset_result {
                Ok(()) => {
                    slog::info!(
                        phase_log.finished_logger("success"),
                        "pack backup phase finished"
                    );
                }
                Err(Error::BackupEmptyForKeyspace(_)) => {
                    slog::warn!(phase_log.finished_logger("skipped"), "pack backup phase finished";
                        "reason" => "empty_backup",
                    );
                    slog::warn!(keyspace_log.finished_logger("skipped"), "pack backup keyspace finished";
                        "reason" => "empty_backup",
                    );
                    self.empty_keyspaces.push(keyspace.name.clone());
                    continue;
                }
                Err(err) => {
                    slog::error!(phase_log.finished_logger("error"), "pack backup phase finished";
                        "error" => %err,
                    );
                    slog::error!(keyspace_log.finished_logger("error"), "pack backup keyspace finished";
                        "error" => %err,
                    );
                    slog::error!(keyspace_log.finished_pack_logger("error"), "pack backup finished";
                        "error" => %err,
                    );
                    return Err(err);
                }
            }
            let packed_keyspace = match self
                .execute_keyspace(save_to, &keyspace, &keyspace_log)
                .await
            {
                Ok(packed_keyspace) => packed_keyspace,
                Err(err) => {
                    slog::error!(keyspace_log.finished_logger("error"), "pack backup keyspace finished";
                        "error" => %err,
                    );
                    slog::error!(keyspace_log.finished_pack_logger("error"), "pack backup finished";
                        "error" => %err,
                    );
                    return Err(err);
                }
            };
            slog::info!(keyspace_log.finished_logger("success"), "pack backup keyspace finished";
                "completed_keyspaces" => keyspace_log.completed_keyspaces + 1,
                "output_path" => packed_keyspace.0.as_str(),
            );
            packed.push(packed_keyspace);
        }
        slog::info!(self.log_context.finished_logger("success"), "pack backup finished";
            "completed_keyspaces" => packed.len(),
            "empty_keyspaces" => self.empty_keyspaces.len(),
            "keyspace_total" => keyspace_total,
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
        if self.keyspaces.len() != 1 {
            return Err(Error::Incompatible(format!(
                "single-keyspace execute selected {} keyspaces",
                self.keyspaces.len()
            )));
        }
        let keyspace_id = self.keyspaces[0].id;
        self.execute_batch(save_to)
            .await?
            .pop()
            .ok_or(Error::BackupEmptyForKeyspace(keyspace_id))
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
            state: ENABLED_KEYSPACE_STATE.to_owned(),
            ..Default::default()
        }
    }

    fn keyspace_with_config(id: u32, name: &str, config: &[(&str, &str)]) -> KeyspaceMeta {
        KeyspaceMeta {
            config: config
                .iter()
                .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
                .collect(),
            ..keyspace(id, name)
        }
    }

    fn packed_backup_for(keyspace: &KeyspaceMeta) -> PackedBackup {
        let mut packed = PackedBackup::new();
        packed.set_keyspace_id(keyspace.id);
        packed.set_keyspace_name(keyspace.name.clone());
        packed
    }

    fn shard_for_keyspace(keyspace_id: u32, shard_id: u64) -> ChangeSet {
        let (keyspace_start, keyspace_end) = ApiV2::get_keyspace_range_by_id(keyspace_id);
        let mut shard = ChangeSet::new();
        shard.set_shard_id(shard_id);
        shard.mut_snapshot().set_outer_start(keyspace_start);
        shard.mut_snapshot().set_outer_end(keyspace_end);
        shard
    }

    #[test]
    fn test_validate_and_encode_packed_keyspace_rejects_invalid_metadata_and_shards() {
        let keyspace = keyspace(7, "tenant-7");
        let mut valid = packed_backup_for(&keyspace);
        valid.mut_shards().push(shard_for_keyspace(keyspace.id, 1));

        let mut wrong_id = valid.clone();
        wrong_id.set_keyspace_id(keyspace.id + 1);

        let mut wrong_name = valid.clone();
        wrong_name.set_keyspace_name("another-keyspace".to_owned());

        let no_shards = packed_backup_for(&keyspace);

        let mut no_snapshot = packed_backup_for(&keyspace);
        let mut shard = ChangeSet::new();
        shard.set_shard_id(1);
        no_snapshot.mut_shards().push(shard);

        let mut initial_flush = valid.clone();
        let snapshot = initial_flush.mut_shards()[0].take_snapshot();
        initial_flush.mut_shards()[0].set_initial_flush(snapshot);

        let mut restore_shard = valid.clone();
        let snapshot = restore_shard.mut_shards()[0].take_snapshot();
        restore_shard.mut_shards()[0].set_restore_shard(snapshot);

        let mut foreign_range = packed_backup_for(&keyspace);
        foreign_range
            .mut_shards()
            .push(shard_for_keyspace(keyspace.id + 1, 1));

        let mut empty_range = valid.clone();
        let outer_start = empty_range.get_shards()[0]
            .get_snapshot()
            .get_outer_start()
            .to_vec();
        empty_range.mut_shards()[0]
            .mut_snapshot()
            .set_outer_end(outer_start);

        let mut foreign_parent = valid.clone();
        foreign_parent.mut_shards()[0].set_parent(shard_for_keyspace(keyspace.id + 1, 2));

        let cases = [
            ("valid", valid, None),
            ("wrong ID", wrong_id, Some("metadata does not match")),
            ("wrong name", wrong_name, Some("metadata does not match")),
            ("no shards", no_shards, Some("contains no shards")),
            (
                "no snapshot",
                no_snapshot,
                Some("has no canonical snapshot"),
            ),
            (
                "initial flush",
                initial_flush,
                Some("has no canonical snapshot"),
            ),
            (
                "restore shard",
                restore_shard,
                Some("has no canonical snapshot"),
            ),
            (
                "foreign shard range",
                foreign_range,
                Some("range outside keyspace"),
            ),
            (
                "empty shard range",
                empty_range,
                Some("range outside keyspace"),
            ),
            (
                "foreign parent range",
                foreign_parent,
                Some("range outside keyspace"),
            ),
        ];
        for (case, packed, expected_error) in cases {
            let result = validate_and_encode_packed_keyspace(&packed, &keyspace);
            match expected_error {
                None => assert!(result.is_ok(), "{case}: {result:?}"),
                Some(expected_error) => {
                    let err = result.unwrap_err().to_string();
                    assert!(err.contains(expected_error), "{case}: {err:?}");
                }
            }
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

        let meta_paths = [
            (
                keyspace_with_config(1, "tenant-1", &[(SERVERLESS_CLUSTER_ID, "4660")]),
                "root/packed_backup/native/backup/pack/meta/4660_tenant-1.meta",
            ),
            (
                keyspace(2, "tenant-2"),
                "root/packed_backup/native/backup/pack/meta/_tenant-2.meta",
            ),
            (
                keyspace_with_config(3, "tenant-3", &[(SERVERLESS_CLUSTER_ID, "invalid")]),
                "root/packed_backup/native/backup/pack/meta/invalid_tenant-3.meta",
            ),
        ];
        for (keyspace, expected) in meta_paths {
            assert_eq!(
                packed_meta_path("root", "backup", "pack", &keyspace),
                expected
            );
        }
    }

    #[test]
    fn test_pack_keyspace_selector_validation_and_matching() {
        let cluster_ids_file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(cluster_ids_file.path(), " 101 \n\n202\r\n").unwrap();
        let dfs_object_key = "selectors/cluster-ids";
        let dfs = kvengine::dfs::test_util::new_test_s3fs(b" 101 \n\n202\r\n");
        dfs.get_runtime()
            .block_on(dfs.put_object(
                dfs_object_key.to_owned(),
                bytes::Bytes::new(),
                dfs_object_key.to_owned(),
            ))
            .unwrap();
        let candidates = vec![
            keyspace_with_config(
                3,
                "tenant-03",
                &[
                    (SERVERLESS_TENANT_ID, "alpha"),
                    (SERVERLESS_PROJECT_ID, "project-1"),
                    (SERVERLESS_CLUSTER_ID, "101"),
                ],
            ),
            keyspace_with_config(
                4,
                "tenant-04",
                &[
                    (SERVERLESS_TENANT_ID, "alpha"),
                    (SERVERLESS_PROJECT_ID, "project-2"),
                    (SERVERLESS_CLUSTER_ID, "101"),
                ],
            ),
            keyspace_with_config(
                7,
                "system",
                &[
                    (SERVERLESS_TENANT_ID, "beta"),
                    (SERVERLESS_PROJECT_ID, "project-1"),
                    (SERVERLESS_CLUSTER_ID, "202"),
                ],
            ),
            keyspace(11, "literal.+"),
            KeyspaceMeta {
                state: "TOMBSTONE".to_owned(),
                ..keyspace_with_config(
                    15,
                    "tenant-15",
                    &[
                        (SERVERLESS_TENANT_ID, "alpha"),
                        (SERVERLESS_PROJECT_ID, "project-1"),
                        (SERVERLESS_CLUSTER_ID, "101"),
                    ],
                )
            },
        ];

        let cases = [
            (
                PackKeyspaceSelectorConfig {
                    tenant_id_like: Some("^alpha$".to_owned()),
                    ..Default::default()
                },
                vec![3, 4],
            ),
            (
                PackKeyspaceSelectorConfig {
                    project_id_like: Some("^project-1$".to_owned()),
                    ..Default::default()
                },
                vec![3, 7],
            ),
            (
                PackKeyspaceSelectorConfig {
                    cluster_id_like: Some("^101$".to_owned()),
                    ..Default::default()
                },
                vec![3, 4],
            ),
            (
                PackKeyspaceSelectorConfig {
                    cluster_id_in: Some(cluster_ids_file.path().to_owned()),
                    ..Default::default()
                },
                vec![3, 4, 7],
            ),
            (
                PackKeyspaceSelectorConfig {
                    cluster_id_in: Some(PathBuf::from(format!(
                        "{DFS_CLUSTER_ID_FILE_PREFIX}{dfs_object_key}"
                    ))),
                    ..Default::default()
                },
                vec![3, 4, 7],
            ),
            (
                PackKeyspaceSelectorConfig {
                    name_like: Some(r"^tenant-\d+$".to_owned()),
                    ..Default::default()
                },
                vec![3, 4],
            ),
            (PackKeyspaceSelectorConfig::for_name("literal.+"), vec![11]),
            (
                PackKeyspaceSelectorConfig {
                    shard_number: Some(3),
                    shard_total: Some(4),
                    ..Default::default()
                },
                vec![3, 7, 11],
            ),
            (
                PackKeyspaceSelectorConfig {
                    tenant_id_like: Some("^alpha$".to_owned()),
                    project_id_like: Some("^project-1$".to_owned()),
                    cluster_id_like: Some("^101$".to_owned()),
                    cluster_id_in: Some(cluster_ids_file.path().to_owned()),
                    name_like: Some(r"^tenant-\d+$".to_owned()),
                    shard_number: Some(3),
                    shard_total: Some(4),
                },
                vec![3],
            ),
        ];
        for (keyspace_select, expected) in cases {
            let config = PackConfig {
                keyspace_select,
                ..Default::default()
            };
            let selector = PackKeyspaceSelector::from_config(&config, &dfs).unwrap();
            let selected = select_keyspaces(&selector, candidates.clone()).unwrap();
            assert_eq!(
                selected
                    .iter()
                    .map(|keyspace| keyspace.id)
                    .collect::<Vec<_>>(),
                expected
            );
        }

        let missing_cluster_ids_dir = tempfile::tempdir().unwrap();
        let invalid = [
            (PackKeyspaceSelectorConfig::default(), "at least one"),
            (
                PackKeyspaceSelectorConfig {
                    tenant_id_like: Some(String::new()),
                    ..Default::default()
                },
                "tenant-id-like must not be empty",
            ),
            (
                PackKeyspaceSelectorConfig {
                    project_id_like: Some("[".to_owned()),
                    ..Default::default()
                },
                "invalid keyspace-select.project-id-like",
            ),
            (
                PackKeyspaceSelectorConfig {
                    cluster_id_like: Some(String::new()),
                    ..Default::default()
                },
                "cluster-id-like must not be empty",
            ),
            (
                PackKeyspaceSelectorConfig {
                    cluster_id_in: Some(missing_cluster_ids_dir.path().join("missing")),
                    ..Default::default()
                },
                "open keyspace-select.cluster-id-in file",
            ),
            (
                PackKeyspaceSelectorConfig {
                    cluster_id_in: Some(PathBuf::from(DFS_CLUSTER_ID_FILE_PREFIX)),
                    ..Default::default()
                },
                "DFS object key must not be empty",
            ),
            (
                PackKeyspaceSelectorConfig {
                    name_like: Some("[".to_owned()),
                    ..Default::default()
                },
                "invalid keyspace-select.name-like",
            ),
            (
                PackKeyspaceSelectorConfig {
                    shard_number: Some(0),
                    ..Default::default()
                },
                "must be specified together",
            ),
            (
                PackKeyspaceSelectorConfig {
                    shard_total: Some(1),
                    ..Default::default()
                },
                "must be specified together",
            ),
            (
                PackKeyspaceSelectorConfig {
                    shard_number: Some(0),
                    shard_total: Some(0),
                    ..Default::default()
                },
                "must be greater than zero",
            ),
            (
                PackKeyspaceSelectorConfig {
                    shard_number: Some(3),
                    shard_total: Some(3),
                    ..Default::default()
                },
                "must be less than shard-total",
            ),
        ];
        for (keyspace_select, expected) in invalid {
            let config = PackConfig {
                keyspace_select,
                ..Default::default()
            };
            let err = PackKeyspaceSelector::from_config(&config, &dfs)
                .unwrap_err()
                .to_string();
            assert!(err.contains(expected), "{err:?}");
        }

        let config = PackConfig {
            keyspace_select: PackKeyspaceSelectorConfig {
                name_like: Some("missing".to_owned()),
                ..Default::default()
            },
            ..Default::default()
        };
        let selector = PackKeyspaceSelector::from_config(&config, &dfs).unwrap();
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
    use kvproto::keyspacepb::{KeyspaceMeta as ProtoKeyspaceMeta, KeyspaceState};
    use pd_client::{PdClient, PdFuture, pd_control::KeyspaceMeta};
    use protobuf::Message;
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

        /// Loads the state-bearing protobuf metadata for an exact keyspace
        /// name.
        pub fn get_keyspace_by_name(&self, keyspace: &str) -> Result<KeyspaceMeta> {
            fail::fail_point!("offline_pd::mock_get_keyspace_by_name", |_| {
                let id: u32 = keyspace.strip_prefix("ks").unwrap().parse().unwrap();
                Ok(KeyspaceMeta {
                    id,
                    name: keyspace.to_owned(),
                    state: "ENABLED".to_owned(),
                    ..Default::default()
                })
            });
            let id = self.keyspace_id(keyspace)?;
            let value = self
                .etcd
                .get(&keyspace_meta_key(id, self.cluster_id))
                .ok_or_else(|| {
                    Error::Other(box_err!(
                        "keyspace {} metadata not found in the backup PD meta; cluster id = {}",
                        keyspace,
                        self.cluster_id
                    ))
                })?;
            parse_keyspace_meta(value)
        }

        pub fn get_all_keyspaces(&self) -> Result<HashMap<u32, KeyspaceMeta>> {
            let mut res = HashMap::new();

            fail::fail_point!("offline_pd::mock_get_keyspace_by_name", |_| {
                for i in 0..100 {
                    let mut meta = KeyspaceMeta::default();
                    meta.id = i;
                    meta.name = format!("ks{i}");
                    meta.state = "ENABLED".to_owned();
                    res.insert(i, meta);
                }
                Ok(res.clone())
            });

            let prefix = keyspace_meta_prefix_key(self.cluster_id);
            for (k, v) in self.etcd.range(prefix.clone()..) {
                if !k.starts_with(&prefix) {
                    break;
                }
                let meta = parse_keyspace_meta(v)?;
                res.insert(meta.id, meta);
            }

            Ok(res)
        }
    }

    fn keyspace_id_key(keyspace: &str, cluster_id: u64) -> Vec<u8> {
        format!("/pd/{}/keyspaces/id/{}", cluster_id, keyspace).into_bytes()
    }

    fn keyspace_meta_key(keyspace_id: u32, cluster_id: u64) -> Vec<u8> {
        format!("/pd/{}/keyspaces/meta/{:08}", cluster_id, keyspace_id).into_bytes()
    }

    fn keyspace_meta_prefix_key(cluster_id: u64) -> Vec<u8> {
        format!("/pd/{}/keyspaces/meta/", cluster_id).into_bytes()
    }

    fn parse_keyspace_meta(value: &[u8]) -> Result<KeyspaceMeta> {
        let mut proto = ProtoKeyspaceMeta::default();
        proto.merge_from_bytes(value).map_err(|err| {
            Error::Other(box_err!("parse keyspace metadata protobuf failed: {}", err))
        })?;
        let state = match proto.get_state() {
            KeyspaceState::Enabled => "ENABLED",
            KeyspaceState::Disabled => "DISABLED",
            KeyspaceState::Archived => "ARCHIVED",
            KeyspaceState::Tombstone => "TOMBSTONE",
        };
        Ok(KeyspaceMeta {
            id: proto.get_id(),
            name: proto.get_name().to_owned(),
            state: state.to_owned(),
            created_at: proto.get_created_at().try_into().map_err(|_| {
                Error::Other(box_err!(
                    "keyspace {} has a negative creation timestamp",
                    proto.get_id()
                ))
            })?,
            state_changed_at: proto.get_state_changed_at().try_into().map_err(|_| {
                Error::Other(box_err!(
                    "keyspace {} has a negative state change timestamp",
                    proto.get_id()
                ))
            })?,
            config: proto.get_config().clone(),
        })
    }
}
