// Copyright 2026 PingCAP, Inc.

use std::{
    collections::{BTreeMap, HashMap},
    fmt::Display,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use chrono::Utc;
use cloud_encryption::MasterKey;
use engine_traits::GetObjectOptions;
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
use rfenginepb::ClusterBackupMeta;
use rfstore::store::PdIdAllocator;
use security::SecurityConfig;
use tempfile::{Builder as TempDirBuilder, TempDir};
use tikv_util::{box_err, box_try, config::ReadableSize, info, warn};
use tokio::runtime::RuntimeFlavor;
use txn_types::TimeStamp;
use uuid::Uuid;

use self::offline_pd::OfflinePd;
use crate::{
    Result,
    archive::ArchiveReader,
    backup::packed_backup_prefixed,
    common::PACKED_META_NAME_FORMAT,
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

const DEFAULT_UNKNOWN_FILE_SIZE_BYTES: u64 = 1024 * 1024; // 1MiB
const ENABLED_KEYSPACE_STATE: &str = "ENABLED";

fn ensure_keyspace_enabled(keyspace: KeyspaceMeta) -> Result<KeyspaceMeta> {
    if keyspace.state != ENABLED_KEYSPACE_STATE {
        return Err(Error::Incompatible(format!(
            "keyspace {} is {}, only ENABLED keyspaces can be packed",
            keyspace.name, keyspace.state
        )));
    }
    Ok(keyspace)
}

fn keyspace_meta_key(keyspace_id: u32, cluster_id: u64) -> Vec<u8> {
    format!("/pd/{cluster_id}/keyspaces/meta/{keyspace_id:08}").into_bytes()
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
        for file in snap
            .get_fts_l0_files()
            .iter()
            .chain(snap.get_fts_l1_files())
        {
            let size = (file.meta_offset as f64 * TABLE_SIZE_MULTIPLIER) as u64;
            if size > 0 {
                sizes.insert(file.id, size);
            }
        }
        for file in snap.get_fts_l2_files() {
            let size = (file.meta_offset as f64 * TABLE_SIZE_MULTIPLIER) as u64;
            if size > 0 {
                sizes.insert(file.id, size);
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

    cluster_backup: ClusterBackupMeta,
    cluster: BackupCluster,
    keyspace_meta: KeyspaceMeta,
    reporter: Arc<dyn ReportPackBackupStepTrait>,

    _temp_dir: Option<TempDir>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct PackConfig {
    pub dfs: DFSConfig,
    pub security: SecurityConfig,

    pub data_dir: Option<PathBuf>,
    pub backup_name: String,

    pub keyspace_name: String,
}

pub struct PackedBackupMeta {
    pub copyable_path: String,
    pub packed_content: PackedBackup,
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

pub fn pack_backup_with_cfg(
    reporter: Arc<dyn ReportPackBackupStepTrait>,
    cfg: PackConfig,
) -> Result<PackedBackupMeta> {
    info!("Welcome to pack backup."; "cfg" => ?cfg);
    // `ctx.execute` contains `load_tables_by_id` which is blocking.
    // If execute it in the dfs runtime, it may block the whole dfs runtime
    // which finally sticks the whole procedure.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut ctx = PackContext::create_from_config(&cfg)?;
    ctx.set_reporter(reporter);

    let (path, content) = runtime.block_on(ctx.execute(&cfg.backup_name))?;
    Ok(PackedBackupMeta {
        copyable_path: path,
        packed_content: content,
    })
}

pub struct PackEnv {
    pub pd_client: Arc<dyn PdClient>,
    pub dfs: Arc<dyn Dfs>,
    pub tmpfs: Arc<dyn Dfs>,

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

impl PackContext {
    pub fn overlay_fs(&self) -> &OverlaidFs {
        &self.dfs
    }

    fn packed_backup_path(&self, backup_name: &str) -> String {
        let now = Utc::now();
        packed_backup_prefixed(
            &self.dfs.base_fs().get_prefix(),
            &format!(
                "native/{}/{}/{}.packed.meta",
                backup_name,
                self.keyspace_meta.name,
                now.format(PACKED_META_NAME_FORMAT)
            ),
        )
    }

    pub fn create_from_config(config: &PackConfig) -> Result<Self> {
        let dfs = new_dfs_from_config(config.dfs.clone());
        let hnd = dfs.get_runtime().handle();

        let (backup_meta, archive_reader) =
            load_norm_backup_meta(dfs.clone(), &config.backup_name)?;
        let pd_client = hnd.block_on(OfflinePd::new(
            backup_meta.cluster_id,
            backup_meta.keyspace_meta.clone(),
        ))?;
        let keyspace_meta =
            ensure_keyspace_enabled(pd_client.get_keyspace_by_name(&config.keyspace_name)?)?;
        let pd_client = Arc::new(pd_client) as Arc<dyn PdClient>;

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
        tmpfs_config.prefix = packed_backup_prefixed(
            &tmpfs_config.prefix,
            &format!("native/{}/new_tables", config.backup_name),
        );
        let tmpfs = new_dfs_from_config(tmpfs_config);

        let env = PackEnv {
            pd_client,
            dfs,
            tmpfs,
            work_path,
            _temp_dir,
            restore_conf,
            reporter: Arc::new(NoopReporter),
        };
        Self::create_from_env(env, backup_meta, archive_reader, keyspace_meta)
    }

    pub fn create_from_env(
        env: PackEnv,
        backup_meta: ClusterBackupMeta,
        archive_reader: Option<ArchiveReader>,
        keyspace_meta: KeyspaceMeta,
    ) -> Result<Self> {
        env.reporter
            .report_step(PackBackupStep::CreateAdHocKvEngine);

        let overlay_fs = Arc::new(OverlaidFs::new(
            Arc::clone(&env.dfs),
            Arc::clone(&env.tmpfs),
        ));

        let opt = BackupClusterOptions {
            cluster_meta: backup_meta.clone(),
            path: env.work_path,
            pd_client: env.pd_client.clone(),
            // pack backup don't need pd-ctl
            pd_control: None,
            dfs: env.dfs.clone(),
            restore_conf: env.restore_conf,
            object_cache: None,
            keyspace_id: keyspace_meta.id,
            target_keyspace_id: keyspace_meta.id,
            truncate_ts: backup_meta.backup_ts,
            archiving: false,
            archive_reader,
            load_all_tables: false,
            override_dfs: Some(Arc::clone(&overlay_fs) as Arc<dyn Dfs>),
            offline_packing: true,
            master_key: None,
        };
        let cluster = maybe_block_in_place(|| BackupCluster::new_opt(opt))?;

        Ok(Self {
            dfs: overlay_fs,
            cluster_backup: backup_meta,
            cluster,
            keyspace_meta,
            reporter: env.reporter,
            _temp_dir: env._temp_dir,
        })
    }

    pub fn set_reporter(&mut self, reporter: Arc<dyn ReportPackBackupStepTrait>) {
        self.reporter = reporter;
    }

    async fn create_pack(&mut self) -> Result<PackedBackup> {
        self.reporter.report_step(PackBackupStep::ResolveLock);
        let lock_resolver = LockResolver::new(
            self.cluster.tag(),
            self.cluster.get_kvengine(),
            self.cluster_backup.backup_ts,
            1024,
            self.cluster.get_shard_meta_getter(),
        );
        let resolved_locks = lock_resolver.resolve_locks().await?;
        self.cluster
            .add_shards_need_flush(&resolved_locks.resolved_shards);

        self.reporter.report_step(PackBackupStep::FlushShard);
        self.cluster.flush_shards(Duration::MAX)?;

        self.reporter.report_step(PackBackupStep::CreateMeta);
        let vers = self.cluster.get_kvengine().get_all_shard_id_vers();
        let mut packed = PackedBackup::new();
        packed.set_backup_ts(self.cluster_backup.backup_ts);
        packed.set_cluster_id(self.cluster_backup.cluster_id);
        packed.set_safe_ts(self.cluster_backup.safe_ts);
        packed.set_keyspace_id(self.keyspace_meta.id);
        packed.set_keyspace_name(self.keyspace_meta.name.clone());
        if let Some(keyspace_meta) = self.cluster_backup.keyspace_meta.get(&keyspace_meta_key(
            self.keyspace_meta.id,
            self.cluster_backup.cluster_id,
        )) {
            packed.set_keyspace_meta(keyspace_meta.clone());
        }
        packed.set_keyspace_size({
            let mut size = 0;
            for shard in self.cluster_backup.stores.iter() {
                size += shard
                    .keyspace_size
                    .get(&self.keyspace_meta.id)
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
        packed.set_content_file_refs(self.engine_files().into());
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

    /// execute the pack procedure and save the packed backup with the specified
    /// name.
    ///
    /// # Returns
    ///
    /// A tuple contains the full path (`<bucket>/<key>`) to the saved backup
    /// meta and the content of backup meta.
    pub async fn execute(&mut self, save_to: &str) -> Result<(String, PackedBackup)> {
        let manifest = self.create_pack().await?;
        let output_path = self.packed_backup_path(save_to);
        let json_content = protobuf::Message::write_to_bytes(&manifest).unwrap();
        self.dfs
            .base_fs()
            .put_object(
                output_path.clone(),
                json_content.into(),
                output_path.clone(),
            )
            .await?;
        let abs_output_path = format!("{}/{}", self.dfs.base_fs().get_storage_name(), output_path);
        Ok((abs_output_path, manifest))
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
            None,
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
            let is_blob = file.file_type == FileType::Blob as u32;
            let new_id = if is_blob {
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
                if is_blob {
                    return install_blob_file(dfs, &source_key, &target_key).await;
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
        for file in snap.mut_fts_l0_files().iter_mut() {
            remap(&mut file.id, "FtsPackedFile")?;
        }
        for file in snap.mut_fts_l1_files().iter_mut() {
            remap(&mut file.id, "FtsPackedFile")?;
        }
        for file in snap.mut_fts_l2_files().iter_mut() {
            remap(&mut file.id, "FtsDedicatedFile")?;
        }
        for pending_l0_id in snap.mut_fts_pending_l0_ids() {
            remap(pending_l0_id, "FtsPendingColumnarL0")?;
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

        /// Loads the state-bearing metadata backed up for an exact keyspace.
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
                .get(&super::keyspace_meta_key(id, self.cluster_id))
                .ok_or_else(|| {
                    Error::Other(box_err!(
                        "keyspace {} metadata not found in the backup PD meta; cluster id = {}",
                        keyspace,
                        self.cluster_id
                    ))
                })?;
            let meta = parse_keyspace_meta(value)?;
            validate_keyspace_identity(&meta, id, keyspace)?;
            Ok(meta)
        }

        /// Loads all parseable keyspaces and counts metadata records that were
        /// skipped.
        pub fn get_all_keyspaces(&self) -> Result<(HashMap<u32, KeyspaceMeta>, usize)> {
            let mut res = HashMap::new();

            fail::fail_point!("offline_pd::mock_get_keyspace_by_name", |_| {
                for i in 0..100 {
                    let mut meta = KeyspaceMeta::default();
                    meta.id = i;
                    meta.name = format!("ks{i}");
                    meta.state = "ENABLED".to_owned();
                    res.insert(i, meta);
                }
                Ok((res.clone(), 0))
            });

            let mut skipped = 0;
            let prefix = keyspace_meta_prefix_key(self.cluster_id);
            for (k, v) in self.etcd.range(prefix.clone()..) {
                if !k.starts_with(&prefix) {
                    break;
                }
                match parse_keyspace_meta(v) {
                    Ok(meta) => {
                        res.insert(meta.id, meta);
                    }
                    Err(_) => skipped += 1,
                }
            }

            Ok((res, skipped))
        }
    }

    fn keyspace_id_key(keyspace: &str, cluster_id: u64) -> Vec<u8> {
        format!("/pd/{}/keyspaces/id/{}", cluster_id, keyspace).into_bytes()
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

    fn validate_keyspace_identity(
        meta: &KeyspaceMeta,
        expected_id: u32,
        expected_name: &str,
    ) -> Result<()> {
        if (meta.id, meta.name.as_str()) != (expected_id, expected_name) {
            return Err(Error::Incompatible(format!(
                "backup metadata itself is inconsistent (this should be extremely rare): \
                 keyspace name {:?} maps to ID {}, but the referenced metadata contains name {:?} \
                 and ID {}",
                expected_name, expected_id, meta.name, meta.id
            )));
        }
        Ok(())
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[tokio::test]
        async fn test_get_keyspace_by_name_validates_metadata_identity() {
            const CLUSTER_ID: u64 = 42;
            const MAPPED_ID: u32 = 7;
            const REQUESTED_NAME: &str = "requested";

            for (case, metadata_id, metadata_name, accepted) in [
                ("matching identity", MAPPED_ID, REQUESTED_NAME, true),
                ("mismatched ID", MAPPED_ID + 1, REQUESTED_NAME, false),
                ("mismatched name", MAPPED_ID, "other", false),
                ("default identity", 0, "", false),
            ] {
                let mut proto = ProtoKeyspaceMeta::default();
                proto.set_id(metadata_id);
                proto.set_name(metadata_name.to_owned());
                proto.set_state(KeyspaceState::Enabled);

                let keyspace_meta = HashMap::from([
                    (
                        keyspace_id_key(REQUESTED_NAME, CLUSTER_ID),
                        MAPPED_ID.to_string().into_bytes(),
                    ),
                    (
                        super::super::keyspace_meta_key(MAPPED_ID, CLUSTER_ID),
                        proto.write_to_bytes().unwrap(),
                    ),
                ]);
                let pd = OfflinePd::new(CLUSTER_ID, keyspace_meta).await.unwrap();

                let result = pd.get_keyspace_by_name(REQUESTED_NAME);
                assert_eq!(result.is_ok(), accepted, "case: {case}, result: {result:?}");
                if let Err(err) = result {
                    assert!(
                        err.to_string().contains(
                            "backup metadata itself is inconsistent \
                             (this should be extremely rare)"
                        ),
                        "case: {case}, error: {err}"
                    );
                }
            }
        }
    }
}

lazy_static::lazy_static! {
    /// Serializes blob file installs by destination key, see `install_blob_file`.
    static ref BLOB_INSTALL_LOCKS: KeyedMutex = KeyedMutex::default();
}

/// Copies the blob file at `source_key` to `target_key`.
///
/// Blob files keep their IDs, see `rewrite_changeset`, so one may already be in
/// place: copied by a failed attempt or an earlier restore of this backup, or
/// the original in the source cluster. The existing file is kept only if it
/// holds the same bytes; the final retain of the restore clears any removal
/// mark on it. File IDs are not unique across clusters, so a different file
/// under the same ID fails the install.
///
/// Installs of the same key are serialized within the process, so two
/// concurrent unpacks cannot both find the file absent and then overwrite each
/// other. This relies on restores running in a single process (a single-replica
/// StatefulSet); unpacks from other processes into the same cluster are not
/// coordinated.
async fn install_blob_file(dfs: &dyn Dfs, source_key: &str, target_key: &str) -> Result<()> {
    let _guard = BLOB_INSTALL_LOCKS.lock(target_key).await;
    if dfs
        .exist(target_key.to_owned(), target_key.to_owned())
        .await?
    {
        if !is_same_object(dfs, source_key, target_key).await? {
            return Err(Error::Incompatible(format!(
                "blob file {} conflicts with a different existing file",
                target_key
            )));
        }
        return Ok(());
    }
    dfs.raw_copy_object(source_key, target_key, None, None)
        .await?;
    Ok(())
}

/// Async mutexes keyed by string. A key's mutex exists only while some task
/// holds or waits for it.
#[derive(Default)]
struct KeyedMutex {
    mutexes: std::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}

impl KeyedMutex {
    async fn lock(&self, key: &str) -> KeyedMutexGuard<'_> {
        let mutex = self
            .mutexes
            .lock()
            .unwrap()
            .entry(key.to_owned())
            .or_default()
            .clone();
        KeyedMutexGuard {
            owner: self,
            key: key.to_owned(),
            guard: Some(mutex.lock_owned().await),
        }
    }
}

struct KeyedMutexGuard<'a> {
    owner: &'a KeyedMutex,
    key: String,
    guard: Option<tokio::sync::OwnedMutexGuard<()>>,
}

impl Drop for KeyedMutexGuard<'_> {
    fn drop(&mut self) {
        let mut mutexes = self.owner.mutexes.lock().unwrap();
        self.guard.take();
        // Only the map still references the mutex once no task holds or waits
        // for it.
        if mutexes
            .get(&self.key)
            .is_some_and(|mutex| Arc::strong_count(mutex) == 1)
        {
            mutexes.remove(&self.key);
        }
    }
}

/// The chunk size to compare objects in, bounding the memory of one comparison.
const OBJECT_COMPARE_CHUNK_SIZE: u64 = 4 * 1024 * 1024;

/// Returns whether the object at `target_key` holds the same bytes as the one
/// at `source_key`. The source may be in another bucket, which only copies can
/// read, so it is copied next to the target first.
async fn is_same_object(dfs: &dyn Dfs, source_key: &str, target_key: &str) -> Result<bool> {
    let tmp_key = packed_backup_prefixed(
        &dfs.get_prefix(),
        &format!(
            "unpack_tmp/{}/{}.compare",
            Utc::now().format("%Y%m%d"),
            Uuid::new_v4()
        ),
    );
    dfs.raw_copy_object(source_key, &tmp_key, None, None)
        .await?;
    let same = is_same_object_in_bucket(dfs, &tmp_key, target_key).await;
    if let Err(err) = dfs.delete_object(tmp_key.clone(), tmp_key).await {
        warn!("failed to delete tempfile after comparing objects"; "err" => ?err);
    }
    same
}

async fn is_same_object_in_bucket(dfs: &dyn Dfs, key_a: &str, key_b: &str) -> Result<bool> {
    let size = dfs.object_size(key_a.to_owned(), key_a.to_owned()).await?;
    if dfs.object_size(key_b.to_owned(), key_b.to_owned()).await? != size {
        return Ok(false);
    }
    let mut off = 0;
    while off < size {
        let end_off = size.min(off + OBJECT_COMPARE_CHUNK_SIZE);
        let range = || GetObjectOptions {
            start_off: Some(off),
            end_off: Some(end_off),
        };
        let (chunk_a, chunk_b) = futures::try_join!(
            dfs.get_object(key_a.to_owned(), key_a.to_owned(), range()),
            dfs.get_object(key_b.to_owned(), key_b.to_owned(), range()),
        )?;
        if chunk_a != chunk_b {
            return Ok(false);
        }
        off = end_off;
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use bytes::Bytes;
    use kvengine::dfs::{self, Options, Tagging};

    use super::*;

    /// An in-memory DFS whose `exist` waits a little for another caller after
    /// observing the destination, so two unpacks that are not serialized both
    /// see it absent before either copies.
    struct RacingDfs {
        runtime: tokio::runtime::Runtime,
        objects: Mutex<HashMap<String, Bytes>>,
        checks: tokio::sync::Barrier,
        copies_to: Mutex<Vec<String>>,
    }

    impl RacingDfs {
        fn new(sources: &[(&str, Bytes)]) -> Arc<Self> {
            Arc::new(Self {
                runtime: tokio::runtime::Runtime::new().unwrap(),
                objects: Mutex::new(
                    sources
                        .iter()
                        .map(|(key, data)| (key.to_string(), data.clone()))
                        .collect(),
                ),
                checks: tokio::sync::Barrier::new(2),
                copies_to: Mutex::new(vec![]),
            })
        }
    }

    #[async_trait::async_trait]
    impl Dfs for RacingDfs {
        async fn exists(&self, _: u64, _: Options) -> dfs::Result<bool> {
            Err(dfs::Error::Other("unused in test".to_owned()))
        }
        async fn size(&self, _: u64, _: Options) -> dfs::Result<u64> {
            Err(dfs::Error::Other("unused in test".to_owned()))
        }
        async fn read_file(&self, _: u64, _: Options) -> dfs::Result<Bytes> {
            Err(dfs::Error::Other("unused in test".to_owned()))
        }
        async fn create(&self, _: u64, _: Bytes, _: Options) -> dfs::Result<()> {
            Err(dfs::Error::Other("unused in test".to_owned()))
        }
        async fn remove(&self, _: u64, _: Option<u64>, _: Options) {
            // Not exercised by these tests.
        }
        async fn permanently_remove(&self, _: u64, _: Options) -> dfs::Result<()> {
            Err(dfs::Error::Other("unused in test".to_owned()))
        }
        fn get_runtime(&self) -> &tokio::runtime::Runtime {
            &self.runtime
        }
        fn get_prefix(&self) -> String {
            "target".to_owned()
        }
        async fn exist(&self, key: String, _: String) -> dfs::Result<bool> {
            let exists = self.objects.lock().unwrap().contains_key(&key);
            let _ = tokio::time::timeout(Duration::from_millis(300), self.checks.wait()).await;
            Ok(exists)
        }
        async fn raw_copy_object(
            &self,
            source: &str,
            target: &str,
            _: Option<&Tagging>,
            _: Option<&str>,
        ) -> dfs::Result<()> {
            let mut objects = self.objects.lock().unwrap();
            let data = objects[source].clone();
            objects.insert(target.to_owned(), data);
            self.copies_to.lock().unwrap().push(target.to_owned());
            Ok(())
        }
        async fn object_size(&self, key: String, _: String) -> dfs::Result<u64> {
            Ok(self.objects.lock().unwrap()[&key].len() as u64)
        }
        async fn get_object(
            &self,
            key: String,
            _: String,
            opts: GetObjectOptions,
        ) -> dfs::Result<Bytes> {
            let data = self.objects.lock().unwrap()[&key].clone();
            let start = opts.start_off.unwrap_or(0) as usize;
            let end = opts.end_off.map_or(data.len(), |end| end as usize);
            Ok(data.slice(start..end))
        }
        async fn delete_object(&self, key: String, _: String) -> dfs::Result<()> {
            self.objects.lock().unwrap().remove(&key);
            Ok(())
        }
    }

    /// Builds an unpack of a backup whose only content file is blob file 7 at
    /// `source` in bucket `source`.
    fn new_blob_unpack(dfs: &Arc<RacingDfs>, source: &str) -> UnpackRun {
        let mut packed = PackedBackup::new();
        packed.set_content_bucket("source".to_owned());
        let mut file = FileRef::new();
        file.set_file_id(7);
        file.set_file_type(FileType::Blob as u32);
        file.set_file_abs_path(source.to_owned());
        packed.mut_content_file_refs().push(file);
        let env = MigratePackEnv {
            dfs: dfs.clone(),
            packed,
            exotic_path: source.to_owned(),
            limiter: None,
            file_sizes: HashMap::new(),
        };
        UnpackRun::new(env, Arc::new(OfflinePd::default()), Arc::new(NoopReporter))
    }

    #[test]
    fn test_concurrent_unpacks_reject_a_conflicting_blob_file() {
        // Two backups hold different blob files under the same ID.
        let dfs = RacingDfs::new(&[
            ("source/a", Bytes::from(vec![b'a'; 256])),
            ("source/b", Bytes::from(vec![b'b'; 256])),
        ]);
        let mut unpack_a = new_blob_unpack(&dfs, "a");
        let mut unpack_b = new_blob_unpack(&dfs, "b");

        let (result_a, result_b) = dfs
            .get_runtime()
            .block_on(async { futures::join!(unpack_a.move_files(), unpack_b.move_files()) });

        // One unpack installs its file; the other finds it in place and fails
        // instead of overwriting it.
        let (winner, err) = match (result_a, result_b) {
            (Ok(()), Err(err)) => (b'a', err),
            (Err(err), Ok(())) => (b'b', err),
            results => panic!("expected exactly one install to fail: {:?}", results),
        };
        assert!(err.to_string().contains("conflicts"), "{:?}", err);
        let target_key = dfs.file_key(7, FileType::Blob);
        let objects = dfs.objects.lock().unwrap();
        assert_eq!(objects[&target_key], Bytes::from(vec![winner; 256]));
        // The comparison removed its temporary copy.
        assert_eq!(objects.len(), 3, "{:?}", objects.keys());
    }

    #[test]
    fn test_concurrent_unpacks_share_an_identical_blob_file() {
        // The same backup is unpacked twice at the same time.
        let dfs = RacingDfs::new(&[("source/a", Bytes::from(vec![b'a'; 256]))]);
        let mut first = new_blob_unpack(&dfs, "a");
        let mut second = new_blob_unpack(&dfs, "a");

        let (result_first, result_second) = dfs
            .get_runtime()
            .block_on(async { futures::join!(first.move_files(), second.move_files()) });

        result_first.unwrap();
        result_second.unwrap();
        // Only one unpack copied the file to its destination; the other kept it.
        let target_key = dfs.file_key(7, FileType::Blob);
        let copies_to_target = dfs
            .copies_to
            .lock()
            .unwrap()
            .iter()
            .filter(|key| **key == target_key)
            .count();
        assert_eq!(copies_to_target, 1);
    }

    #[test]
    fn test_keyed_mutex_keeps_a_key_only_while_used() {
        let locks = KeyedMutex::default();
        futures::executor::block_on(async {
            let holder = locks.lock("k").await;
            let mut waiter = Box::pin(locks.lock("k"));
            assert!(futures::poll!(&mut waiter).is_pending());
            // The waiter still needs the key's mutex after the holder leaves.
            drop(holder);
            assert_eq!(locks.mutexes.lock().unwrap().len(), 1);
            drop(waiter.await);
        });
        assert!(locks.mutexes.lock().unwrap().is_empty());
    }

    #[test]
    fn test_pack_accepts_only_enabled_keyspaces() {
        for (state, accepted) in [
            ("ENABLED", true),
            ("DISABLED", false),
            ("ARCHIVED", false),
            ("TOMBSTONE", false),
        ] {
            let keyspace = KeyspaceMeta {
                id: 42,
                name: "test-keyspace".to_owned(),
                state: state.to_owned(),
                ..Default::default()
            };
            let result = ensure_keyspace_enabled(keyspace);
            assert_eq!(result.is_ok(), accepted, "state: {state}");
        }
    }

    #[test]
    fn test_build_file_size_map_includes_fts_files() {
        let mut packed = PackedBackup::new();
        let mut change_set = ChangeSet::new();
        let snap = change_set.mut_snapshot();

        let mut l0 = kvenginepb::FtsPackedFileInfo::new();
        l0.set_id(10);
        l0.set_meta_offset(100);
        snap.mut_fts_l0_files().push(l0);
        let mut l1 = kvenginepb::FtsPackedFileInfo::new();
        l1.set_id(11);
        l1.set_meta_offset(200);
        snap.mut_fts_l1_files().push(l1);
        let mut l2 = kvenginepb::FtsDedFileInfo::new();
        l2.set_id(12);
        l2.set_meta_offset(300);
        snap.mut_fts_l2_files().push(l2);
        packed.mut_shards().push(change_set);

        let sizes = build_file_size_map(&packed);

        assert_eq!(sizes[&10], (100.0 * TABLE_SIZE_MULTIPLIER) as u64);
        assert_eq!(sizes[&11], (200.0 * TABLE_SIZE_MULTIPLIER) as u64);
        assert_eq!(sizes[&12], (300.0 * TABLE_SIZE_MULTIPLIER) as u64);
    }
}
