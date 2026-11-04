// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fmt::Display,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use chrono::Utc;
use cloud_encryption::MasterKey;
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
    tmpfs_config: DFSConfig,
    offline_pd: Arc<OfflinePd>,

    cluster_backup: ClusterBackupMeta,
    cluster: BackupCluster,
    keyspace_meta: KeyspaceMeta,
    keyspaces: Vec<KeyspaceMeta>,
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
    let keyspaces = [cfg.keyspace_name.clone()];
    Ok(pack_backups_with_cfg(reporter, cfg, &keyspaces, std::convert::identity)?.remove(0))
}

/// Packs multiple keyspaces using one reconstruction of the backup's Store WAL.
/// Each result remains an independently restorable single-keyspace manifest.
/// `summarize` runs after each publication so callers need not retain all
/// manifests.
pub fn pack_backups_with_cfg<T>(
    reporter: Arc<dyn ReportPackBackupStepTrait>,
    cfg: PackConfig,
    keyspaces: &[String],
    summarize: impl FnMut(PackedBackupMeta) -> T,
) -> Result<Vec<T>> {
    info!("Welcome to pack backup."; "cfg" => ?cfg);
    // `ctx.execute` contains `load_tables_by_id` which is blocking.
    // If execute it in the dfs runtime, it may block the whole dfs runtime
    // which finally sticks the whole procedure.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut ctx = PackContext::create_batch_from_config(&cfg, keyspaces)?;
    ctx.set_reporter(reporter);

    runtime.block_on(ctx.execute_all(&cfg.backup_name, summarize))
}

pub struct PackEnv {
    /// Offline allocator whose source-file reservation precedes KVEngine
    /// writes.
    pub pd_client: Arc<OfflinePd>,
    pub dfs: Arc<dyn Dfs>,
    /// Storage configuration for temporary outputs. Each keyspace appends a
    /// fresh UUID to this prefix.
    pub tmpfs_config: DFSConfig,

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
    fn new_overlay_fs(base: Arc<dyn Dfs>, config: &DFSConfig) -> Arc<OverlaidFs> {
        let mut config = config.clone();
        config.prefix = format!("{}/{}", config.prefix.trim_end_matches('/'), Uuid::new_v4());
        Arc::new(OverlaidFs::new(base, new_dfs_from_config(config)))
    }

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
        Self::create_batch_from_config(config, std::slice::from_ref(&config.keyspace_name))
    }

    /// Validates all requested keyspaces before reconstructing any Store WAL.
    pub fn create_batch_from_config(config: &PackConfig, names: &[String]) -> Result<Self> {
        if names.is_empty() {
            return Err(Error::Incompatible("no keyspaces requested".to_owned()));
        }
        let dfs = new_dfs_from_config(config.dfs.clone());
        let hnd = dfs.get_runtime().handle();

        let (backup_meta, archive_reader) =
            load_norm_backup_meta(dfs.clone(), &config.backup_name)?;
        let pd_client = hnd.block_on(OfflinePd::new(
            backup_meta.cluster_id,
            backup_meta.keyspace_meta.clone(),
        ))?;
        let mut ids = HashSet::new();
        let keyspaces = names
            .iter()
            .map(|name| {
                let meta = ensure_keyspace_enabled(pd_client.get_keyspace_by_name(name)?)?;
                if !ids.insert(meta.id) {
                    return Err(Error::Incompatible(format!("duplicate keyspace {}", name)));
                }
                Ok(meta)
            })
            .collect::<Result<Vec<_>>>()?;
        let pd_client = Arc::new(pd_client);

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

        let env = PackEnv {
            pd_client,
            dfs,
            tmpfs_config,
            work_path,
            _temp_dir,
            restore_conf,
            reporter: Arc::new(NoopReporter),
        };
        Self::create_from_env_for_keyspaces(env, backup_meta, archive_reader, keyspaces)
    }

    pub fn create_from_env(
        env: PackEnv,
        backup_meta: ClusterBackupMeta,
        archive_reader: Option<ArchiveReader>,
        keyspace_meta: KeyspaceMeta,
    ) -> Result<Self> {
        Self::create_from_env_for_keyspaces(env, backup_meta, archive_reader, vec![keyspace_meta])
    }

    fn create_from_env_for_keyspaces(
        env: PackEnv,
        backup_meta: ClusterBackupMeta,
        archive_reader: Option<ArchiveReader>,
        keyspaces: Vec<KeyspaceMeta>,
    ) -> Result<Self> {
        let keyspace_meta = keyspaces[0].clone();
        env.reporter
            .report_step(PackBackupStep::CreateAdHocKvEngine);

        let overlay_fs = Self::new_overlay_fs(env.dfs.clone(), &env.tmpfs_config);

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
        let ids = keyspaces.iter().map(|meta| meta.id).collect::<Vec<_>>();
        let cluster = maybe_block_in_place(|| {
            BackupCluster::new_for_packing(opt, &ids, env.pd_client.clone())
        })?;

        Ok(Self {
            dfs: overlay_fs,
            tmpfs_config: env.tmpfs_config,
            offline_pd: env.pd_client,
            cluster_backup: backup_meta,
            cluster,
            keyspace_meta,
            keyspaces,
            reporter: env.reporter,
            _temp_dir: env._temp_dir,
        })
    }

    pub fn set_reporter(&mut self, reporter: Arc<dyn ReportPackBackupStepTrait>) {
        self.reporter = reporter;
    }

    /// Publishes one manifest per requested keyspace while reusing Store
    /// engines. A failure is returned for the whole batch; already
    /// published manifests remain valid and can be discovered
    /// independently.
    /// `summarize` consumes each manifest before the next keyspace is loaded.
    pub async fn execute_all<T>(
        &mut self,
        save_to: &str,
        mut summarize: impl FnMut(PackedBackupMeta) -> T,
    ) -> Result<Vec<T>> {
        let mut backups = Vec::with_capacity(self.keyspaces.len());
        for meta in self.keyspaces.clone() {
            if meta.id != self.keyspace_meta.id {
                // Creating and dropping DFS runtimes, as well as switching
                // KVEngine, must happen outside the asynchronous executor.
                maybe_block_in_place(|| {
                    let overlay =
                        Self::new_overlay_fs(self.dfs.base_fs().clone(), &self.tmpfs_config);
                    self.cluster.reset_keyspace_for_packing(
                        meta.id,
                        overlay.clone(),
                        &self.offline_pd,
                    )?;
                    self.dfs = overlay;
                    self.keyspace_meta = meta;
                    Result::Ok(())
                })?;
            }
            let (copyable_path, packed_content) = self.execute(save_to).await?;
            backups.push(summarize(PackedBackupMeta {
                copyable_path,
                packed_content,
            }));
        }
        Ok(backups)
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
        for (finished, cs) in self.menv.packed.get_shards().iter().enumerate() {
            self.reporter
                .report_step(UnpackStep::VerifyBackup { total, finished });
            Self::verify_changeset_recoverable(cs)?;
        }
        self.reporter.report_step(UnpackStep::VerifyBackup {
            total,
            finished: total,
        });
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
        let to_allocate = self
            .menv
            .packed
            .get_content_file_refs()
            .iter()
            .map(|file| file.file_id)
            .collect::<HashSet<_>>()
            .len();
        let mut new_ids = Vec::with_capacity(to_allocate);
        while new_ids.len() < to_allocate {
            // PD's default configuration allows allocate 1 << 18 tso per `tso` call.
            // Leave a buffer here to avoid cannot allocate tso when tso server is busy.
            const MAX_ID_BATCH: usize = 1 << 15;
            let need_to_allocate = to_allocate - new_ids.len();
            let allocate_batch = Ord::min(MAX_ID_BATCH, need_to_allocate);
            new_ids.extend(id_alloc.alloc_id_async(allocate_batch).await?);
        }
        assert_eq!(new_ids.len(), to_allocate);
        Ok(new_ids)
    }

    async fn move_files(&mut self) -> Result<()> {
        let max_conc = 128;
        let mut futures = FuturesUnordered::new();
        self.reporter.report_step(UnpackStep::AllocateNewIds);
        let new_ids = self.paged_allocate_new_ids().await?;
        let total = new_ids.len();
        let mut finished = 0usize;

        let mut seen_files = HashSet::with_capacity(total);
        for (file, new_id) in self
            .menv
            .packed
            .get_content_file_refs()
            .iter()
            .filter(|file| seen_files.insert(file.file_id))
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
            self.id_remap.insert(file.file_id, *new_id);
            let new_id = *new_id;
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

    fn verify_changeset_recoverable(changeset: &ChangeSet) -> Result<()> {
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

        let snap = changeset.get_snapshot();
        kvengine::table::blobtable::validate_blob_id_map(
            &snap.blob_id_map,
            snap.get_blob_creates().iter().map(|b| b.id),
        )
        .map_err(|err| Error::Incompatible(err.to_string()))?;
        if changeset.has_parent() {
            Self::verify_changeset_recoverable(changeset.get_parent())?;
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

        // Compose existing reference mappings directly to the new physical IDs.
        let mapped_files: HashSet<_> = snap.blob_id_map.values().copied().collect();
        let mut blob_id_map = std::mem::take(&mut snap.blob_id_map);
        for physical_id in blob_id_map.values_mut() {
            remap(physical_id, "BlobTable")?;
        }
        for blob in snap.mut_blob_creates().iter_mut() {
            let old_id = blob.id;
            remap(&mut blob.id, "BlobTable")?;
            if !mapped_files.contains(&old_id) {
                blob_id_map.insert(old_id, blob.id);
            }
        }
        blob_id_map.retain(|reference_id, physical_id| reference_id != physical_id);
        snap.blob_id_map = blob_id_map;
        kvengine::table::blobtable::validate_blob_id_map(
            &snap.blob_id_map,
            snap.get_blob_creates().iter().map(|b| b.id),
        )
        .map_err(|err| Error::Incompatible(err.to_string()))?;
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
            let Some(next) = now.max(*last_tso).into_inner().checked_add(count as u64) else {
                return future::err(pd_client::Error::Other(box_err!(
                    "offline file ID space exhausted"
                )))
                .boxed();
            };
            *last_tso = next.into();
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
        /// Keeps subsequent allocations above the selected keyspace's source
        /// file IDs. Call before opening that keyspace's offline KVEngine.
        pub fn reserve_source_file_ids(&self, max_file_id: u64) -> Result<()> {
            if max_file_id == u64::MAX {
                return Err(Error::Incompatible(
                    "offline file ID space exhausted".to_owned(),
                ));
            }
            let mut last_tso = self.last_tso.lock().unwrap();
            *last_tso = (*last_tso).max(max_file_id.into());
            Ok(())
        }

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_unpack_composes_blob_mappings_across_migrations() {
        let pd = Arc::new(futures::executor::block_on(OfflinePd::new(1, HashMap::new())).unwrap());
        let env = MigratePackEnv {
            dfs: Arc::new(kvengine::dfs::InMemFs::new()),
            packed: PackedBackup::default(),
            exotic_path: String::new(),
            limiter: None,
            file_sizes: HashMap::new(),
        };
        let mut run = UnpackRun::new(env, pd, Arc::new(NoopReporter));
        let mut cs = ChangeSet::new();
        for id in [900, 901] {
            let mut blob = kvenginepb::BlobCreate::new();
            blob.id = id;
            cs.mut_snapshot().mut_blob_creates().push(blob);
        }
        cs.mut_snapshot().blob_id_map.insert(100, 900);
        cs.set_parent(cs.clone());

        for (old_ids, new_ids) in [([900, 901], [1200, 1201]), ([1200, 1201], [1500, 1501])] {
            run.id_remap = old_ids
                .iter()
                .copied()
                .zip(new_ids.iter().copied())
                .collect();
            run.rewrite_changeset(&mut cs).unwrap();
            assert_eq!(
                cs.get_snapshot().blob_id_map,
                HashMap::from([(100, new_ids[0]), (901, new_ids[1])])
            );
            assert_eq!(
                cs.get_snapshot().blob_id_map,
                cs.get_parent().get_snapshot().blob_id_map
            );
            assert_eq!(
                cs.get_snapshot()
                    .get_blob_creates()
                    .iter()
                    .map(|b| b.id)
                    .collect::<Vec<_>>(),
                new_ids
            );
        }
    }

    #[test]
    fn test_pack_keyspace_overlays_isolate_identical_file_ids() {
        use bytes::Bytes;
        use kvengine::dfs::Options;
        use test_cloud_server::oss::prepare_dfs;

        let (_dir, mut oss, config) = prepare_dfs("pack_keyspace_overlays");
        let base = new_dfs_from_config(config.clone());
        let mut overlay_config = config;
        overlay_config.prefix.push_str("/new_tables");
        let first = PackContext::new_overlay_fs(base.clone(), &overlay_config);
        let second = PackContext::new_overlay_fs(base.clone(), &overlay_config);
        assert_ne!(first.get_prefix(), second.get_prefix());

        base.get_runtime().block_on(async {
            let opts = Options::default();
            base.create(100, Bytes::from_static(b"source"), opts)
                .await
                .unwrap();
            first
                .create(100, Bytes::from_static(b"first-keyspace-output"), opts)
                .await
                .unwrap();
            assert_eq!(
                first.read_file(100, opts).await.unwrap().as_ref(),
                b"first-keyspace-output"
            );
            // The next keyspace must see its original even when an earlier
            // keyspace has already generated an output with the same ID.
            assert_eq!(
                second.read_file(100, opts).await.unwrap().as_ref(),
                b"source"
            );
            assert!(first.file_is_modified(FileType::Sst, 100));
            assert!(!second.file_is_modified(FileType::Sst, 100));
        });
        drop(first);
        drop(second);
        drop(base);
        oss.shutdown();
    }

    #[tokio::test]
    async fn test_offline_ids_stay_above_source_ids_and_fail_on_exhaustion() {
        let pd = OfflinePd::new(42, HashMap::new()).await.unwrap();
        let future_id =
            TimeStamp::compose(TimeStamp::physical_now() + 86_400_000, 100).into_inner();
        pd.reserve_source_file_ids(future_id).unwrap();
        let last = pd.batch_get_tso(10).await.unwrap().into_inner();
        assert_eq!(last, future_id + 10);
        pd.reserve_source_file_ids(future_id - 1).unwrap();
        assert_eq!(pd.batch_get_tso(1).await.unwrap().into_inner(), last + 1);
        pd.reserve_source_file_ids(u64::MAX)
            .expect_err("source IDs leave no space for offline outputs");
        pd.reserve_source_file_ids(u64::MAX - 1).unwrap();
        pd.batch_get_tso(2).await.expect_err("batch would overflow");
        assert_eq!(pd.batch_get_tso(1).await.unwrap().into_inner(), u64::MAX);
        pd.batch_get_tso(1)
            .await
            .expect_err("ID space is exhausted");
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
