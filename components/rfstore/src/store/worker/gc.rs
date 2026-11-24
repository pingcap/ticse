// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2023 PingCAP, Inc.

use std::{
    collections::VecDeque,
    ffi::OsStr,
    fmt::{Display, Formatter, Write},
    fs,
    fs::Metadata,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant as StdInstant},
};

use collections::HashSet;
use fail::fail_point;
use kvengine::{
    BLOB_FILE_SUFFIX, COLUMNAR_FILE_SUFFIX, IoContext, LOCK_FILE_SUFFIX, SCHEMA_FILE_SUFFIX,
    SST_FILE_SUFFIX, TEMP_FILE_SUFFIX, TXN_FILE_SUFFIX, VECTOR_INDEX_FILE_SUFFIX,
    context::IaCtx,
    ia::gc::{IaFileGcState, IaGcConfig, IaGcRunner},
    table::sstable,
};
use kvproto::import_sstpb::SwitchMode;
use sst_importer::SstImporter;
use tikv_util::{
    config::{ReadableDuration, Tracker},
    error, info,
    time::Instant,
    warn,
    worker::{LazyWorker, Runnable, RunnableWithTimer},
};

use crate::store::{
    Config,
    worker::{LocalFileGcLifetime, metrics::*},
};
#[derive(Debug)]
pub enum GcTask {
    Gc,
    CollectRetiredFiles,
}

impl Display for GcTask {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

enum LocalFileType {
    Sst,
    Blob,
    Ia,
    Txn,
    Col,
    Schema,
    VecIdx,
    Fts,
    Temp,
}

impl LocalFileType {
    fn label(&self) -> &str {
        match self {
            LocalFileType::Sst => "sst",
            LocalFileType::Blob => "blob",
            LocalFileType::Ia => "ia",
            LocalFileType::Txn => "txn",
            LocalFileType::Col => "col",
            LocalFileType::Schema => "schema",
            LocalFileType::VecIdx => "vec",
            LocalFileType::Fts => "fts",
            LocalFileType::Temp => "tmp",
        }
    }
}

// Represents a snapshot of normal files (non-txn files) and txn files on the
// filesystem.
//
// The snapshot is taken at the beginning of GC to ensure that files generated
// by new shards or newer versions of existing shards (e.g., from region
// split/merge) during GC are not processed.
//
// Without this snapshot, GC may collect the file list from old shards and then
// encounter files from new shards on the filesystem. These files could be
// mistaken as unreferenced and deleted.
#[derive(Default)]
pub struct CollectFsFiles {
    pub normal_files: Vec<PathBuf>,
    pub txn_files: Vec<PathBuf>,
}

/// Collect file ids that should be gc.
#[derive(Default)]
pub struct CollectFileIds {
    pub sst_file_ids: HashSet<u64>,
    pub blob_file_ids: HashSet<u64>,
    pub ia_file_ids: HashSet<u64>,
    pub txn_chunk_ids: HashSet<u64>,
    pub col_file_ids: HashSet<u64>,
    pub schema_file_ids: HashSet<u64>,
    pub vec_idx_file_ids: HashSet<u64>,
    pub fts_file_ids: HashSet<u64>,
    // Record files that should be skipped from GC, include blacklist files and
    // unapplied pending files.
    pub skip_gc_file_ids: HashSet<u64>,
}

/// Decides when a configured local file lifetime becomes the one GC enforces,
/// and publishes it to readers through [`LocalFileGcLifetime`].
///
/// Both directions reach readers when the GC worker observes the new config at
/// the start of a pass. A longer lifetime is published by the first pass that
/// enforces it, after every pass that used the shorter one has finished. A
/// shorter lifetime is published by the pass that observes it, but enforced
/// only by a pass that starts at least a third of it after the publication.
/// That leaves reader batches that passed their deadline check under the
/// longer lifetime the same margin they would have under the shorter one.
struct EnforcedLifetime {
    enforced: Duration,
    /// A shorter lifetime that is already published and is enforced from the
    /// first pass that starts at or after the given instant. Repeated
    /// observations of the same lifetime keep the instant, so unrelated
    /// rfstore config updates cannot postpone the enforcement.
    pending_decrease: Option<(Duration, StdInstant)>,
    published: Arc<LocalFileGcLifetime>,
}

impl EnforcedLifetime {
    fn new(lifetime: Duration, published: Arc<LocalFileGcLifetime>) -> Self {
        published.publish(lifetime);
        Self {
            enforced: lifetime,
            pending_decrease: None,
            published,
        }
    }

    /// Called at the start of each GC pass with the configured lifetime if the
    /// rfstore config changed. Returns the lifetime the pass enforces.
    fn begin_pass(&mut self, configured: Option<Duration>, pass_start: StdInstant) -> Duration {
        if let Some(configured) = configured {
            if configured >= self.enforced {
                self.enforced = configured;
                self.pending_decrease = None;
                self.published.publish(configured);
            } else if self.pending_decrease.map(|(lifetime, _)| lifetime) != Some(configured) {
                self.published.publish(configured);
                // Start the grace only after readers can see the decrease.
                let published_at = StdInstant::now();
                self.pending_decrease = Some((configured, published_at + configured / 3));
            }
        }
        if let Some((lifetime, enforce_at)) = self.pending_decrease {
            if pass_start >= enforce_at {
                self.enforced = lifetime;
                self.pending_decrease = None;
            }
        }
        self.enforced
    }
}

/// The GC worker periodically removes unused local files to release storage
/// resources.
pub struct GcRunner {
    kv: kvengine::Engine,
    ia_gc_runner: Option<IaGcRunner>,
    importer: Option<Arc<SstImporter>>,
    /// The lifetime enforced by the current pass.
    timeout: Duration,
    lifetime: EnforcedLifetime,
    cfg_tracker: Option<Tracker<Config>>,
    retired_files: VecDeque<(Instant, Box<[u64]>)>,
}

impl Runnable for GcRunner {
    type Task = GcTask;

    fn run(&mut self, task: GcTask) {
        if matches!(task, GcTask::CollectRetiredFiles) {
            // Only full passes observe, publish and enforce config changes, so
            // a collection between passes expires retired IDs with the
            // lifetime the last full pass enforced.
            self.collect_retired_files();
            return;
        }

        let configured = self
            .cfg_tracker
            .as_mut()
            .and_then(|tracker| tracker.any_new().map(|c| c.local_file_gc_timeout.0));
        let timeout = self.lifetime.begin_pass(configured, StdInstant::now());
        if timeout != self.timeout {
            self.timeout = timeout;
            if let Some(ia_gc_runner) = self.ia_gc_runner.as_mut() {
                ia_gc_runner.set_meta_lifetime(ReadableDuration(self.timeout));
            }
        }

        if let Err(err) = self.gc_kv_files() {
            LOCAL_FILE_GC_ERRORS.with_label_values(&["other"]).inc();
            error!("local file gc kv files failed {:?}", err);

            fail_point!("gc_kv_files_failed", |_| {});
        }
        if let Err(err) = self.gc_importer_files() {
            LOCAL_FILE_GC_ERRORS.with_label_values(&["other"]).inc();
            error!("local file gc importer files failed {:?}", err);

            fail_point!("gc_importer_files_failed", |_| {});
        }
    }
}

impl RunnableWithTimer for GcRunner {
    fn on_timeout(&mut self) {
        self.run(GcTask::Gc);
    }

    fn get_interval(&self) -> Duration {
        // Use `timeout / 2` for easier.
        self.timeout / 2
    }
}

impl GcRunner {
    // The GC interval is `timeout / 2` if run with timer.
    pub fn new(
        kv: kvengine::Engine,
        importer: Option<Arc<SstImporter>>,
        timeout: Duration,
    ) -> Self {
        let lifetime = Arc::new(LocalFileGcLifetime::new(timeout));
        Self::new_impl(kv, importer, timeout, lifetime, None)
    }

    /// Creates a runner that follows online changes of
    /// `local_file_gc_timeout` and publishes the lifetime it enforces to
    /// `lifetime`.
    pub fn new_with_tracker(
        kv: kvengine::Engine,
        importer: Option<Arc<SstImporter>>,
        timeout: Duration,
        lifetime: Arc<LocalFileGcLifetime>,
        cfg_tracker: Tracker<Config>,
    ) -> Self {
        Self::new_impl(kv, importer, timeout, lifetime, Some(cfg_tracker))
    }

    fn new_impl(
        kv: kvengine::Engine,
        importer: Option<Arc<SstImporter>>,
        timeout: Duration,
        lifetime: Arc<LocalFileGcLifetime>,
        cfg_tracker: Option<Tracker<Config>>,
    ) -> Self {
        let ia_gc_runner = match kv.ia_ctx() {
            IaCtx::Enabled(ia_mgr, meta_paths) => {
                let config = ia_gc_config_for_timeout(timeout);
                Some(IaGcRunner::new(config, ia_mgr.clone(), meta_paths.clone()))
            }
            IaCtx::Disabled(_) => None,
        };
        info!("{} start gc runner", kv.get_engine_id(); "timeout" => ?timeout);
        Self {
            kv,
            ia_gc_runner,
            importer,
            timeout,
            lifetime: EnforcedLifetime::new(timeout, lifetime),
            cfg_tracker,
            retired_files: VecDeque::new(),
        }
    }

    /// Wakes the existing serial worker to release retired snapshots promptly.
    pub fn attach_worker(&self, worker: &LazyWorker<GcTask>) {
        let scheduler = worker.scheduler();
        self.kv.set_retired_file_notifier(move || {
            if let Err(err) = scheduler.schedule_force(GcTask::CollectRetiredFiles) {
                warn!("failed to schedule retired file collection"; "err" => ?err);
            }
        });
    }

    fn collect_retired_files(&mut self) {
        self.retired_files.extend(
            self.kv
                .take_retired_file_ids()
                .filter(|(_, ids)| !ids.is_empty()),
        );
        self.expire_retired_files();
        fail_point!("after_collect_retired_file_ids");
    }

    fn expire_retired_files(&mut self) {
        // Preserve batch order so shared IDs survive until their latest retirement.
        while self
            .retired_files
            .front()
            .is_some_and(|(at, _)| at.saturating_elapsed() >= self.timeout)
        {
            self.retired_files.pop_front();
        }
    }

    fn gc_kv_files(&mut self) -> kvengine::Result<()> {
        // Reclaim expired IDs even when directory or live-file collection fails.
        self.expire_retired_files();
        // Take a snapshot of the filesystem at the beginning of GC process.
        let collect_fs_files = self.collect_files_from_dir()?;
        LOCAL_FILES
            .set((collect_fs_files.normal_files.len() + collect_fs_files.txn_files.len()) as i64);

        fail_point!("gc_kv_files_before_collect_file_ids");
        let mut collect_file_ids = self.collect_file_ids()?;
        // Collect live references before retirement records to cover concurrent
        // removal.
        fail_point!("before_gc_collect_retired_files");
        self.collect_retired_files();
        collect_file_ids.skip_gc_file_ids.extend(
            self.retired_files
                .iter()
                .flat_map(|(_, ids)| ids.iter().copied()),
        );
        LOCAL_ALIVE_FILES
            .with_label_values(&[LocalFileType::Sst.label()])
            .set(collect_file_ids.sst_file_ids.len() as i64);
        LOCAL_ALIVE_FILES
            .with_label_values(&[LocalFileType::Blob.label()])
            .set(collect_file_ids.blob_file_ids.len() as i64);
        LOCAL_ALIVE_FILES
            .with_label_values(&[LocalFileType::Ia.label()])
            .set(collect_file_ids.ia_file_ids.len() as i64);
        LOCAL_ALIVE_FILES
            .with_label_values(&[LocalFileType::Txn.label()])
            .set(collect_file_ids.txn_chunk_ids.len() as i64);
        LOCAL_ALIVE_FILES
            .with_label_values(&[LocalFileType::Col.label()])
            .set(collect_file_ids.col_file_ids.len() as i64);
        LOCAL_ALIVE_FILES
            .with_label_values(&[LocalFileType::Schema.label()])
            .set(collect_file_ids.schema_file_ids.len() as i64);
        LOCAL_ALIVE_FILES
            .with_label_values(&[LocalFileType::VecIdx.label()])
            .set(collect_file_ids.vec_idx_file_ids.len() as i64);
        LOCAL_ALIVE_FILES
            .with_label_values(&[LocalFileType::Fts.label()])
            .set(collect_file_ids.fts_file_ids.len() as i64);
        LOCAL_SKIP_GC_FILES.set(collect_file_ids.skip_gc_file_ids.len() as i64);

        fail_point!("after_gc_collect_kvengine_files");

        let mut pending_gc_count =
            self.remove_garbage_files_normal(&collect_fs_files.normal_files, &collect_file_ids)?;
        pending_gc_count += self.remove_kv_garbage_txn_files(
            &collect_fs_files.txn_files,
            &collect_file_ids.txn_chunk_ids,
            &collect_file_ids.skip_gc_file_ids,
        )?;
        self.remove_kv_garbage_ia_files(
            &collect_file_ids.ia_file_ids,
            &collect_file_ids.col_file_ids,
            &collect_file_ids.vec_idx_file_ids,
            &collect_file_ids.fts_file_ids,
            &collect_file_ids.skip_gc_file_ids,
        )?;
        LOCAL_PENDING_GC_FILES.set(pending_gc_count);
        Ok(())
    }

    fn collect_files_from_dir(&self) -> kvengine::Result<CollectFsFiles> {
        let mut collect_files = CollectFsFiles::default();
        for dir in &self.kv.opts.local_dirs {
            let entries = fs::read_dir(dir).ctx("gc.read_dir")?;
            for e in entries {
                let entry = e.ctx("gc.entry")?;
                let path = entry.path();
                if path.is_file() {
                    collect_files.normal_files.push(path);
                } else if path.is_dir() && path.file_name() == Some(OsStr::new("txn")) {
                    let txn_entries = fs::read_dir(path.as_path()).ctx("gc.txn.read_dir")?;
                    for txn_e in txn_entries {
                        let txn_entry = txn_e.ctx("gc.txn.entry")?;
                        let txn_path = txn_entry.path();
                        if txn_path.is_file() {
                            collect_files.txn_files.push(txn_path);
                        } else {
                            warn!("unexpected directory {:?}", txn_path);
                        }
                    }
                }
            }
        }
        Ok(collect_files)
    }

    fn collect_file_ids(&self) -> kvengine::Result<CollectFileIds> {
        let mut collect_file_ids = CollectFileIds::default();
        let shards = self.kv.safe_collect_all_shards()?;
        // Start with existing blacklist files
        let mut skip_gc_files = (*self.kv.get_files_in_blacklist()).clone();

        for shard in shards.into_values() {
            let (sst_files, ia_files) = shard.get_local_sst_files();
            let (blob_file_ids, blob_ia_file_ids) = shard.get_local_blob_files();
            collect_file_ids
                .blob_file_ids
                .extend(blob_file_ids.iter().copied());
            collect_file_ids.sst_file_ids.extend(sst_files);
            collect_file_ids.ia_file_ids.extend(ia_files);
            collect_file_ids.ia_file_ids.extend(blob_ia_file_ids);
            collect_file_ids
                .txn_chunk_ids
                .extend(shard.get_txn_chunks());
            collect_file_ids
                .col_file_ids
                .extend(shard.get_all_col_files());
            shard
                .get_schema_file()
                .map(|f| collect_file_ids.schema_file_ids.insert(f.get_file_id()));
            collect_file_ids
                .vec_idx_file_ids
                .extend(shard.get_all_vec_idx_files());
            collect_file_ids
                .fts_file_ids
                .extend(shard.get_all_fts_files());

            // Add unapplied pending files to skip_gc_files to prevent them from being GC'd
            let unapplied_pending_files = shard.get_unapplied_pending_files();
            skip_gc_files.extend(unapplied_pending_files);
        }

        collect_file_ids.skip_gc_file_ids = skip_gc_files;
        Ok(collect_file_ids)
    }

    /// Parse file id from file name. filename is like
    /// 0000000000000000.sst/.blob/.col/.vec/.tmp/.schema
    /// suffix_len is 4 for .sst/.col/.vec/.tmp
    /// suffix_len is 5 for .blob
    /// suffix_len is 7 for .schema
    fn parse_file_id(path: &Path, suffix_len: usize) -> kvengine::Result<u64> {
        let key = path.file_name().unwrap().to_str().unwrap();
        if key.len() < 16 + suffix_len {
            return Err(kvengine::Error::Other(
                format!("invalid file name {}", key).into(),
            ));
        }
        let end_idx = key.len() - suffix_len;
        let start_idx = end_idx - 16;
        let file_part = &key[start_idx..end_idx];
        u64::from_str_radix(file_part, 16)
            .map_err(|_| kvengine::Error::Other(format!("invalid file name {}", key).into()))
    }

    fn not_found_ctx(err: &kvengine::Error) -> Option<&str> {
        match err {
            kvengine::Error::Io { err, ctx, .. } if err.kind() == std::io::ErrorKind::NotFound => {
                Some(ctx.as_str())
            }
            _ => None,
        }
    }

    fn handle_benign_not_found(path: &Path, err: &kvengine::Error, during_remove: bool) -> bool {
        let Some(ctx) = Self::not_found_ctx(err) else {
            return false;
        };

        // NotFound errors are benign race conditions, continue processing other files.
        let file_id = kvengine::parse_file_id_from_path(path);
        LOCAL_FILE_GC_ERRORS.with_label_values(&["not_found"]).inc();
        if during_remove {
            info!(
                "file not found during removal, may have been deleted by another thread";
                "path" => ?path,
                "ctx" => ctx,
                "file_id" => ?file_id
            );
        } else {
            info!(
                "file not found, may have been deleted by another thread";
                "path" => ?path,
                "ctx" => ctx,
                "file_id" => ?file_id
            );
        }
        true
    }

    fn remove_garbage_files_normal(
        &mut self,
        collect_normal_files: &[PathBuf],
        collect_file_ids: &CollectFileIds,
    ) -> kvengine::Result<i64> {
        let CollectFileIds {
            sst_file_ids,
            blob_file_ids,
            col_file_ids,
            schema_file_ids,
            vec_idx_file_ids,
            skip_gc_file_ids,
            ..
        } = collect_file_ids;
        let mut pending_gc_file_count = 0;
        let store_id = self.kv.get_engine_id();

        for path in collect_normal_files {
            let path_str = path.to_str().unwrap();
            match self.process_normal_file(
                path,
                path_str,
                store_id,
                sst_file_ids,
                blob_file_ids,
                col_file_ids,
                schema_file_ids,
                vec_idx_file_ids,
                skip_gc_file_ids,
            ) {
                Ok(pending) => pending_gc_file_count += pending,
                Err(e) => {
                    if Self::handle_benign_not_found(path, &e, false) {
                        continue;
                    }
                    return Err(e);
                }
            }
        }
        Ok(pending_gc_file_count)
    }

    /// Process a normal file (non-txn file) for GC.
    ///
    /// Returns the number of files still pending GC because they are not old
    /// enough yet. Referenced or skipped files return 0.
    fn process_normal_file(
        &self,
        path: &Path,
        path_str: &str,
        store_id: u64,
        sst_file_ids: &HashSet<u64>,
        blob_file_ids: &HashSet<u64>,
        col_file_ids: &HashSet<u64>,
        schema_file_ids: &HashSet<u64>,
        vec_idx_file_ids: &HashSet<u64>,
        skip_gc_file_ids: &HashSet<u64>,
    ) -> kvengine::Result<i64> {
        if path_str.ends_with(TEMP_FILE_SUFFIX) {
            fail_point!("before_gc_check_tmp_metadata");

            let meta = fs::metadata(path).with_ctx(|| format!("gc.tmp.metadata: {path_str}"))?;
            if !self.is_old_file(meta) {
                return Ok(1);
            }

            fail_point!("before_gc_remove_tmp_file");

            Self::remove_file(store_id, path, LocalFileType::Temp)
                .with_ctx(|| format!("gc.tmp.remove_file: {path_str}"))?;
            return Ok(0);
        } else if path_str.ends_with(SST_FILE_SUFFIX) {
            return self.process_local_file_with_id(
                path,
                store_id,
                sst_file_ids,
                skip_gc_file_ids,
                |p| {
                    sstable::parse_file_id(p).map_err(|e| {
                        kvengine::Error::Other(format!("gc.sst.parse_file_id: {e}").into())
                    })
                },
                |gc, id| gc.kv.remove_fd_cache(id),
                LocalFileType::Sst,
                "gc.sst.metadata",
                "gc.sst.remove_file",
            );
        } else if path_str.ends_with(COLUMNAR_FILE_SUFFIX) {
            return self.process_local_file_with_id(
                path,
                store_id,
                col_file_ids,
                skip_gc_file_ids,
                |p| Self::parse_file_id(p, COLUMNAR_FILE_SUFFIX.len()),
                |gc, id| gc.kv.remove_fd_cache(id),
                LocalFileType::Col,
                "gc.col.metadata",
                "gc.col.remove_file",
            );
        } else if path_str.ends_with(BLOB_FILE_SUFFIX) {
            return self.process_local_file_with_id(
                path,
                store_id,
                blob_file_ids,
                skip_gc_file_ids,
                |p| Self::parse_file_id(p, BLOB_FILE_SUFFIX.len()),
                |gc, id| gc.kv.remove_fd_cache(id),
                LocalFileType::Blob,
                "gc.blob.metadata",
                "gc.blob.remove_file",
            );
        } else if path_str.ends_with(SCHEMA_FILE_SUFFIX) {
            return self.process_local_file_with_id(
                path,
                store_id,
                schema_file_ids,
                skip_gc_file_ids,
                |p| Self::parse_file_id(p, SCHEMA_FILE_SUFFIX.len()),
                |gc, id| {
                    gc.kv.remove_fd_cache(id);
                    gc.kv.remove_schema_file(id);
                },
                LocalFileType::Schema,
                "gc.schema.metadata",
                "gc.schema.remove_file",
            );
        } else if path_str.ends_with(VECTOR_INDEX_FILE_SUFFIX) {
            return self.process_local_file_with_id(
                path,
                store_id,
                vec_idx_file_ids,
                skip_gc_file_ids,
                |p| Self::parse_file_id(p, VECTOR_INDEX_FILE_SUFFIX.len()),
                |gc, id| gc.kv.remove_fd_cache(id),
                LocalFileType::VecIdx,
                "gc.vec.metadata",
                "gc.vec.remove_file",
            );
        } else if !path_str.ends_with(LOCK_FILE_SUFFIX) {
            warn!("unexpected file {:?}", path);
        }
        Ok(0)
    }

    fn process_local_file_with_id<Parse, Cleanup>(
        &self,
        path: &Path,
        store_id: u64,
        file_ids: &HashSet<u64>,
        skip_gc_file_ids: &HashSet<u64>,
        parse_id: Parse,
        cleanup_before_remove: Cleanup,
        file_type: LocalFileType,
        metadata_ctx: &'static str,
        remove_ctx: &'static str,
    ) -> kvengine::Result<i64>
    where
        Parse: Fn(&Path) -> kvengine::Result<u64>,
        Cleanup: Fn(&Self, u64),
    {
        let id = parse_id(path)?;
        if file_ids.contains(&id) {
            return Ok(0);
        }
        let _guard = self.kv.lock_file(id);
        if skip_gc_file_ids.contains(&id) {
            return Ok(0);
        }
        let path_str = path.to_str().unwrap_or_default();
        let meta = fs::metadata(path).with_ctx(|| format!("{metadata_ctx}:{id}: {path_str}"))?;
        if !self.is_old_file(meta) {
            return Ok(1);
        }
        cleanup_before_remove(self, id);
        Self::remove_file(store_id, path, file_type).table_ctx(id, remove_ctx)?;
        Ok(0)
    }

    fn remove_file(store_id: u64, file: &Path, file_type: LocalFileType) -> std::io::Result<()> {
        info!("{} local file GC remove file {:?}", store_id, file);
        LOCAL_FILE_GC.with_label_values(&[file_type.label()]).inc();
        fs::remove_file(file)
    }

    fn gc_importer_files(&self) -> sst_importer::Result<()> {
        let Some(importer) = &self.importer else {
            return Ok(());
        };
        if importer.get_mode() == SwitchMode::Import {
            return Ok(());
        }
        let store_id = self.kv.get_engine_id();
        let ssts = importer.list_ssts()?;
        for sst_meta in &ssts {
            match self.process_importer_file(sst_meta, store_id) {
                Ok(()) => {}
                Err(sst_importer::Error::Io(ref io_err))
                    if io_err.kind() == std::io::ErrorKind::NotFound =>
                {
                    // NotFound errors are benign race conditions, continue processing other files.
                    let path = importer.get_path(sst_meta);
                    info!(
                        "file not found, may have been deleted by another thread";
                        "path" => ?path
                    );
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    /// Process an importer file for GC.
    ///
    /// Returns Ok(()) if the file was deleted or should not be deleted.
    /// Handles NotFound errors as benign race conditions.
    /// Propagates other errors.
    fn process_importer_file(
        &self,
        sst_meta: &kvproto::import_sstpb::SstMeta,
        store_id: u64,
    ) -> sst_importer::Result<()> {
        let importer = self.importer.as_ref().unwrap();
        let path = importer.get_path(sst_meta);

        fail_point!("before_gc_check_importer_metadata");

        let meta = fs::metadata(&path).map_err(|e| {
            sst_importer::Error::Io(std::io::Error::new(
                e.kind(),
                format!("gc.importer.metadata: {}", e),
            ))
        })?;
        if !self.is_old_file(meta) {
            return Ok(());
        }

        match importer.delete(sst_meta) {
            Ok(()) => {}
            Err(sst_importer::Error::Io(ref io_err))
                if io_err.kind() == std::io::ErrorKind::NotFound =>
            {
                LOCAL_FILE_GC_ERRORS.with_label_values(&["not_found"]).inc();
                info!(
                    "file not found during deletion, may have been deleted by another thread";
                    "path" => ?path
                );
                return Ok(());
            }
            Err(sst_importer::Error::Io(io_err)) => {
                return Err(sst_importer::Error::Io(std::io::Error::new(
                    io_err.kind(),
                    io_err.to_string(),
                )));
            }
            Err(e) => return Err(e),
        }

        let mut uuid = String::new();
        for &b in sst_meta.get_uuid() {
            write!(uuid, "{:X}", b).expect("Unable to write");
        }
        info!(
            "{} gc runner delete sst uuid {} file {:?} timeout {:?}",
            store_id, uuid, path, self.timeout
        );
        Ok(())
    }

    fn remove_kv_garbage_txn_files(
        &self,
        txn_files: &[PathBuf],
        kv_txn_chunk_ids: &HashSet<u64>,
        skip_gc_file_ids: &HashSet<u64>,
    ) -> kvengine::Result<i64> {
        let store_id = self.kv.get_engine_id();
        let mut pending_gc_file_count = 0;
        let txn_chunk_manager = self.kv.get_txn_chunk_manager();

        for path in txn_files {
            match self.process_txn_file(
                path,
                store_id,
                kv_txn_chunk_ids,
                skip_gc_file_ids,
                &txn_chunk_manager,
            ) {
                Ok(pending) => pending_gc_file_count += pending,
                Err(e) => {
                    if Self::handle_benign_not_found(path, &e, true) {
                        continue;
                    }
                    return Err(e);
                }
            }
        }
        Ok(pending_gc_file_count)
    }

    /// Process a txn file for GC.
    ///
    /// Returns the number of temp files still pending GC because they are not
    /// old enough yet. `.txn` files retain the branch's existing metric
    /// behavior and do not contribute to the pending count.
    fn process_txn_file(
        &self,
        path: &Path,
        store_id: u64,
        kv_txn_chunk_ids: &HashSet<u64>,
        skip_gc_file_ids: &HashSet<u64>,
        txn_chunk_manager: &kvengine::txn_chunk_manager::TxnChunkManager,
    ) -> kvengine::Result<i64> {
        let filename = path
            .file_name()
            .unwrap_or_default()
            .to_str()
            .unwrap_or_default();
        if filename.ends_with(TEMP_FILE_SUFFIX) {
            fail_point!("before_gc_check_txn_tmp_metadata");

            let meta = fs::metadata(path).with_ctx(|| format!("gc.txn.metadata: {filename}"))?;
            if !self.is_old_file(meta) {
                return Ok(1);
            }

            fail_point!("before_gc_remove_txn_tmp_file");
            Self::remove_file(store_id, path, LocalFileType::Temp)
                .with_ctx(|| format!("gc.txn.tmp.remove_file: {filename}"))?;
            return Ok(0);
        } else if filename.ends_with(TXN_FILE_SUFFIX) {
            let Some(id) = kvengine::txn_chunk_manager::parse_txn_chunk_id(filename) else {
                warn!("failed to parse txn chunk id {:?}", path);
                return Ok(0);
            };
            if kv_txn_chunk_ids.contains(&id) {
                return Ok(0);
            }
            if skip_gc_file_ids.contains(&id) {
                return Ok(0);
            }
            if !txn_chunk_manager.gc_chunk_file(id, self.timeout, store_id) {
                return Ok(0);
            }
            info!("{} local file GC remove txn chunk", store_id; "filename" => filename, "id" => id);
            LOCAL_FILE_GC
                .with_label_values(&[LocalFileType::Txn.label()])
                .inc();
            return Ok(0);
        } else {
            warn!("unexpected file {:?}", path);
        }
        Ok(0)
    }

    fn remove_kv_garbage_ia_files(
        &mut self,
        ia_file_ids: &HashSet<u64>,
        col_file_ids: &HashSet<u64>,
        vec_idx_file_ids: &HashSet<u64>,
        fts_ids: &HashSet<u64>,
        skip_gc_file_ids: &HashSet<u64>,
    ) -> kvengine::Result<()> {
        let Some(ia_gc_runner) = self.ia_gc_runner.as_mut() else {
            return Ok(());
        };

        let state_of = |file_id| {
            if skip_gc_file_ids.contains(&file_id) {
                IaFileGcState::Protected
            } else if ia_file_ids.contains(&file_id)
                || col_file_ids.contains(&file_id)
                || vec_idx_file_ids.contains(&file_id)
                || fts_ids.contains(&file_id)
            {
                IaFileGcState::Live
            } else {
                IaFileGcState::NotLive
            }
        };
        ia_gc_runner.run(state_of);
        Ok(())
    }

    fn is_old_file(&self, meta: Metadata) -> bool {
        let modified = meta.modified().unwrap();
        let dur = modified.elapsed().unwrap_or_default();
        dur > self.timeout
    }
}

fn ia_gc_config_for_timeout(timeout: Duration) -> IaGcConfig {
    #[cfg_attr(not(feature = "testexport"), allow(unused_mut))]
    let mut config = IaGcConfig::default();

    // For test purpose.
    #[cfg(feature = "testexport")]
    if timeout <= Duration::from_secs(60) {
        config = IaGcConfig::new_for_test();
        warn!("IA gc runner use test config: {:?}", config);
    }

    config.meta_lifetime = ReadableDuration(timeout);
    config
}

#[cfg(test)]
mod tests {
    use std::{io, time::Duration};

    use super::*;

    const SHORT: Duration = Duration::from_secs(30);
    const LONG: Duration = Duration::from_secs(90);

    fn enforced_lifetime(lifetime: Duration) -> (EnforcedLifetime, Arc<LocalFileGcLifetime>) {
        let published = Arc::new(LocalFileGcLifetime::new(lifetime));
        (
            EnforcedLifetime::new(lifetime, published.clone()),
            published,
        )
    }

    #[test]
    fn test_lifetime_increase_is_published_when_the_pass_enforces_it() {
        let (mut lifetime, published) = enforced_lifetime(SHORT);
        let pass_start = StdInstant::now();
        let before_pass = pass_start - Duration::from_millis(1);

        assert_eq!(lifetime.begin_pass(Some(LONG), pass_start), LONG);
        assert_eq!(published.min_since(before_pass), SHORT);
        std::thread::sleep(Duration::from_millis(1));
        assert_eq!(published.min_since(StdInstant::now()), LONG);
    }

    #[test]
    fn test_lifetime_decrease_is_published_at_once_and_enforced_later() {
        let (mut lifetime, published) = enforced_lifetime(LONG);
        let now = StdInstant::now();
        let grace = SHORT / 3;

        assert_eq!(lifetime.begin_pass(Some(SHORT), now), LONG);
        assert_eq!(published.min_since(now), SHORT);
        assert_eq!(lifetime.begin_pass(None, now + grace / 2), LONG);
        assert_eq!(
            lifetime.begin_pass(None, now + grace + Duration::from_secs(1)),
            SHORT
        );
    }

    #[test]
    fn test_lifetime_decrease_grace_starts_at_publication() {
        let (mut lifetime, _) = enforced_lifetime(LONG);
        let grace = SHORT / 3;
        // The pass sampled its start long before it published the decrease.
        let stale_pass_start = StdInstant::now()
            .checked_sub(grace * 2)
            .expect("test needs a monotonic clock older than the grace");

        assert_eq!(lifetime.begin_pass(Some(SHORT), stale_pass_start), LONG);
        // The next pass starts right after the publication and must keep the
        // longer lifetime for the whole grace.
        assert_eq!(lifetime.begin_pass(None, StdInstant::now()), LONG);
    }

    #[test]
    fn test_unrelated_config_updates_do_not_postpone_decrease() {
        let (mut lifetime, _) = enforced_lifetime(LONG);
        let now = StdInstant::now();
        let after_grace = now + SHORT / 3 + Duration::from_secs(1);

        assert_eq!(lifetime.begin_pass(Some(SHORT), now), LONG);
        // Another rfstore setting changed, so the same lifetime is observed
        // again before and after the grace.
        assert_eq!(lifetime.begin_pass(Some(SHORT), now + SHORT / 6), LONG);
        assert_eq!(lifetime.begin_pass(Some(SHORT), after_grace), SHORT);
        assert_eq!(lifetime.begin_pass(Some(SHORT), after_grace), SHORT);
    }

    #[test]
    fn test_lifetime_increase_cancels_pending_decrease() {
        let (mut lifetime, _) = enforced_lifetime(LONG);
        let now = StdInstant::now();

        assert_eq!(lifetime.begin_pass(Some(SHORT), now), LONG);
        assert_eq!(lifetime.begin_pass(Some(LONG), now), LONG);
        assert_eq!(lifetime.begin_pass(None, now + LONG), LONG);
    }

    #[test]
    fn test_retired_file_gc_keeps_enforced_lifetime_until_decrease_grace_ends() {
        let (engine, _) = kvengine::test_engine::new_test_engine();
        kvengine::test_engine::install_lock_cf_test_table(&engine, 9001, &[(1, b"value".to_vec())]);
        let path = engine.opts.local_dirs[0].join(kvengine::new_sst_filename(9001));
        fs::write(&path, b"file").unwrap();
        fs::File::open(&path)
            .unwrap()
            .set_times(fs::FileTimes::new().set_modified(std::time::SystemTime::UNIX_EPOCH))
            .unwrap();
        let mut config = Config::default();
        config.local_file_gc_timeout = ReadableDuration(LONG);
        let config = Arc::new(tikv_util::config::VersionTrack::new(config));
        let published = Arc::new(LocalFileGcLifetime::new(LONG));
        let mut gc = GcRunner::new_with_tracker(
            engine.engine.clone(),
            None,
            LONG,
            published.clone(),
            config.clone().tracker("gc-runner".into()),
        );

        // Retire the file with an age between the short and long lifetimes.
        engine.remove_shard(1);
        gc.run(GcTask::CollectRetiredFiles);
        gc.retired_files.front_mut().unwrap().0 -= SHORT + Duration::from_secs(1);
        config
            .update(|c| -> Result<(), ()> {
                c.local_file_gc_timeout = ReadableDuration(SHORT);
                Ok(())
            })
            .unwrap();

        // A collection between full passes neither observes nor enforces the
        // decrease.
        gc.run(GcTask::CollectRetiredFiles);
        assert_eq!(gc.timeout, LONG);
        assert_eq!(gc.retired_files.len(), 1);
        assert_eq!(published.min_since(StdInstant::now()), LONG);

        // The full pass publishes the decrease but keeps the retired ID and
        // the file during the grace.
        gc.run(GcTask::Gc);
        assert_eq!(published.min_since(StdInstant::now()), SHORT);
        assert_eq!(gc.timeout, LONG);
        assert_eq!(gc.retired_files.len(), 1);
        assert!(path.exists());
        gc.run(GcTask::CollectRetiredFiles);
        assert_eq!(gc.retired_files.len(), 1);

        // Once the grace has passed, the next full pass enforces the decrease
        // and the expired retirement no longer protects the file.
        let (_, enforce_at) = gc.lifetime.pending_decrease.as_mut().unwrap();
        *enforce_at = StdInstant::now();
        gc.run(GcTask::Gc);
        assert_eq!(gc.timeout, SHORT);
        assert!(gc.retired_files.is_empty());
        assert!(!path.exists());
    }

    #[test]
    fn test_retired_file_gc_expires_batches_when_directory_scan_fails() {
        let (engine, _) = kvengine::test_engine::new_test_engine();
        kvengine::test_engine::install_lock_cf_test_table(&engine, 9001, &[(1, b"value".to_vec())]);
        let shard = engine.get_shard(1).unwrap();
        let dir = engine.opts.local_dirs[0].clone();
        let path = dir.join(kvengine::new_sst_filename(9001));
        fs::write(&path, b"file").unwrap();
        fs::File::open(&path)
            .unwrap()
            .set_times(fs::FileTimes::new().set_modified(std::time::SystemTime::UNIX_EPOCH))
            .unwrap();
        let grace = Duration::from_secs(1800);
        let mut gc = GcRunner::new(engine.engine.clone(), None, grace);
        let hidden = dir.with_extension("hidden");
        fs::rename(&dir, &hidden).unwrap();

        engine.remove_shard(1);
        gc.run(GcTask::CollectRetiredFiles);
        for _ in 0..8 {
            // A notification must expire the old occurrence of this same ID.
            gc.retired_files.front_mut().unwrap().0 -= grace;
            engine.insert_shard(shard.clone());
            engine.remove_shard(1);
            gc.run(GcTask::CollectRetiredFiles);
            assert_eq!(gc.retired_files.len(), 1);
            assert_eq!(gc.retired_files.front().unwrap().1.as_ref(), &[9001]);
            gc.gc_kv_files().unwrap_err();
            assert_eq!(gc.retired_files.len(), 1);

            // With no new notification, a failed full scan must still expire it.
            gc.retired_files.front_mut().unwrap().0 -= grace;
            gc.gc_kv_files().unwrap_err();
            assert!(gc.retired_files.is_empty());
            engine.insert_shard(shard.clone());
            engine.remove_shard(1);
            gc.run(GcTask::CollectRetiredFiles);
        }
        fs::rename(hidden, &dir).unwrap();
        // Full GC must also replace an expired occurrence with a new retirement.
        gc.retired_files.front_mut().unwrap().0 -= grace;
        engine.insert_shard(shard);
        engine.remove_shard(1);
        gc.run(GcTask::Gc);
        assert_eq!(gc.retired_files.len(), 1);
        assert!(
            path.exists(),
            "the latest retirement still protects the file"
        );
        gc.retired_files.front_mut().unwrap().0 -= grace;
        gc.run(GcTask::Gc);
        assert!(!path.exists());
        assert!(gc.retired_files.is_empty());
    }

    #[test]
    fn ia_gc_config_uses_local_file_gc_timeout_for_meta_lifetime() {
        let timeout = Duration::from_secs(123);
        let config = ia_gc_config_for_timeout(timeout);
        assert_eq!(config.meta_lifetime.0, timeout);
    }

    #[test]
    fn ia_gc_config_for_short_timeout_preserves_test_intervals() {
        let timeout = Duration::from_secs(12);
        let config = ia_gc_config_for_timeout(timeout);

        assert_eq!(config.meta_lifetime.0, timeout);
        assert_eq!(
            config.segment_interval,
            IaGcConfig::new_for_test().segment_interval
        );
        assert_eq!(config.tmp_lifetime, IaGcConfig::new_for_test().tmp_lifetime);
    }

    #[test]
    fn test_not_found_ctx_for_io_error() {
        let err = kvengine::Error::Io {
            err: io::Error::new(io::ErrorKind::NotFound, "tmp gone"),
            ctx: "gc.tmp.metadata".to_string(),
        };
        assert_eq!(GcRunner::not_found_ctx(&err), Some("gc.tmp.metadata"));
    }

    #[test]
    fn test_not_found_ctx_for_non_not_found_error() {
        let err = kvengine::Error::Io {
            err: io::Error::new(io::ErrorKind::PermissionDenied, "permission denied"),
            ctx: "gc.tmp.metadata".to_string(),
        };
        assert_eq!(GcRunner::not_found_ctx(&err), None);
    }
}
