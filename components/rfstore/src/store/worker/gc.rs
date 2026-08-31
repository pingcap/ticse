// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2023 PingCAP, Inc.

#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsStr,
    fmt::{Display, Formatter, Write},
    fs,
    fs::Metadata,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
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
    error, info, warn,
    worker::{Runnable, RunnableWithTimer},
};

use crate::store::{
    Config,
    row_file::{Attribution, RowFileId, RowFileOwnership, RowFileState, RowFileType},
    worker::metrics::*,
};
pub struct GcTask {}

impl Display for GcTask {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "GcTask")
    }
}

#[derive(Clone, Copy)]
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
    pub accounting_files: Vec<PathBuf>,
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

/// The GC worker periodically removes unused local files to release storage
/// resources.
pub struct GcRunner {
    kv: kvengine::Engine,
    raft: Option<rfengine::RfEngine>,
    ownership: Arc<RowFileOwnership>,
    ia_gc_runner: Option<IaGcRunner>,
    importer: Option<Arc<SstImporter>>,
    timeout: Duration,
    cfg_tracker: Option<Tracker<Config>>,
}

impl Runnable for GcRunner {
    type Task = GcTask;

    fn run(&mut self, _: GcTask) {
        if let Some(cfg_tracker) = self.cfg_tracker.as_mut() {
            if let Some(c) = cfg_tracker.any_new() {
                self.timeout = c.local_file_gc_timeout.0;
                if let Some(ia_gc_runner) = self.ia_gc_runner.as_mut() {
                    ia_gc_runner.set_meta_lifetime(ReadableDuration(self.timeout));
                }
            }
        }

        if let Err(err) = self.gc_importer_files() {
            LOCAL_FILE_GC_ERRORS.with_label_values(&["other"]).inc();
            error!("local file gc importer files failed {:?}", err);

            fail_point!("gc_importer_files_failed", |_| {});
        }
        if let Err(err) = self.gc_kv_files() {
            self.publish_incomplete();
            LOCAL_FILE_GC_ERRORS.with_label_values(&["other"]).inc();
            error!("local file gc kv files failed {:?}", err);

            fail_point!("gc_kv_files_failed", |_| {});
        }
    }
}

impl RunnableWithTimer for GcRunner {
    fn on_timeout(&mut self) {
        self.run(GcTask {});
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
        Self::new_impl(kv, importer, timeout, None, None, RowFileOwnership::empty())
    }

    pub fn new_with_tracker(
        kv: kvengine::Engine,
        importer: Option<Arc<SstImporter>>,
        timeout: Duration,
        cfg_tracker: Tracker<Config>,
    ) -> Self {
        Self::new_impl(
            kv,
            importer,
            timeout,
            Some(cfg_tracker),
            None,
            RowFileOwnership::empty(),
        )
    }

    pub(crate) fn new_with_row_file_tracker(
        kv: kvengine::Engine,
        importer: Option<Arc<SstImporter>>,
        timeout: Duration,
        cfg_tracker: Tracker<Config>,
        raft: rfengine::RfEngine,
        ownership: Arc<RowFileOwnership>,
    ) -> Self {
        Self::new_impl(
            kv,
            importer,
            timeout,
            Some(cfg_tracker),
            Some(raft),
            ownership,
        )
    }

    fn new_impl(
        kv: kvengine::Engine,
        importer: Option<Arc<SstImporter>>,
        timeout: Duration,
        cfg_tracker: Option<Tracker<Config>>,
        raft: Option<rfengine::RfEngine>,
        ownership: Arc<RowFileOwnership>,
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
            raft,
            ownership,
            ia_gc_runner,
            importer,
            timeout,
            cfg_tracker,
        }
    }

    fn gc_kv_files(&mut self) -> kvengine::Result<()> {
        let pending_before_scan = self.ownership.pending_files();
        // Take a snapshot of the filesystem at the beginning of GC process.
        let collect_fs_files = self.collect_files_from_dir()?;
        LOCAL_FILES.set(collect_fs_files.accounting_files.len() as i64);

        let collect_file_ids = self.collect_file_ids()?;
        let present = self.collect_present_row_files(
            collect_fs_files
                .normal_files
                .iter()
                .chain(&collect_fs_files.txn_files)
                .cloned()
                .collect::<Vec<_>>()
                .as_slice(),
        )?;
        self.ownership
            .remove_absent_pending(&pending_before_scan, &present);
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
        self.publish_row_file_metrics(&collect_fs_files.accounting_files)?;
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
        let mut extra_dirs = Vec::new();
        if let Some(raft) = &self.raft {
            extra_dirs.extend(
                IntoIterator::into_iter([raft.db_dir(), raft.wal_dir(), raft.wal_secondary_dir()])
                    .flatten()
                    .map(Path::to_path_buf),
            );
        }
        if let Some(importer) = &self.importer {
            extra_dirs.push(importer.get_root_dir().to_path_buf());
        }
        if let kvengine::context::IaCtx::Enabled(ia_mgr, meta_paths) = self.kv.ia_ctx() {
            extra_dirs.extend(meta_paths.iter().cloned());
            extra_dirs.extend(ia_mgr.main_store_paths().iter().cloned());
        }
        collect_files.accounting_files = Self::collect_accounting_files(
            &collect_files.normal_files,
            &collect_files.txn_files,
            extra_dirs,
        )?;
        Ok(collect_files)
    }

    fn collect_accounting_files(
        normal_files: &[PathBuf],
        txn_files: &[PathBuf],
        extra_dirs: impl IntoIterator<Item = PathBuf>,
    ) -> kvengine::Result<Vec<PathBuf>> {
        let mut files = normal_files.iter().chain(txn_files).cloned().collect();
        for dir in extra_dirs {
            Self::collect_files_recursively(&dir, &mut files)?;
        }
        files.sort_unstable();
        files.dedup();
        Ok(files)
    }

    fn collect_files_recursively(dir: &Path, files: &mut Vec<PathBuf>) -> kvengine::Result<()> {
        for entry in fs::read_dir(dir).with_ctx(|| format!("gc.accounting.read_dir: {dir:?}"))? {
            let path = entry.ctx("gc.accounting.entry")?.path();
            if path.is_file() {
                files.push(path);
            } else if path.is_dir() {
                Self::collect_files_recursively(&path, files)?;
            }
        }
        Ok(())
    }

    fn collect_file_ids(&self) -> kvengine::Result<CollectFileIds> {
        let mut collect_file_ids = CollectFileIds::default();
        let shards = self.kv.safe_collect_all_shards()?;
        let mut ownership_shards = BTreeMap::new();
        let known = self.raft.as_ref().map_or_else(BTreeSet::new, |raft| {
            raft.get_region_peer_map().into_keys().collect()
        });
        // Start with existing blacklist files
        let mut skip_gc_files = (*self.kv.get_files_in_blacklist()).clone();

        for shard in shards.into_values() {
            ownership_shards.insert(
                shard.id,
                (
                    shard.range.keyspace_id,
                    RowFileOwnership::files_from_shard(&shard),
                ),
            );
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

        self.ownership.reconcile_shards(ownership_shards, &known);

        collect_file_ids.skip_gc_file_ids = skip_gc_files;
        Ok(collect_file_ids)
    }

    fn parse_row_file(path: &Path) -> kvengine::Result<Option<RowFileId>> {
        let name = path.to_str().unwrap_or_default();
        if name.ends_with(SST_FILE_SUFFIX) {
            return Ok(sstable::parse_file_id(path)
                .ok()
                .map(|id| RowFileId::new(RowFileType::Sst, id)));
        }
        if name.ends_with(BLOB_FILE_SUFFIX) {
            return Ok(Self::parse_file_id(path, BLOB_FILE_SUFFIX.len())
                .ok()
                .map(|id| RowFileId::new(RowFileType::Blob, id)));
        }
        for (suffix, ty) in [
            (".txn", RowFileType::Txn),
            (".col", RowFileType::Columnar),
            (".schema", RowFileType::Schema),
            (".vec", RowFileType::VectorIndex),
            (".ftspack", RowFileType::FtsPacked),
            (".ftsded", RowFileType::FtsDedicated),
            (".encdict", RowFileType::EncryptionDict),
        ] {
            if name.ends_with(suffix) {
                return Ok(Self::parse_file_id(path, suffix.len())
                    .ok()
                    .map(|id| RowFileId::new(ty, id)));
            }
        }
        Ok(None)
    }

    fn collect_present_row_files(
        &self,
        paths: &[PathBuf],
    ) -> kvengine::Result<BTreeSet<RowFileId>> {
        let mut result = BTreeSet::new();
        for path in paths {
            if let Some(file) = Self::parse_row_file(path)? {
                result.insert(file);
            }
        }
        Ok(result)
    }

    #[cfg(unix)]
    fn allocated_bytes(meta: &Metadata) -> u64 {
        meta.blocks().saturating_mul(512)
    }

    #[cfg(not(unix))]
    fn allocated_bytes(meta: &Metadata) -> u64 {
        meta.len()
    }

    fn publish_row_file_metrics(&self, paths: &[PathBuf]) -> kvengine::Result<()> {
        let mut files = Vec::new();
        for path in paths {
            let metadata =
                match fs::metadata(path).with_ctx(|| format!("row-file.metadata:{path:?}")) {
                    Ok(metadata) => metadata,
                    Err(err) if Self::not_found_ctx(&err).is_some() => continue,
                    Err(err) => return Err(err),
                };
            files.push((
                Self::parse_row_file(path)?,
                Self::allocated_bytes(&metadata),
            ));
        }
        let (totals, complete, shared) = Self::aggregate_row_file_metrics(&self.ownership, files);
        KEYSPACE_LOCAL_ROW_FILE_BYTES.reset();
        for ((key, ty, state), bytes) in totals {
            KEYSPACE_LOCAL_ROW_FILE_BYTES
                .with_label_values(&[&key.to_string(), ty.label(), state.label()])
                .set(bytes.min(i64::MAX as u64) as i64);
        }
        KEYSPACE_LOCAL_ROW_FILE_COMPLETE.reset();
        for (key, ok) in complete {
            KEYSPACE_LOCAL_ROW_FILE_COMPLETE
                .with_label_values(&[&key.to_string()])
                .set(i64::from(ok));
        }
        STORE_LOCAL_SHARED_BYTES.set(shared.min(i64::MAX as u64) as i64);
        Ok(())
    }

    fn aggregate_row_file_metrics(
        ownership: &RowFileOwnership,
        files: impl IntoIterator<Item = (Option<RowFileId>, u64)>,
    ) -> (
        BTreeMap<(u32, RowFileType, RowFileState), u64>,
        BTreeMap<u32, bool>,
        u64,
    ) {
        let mut totals = BTreeMap::new();
        let mut complete: BTreeMap<u32, bool> = ownership
            .keyspaces()
            .into_iter()
            .map(|k| (k, true))
            .collect();
        let mut seen = BTreeSet::new();
        let mut shared = 0;
        for (file, bytes) in files {
            let Some(file) = file else {
                shared += bytes;
                continue;
            };
            if !seen.insert(file) {
                continue;
            }
            match ownership.attribution(file) {
                Some(Attribution::Conflict(keys)) => {
                    shared += bytes;
                    for key in keys {
                        complete.insert(key, false);
                    }
                }
                Some(Attribution::Owned(key, state)) => {
                    *totals.entry((key, file.file_type, state)).or_insert(0) += bytes;
                }
                None => {
                    shared += bytes;
                }
            }
        }
        (totals, complete, shared)
    }

    fn publish_incomplete(&self) {
        KEYSPACE_LOCAL_ROW_FILE_COMPLETE.reset();
        for key in self.ownership.keyspaces() {
            KEYSPACE_LOCAL_ROW_FILE_COMPLETE
                .with_label_values(&[&key.to_string()])
                .set(0);
        }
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
        let row_type = match file_type {
            LocalFileType::Sst => Some(RowFileType::Sst),
            LocalFileType::Blob => Some(RowFileType::Blob),
            LocalFileType::Col => Some(RowFileType::Columnar),
            LocalFileType::Schema => Some(RowFileType::Schema),
            LocalFileType::VecIdx => Some(RowFileType::VectorIndex),
            _ => None,
        };
        if let Some(row_type) = row_type {
            self.ownership
                .remove_physical_file(RowFileId::new(row_type, id));
        }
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
            self.ownership
                .remove_physical_file(RowFileId::new(RowFileType::Txn, id));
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
    use std::{fs, io, time::Duration};

    use super::*;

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

    #[test]
    fn parse_all_accounted_file_suffixes() {
        for (suffix, ty) in [
            ("sst", RowFileType::Sst),
            ("blob", RowFileType::Blob),
            ("txn", RowFileType::Txn),
            ("col", RowFileType::Columnar),
            ("schema", RowFileType::Schema),
            ("vec", RowFileType::VectorIndex),
            ("ftspack", RowFileType::FtsPacked),
            ("ftsded", RowFileType::FtsDedicated),
            ("encdict", RowFileType::EncryptionDict),
        ] {
            let path = std::path::PathBuf::from(format!("0000000000000001.{suffix}"));
            assert_eq!(
                GcRunner::parse_row_file(&path).unwrap(),
                Some(RowFileId::new(ty, 1))
            );
        }
    }

    #[test]
    fn importer_sst_name_is_shared() {
        let path = std::path::PathBuf::from("uuid_region_conf_ver_cf.sst");
        assert_eq!(GcRunner::parse_row_file(&path).unwrap(), None);
    }

    #[test]
    fn recursively_collects_accounting_files() {
        let root = tempfile::tempdir().unwrap();
        let nested = root.path().join("nested");
        let importer_temp = root.path().join(".temp");
        let importer_clone = root.path().join(".clone");
        fs::create_dir(&nested).unwrap();
        fs::create_dir(&importer_temp).unwrap();
        fs::create_dir(&importer_clone).unwrap();
        fs::write(root.path().join("root"), b"root").unwrap();
        fs::write(nested.join("child"), b"child").unwrap();
        fs::write(importer_temp.join("pending.sst"), b"temp").unwrap();
        fs::write(importer_clone.join("clone.sst"), b"clone").unwrap();
        let mut files = Vec::new();
        GcRunner::collect_files_recursively(root.path(), &mut files).unwrap();
        files.sort();
        assert_eq!(files.len(), 4);
        assert!(files.iter().any(|p| p.ends_with("root")));
        assert!(files.iter().any(|p| p.ends_with("child")));
        assert!(files.iter().any(|p| p.ends_with("pending.sst")));
        assert!(files.iter().any(|p| p.ends_with("clone.sst")));
    }

    #[test]
    fn collect_files_from_dir_includes_local_and_txn_files() {
        let (test_engine, _) = kvengine::test_engine::new_test_engine();
        let local_dir = test_engine.db_dirs()[0].clone();
        fs::write(local_dir.join("local.sst"), b"local").unwrap();
        fs::create_dir_all(local_dir.join("txn")).unwrap();
        fs::write(local_dir.join("txn/chunk"), b"txn").unwrap();
        let extra_root = tempfile::tempdir().unwrap();
        let secondary_wal = extra_root.path().join("wal-secondary");
        let mut raft_cfg = rfengine::RfEngineConfig::default();
        raft_cfg.wal_secondary_dir = secondary_wal.to_string_lossy().into_owned();
        let raft = rfengine::RfEngine::open(
            &extra_root.path().join("raft"),
            &raft_cfg,
            Some(extra_root.path()),
            None,
        )
        .unwrap();
        fs::write(raft.db_dir().unwrap().join("db-file"), b"raft").unwrap();
        fs::write(raft.wal_dir().unwrap().join("wal-file"), b"wal").unwrap();
        fs::write(secondary_wal.join("secondary-file"), b"secondary").unwrap();
        let importer_root = tempfile::tempdir().unwrap();
        let importer = Arc::new(
            SstImporter::new(
                &sst_importer::Config::default(),
                importer_root.path(),
                None,
                kvproto::kvrpcpb::ApiVersion::V2,
            )
            .unwrap(),
        );
        fs::write(importer.get_root_dir().join("import-file"), b"import").unwrap();
        let runner = GcRunner::new_impl(
            test_engine.engine.clone(),
            Some(importer),
            Duration::from_secs(1),
            None,
            Some(raft),
            RowFileOwnership::empty(),
        );

        let files = runner.collect_files_from_dir().unwrap();
        assert!(
            files
                .accounting_files
                .iter()
                .any(|p| p.ends_with("local.sst"))
        );
        assert!(
            files
                .accounting_files
                .iter()
                .any(|p| p.ends_with("txn/chunk"))
        );
        assert!(
            files
                .accounting_files
                .iter()
                .any(|p| p.ends_with("db-file"))
        );
        assert!(
            files
                .accounting_files
                .iter()
                .any(|p| p.ends_with("wal-file"))
        );
        assert!(
            files
                .accounting_files
                .iter()
                .any(|p| p.ends_with("secondary-file"))
        );
        assert!(
            files
                .accounting_files
                .iter()
                .any(|p| p.ends_with("import-file"))
        );
    }

    #[test]
    fn collect_accounting_files_includes_extra_storage_roots() {
        let roots = (0..4)
            .map(|_| tempfile::tempdir().unwrap())
            .collect::<Vec<_>>();
        let names = ["raft", "importer", "ia-meta", "ia-segment"];
        for (root, name) in roots.iter().zip(names) {
            fs::write(root.path().join(name), b"file").unwrap();
        }
        let files = GcRunner::collect_accounting_files(
            &[],
            &[],
            roots.iter().map(|root| root.path().to_path_buf()),
        )
        .unwrap();
        assert_eq!(files.len(), names.len());
        for (root, name) in roots.iter().zip(names) {
            assert!(files.iter().any(|p| p == &root.path().join(name)));
        }
    }

    #[test]
    fn row_file_metrics_deduplicate_and_count_unknown_files_as_shared() {
        let ownership = RowFileOwnership::empty();
        ownership.reconcile_shards(
            std::iter::once((
                1,
                (
                    7,
                    BTreeSet::from([
                        RowFileId::new(RowFileType::Sst, 11),
                        RowFileId::new(RowFileType::Sst, 12),
                    ]),
                ),
            ))
            .collect(),
            &BTreeSet::new(),
        );
        let files = [
            (Some(RowFileId::new(RowFileType::Sst, 11)), 10),
            (Some(RowFileId::new(RowFileType::Sst, 11)), 10),
            (Some(RowFileId::new(RowFileType::Sst, 12)), 20),
            (Some(RowFileId::new(RowFileType::Sst, 99)), 30),
        ];
        let (totals, complete, shared) = GcRunner::aggregate_row_file_metrics(&ownership, files);
        assert_eq!(
            totals.get(&(7, RowFileType::Sst, RowFileState::Live)),
            Some(&30)
        );
        assert_eq!(complete.get(&7), Some(&true));
        assert_eq!(shared, 30);
    }

    #[test]
    fn row_file_metrics_mark_conflicting_owners_incomplete() {
        let ownership = RowFileOwnership::empty();
        let file = RowFileId::new(RowFileType::Sst, 11);
        ownership.reconcile_shards(
            std::iter::once((1, (7, BTreeSet::from([file]))))
                .chain(std::iter::once((2, (8, BTreeSet::from([file])))))
                .collect(),
            &BTreeSet::new(),
        );
        let (totals, complete, shared) =
            GcRunner::aggregate_row_file_metrics(&ownership, [(Some(file), 10)]);
        assert!(totals.is_empty());
        assert_eq!(complete.get(&7), Some(&false));
        assert_eq!(complete.get(&8), Some(&false));
        assert_eq!(shared, 10);
    }

    #[test]
    fn row_file_metrics_reconcile_attributed_and_shared_bytes() {
        let ownership = RowFileOwnership::empty();
        let files = [
            (Some(RowFileId::new(RowFileType::Columnar, 1)), 11),
            (Some(RowFileId::new(RowFileType::FtsPacked, 2)), 13),
            (None, 17),
        ];
        ownership.reconcile_shards(
            std::iter::once((
                1,
                (
                    7,
                    BTreeSet::from([
                        RowFileId::new(RowFileType::Columnar, 1),
                        RowFileId::new(RowFileType::FtsPacked, 2),
                    ]),
                ),
            ))
            .collect(),
            &BTreeSet::new(),
        );
        let (totals, complete, shared) = GcRunner::aggregate_row_file_metrics(&ownership, files);
        let attributed: u64 = totals.values().sum();
        assert_eq!(attributed + shared, 41);
        assert_eq!(complete.get(&7), Some(&true));
    }
}
