// Copyright 2025 PingCAP, Inc.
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
    ffi::OsStr,
    fs,
    fs::DirEntry,
    io,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use tikv_util::{box_err, config::ReadableDuration, time::Instant};

use crate::{
    Error as KvError, IoContext,
    ia::{
        ia_file::parse_table_meta_filename,
        manager::IaManager,
        types::{FileSegmentIdent, SEGMENT_LOCAL_FILE_SUFFIX, TABLE_META_LOCAL_FILE_SUFFIX},
        util::TEMPORARY_FILE_SUFFIX,
    },
    table::local_file_lifecycle::remove_if_unused,
};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("IA GC error {0}")]
    IaGc(#[from] Box<dyn std::error::Error + Send + Sync>),
    // #[error("IA GC IO error {0}")]
    // Io(#[from] io::Error),
    #[error("IA GC IO error {0}")]
    Io(#[from] crate::Error),
}

impl From<io::Error> for Error {
    fn from(err: io::Error) -> Self {
        Self::Io(KvError::Io {
            err,
            ctx: "".to_string(),
        })
    }
}

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct IaGcConfig {
    /// The lifetime of not-live local table meta files.
    ///
    /// This is set by rfstore from `local_file_gc_timeout`. The config name is
    /// kept as `meta-lifetime` to preserve the existing cloud-worker config
    /// surface while live table meta files stay protected by GC state.
    pub meta_lifetime: ReadableDuration,
    pub segment_interval: ReadableDuration,
    pub tmp_lifetime: ReadableDuration,
}

impl Default for IaGcConfig {
    fn default() -> Self {
        Self {
            meta_lifetime: ReadableDuration::minutes(30),
            segment_interval: ReadableDuration::days(1),
            tmp_lifetime: ReadableDuration::minutes(1),
        }
    }
}

#[cfg(any(test, feature = "testexport"))]
impl IaGcConfig {
    pub fn new_for_test() -> Self {
        Self {
            meta_lifetime: ReadableDuration::secs(30),
            segment_interval: ReadableDuration::secs(0), // Run on every `interval`.
            tmp_lifetime: ReadableDuration::secs(10),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IaFileGcState {
    /// The file is still referenced by current shard metadata.
    Live,
    /// The file is no longer referenced by current shard metadata.
    NotLive,
    /// The file may still be used by pending operations and must not be GCed.
    Protected,
}

macro_rules! try_exists {
    ($e:expr) => {{
        match $e {
            Ok(t) => Ok(t),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Ok(false);
            }
            Err(err) => Err(err),
        }
    }};
}

pub struct IaGcRunner {
    config: IaGcConfig,
    ia_mgr: IaManager,

    meta_paths: Arc<Vec<PathBuf>>,

    segment_paths: Vec<PathBuf>,
    segment_last_gc_time: Instant,
}

impl IaGcRunner {
    pub fn new(config: IaGcConfig, ia_mgr: IaManager, meta_paths: Arc<Vec<PathBuf>>) -> Self {
        info!("create IaGcRunner"; "config" => ?config);
        let segment_paths = ia_mgr.main_store_paths().to_vec();
        Self {
            config,
            ia_mgr,
            meta_paths,
            segment_paths,
            segment_last_gc_time: Instant::now_coarse(),
        }
    }

    pub fn set_config(&mut self, config: IaGcConfig) {
        self.config = config;
    }

    pub fn set_meta_lifetime(&mut self, lifetime: ReadableDuration) {
        self.config.meta_lifetime = lifetime;
    }

    pub fn run(&mut self, state_of: impl Fn(u64) -> IaFileGcState) {
        if let Err(err) = self.meta_file_gc(&state_of) {
            error!("ia gc: meta file gc failed"; "err" => ?err);
            debug_assert!(false, "meta file gc failed: {:?}", err);
        }
        if let Err(err) = self.segment_gc(state_of) {
            error!("ia gc: segment gc failed"; "err" => ?err);
            debug_assert!(false, "segment gc failed: {:?}", err);
        }
    }

    pub fn meta_file_gc(&mut self, state_of: impl Fn(u64) -> IaFileGcState) -> Result<usize> {
        let mut removed_count = 0;
        for meta_path in self.meta_paths.iter() {
            removed_count += Self::walk_dir(
                meta_path,
                &[TABLE_META_LOCAL_FILE_SUFFIX, TEMPORARY_FILE_SUFFIX],
                |extension, path, entry| {
                    if extension == TABLE_META_LOCAL_FILE_SUFFIX {
                        self.handle_meta_file(path, &entry, &state_of)
                    } else if extension == TEMPORARY_FILE_SUFFIX {
                        self.handle_temp(path, &entry)
                    } else {
                        unreachable!()
                    }
                },
            )?;
        }
        Ok(removed_count)
    }

    fn handle_meta_file(
        &self,
        path: &Path,
        entry: &DirEntry,
        state_of: impl Fn(u64) -> IaFileGcState,
    ) -> Result<bool /* is_removed */> {
        let filename = path
            .file_name()
            .ok_or_else(|| -> Error { box_err!("no filename: {path:?}") })?;
        let filename = filename.to_string_lossy();
        let Some((file_id, _)) = parse_table_meta_filename(filename.as_ref()) else {
            debug_assert!(false, "invalid filename of table meta: {:?}", path);
            warn!("ia gc: invalid filename of table meta"; "path" => ?path);
            return Ok(false);
        };
        let lifetime = match state_of(file_id) {
            // Live table meta is still part of the active read path. Keep it
            // out of GC until that path can recreate a missing local meta file
            // transparently.
            IaFileGcState::Live | IaFileGcState::Protected => return Ok(false),
            IaFileGcState::NotLive => self.config.meta_lifetime.0,
        };
        let metadata = try_exists!(entry.metadata()).ctx("gc.metadata")?;
        let modified_dur = metadata
            .modified()
            .ctx("gc.modified")?
            .elapsed()
            .unwrap_or_default();
        if modified_dur > lifetime {
            let is_removed = self
                .remove_file(path, lifetime, || self.ia_mgr.remove_table_meta(file_id))
                .with_ctx(|| format!("remove_meta.{}", path.display()))?;
            return Ok(is_removed);
        }
        Ok(false)
    }

    pub fn segment_gc(&mut self, state_of: impl Fn(u64) -> IaFileGcState) -> Result<usize> {
        if self.segment_paths.is_empty() {
            return Ok(0);
        };
        if self.segment_last_gc_time.saturating_elapsed() < self.config.segment_interval.0 {
            return Ok(0);
        }

        self.segment_last_gc_time = Instant::now_coarse();
        let mut removed_count = 0;
        for segment_path in self.segment_paths.iter() {
            removed_count += Self::walk_dir(
                segment_path,
                &[SEGMENT_LOCAL_FILE_SUFFIX, TEMPORARY_FILE_SUFFIX],
                |extension, path, entry| {
                    if extension == SEGMENT_LOCAL_FILE_SUFFIX {
                        self.handle_segment(path, &state_of)
                    } else if extension == TEMPORARY_FILE_SUFFIX {
                        self.handle_temp(path, &entry)
                    } else {
                        unreachable!()
                    }
                },
            )?;
        }
        Ok(removed_count)
    }

    fn handle_segment(
        &self,
        path: &Path,
        state_of: impl Fn(u64) -> IaFileGcState,
    ) -> Result<bool /* is_removed */> {
        let file_name = path
            .file_name()
            .ok_or_else(|| -> Error { box_err!("gc.file_name.{path:?}") })?;
        let file_name = file_name.to_string_lossy();
        let Some(segment_ident) = FileSegmentIdent::parse_local_filename(file_name.as_ref()) else {
            debug_assert!(false, "illegal segment file name: {:?}", file_name.as_ref());
            return Ok(false);
        };
        // Pending/blacklisted files must not be touched. Other orphaned
        // segments are safe to drop once IA manager no longer tracks them.
        if state_of(segment_ident.file_id) == IaFileGcState::Protected {
            return Ok(false);
        }
        if !self.ia_mgr.contains_segment(segment_ident) {
            warn!("ia gc: segment file is leaked"; "path" => ?path, "segment" => %segment_ident);
            let is_removed = self
                .remove_file(path, Duration::ZERO, || {})
                .with_ctx(|| format!("remove_segment.{}", path.display()))?;
            return Ok(is_removed);
        }
        Ok(false)
    }

    fn handle_temp(&self, path: &Path, entry: &DirEntry) -> Result<bool /* is_removed */> {
        let metadata = try_exists!(entry.metadata()).ctx("gc.metadata")?;
        let modified_dur = metadata
            .modified()
            .ctx("gc.modified")?
            .elapsed()
            .unwrap_or_default();
        if modified_dur >= self.config.tmp_lifetime.0 {
            let is_removed = self
                .remove_file(path, self.config.tmp_lifetime.0, || {})
                .with_ctx(|| format!("remove_seg_tmp.{}", path.display()))?;
            return Ok(is_removed);
        }
        Ok(false)
    }

    fn remove_file(
        &self,
        path: &Path,
        lifetime: Duration,
        before_remove: impl FnOnce(),
    ) -> io::Result<bool> {
        match remove_if_unused(
            path,
            |meta| {
                meta.modified()
                    .ok()
                    .and_then(|mtime| mtime.elapsed().ok())
                    .is_some_and(|age| age >= lifetime)
            },
            || {
                before_remove();
                info!("ia gc: remove file {:?}", path);
            },
        ) {
            Ok(removed) => Ok(removed),
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                // Removed by segment eviction of IA manager.
                info!("ia gc: remove file not found: {:?}", path);
                Ok(false)
            }
            Err(err) => Err(err),
        }
    }

    fn walk_dir<F>(dir: &Path, extensions: &[&str], mut f: F) -> Result<usize>
    where
        F: FnMut(&OsStr /* extension */, &Path, DirEntry) -> Result<bool>,
    {
        let mut removed_count = 0;
        let entries = fs::read_dir(dir).with_ctx(|| format!("gc.read_dir.{dir:?}"))?;
        for e in entries {
            let entry = e.ctx("gc.entry")?;
            let path = entry.path();
            let Some(ext) = path.extension() else {
                continue;
            };
            if extensions.iter().any(|&x| x == ext) {
                match f(ext, &path, entry) {
                    Ok(is_removed) => removed_count += is_removed as usize,
                    Err(err) => {
                        error!("ia gc: handle file failed"; "err" => ?err, "path" => ?path);
                        debug_assert!(false, "handle file failed: {:?}: {:?}", path, err);
                    }
                }
            }
        }
        Ok(removed_count)
    }

    // For test purpose.
    #[cfg(any(test, feature = "testexport"))]
    pub fn set_segment_path(&mut self, paths: Vec<PathBuf>) {
        self.segment_paths = paths;
    }
}
