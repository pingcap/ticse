// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    io,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

use kvengine::dfs::ReservableWriter;
use native_br::common::TempLocalObject;
use tikv_util::{box_err, box_try, warn};

use crate::Result;

const WAL_SPOOL_SUBDIR: &str = "wal_spool";

static WAL_SPOOL_TMP_ID: AtomicU64 = AtomicU64::new(0);

#[inline]
pub(crate) fn spool_dir_for_store(working_dir: &Path, store_id: u64) -> PathBuf {
    working_dir
        .join(store_id.to_string())
        .join(WAL_SPOOL_SUBDIR)
}

/// Best-effort cleanup for stale `wal_spool/` directories on startup.
///
/// The spool files are temporary and should not persist across restarts.
pub(crate) fn cleanup_stale_wal_spool_dirs(worker_dir: &Path) {
    let entries = match std::fs::read_dir(worker_dir) {
        Ok(entries) => entries,
        Err(err) => {
            warn!("cleanup wal_spool: read_dir failed"; "dir" => ?worker_dir, "err" => ?err);
            return;
        }
    };
    for entry in entries.flatten() {
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if !file_type.is_dir() {
            continue;
        }
        let spool_dir = entry.path().join(WAL_SPOOL_SUBDIR);
        if let Err(err) = std::fs::remove_dir_all(&spool_dir) {
            if err.kind() != std::io::ErrorKind::NotFound {
                warn!("cleanup wal_spool: remove_dir_all failed"; "dir" => ?spool_dir, "err" => ?err);
            }
        }
    }
}

pub(crate) fn create_temp_wal_spool_object(
    spool_dir: &Path,
    store_id: u64,
    epoch_id: u32,
    start_off: u64,
) -> Result<TempLocalObject> {
    box_try!(std::fs::create_dir_all(spool_dir));
    let tmp_id = WAL_SPOOL_TMP_ID.fetch_add(1, Ordering::Relaxed);
    let path = spool_dir.join(format!(
        "store_{store_id}_epoch_{epoch_id}_start_{start_off}_tmp_{tmp_id}.wal.tmp"
    ));
    TempLocalObject::create(path)
        .map_err(|e| box_err!("create temp wal spool file failed: {:?}", e))
}

pub(crate) struct TempLocalObjectWriter {
    inner: TempLocalObject,
}

impl TempLocalObjectWriter {
    pub(crate) fn new(inner: TempLocalObject) -> Self {
        Self { inner }
    }

    pub(crate) fn into_inner(self) -> TempLocalObject {
        self.inner
    }
}

impl io::Write for TempLocalObjectWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.inner.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

impl ReservableWriter for TempLocalObjectWriter {
    fn reserve_capacity(&mut self, _additional: u64) {}
}
