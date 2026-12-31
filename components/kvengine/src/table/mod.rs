// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2023 PingCAP, Inc.

pub mod blobtable;
pub mod columnar;
mod compression;
pub mod file;
mod format;
pub mod fts;
pub mod memtable;
pub mod merge_iterator;
pub mod schema_file;
pub mod sstable;
pub mod table;
pub mod tiny_meta;
pub mod txn_file;
pub mod vector_index;

#[cfg(test)]
mod tests;

pub use merge_iterator::*;
pub use table::*;
pub use txn_file::*;

pub struct EncryptionProperty {
    pub data_key_id: u64,
    pub encrypted_data_key: Vec<u8>,
    pub method: u8,
}

/// Verify in a child process that reading a corrupt local file inside a
/// coprocessor guard unlinks the file and terminates the process.
#[cfg(test)]
pub(crate) fn check_corrupt_read(
    test: &str,
    source: &dyn file::File,
    read: impl FnOnce(std::sync::Arc<dyn file::File>),
) {
    const DIR: &str = "TIKV_TEST_CORRUPT_FILE_DIR";
    if let Ok(dir) = std::env::var(DIR) {
        let path = std::path::Path::new(&dir).join("table");
        let file = std::sync::Arc::new(file::LocalFile::open(source.id(), path).unwrap());
        tikv_util::set_panic_hook(false, &dir);
        tikv_util::set_current_region_thread_local(42);
        let _ = tikv_util::catch_cop_panic(std::panic::AssertUnwindSafe(|| read(file)));
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("table");
    let mut bytes = source.mmap2().unwrap().to_vec();
    // Leave the metadata intact so the file can still be opened.
    bytes[0] ^= 1;
    std::fs::write(&path, bytes).unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .arg(test)
        .env(DIR, dir.path())
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(!path.exists());
    assert!(tikv_util::panic_region_file_path(dir.path(), 42).exists());
    assert!(!tikv_util::panic_mark_file_exists(dir.path()));
}
