use std::{io, ops::Range, path::Path, sync::Arc};

use bytes::Bytes;
use tantivy::directory::{
    error::{DeleteError, LockError, OpenReadError, OpenWriteError},
    Directory, DirectoryLock, FileHandle, FileSlice, Lock, OwnedBytes, WatchCallback, WatchHandle,
    WritePtr,
};

/// MmapDirectory - A custom Tantivy Directory implementation.
///
/// This directory holds pre-sliced `Bytes` references into a single
/// mmap'd data block for each of Tantivy's fixed file types.
/// This is far more efficient than a HashMap for a small, fixed set of files.
#[derive(Debug, Clone)]
pub struct MmapDirectory {
    // Direct fields for each file type. This is far more efficient
    // than a HashMap for a small, fixed set of files.
    meta: Option<Bytes>,
    managed: Option<Bytes>,
    term: Option<Bytes>,
    idx: Option<Bytes>,
    pos: Option<Bytes>,
    store: Option<Bytes>,
    fast: Option<Bytes>,
    fieldnorm: Option<Bytes>,
}

impl MmapDirectory {
    /// Creates a new MmapDirectory.
    ///
    /// It slices the main data_block immediately to populate the fields
    /// for each required Tantivy file.
    ///
    /// # Arguments
    /// * `data_block` - The entire mmap'd Data Block memory region.
    /// * `file_ranges` - Iterator of (file_type, offset, size) tuples.
    pub fn new<I>(data_block: Bytes, file_ranges: I) -> Self
    where
        I: IntoIterator<Item = (&'static str, u64, u64)>,
    {
        // Helper to create a slice if the size is > 0.
        // This avoids repetitive logic.
        let make_slice = |offset: u64, size: u64| {
            if size > 0 {
                let start = offset as usize;
                let end = start + size as usize;
                // It's critical to bounds-check here during construction.
                // If this fails, the data block is corrupt.
                if end <= data_block.len() {
                    return Some(data_block.slice(start..end));
                }
            }
            None
        };

        // Initialize all fields to None
        let mut meta = None;
        let mut managed = None;
        let mut term = None;
        let mut idx = None;
        let mut pos = None;
        let mut store = None;
        let mut fast = None;
        let mut fieldnorm = None;

        // Populate fields based on the provided file ranges
        for (file_type, offset, size) in file_ranges {
            let slice = make_slice(offset, size);
            match file_type {
                "meta.json" => meta = slice,
                ".managed.json" => managed = slice,
                "segment.term" => term = slice,
                "segment.idx" => idx = slice,
                "segment.pos" => pos = slice,
                "segment.store" => store = slice,
                "segment.fast" => fast = slice,
                "segment.fieldnorm" => fieldnorm = slice,
                _ => {} // Ignore unknown file types
            }
        }

        Self {
            meta,
            managed,
            term,
            idx,
            pos,
            store,
            fast,
            fieldnorm,
        }
    }

    /// Gets the corresponding memory slice for a given file path.
    /// Supports Tantivy-generated filenames with hash prefixes.
    /// This method is vastly more efficient than the previous HashMap-based
    /// approach.
    fn get_file_slice(&self, path: &Path) -> Result<Bytes, OpenReadError> {
        let file_name = path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| OpenReadError::FileDoesNotExist(path.to_path_buf()))?;

        // This match-like structure is vastly superior to the if/else if chain.
        // It's more readable, more efficient, and easier to maintain.
        let file_slice_opt = if file_name.ends_with(".term") {
            self.term.as_ref()
        } else if file_name.ends_with(".idx") {
            self.idx.as_ref()
        } else if file_name.ends_with(".pos") {
            self.pos.as_ref()
        } else if file_name.ends_with(".store") {
            self.store.as_ref()
        } else if file_name.ends_with(".fast") {
            self.fast.as_ref()
        } else if file_name.ends_with(".fieldnorm") {
            self.fieldnorm.as_ref()
        } else if file_name == "meta.json" {
            self.meta.as_ref()
        } else if file_name == ".managed.json" {
            self.managed.as_ref()
        } else {
            None
        };

        file_slice_opt
            .cloned()
            .ok_or_else(|| OpenReadError::FileDoesNotExist(path.to_path_buf()))
    }
}

/// MmapFileHandle - A FileHandle implementation based on a memory slice.
#[derive(Debug)]
struct MmapFileHandle {
    data: Bytes,
}

impl std::ops::Deref for MmapFileHandle {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        &self.data
    }
}

impl FileHandle for MmapFileHandle {
    fn read_bytes(&self, range: Range<usize>) -> Result<OwnedBytes, io::Error> {
        if range.end > self.data.len() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "Read beyond file end",
            ));
        }

        Ok(OwnedBytes::new(self.data.slice(range).to_vec()))
    }
}

/// Dummy lock implementation - no real lock needed as DedicatedFile is
/// immutable.
struct DummyLock;

impl Drop for DummyLock {
    fn drop(&mut self) {
        // Does nothing.
    }
}

impl Directory for MmapDirectory {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        let data = self.get_file_slice(path)?;
        Ok(Arc::new(MmapFileHandle { data }))
    }

    fn open_read(&self, path: &Path) -> Result<FileSlice, OpenReadError> {
        let handle = self.get_file_handle(path)?;
        Ok(FileSlice::new(handle))
    }

    fn delete(&self, path: &Path) -> Result<(), DeleteError> {
        // DedicatedFile is read-only, delete is not supported.
        Err(DeleteError::FileDoesNotExist(path.to_path_buf()))
    }

    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        let file_name = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("");

        // Check if the corresponding file slice exists
        let exists = if file_name.ends_with(".term") {
            self.term.is_some()
        } else if file_name.ends_with(".idx") {
            self.idx.is_some()
        } else if file_name.ends_with(".pos") {
            self.pos.is_some()
        } else if file_name.ends_with(".store") {
            self.store.is_some()
        } else if file_name.ends_with(".fast") {
            self.fast.is_some()
        } else if file_name.ends_with(".fieldnorm") {
            self.fieldnorm.is_some()
        } else if file_name == "meta.json" {
            self.meta.is_some()
        } else if file_name == ".managed.json" {
            self.managed.is_some()
        } else {
            false
        };

        Ok(exists)
    }

    fn open_write(&self, _path: &Path) -> Result<WritePtr, OpenWriteError> {
        // DedicatedFile is read-only, write is not supported.
        Err(OpenWriteError::FileAlreadyExists(_path.to_path_buf()))
    }

    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        let data = self.get_file_slice(path)?;
        Ok(data.to_vec())
    }

    fn atomic_write(&self, path: &Path, _data: &[u8]) -> io::Result<()> {
        // DedicatedFile is read-only, write is not supported.
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "Cannot write to read-only DedicatedFile: {}",
                path.display()
            ),
        ))
    }

    fn watch(&self, _watch_callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        // DedicatedFile is immutable, no need to watch.
        Ok(WatchHandle::empty())
    }

    fn sync_directory(&self) -> io::Result<()> {
        // DedicatedFile is read-only, no need to sync.
        Ok(())
    }

    fn acquire_lock(&self, _lock: &Lock) -> Result<DirectoryLock, LockError> {
        // Returns a dummy lock because DedicatedFile is immutable.
        Ok(DirectoryLock::from(Box::new(DummyLock)))
    }
}
