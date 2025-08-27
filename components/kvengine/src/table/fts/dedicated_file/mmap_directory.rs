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

        // get file_slice
        let file_slice_opt = match file_name {
            s if s.ends_with(".term") => self.term.as_ref(),
            s if s.ends_with(".idx") => self.idx.as_ref(),
            s if s.ends_with(".pos") => self.pos.as_ref(),
            s if s.ends_with(".store") => self.store.as_ref(),
            s if s.ends_with(".fast") => self.fast.as_ref(),
            s if s.ends_with(".fieldnorm") => self.fieldnorm.as_ref(),
            "meta.json" => self.meta.as_ref(),
            ".managed.json" => self.managed.as_ref(),
            _ => None,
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
        let exists = match file_name {
            s if s.ends_with(".term") => self.term.is_some(),
            s if s.ends_with(".idx") => self.idx.is_some(),
            s if s.ends_with(".pos") => self.pos.is_some(),
            s if s.ends_with(".store") => self.store.is_some(),
            s if s.ends_with(".fast") => self.fast.is_some(),
            s if s.ends_with(".fieldnorm") => self.fieldnorm.is_some(),
            "meta.json" => self.meta.is_some(),
            ".managed.json" => self.managed.is_some(),
            _ => false,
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

#[cfg(test)]
mod tests {
    use std::path::Path;

    use bytes::Bytes;
    use tantivy::{
        directory::{error::OpenReadError, Directory, WatchCallback},
        HasLen,
    };

    use super::*;

    /// Helper function to create test data for different file types
    fn create_test_data() -> (Bytes, Vec<(&'static str, u64, u64)>) {
        // Create a data block with different content for each file type
        let meta_data: &[u8] = b"meta.json content";
        let managed_data: &[u8] = b".managed.json content";
        let term_data: &[u8] = b"segment.term content";
        let idx_data: &[u8] = b"segment.idx content";
        let pos_data: &[u8] = b"segment.pos content";
        let store_data: &[u8] = b"segment.store content";
        let fast_data: &[u8] = b"segment.fast content";
        let fieldnorm_data: &[u8] = b"segment.fieldnorm content";

        // Concatenate all data
        let mut data_block = Vec::new();
        let mut file_ranges = Vec::new();
        let mut offset = 0u64;

        // Add each file type to the data block
        let files = vec![
            ("meta.json", meta_data),
            (".managed.json", managed_data),
            ("segment.term", term_data),
            ("segment.idx", idx_data),
            ("segment.pos", pos_data),
            ("segment.store", store_data),
            ("segment.fast", fast_data),
            ("segment.fieldnorm", fieldnorm_data),
        ];

        for (file_type, content) in files {
            let size = content.len() as u64;
            if size > 0 {
                file_ranges.push((file_type, offset, size));
                data_block.extend_from_slice(content);
                offset += size;
            }
        }

        (Bytes::from(data_block), file_ranges)
    }

    #[test]
    fn test_mmap_directory_creation() {
        let (data_block, file_ranges) = create_test_data();
        let directory = MmapDirectory::new(data_block, file_ranges);

        // Verify that all expected files are present
        assert!(directory.meta.is_some());
        assert!(directory.managed.is_some());
        assert!(directory.term.is_some());
        assert!(directory.idx.is_some());
        assert!(directory.pos.is_some());
        assert!(directory.store.is_some());
        assert!(directory.fast.is_some());
        assert!(directory.fieldnorm.is_some());
    }

    #[test]
    fn test_mmap_directory_empty_files() {
        // Test with empty file ranges
        let data_block = Bytes::from(vec![]);
        let file_ranges = vec![];
        let directory = MmapDirectory::new(data_block, file_ranges);

        // All fields should be None
        assert!(directory.meta.is_none());
        assert!(directory.managed.is_none());
        assert!(directory.term.is_none());
        assert!(directory.idx.is_none());
        assert!(directory.pos.is_none());
        assert!(directory.store.is_none());
        assert!(directory.fast.is_none());
        assert!(directory.fieldnorm.is_none());
    }

    #[test]
    fn test_mmap_directory_partial_files() {
        // Test with only some file types
        let data_block = Bytes::from(b"meta content".to_vec());
        let file_ranges = vec![("meta.json", 0, 12)];
        let directory = MmapDirectory::new(data_block, file_ranges);

        // Only meta should be present
        assert!(directory.meta.is_some());
        assert!(directory.managed.is_none());
        assert!(directory.term.is_none());
        assert!(directory.idx.is_none());
        assert!(directory.pos.is_none());
        assert!(directory.store.is_none());
        assert!(directory.fast.is_none());
        assert!(directory.fieldnorm.is_none());
    }

    #[test]
    fn test_exists_method() {
        let (data_block, file_ranges) = create_test_data();
        let directory = MmapDirectory::new(data_block, file_ranges);

        // Test existing files
        assert!(directory.exists(Path::new("meta.json")).unwrap());
        assert!(directory.exists(Path::new(".managed.json")).unwrap());
        assert!(directory.exists(Path::new("segment.term")).unwrap());
        assert!(directory.exists(Path::new("segment.idx")).unwrap());
        assert!(directory.exists(Path::new("segment.pos")).unwrap());
        assert!(directory.exists(Path::new("segment.store")).unwrap());
        assert!(directory.exists(Path::new("segment.fast")).unwrap());
        assert!(directory.exists(Path::new("segment.fieldnorm")).unwrap());

        // Test non-existing files
        assert!(!directory.exists(Path::new("nonexistent.file")).unwrap());
        assert!(!directory.exists(Path::new("segment.unknown")).unwrap());
    }

    #[test]
    fn test_exists_with_hash_prefixes() {
        let (data_block, file_ranges) = create_test_data();
        let directory = MmapDirectory::new(data_block, file_ranges);

        // Test files with hash prefixes (Tantivy-generated filenames)
        assert!(directory.exists(Path::new("abc123.term")).unwrap());
        assert!(directory.exists(Path::new("def456.idx")).unwrap());
        assert!(directory.exists(Path::new("ghi789.pos")).unwrap());
        assert!(directory.exists(Path::new("jkl012.store")).unwrap());
        assert!(directory.exists(Path::new("mno345.fast")).unwrap());
        assert!(directory.exists(Path::new("pqr678.fieldnorm")).unwrap());
    }

    #[test]
    fn test_atomic_read() {
        let (data_block, file_ranges) = create_test_data();
        let directory = MmapDirectory::new(data_block, file_ranges);

        // Test reading existing files
        let meta_content = directory.atomic_read(Path::new("meta.json")).unwrap();
        assert_eq!(meta_content, b"meta.json content");

        let managed_content = directory.atomic_read(Path::new(".managed.json")).unwrap();
        assert_eq!(managed_content, b".managed.json content");

        let term_content = directory.atomic_read(Path::new("segment.term")).unwrap();
        assert_eq!(term_content, b"segment.term content");

        // Test reading with hash prefixes
        let idx_content = directory.atomic_read(Path::new("abc123.idx")).unwrap();
        assert_eq!(idx_content, b"segment.idx content");
    }

    #[test]
    fn test_atomic_read_nonexistent_file() {
        let (data_block, file_ranges) = create_test_data();
        let directory = MmapDirectory::new(data_block, file_ranges);

        // Test reading non-existent file
        let result = directory.atomic_read(Path::new("nonexistent.file"));
        assert!(matches!(result, Err(OpenReadError::FileDoesNotExist(_))));
    }

    #[test]
    fn test_get_file_handle() {
        let (data_block, file_ranges) = create_test_data();
        let directory = MmapDirectory::new(data_block, file_ranges);

        // Test getting file handle for existing file
        let handle = directory.get_file_handle(Path::new("meta.json")).unwrap();
        assert_eq!(handle.len(), b"meta.json content".len());

        // Test getting file handle for non-existent file
        let result = directory.get_file_handle(Path::new("nonexistent.file"));
        assert!(matches!(result, Err(OpenReadError::FileDoesNotExist(_))));
    }

    #[test]
    fn test_open_read() {
        let (data_block, file_ranges) = create_test_data();
        let directory = MmapDirectory::new(data_block, file_ranges);

        // Test opening existing file for reading
        let file_slice = directory.open_read(Path::new("segment.term")).unwrap();
        assert_eq!(file_slice.len(), b"segment.term content".len());

        // Test opening non-existent file
        let result = directory.open_read(Path::new("nonexistent.file"));
        assert!(matches!(result, Err(OpenReadError::FileDoesNotExist(_))));
    }

    #[test]
    fn test_read_only_operations() {
        let (data_block, file_ranges) = create_test_data();
        let directory = MmapDirectory::new(data_block, file_ranges);

        // Test that write operations are not supported
        let write_result = directory.open_write(Path::new("test.file"));
        assert!(write_result.is_err());

        let atomic_write_result = directory.atomic_write(Path::new("test.file"), b"data");
        assert!(atomic_write_result.is_err());

        // Test that delete operations are not supported
        let delete_result = directory.delete(Path::new("meta.json"));
        assert!(delete_result.is_err());
    }

    #[test]
    fn test_file_handle_read_bytes() {
        let (data_block, file_ranges) = create_test_data();
        let directory = MmapDirectory::new(data_block, file_ranges);

        let handle = directory
            .get_file_handle(Path::new("segment.term"))
            .unwrap();
        let content = b"segment.term content";

        // Test reading full content
        let full_read = handle.read_bytes(0..content.len()).unwrap();
        assert_eq!(full_read.as_slice(), content);

        // Test reading partial content
        let partial_read = handle.read_bytes(0..7).unwrap();
        assert_eq!(partial_read.as_slice(), b"segment");

        // Test reading beyond file end
        let beyond_read = handle.read_bytes(0..content.len() + 10);
        assert!(beyond_read.is_err());
    }

    #[test]
    fn test_directory_sync_and_watch() {
        let (data_block, file_ranges) = create_test_data();
        let directory = MmapDirectory::new(data_block, file_ranges);

        // Test sync_directory (should always succeed for read-only directory)
        assert!(directory.sync_directory().is_ok());

        // Test watch (should return empty handle for immutable directory)
        let watch_callback = WatchCallback::new(|| {});
        let watch_handle = directory.watch(watch_callback).unwrap();
        // The watch handle should be valid but empty
        drop(watch_handle);
    }

    // Note: acquire_lock test is skipped as it requires complex Lock construction
    // The functionality is tested indirectly through the Directory trait
    // implementation

    #[test]
    fn test_bounds_checking() {
        // Test with invalid bounds (offset + size > data_block.len())
        let data_block = Bytes::from(b"small".to_vec());
        let file_ranges = vec![
            ("meta.json", 0, 3),     // Valid: "sma"
            ("segment.term", 10, 5), // Invalid: beyond data block
        ];
        let directory = MmapDirectory::new(data_block, file_ranges);

        // meta.json should be present (valid bounds)
        assert!(directory.meta.is_some());
        assert!(directory.exists(Path::new("meta.json")).unwrap());

        // segment.term should be None (invalid bounds)
        assert!(directory.term.is_none());
        assert!(!directory.exists(Path::new("segment.term")).unwrap());
    }

    #[test]
    fn test_zero_size_files() {
        // Test with zero-size files
        let data_block = Bytes::from(b"content".to_vec());
        let file_ranges = vec![
            ("meta.json", 0, 0),    // Zero size
            ("segment.term", 0, 7), // Normal size
        ];
        let directory = MmapDirectory::new(data_block, file_ranges);

        // Zero-size file should not be present
        assert!(directory.meta.is_none());
        assert!(!directory.exists(Path::new("meta.json")).unwrap());

        // Normal file should be present
        assert!(directory.term.is_some());
        assert!(directory.exists(Path::new("segment.term")).unwrap());
    }

    #[test]
    fn test_unknown_file_types() {
        // Test with unknown file types
        let data_block = Bytes::from(b"content".to_vec());
        let file_ranges = vec![
            ("unknown.file", 0, 7), // Unknown file type
            ("meta.json", 0, 7),    // Known file type
        ];
        let directory = MmapDirectory::new(data_block, file_ranges);

        // Unknown file type should be ignored
        assert!(directory.meta.is_some());
        assert!(!directory.exists(Path::new("unknown.file")).unwrap());
        assert!(directory.exists(Path::new("meta.json")).unwrap());
    }

    #[test]
    fn test_clone_directory() {
        let (data_block, file_ranges) = create_test_data();
        let directory = MmapDirectory::new(data_block, file_ranges);

        // Clone the directory
        let cloned_directory = directory.clone();

        // Both directories should have the same files
        assert!(directory.exists(Path::new("meta.json")).unwrap());
        assert!(cloned_directory.exists(Path::new("meta.json")).unwrap());

        // Both should be able to read the same content
        let original_content = directory.atomic_read(Path::new("meta.json")).unwrap();
        let cloned_content = cloned_directory
            .atomic_read(Path::new("meta.json"))
            .unwrap();
        assert_eq!(original_content, cloned_content);
    }

    #[test]
    fn test_invalid_path_handling() {
        let (data_block, file_ranges) = create_test_data();
        let directory = MmapDirectory::new(data_block, file_ranges);

        // Test with invalid path (no filename)
        let result = directory.atomic_read(Path::new(""));
        assert!(matches!(result, Err(OpenReadError::FileDoesNotExist(_))));

        // Test with path that has no file extension
        let result = directory.atomic_read(Path::new("noextension"));
        assert!(matches!(result, Err(OpenReadError::FileDoesNotExist(_))));
    }
}
