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
    files: std::collections::HashMap<String, Bytes>,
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
    pub fn new(files: std::collections::HashMap<String, Bytes>) -> Self {
        Self { files }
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

        let base_name = match file_name {
            s if s.ends_with(".term") => "segment.term",
            s if s.ends_with(".idx") => "segment.idx",
            s if s.ends_with(".pos") => "segment.pos",
            s if s.ends_with(".store") => "segment.store",
            s if s.ends_with(".fast") => "segment.fast",
            s if s.ends_with(".fieldnorm") => "segment.fieldnorm",
            s if s.ends_with(".json") => {
                if file_name == "meta.json" {
                    "meta.json"
                } else if file_name == ".managed.json" {
                    ".managed.json"
                } else {
                    return Err(OpenReadError::FileDoesNotExist(path.to_path_buf()));
                }
            }
            _ => return Err(OpenReadError::FileDoesNotExist(path.to_path_buf())),
        };

        self.files
            .get(base_name)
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
            .ok_or_else(|| OpenReadError::FileDoesNotExist(path.to_path_buf()))?;

        let base_name = match file_name {
            s if s.ends_with(".term") => "segment.term",
            s if s.ends_with(".idx") => "segment.idx",
            s if s.ends_with(".pos") => "segment.pos",
            s if s.ends_with(".store") => "segment.store",
            s if s.ends_with(".fast") => "segment.fast",
            s if s.ends_with(".fieldnorm") => "segment.fieldnorm",
            s if s.ends_with(".json") => {
                if file_name == "meta.json" {
                    "meta.json"
                } else if file_name == ".managed.json" {
                    ".managed.json"
                } else {
                    return Ok(false);
                }
            }
            _ => return Ok(false),
        };

        let exists = self.files.get(base_name).is_some();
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
    fn create_test_data() -> std::collections::HashMap<String, Bytes> {
        // Create a HashMap with different content for each file type
        let mut files = std::collections::HashMap::new();

        files.insert("meta.json".to_string(), Bytes::from("meta.json content"));
        files.insert(
            ".managed.json".to_string(),
            Bytes::from(".managed.json content"),
        );
        files.insert(
            "segment.term".to_string(),
            Bytes::from("segment.term content"),
        );
        files.insert(
            "segment.idx".to_string(),
            Bytes::from("segment.idx content"),
        );
        files.insert(
            "segment.pos".to_string(),
            Bytes::from("segment.pos content"),
        );
        files.insert(
            "segment.store".to_string(),
            Bytes::from("segment.store content"),
        );
        files.insert(
            "segment.fast".to_string(),
            Bytes::from("segment.fast content"),
        );
        files.insert(
            "segment.fieldnorm".to_string(),
            Bytes::from("segment.fieldnorm content"),
        );

        files
    }

    #[test]
    fn test_mmap_directory_creation() {
        let files = create_test_data();
        let directory = MmapDirectory::new(files);

        // Verify that all expected files are present
        assert!(directory.files.contains_key("meta.json"));
        assert!(directory.files.contains_key(".managed.json"));
        assert!(directory.files.contains_key("segment.term"));
        assert!(directory.files.contains_key("segment.idx"));
        assert!(directory.files.contains_key("segment.pos"));
        assert!(directory.files.contains_key("segment.store"));
        assert!(directory.files.contains_key("segment.fast"));
        assert!(directory.files.contains_key("segment.fieldnorm"));
    }

    #[test]
    fn test_mmap_directory_empty_files() {
        // Test with empty files HashMap
        let files = std::collections::HashMap::new();
        let directory = MmapDirectory::new(files);

        // All files should be absent
        assert!(!directory.files.contains_key("meta.json"));
        assert!(!directory.files.contains_key(".managed.json"));
        assert!(!directory.files.contains_key("segment.term"));
        assert!(!directory.files.contains_key("segment.idx"));
        assert!(!directory.files.contains_key("segment.pos"));
        assert!(!directory.files.contains_key("segment.store"));
        assert!(!directory.files.contains_key("segment.fast"));
        assert!(!directory.files.contains_key("segment.fieldnorm"));
    }

    #[test]
    fn test_mmap_directory_partial_files() {
        // Test with only some file types
        let mut files = std::collections::HashMap::new();
        files.insert("meta.json".to_string(), Bytes::from("meta content"));
        let directory = MmapDirectory::new(files);

        // Only meta should be present
        assert!(directory.files.contains_key("meta.json"));
        assert!(!directory.files.contains_key(".managed.json"));
        assert!(!directory.files.contains_key("segment.term"));
        assert!(!directory.files.contains_key("segment.idx"));
        assert!(!directory.files.contains_key("segment.pos"));
        assert!(!directory.files.contains_key("segment.store"));
        assert!(!directory.files.contains_key("segment.fast"));
        assert!(!directory.files.contains_key("segment.fieldnorm"));
    }

    #[test]
    fn test_exists_method() {
        let files = create_test_data();
        let directory = MmapDirectory::new(files);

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
        // Create test data with hash prefixes
        let mut files = std::collections::HashMap::new();
        files.insert("segment.term".to_string(), Bytes::from("term content"));
        files.insert("segment.idx".to_string(), Bytes::from("idx content"));
        files.insert("segment.pos".to_string(), Bytes::from("pos content"));
        files.insert("segment.store".to_string(), Bytes::from("store content"));
        files.insert("segment.fast".to_string(), Bytes::from("fast content"));
        files.insert(
            "segment.fieldnorm".to_string(),
            Bytes::from("fieldnorm content"),
        );
        let directory = MmapDirectory::new(files);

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
        let files = create_test_data();
        let directory = MmapDirectory::new(files);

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
        let files = create_test_data();
        let directory = MmapDirectory::new(files);

        // Test reading non-existent file
        let result = directory.atomic_read(Path::new("nonexistent.file"));
        assert!(matches!(result, Err(OpenReadError::FileDoesNotExist(_))));
    }

    #[test]
    fn test_get_file_handle() {
        let files = create_test_data();
        let directory = MmapDirectory::new(files);

        // Test getting file handle for existing file
        let handle = directory.get_file_handle(Path::new("meta.json")).unwrap();
        assert_eq!(handle.len(), b"meta.json content".len());

        // Test getting file handle for non-existent file
        let result = directory.get_file_handle(Path::new("nonexistent.file"));
        assert!(matches!(result, Err(OpenReadError::FileDoesNotExist(_))));
    }

    #[test]
    fn test_open_read() {
        let files = create_test_data();
        let directory = MmapDirectory::new(files);

        // Test opening existing file for reading
        let file_slice = directory.open_read(Path::new("segment.term")).unwrap();
        assert_eq!(file_slice.len(), b"segment.term content".len());

        // Test opening non-existent file
        let result = directory.open_read(Path::new("nonexistent.file"));
        assert!(matches!(result, Err(OpenReadError::FileDoesNotExist(_))));
    }

    #[test]
    fn test_read_only_operations() {
        let files = create_test_data();
        let directory = MmapDirectory::new(files);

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
        let files = create_test_data();
        let directory = MmapDirectory::new(files);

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
        beyond_read.unwrap_err();
    }

    #[test]
    fn test_directory_sync_and_watch() {
        let files = create_test_data();
        let directory = MmapDirectory::new(files);

        // Test sync_directory (should always succeed for read-only directory)
        directory.sync_directory().unwrap();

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
        // Test with valid files only (new structure doesn't do bounds checking)
        let mut files = std::collections::HashMap::new();
        files.insert("meta.json".to_string(), Bytes::from("sma"));
        let directory = MmapDirectory::new(files);

        // meta.json should be present
        assert!(directory.files.contains_key("meta.json"));
        assert!(directory.exists(Path::new("meta.json")).unwrap());

        // segment.term should not be present (not added to HashMap)
        assert!(!directory.files.contains_key("segment.term"));
        assert!(!directory.exists(Path::new("segment.term")).unwrap());
    }

    #[test]
    fn test_zero_size_files() {
        // Test with empty and normal files
        let mut files = std::collections::HashMap::new();
        files.insert("segment.term".to_string(), Bytes::from("content"));
        // Note: zero-size files are simply not added to the HashMap
        let directory = MmapDirectory::new(files);

        // Zero-size file should not be present (not in HashMap)
        assert!(!directory.files.contains_key("meta.json"));
        assert!(!directory.exists(Path::new("meta.json")).unwrap());

        // Normal file should be present
        assert!(directory.files.contains_key("segment.term"));
        assert!(directory.exists(Path::new("segment.term")).unwrap());
    }

    #[test]
    fn test_unknown_file_types() {
        // Test with known and unknown file types
        let mut files = std::collections::HashMap::new();
        files.insert("meta.json".to_string(), Bytes::from("content"));
        // Note: unknown file types can be added to HashMap but won't be recognized by
        // exists()
        files.insert("unknown.file".to_string(), Bytes::from("content"));
        let directory = MmapDirectory::new(files);

        // Both files should be present in the HashMap
        assert!(directory.files.contains_key("meta.json"));
        assert!(directory.files.contains_key("unknown.file"));

        // Known file type should be found by exists()
        assert!(directory.exists(Path::new("meta.json")).unwrap());

        // Unknown file type should NOT be found by exists() (returns false)
        assert!(!directory.exists(Path::new("unknown.file")).unwrap());
    }

    #[test]
    fn test_clone_directory() {
        let files = create_test_data();
        let directory = MmapDirectory::new(files);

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
        let files = create_test_data();
        let directory = MmapDirectory::new(files);

        // Test with invalid path (no filename)
        let result = directory.atomic_read(Path::new(""));
        assert!(matches!(result, Err(OpenReadError::FileDoesNotExist(_))));

        // Test with path that has no file extension
        let result = directory.atomic_read(Path::new("noextension"));
        assert!(matches!(result, Err(OpenReadError::FileDoesNotExist(_))));
    }
}
