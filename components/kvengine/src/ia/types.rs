// Copyright 2024 PingCAP, Inc.

use std::{
    fmt,
    hash::Hash,
    ops,
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
};

use bytes::Bytes;
use dashmap::{DashMap, mapref::entry::Entry};
use tikv_util::time::Instant;
use tokio::sync::{Mutex, OwnedMutexGuard, OwnedSemaphorePermit};

#[cfg(feature = "debug-trace-ia-segments")]
use crate::ia::debug::*;
use crate::{metrics::ENGINE_IA_MANAGER_SEGMENTS_MEMORY_SIZE, table, table::file::InMemFile};

pub const TABLE_META_LOCAL_FILE_SUFFIX: &str = "meta";

pub const SEGMENT_LOCAL_FILE_SUFFIX: &str = "seg";
pub const SEGMENT_LOCAL_FILE_DOT_SUFFIX: &str = ".seg";

/// The identifier of a file segment.
#[repr(C)]
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FileSegmentIdent {
    pub file_id: u64,
    pub start_off: u64,
    pub end_off: u64,
}

impl FileSegmentIdent {
    pub fn new(file_id: u64, start_off: u64, end_off: u64) -> Self {
        Self {
            file_id,
            start_off,
            end_off,
        }
    }

    pub(crate) fn fingerprint(&self) -> u32 {
        let ptr = unsafe {
            std::slice::from_raw_parts(self as *const _ as *const u8, std::mem::size_of::<Self>())
        };
        farmhash::fingerprint32(ptr)
    }

    pub fn size(&self) -> u64 {
        self.end_off - self.start_off
    }

    pub fn local_filename(&self) -> String {
        format!(
            "{}-{}-{}.{}",
            self.file_id, self.start_off, self.end_off, SEGMENT_LOCAL_FILE_SUFFIX
        )
    }

    pub fn parse_local_filename(filename: &str) -> Option<Self> {
        let parts: Option<Vec<u64>> = filename
            .strip_suffix(SEGMENT_LOCAL_FILE_DOT_SUFFIX)?
            .split('-')
            .map(|x| x.parse::<u64>().ok())
            .collect();
        let parts = parts?;
        (parts.len() == 3).then(|| {
            let (file_id, start_off, end_off) = (parts[0], parts[1], parts[2]);
            Self {
                file_id,
                start_off,
                end_off,
            }
        })
    }
}

impl fmt::Display for FileSegmentIdent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}-{}", self.file_id, self.start_off, self.end_off)
    }
}

impl fmt::Debug for FileSegmentIdent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self)
    }
}

#[derive(Clone)]
pub enum FileSegmentPosition {
    InMem,
    InStore,
    NotExist,
}

#[derive(Clone)]
pub enum FileSegmentData {
    InMem(Arc<InMemSegmentData>),
    InStore,
}

impl fmt::Debug for FileSegmentData {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InMem(_) => write!(f, "InMem"),
            Self::InStore => write!(f, "InStore"),
        }
    }
}

impl FileSegmentData {
    pub(crate) fn in_memory(data: Bytes, memory_permit: OwnedSemaphorePermit) -> Self {
        Self::InMem(Arc::new(InMemSegmentData::new(data, memory_permit)))
    }

    pub fn memory_size(&self) -> i64 {
        match self {
            Self::InMem(data) => data.memory_size(),
            Self::InStore => 0,
        }
    }
}

/// In-memory segment bytes plus the semaphore permit that accounts for them.
pub struct InMemSegmentData {
    data: Bytes,
    _memory_permit: OwnedSemaphorePermit,
}

impl InMemSegmentData {
    fn new(data: Bytes, memory_permit: OwnedSemaphorePermit) -> Self {
        Self {
            data,
            _memory_permit: memory_permit,
        }
    }

    /// Returns the cached segment bytes.
    pub fn bytes(&self) -> &Bytes {
        &self.data
    }

    fn memory_size(&self) -> i64 {
        self.data.len() as i64
    }
}

pub(crate) struct LocalSegmentMap {
    core: DashMap<FileSegmentIdent, FileSegmentData>,
    memory_size: AtomicI64,
}

impl Default for LocalSegmentMap {
    fn default() -> Self {
        Self {
            core: Default::default(),
            memory_size: AtomicI64::new(0),
        }
    }
}

impl LocalSegmentMap {
    #[cfg(test)]
    #[inline]
    pub(crate) fn memory_size(&self) -> i64 {
        self.memory_size.load(Ordering::Relaxed)
    }

    #[inline]
    fn update_memory_size(&self, delta: i64) {
        if delta == 0 {
            return;
        }
        self.memory_size.fetch_add(delta, Ordering::Relaxed);
        ENGINE_IA_MANAGER_SEGMENTS_MEMORY_SIZE.add(delta);
    }

    #[inline]
    pub(crate) fn get_segment(&self, ident: FileSegmentIdent) -> Option<FileSegmentData> {
        self.core.get(&ident).map(|segment| segment.clone())
    }

    #[inline]
    pub(crate) fn set_segment_data(
        &self,
        ident: FileSegmentIdent,
        segment_data: FileSegmentData,
    ) -> Option<FileSegmentData> {
        #[cfg(feature = "debug-trace-ia-segments")]
        trace_insert_segment_data(ident, Some(&segment_data));

        let mut memory_delta = segment_data.memory_size();
        let prev = self.core.insert(ident, segment_data);
        let prev_memory_size = prev.as_ref().map_or(0, |x| x.memory_size());
        memory_delta -= prev_memory_size;
        self.update_memory_size(memory_delta);

        #[cfg(feature = "debug-trace-ia-segments")]
        trace_remove_segment_data(ident, prev.as_ref());

        prev
    }

    pub(crate) fn set_segment_data_from_mem_to_store_if_owner(
        &self,
        ident: FileSegmentIdent,
        expected_owner: Option<&Arc<InMemSegmentData>>,
    ) -> std::result::Result<(), Option<FileSegmentData>> {
        // Keep the InMem -> InStore transition atomic under DashMap's entry
        // guard, and do not expose the guard to callers that may perform IO.
        match self.core.entry(ident) {
            Entry::Occupied(mut entry) => {
                if !matches!(entry.get(), FileSegmentData::InMem(data) if expected_owner.is_none_or(|owner| Arc::ptr_eq(data, owner)))
                {
                    return Err(Some(entry.get().clone()));
                }

                #[cfg(feature = "debug-trace-ia-segments")]
                {
                    trace_remove_segment_data(ident, Some(entry.get()));
                    trace_insert_segment_data(ident, Some(&FileSegmentData::InStore));
                }

                let old_memory_size = entry.insert(FileSegmentData::InStore).memory_size();
                // Keep the metric update under the same entry guard so the
                // exported memory usage stays aligned with the map state.
                self.update_memory_size(-old_memory_size);
                Ok(())
            }
            Entry::Vacant(_) => Err(None),
        }
    }

    #[cfg(test)]
    pub(crate) fn set_segment_data_from_mem_to_store(
        &self,
        ident: FileSegmentIdent,
    ) -> std::result::Result<(), Option<FileSegmentData>> {
        self.set_segment_data_from_mem_to_store_if_owner(ident, None)
    }

    pub(crate) fn remove_if_owner(
        &self,
        ident: FileSegmentIdent,
        expected_owner: &Arc<InMemSegmentData>,
    ) -> bool {
        match self.core.entry(ident) {
            Entry::Occupied(entry) if matches!(entry.get(), FileSegmentData::InMem(data) if Arc::ptr_eq(data, expected_owner)) =>
            {
                let (_, removed) = entry.remove_entry();
                self.update_memory_size(-removed.memory_size());

                #[cfg(feature = "debug-trace-ia-segments")]
                trace_remove_segment_data(ident, Some(&removed));

                true
            }
            Entry::Occupied(_) | Entry::Vacant(_) => false,
        }
    }

    #[inline]
    pub(crate) fn remove(&self, ident: FileSegmentIdent) -> Option<FileSegmentData> {
        let prev = self
            .core
            .remove(&ident)
            .map(|(_, segment_data)| segment_data)?;
        let prev_memory_size = prev.memory_size();
        self.update_memory_size(-prev_memory_size);

        #[cfg(feature = "debug-trace-ia-segments")]
        trace_remove_segment_data(ident, Some(&prev));

        Some(prev)
    }

    pub(crate) fn contains(&self, ident: FileSegmentIdent) -> bool {
        self.core.contains_key(&ident)
    }

    #[cfg(any(test, feature = "testexport"))]
    pub(crate) fn get_all(&self) -> Vec<(FileSegmentIdent, FileSegmentData)> {
        self.core
            .iter()
            .map(|segment| (*segment.key(), segment.value().clone()))
            .collect()
    }
}

pub(crate) struct GuardMap<K: Eq + Hash, V> {
    core: DashMap<K, Arc<Mutex<V>>>,
}

impl<K, V> ops::Deref for GuardMap<K, V>
where
    K: Eq + Hash,
{
    type Target = DashMap<K, Arc<Mutex<V>>>;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl<K, V> Default for GuardMap<K, V>
where
    K: Eq + Hash,
{
    fn default() -> Self {
        Self {
            core: DashMap::default(),
        }
    }
}

impl<K, V> GuardMap<K, V>
where
    K: Eq + Hash + Clone + fmt::Debug,
    V: Default,
{
    pub(crate) async fn get_locked(&self, key: K) -> OwnedMutexGuard<V> {
        match self.core.entry(key) {
            Entry::Occupied(entry) => {
                let mutex = entry.get().clone();
                drop(entry);
                mutex.lock_owned().await
            }
            Entry::Vacant(entry) => {
                let mutex = Arc::new(Mutex::new(Default::default()));
                let guard = mutex.clone().try_lock_owned().unwrap();
                entry.insert(mutex);
                guard
            }
        }
    }
}

pub struct SegmentHandle(Arc<dyn table::file::File>);

impl fmt::Debug for SegmentHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SegmentHandle")
            .field("file_id", &self.0.id())
            .field("size", &self.0.size())
            .finish()
    }
}

impl SegmentHandle {
    pub fn from_bytes(file_id: u64, bytes: Bytes) -> Self {
        let f = InMemFile::new(file_id, bytes);
        Self(Arc::new(f))
    }

    pub fn into_inner(self) -> Arc<dyn table::file::File> {
        self.0
    }
}

impl From<table::file::LocalFile> for SegmentHandle {
    fn from(f: table::file::LocalFile) -> Self {
        Self(Arc::new(f))
    }
}

pub(crate) struct TableMetaInfo {
    /// The second part of instant when setting the modified time of table meta
    /// file.
    ///
    /// Used to limit the frequency of fs operations.
    pub(crate) last_set_mtime_instant_sec: i64,
}

impl Default for TableMetaInfo {
    fn default() -> Self {
        Self {
            last_set_mtime_instant_sec: Instant::now_coarse().second(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_file_segment_ident() {
        let ident = FileSegmentIdent {
            file_id: 1,
            start_off: 10,
            end_off: 20,
        };
        let fingerprint = ident.fingerprint();
        assert_eq!(ident.size(), 10);
        assert_eq!(fingerprint, 17319032);
        assert_eq!(ident.local_filename(), "1-10-20.seg");
        assert_eq!(
            FileSegmentIdent::parse_local_filename(&ident.local_filename()).as_ref(),
            Some(&ident)
        );

        assert_eq!(
            FileSegmentIdent {
                file_id: 1,
                start_off: 10,
                end_off: 20
            }
            .fingerprint(),
            fingerprint
        );
        assert_ne!(
            FileSegmentIdent {
                file_id: 1,
                start_off: 11,
                end_off: 20
            }
            .fingerprint(),
            fingerprint
        );
    }

    #[test]
    fn test_local_segment_map_releases_memory_permit() {
        let segments = LocalSegmentMap::default();
        let ident = FileSegmentIdent::new(1, 0, 10);
        let semaphore = Arc::new(tokio::sync::Semaphore::new(10));
        let permit = semaphore
            .clone()
            .try_acquire_many_owned(10)
            .expect("permit should be available");

        segments.set_segment_data(
            ident,
            FileSegmentData::in_memory(Bytes::from(vec![0; 10]), permit),
        );
        assert_eq!(segments.memory_size(), 10);
        semaphore.clone().try_acquire_owned().unwrap_err();

        assert!(matches!(
            segments.remove(ident),
            Some(FileSegmentData::InMem(_))
        ));
        assert_eq!(segments.memory_size(), 0);
        let _permit = semaphore.try_acquire_many_owned(10).unwrap();
    }

    #[test]
    fn test_local_segment_map_releases_memory_permit_on_store_transition() {
        let segments = LocalSegmentMap::default();
        let ident = FileSegmentIdent::new(1, 0, 10);
        let semaphore = Arc::new(tokio::sync::Semaphore::new(10));
        let permit = semaphore
            .clone()
            .try_acquire_many_owned(10)
            .expect("permit should be available");

        segments.set_segment_data(
            ident,
            FileSegmentData::in_memory(Bytes::from(vec![0; 10]), permit),
        );
        assert_eq!(segments.memory_size(), 10);
        semaphore.clone().try_acquire_owned().unwrap_err();

        segments.set_segment_data_from_mem_to_store(ident).unwrap();
        assert_eq!(segments.memory_size(), 0);
        let _permit = semaphore.try_acquire_many_owned(10).unwrap();
    }

    #[test]
    fn test_owner_guard_preserves_replaced_segment() {
        let segments = LocalSegmentMap::default();
        let ident = FileSegmentIdent::new(1, 0, 10);
        let semaphore = Arc::new(tokio::sync::Semaphore::new(20));
        let old_permit = semaphore.clone().try_acquire_many_owned(10).unwrap();
        let old = Arc::new(InMemSegmentData::new(Bytes::from(vec![1; 10]), old_permit));
        let old_owner = old.clone();
        segments.set_segment_data(ident, FileSegmentData::InMem(old));

        let new_permit = semaphore.clone().try_acquire_many_owned(10).unwrap();
        let new = Arc::new(InMemSegmentData::new(Bytes::from(vec![2; 10]), new_permit));
        segments.set_segment_data(ident, FileSegmentData::InMem(new.clone()));

        assert!(!segments.remove_if_owner(ident, &old_owner));
        assert!(
            segments
                .set_segment_data_from_mem_to_store_if_owner(ident, Some(&old_owner))
                .is_err()
        );
        assert!(matches!(
            segments.get_segment(ident),
            Some(FileSegmentData::InMem(data)) if Arc::ptr_eq(&data, &new)
        ));
        assert_eq!(segments.memory_size(), 10);
    }
}
