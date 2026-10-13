// Copyright 2024 PingCAP, Inc.

use std::{
    fmt,
    hash::Hash,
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

    /// The Bytes backing already owns the reservation, including after
    /// promotion.
    pub(crate) fn accounted_memory(data: Bytes) -> Self {
        Self::InMem(Arc::new(InMemSegmentData {
            data,
            _memory_permit: None,
        }))
    }

    pub fn memory_size(&self) -> i64 {
        match self {
            Self::InMem(data) => data.memory_size(),
            Self::InStore => 0,
        }
    }
}

/// Tracks download reservations, including completed but unreceived results.
pub(crate) struct SegmentReadReservation {
    bytes: u64,
    _source: tikv_util::memory::MemoryLimiterGuard,
    backing: Option<tikv_util::memory::MemoryLimiterGuard>,
}

impl SegmentReadReservation {
    pub(crate) fn new(
        bytes: u64,
        source: tikv_util::memory::MemoryLimiterGuard,
        backing: tikv_util::memory::MemoryLimiterGuard,
    ) -> Self {
        crate::metrics::ENGINE_IA_MEMORY_STORE_READ_RESERVED_BYTES.add(bytes as i64);
        Self {
            bytes,
            _source: source,
            backing: Some(backing),
        }
    }

    pub(crate) fn take_backing(&mut self) -> tikv_util::memory::MemoryLimiterGuard {
        self.backing.take().unwrap()
    }
}

impl Drop for SegmentReadReservation {
    fn drop(&mut self) {
        crate::metrics::ENGINE_IA_MEMORY_STORE_READ_RESERVED_BYTES.sub(self.bytes as i64);
    }
}

/// Owns a segment payload reservation through every clone, slice and reader.
/// Queue removal releases only its reference, never a reader's reservation.
pub(crate) struct SegmentBytesOwner {
    data: Box<[u8]>,
    _permit: OwnedSemaphorePermit,
    _budget: tikv_util::memory::MemoryLimiterGuard,
    gauge: prometheus::IntGauge,
}

impl SegmentBytesOwner {
    pub(crate) fn wrap(
        data: Bytes,
        permit: OwnedSemaphorePermit,
        budget: tikv_util::memory::MemoryLimiterGuard,
        cache: bool,
    ) -> Bytes {
        let gauge = crate::metrics::ENGINE_IA_MEMORY_STORE_BACKING_BYTES
            .with_label_values(&[if cache { "cache" } else { "transient" }]);
        gauge.add(data.len() as i64);
        // Vec::from reuses uniquely owned Bytes storage where possible. Shrink
        // to an exact segment allocation so a slice cannot pin a larger object.
        let data = Vec::from(data).into_boxed_slice();
        Bytes::from_owner(Self {
            data,
            _permit: permit,
            _budget: budget,
            gauge,
        })
    }
}

impl AsRef<[u8]> for SegmentBytesOwner {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl Drop for SegmentBytesOwner {
    fn drop(&mut self) {
        self.gauge.sub(self.data.len() as i64);
    }
}

/// Small-queue bytes. Disk mode keeps its read permit here; bounded memory
/// mode keeps the reservation in the Bytes backing through promotion.
pub struct InMemSegmentData {
    data: Bytes,
    _memory_permit: Option<OwnedSemaphorePermit>,
}

impl InMemSegmentData {
    fn new(data: Bytes, memory_permit: OwnedSemaphorePermit) -> Self {
        Self {
            data,
            _memory_permit: Some(memory_permit),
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

    pub(crate) fn set_segment_data_from_mem_to_store(
        &self,
        ident: FileSegmentIdent,
    ) -> std::result::Result<(), Option<FileSegmentData>> {
        // Keep the InMem -> InStore transition atomic under DashMap's entry
        // guard, and do not expose the guard to callers that may perform IO.
        match self.core.entry(ident) {
            Entry::Occupied(mut entry) => {
                if !matches!(entry.get(), FileSegmentData::InMem(_)) {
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

/// Keeps one mutex per key while either a holder or a waiter still uses it.
pub(crate) struct GuardMap<K: Eq + Hash, V> {
    core: Arc<DashMap<K, LoadingEntry<V>>>,
}

struct LoadingEntry<V> {
    mutex: Arc<Mutex<V>>,
    users: usize,
}

/// The mutex guard must drop before the registration, so a new key generation
/// cannot start while the previous holder still owns the lock.
pub(crate) struct LoadingGuard<K: Eq + Hash, V> {
    _guard: OwnedMutexGuard<V>,
    _registration: LoadingRegistration<K, V>,
}

struct LoadingRegistration<K: Eq + Hash, V> {
    core: Arc<DashMap<K, LoadingEntry<V>>>,
    key: K,
}

impl<K: Eq + Hash, V> Drop for LoadingRegistration<K, V> {
    fn drop(&mut self) {
        // Both registration and removal hold the map entry lock. Waiters count
        // as users even before they acquire the mutex, including during cancel.
        if let Some(mut entry) = self.core.get_mut(&self.key) {
            entry.users -= 1;
            if entry.users != 0 {
                return;
            }
        }
        self.core.remove_if(&self.key, |_, entry| entry.users == 0);
    }
}

impl<K: Eq + Hash, V> Default for GuardMap<K, V> {
    fn default() -> Self {
        Self {
            core: Arc::new(DashMap::default()),
        }
    }
}

impl<K: Eq + Hash + Clone, V: Default> GuardMap<K, V> {
    pub(crate) async fn get_locked(&self, key: K) -> LoadingGuard<K, V> {
        let mutex = {
            let mut entry = self
                .core
                .entry(key.clone())
                .or_insert_with(|| LoadingEntry {
                    mutex: Arc::new(Mutex::new(V::default())),
                    users: 0,
                });
            entry.users += 1;
            entry.mutex.clone()
        };
        let registration = LoadingRegistration {
            core: self.core.clone(),
            key,
        };
        let guard = mutex.lock_owned().await;
        LoadingGuard {
            _guard: guard,
            _registration: registration,
        }
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.core.len()
    }

    #[cfg(test)]
    pub(crate) fn users(&self, key: &K) -> usize {
        self.core.get(key).map_or(0, |entry| entry.users)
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
    fn test_loading_lock_keeps_waiters_on_one_mutex_and_cleans_up() {
        futures::executor::block_on(async {
            let map = GuardMap::<u64, ()>::default();
            let holder = map.get_locked(1).await;
            let mut cancelled = Box::pin(map.get_locked(1));
            let mut waiter = Box::pin(map.get_locked(1));
            assert!(futures::poll!(cancelled.as_mut()).is_pending());
            assert!(futures::poll!(waiter.as_mut()).is_pending());
            assert_eq!(map.users(&1), 3);
            drop(cancelled);
            assert_eq!(map.users(&1), 2);
            drop(holder);
            assert_eq!(map.users(&1), 1);

            // A newcomer must still wait behind the registered waiter.
            let holder = waiter.await;
            let mut newcomer = Box::pin(map.get_locked(1));
            assert!(futures::poll!(newcomer.as_mut()).is_pending());
            assert_eq!(map.users(&1), 2);
            drop(holder);
            let holder = newcomer.await;
            assert_eq!(map.len(), 1);
            drop(holder);
            assert_eq!(map.len(), 0);

            // Cancelling the last waiter also permits complete cleanup.
            let holder = map.get_locked(1).await;
            let mut waiter = Box::pin(map.get_locked(1));
            assert!(futures::poll!(waiter.as_mut()).is_pending());
            drop(waiter);
            drop(holder);
            assert_eq!(map.len(), 0);
        });
    }

    #[test]
    fn test_memory_store_releases_quota_after_last_reader() {
        use crate::ia::util::{LocalMemoryStore, LocalStore};

        let quota = Arc::new(tokio::sync::Semaphore::new(8));
        let source = Bytes::from(vec![7; 1024]);
        let data = SegmentBytesOwner::wrap(
            source.slice(100..104),
            quota.clone().try_acquire_many_owned(4).unwrap(),
            tikv_util::memory::MemoryLimiter::new(4, None)
                .acquire(4)
                .unwrap(),
            true,
        );
        let store = Arc::new(LocalMemoryStore::default());
        store.save(1, "segment", data.clone()).unwrap();
        let reader = store.handle(1, "segment").unwrap().unwrap();
        let slice = store.read(1, "segment", 1, 3).unwrap().unwrap();
        assert_eq!(&slice[..], &[7, 7]);
        drop(data);

        // Replacing the map entry cannot release an earlier reader's backing.
        let replacement = SegmentBytesOwner::wrap(
            Bytes::from_static(b"next"),
            quota.clone().try_acquire_many_owned(4).unwrap(),
            tikv_util::memory::MemoryLimiter::new(4, None)
                .acquire(4)
                .unwrap(),
            true,
        );
        store.save(1, "segment", replacement).unwrap();
        assert_eq!(quota.available_permits(), 0);
        let worker_store = store.clone();
        std::thread::spawn(move || {
            let mut buf = [0; 4];
            worker_store
                .read_at(1, "segment", &mut buf, 0)
                .unwrap()
                .unwrap();
            assert_eq!(&buf, b"next");
            worker_store.remove(1, "segment").unwrap().unwrap();
        })
        .join()
        .unwrap();
        assert_eq!(quota.available_permits(), 4);
        assert!(store.read(1, "segment", 0, 4).unwrap().is_none());
        drop(reader);
        assert_eq!(quota.available_permits(), 4);
        drop(slice);
        assert_eq!(quota.available_permits(), 8);
    }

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
}
