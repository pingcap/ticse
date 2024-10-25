// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{assert_matches::debug_assert_matches, fmt, hash::Hash, ops, sync::Arc};

use bytes::{Buf, BufMut, Bytes};
use dashmap::{mapref::entry::Entry, DashMap};
use tikv_util::codec::number::{U64_SIZE, U8_SIZE};
use tokio::sync::{Mutex, OwnedMutexGuard};

use crate::{
    dfs::FileType,
    ia::{queue::FifoItemPos, util::LocalStore},
    table::{Error, Result},
};

/// The identifier of a file segment.
#[repr(C)]
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FileSegmentIdent {
    pub file_id: u64,
    pub start_off: u64,
    pub end_off: u64,
}

impl FileSegmentIdent {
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
        format!("{}-{}-{}.seg", self.file_id, self.start_off, self.end_off)
    }

    pub(crate) fn parse_local_filename(filename: &str) -> Option<Self> {
        let parts: Option<Vec<u64>> = filename
            .strip_suffix(".seg")?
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

/// `LocalStorePos` indicates the position of local store where the segment is
/// saved.
///
/// Note that this position may NOT be consistent with the segment position in
/// queue. Normally the position in local store is updated later than position
/// in queue.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum LocalStorePos {
    /// `Unknown`: When the segment has been in queue, but not saved to local
    /// store yet. The segment data can be retrieved from
    /// `FileSegmentStatus.data`.
    Unknown,
    SmallStore,
    MainStore,
}

/// The status of a file segment to indicate whether it's cached (in local
/// disk/memory).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct FileSegmentStatus {
    cached: Option<LocalStorePos>,

    /// The data of the segment. When it's `Some`, it means that data has
    /// been downloaded from remote, but not yet written to local store.
    data: Option<Bytes>,
}

impl FileSegmentStatus {
    pub fn set_unknown(&mut self, data: Bytes) {
        self.cached = Some(LocalStorePos::Unknown);
        self.data = Some(data);
    }

    pub fn set_local_pos(&mut self, local_pos: LocalStorePos) {
        debug_assert_matches!(
            local_pos,
            LocalStorePos::SmallStore | LocalStorePos::MainStore,
            "invalid local store pos: {:?}",
            local_pos
        );
        self.cached = Some(local_pos);
        self.data = None;
    }

    pub fn set_not_cached(&mut self) {
        self.cached = None;
        self.data = None;
    }

    pub fn get_cached(&self) -> Option<LocalStorePos> {
        self.cached
    }

    pub fn get_cached_data(&self) -> Option<&Bytes> {
        let data = self.data.as_ref()?;
        debug_assert_matches!(self.cached, Some(LocalStorePos::Unknown));
        Some(data)
    }

    /// Return in which local store the segment is cached.
    pub fn get_cached_local_store(&self) -> Option<LocalStorePos> {
        match self.cached? {
            pos @ LocalStorePos::SmallStore | pos @ LocalStorePos::MainStore => Some(pos),
            LocalStorePos::Unknown => None,
        }
    }
}

pub(crate) type FileSegmentGuard = OwnedMutexGuard<FileSegmentStatus>;

/// The information of a file segment in the queue.
#[derive(Debug, Default, Clone)]
pub struct FileSegmentQueueInfo {
    pub(crate) freq: u8,
    pub(crate) access_time: u64,
    pub(crate) pos: FifoItemPos,
}

pub(crate) type FileSegmentQueueGuard = OwnedMutexGuard<FileSegmentQueueInfo>;

#[derive(Clone, Default, Debug)]
pub enum SegmentDataPos {
    #[default]
    NoCache,
    InMem(Bytes),
    InStore,
}

#[derive(Clone, Default)]
pub struct FileSegmentInfo {
    // Used to block concurrent operations on the same local file/memory.
    status: Arc<Mutex<FileSegmentStatus>>,

    // in_mem_data: Option<Bytes>,
    segment_data: SegmentDataPos,

    queue_info: Arc<Mutex<FileSegmentQueueInfo>>,
}

impl fmt::Debug for FileSegmentInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut de = f.debug_struct("FileSegmentInfo");
        de.field("segment_data", &self.segment_data);
        if let Ok(queue_info) = self.queue_info.try_lock() {
            de.field("queue_info", &queue_info);
        } else {
            de.field("queue_info", &"<locked>");
        }
        de.finish()
    }
}

impl FileSegmentInfo {
    pub(crate) async fn lock(&self) -> FileSegmentGuard {
        self.status.clone().lock_owned().await
    }

    pub(crate) async fn lock_queue_info(&self) -> FileSegmentQueueGuard {
        self.queue_info.clone().lock_owned().await
    }

    // pub(crate) fn in_mem_data(&self) -> Option<&Bytes> {
    //     self.in_mem_data.as_ref()
    // }

    pub fn segment_data(&self) -> &SegmentDataPos {
        &self.segment_data
    }
}

#[derive(Default)]
pub(crate) struct LocalSegmentMap {
    core: DashMap<FileSegmentIdent, FileSegmentInfo>,
}

impl ops::Deref for LocalSegmentMap {
    type Target = DashMap<FileSegmentIdent, FileSegmentInfo>;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl LocalSegmentMap {
    pub(crate) async fn get_locked(
        &self,
        ident: FileSegmentIdent,
    ) -> (FileSegmentInfo, FileSegmentGuard) {
        match self.core.entry(ident) {
            Entry::Occupied(entry) => {
                let segment = entry.get().clone();
                drop(entry);
                let guard = segment.lock().await;
                (segment, guard)
            }
            Entry::Vacant(entry) => {
                let segment = FileSegmentInfo::default();
                let guard = segment.status.clone().try_lock_owned().unwrap();
                entry.insert(segment.clone());
                (segment, guard)
            }
        }
    }

    pub(crate) fn get_segment_opt(&self, ident: FileSegmentIdent) -> Option<FileSegmentInfo> {
        self.core.get(&ident).map(|entry| entry.value().clone())
    }

    pub(crate) fn get_segment(&self, ident: FileSegmentIdent) -> FileSegmentInfo {
        self.core.entry(ident).or_default().value().clone()
    }

    pub(crate) fn replace_segment_data(
        &self,
        ident: FileSegmentIdent,
        data: SegmentDataPos,
    ) -> SegmentDataPos {
        std::mem::replace(&mut self.core.entry(ident).or_default().segment_data, data)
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
    V: Default,
{
    fn default() -> Self {
        Self {
            core: DashMap::default(),
        }
    }
}

impl<K, V> GuardMap<K, V>
where
    K: Eq + Hash,
    V: Default,
{
    pub(crate) async fn get_locked(&self, key: K) -> OwnedMutexGuard<V> {
        match self.core.entry(key) {
            Entry::Occupied(entry) => {
                let value = entry.get().clone();
                drop(entry);
                value.lock_owned().await
            }
            Entry::Vacant(entry) => {
                let value = Arc::new(Mutex::new(Default::default()));
                let guard = value.clone().try_lock_owned().unwrap();
                entry.insert(value);
                guard
            }
        }
    }
}

/// Version tag used to marshall footer info. Reserved for future use.
const FOOTER_INFO_VER: u8 = 0;
/// It's a hint for the footer length which should be enough for most cases.
const FOOTER_LEN_HINT: u64 = 64;

#[derive(PartialEq, Debug, Clone)]
pub struct FooterInfo {
    pub(crate) file_id: u64,
    pub(crate) ftype: FileType,
    pub(crate) file_total_size: u64,
}

impl FooterInfo {
    pub(crate) async fn read_from_local(
        store: Arc<dyn LocalStore>,
        file_id: u64,
        on_open: Option<impl FnOnce() + Send + 'static>,
    ) -> Result<(Self, Bytes)> {
        let on_open = on_open.map(|f| Box::new(f) as _);
        let mut data = Vec::with_capacity(FOOTER_LEN_HINT as usize);
        let res = store
            .read_all(file_id, &Self::local_filename(file_id), &mut data, on_open)
            .await?;
        if res.is_none() {
            return Err(Error::Other(format!("footer not found: {file_id}")));
        }
        let data = Bytes::from(data);

        // ver + ftype + total_size
        let footer = data.slice(U8_SIZE + U8_SIZE + U64_SIZE..);

        let mut header = data.as_ref();
        let ver = header.get_u8();
        if ver != FOOTER_INFO_VER {
            return Err(Error::Other(format!(
                "invalid footer version, expect {}, got {}, file_id {}, data {:?}",
                FOOTER_INFO_VER, ver, file_id, data
            )));
        }
        let Some(ftype) = FileType::from_u8(header.get_u8()) else {
            return Err(Error::Other(format!(
                "invalid file type, file_id {}, data {:?}",
                file_id, data
            )));
        };
        let file_total_size = header.get_u64_le();
        let footer_info = Self {
            file_id,
            ftype,
            file_total_size,
        };

        Ok((footer_info, footer))
    }

    pub(crate) async fn save_to_local(
        &self,
        store: Arc<dyn LocalStore>,
        footer: &[u8],
    ) -> Result<()> {
        // ver + ftype + total_size + footer
        let mut data = Vec::with_capacity(U8_SIZE + U8_SIZE + U64_SIZE + footer.len());
        data.put_u8(FOOTER_INFO_VER);
        data.put_u8(self.ftype as u8);
        data.put_u64_le(self.file_total_size);
        data.put(footer);

        store
            .save(
                self.file_id,
                &Self::local_filename(self.file_id),
                Bytes::from(data),
            )
            .await
    }

    pub(crate) async fn drop_from_local(&self, store: Arc<dyn LocalStore>) -> Result<Option<()>> {
        store
            .remove(self.file_id, &Self::local_filename(self.file_id))
            .await
    }

    pub fn local_filename(file_id: u64) -> String {
        format!("{}.footer", file_id)
    }

    pub(crate) fn parse_local_filename(filename: &str) -> Option<u64> {
        filename
            .strip_suffix(".footer")
            .and_then(|s| s.parse().ok())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ia::util::LocalMemoryStore;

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

    #[tokio::test]
    async fn test_footer_info() {
        assert_eq!(FooterInfo::local_filename(1), "1.footer");
        assert_eq!(FooterInfo::parse_local_filename("1.footer"), Some(1));

        let store = Arc::new(LocalMemoryStore::default());
        let footer_info = FooterInfo {
            file_id: 1,
            ftype: FileType::Sst,
            file_total_size: 100,
        };
        let footer = b"footer";
        footer_info
            .save_to_local(store.clone(), footer)
            .await
            .unwrap();

        let (footer_info1, footer1) = FooterInfo::read_from_local(store, 1, None::<fn()>)
            .await
            .unwrap();
        assert_eq!(footer_info, footer_info1);
        assert_eq!(footer, footer1.as_ref());
    }
}
