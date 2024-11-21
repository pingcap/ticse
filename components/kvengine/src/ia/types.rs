// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{fmt, hash::Hash, ops, sync::Arc};

use bytes::{Buf, BufMut, Bytes};
use dashmap::{mapref::entry::Entry, DashMap};
use tikv_util::codec::number::{U64_SIZE, U8_SIZE};
use tokio::sync::{Mutex, OwnedMutexGuard};

use crate::{
    dfs::FileType,
    ia::util::LocalStore,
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

#[derive(Clone)]
pub enum FileSegmentData {
    InMem(Bytes),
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

lazy_static::lazy_static! {
    pub static ref FILE_SEGMENT_DATA_IN_MEMORY: FileSegmentData = FileSegmentData::InMem(Bytes::new());
}

#[derive(Default)]
pub(crate) struct LocalSegmentMap {
    core: DashMap<FileSegmentIdent, FileSegmentData>,
}

impl ops::Deref for LocalSegmentMap {
    type Target = DashMap<FileSegmentIdent, FileSegmentData>;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl LocalSegmentMap {
    #[inline]
    pub(crate) fn get_segment(&self, ident: &FileSegmentIdent) -> Option<FileSegmentData> {
        self.core.get(ident).map(|x| x.value().clone())
    }

    #[inline]
    pub(crate) fn set_segment_data(
        &self,
        ident: FileSegmentIdent,
        segment_data: FileSegmentData,
    ) -> Option<FileSegmentData> {
        self.core.insert(ident, segment_data)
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

/// Version tag used to marshall IA file metas. Reserved for future use.
const IA_FILE_META_VER: u8 = 0;

/// IaFileMeta is the *meta* of *table meta*, which helps to read meta of
/// tables.
#[derive(PartialEq, Debug, Clone)]
pub struct IaFileMetaHeader {
    pub(crate) ftype: FileType,
    pub(crate) table_meta_off: u64,
    pub(crate) file_size: u64,
}

// ver + ftype + table_meta_off + file_size
const IA_FILE_META_HEADER_LENGTH: usize = U8_SIZE + U8_SIZE + U64_SIZE + U64_SIZE;

pub struct IaFileMeta {}

impl IaFileMeta {
    pub(crate) fn read_from_local(
        store: &dyn LocalStore,
        file_id: u64,
    ) -> Result<(IaFileMetaHeader, Bytes /* table_meta_bytes */)> {
        let mut data = vec![];
        let res = store.read_all(file_id, &Self::local_filename(file_id), &mut data)?;
        if res.is_none() {
            return Err(Error::IaMgr(format!("meta not found: {file_id}")));
        }
        let data = Bytes::from(data);

        let table_meta = data.slice(IA_FILE_META_HEADER_LENGTH..);

        let mut header = data.as_ref();
        let ver = header.get_u8();
        if ver != IA_FILE_META_VER {
            return Err(Error::IaMgr(format!(
                "invalid meta version, expect {}, got {}, file_id {}, data {:?}",
                IA_FILE_META_VER, ver, file_id, data
            )));
        }
        let ftype = header.get_u8();
        let Some(ftype) = FileType::from_u8(ftype) else {
            return Err(Error::IaMgr(format!(
                "invalid file type, file_id {}, data {:?}",
                file_id, data
            )));
        };
        let table_meta_off = header.get_u64_le();
        let file_size = header.get_u64_le();
        let header = IaFileMetaHeader {
            ftype,
            table_meta_off,
            file_size,
        };

        Ok((header, table_meta))
    }

    pub(crate) fn read_table_meta_from_local(
        store: &dyn LocalStore,
        file_id: u64,
        off: u64,
        length: usize,
    ) -> Result<Bytes> {
        let start_off = off + IA_FILE_META_HEADER_LENGTH as u64;
        let end_off = start_off + length as u64;
        store
            .read(file_id, &Self::local_filename(file_id), start_off, end_off)?
            .ok_or_else(|| Error::IaMgr(format!("meta not found: {file_id}")))
    }

    pub(crate) async fn save_to_local(
        store: &dyn LocalStore,
        file_id: u64,
        header: &IaFileMetaHeader,
        table_meta_bytes: &[u8],
    ) -> Result<()> {
        let mut data = Vec::with_capacity(IA_FILE_META_HEADER_LENGTH + table_meta_bytes.len());
        data.put_u8(IA_FILE_META_VER);
        data.put_u8(header.ftype as u8);
        data.put_u64_le(header.table_meta_off);
        data.put_u64_le(header.file_size);
        data.put(table_meta_bytes);

        store
            .save(file_id, &Self::local_filename(file_id), Bytes::from(data))
            .await
    }

    pub(crate) fn drop_from_local(file_id: u64, store: &dyn LocalStore) -> Result<Option<()>> {
        store.remove(file_id, &Self::local_filename(file_id))
    }

    pub fn local_filename(file_id: u64) -> String {
        format!("{}.meta", file_id)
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
    async fn test_ia_file_meta() {
        let file_id = 1u64;
        assert_eq!(
            IaFileMeta::local_filename(file_id),
            format!("{file_id}.meta")
        );

        let store = Arc::new(LocalMemoryStore::default());
        let header = IaFileMetaHeader {
            ftype: FileType::Sst,
            table_meta_off: 80,
            file_size: 100,
        };
        let table_meta = (0..20u8).collect::<Vec<u8>>();
        IaFileMeta::save_to_local(store.as_ref(), file_id, &header, &table_meta)
            .await
            .unwrap();

        let (header1, table_meta1) = IaFileMeta::read_from_local(store.as_ref(), 1).unwrap();
        assert_eq!(header, header1);
        assert_eq!(table_meta, table_meta1.as_ref());

        let table_meta2 = IaFileMeta::read_table_meta_from_local(store.as_ref(), 1, 0, 20).unwrap();
        assert_eq!(&table_meta, table_meta2.as_ref());

        let table_meta3 = IaFileMeta::read_table_meta_from_local(store.as_ref(), 1, 10, 5).unwrap();
        assert_eq!(&table_meta[10..15], table_meta3.as_ref());
    }
}
