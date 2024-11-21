// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{cmp, fmt, hash::Hash, ops, sync::Arc};

use bytes::{Buf, BufMut, Bytes};
use dashmap::{mapref::entry::Entry, DashMap};
use tikv_util::codec::number::{U64_SIZE, U8_SIZE};
use tokio::sync::{Mutex, OwnedMutexGuard};

use crate::{
    dfs::FileType,
    ia::util::LocalStore,
    table::{columnar::ColumnarFileFooter, sstable::SsTable, Error, Result},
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

// ver + ftype + table_meta_off + file_size
const IA_FILE_META_FOOTER_SIZE: usize = U8_SIZE + U8_SIZE + U64_SIZE + U64_SIZE;

/// IaFileMeta is the *meta* of *table meta*, which helps to read meta of
/// tables.
#[derive(PartialEq, Debug, Clone)]
pub struct IaFileMetaFooter {
    pub(crate) ftype: FileType,
    pub(crate) table_meta_off: u64,
    pub(crate) file_size: u64,
}

impl IaFileMetaFooter {
    fn marshall(&self, buf: &mut Vec<u8>) {
        buf.put_u8(IA_FILE_META_VER);
        buf.put_u8(self.ftype as u8);
        buf.put_u64_le(self.table_meta_off);
        buf.put_u64_le(self.file_size);
    }

    fn unmarshall(mut buf: &[u8]) -> Result<Self> {
        if buf.len() < IA_FILE_META_FOOTER_SIZE {
            return Err(Error::IaMgr(format!(
                "invalid meta file size {}",
                buf.len()
            )));
        }

        let ver = buf.get_u8();
        if ver != IA_FILE_META_VER {
            return Err(Error::IaMgr(format!(
                "invalid meta version, expect {}, got {}",
                IA_FILE_META_VER, ver
            )));
        }

        let ftype = buf.get_u8();
        let Some(ftype) = FileType::from_u8(ftype) else {
            return Err(Error::IaMgr(format!("invalid file type {:?}", ftype)));
        };

        let table_meta_off = buf.get_u64_le();
        let file_size = buf.get_u64_le();

        Ok(Self {
            ftype,
            table_meta_off,
            file_size,
        })
    }
}

pub struct IaFileMeta {}

impl IaFileMeta {
    pub(crate) fn read_footer_from_local(
        store: &dyn LocalStore,
        file_id: u64,
    ) -> Result<(IaFileMetaFooter, Bytes /* table_footer */)> {
        let file_key = Self::local_filename(file_id);

        let Some(meta_size) = store.size(file_id, &file_key)? else {
            return Err(Error::IaMgr(format!("meta not found: {file_id}")));
        };

        let max_table_footer_size =
            cmp::max(SsTable::footer_size(), ColumnarFileFooter::compute_size()) as u64;
        let read_size = cmp::min(
            meta_size,
            max_table_footer_size + IA_FILE_META_FOOTER_SIZE as u64,
        );
        let Some(footer) = store.read(file_id, &file_key, meta_size - read_size, meta_size)? else {
            return Err(Error::IaMgr(format!("meta not found: {file_id}")));
        };
        let footer_size = footer.len();

        let ia_footer_off = footer_size - IA_FILE_META_FOOTER_SIZE;
        let ia_footer = IaFileMetaFooter::unmarshall(&footer[ia_footer_off..]).map_err(|err| {
            error!("read footer: unmarshall failed"; "file_id" => file_id, "footer" => log_wrappers::hex_encode(&footer), "err" => ?err);
            Error::IaMgr(format!("read footer: unmarshall failed: {err:?}"))
        })?;

        let table_footer_size = ia_footer.ftype.footer_size();
        if ia_footer_off < table_footer_size {
            error!("read footer: invalid file size"; "file_id" => file_id, "footer" => log_wrappers::hex_encode(&footer), "ia_footer" => ?ia_footer);
            return Err(Error::IaMgr("read footer: invalid file size".to_string()));
        }

        let table_footer = footer.slice(ia_footer_off - table_footer_size..ia_footer_off);
        Ok((ia_footer, table_footer))
    }

    pub(crate) fn read_table_meta_from_local(
        store: &dyn LocalStore,
        file_id: u64,
        off: u64,
        length: usize,
    ) -> Result<Bytes> {
        let end_off = off + length as u64;
        store
            .read(file_id, &Self::local_filename(file_id), off, end_off)?
            .ok_or_else(|| Error::IaMgr(format!("meta not found: {file_id}")))
    }

    pub(crate) async fn save_to_local(
        store: &dyn LocalStore,
        file_id: u64,
        ia_footer: &IaFileMetaFooter,
        table_meta_bytes: &[u8],
    ) -> Result<()> {
        let mut data = Vec::with_capacity(table_meta_bytes.len() + IA_FILE_META_FOOTER_SIZE);
        data.put(table_meta_bytes);
        ia_footer.marshall(&mut data);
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
        let ia_footer = IaFileMetaFooter {
            ftype: FileType::Sst,
            table_meta_off: 900,
            file_size: 1000,
        };
        let table_meta = (0..100u8).collect::<Vec<u8>>();
        IaFileMeta::save_to_local(store.as_ref(), file_id, &ia_footer, &table_meta)
            .await
            .unwrap();

        let (ia_footer1, table_footer1) =
            IaFileMeta::read_footer_from_local(store.as_ref(), 1).unwrap();
        assert_eq!(ia_footer1, ia_footer);
        assert_eq!(
            table_footer1,
            (100 - SsTable::footer_size() as u8..100u8).collect::<Vec<u8>>()
        );

        let table_meta2 =
            IaFileMeta::read_table_meta_from_local(store.as_ref(), 1, 0, 100).unwrap();
        assert_eq!(&table_meta, table_meta2.as_ref());

        let table_meta3 = IaFileMeta::read_table_meta_from_local(store.as_ref(), 1, 10, 5).unwrap();
        assert_eq!(&table_meta[10..15], table_meta3.as_ref());
    }
}
