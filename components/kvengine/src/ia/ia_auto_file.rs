// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use schema::schema::{StorageClass, StorageClassTransitions};
use txn_types::{TimeStamp, TSO_PHYSICAL_SHIFT_BITS};

use crate::{
    dfs::FileType,
    ia::{ia_file::IaFile, manager::IaManager},
    table::{
        file::{File, LocalFile, MmapData},
        sstable::{SsTableCore, SsTableProperty, PROP_KEY_MAX_TS},
        Result,
    },
};

#[derive(Clone)]
pub struct IaAutoFile {
    pub(crate) ia_file: IaFile,
    pub(crate) local_file: Arc<Mutex<Option<Arc<LocalFile>>>>,
    max_ts: u64,
    trans: StorageClassTransitions,
}

impl IaAutoFile {
    pub fn open_sst(
        id: u64,
        table_meta_file: Arc<dyn File>,
        mgr: IaManager,
        local_file: Option<Arc<dyn File>>,
        transitions: StorageClassTransitions,
    ) -> Result<Self> {
        let ia_file = IaFile::open_for_sst(id, table_meta_file, mgr)?;
        let SsTableProperty::MaxTs(max_ts) =
            SsTableCore::extract_property_from_file(&ia_file, PROP_KEY_MAX_TS)?;
        Ok(Self {
            ia_file,
            local_file: Arc::new(Mutex::new(local_file)),
            max_ts,
            trans: transitions,
        })
    }

    pub fn new(
        ia_file: IaFile,
        local_file: Option<LocalFile>,
        max_ts: u64,
        trans: StorageClassTransitions,
    ) -> Self {
        let local_file = local_file.map(|f| Arc::new(f));
        Self {
            ia_file,
            local_file: Arc::new(Mutex::new(local_file)),
            max_ts,
            trans,
        }
    }

    fn local_file(&self) -> Option<Arc<LocalFile>> {
        self.local_file.lock().clone()
    }

    pub fn current_storage_class(&self) -> StorageClass {
        if self.local_file().is_some() {
            StorageClass::Standard
        } else {
            StorageClass::Ia
        }
    }

    pub fn target_storage_class(&self, current_ts: Option<u64>) -> StorageClass {
        let current_ts = current_ts
            .unwrap_or_else(|| TimeStamp::compose(TimeStamp::physical_now(), 0).into_inner());
        let elapsed = Duration::from_millis(
            current_ts.saturating_sub(self.max_ts) >> TSO_PHYSICAL_SHIFT_BITS,
        );
        self.trans.target_storage_class(elapsed)
    }

    pub async fn should_transit(&self, current_ts: Option<u64>) -> Option<StorageClass> {
        let target = self.target_storage_class(current_ts);
        let curr = self.current_storage_class();
        (target != curr).then_some(target)
    }

    pub fn calc_elapsed(current_ts: u64, max_ts: u64) -> Duration {
        Duration::from_millis(current_ts.saturating_sub(max_ts) >> TSO_PHYSICAL_SHIFT_BITS)
    }
}

#[async_trait]
impl File for IaAutoFile {
    fn id(&self) -> u64 {
        self.ia_file.id()
    }

    fn size(&self) -> u64 {
        self.ia_file.size()
    }

    fn is_sync(&self) -> bool {
        false
    }

    fn read(&self, off: u64, length: usize) -> Result<Bytes> {
        if let Some(local_file) = self.local_file() {
            local_file.read(off, length)
        } else {
            self.ia_file.read(off, length)
        }
    }

    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        if let Some(local_file) = self.local_file() {
            local_file.read_at(buf, offset)
        } else {
            self.ia_file.read_at(buf, offset)
        }
    }

    fn read_table_meta(&self, off: u64, length: usize) -> Result<Bytes> {
        self.ia_file.read_table_meta(off, length)
    }

    async fn read_async(&self, off: u64, length: usize) -> Result<Bytes> {
        if let Some(local_file) = self.local_file() {
            local_file.read(off, length)
        } else {
            self.ia_file.read_async(off, length).await
        }
    }

    async fn read_at_async(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        if let Some(local_file) = self.local_file() {
            local_file.read_at(buf, offset)
        } else {
            self.ia_file.read_at_async(buf, offset).await
        }
    }

    fn mmap(&self) -> Result<MmapData> {
        unimplemented!()
    }

    async fn mmap_async(&self) -> Result<MmapData> {
        self.ia_file.mmap_async().await
    }
}
