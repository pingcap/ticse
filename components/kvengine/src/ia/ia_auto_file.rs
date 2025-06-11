// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use schema::schema::{StorageClass, StorageClassSpec};
use txn_types::{TimeStamp, TSO_PHYSICAL_SHIFT_BITS};

use crate::{
    dfs::FileType,
    ia::ia_file::IaFile,
    table::{
        file::{File, MmapData},
        Result,
    },
    Engine,
};

#[derive(Clone)]
pub struct IaAutoFile {
    pub(crate) ia_file: IaFile,
    pub(crate) local_file: Arc<Mutex<Option<Arc<dyn File>>>>,
    max_ts: u64,
    trans: StorageClassSpec,
}

impl IaAutoFile {
    pub fn new(
        ia_file: IaFile,
        local_file: Option<Arc<dyn File>>,
        max_ts: u64,
        trans: StorageClassSpec,
    ) -> Self {
        Self {
            ia_file,
            local_file: Arc::new(Mutex::new(local_file)),
            max_ts,
            trans,
        }
    }

    fn local_file(&self) -> Option<Arc<dyn File>> {
        self.local_file.lock().clone()
    }

    fn transit_to_async(&self) {
        info!("{} transit to async", self.id());
        self.local_file.lock().take();
    }

    fn transit_to_sync(&self, local_file: Arc<dyn File>) {
        info!("{} transit to sync", self.id());
        *self.local_file.lock() = Some(local_file);
    }

    pub fn current_storage_class(&self) -> StorageClass {
        if self.local_file().is_some() {
            StorageClass::Standard
        } else {
            StorageClass::Ia
        }
    }

    pub fn target_storage_class(&self, current_ts: Option<u64>) -> StorageClass {
        let current_ts = current_ts.unwrap_or_else(|| TimeStamp::now().into_inner());
        let elapsed = Duration::from_millis(
            current_ts.saturating_sub(self.max_ts) >> TSO_PHYSICAL_SHIFT_BITS,
        );
        self.trans.target_storage_class(elapsed)
    }

    pub fn should_transit(&self, current_ts: Option<u64>) -> Option<StorageClass> {
        let target = self.target_storage_class(current_ts);
        let curr = self.current_storage_class();
        (target != curr).then_some(target)
    }

    pub fn try_transit(
        &self,
        current_ts: Option<u64>,
        local_file: Option<Arc<dyn File>>,
        en: &Engine,
    ) -> TransitResult {
        let Some(target) = self.should_transit(current_ts) else {
            return TransitResult::NoNeed;
        };

        if target.is_sync() {
            if let Some(local_file) = local_file {
                self.transit_to_sync(local_file);
                TransitResult::TransitedToSync
            } else {
                if let Ok(local_file) = en.open_local_file(self.id(), FileType::Sst) {
                    self.transit_to_sync(Arc::new(local_file));
                    TransitResult::TransitedToSync
                } else {
                    TransitResult::RequireLocalFile
                }
            }
        } else {
            self.transit_to_async();
            TransitResult::TransitedToAsync
        }
    }

    pub fn calc_elapsed(current_ts: u64, max_ts: u64) -> Duration {
        Duration::from_millis(current_ts.saturating_sub(max_ts) >> TSO_PHYSICAL_SHIFT_BITS)
    }
}

pub enum TransitResult {
    TransitedToSync,
    TransitedToAsync,
    NoNeed,
    RequireLocalFile,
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

    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }
}
