// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use schema::schema::StorageClass;
use tokio::sync::Mutex;
use txn_types::{TimeStamp, TSO_PHYSICAL_SHIFT_BITS};

use crate::{
    dfs::FileType,
    ia::{ia_file::IaFile, manager::IaManager},
    table::{
        file::{File, MmapData},
        sstable::{SsTableCore, SsTableProperty, PROP_KEY_MAX_TS},
        Result,
    },
};

#[derive(Clone, Debug)]
pub struct TransitRule {
    pub storage_class: StorageClass,
    pub transit_after: Duration,
}

#[derive(Clone, Debug)]
pub struct TransitProperties {
    max_ts: u64,
    rules: Vec<TransitRule>,
}

impl TransitProperties {
    pub fn new(max_ts: u64, mut rules: Vec<TransitRule>) -> Self {
        rules.sort_by(|a, b| a.transit_after.cmp(&b.transit_after));
        Self { max_ts, rules }
    }
}

impl TransitProperties {
    fn target_storage_class(&self, current_ts: Option<u64>) -> StorageClass {
        let current_ts = current_ts
            .unwrap_or_else(|| TimeStamp::compose(TimeStamp::physical_now(), 0).into_inner());
        let dur_secs = (current_ts.saturating_sub(self.max_ts) >> TSO_PHYSICAL_SHIFT_BITS) / 1000;
        for rule in self.rules.iter().rev() {
            if dur_secs >= rule.transit_after.as_secs() {
                return rule.storage_class;
            }
        }
        StorageClass::Standard
    }
}

#[derive(Clone)]
pub struct IaAutoFile {
    pub(crate) ia_file: IaFile,
    pub(crate) local_file: Arc<Mutex<Option<Arc<dyn File>>>>,
    props: TransitProperties,
}

impl IaAutoFile {
    pub fn open_sst(
        id: u64,
        table_meta_file: Arc<dyn File>,
        mgr: IaManager,
        local_file: Option<Arc<dyn File>>,
        rules: Vec<TransitRule>,
    ) -> Result<Self> {
        let ia_file = IaFile::open(id, FileType::Sst, table_meta_file, mgr)?;
        let SsTableProperty::MaxTs(max_ts) =
            SsTableCore::extract_property_from_file(&ia_file, PROP_KEY_MAX_TS)?;
        let props = TransitProperties::new(max_ts, rules);
        Ok(Self {
            ia_file,
            local_file: Arc::new(Mutex::new(local_file)),
            props,
        })
    }

    async fn local_file(&self) -> Option<Arc<dyn File>> {
        self.local_file.lock().await.clone()
    }

    pub async fn current_storage_class(&self) -> StorageClass {
        if self.local_file().await.is_some() {
            StorageClass::Standard
        } else {
            StorageClass::Ia
        }
    }

    pub async fn should_transit(&self, current_ts: Option<u64>) -> Option<StorageClass> {
        let target = self.props.target_storage_class(current_ts);
        let curr = self.current_storage_class().await;
        (target != curr).then_some(target)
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
        let local_file =
            tokio::task::block_in_place(move || self.local_file.blocking_lock().clone());
        if let Some(local_file) = local_file {
            local_file.read(off, length)
        } else {
            self.ia_file.read(off, length)
        }
    }

    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        let data = self.read(offset, buf.len())?;
        buf.copy_from_slice(&data);
        Ok(())
    }

    fn read_table_meta(&self, off: u64, length: usize) -> Result<Bytes> {
        self.ia_file.read_table_meta(off, length)
    }

    async fn read_async(&self, off: u64, length: usize) -> Result<Bytes> {
        if let Some(local_file) = self.local_file().await {
            local_file.read(off, length)
        } else {
            self.ia_file.read_async(off, length).await
        }
    }

    async fn read_at_async(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        if let Some(local_file) = self.local_file().await {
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
