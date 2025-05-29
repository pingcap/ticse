// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;
use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::Mutex;
use crate::ia::ia_file::IaFile;
use crate::table::file::{File, MmapData};
use crate::table::Result;

#[derive(Clone)]
pub struct IaAutoFile {
    pub(crate) ia_file: IaFile,
    pub(crate) local_file: Arc<Mutex<Option<Arc<dyn File>>>>,
}

impl IaAutoFile {
    fn local_file(&self) -> Option<Arc<dyn File>> {
        self.local_file.blocking_lock()
        self.local_file.lock().clone()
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
        unimplemented!()
    }

    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        unimplemented!()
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
