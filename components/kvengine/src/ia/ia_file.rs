// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::fmt;

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};

use crate::{
    dfs::FileType,
    ia::{
        manager::{IaManager, ReadAt},
        types::IaFileMetaFooter,
    },
    table::{
        file::{File, MmapData},
        Error, Result,
    },
};

pub struct IaFile {
    pub(crate) id: u64,
    pub(crate) size: u64,
    pub(crate) ftype: FileType,
    pub(crate) table_meta_off: u64,
    pub(crate) mgr: IaManager,
}

impl fmt::Debug for IaFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IaFile")
            .field("id", &self.id)
            .field("size", &self.size)
            .field("ftype", &self.ftype)
            .field("table_meta_off", &self.table_meta_off)
            .finish()
    }
}

impl IaFile {
    pub fn open(id: u64, mgr: IaManager) -> Result<Self> {
        let (ia_footer, table_footer) = mgr.read_meta_footer(id)?;
        // TODO: support columnar.
        match ia_footer.ftype {
            FileType::Sst => Self::open_sst(id, mgr, ia_footer, table_footer),
            _ => Err(Error::IaMgr(format!(
                "file type not supported: {:?}, id {}",
                ia_footer.ftype, id
            ))),
        }
    }

    fn open_sst(
        id: u64,
        mgr: IaManager,
        ia_footer: IaFileMetaFooter,
        _table_footer: Bytes,
    ) -> Result<Self> {
        // TODO: generate segments
        Ok(Self {
            id,
            size: ia_footer.file_size,
            ftype: ia_footer.ftype,
            table_meta_off: ia_footer.table_meta_off,
            mgr,
        })
    }
}

#[async_trait]
impl File for IaFile {
    fn id(&self) -> u64 {
        self.id
    }

    fn size(&self) -> u64 {
        self.size
    }

    fn is_sync(&self) -> bool {
        false
    }

    fn read(&self, _off: u64, _length: usize) -> Result<Bytes> {
        unimplemented!()
    }

    fn read_at(&self, _buf: &mut [u8], _offset: u64) -> Result<()> {
        unimplemented!()
    }

    fn read_table_meta(&self, off: u64, length: usize) -> Result<Bytes> {
        if off < self.table_meta_off || off + length as u64 > self.size {
            return Err(Error::IaMgr(format!(
                "invalid offset or length, off {}, length {}, file_id {}, table_meta_off {}, file_size {}",
                off, length, self.id, self.table_meta_off, self.size,
            )));
        }
        self.mgr
            .read_meta_range(self.id, self.table_meta_off, off, length)
    }

    async fn read_async(&self, off: u64, length: usize) -> Result<Bytes> {
        if off >= self.table_meta_off {
            return self.read_table_meta(off, length);
        }

        let mut buf = BytesMut::new();
        buf.resize(length, 0);
        let read_at = ReadAt::new(buf.as_mut(), off);
        self.mgr
            .read_range(self.id, self.ftype, self.size, read_at)
            .await?;
        Ok(buf.freeze())
    }

    async fn read_at_async(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        let buf_len = buf.len();
        if offset >= self.table_meta_off {
            buf.copy_from_slice(&self.read_table_meta(offset, buf_len)?);
            return Ok(());
        }

        let read_at = ReadAt::new(buf, offset);
        self.mgr
            .read_range(self.id, self.ftype, self.size, read_at)
            .await
    }

    fn mmap(&self) -> Result<MmapData> {
        unimplemented!()
    }
}
