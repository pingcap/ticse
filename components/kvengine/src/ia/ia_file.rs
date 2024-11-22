// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::fmt;

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use log_wrappers::Value as LogValue;

use crate::{
    dfs::FileType,
    ia::{
        manager::{IaManager, ReadAt},
        types::FileSegmentIdent,
    },
    table::{
        file::{File, MmapData},
        search, sstable,
        sstable::{MAGIC_NUMBER, MAGIC_NUMBER_SPLIT_L0},
        Error, Result,
    },
};

pub struct IaFile {
    pub(crate) id: u64,
    pub(crate) size: u64,
    pub(crate) ftype: FileType,
    pub(crate) table_meta_off: u64,
    pub(crate) segment_offsets: Vec<u64>,
    pub(crate) mgr: IaManager,
}

impl fmt::Debug for IaFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IaFile")
            .field("id", &self.id)
            .field("size", &self.size)
            .field("ftype", &self.ftype)
            .field("table_meta_off", &self.table_meta_off)
            .field("segment_offsets", &self.segment_offsets)
            .finish()
    }
}

impl IaFile {
    pub fn open(id: u64, ftype: FileType, mgr: IaManager) -> Result<Self> {
        // TODO: support columnar.
        match ftype {
            FileType::Sst => Self::open_for_sst(id, ftype, mgr),
            _ => Err(Error::IaMgr(format!(
                "file type not supported, file_id {}, ftype {:?}",
                id, ftype,
            ))),
        }
    }

    fn open_for_sst(id: u64, ftype: FileType, mgr: IaManager) -> Result<Self> {
        let (footer_data, meta_size) = mgr.read_meta_footer(id, ftype)?;
        let mut footer = sstable::Footer::default();
        footer.unmarshal(&footer_data);
        if footer.magic != MAGIC_NUMBER && footer.magic != MAGIC_NUMBER_SPLIT_L0 {
            error!("open for sst: invalid magic number"; "id" => id, "footer" => LogValue::value(&footer_data));
            return Err(Error::IaMgr(
                "open for sst: invalid magic number".to_string(),
            ));
        }

        let segment_size = mgr.segment_size();
        let table_meta_off = footer.index_offset as u64;
        let mut f = Self {
            id,
            size: table_meta_off + meta_size,
            ftype,
            table_meta_off,
            segment_offsets: vec![],
            mgr,
        };
        debug!("open for sst: {:?}", f);

        let mut builder = SegmentOffsetsBuilder::new(segment_size as u64);

        let idx_data = f.read_table_meta(footer.index_offset as u64, footer.index_len())?;
        sstable::validate_checksum(&f, &idx_data, &footer)?;
        let idx = sstable::Index::new(idx_data)?;
        builder.add_from_sstable_idx(&idx, &footer);

        let old_idx_data =
            f.read_table_meta(footer.old_index_offset as u64, footer.old_index_len())?;
        sstable::validate_checksum(&f, &old_idx_data, &footer)?;
        let old_idx = sstable::Index::new(old_idx_data)?;
        builder.add_from_sstable_idx(&old_idx, &footer);

        f.segment_offsets = builder.finish();
        Ok(f)
    }

    async fn read_range(&self, read_at: ReadAt<'_>) -> Result<()> {
        let (start_off, end_off) = (read_at.start_off(), read_at.end_off());
        let mut segments = self.split_to_segments(start_off, end_off)?;
        debug!("read range"; "start_off" => start_off, "end_off" => end_off, "segments" => ?segments);
        if segments.len() == 1 {
            self.mgr
                .read_segment(segments.pop().unwrap(), self.ftype, read_at)
                .await
        } else {
            self.mgr
                .read_from_multi_segments(self.ftype, start_off, end_off, segments, read_at)
                .await
        }
    }

    fn split_to_segments(&self, start_off: u64, end_off: u64) -> Result<Vec<FileSegmentIdent>> {
        if self.segment_offsets.is_empty() {
            return Err(Error::IaMgr("segment offsets is empty".to_string()));
        }
        let segment_len = self.segment_offsets.len();
        if end_off <= start_off
            || start_off < self.segment_offsets[0]
            || self.segment_offsets[segment_len - 1] < end_off
        {
            return Err(Error::IaMgr(format!(
                "read offset out of range: start {}, end {}",
                start_off, end_off
            )));
        }

        let mut pos = search(segment_len, |i| start_off < self.segment_offsets[i]) - 1;
        let mut segments = vec![FileSegmentIdent {
            file_id: self.id,
            start_off: self.segment_offsets[pos],
            end_off: self.segment_offsets[pos + 1],
        }];

        // In most condition there should be only one segment. But we still be able to
        // handle more segment for corner case as well as test cases.
        while self.segment_offsets[pos + 1] < end_off {
            pos += 1;
            segments.push(FileSegmentIdent {
                file_id: self.id,
                start_off: self.segment_offsets[pos],
                end_off: self.segment_offsets[pos + 1],
            })
        }

        Ok(segments)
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
        self.read_range(read_at).await?;
        Ok(buf.freeze())
    }

    async fn read_at_async(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        let buf_len = buf.len();
        if offset >= self.table_meta_off {
            buf.copy_from_slice(&self.read_table_meta(offset, buf_len)?);
            return Ok(());
        }

        let read_at = ReadAt::new(buf, offset);
        self.read_range(read_at).await
    }

    fn mmap(&self) -> Result<MmapData> {
        unimplemented!()
    }
}

struct SegmentOffsetsBuilder {
    cur_off: Option<u64>,
    offsets: Vec<u64>,
    segment_size: u64,
}

impl SegmentOffsetsBuilder {
    fn new(segment_size: u64) -> Self {
        Self {
            cur_off: None,
            offsets: vec![],
            segment_size,
        }
    }

    fn add_block_off(&mut self, off: u64) {
        if self
            .cur_off
            .map_or(true, |cur_off| off >= cur_off + self.segment_size)
        {
            self.add_boundary(off);
        }
    }

    fn add_boundary(&mut self, off: u64) {
        self.offsets.push(off);
        self.cur_off = Some(off);
    }

    fn add_from_sstable_idx(&mut self, idx: &sstable::Index, footer: &sstable::Footer) {
        for pos in 0..idx.num_blocks() {
            let addr = idx.get_block_addr(pos);
            self.add_block_off(addr.curr_off as u64);
        }
        self.add_boundary(footer.data_len() as u64);
    }

    fn finish(self) -> Vec<u64> {
        self.offsets
    }
}
