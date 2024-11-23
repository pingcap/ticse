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
        search, sstable, Error, Result,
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
                "{id} open: file type not supported: {ftype:?}"
            ))),
        }
    }

    fn open_for_sst(id: u64, ftype: FileType, mgr: IaManager) -> Result<Self> {
        let (footer_data, meta_size) = mgr.read_meta_footer(id, ftype)?;
        let mut footer = sstable::Footer::default();
        footer.unmarshal(&footer_data);
        if !footer.is_match() {
            error!("{} open for sst: footer not match", id; "footer" => LogValue::value(&footer_data));
            return Err(Error::IaMgr(
                format!("{id} open for sst: footer not match",),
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

        // Generate segment offsets.
        {
            let mut builder = SegmentOffsetsBuilder::new(segment_size as u64);

            let idx_data = f.read_table_meta(footer.index_offset as u64, footer.index_len())?;
            sstable::validate_checksum(&f, &idx_data, &footer)?;
            let idx = sstable::Index::new(idx_data)?;
            builder.push_from_sstable_idx(&idx);
            builder.checked_push_boundary(footer.data_len() as u64);

            let old_idx_data =
                f.read_table_meta(footer.old_index_offset as u64, footer.old_index_len())?;
            sstable::validate_checksum(&f, &old_idx_data, &footer)?;
            let old_idx = sstable::Index::new(old_idx_data)?;
            builder.push_from_sstable_idx(&old_idx);
            builder.checked_push_boundary((footer.data_len() + footer.old_data_len()) as u64);

            // For safety. Read across meta should not happen.
            builder.checked_push_boundary(f.size);

            f.segment_offsets = builder.finish();
        }

        debug!("{} open for sst: {:?}", id, f);
        Ok(f)
    }

    async fn read_range(&self, read_at: ReadAt<'_>) -> Result<()> {
        let (start_off, end_off) = (read_at.start_off(), read_at.end_off());

        // Read across meta should not happen.
        // But following process can still handle the read correctly.
        debug_assert!(
            end_off <= self.table_meta_off,
            "{} read across meta, end {}, file {:?}",
            self.id,
            end_off,
            self
        );

        // In most condition there should be only one segment. But we still be able to
        // handle more segments for corner case and test cases.
        let mut segments = self.split_to_segments(start_off, end_off)?;
        debug!("{} read range", self.id; "start" => start_off, "end" => end_off, "segments" => ?segments);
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
        split_to_segments(self.id, &self.segment_offsets, start_off, end_off)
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
            error!("{} read table meta: out of range", self.id;
                "off" => off, "length" => length, "file" => ?self);
            return Err(Error::IaMgr(format!(
                "{} read table meta: out of range",
                self.id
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
    segment_size: u64,
    offsets: Vec<u64>,
    last_off: u64,
}

impl SegmentOffsetsBuilder {
    fn new(segment_size: u64) -> Self {
        debug_assert!(segment_size > 0);
        Self {
            segment_size,
            offsets: vec![0],
            last_off: 0,
        }
    }

    fn push_block_off(&mut self, off: u64) {
        if off >= self.last_off + self.segment_size {
            self.push_boundary_inner(off);
        }
    }

    fn checked_push_boundary(&mut self, off: u64) {
        if off > self.last_off {
            self.push_boundary_inner(off);
        }
    }

    fn push_boundary_inner(&mut self, off: u64) {
        self.offsets.push(off);
        self.last_off = off;
    }

    fn push_from_sstable_idx(&mut self, idx: &sstable::Index) {
        for pos in 0..idx.num_blocks() {
            let addr = idx.get_block_addr(pos);
            self.push_block_off(addr.curr_off as u64);
        }
    }

    fn finish(self) -> Vec<u64> {
        self.offsets
    }
}

fn split_to_segments(
    file_id: u64,
    segment_offsets: &[u64],
    start_off: u64,
    end_off: u64,
) -> Result<Vec<FileSegmentIdent>> {
    debug_assert!(!segment_offsets.is_empty());

    let segment_len = segment_offsets.len();
    if end_off <= start_off
        || start_off < segment_offsets[0]
        || segment_offsets[segment_len - 1] < end_off
    {
        return Err(Error::IaMgr(format!(
            "{} read out of range: start {}, end {}",
            file_id, start_off, end_off
        )));
    }

    let mut pos = search(segment_len, |i| start_off < segment_offsets[i]) - 1;
    let mut segments = vec![FileSegmentIdent {
        file_id,
        start_off: segment_offsets[pos],
        end_off: segment_offsets[pos + 1],
    }];

    while segment_offsets[pos + 1] < end_off {
        pos += 1;
        segments.push(FileSegmentIdent {
            file_id,
            start_off: segment_offsets[pos],
            end_off: segment_offsets[pos + 1],
        })
    }

    Ok(segments)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_split_to_segments() {
        let segment_offsets = vec![0, 100, 200, 300];
        let cases = vec![
            // start_off, end_off, expected
            (0, 1, vec![(0, 100)]),
            (0, 100, vec![(0, 100)]),
            (0, 101, vec![(0, 100), (100, 200)]),
            (99, 100, vec![(0, 100)]),
            (100, 101, vec![(100, 200)]),
            (101, 102, vec![(100, 200)]),
            (200, 300, vec![(200, 300)]),
            (299, 300, vec![(200, 300)]),
            (0, 300, vec![(0, 100), (100, 200), (200, 300)]),
        ];
        for (start, end, expected) in cases {
            let expected = expected
                .into_iter()
                .map(|(start_off, end_off)| FileSegmentIdent {
                    file_id: 1,
                    start_off,
                    end_off,
                })
                .collect::<Vec<_>>();
            assert_eq!(
                split_to_segments(1, &segment_offsets, start, end).unwrap(),
                expected,
            );
        }

        split_to_segments(1, &segment_offsets, 0, 1000).unwrap_err();
        split_to_segments(1, &segment_offsets, 1, 0).unwrap_err();
    }
}
