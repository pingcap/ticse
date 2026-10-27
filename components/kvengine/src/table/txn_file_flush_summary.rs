// Copyright 2026 PingCAP, Inc.

//! Content-derived bounds, separate from the txn-file footer's constraint
//! counters. Only Full background preparation scans blocks. Admission reads
//! successful immutable caches and never resolves keys or performs file IO.

use super::*;

/// Conservative normal-flush input bounds for complete txn chunks. Every row
/// and its complete inner key is counted, including ignored operations and
/// keys outside a TxnCtx's range. Overlap and duplicate versions are not
/// elided.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TxnFileFlushSummary {
    rows: u64,
    full_inner_key_bytes: u64,
}

impl TxnFileFlushSummary {
    /// All rows in the validated chunks, before flush filtering.
    pub fn rows(self) -> u64 {
        self.rows
    }

    /// Sum of complete inner-key lengths, including shared prefixes.
    pub fn full_inner_key_bytes(self) -> u64 {
        self.full_inner_key_bytes
    }

    fn checked_add(self, other: Self) -> Result<Self> {
        Ok(Self {
            rows: self
                .rows
                .checked_add(other.rows)
                .ok_or_else(invalid_summary)?,
            full_inner_key_bytes: self
                .full_inner_key_bytes
                .checked_add(other.full_inner_key_bytes)
                .ok_or_else(invalid_summary)?,
        })
    }
}

impl TxnFile {
    /// Validate and cache complete row/key bounds from already prepared local
    /// content. This may read/decrypt every block and belongs on Full's
    /// blocking preparation worker, never on Raft admission or a LogOnly
    /// peer. A failed scan publishes no summary for that chunk/file and can
    /// be retried.
    pub fn prepare_flush_summary(&self) -> Result<TxnFileFlushSummary> {
        if let Some(summary) = self.inner.flush_summary.get() {
            return Ok(*summary);
        }
        let mut summary = TxnFileFlushSummary::default();
        for chunk in &self.inner.chunks {
            summary = summary.checked_add(chunk.prepare_flush_summary()?)?;
        }
        // A concurrent successful scan has the same immutable content. Empty
        // files are known zero only after this explicit preparation call.
        let _ = self.inner.flush_summary.set(summary);
        Ok(summary)
    }

    /// Read only successful caches. Newly constructed/range/merged views may
    /// reuse their chunks' validated bounds, but this never initiates IO or key
    /// resolution. None means Unknown, including an unprepared empty file.
    pub fn flush_summary(&self) -> Result<Option<TxnFileFlushSummary>> {
        if let Some(summary) = self.inner.flush_summary.get() {
            return Ok(Some(*summary));
        }
        if self.inner.chunks.is_empty() {
            return Ok(None);
        }
        let mut summary = TxnFileFlushSummary::default();
        for chunk in &self.inner.chunks {
            let Some(cached) = chunk.flush_summary.get() else {
                return Ok(None);
            };
            summary = summary.checked_add(*cached)?;
        }
        let _ = self.inner.flush_summary.set(summary);
        Ok(Some(summary))
    }
}

impl TxnChunkInner {
    fn prepare_flush_summary(&self) -> Result<TxnFileFlushSummary> {
        if let Some(summary) = self.flush_summary.get() {
            return Ok(*summary);
        }
        if !self.file.is_sync()
            || self.footer.checksum_type > 2
            || !matches!(
                self.footer.format_version,
                TXN_FILE_FORMAT_V1 | TXN_FILE_FORMAT_V2
            )
        {
            return Err(invalid_summary());
        }
        self.validate_summary_index()?;
        let mut summary = TxnFileFlushSummary::default();
        let mut decryption_buf = Vec::new();
        let mut previous_key = Vec::new();
        for pos in 0..self.index.num_blocks {
            // Unlike TxnChunkIterator, this fallible path propagates block
            // read/checksum/key errors instead of panicking or treating EOF as
            // a successful scan.
            let block = self.load_block(pos, &mut decryption_buf)?;
            summary = summary.checked_add(scan_block(
                &block,
                self.index.block_key(pos),
                self.footer.format_version,
                &mut previous_key,
            )?)?;
        }
        let last_key_offset = read_offset(&self.index.key_offs, self.index.num_blocks)?;
        if previous_key.as_slice() != &self.index.keys[last_key_offset..] {
            return Err(invalid_summary());
        }
        let _ = self.flush_summary.set(summary);
        Ok(summary)
    }

    // Validate every offset before using the existing index accessors in
    // load_block. This validates an already constructed chunk; the legacy
    // constructor's separate footer/property/index parsing is unchanged.
    fn validate_summary_index(&self) -> Result<()> {
        let count = self.index.num_blocks;
        let offsets_len = count
            .checked_add(1)
            .and_then(|n| n.checked_mul(U32_SIZE))
            .ok_or_else(invalid_summary)?;
        if count == 0
            || self.index.block_offs.len() != offsets_len
            || self.index.key_offs.len() != offsets_len
            || read_offset(&self.index.block_offs, 0)? != 0
            || read_offset(&self.index.key_offs, 0)? != 0
            || u64::from(self.footer.index_offset) > self.file.size()
        {
            return Err(invalid_summary());
        }
        for pos in 0..count {
            let start = read_offset(&self.index.block_offs, pos)?;
            let end = read_offset(&self.index.block_offs, pos + 1)?;
            let key_start = read_offset(&self.index.key_offs, pos)?;
            let key_end = read_offset(&self.index.key_offs, pos + 1)?;
            if end.checked_sub(start).is_none_or(|length| length < 10)
                || end > self.footer.index_offset as usize
                || key_start > key_end
                || key_end > self.index.keys.len()
            {
                return Err(invalid_summary());
            }
        }
        if read_offset(&self.index.block_offs, count)? != self.footer.index_offset as usize {
            return Err(invalid_summary());
        }
        Ok(())
    }
}

fn read_u16(data: &[u8], offset: usize) -> Result<usize> {
    let end = offset.checked_add(2).ok_or_else(invalid_summary)?;
    let value = data.get(offset..end).ok_or_else(invalid_summary)?;
    Ok(u16::from_le_bytes([value[0], value[1]]) as usize)
}

fn read_offset(data: &[u8], position: usize) -> Result<usize> {
    let start = position.checked_mul(U32_SIZE).ok_or_else(invalid_summary)?;
    let end = start.checked_add(U32_SIZE).ok_or_else(invalid_summary)?;
    let value = data.get(start..end).ok_or_else(invalid_summary)?;
    Ok(u32::from_le_bytes([value[0], value[1], value[2], value[3]]) as usize)
}

fn scan_block(
    block: &[u8],
    first_key: &[u8],
    format: u16,
    previous_key: &mut Vec<u8>,
) -> Result<TxnFileFlushSummary> {
    let rows = read_offset(block, 0)?;
    let prefix_len = read_u16(block, 4)?;
    let offsets_len = rows
        .checked_add(1)
        .and_then(|n| n.checked_mul(U32_SIZE))
        .ok_or_else(invalid_summary)?;
    let data_start = 6usize
        .checked_add(offsets_len)
        .ok_or_else(invalid_summary)?;
    let offsets = block.get(6..data_start).ok_or_else(invalid_summary)?;
    let data = block.get(data_start..).ok_or_else(invalid_summary)?;
    let prefix = first_key.get(..prefix_len).ok_or_else(invalid_summary)?;
    if rows == 0 || read_offset(offsets, 0)? != 0 || read_offset(offsets, rows)? != data.len() {
        return Err(invalid_summary());
    }
    let mut summary = TxnFileFlushSummary::default();
    let mut key = Vec::new();
    for row in 0..rows {
        let start = read_offset(offsets, row)?;
        let end = read_offset(offsets, row + 1)?;
        if start >= end {
            return Err(invalid_summary());
        }
        let entry = data.get(start..end).ok_or_else(invalid_summary)?;
        let suffix_len = read_u16(entry, 0)?;
        let op_offset = 2usize.checked_add(suffix_len).ok_or_else(invalid_summary)?;
        let suffix = entry.get(2..op_offset).ok_or_else(invalid_summary)?;
        match entry.get(op_offset).copied() {
            Some(OP_PUT | OP_DELETE | OP_LOCK | OP_INSERT | OP_CHECK_NOT_EXIST) => {}
            _ => return Err(invalid_summary()),
        }
        if format == TXN_FILE_FORMAT_V2 {
            let action = entry.get(op_offset + 1).ok_or_else(invalid_summary)?;
            PessimisticAction::try_from(*action).map_err(|_| invalid_summary())?;
        }
        key.clear();
        key.extend_from_slice(prefix);
        key.extend_from_slice(suffix);
        if (row == 0 && key.as_slice() != first_key)
            || (summary.rows != 0 || !previous_key.is_empty())
                && previous_key.as_slice() > key.as_slice()
        {
            return Err(invalid_summary());
        }
        summary = summary.checked_add(TxnFileFlushSummary {
            rows: 1,
            full_inner_key_bytes: key.len() as u64,
        })?;
        std::mem::swap(previous_key, &mut key);
    }
    Ok(summary)
}

fn invalid_summary() -> Error {
    Error::Other("invalid or overflowing txn-file flush summary".to_owned())
}

#[cfg(test)]
#[path = "txn_file_flush_summary_tests.rs"]
mod tests;
