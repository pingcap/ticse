// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    ops::{Index, IndexMut, Range, RangeFrom, RangeTo},
    sync::Arc,
};

use tikv_alloc::{CopRequestMemoryTracker, MemoryCharge, MemoryTracker};
use tipb::FieldType;

use super::LazyBatchColumn;
use crate::{
    codec::{Result, data_type::VectorValue},
    expr::EvalContext,
};

/// Stores multiple `LazyBatchColumn`s. Each column has an equal length.
#[derive(Debug)]
pub struct LazyBatchColumnVec {
    /// Multiple lazy batch columns. Each column is either decoded, or not
    /// decoded.
    ///
    /// For decoded columns, they may be in different types. If the column is in
    /// type `LazyBatchColumn::Raw`, it means that it is not decoded.
    columns: Vec<LazyBatchColumn>,

    /// extra_common_handle_keys is used internally between executors to
    /// exchange the common handle keys when needed, e.g. for index lookup
    /// to lookup table rows.
    extra_common_handle_keys: Option<Vec<Vec<u8>>>,

    memory_tracker: Option<Arc<MemoryTracker>>,
    cop_request_memory_tracker: Option<Arc<CopRequestMemoryTracker>>,
    memory_charge: Option<MemoryCharge>,
    logical_rows_bytes: usize,
}

impl Clone for LazyBatchColumnVec {
    fn clone(&self) -> Self {
        let mut cloned = Self {
            columns: self.columns.clone(),
            extra_common_handle_keys: self.extra_common_handle_keys.clone(),
            memory_tracker: self.memory_tracker.clone(),
            cop_request_memory_tracker: self.cop_request_memory_tracker.clone(),
            memory_charge: None,
            logical_rows_bytes: self.logical_rows_bytes,
        };
        cloned.refresh_memory_charge();
        cloned
    }
}

impl From<Vec<LazyBatchColumn>> for LazyBatchColumnVec {
    #[inline]
    fn from(columns: Vec<LazyBatchColumn>) -> Self {
        LazyBatchColumnVec {
            columns,
            extra_common_handle_keys: None,
            memory_tracker: None,
            cop_request_memory_tracker: None,
            memory_charge: None,
            logical_rows_bytes: 0,
        }
    }
}

impl From<Vec<VectorValue>> for LazyBatchColumnVec {
    #[inline]
    fn from(columns: Vec<VectorValue>) -> Self {
        LazyBatchColumnVec {
            columns: columns.into_iter().map(LazyBatchColumn::from).collect(),
            extra_common_handle_keys: None,
            memory_tracker: None,
            cop_request_memory_tracker: None,
            memory_charge: None,
            logical_rows_bytes: 0,
        }
    }
}

impl LazyBatchColumnVec {
    /// Creates a new empty `LazyBatchColumnVec`, which does not have columns
    /// and rows.
    ///
    /// Because column numbers won't change, it means constructed instance will
    /// be always empty.
    #[inline]
    pub fn empty() -> Self {
        Self {
            columns: Vec::new(),
            extra_common_handle_keys: None,
            memory_tracker: None,
            cop_request_memory_tracker: None,
            memory_charge: None,
            logical_rows_bytes: 0,
        }
    }

    /// Creates a new empty `LazyBatchColumnVec` with the same number of columns
    /// and schema.
    #[inline]
    #[must_use]
    pub fn clone_empty(&self, capacity: usize) -> Self {
        Self {
            columns: self
                .columns
                .iter()
                .map(|c| c.clone_empty(capacity))
                .collect(),
            extra_common_handle_keys: self
                .extra_common_handle_keys
                .as_ref()
                .map(|_| Vec::with_capacity(capacity)),
            memory_tracker: None,
            cop_request_memory_tracker: None,
            memory_charge: None,
            logical_rows_bytes: 0,
        }
    }

    /// Creates a new `LazyBatchColumnVec`, which contains `columns_count`
    /// number of raw columns.
    #[cfg(test)]
    #[must_use]
    pub fn with_raw_columns(columns_count: usize) -> Self {
        let mut columns = Vec::with_capacity(columns_count);
        for _ in 0..columns_count {
            let column = LazyBatchColumn::raw_with_capacity(0);
            columns.push(column);
        }
        Self {
            columns,
            extra_common_handle_keys: None,
            memory_tracker: None,
            cop_request_memory_tracker: None,
            memory_charge: None,
            logical_rows_bytes: 0,
        }
    }

    #[inline]
    pub fn with_columns_and_extra_common_handle_keys(
        columns: Vec<LazyBatchColumn>,
        extra_common_handle_keys: Option<Vec<Vec<u8>>>,
    ) -> Self {
        LazyBatchColumnVec {
            columns,
            extra_common_handle_keys,
            memory_tracker: None,
            cop_request_memory_tracker: None,
            memory_charge: None,
            logical_rows_bytes: 0,
        }
    }

    /// Starts tracking this owner, including the logical row-index backing
    /// that is consumed alongside the columns by batch executors.
    pub fn track_memory(
        &mut self,
        tracker: Arc<MemoryTracker>,
        request_tracker: Option<Arc<CopRequestMemoryTracker>>,
        logical_rows_capacity: usize,
    ) {
        if !super::copr_memory_tracking_enabled() {
            return;
        }
        self.memory_tracker = Some(tracker);
        self.cop_request_memory_tracker = request_tracker;
        self.logical_rows_bytes =
            logical_rows_capacity.saturating_mul(std::mem::size_of::<usize>());
        self.refresh_memory_charge();
    }

    /// Transfers this vector's memory charge to a projected vector and
    /// refreshes the estimate for the target's columns and logical rows.
    pub fn transfer_memory_tracking_to(
        &mut self,
        target: &mut Self,
        fallback_tracker: Arc<MemoryTracker>,
        fallback_request_tracker: Option<Arc<CopRequestMemoryTracker>>,
        logical_rows_capacity: usize,
    ) {
        if self.memory_charge.is_some() {
            target.memory_tracker = self.memory_tracker.take();
            target.cop_request_memory_tracker = self.cop_request_memory_tracker.take();
            target.memory_charge = self.memory_charge.take();
            target.logical_rows_bytes =
                logical_rows_capacity.saturating_mul(std::mem::size_of::<usize>());
            target.refresh_memory_charge();
        } else {
            target.track_memory(
                fallback_tracker,
                fallback_request_tracker,
                logical_rows_capacity,
            );
        }
    }

    /// Refreshes the tracked estimate after decoded columns or other backing
    /// buffers have changed capacity.
    pub fn refresh_memory_charge(&mut self) {
        let Some(tracker) = self.memory_tracker.clone() else {
            return;
        };
        let mut bytes = self
            .columns
            .capacity()
            .saturating_mul(std::mem::size_of::<LazyBatchColumn>())
            .saturating_add(self.logical_rows_bytes);
        let mut unsupported = false;
        for column in &self.columns {
            if let Some(size) = column.estimated_heap_size() {
                bytes = bytes.saturating_add(size);
            } else {
                unsupported = true;
            }
        }
        if let Some(keys) = &self.extra_common_handle_keys {
            bytes = bytes.saturating_add(
                keys.capacity()
                    .saturating_mul(std::mem::size_of::<Vec<u8>>()),
            );
            for key in keys {
                bytes = bytes.saturating_add(key.capacity());
            }
        }
        if unsupported {
            super::COPR_MEMORY_UNSUPPORTED_COLUMNS
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        match (&mut self.memory_charge, &self.cop_request_memory_tracker) {
            (Some(charge), _) => charge.resize(bytes as u64),
            (None, Some(request_tracker)) => {
                self.memory_charge = Some(tracker.charge_for_request(bytes as u64, request_tracker))
            }
            (None, None) => self.memory_charge = Some(tracker.charge(bytes as u64)),
        }
    }

    /// Returns the number of columns.
    ///
    /// It might be possible that there is no row but multiple columns.
    #[inline]
    pub fn columns_len(&self) -> usize {
        self.columns.len()
    }

    /// Returns the number of rows.
    #[inline]
    pub fn rows_len(&self) -> usize {
        if self.columns.is_empty() {
            return 0;
        }
        self.columns[0].len()
    }

    /// Adaptor for `Vec::swap_remove`.
    #[inline]
    pub fn swap_remove(&mut self, index: usize) -> LazyBatchColumn {
        self.columns.swap_remove(index)
    }

    /// Adaptor for `Vec::push`.
    #[inline]
    pub fn push(&mut self, value: LazyBatchColumn) {
        self.columns.push(value)
    }

    /// Asserts that all columns have equal length.
    #[inline]
    pub fn assert_columns_equal_length(&self) {
        let len = self.rows_len();
        for column in &self.columns {
            assert_eq!(len, column.len());
        }
    }

    /// Returns maximum encoded size.
    // TODO: Move to other place.
    pub fn maximum_encoded_size(&self, logical_rows: &[usize], output_offsets: &[u32]) -> usize {
        let mut size = 0;
        for offset in output_offsets {
            size += self.columns[(*offset) as usize].maximum_encoded_size(logical_rows);
        }
        size
    }

    /// Returns maximum encoded size in chunk format.
    // TODO: Move to other place.
    pub fn maximum_encoded_size_chunk(
        &self,
        logical_rows: &[usize],
        output_offsets: &[u32],
    ) -> usize {
        let mut size = 0;
        for offset in output_offsets {
            size += self.columns[(*offset) as usize].maximum_encoded_size_chunk(logical_rows);
        }
        size
    }

    /// Encodes into binary format.
    // TODO: Move to other place.
    pub fn encode(
        &self,
        logical_rows: &[usize],
        output_offsets: &[u32],
        schema: &[FieldType],
        output: &mut Vec<u8>,
        ctx: &mut EvalContext,
    ) -> Result<()> {
        for idx in logical_rows {
            for offset in output_offsets {
                let offset = *offset as usize;
                let col = &self.columns[offset];
                col.encode(*idx, &schema[offset], ctx, output)?;
            }
        }
        Ok(())
    }

    /// Encode into chunk format.
    // TODO: Move to other place.
    pub fn encode_chunk(
        &mut self,
        logical_rows: &[usize],
        output_offsets: &[u32],
        schema: &[FieldType],
        output: &mut Vec<u8>,
        ctx: &mut EvalContext,
    ) -> Result<()> {
        for offset in output_offsets {
            let offset = *offset as usize;
            let col = &self.columns[offset];
            col.encode_chunk(ctx, logical_rows, &schema[offset], output)?;
        }
        Ok(())
    }

    /// Truncates columns into equal length. The new length of all columns would
    /// be the length of the shortest column before calling this function.
    pub fn truncate_into_equal_length(&mut self) {
        let mut min_len = self.rows_len();
        for col in &self.columns {
            min_len = min_len.min(col.len());
        }
        for col in &mut self.columns {
            col.truncate(min_len);
        }
        self.assert_columns_equal_length();
    }

    /// Returns the inner columns as a slice.
    pub fn as_slice(&self) -> &[LazyBatchColumn] {
        self.columns.as_slice()
    }

    /// Returns the inner columns as a mutable slice.
    pub fn as_mut_slice(&mut self) -> &mut [LazyBatchColumn] {
        self.columns.as_mut_slice()
    }

    #[inline]
    pub fn mut_extra_common_handle_keys(&mut self) -> &mut Vec<Vec<u8>> {
        if self.extra_common_handle_keys.is_none() {
            self.extra_common_handle_keys = Some(vec![]);
        }
        self.extra_common_handle_keys.as_mut().unwrap()
    }

    #[inline]
    pub fn has_extra_common_handle_keys(&self) -> bool {
        self.extra_common_handle_keys.is_some()
    }

    #[inline]
    pub fn get_extra_common_handle_key(&self, i: usize) -> Option<&[u8]> {
        self.extra_common_handle_keys
            .as_ref()
            .and_then(|v| v.get(i).map(|key| key.as_slice()))
    }

    #[inline]
    pub fn take_extra_common_handle_keys(&mut self) -> Option<Vec<Vec<u8>>> {
        self.extra_common_handle_keys.take()
    }
}

// Do not implement Deref, since we want to forbid some misleading function
// calls like `LazyBatchColumnVec.len()`.

impl Index<usize> for LazyBatchColumnVec {
    type Output = LazyBatchColumn;

    fn index(&self, index: usize) -> &LazyBatchColumn {
        &self.columns[index]
    }
}

impl IndexMut<usize> for LazyBatchColumnVec {
    fn index_mut(&mut self, index: usize) -> &mut LazyBatchColumn {
        &mut self.columns[index]
    }
}

impl Index<Range<usize>> for LazyBatchColumnVec {
    type Output = [LazyBatchColumn];

    fn index(&self, index: Range<usize>) -> &Self::Output {
        &self.columns[index]
    }
}

impl IndexMut<Range<usize>> for LazyBatchColumnVec {
    fn index_mut(&mut self, index: Range<usize>) -> &mut Self::Output {
        &mut self.columns[index]
    }
}

impl Index<RangeTo<usize>> for LazyBatchColumnVec {
    type Output = [LazyBatchColumn];

    fn index(&self, index: RangeTo<usize>) -> &Self::Output {
        &self.columns[..index.end]
    }
}

impl IndexMut<RangeTo<usize>> for LazyBatchColumnVec {
    fn index_mut(&mut self, index: RangeTo<usize>) -> &mut Self::Output {
        &mut self.columns[..index.end]
    }
}

impl Index<RangeFrom<usize>> for LazyBatchColumnVec {
    type Output = [LazyBatchColumn];

    fn index(&self, index: RangeFrom<usize>) -> &Self::Output {
        &self.columns[index.start..]
    }
}

impl IndexMut<RangeFrom<usize>> for LazyBatchColumnVec {
    fn index_mut(&mut self, index: RangeFrom<usize>) -> &mut Self::Output {
        &mut self.columns[index.start..]
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tikv_alloc::{CopRequestMemoryTracker, MemoryTracker};

    use super::LazyBatchColumnVec;
    use crate::codec::data_type::VectorValue;

    #[test]
    fn test_transfer_memory_tracking_to_projected_columns() {
        let tracker = Arc::new(MemoryTracker::default());
        let request_tracker = Arc::new(CopRequestMemoryTracker::default());
        let mut source = LazyBatchColumnVec::from(vec![
            VectorValue::Int(vec![Some(1), Some(2), Some(3)].into()),
            VectorValue::Int(vec![Some(4), Some(5), Some(6)].into()),
        ]);
        source.track_memory(tracker.clone(), Some(request_tracker.clone()), 3);
        assert!(request_tracker.current_bytes() > 0);

        let projected_column = source.swap_remove(0);
        let mut projected = LazyBatchColumnVec::from(vec![projected_column]);
        source.transfer_memory_tracking_to(
            &mut projected,
            tracker.clone(),
            Some(request_tracker.clone()),
            3,
        );

        assert!(request_tracker.current_bytes() > 0);
        assert_eq!(tracker.current_bytes(), request_tracker.current_bytes());
        drop(projected);
        assert_eq!(tracker.current_bytes(), 0);
        assert_eq!(request_tracker.current_bytes(), 0);
    }
}
