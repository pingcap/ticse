// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    fmt,
    sync::{Arc, OnceLock},
};

use super::Result;

/// One encoded RowV2 cell. Missing cells and explicit NULLs have different
/// default-value semantics in a table scan.
#[derive(Debug, PartialEq, Eq)]
pub enum RowCell<'a> {
    Missing,
    Null,
    Value(&'a [u8]),
}

/// Immutable requested field IDs, sorted and deduplicated once and shared
/// across a scan's rows. Cloning retains the same ID array.
#[derive(Clone, Debug)]
pub struct RequestedColumns {
    ids: Arc<[i64]>,
}

impl RequestedColumns {
    /// Normalizes arbitrary input order without changing the caller's output
    /// order.
    pub fn new(mut ids: Vec<i64>) -> Self {
        ids.sort_unstable();
        ids.dedup();
        Self { ids: ids.into() }
    }

    /// Returns the immutable, strictly increasing field IDs.
    pub fn ids(&self) -> &[i64] {
        &self.ids
    }
}

/// Immutable backing for rows whose fields can be read without encoding a row.
/// Implementations retain their backing memory independently of any iterator.
pub trait RowBlock: Send + Sync {
    /// Registers an optional lookup hint without parsing fields or reporting
    /// decode errors. Implementations may ignore it; `cell` must still support
    /// every ID, including IDs outside the hint and concurrent different hints.
    fn set_requested_columns(&self, _row: usize, _columns: &RequestedColumns) {}

    /// Reads an encoded RowV2 cell, using caller scratch when its stored bytes
    /// are not contiguous. Returned bytes remain valid until scratch is reused.
    fn cell<'a>(
        &'a self,
        row: usize,
        column_id: i64,
        scratch: &'a mut Vec<u8>,
    ) -> Result<RowCell<'a>>;

    /// Identifies the shared backing when this object wraps one individual
    /// row. The returned object must stay alive with `self`, and all wrappers
    /// of the same source must return that same object. `None` identifies self.
    fn column_source(&self) -> Option<&dyn RowBlock> {
        None
    }

    /// Writes the complete original row into `out`, replacing its contents.
    fn encode_row(&self, row: usize, out: &mut Vec<u8>) -> Result<()>;
}

/// An owned row reference sharing its block with other rows in a scan batch.
#[derive(Clone)]
pub struct ColumnRow {
    block: Arc<dyn RowBlock>,
    row_index: usize,
    logical_len: usize,
    encoded: OnceLock<Vec<u8>>,
}

impl ColumnRow {
    fn column_source(&self) -> &dyn RowBlock {
        self.block.column_source().unwrap_or(self.block.as_ref())
    }

    /// Tests whether rows share one live backing block. Each row still
    /// handles its own cell lookups, including any inline fields.
    pub fn shares_source(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.block, &other.block)
            || std::ptr::addr_eq(self.column_source(), other.column_source())
    }

    /// Shares requested IDs with the backing before field reads. Registration
    /// does not materialize the row or limit subsequent access to other IDs.
    pub fn set_requested_columns(&self, columns: &RequestedColumns) {
        self.block.set_requested_columns(self.row_index, columns);
    }

    /// Reads one field without materializing the complete row.
    pub fn cell<'a>(&'a self, column_id: i64, scratch: &'a mut Vec<u8>) -> Result<RowCell<'a>> {
        self.block.cell(self.row_index, column_id, scratch)
    }

    fn try_as_bytes(&self) -> Result<&[u8]> {
        if self.encoded.get().is_none() {
            let mut value = Vec::with_capacity(self.logical_len);
            self.block.encode_row(self.row_index, &mut value)?;
            // Concurrent callers may finish the same immutable row first.
            let _ = self.encoded.set(value);
        }
        Ok(self.encoded.get().unwrap())
    }
}

/// A complete byte value or a row that can supply individual encoded fields.
/// Field access retains producer-owned backing; complete output bytes are
/// allocated only when a caller requests them.
#[derive(Clone)]
pub enum RowValue {
    Bytes(Vec<u8>),
    Columns(ColumnRow),
}

impl RowValue {
    /// Retains a row's shared backing and exact logical byte length.
    pub fn from_columns(block: Arc<dyn RowBlock>, row: usize, logical_len: usize) -> Self {
        Self::Columns(ColumnRow {
            block,
            row_index: row,
            logical_len,
            encoded: OnceLock::new(),
        })
    }

    /// Returns the logical payload length without encoding column-backed rows.
    pub fn len(&self) -> usize {
        match self {
            Self::Bytes(value) => value.len(),
            Self::Columns(row) => row.logical_len,
        }
    }

    /// Returns whether the logical payload is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns bytes, materializing a column-backed row only on first access.
    pub fn try_as_bytes(&self) -> Result<&[u8]> {
        match self {
            Self::Bytes(value) => Ok(value),
            Self::Columns(row) => row.try_as_bytes(),
        }
    }

    /// Preserves legacy infallible byte access. Corrupt backing fails stop.
    pub fn as_bytes(&self) -> &[u8] {
        self.try_as_bytes()
            .unwrap_or_else(|err| panic!("failed to encode row: {}", err))
    }

    /// Returns owned bytes, reusing an already materialized buffer when
    /// present.
    pub fn try_into_bytes(self) -> Result<Vec<u8>> {
        match self {
            Self::Bytes(value) => Ok(value),
            Self::Columns(row) => {
                if let Some(value) = row.encoded.into_inner() {
                    return Ok(value);
                }
                let mut value = Vec::with_capacity(row.logical_len);
                row.block.encode_row(row.row_index, &mut value)?;
                Ok(value)
            }
        }
    }

    /// Preserves legacy infallible ownership conversion.
    pub fn into_bytes(self) -> Vec<u8> {
        self.try_into_bytes()
            .unwrap_or_else(|err| panic!("failed to encode row: {}", err))
    }
}

impl From<Vec<u8>> for RowValue {
    fn from(value: Vec<u8>) -> Self {
        Self::Bytes(value)
    }
}

impl fmt::Debug for RowValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bytes(value) => f.debug_struct("Bytes").field("len", &value.len()).finish(),
            Self::Columns(row) => f
                .debug_struct("Columns")
                .field("row_index", &row.row_index)
                .field("logical_len", &row.logical_len)
                .finish(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    struct TestBlock {
        encodes: Arc<AtomicUsize>,
    }

    impl RowBlock for TestBlock {
        fn cell<'a>(
            &'a self,
            row: usize,
            column_id: i64,
            scratch: &'a mut Vec<u8>,
        ) -> Result<RowCell<'a>> {
            match column_id {
                1 => {
                    scratch.clear();
                    scratch.push(row as u8);
                    Ok(RowCell::Value(scratch))
                }
                2 => Ok(RowCell::Null),
                _ => Ok(RowCell::Missing),
            }
        }

        fn encode_row(&self, row: usize, out: &mut Vec<u8>) -> Result<()> {
            self.encodes.fetch_add(1, Ordering::Relaxed);
            if row == usize::MAX {
                return Err(anyhow::anyhow!("invalid test row").into());
            }
            out.clear();
            out.push(row as u8);
            Ok(())
        }
    }

    #[test]
    fn test_column_row_retains_backing_and_materializes_only_for_bytes() {
        let encodes = Arc::new(AtomicUsize::new(0));
        let block: Arc<dyn RowBlock> = Arc::new(TestBlock {
            encodes: encodes.clone(),
        });
        let value = RowValue::from_columns(block.clone(), 7, 1);
        drop(block);
        assert_eq!(value.len(), 1);
        assert!(!value.is_empty());
        assert!(format!("{value:?}").contains("Columns"));
        let RowValue::Columns(row) = &value else {
            unreachable!()
        };
        let mut scratch = Vec::new();
        assert_eq!(row.cell(1, &mut scratch).unwrap(), RowCell::Value(&[7]));
        assert_eq!(row.cell(2, &mut scratch).unwrap(), RowCell::Null);
        assert_eq!(row.cell(3, &mut scratch).unwrap(), RowCell::Missing);
        assert_eq!(encodes.load(Ordering::Relaxed), 0);
        let first = value.try_as_bytes().unwrap().as_ptr();
        assert_eq!(value.as_bytes(), &[7]);
        assert_eq!(value.as_bytes().as_ptr(), first);
        let bytes = value.try_into_bytes().unwrap();
        assert_eq!(bytes.as_ptr(), first);
        assert_eq!(encodes.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn test_column_row_encoding_errors_are_not_empty_values() {
        let block = Arc::new(TestBlock {
            encodes: Arc::new(AtomicUsize::new(0)),
        });
        let value = RowValue::from_columns(block, usize::MAX, 1);
        value.try_as_bytes().unwrap_err();
        value.try_into_bytes().unwrap_err();
    }

    struct WrappedRow {
        source: Arc<TestBlock>,
        inline_value: u8,
    }

    impl RowBlock for WrappedRow {
        fn column_source(&self) -> Option<&dyn RowBlock> {
            Some(self.source.as_ref())
        }

        fn cell<'a>(
            &'a self,
            row: usize,
            column_id: i64,
            scratch: &'a mut Vec<u8>,
        ) -> Result<RowCell<'a>> {
            match column_id {
                4 => Ok(RowCell::Value(std::slice::from_ref(&self.inline_value))),
                5 => Ok(RowCell::Value(&[])),
                _ => self.source.cell(row, column_id, scratch),
            }
        }

        fn encode_row(&self, _: usize, _: &mut Vec<u8>) -> Result<()> {
            panic!("cell reads must not encode rows")
        }
    }

    #[test]
    fn test_column_rows_share_backing_and_keep_individual_inline_values() {
        let source = Arc::new(TestBlock {
            encodes: Arc::new(AtomicUsize::new(0)),
        });
        let wrap = |index| {
            let RowValue::Columns(row) = RowValue::from_columns(
                Arc::new(WrappedRow {
                    source: source.clone(),
                    inline_value: 30 + index as u8,
                }),
                index,
                1,
            ) else {
                unreachable!()
            };
            row
        };
        let rows = [wrap(3), wrap(1)];
        let RowValue::Columns(direct) = RowValue::from_columns(source, 1, 1) else {
            unreachable!()
        };
        let other = Arc::new(TestBlock {
            encodes: Arc::new(AtomicUsize::new(0)),
        });
        let RowValue::Columns(foreign) = RowValue::from_columns(other, 1, 1) else {
            unreachable!()
        };
        assert!(rows[0].shares_source(&rows[1]));
        assert!(rows[0].shares_source(&direct));
        assert!(!rows[0].shares_source(&foreign));

        std::thread::scope(|scope| {
            for row in &rows {
                scope.spawn(move || {
                    let mut scratch = Vec::new();
                    let id = row.row_index as u8;
                    assert_eq!(row.cell(1, &mut scratch).unwrap(), RowCell::Value(&[id]));
                    assert_eq!(row.cell(2, &mut scratch).unwrap(), RowCell::Null);
                    assert_eq!(row.cell(3, &mut scratch).unwrap(), RowCell::Missing);
                    assert_eq!(
                        row.cell(4, &mut scratch).unwrap(),
                        RowCell::Value(&[30 + id])
                    );
                    assert_eq!(row.cell(5, &mut scratch).unwrap(), RowCell::Value(&[]));
                });
            }
        });
    }
}
