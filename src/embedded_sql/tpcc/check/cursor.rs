// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Bounded forward-only scans for one codec-owned TPCC row or index range.

use std::convert::TryFrom;

use txn_types::Key;

use crate::{
    embedded_sql::{
        error::{Error, Result},
        executor::ExecutionTransaction,
        types::CheckErrorKind,
    },
    storage::{
        local_txn::ScanRequest,
        table_group_codec::{KeyOwnerKind, KeyRange, MAX_RAW_KEY_BYTES, TableGroupKeyCodec},
    },
};

pub(super) struct EncodedRow {
    pub(super) encoded_handle: Vec<u8>,
    pub(super) value: Vec<u8>,
}

pub(super) struct EncodedIndexEntry {
    pub(super) encoded_suffix: Vec<u8>,
    pub(super) value: Vec<u8>,
}

#[derive(Clone, Copy)]
enum ExpectedOwner {
    Row,
    SecondaryIndex { index_id: u64 },
}

struct EncodedEntry {
    encoded_suffix: Vec<u8>,
    value: Vec<u8>,
}

struct BoundedCursor {
    codec: TableGroupKeyCodec,
    table_id: u64,
    partition_id: u64,
    expected_owner: ExpectedOwner,
    next_key: Key,
    end_key: Key,
    page_keys: usize,
    page_bytes: u64,
    done: bool,
}

impl BoundedCursor {
    fn new(
        codec: TableGroupKeyCodec,
        table_id: u64,
        partition_id: u64,
        expected_owner: ExpectedOwner,
        range: KeyRange,
        page_keys: usize,
        page_bytes: u64,
    ) -> Result<Self> {
        let (next_key, end_key) = range.into_bounds();
        if page_keys == 0
            || page_bytes == 0
            || next_key.to_raw().map_err(|_| corrupt_row())?
                >= end_key.to_raw().map_err(|_| corrupt_row())?
        {
            return Err(invalid_result());
        }
        Ok(Self {
            codec,
            table_id,
            partition_id,
            expected_owner,
            next_key,
            end_key,
            page_keys,
            page_bytes,
            done: false,
        })
    }

    async fn next_page(
        &mut self,
        transaction: &mut dyn ExecutionTransaction,
    ) -> Result<Option<Vec<EncodedEntry>>> {
        if self.done {
            return Ok(None);
        }

        let request_start = self.next_key.to_raw().map_err(|_| corrupt_row())?;
        let range_end = self.end_key.to_raw().map_err(|_| corrupt_row())?;
        let rows = transaction
            .scan(ScanRequest {
                start_key: self.next_key.clone(),
                end_key: self.end_key.clone(),
                limit: self.page_keys,
                reverse: false,
            })
            .await?;
        if rows.len() > self.page_keys {
            return Err(resource_limit());
        }
        if rows.is_empty() {
            self.done = true;
            return Ok(None);
        }

        let row_count = rows.len();
        let mut page_size = 0_u64;
        let mut previous_key: Option<Vec<u8>> = None;
        let mut page = Vec::with_capacity(row_count);
        for (raw_key, value) in rows {
            let encoded_key_bytes = tikv_util::codec::bytes::max_encoded_bytes_size(raw_key.len());
            let row_bytes = encoded_key_bytes
                .checked_add(value.len())
                .ok_or_else(resource_limit)?;
            page_size = page_size
                .checked_add(u64::try_from(row_bytes).map_err(|_| resource_limit())?)
                .ok_or_else(resource_limit)?;
            if page_size > self.page_bytes
                || raw_key < request_start
                || raw_key >= range_end
                || previous_key
                    .as_ref()
                    .is_some_and(|previous| previous >= &raw_key)
            {
                return Err(if page_size > self.page_bytes {
                    resource_limit()
                } else {
                    corrupt_row()
                });
            }

            let owner = self
                .codec
                .decode_owner(&Key::from_raw(&raw_key))
                .map_err(|_| corrupt_row())?;
            let encoded_suffix = match (self.expected_owner, owner.into_kind()) {
                (
                    ExpectedOwner::Row,
                    KeyOwnerKind::Row {
                        table_id,
                        partition_id,
                        encoded_handle,
                    },
                ) if table_id == self.table_id && partition_id == self.partition_id => {
                    encoded_handle
                }
                (
                    ExpectedOwner::SecondaryIndex { index_id },
                    KeyOwnerKind::SecondaryIndex {
                        table_id,
                        partition_id,
                        index_id: actual_index_id,
                        encoded_values_and_handle,
                    },
                ) if table_id == self.table_id
                    && partition_id == self.partition_id
                    && actual_index_id == index_id =>
                {
                    encoded_values_and_handle
                }
                _ => return Err(corrupt_row()),
            };
            previous_key = Some(raw_key);
            page.push(EncodedEntry {
                encoded_suffix,
                value,
            });
        }

        if row_count < self.page_keys {
            self.done = true;
        } else {
            let mut continuation = previous_key.ok_or_else(corrupt_row)?;
            if continuation.len() >= MAX_RAW_KEY_BYTES {
                return Err(resource_limit());
            }
            continuation.push(0);
            if continuation <= request_start {
                return Err(corrupt_row());
            }
            if continuation >= range_end {
                self.done = true;
            } else {
                self.next_key = Key::from_raw(&continuation);
            }
        }
        Ok(Some(page))
    }
}

pub(super) struct ScanCursor {
    inner: BoundedCursor,
}

impl ScanCursor {
    pub(super) fn new(
        codec: TableGroupKeyCodec,
        table_id: u64,
        partition_id: u64,
        range: KeyRange,
        page_keys: usize,
        page_bytes: u64,
    ) -> Result<Self> {
        Ok(Self {
            inner: BoundedCursor::new(
                codec,
                table_id,
                partition_id,
                ExpectedOwner::Row,
                range,
                page_keys,
                page_bytes,
            )?,
        })
    }

    pub(super) async fn next_page(
        &mut self,
        transaction: &mut dyn ExecutionTransaction,
    ) -> Result<Option<Vec<EncodedRow>>> {
        Ok(self.inner.next_page(transaction).await?.map(|page| {
            page.into_iter()
                .map(|entry| EncodedRow {
                    encoded_handle: entry.encoded_suffix,
                    value: entry.value,
                })
                .collect()
        }))
    }
}

pub(super) struct IndexCursor {
    inner: BoundedCursor,
}

impl IndexCursor {
    pub(super) fn new(
        codec: TableGroupKeyCodec,
        table_id: u64,
        partition_id: u64,
        index_id: u64,
        range: KeyRange,
        page_keys: usize,
        page_bytes: u64,
    ) -> Result<Self> {
        Ok(Self {
            inner: BoundedCursor::new(
                codec,
                table_id,
                partition_id,
                ExpectedOwner::SecondaryIndex { index_id },
                range,
                page_keys,
                page_bytes,
            )?,
        })
    }

    pub(super) async fn next_page(
        &mut self,
        transaction: &mut dyn ExecutionTransaction,
    ) -> Result<Option<Vec<EncodedIndexEntry>>> {
        Ok(self.inner.next_page(transaction).await?.map(|page| {
            page.into_iter()
                .map(|entry| EncodedIndexEntry {
                    encoded_suffix: entry.encoded_suffix,
                    value: entry.value,
                })
                .collect()
        }))
    }
}

fn corrupt_row() -> Error {
    Error::Check {
        kind: CheckErrorKind::CorruptRow,
    }
}

fn invalid_result() -> Error {
    Error::Check {
        kind: CheckErrorKind::InvalidResult,
    }
}

fn resource_limit() -> Error {
    Error::Check {
        kind: CheckErrorKind::ResourceLimit,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use futures::{executor::block_on, future::BoxFuture};
    use txn_types::{KvPair, TimeStamp};

    use super::*;
    use crate::{
        embedded_sql::executor::CommitEvidence,
        storage::{
            local_txn::PinnedTableGroup,
            table_group_codec::{ColumnDescriptor, ColumnType, Datum, encode_key_datums},
        },
    };

    struct FakeTransaction {
        group: PinnedTableGroup,
        pages: VecDeque<Vec<KvPair>>,
        requests: usize,
    }

    impl FakeTransaction {
        fn new(pages: Vec<Vec<KvPair>>) -> Self {
            Self {
                group: PinnedTableGroup::for_test(1, 1, 1, 1),
                pages: pages.into(),
                requests: 0,
            }
        }
    }

    impl ExecutionTransaction for FakeTransaction {
        fn start_ts(&self) -> TimeStamp {
            TimeStamp::new(1)
        }

        fn group(&self) -> &PinnedTableGroup {
            &self.group
        }

        fn validate_locality(&self) -> Result<()> {
            Ok(())
        }

        fn keyspace_id(&self) -> u32 {
            1
        }

        fn get(&mut self, _key: Key) -> BoxFuture<'_, Result<Option<Vec<u8>>>> {
            Box::pin(futures::future::ready(Ok(None)))
        }

        fn scan(&mut self, _request: ScanRequest) -> BoxFuture<'_, Result<Vec<KvPair>>> {
            self.requests += 1;
            Box::pin(futures::future::ready(Ok(self
                .pages
                .pop_front()
                .unwrap_or_default())))
        }

        fn acquire_pessimistic_locks(
            &mut self,
            _request: crate::storage::local_txn::PessimisticLockRequest,
        ) -> BoxFuture<'_, Result<crate::storage::local_txn::PessimisticLockBatchResult>> {
            Box::pin(futures::future::ready(Err(Error::RuntimeInvariant)))
        }

        fn put(&mut self, _key: Key, _value: Vec<u8>) -> Result<()> {
            Err(Error::RuntimeInvariant)
        }

        fn insert(&mut self, _key: Key, _value: Vec<u8>) -> Result<()> {
            Err(Error::RuntimeInvariant)
        }

        fn delete(&mut self, _key: Key) -> Result<()> {
            Err(Error::RuntimeInvariant)
        }

        fn commit(self: Box<Self>) -> BoxFuture<'static, Result<CommitEvidence>> {
            Box::pin(futures::future::ready(Ok(CommitEvidence::ReadOnly)))
        }

        fn rollback(self: Box<Self>) -> BoxFuture<'static, Result<()>> {
            Box::pin(futures::future::ready(Ok(())))
        }
    }

    fn codec() -> TableGroupKeyCodec {
        TableGroupKeyCodec::new(1, 1).unwrap()
    }

    fn row(id: i64, value_bytes: usize) -> KvPair {
        let column = ColumnDescriptor::new(1, ColumnType::int(), false).unwrap();
        let handle = encode_key_datums(&[column], &[Datum::Int(id)]).unwrap();
        (
            codec().row_key(2, 0, &handle).unwrap().to_raw().unwrap(),
            vec![0; value_bytes],
        )
    }

    fn cursor(page_keys: usize, page_bytes: u64) -> ScanCursor {
        ScanCursor::new(
            codec(),
            2,
            0,
            codec().row_table_range(2, 0).unwrap(),
            page_keys,
            page_bytes,
        )
        .unwrap()
    }

    #[test]
    fn cursor_advances_across_full_page_and_stops_after_final_page() {
        let mut transaction =
            FakeTransaction::new(vec![vec![row(1, 1), row(2, 1)], vec![row(3, 1)]]);
        let mut cursor = cursor(2, 1024);

        assert_eq!(
            block_on(cursor.next_page(&mut transaction))
                .unwrap()
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            block_on(cursor.next_page(&mut transaction))
                .unwrap()
                .unwrap()
                .len(),
            1
        );
        assert!(
            block_on(cursor.next_page(&mut transaction))
                .unwrap()
                .is_none()
        );
        assert_eq!(transaction.requests, 2);
    }

    #[test]
    fn cursor_rejects_repeated_out_of_range_foreign_and_oversized_pages() {
        let repeated = vec![row(1, 1), row(2, 1)];
        let mut transaction = FakeTransaction::new(vec![repeated.clone(), repeated]);
        let mut repeated_cursor = cursor(2, 1024);
        block_on(repeated_cursor.next_page(&mut transaction)).unwrap();
        assert!(matches!(
            block_on(repeated_cursor.next_page(&mut transaction)),
            Err(Error::Check {
                kind: CheckErrorKind::CorruptRow
            })
        ));

        let foreign = {
            let mut row = row(1, 1);
            let foreign_codec = TableGroupKeyCodec::new(1, 2).unwrap();
            row.0 = foreign_codec
                .row_key(2, 0, b"handle")
                .unwrap()
                .to_raw()
                .unwrap();
            row
        };
        let mut transaction = FakeTransaction::new(vec![vec![foreign]]);
        let mut foreign_cursor = cursor(2, 1024);
        assert!(matches!(
            block_on(foreign_cursor.next_page(&mut transaction)),
            Err(Error::Check {
                kind: CheckErrorKind::CorruptRow
            })
        ));

        let mut transaction = FakeTransaction::new(vec![vec![row(1, 1024)]]);
        let mut byte_cursor = cursor(2, 16);
        assert!(matches!(
            block_on(byte_cursor.next_page(&mut transaction)),
            Err(Error::Check {
                kind: CheckErrorKind::ResourceLimit
            })
        ));

        let mut transaction = FakeTransaction::new(vec![vec![row(1, 1), row(2, 1), row(3, 1)]]);
        let mut count_cursor = cursor(2, 1024);
        assert!(matches!(
            block_on(count_cursor.next_page(&mut transaction)),
            Err(Error::Check {
                kind: CheckErrorKind::ResourceLimit
            })
        ));
    }
}
