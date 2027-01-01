// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use api_version::KvFormat;
use async_trait::async_trait;
use kvproto::coprocessor::KeyRange;
use rand::{Rng, SeedableRng, rngs::StdRng};
use tidb_query_common::{
    Result,
    storage::{
        IntervalRange, Range, Storage,
        scanner::{RangesScanner, RangesScannerOptions, ScanRescheduleOptions},
    },
};
use tidb_query_datatype::{
    codec::{batch::LazyBatchColumnVec, datum},
    expr::EvalContext,
};
use tikv_util::yatp_pool::YatpDispatchContext;
use tipb::{ColumnInfo, FieldType};

use crate::{
    interface::*,
    runner::{BATCH_INITIAL_SIZE, BATCH_MAX_SIZE},
    util::columnar_scanner::ColumnarScanner,
};

/// Common interfaces for table scan and index scan implementations.
pub trait ScanExecutorImpl: Send {
    /// Gets the schema.
    fn schema(&self) -> &[FieldType];

    /// Gets a mutable reference of the executor context.
    fn mut_context(&mut self) -> &mut EvalContext;

    fn build_column_vec(&self, scan_rows: usize) -> LazyBatchColumnVec;

    /// Accepts a key value pair and fills the column vector.
    ///
    /// The column vector does not need to be regular when there are errors
    /// during this process. However if there is no error, the column vector
    /// must be regular.
    fn process_kv_pair(
        &mut self,
        key: &[u8],
        value: &[u8],
        columns: &mut LazyBatchColumnVec,
        commit_ts: Option<u64>,
    ) -> Result<()>;
}

/// A shared executor implementation for both table scan and index scan.
/// Implementation differences between table scan and index scan are further
/// given via `ScanExecutorImpl`.
pub struct ScanExecutor<S: Storage, I: ScanExecutorImpl, F> {
    /// The internal scanning implementation.
    imp: I,

    /// The scanner that scans over ranges.
    scanner: RangesScanner<S, F>,
    skip_scan: Option<SkipScan>,

    /// A flag indicating whether this executor is ended. When table is drained
    /// or there was an error scanning the table, this flag will be set to
    /// `true` and `next_batch` should be never called again.
    is_ended: bool,

    paging_drain: Option<Arc<AtomicBool>>,

    /// The columnar scanner that scans over column storage.
    columnar_scanner: Option<ColumnarScanner>,

    /// The row sampler of an Analyze request. It is `None` unless the
    /// request samples rows for NDV. Without it, no row is skipped.
    ///
    /// With it, `fill_column_vec` skips a visible row with probability
    /// `1 - keep_rate` before `process_kv_pair` fills the column vectors.
    row_sampler: Option<RowSampler>,

    batch_limit: BatchLimit,
}

/// Limits batches by the time they take, on threads that other kinds of work
/// need too.
///
/// What reads the rows of a batch processes all of them without a check, so
/// expensive rows need small batches. The scan is the one place that all rows
/// come from.
#[derive(Default)]
struct BatchLimit {
    max_rows: usize,
    last_rows: usize,
    /// The longest time that the last batch kept a thread, from asking for it
    /// until this task asks a scan for the next one.
    longest_ns: Arc<AtomicU64>,
}

impl BatchLimit {
    /// Returns how many rows to read when asked for `scan_rows`.
    fn next(&mut self, scan_rows: usize) -> usize {
        let Some(max_slice) = YatpDispatchContext::record_holds(&self.longest_ns) else {
            return scan_rows;
        };
        let longest = Duration::from_nanos(self.longest_ns.swap(0, Ordering::Relaxed));
        let slices = longest.as_secs_f64() / max_slice.as_secs_f64();
        if self.last_rows == 0 {
            self.max_rows = BATCH_INITIAL_SIZE;
        } else if slices < 1.5 {
            // A check inside a scan ends a poll a bit after its slice.
            self.max_rows = self.max_rows.max(self.last_rows * 2).min(BATCH_MAX_SIZE);
        } else if slices > 3.0 {
            self.max_rows = (self.last_rows / 2).max(1);
        }
        self.last_rows = scan_rows.min(self.max_rows);
        self.last_rows
    }
}

struct RowSampler {
    /// The probability that a visible row is kept.
    keep_rate: f64,
    rng: StdRng,
}

/// Describes which part of a physical index key or common handle to skip.
#[derive(Clone, Copy)]
pub struct SkipScan {
    key_offset: usize,
    prefix_columns: usize,
    split_null: bool,
}

impl SkipScan {
    /// Validates the protocol prefix count against the physical key columns.
    pub fn new(
        descriptor: &tipb::SkipScan,
        key_offset: usize,
        key_columns: usize,
        split_null: bool,
    ) -> Result<Self> {
        let prefix_columns = descriptor.get_prefix_column_count() as usize;
        if prefix_columns == 0 || prefix_columns > key_columns {
            return Err(other_err!(
                "Skip scan prefix column count {} must be in 1..={}",
                prefix_columns,
                key_columns
            ));
        }
        Ok(Self {
            key_offset,
            prefix_columns,
            split_null: split_null && prefix_columns < key_columns,
        })
    }

    fn prefix_len(&self, key: &[u8]) -> Result<usize> {
        let mut rest = key
            .get(self.key_offset..)
            .ok_or_else(|| other_err!("Skip scan key is shorter than its header"))?;
        for _ in 0..self.prefix_columns {
            (_, rest) = datum::split_datum(rest, false)?;
        }
        let null_suffix = self.split_null && rest.first() == Some(&datum::NIL_FLAG);
        Ok(key.len() - rest.len() + usize::from(null_suffix))
    }
}

pub struct ScanExecutorOptions<S, I> {
    pub imp: I,
    pub storage: S,
    pub key_ranges: Vec<KeyRange>,
    pub is_backward: bool,
    pub is_key_only: bool,
    pub accept_prefix_next_point: bool,
    pub load_commit_ts: bool,
    pub reschedule: ScanRescheduleOptions,
    pub skip_scan: Option<SkipScan>,
}

impl<S: Storage, I: ScanExecutorImpl, F: KvFormat> ScanExecutor<S, I, F> {
    pub fn new(
        ScanExecutorOptions {
            imp,
            storage,
            mut key_ranges,
            is_backward,
            is_key_only,
            accept_prefix_next_point,
            load_commit_ts,
            reschedule,
            skip_scan,
        }: ScanExecutorOptions<S, I>,
        columnar_scanner: Option<ColumnarScanner>,
    ) -> Result<Self> {
        tidb_query_datatype::codec::table::check_table_ranges::<F>(&key_ranges)?;
        if skip_scan.is_some()
            && key_ranges
                .windows(2)
                .any(|pair| pair[0].get_end() > pair[1].get_start())
        {
            return Err(other_err!("Skip scan requires sorted, disjoint ranges"));
        }
        if is_backward {
            key_ranges.reverse();
        }
        let task_end = skip_scan.map(|_| {
            key_ranges.last().map_or_else(Vec::new, |range| {
                if is_backward {
                    range.get_start().to_vec()
                } else {
                    range.get_end().to_vec()
                }
            })
        });
        let mut scanner = RangesScanner::new(RangesScannerOptions {
            storage,
            ranges: key_ranges
                .into_iter()
                .map(|r| Range::from_pb_range(r, accept_prefix_next_point && skip_scan.is_none()))
                .collect(),
            scan_backward_in_range: is_backward,
            is_key_only,
            load_commit_ts,
            reschedule,
        });
        if let Some(task_end) = task_end {
            scanner = scanner.with_skip_scan(task_end);
        }
        Ok(Self {
            imp,
            scanner,
            skip_scan,
            columnar_scanner,
            is_ended: false,
            paging_drain: None,
            row_sampler: None,
            batch_limit: BatchLimit::default(),
        })
    }

    pub fn attach_paging_drain(&mut self, paging_drain: Option<Arc<AtomicBool>>) {
        debug_assert!(paging_drain.is_none() || self.columnar_scanner.is_none());
        self.paging_drain = paging_drain;
    }

    pub fn sample_rows(&mut self, keep_rate: f64) -> Result<()> {
        if self.skip_scan.is_some() {
            return Err(other_err!("Skip scan is incompatible with row sampling"));
        }
        self.row_sampler = Some(RowSampler {
            keep_rate,
            rng: StdRng::from_entropy(),
        });
        Ok(())
    }

    /// Fills a column vector and returns whether or not all ranges are drained.
    ///
    /// The columns are ensured to be regular even if there are errors during
    /// the process.
    async fn fill_column_vec(
        &mut self,
        scan_rows: usize,
        columns: &mut LazyBatchColumnVec,
    ) -> Result<bool> {
        assert!(scan_rows > 0);

        for i in 0..scan_rows {
            let some_row = self.scanner.next_opt(i == scan_rows - 1).await?;
            if let Some(row) = some_row {
                if let Some(skip) = &self.skip_scan {
                    self.scanner.skip_prefix(&row, skip.prefix_len(row.key())?);
                }
                // Retrieved one row from point range or non-point range.
                if let Some(sampler) = &mut self.row_sampler {
                    if sampler.rng.gen_range(0.0..1.0) >= sampler.keep_rate {
                        continue;
                    }
                }

                if let Err(e) =
                    self.imp
                        .process_kv_pair(row.key(), row.value(), columns, row.commit_ts())
                {
                    // When there are errors in `process_kv_pair`, columns' length may not be
                    // identical. For example, the filling process may be partially done so that
                    // first several columns have N rows while the rest have N-1 rows. Since we do
                    // not immediately fail when there are errors, these irregular columns may
                    // further cause future executors to panic. So let's truncate these columns to
                    // make they all have N-1 rows in that case.
                    columns.truncate_into_equal_length();
                    return Err(e);
                }
            } else {
                // Drained
                return Ok(true);
            }
        }

        // Not drained
        Ok(false)
    }
}

/// Extracts `FieldType` from `ColumnInfo`.
// TODO: Embed FieldType in ColumnInfo directly in Cop DAG v2 to remove this
// function.
pub fn field_type_from_column_info(ci: &ColumnInfo) -> FieldType {
    let mut field_type = FieldType::default();
    field_type.set_tp(ci.get_tp());
    field_type.set_flag(ci.get_flag() as u32); // FIXME: This `as u32` is really awful.
    field_type.set_flen(ci.get_column_len());
    field_type.set_decimal(ci.get_decimal());
    field_type.set_collate(ci.get_collation());
    field_type.set_elems(protobuf::RepeatedField::from(ci.get_elems()));
    // Note: Charset is not provided in column info.
    field_type
}

/// Checks whether the given columns info are supported.
pub fn check_columns_info_supported(columns_info: &[ColumnInfo]) -> Result<()> {
    use std::convert::TryFrom;

    use tidb_query_datatype::{EvalType, FieldTypeAccessor};

    for column in columns_info {
        if column.get_pk_handle() {
            box_try!(EvalType::try_from(column.as_accessor().tp()));
        }
    }
    Ok(())
}

#[async_trait]
impl<S: Storage, I: ScanExecutorImpl, F: KvFormat> BatchExecutor for ScanExecutor<S, I, F> {
    type StorageStats = S::Statistics;

    #[inline]
    fn schema(&self) -> &[FieldType] {
        self.imp.schema()
    }

    #[inline]
    fn intermediate_schema(&self, index: usize) -> Result<&[FieldType]> {
        Err(other_err!(
            "The intermediate schema is not found until root executor, index: {}",
            index
        ))
    }

    #[inline]
    fn consume_and_fill_intermediate_results(
        &mut self,
        _results: &mut [Vec<BatchExecuteResult>],
    ) -> Result<()> {
        // Do nothing.
        Ok(())
    }

    #[inline]
    async fn next_batch(&mut self, scan_rows: usize) -> BatchExecuteResult {
        assert!(!self.is_ended);
        assert!(scan_rows > 0);

        if self
            .paging_drain
            .as_ref()
            .is_some_and(|drain| drain.load(Ordering::Relaxed))
        {
            // The runner requested a page break after consuming a batch. Let
            // the parent flush its state without moving the scan checkpoint.
            self.is_ended = true;
            return BatchExecuteResult {
                physical_columns: self.imp.build_column_vec(0),
                logical_rows: Vec::new(),
                is_drained: Ok(BatchExecIsDrain::PagingDrain),
                warnings: self.imp.mut_context().take_warnings(),
            };
        }

        let scan_rows = self.batch_limit.next(scan_rows);
        let (logical_columns, is_drained) =
            if let Some(columnar_scanner) = self.columnar_scanner.as_mut() {
                columnar_scanner.scan(scan_rows).await
            } else {
                let mut logical_columns = self.imp.build_column_vec(scan_rows);
                let is_drained = self.fill_column_vec(scan_rows, &mut logical_columns).await;
                (logical_columns, is_drained)
            };

        logical_columns.assert_columns_equal_length();
        let logical_rows = (0..logical_columns.rows_len()).collect();

        // TODO
        // If `is_drained.is_err()`, it means that there is an error after
        // *successfully* retrieving these rows. After that, if we only consumes
        // some of the rows (TopN / Limit), we should ignore this error.

        let is_drained = match is_drained {
            // Note: `self.is_ended` is only used for assertion purpose.
            Err(e) => {
                self.is_ended = true;
                Err(e)
            }
            Ok(true) => {
                self.is_ended = true;
                Ok(BatchExecIsDrain::Drain)
            }
            Ok(false) => Ok(BatchExecIsDrain::Remain),
        };

        BatchExecuteResult {
            physical_columns: logical_columns,
            logical_rows,
            is_drained,
            warnings: self.imp.mut_context().take_warnings(),
        }
    }

    #[inline]
    fn collect_exec_stats(&mut self, dest: &mut ExecuteStats) {
        self.scanner
            .collect_scanned_rows_per_range(&mut dest.scanned_rows_per_range);
    }

    #[inline]
    fn peek_scanned_bytes_sum(&self) -> usize {
        self.scanner.peek_scanned_bytes_sum()
    }

    #[inline]
    fn collect_storage_stats(&mut self, dest: &mut Self::StorageStats) {
        self.scanner.collect_storage_stats(dest);
    }

    #[inline]
    fn take_scanned_range(&mut self) -> IntervalRange {
        if let Some(columnar_scanner) = self.columnar_scanner.as_mut() {
            return columnar_scanner.take_scanned_range();
        }
        // TODO: check if there is a better way to reuse this method impl.
        self.scanner.take_scanned_range()
    }

    #[inline]
    fn can_be_cached(&self) -> bool {
        // Columnar scans do not track uncacheable locks or newer MVCC versions.
        // The unused row scanner cannot provide that evidence for them.
        // The cache key omits the read timestamp. Skip scans can miss newer
        // writes that would otherwise prevent reuse at a later timestamp.
        self.columnar_scanner.is_none() && self.skip_scan.is_none() && self.scanner.can_be_cached()
    }
}

#[cfg(test)]
mod tests {
    use std::thread;

    use api_version::ApiV1;
    use futures::channel::oneshot;
    use tidb_query_common::storage::test_fixture::FixtureStorage;
    use tidb_query_datatype::{FieldTypeAccessor, FieldTypeTp, codec::table, expr::EvalConfig};
    use tikv_util::yatp_pool::{TaskMetadata, Turns};
    use tipb::TableScan;
    use tokio::{runtime::Builder, task::yield_now};

    use super::*;
    use crate::BatchTableScanExecutor;

    type TestScan = BatchTableScanExecutor<FixtureStorage, ApiV1>;

    fn new_scan() -> TestScan {
        let mut handle = ColumnInfo::default();
        handle.as_mut_accessor().set_tp(FieldTypeTp::LongLong);
        handle.set_pk_handle(true);
        let mut scan = TableScan::default();
        scan.set_columns(vec![handle].into());
        let mut range = KeyRange::default();
        range.set_start(table::encode_row_key(1, 0));
        range.set_end(table::encode_row_key(1, i64::MAX));
        let rows: Vec<_> = (0..20000)
            .map(|id| (table::encode_row_key(1, id), vec![]))
            .collect();
        BatchTableScanExecutor::new(
            FixtureStorage::from(rows),
            Arc::new(EvalConfig::default()),
            scan,
            vec![range],
            None,
            false,
            ScanRescheduleOptions::default(),
        )
        .unwrap()
    }

    /// Asks for 1024 rows and returns how many came.
    async fn next(scan: &mut TestScan) -> usize {
        let batch = scan.next_batch(BATCH_MAX_SIZE).await;
        batch.is_drained.unwrap();
        batch.logical_rows.len()
    }

    #[test]
    fn test_costly_rows_get_small_batches_on_shared_threads() {
        let runtime = Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap();
        let handle = runtime.handle().clone();
        let turns = Turns::new(
            1,
            None,
            Arc::new(move |task| {
                handle.spawn(task);
            }),
        );
        let metadata = TaskMetadata {
            keyspace_id: 0,
            fair_cpu_admission: None,
        };
        let us = Duration::from_micros;

        // 32 rows take 1.6 ms, more than three slices. What reads them can
        // give up the thread before it asks for more.
        for yields in [false, true] {
            let (tx, rx) = oneshot::channel();
            turns.spawn(metadata, 1, None, async move {
                let (mut scan, mut sizes) = (new_scan(), vec![]);
                for _ in 0..12 {
                    let rows = next(&mut scan).await;
                    sizes.push(rows);
                    thread::sleep(us(50) * rows as u32);
                    if yields {
                        yield_now().await;
                    }
                }
                tx.send(sizes).unwrap();
            });
            let sizes = runtime.block_on(rx).unwrap();
            assert_eq!(sizes[..2], [32, 16]);
            assert!(sizes.iter().all(|&rows| rows <= 32), "{:?}", sizes);
        }

        // Every row takes four slices.
        let (tx, rx) = oneshot::channel();
        turns.spawn(metadata, 1, None, async move {
            let (mut scan, mut sizes) = (new_scan(), vec![]);
            for _ in 0..8 {
                let rows = next(&mut scan).await;
                sizes.push(rows);
                thread::sleep(us(1200) * rows as u32);
            }
            tx.send(sizes).unwrap();
        });
        assert_eq!(runtime.block_on(rx).unwrap(), [32, 16, 8, 4, 2, 1, 1, 1]);

        // Of two scans in a request, only the one whose rows are costly gets
        // small batches.
        let (tx, rx) = oneshot::channel();
        turns.spawn(metadata, 1, None, async move {
            let (mut costly, mut cheap) = (new_scan(), new_scan());
            let (mut costly_sizes, mut most_cheap) = (vec![], 0);
            for _ in 0..12 {
                let rows = next(&mut costly).await;
                costly_sizes.push(rows);
                thread::sleep(us(50) * rows as u32);
                most_cheap = most_cheap.max(next(&mut cheap).await);
            }
            tx.send((costly_sizes, most_cheap)).unwrap();
        });
        let (costly, most_cheap) = runtime.block_on(rx).unwrap();
        assert_eq!(costly[..2], [32, 16]);
        assert!(costly.iter().all(|&rows| rows <= 32), "{:?}", costly);
        assert!(most_cheap > 32, "{}", most_cheap);

        // A scan never reads more than it is asked for, and reads all of that
        // on threads of its own.
        let (tx, rx) = oneshot::channel();
        turns.spawn(metadata, 1, None, async move {
            let batch = new_scan().next_batch(5).await;
            tx.send(batch.logical_rows.len()).unwrap();
        });
        assert_eq!(runtime.block_on(rx).unwrap(), 5);
        assert_eq!(runtime.block_on(next(&mut new_scan())), 1024);
    }
}
