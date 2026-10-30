// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::sync::Arc;

use api_version::KvFormat;
use async_trait::async_trait;
use kvproto::coprocessor::KeyRange;
use rand::{Rng, SeedableRng, rngs::StdRng};
use tidb_query_common::{
    Result,
    storage::{
        IntervalRange, Range, RowValue, Storage,
        scanner::{IndexedKvPair, RangesScanner, RangesScannerOptions, ScanRescheduleOptions},
    },
};
use tidb_query_datatype::{codec::batch::LazyBatchColumnVec, expr::EvalContext};
use tipb::{ColumnInfo, FieldType};

use crate::{interface::*, util::columnar_scanner::ColumnarScanner};

/// Common interfaces for table scan and index scan implementations.
pub trait ScanExecutorImpl: Send {
    /// Number of deduplicated stored columns read through row views, or
    /// `None` when this executor requires byte values.
    fn row_value_column_count(&self) -> Option<usize> {
        None
    }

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

    /// Fills a batch in input order. On error, retains the complete successful
    /// prefix and leaves every output column at the same length.
    fn process_kv_batch(
        &mut self,
        rows: &[IndexedKvPair],
        columns: &mut LazyBatchColumnVec,
    ) -> Result<()> {
        for row in rows {
            if let Err(err) = self.process_kv_pair(
                row.key(),
                row.row_val().try_as_bytes()?,
                columns,
                row.commit_ts(),
            ) {
                columns.truncate_into_equal_length();
                return Err(err);
            }
        }
        Ok(())
    }
}

/// A shared executor implementation for both table scan and index scan.
/// Implementation differences between table scan and index scan are further
/// given via `ScanExecutorImpl`.
pub struct ScanExecutor<S: Storage, I: ScanExecutorImpl, F> {
    /// The internal scanning implementation.
    imp: I,

    /// The scanner that scans over ranges.
    scanner: RangesScanner<S, F>,

    /// A flag indicating whether this executor is ended. When table is drained
    /// or there was an error scanning the table, this flag will be set to
    /// `true` and `next_batch` should be never called again.
    is_ended: bool,

    /// The columnar scanner that scans over column storage.
    columnar_scanner: Option<ColumnarScanner>,

    scan_limiter: Option<Arc<dyn ScanLimiter>>,

    /// The row sampler of an Analyze request. It is `None` unless the
    /// request samples rows for NDV. Without it, no row is skipped.
    ///
    /// With it, `fill_column_vec` skips a visible row with probability
    /// `1 - keep_rate` before `process_kv_pair` fills the column vectors.
    row_sampler: Option<RowSampler>,
}

struct RowSampler {
    /// The probability that a visible row is kept.
    keep_rate: f64,
    rng: StdRng,
}

pub struct ScanExecutorOptions<S, I> {
    pub imp: I,
    pub storage: S,
    pub key_ranges: Vec<KeyRange>,
    pub is_backward: bool,
    pub is_key_only: bool,
    pub accept_prefix_next_point: bool,
    pub load_commit_ts: bool,
    /// Optional limiter applied after each scanned batch.
    pub scan_limiter: Option<Arc<dyn ScanLimiter>>,
    pub reschedule: ScanRescheduleOptions,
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
            scan_limiter,
            reschedule,
        }: ScanExecutorOptions<S, I>,
        columnar_scanner: Option<ColumnarScanner>,
    ) -> Result<Self> {
        tidb_query_datatype::codec::table::check_table_ranges::<F>(&key_ranges)?;
        if is_backward {
            key_ranges.reverse();
        }
        let mut scanner = RangesScanner::new(RangesScannerOptions {
            storage,
            ranges: key_ranges
                .into_iter()
                .map(|r| Range::from_pb_range(r, accept_prefix_next_point))
                .collect(),
            scan_backward_in_range: is_backward,
            is_key_only,
            load_commit_ts,
            reschedule,
        });
        scanner.set_row_value_column_count(imp.row_value_column_count());
        Ok(Self {
            imp,
            scanner,
            columnar_scanner,
            is_ended: false,
            scan_limiter,
            row_sampler: None,
        })
    }

    pub fn sample_rows(&mut self, keep_rate: f64) {
        self.row_sampler = Some(RowSampler {
            keep_rate,
            rng: StdRng::from_entropy(),
        });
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

        let mut batch_bytes = 0usize;
        let batch_rows = self.imp.row_value_column_count().is_some();
        let row_batch_size = self
            .scanner
            .decode_batch_size()
            .unwrap_or(scan_rows)
            .min(scan_rows);
        let mut rows = Vec::new();
        let mut outcome = Ok(false);
        for i in 0..scan_rows {
            let some_row = match self.scanner.next_opt(i == scan_rows - 1).await {
                Ok(row) => row,
                Err(err) => {
                    if !batch_rows {
                        return Err(err.into());
                    }
                    outcome = Err(err.into());
                    break;
                }
            };
            if let Some(row) = some_row {
                // Retrieved one row from point range or non-point range.
                batch_bytes = batch_bytes.saturating_add(row.key().len() + row.row_val().len());
                if let Some(sampler) = &mut self.row_sampler {
                    if sampler.rng.gen_range(0.0..1.0) >= sampler.keep_rate {
                        continue;
                    }
                }

                if batch_rows && matches!(row.row_val(), RowValue::Columns(_)) {
                    if rows.capacity() == 0 {
                        rows.reserve(row_batch_size);
                    }
                    rows.push(row);
                    if rows.len() == row_batch_size {
                        if let Err(err) = self.process_row_batch(&mut rows, columns).await {
                            outcome = Err(err);
                            break;
                        }
                    }
                    continue;
                }
                if !rows.is_empty() {
                    if let Err(err) = self.process_row_batch(&mut rows, columns).await {
                        outcome = Err(err);
                        break;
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
                    outcome = Err(e);
                    break;
                }
            } else {
                outcome = Ok(true);
                break;
            }
        }

        if !rows.is_empty() {
            // Preserve rows obtained before a storage error. A decode failure
            // in that prefix takes precedence over the later storage error.
            if let Err(err) = self.process_row_batch(&mut rows, columns).await {
                outcome = Err(err);
            }
        }
        Self::apply_scan_limiter(self.scan_limiter.clone(), batch_bytes).await?;
        outcome
    }

    async fn process_row_batch(
        &mut self,
        rows: &mut Vec<IndexedKvPair>,
        columns: &mut LazyBatchColumnVec,
    ) -> Result<()> {
        let result = self.imp.process_kv_batch(rows, columns);
        rows.clear();
        self.scanner.check_reschedule_after_decode().await;
        result
    }

    async fn apply_scan_limiter(
        scan_limiter: Option<Arc<dyn ScanLimiter>>,
        batch_bytes: usize,
    ) -> Result<()> {
        if let Some(limiter) = scan_limiter {
            limiter.on_batch(batch_bytes).await?;
        }
        Ok(())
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

        let (logical_columns, is_drained) =
            if let Some(columnar_scanner) = self.columnar_scanner.as_mut() {
                // TODO: columnar scans are not rate-limited yet.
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
        self.columnar_scanner.is_none() && self.scanner.can_be_cached()
    }
}
