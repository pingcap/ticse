// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use tidb_query_common::execute_stats::{BatchExecType, ExecuteStats};
use tidb_query_datatype::codec::batch::LazyBatchColumnVec;
use tidb_query_executors::interface::{BatchExecIsDrain, BatchExecuteResult, BatchExecutor};
use tipb::FieldType;

use super::{DataFileMemoryBudget, DataFileMemoryReservation};
use crate::{
    ErrorKind, Result, ResultContext, Schemas,
    type_codec::arrow::{ArrowColumnBuilder, ArrowColumnCodec},
};

pub(super) struct ToArrowBatch {
    pub(super) record_batch: RecordBatch,
    pub(super) executor_stats: ExecuteStats,
    pub(super) arrow_memory_bytes: usize,
    pub(super) memory: Vec<DataFileMemoryReservation>,
}

/// Terminal adapter that pulls decoded coprocessor columns into Arrow batches.
///
/// One output batch may combine multiple executor batches. The adapter flushes
/// after reaching `max_record_batch_size_bytes` or draining the executor.
pub(super) struct ToArrow<E> {
    executor: E,
    cop_output_schema: Box<[FieldType]>,
    schemas: Arc<Schemas>,
    builder: ArrowRecordBatchBuilder,
    decode_batch_rows: usize,
    max_record_batch_size_bytes: usize,
    drained: bool,
    pending_executor_stats: ExecuteStats,
    memory_budget: DataFileMemoryBudget,
    memory: Vec<DataFileMemoryReservation>,
    reserved_memory_bytes: usize,
    current_memory_bytes: usize,
}

impl<E: BatchExecutor> ToArrow<E> {
    pub(super) fn new(
        executor: E,
        schemas: Arc<Schemas>,
        decode_batch_rows: usize,
        max_record_batch_size_bytes: usize,
        memory_budget: DataFileMemoryBudget,
    ) -> Result<Self> {
        if decode_batch_rows == 0 {
            return Err(ErrorKind::RawMessage(
                "ToArrow decode batch size must be positive".to_owned(),
            )
            .into());
        }
        if max_record_batch_size_bytes == 0 {
            return Err(ErrorKind::RawMessage(
                "ToArrow record batch size limit must be positive".to_owned(),
            )
            .into());
        }

        let cop_output_schema = executor.schema().to_vec().into_boxed_slice();
        schemas.validate_cop_output_schema(&cop_output_schema)?;
        let builder = ArrowRecordBatchBuilder::new(
            schemas.clone(),
            schemas.arrow_codecs(),
            decode_batch_rows,
        );
        Ok(Self {
            executor,
            cop_output_schema,
            schemas,
            builder,
            decode_batch_rows,
            max_record_batch_size_bytes,
            drained: false,
            pending_executor_stats: new_execute_stats(),
            memory_budget,
            memory: Vec::new(),
            reserved_memory_bytes: 0,
            current_memory_bytes: 0,
        })
    }

    pub(super) async fn next_record_batch(&mut self) -> Result<Option<ToArrowBatch>> {
        if self.drained {
            return Ok(None);
        }

        loop {
            let result = self.executor.next_batch(self.decode_batch_rows).await;
            self.collect_executor_stats();
            let BatchExecuteResult {
                physical_columns,
                logical_rows,
                warnings: _,
                is_drained,
            } = result;
            let status = match is_drained {
                Ok(status) => status,
                Err(err) => {
                    self.drained = true;
                    return Err(ErrorKind::RawMessage(
                        format_args!("failed to execute packed export scan: {err}").to_string(),
                    )
                    .into());
                }
            };
            if status == BatchExecIsDrain::PagingDrain {
                self.drained = true;
                return Err(ErrorKind::RawMessage(
                    "packed export scan unexpectedly stopped at a paging boundary".to_owned(),
                )
                .into());
            }

            if !logical_rows.is_empty() {
                self.builder.append_columns(
                    physical_columns,
                    &logical_rows,
                    &self.cop_output_schema,
                )?;
                self.reserve_builder_memory();
            }
            if status == BatchExecIsDrain::Drain {
                self.drained = true;
            }

            if !self.builder.is_empty()
                && (self.current_memory_bytes >= self.max_record_batch_size_bytes || self.drained)
            {
                return self.finish_record_batch().map(Some);
            }
            if self.drained {
                return Ok(None);
            }
        }
    }

    fn collect_executor_stats(&mut self) {
        let mut stats = new_execute_stats();
        self.executor.collect_exec_stats(&mut stats);
        merge_execute_stats(&mut self.pending_executor_stats, stats);
    }

    fn reserve_builder_memory(&mut self) {
        self.reserve_memory_bytes(self.builder.estimated_memory_bytes());
    }

    fn reserve_memory_bytes(&mut self, current_bytes: usize) {
        self.current_memory_bytes = current_bytes;
        if current_bytes <= self.reserved_memory_bytes {
            return;
        }
        self.memory.push(
            self.memory_budget
                .reserve(current_bytes - self.reserved_memory_bytes),
        );
        self.reserved_memory_bytes = current_bytes;
    }

    fn finish_record_batch(&mut self) -> Result<ToArrowBatch> {
        self.reserve_builder_memory();
        let builder = std::mem::replace(
            &mut self.builder,
            ArrowRecordBatchBuilder::new(
                self.schemas.clone(),
                self.schemas.arrow_codecs(),
                self.decode_batch_rows,
            ),
        );
        let record_batch = builder.finish()?;
        self.reserve_memory_bytes(record_batch.get_array_memory_size());
        let output = ToArrowBatch {
            record_batch,
            executor_stats: std::mem::replace(
                &mut self.pending_executor_stats,
                new_execute_stats(),
            ),
            arrow_memory_bytes: self.current_memory_bytes,
            memory: std::mem::take(&mut self.memory),
        };
        self.reserved_memory_bytes = 0;
        self.current_memory_bytes = 0;
        Ok(output)
    }
}

struct ArrowRecordBatchBuilder {
    schemas: Arc<Schemas>,
    builders: Vec<ArrowColumnBuilder>,
    row_count: usize,
}

impl ArrowRecordBatchBuilder {
    fn new(schemas: Arc<Schemas>, codecs: &[ArrowColumnCodec], row_capacity: usize) -> Self {
        let builders = codecs
            .iter()
            .cloned()
            .map(|codec| ArrowColumnBuilder::new(codec, row_capacity))
            .collect();
        Self {
            schemas,
            builders,
            row_count: 0,
        }
    }

    fn is_empty(&self) -> bool {
        self.row_count == 0
    }

    fn append_columns(
        &mut self,
        physical_columns: LazyBatchColumnVec,
        logical_rows: &[usize],
        cop_output_schema: &[FieldType],
    ) -> Result<()> {
        let column_count = physical_columns.columns_len();
        if column_count != self.builders.len() || column_count != cop_output_schema.len() {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "coprocessor batch has {column_count} columns but packed export expects {}",
                    self.builders.len(),
                )
                .to_string(),
            )
            .into());
        }

        let max_logical_row = logical_rows.iter().copied().max();
        for (column_idx, column) in physical_columns.as_slice().iter().enumerate() {
            if !column.is_decoded() {
                return Err(ErrorKind::RawMessage(
                    format_args!(
                        "column {} at index {column_idx} is not decoded after ensure-decoded executor",
                        self.schemas.column_name(column_idx)
                    )
                    .to_string(),
                )
                .into());
            }
            if max_logical_row.is_some_and(|row| row >= column.len()) {
                return Err(ErrorKind::RawMessage(
                    format_args!(
                        "decoded column {} at index {column_idx} has {} physical row(s), but logical rows reference {:?}",
                        self.schemas.column_name(column_idx),
                        column.len(),
                        max_logical_row
                    )
                    .to_string(),
                )
                .into());
            }
        }

        for (column_idx, ((builder, column), field_type)) in self
            .builders
            .iter_mut()
            .zip(physical_columns.as_slice())
            .zip(cop_output_schema)
            .enumerate()
        {
            builder
                .append_vector_values(logical_rows, column.decoded(), field_type)
                .map_err(|err| err.into_error(self.schemas.column_name(column_idx)))?;
        }
        self.row_count += logical_rows.len();
        Ok(())
    }

    fn finish(mut self) -> Result<RecordBatch> {
        let arrays = self
            .builders
            .iter_mut()
            .map(ArrowColumnBuilder::finish)
            .collect::<Vec<ArrayRef>>();
        RecordBatch::try_new(self.schemas.arrow_schema(), arrays).with_context(format_args!(
            "failed to build Arrow record batch for {}.{}",
            self.schemas.database_name(),
            self.schemas.table_name()
        ))
    }

    fn estimated_memory_bytes(&self) -> usize {
        self.builders
            .iter()
            .map(ArrowColumnBuilder::estimated_memory_bytes)
            .fold(0usize, usize::saturating_add)
    }
}

fn new_execute_stats() -> ExecuteStats {
    let mut executor_stats = ExecuteStats::new(1);
    executor_stats.executor_types.push(BatchExecType::Unknown);
    executor_stats
}

fn merge_execute_stats(target: &mut ExecuteStats, source: ExecuteStats) {
    if target.summary_per_executor.len() < source.summary_per_executor.len() {
        target
            .summary_per_executor
            .resize(source.summary_per_executor.len(), Default::default());
    }
    for (target_summary, source_summary) in target
        .summary_per_executor
        .iter_mut()
        .zip(source.summary_per_executor)
    {
        *target_summary += source_summary;
    }

    target
        .scanned_rows_per_range
        .extend(source.scanned_rows_per_range);
    if target.executor_types.is_empty() {
        target.executor_types = source.executor_types;
    } else if target.executor_types.len() < source.executor_types.len() {
        target.executor_types.extend(
            source.executor_types[target.executor_types.len()..]
                .iter()
                .copied(),
        );
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        sync::{Arc, Mutex},
    };

    use arrow_array::{Int64Array, StringArray};
    use async_trait::async_trait;
    use tidb_query_common::storage::IntervalRange;
    use tidb_query_datatype::{
        FieldTypeTp,
        codec::{batch::LazyBatchColumnVec, data_type::VectorValue},
        expr::EvalWarnings,
    };
    use tidb_query_executors::interface::{BatchExecIsDrain, BatchExecuteResult};

    use super::*;
    use crate::{
        ExportColumnFilter, ResolvedExportTable,
        test_util::{block_on, test_column, test_named_table},
    };

    struct TestExecutor {
        schema: Vec<FieldType>,
        batches: VecDeque<BatchExecuteResult>,
        requested_rows: Arc<Mutex<Vec<usize>>>,
    }

    #[async_trait]
    impl BatchExecutor for TestExecutor {
        type StorageStats = ();

        fn schema(&self) -> &[FieldType] {
            &self.schema
        }

        fn intermediate_schema(&self, _index: usize) -> tidb_query_common::Result<&[FieldType]> {
            unreachable!("ToArrow does not consume intermediate executor results")
        }

        fn consume_and_fill_intermediate_results(
            &mut self,
            _results: &mut [Vec<BatchExecuteResult>],
        ) -> tidb_query_common::Result<()> {
            unreachable!("ToArrow does not consume intermediate executor results")
        }

        async fn next_batch(&mut self, scan_rows: usize) -> BatchExecuteResult {
            self.requested_rows.lock().unwrap().push(scan_rows);
            self.batches
                .pop_front()
                .expect("ToArrow must stop after the executor drains")
        }

        fn collect_exec_stats(&mut self, _dest: &mut ExecuteStats) {}

        fn collect_storage_stats(&mut self, _dest: &mut Self::StorageStats) {}

        fn take_scanned_range(&mut self) -> IntervalRange {
            unreachable!("ToArrow does not consume the scanned range")
        }

        fn can_be_cached(&self) -> bool {
            false
        }
    }

    fn test_schemas() -> Arc<Schemas> {
        Arc::new(
            Schemas::new(&ResolvedExportTable {
                database_id: 7,
                database_name: "analytics".to_owned(),
                table_info: test_named_table(
                    42,
                    "orders",
                    vec![
                        test_column(1, 0, "id", FieldTypeTp::LongLong, 0),
                        test_column(2, 1, "name", FieldTypeTp::VarChar, 0),
                    ],
                ),
                column_filter: ExportColumnFilter::default(),
            })
            .unwrap(),
        )
    }

    fn decoded_batch(
        ids: &[i64],
        names: &[&str],
        logical_rows: Vec<usize>,
        is_drained: BatchExecIsDrain,
    ) -> BatchExecuteResult {
        BatchExecuteResult {
            physical_columns: LazyBatchColumnVec::from(vec![
                VectorValue::Int(
                    ids.iter()
                        .map(|value| Some(*value))
                        .collect::<Vec<_>>()
                        .into(),
                ),
                VectorValue::Bytes(
                    names
                        .iter()
                        .map(|value| Some(value.as_bytes().to_vec()))
                        .collect::<Vec<_>>()
                        .into(),
                ),
            ]),
            logical_rows,
            warnings: EvalWarnings::default(),
            is_drained: Ok(is_drained),
        }
    }

    fn assert_record_batch(batch: &RecordBatch, expected_ids: &[i64], expected_names: &[&str]) {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let names = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            ids.values().iter().copied().collect::<Vec<_>>(),
            expected_ids
        );
        assert_eq!(
            names.iter().map(Option::unwrap).collect::<Vec<_>>(),
            expected_names
        );
    }

    #[test]
    fn to_arrow_pulls_until_output_and_preserves_logical_rows_across_flushes() {
        let schemas = test_schemas();
        let requested_rows = Arc::new(Mutex::new(Vec::new()));
        let executor = TestExecutor {
            schema: vec![FieldTypeTp::LongLong.into(), FieldTypeTp::VarChar.into()],
            batches: VecDeque::from([
                BatchExecuteResult {
                    physical_columns: LazyBatchColumnVec::empty(),
                    logical_rows: Vec::new(),
                    warnings: EvalWarnings::default(),
                    is_drained: Ok(BatchExecIsDrain::Remain),
                },
                decoded_batch(
                    &[10, 20, 30],
                    &["alice", "bob", "carol"],
                    vec![2, 0],
                    BatchExecIsDrain::Remain,
                ),
                decoded_batch(&[40], &["dave"], vec![0], BatchExecIsDrain::Drain),
            ]),
            requested_rows: requested_rows.clone(),
        };
        let memory_budget = DataFileMemoryBudget::for_standalone_scan();
        let mut to_arrow = ToArrow::new(executor, schemas, 2, 1, memory_budget.clone()).unwrap();

        let first = block_on(to_arrow.next_record_batch()).unwrap().unwrap();
        assert_record_batch(&first.record_batch, &[30, 10], &["carol", "alice"]);
        let second = block_on(to_arrow.next_record_batch()).unwrap().unwrap();
        assert_record_batch(&second.record_batch, &[40], &["dave"]);
        assert!(block_on(to_arrow.next_record_batch()).unwrap().is_none());
        assert_eq!(*requested_rows.lock().unwrap(), vec![2, 2, 2]);

        drop(first);
        drop(second);
        assert_eq!(memory_budget.in_use_bytes(), 0);
    }
}
