// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use async_trait::async_trait;
use tidb_query_common::{Result, storage::IntervalRange};
use tidb_query_datatype::{
    codec::data_type::LogicalRows,
    expr::{EvalConfig, EvalContext},
};
use tipb::FieldType;

use crate::interface::*;

/// Executor adapter that decodes every physical output column from its child.
pub struct BatchEnsureDecodedExecutor<Src: BatchExecutor> {
    context: EvalContext,
    src: Src,
}

impl<Src: BatchExecutor> BatchEnsureDecodedExecutor<Src> {
    pub fn new(config: std::sync::Arc<EvalConfig>, src: Src) -> Self {
        Self {
            context: EvalContext::new(config),
            src,
        }
    }

    #[cfg(test)]
    pub fn new_for_test(src: Src) -> Self {
        Self {
            context: EvalContext::default(),
            src,
        }
    }

    fn ensure_result_decoded(&mut self, result: &mut BatchExecuteResult) -> Result<()> {
        if result.logical_rows.is_empty() {
            return Ok(());
        }

        let schema = self.src.schema();
        if result.physical_columns.columns_len() != schema.len() {
            return Err(other_err!(
                "ensure decoded executor got {} physical columns but schema has {} columns",
                result.physical_columns.columns_len(),
                schema.len()
            ));
        }

        let logical_rows = LogicalRows::from_slice(&result.logical_rows);
        for (column, field_type) in result
            .physical_columns
            .as_mut_slice()
            .iter_mut()
            .zip(schema.iter())
        {
            column.ensure_decoded(&mut self.context, field_type, logical_rows)?;
        }
        Ok(())
    }
}

#[async_trait]
impl<Src: BatchExecutor> BatchExecutor for BatchEnsureDecodedExecutor<Src> {
    type StorageStats = Src::StorageStats;

    #[inline]
    fn schema(&self) -> &[FieldType] {
        self.src.schema()
    }

    #[inline]
    fn intermediate_schema(&self, index: usize) -> Result<&[FieldType]> {
        self.src.intermediate_schema(index)
    }

    #[inline]
    fn consume_and_fill_intermediate_results(
        &mut self,
        results: &mut [Vec<BatchExecuteResult>],
    ) -> Result<()> {
        self.src.consume_and_fill_intermediate_results(results)
    }

    #[inline]
    async fn next_batch(&mut self, scan_rows: usize) -> BatchExecuteResult {
        let mut result = self.src.next_batch(scan_rows).await;
        if result.is_drained.is_ok() {
            if let Err(e) = self.ensure_result_decoded(&mut result) {
                result.is_drained = result.is_drained.and(Err(e));
                result.logical_rows.clear();
            } else {
                result.warnings.merge(&mut self.context.warnings);
            }
        }
        result
    }

    #[inline]
    fn collect_exec_stats(&mut self, dest: &mut ExecuteStats) {
        self.src.collect_exec_stats(dest);
    }

    #[inline]
    fn peek_scanned_bytes_sum(&self) -> usize {
        self.src.peek_scanned_bytes_sum()
    }

    #[inline]
    fn collect_storage_stats(&mut self, dest: &mut Self::StorageStats) {
        self.src.collect_storage_stats(dest);
    }

    #[inline]
    fn take_scanned_range(&mut self) -> IntervalRange {
        self.src.take_scanned_range()
    }

    #[inline]
    fn can_be_cached(&self) -> bool {
        self.src.can_be_cached()
    }
}

#[cfg(test)]
mod tests {
    use futures::executor::block_on;
    use tidb_query_datatype::{
        FieldTypeTp,
        codec::{
            Datum,
            batch::{LazyBatchColumn, LazyBatchColumnVec},
            datum::DatumEncoder,
        },
        expr::{EvalContext, EvalWarnings},
    };

    use super::*;
    use crate::util::mock_executor::MockExecutor;

    #[test]
    fn test_ensure_decoded_converts_raw_columns() {
        let mut raw_column = LazyBatchColumn::raw_with_capacity(3);
        let mut ctx = EvalContext::default();
        for datum in [Datum::I64(32), Datum::Null, Datum::I64(10)] {
            let mut raw = Vec::new();
            raw.write_datum(&mut ctx, &[datum], false).unwrap();
            raw_column.mut_raw().push(&raw);
        }

        let src_exec = MockExecutor::new(
            vec![FieldTypeTp::LongLong.into()],
            vec![BatchExecuteResult {
                physical_columns: LazyBatchColumnVec::from(vec![raw_column]),
                logical_rows: vec![2, 0],
                warnings: EvalWarnings::default(),
                is_drained: Ok(BatchExecIsDrain::Drain),
            }],
        );
        let mut exec = BatchEnsureDecodedExecutor::new_for_test(src_exec);

        let result = block_on(exec.next_batch(1024));
        assert_eq!(result.logical_rows, &[2, 0]);
        assert!(result.physical_columns[0].is_decoded());
        assert_eq!(
            result.physical_columns[0].decoded().to_int_vec(),
            &[Some(32), None, Some(10)]
        );
        assert!(result.is_drained.unwrap().stop());
    }
}
