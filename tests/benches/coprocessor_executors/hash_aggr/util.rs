// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::sync::Arc;

use async_trait::async_trait;
use criterion::{BatchSize, BenchmarkId, Throughput, black_box, measurement::Measurement};
use futures::executor::block_on;
use tidb_query_common::{Result, storage::IntervalRange};
use tidb_query_datatype::{
    Collation, FieldTypeTp,
    builder::FieldTypeBuilder,
    codec::{
        batch::*,
        data_type::{ChunkedVec, ChunkedVecBytes, VectorValue},
    },
    expr::EvalConfig,
};
use tidb_query_executors::{
    BatchFastHashAggregationExecutor, BatchSlowHashAggregationExecutor, interface::*,
};
use tikv::storage::Statistics;
use tikv_alloc::CopRequestMemoryTracker;
use tipb::{Aggregation, Expr, ExprType, FieldType};
use tipb_helper::ExprDefBuilder;

use crate::util::{FixtureBuilder, bencher::Bencher};

const STRING_GROUPS: usize = 8192;
const STRING_KEY_BYTES: usize = 256;
const BATCH_ROWS: usize = 1024;

/// Measures the complete FastHashAgg executor, not storage or SQL latency.
pub fn bench_fast_hash_aggr_string_groups<M: Measurement>(c: &mut criterion::Criterion<M>) {
    let mut group = c.benchmark_group("fast_hash_aggr_long_string_groups");
    group.throughput(Throughput::Elements(STRING_GROUPS as u64));
    let previous = copr_memory_tracking_enabled();
    for enabled in [false, true] {
        group.bench_function(BenchmarkId::new("tracking", enabled), |b| {
            set_copr_memory_tracking_enabled(enabled);
            b.iter_batched_ref(
                || string_group_executor(enabled),
                |executor| loop {
                    let result = block_on(executor.next_batch(BATCH_ROWS));
                    if result.is_drained.as_ref().unwrap().stop() {
                        assert_eq!(result.logical_rows.len(), STRING_GROUPS);
                        // Return the batch so Criterion drops it outside the timer.
                        break black_box(result);
                    }
                },
                BatchSize::LargeInput,
            );
            set_copr_memory_tracking_enabled(previous);
        });
    }
    group.finish();
}

fn string_group_executor(enabled: bool) -> BatchFastHashAggregationExecutor<StringGroupBatches> {
    let string_type = FieldTypeBuilder::new()
        .tp(FieldTypeTp::VarString)
        .collation(Collation::Binary)
        .build();
    let batches = (0..STRING_GROUPS)
        .step_by(BATCH_ROWS)
        .map(|start| {
            let mut column = ChunkedVecBytes::with_capacity(BATCH_ROWS);
            let mut key = [b'x'; STRING_KEY_BYTES];
            for row in start..start + BATCH_ROWS {
                key[..8].copy_from_slice(&(row as u64).to_be_bytes());
                column.push_data_ref(&key);
            }
            BatchExecuteResult {
                physical_columns: LazyBatchColumnVec::from(vec![VectorValue::Bytes(column)]),
                logical_rows: (0..BATCH_ROWS).collect(),
                warnings: Default::default(),
                is_drained: Ok(if start + BATCH_ROWS == STRING_GROUPS {
                    BatchExecIsDrain::Drain
                } else {
                    BatchExecIsDrain::Remain
                }),
            }
        })
        .collect::<Vec<_>>();
    let src = StringGroupBatches {
        schema: [string_type.clone()],
        batches: batches.into_iter(),
    };
    let config = EvalConfig {
        cop_request_memory_tracker: enabled.then(|| Arc::new(CopRequestMemoryTracker::default())),
        ..EvalConfig::default()
    };
    let count = ExprDefBuilder::aggr_func(ExprType::Count, FieldTypeTp::LongLong)
        .push_child(ExprDefBuilder::constant_int(1))
        .build();
    BatchFastHashAggregationExecutor::new(
        Arc::new(config),
        src,
        vec![ExprDefBuilder::column_ref(0, string_type).build()],
        vec![count],
    )
    .unwrap()
}

/// Supplies prebuilt batches without copying the remaining input on every poll.
struct StringGroupBatches {
    schema: [FieldType; 1],
    batches: std::vec::IntoIter<BatchExecuteResult>,
}

#[async_trait]
impl BatchExecutor for StringGroupBatches {
    type StorageStats = ();

    fn schema(&self) -> &[FieldType] {
        &self.schema
    }

    fn intermediate_schema(&self, _: usize) -> Result<&[FieldType]> {
        unreachable!()
    }

    fn consume_and_fill_intermediate_results(
        &mut self,
        _: &mut [Vec<BatchExecuteResult>],
    ) -> Result<()> {
        Ok(())
    }

    async fn next_batch(&mut self, _: usize) -> BatchExecuteResult {
        self.batches.next().unwrap()
    }

    fn collect_exec_stats(&mut self, _: &mut ExecuteStats) {}

    fn peek_scanned_bytes_sum(&self) -> usize {
        0
    }

    fn collect_storage_stats(&mut self, _: &mut Self::StorageStats) {}

    fn take_scanned_range(&mut self) -> IntervalRange {
        unreachable!()
    }

    fn can_be_cached(&self) -> bool {
        false
    }
}

pub trait HashAggrBencher<M>
where
    M: Measurement,
{
    fn name(&self) -> &'static str;

    fn bench(
        &self,
        b: &mut criterion::Bencher<'_, M>,
        fb: &FixtureBuilder,
        group_by_expr: &[Expr],
        aggr_expr: &[Expr],
    );

    fn box_clone(&self) -> Box<dyn HashAggrBencher<M>>;
}

impl<M> Clone for Box<dyn HashAggrBencher<M>>
where
    M: Measurement,
{
    #[inline]
    fn clone(&self) -> Self {
        self.box_clone()
    }
}

/// A bencher that will use batch hash aggregation executor to bench the giving
/// aggregate expression.
pub struct BatchBencher;

impl<M> HashAggrBencher<M> for BatchBencher
where
    M: Measurement,
{
    fn name(&self) -> &'static str {
        "batch"
    }

    fn bench(
        &self,
        b: &mut criterion::Bencher<'_, M>,
        fb: &FixtureBuilder,
        group_by_expr: &[Expr],
        aggr_expr: &[Expr],
    ) {
        crate::util::bencher::BatchNextAllBencher::new(|| {
            let src = fb.clone().build_batch_fixture_executor();
            let mut meta = Aggregation::default();
            meta.set_agg_func(aggr_expr.to_vec().into());
            meta.set_group_by(group_by_expr.to_vec().into());
            if BatchFastHashAggregationExecutor::check_supported(&meta).is_ok() {
                let ex = BatchFastHashAggregationExecutor::new(
                    black_box(Arc::new(EvalConfig::default())),
                    black_box(Box::new(src)),
                    black_box(group_by_expr.to_vec()),
                    black_box(aggr_expr.to_vec()),
                )
                .unwrap();
                Box::new(ex) as Box<dyn BatchExecutor<StorageStats = Statistics>>
            } else {
                let ex = BatchSlowHashAggregationExecutor::new(
                    black_box(Arc::new(EvalConfig::default())),
                    black_box(Box::new(src)),
                    black_box(group_by_expr.to_vec()),
                    black_box(aggr_expr.to_vec()),
                )
                .unwrap();
                Box::new(ex) as Box<dyn BatchExecutor<StorageStats = Statistics>>
            }
        })
        .bench(b);
    }

    fn box_clone(&self) -> Box<dyn HashAggrBencher<M>> {
        Box::new(Self)
    }
}
