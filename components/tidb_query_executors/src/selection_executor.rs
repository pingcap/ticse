// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use cpu_time::ThreadTime;
use tidb_query_common::{Result, storage::IntervalRange};
use tidb_query_datatype::{
    codec::data_type::*,
    expr::{EvalConfig, EvalContext},
    match_template_evaltype,
};
use tidb_query_expr::{ExpressionWorkloadHint, RpnExpression, RpnExpressionBuilder, RpnStackNode};
use tikv_util::{
    cooperative_safe_points_active,
    time::{monotonic_now, timespec_to_ns},
};
use tipb::{Expr, FieldType, Selection};

use crate::interface::*;

pub struct BatchSelectionExecutor<Src: BatchExecutor> {
    context: EvalContext,
    src: Src,

    conditions: Vec<Condition>,
}

struct Condition {
    expr: RpnExpression,
    chunk_size: usize,
    use_cpu_time: bool,
}

impl Condition {
    fn new(expr: RpnExpression, hint: ExpressionWorkloadHint) -> Self {
        let chunk_size = match hint.heavy_function_count {
            // Amortize RPN evaluation overhead across 32 rows.
            0 => 32,
            // Aim for eight LIKE/REGEXP calls before the first timing sample.
            // In a single-LIKE benchmark, starting with 8 rows matched the
            // CPU cost of 16 on short strings and roughly halved the first
            // poll duration on long strings.
            // Divide by the calls per row and round down to stay within that
            // budget. Always process at least one row to make progress.
            count => (8 / count).max(1),
        };
        Self {
            expr,
            chunk_size,
            use_cpu_time: false,
        }
    }

    /// Sample both ends of a chunk on the same thread, before the checkpoint.
    fn sample_time(&self) -> Duration {
        if self.use_cpu_time {
            ThreadTime::now().as_duration()
        } else {
            Duration::from_nanos(timespec_to_ns(monotonic_now()))
        }
    }

    /// Size the next chunk from synchronous evaluation and filtering time.
    /// Exclude time waiting to resume after a cooperative checkpoint.
    fn observe_chunk(&mut self, rows: usize, elapsed: Duration) {
        const TARGET: Duration = Duration::from_millis(1);
        const SHRINK_ABOVE: Duration = Duration::from_micros(1500);
        const MAX_GROWTH_FACTOR: usize = 4;

        let used_cpu_time = self.use_cpu_time;
        // Choose the next chunk's clock even if the chunk size stays the same.
        // - Use wall time for short chunks to keep timing overhead low. On a Linux
        //   ARM64 VM, the two reads per chunk cost ~26 ns for wall time and ~295 ns for
        //   thread CPU time.
        // - Above 0.5 ms, the extra ~270 ns is small for a similarly costly chunk
        //   (<0.06%). If CPU contention inflated the wall-time sample, thread CPU time
        //   excludes time spent waiting to run, giving a more stable estimate of the
        //   next chunk's evaluation cost.
        self.use_cpu_time = elapsed > TARGET / 2;

        // A short tail may be fast simply because the batch ran out of rows.
        // Grow only when a full chunk takes less than half the target, leaving
        // room for at least twice as many rows at the observed rate.
        let can_grow = rows == self.chunk_size && elapsed < TARGET / 2;
        // Tolerate small overruns to avoid repeatedly shrinking near the target.
        // A slow tail can still trigger a reduction.
        if !can_grow && elapsed <= SHRINK_ABOVE {
            return;
        }

        // Both directions aim for 1 ms based on the rows actually evaluated.
        let estimated_rows =
            rows * TARGET.as_micros() as usize / elapsed.as_micros().max(1) as usize;
        self.chunk_size = if can_grow {
            estimated_rows
                .min(rows * MAX_GROWTH_FACTOR)
                .min(BATCH_MAX_SIZE)
        } else if used_cpu_time {
            estimated_rows.max(1)
        } else {
            // A wall-time spike may just be preemption. At most halve the
            // observed row count until a CPU sample confirms the cost.
            estimated_rows.max(rows.div_ceil(2))
        };
    }
}

// We assign a dummy type `Box<dyn BatchExecutor<StorageStats = ()>>` so that we
// can omit the type when calling `check_supported`.
impl BatchSelectionExecutor<Box<dyn BatchExecutor<StorageStats = ()>>> {
    /// Checks whether this executor can be used.
    #[inline]
    pub fn check_supported(descriptor: &Selection) -> Result<()> {
        let conditions = descriptor.get_conditions();
        for c in conditions {
            RpnExpressionBuilder::check_expr_tree_supported(c)?;
        }
        Ok(())
    }
}

impl<Src: BatchExecutor> BatchSelectionExecutor<Src> {
    #[cfg(test)]
    pub fn new_for_test(src: Src, conditions: Vec<RpnExpression>) -> Self {
        Self {
            context: EvalContext::default(),
            src,
            conditions: conditions
                .into_iter()
                .map(|expr| Condition::new(expr, ExpressionWorkloadHint::default()))
                .collect(),
        }
    }

    #[cfg(test)]
    pub fn into_child(self) -> Src {
        self.src
    }

    pub fn new(config: Arc<EvalConfig>, src: Src, conditions_def: Vec<Expr>) -> Result<Self> {
        let mut conditions = Vec::with_capacity(conditions_def.len());
        let mut ctx = EvalContext::new(config);
        for def in conditions_def {
            let (expr, hint) =
                RpnExpressionBuilder::build_with_workload_hint(def, &mut ctx, src.schema().len())?;
            conditions.push(Condition::new(expr, hint));
        }

        Ok(Self {
            context: ctx,
            src,
            conditions,
        })
    }

    /// Accepts source result and mutates its `logical_rows` according to
    /// predicates.
    ///
    /// When errors are returned, it means there are errors during the
    /// evaluation. Currently we treat this situation as "completely
    /// failed".
    async fn handle_src_result(&mut self, src_result: &mut BatchExecuteResult) -> Result<()> {
        let cooperative = cooperative_safe_points_active();
        let mut input_rows = Vec::with_capacity(src_result.logical_rows.len());
        let output_rows = &mut src_result.logical_rows;

        for condition in &mut self.conditions {
            if output_rows.is_empty() {
                break;
            }

            // Lazy columns are decoded once. Decoding only the first chunk
            // would leave NULL placeholders for rows in later chunks.
            condition.expr.ensure_columns_decoded(
                &mut self.context,
                self.src.schema(),
                &mut src_result.physical_columns,
                output_rows,
            )?;
            std::mem::swap(&mut input_rows, output_rows);
            output_rows.clear();

            // Only a constant root produces a scalar. Convert it to a boolean
            // once per batch so truncation warnings are not repeated per chunk.
            let chunked = cooperative && !condition.expr.is_last_constant();
            let mut remaining = input_rows.as_slice();
            while !remaining.is_empty() {
                let count = if chunked {
                    condition.chunk_size.min(remaining.len())
                } else {
                    remaining.len()
                };
                let (rows, rest) = remaining.split_at(count);
                let start = chunked.then(|| condition.sample_time());
                let result = condition.expr.eval_decoded(
                    &mut self.context,
                    self.src.schema(),
                    &src_result.physical_columns,
                    rows,
                    count,
                )?;
                append_matching_rows(&mut self.context, result, rows, output_rows)?;
                remaining = rest;

                if let Some(start) = start {
                    let elapsed = condition.sample_time().saturating_sub(start);
                    condition.observe_chunk(count, elapsed);
                    cooperative_checkpoint().await;
                }
            }
        }
        Ok(())
    }
}

/// Append input row IDs in order. A generated vector is dense, while a
/// column reference carries its own logical-to-physical mapping.
fn append_matching_rows(
    ctx: &mut EvalContext,
    result: RpnStackNode<'_>,
    rows: &[usize],
    output: &mut Vec<usize>,
) -> Result<()> {
    match result {
        RpnStackNode::Scalar { value, .. } => {
            if value.as_mysql_bool(ctx)? {
                output.extend_from_slice(rows);
            }
        }
        RpnStackNode::Vector { value, .. } => {
            let indices = value.logical_rows_struct();
            match_template_evaltype! {
                TT, match value.as_ref() {
                    VectorValue::TT(values) => {
                        for (i, &row) in rows.iter().enumerate() {
                            if values.get_option_ref(indices.get_idx(i)).as_mysql_bool(ctx)? {
                                output.push(row);
                            }
                        }
                    },
                }
            }
        }
    }
    Ok(())
}

#[async_trait]
impl<Src: BatchExecutor> BatchExecutor for BatchSelectionExecutor<Src> {
    type StorageStats = Src::StorageStats;

    #[inline]
    fn schema(&self) -> &[FieldType] {
        // The selection executor's schema comes from its child.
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
        let mut src_result = self.src.next_batch(scan_rows).await;

        if let Err(e) = self.handle_src_result(&mut src_result).await {
            // TODO: Rows before we meeting an evaluation error are innocent.
            src_result.is_drained = src_result.is_drained.and(Err(e));
            src_result.logical_rows.clear();
        } else {
            // Only append warnings when there is no error during filtering because
            // we clear the data when there are errors.
            src_result.warnings.merge(&mut self.context.warnings);
        }

        src_result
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
    use futures::{executor::block_on, future::poll_fn};
    use tidb_query_codegen::rpn_fn;
    use tidb_query_datatype::{FieldTypeTp, codec::batch::LazyBatchColumnVec, expr::EvalWarnings};
    use tikv_util::task_reschedule::PollRescheduleContextGuard;
    use tipb::ScalarFuncSig;
    use tipb_helper::ExprDefBuilder;

    use super::*;
    use crate::util::mock_executor::MockExecutor;

    fn long_or_of_comparisons() -> Expr {
        // Build a balanced OR of 1,024 comparisons.
        let mut predicate = compare_int(ScalarFuncSig::EqInt, 1);
        for _ in 0..10 {
            predicate = or(predicate.clone(), predicate);
        }
        predicate
    }

    #[test]
    fn test_long_or_starts_with_32_rows_and_limits_wall_time_shrink() {
        let mut exec = BatchSelectionExecutor::new(
            Arc::default(),
            make_src_executor_using_fixture_1(),
            vec![long_or_of_comparisons()],
        )
        .unwrap();
        let condition = &mut exec.conditions[0];
        assert_eq!(condition.chunk_size, 32);
        assert!(!condition.use_cpu_time);

        // The first slow sample may include preemption. The second measures
        // CPU time and can shrink directly to the 1 ms estimate.
        condition.observe_chunk(32, Duration::from_millis(8));
        assert_eq!(condition.chunk_size, 16);
        assert!(condition.use_cpu_time);
        condition.observe_chunk(16, Duration::from_millis(8));
        assert_eq!(condition.chunk_size, 2);
        assert!(condition.use_cpu_time);

        let (result, yields) = run_with_checkpoints(&mut exec);
        assert_eq!(result.logical_rows, [2]);
        assert_eq!(yields, 1);
    }

    #[test]
    fn test_chunk_policy_per_condition_with_nested_like_and_regexp() {
        let eq = long_or_of_comparisons();
        let text_match = |sig| {
            ExprDefBuilder::scalar_func(sig, FieldTypeTp::LongLong)
                .push_child(ExprDefBuilder::constant_bytes(b"abc".to_vec()))
                .push_child(ExprDefBuilder::constant_bytes(b"abc".to_vec()))
        };
        let like = text_match(ScalarFuncSig::LikeSig)
            .push_child(ExprDefBuilder::constant_int(92))
            .build();
        let mut predicate = text_match(ScalarFuncSig::RegexpLikeSig).build();
        // Each condition has one more heavy function, from zero through nine.
        let mut predicates = vec![eq.clone(), or(eq, like.clone())];
        for _ in 2..=9 {
            predicate = or(predicate, like.clone());
            predicates.push(predicate.clone());
        }
        let mut exec = BatchSelectionExecutor::new(
            Arc::default(),
            make_src_executor_using_fixture_1(),
            predicates,
        )
        .unwrap();

        let initial_sizes = [32, 8, 4, 2, 2, 1, 1, 1, 1, 1];
        assert_eq!(exec.conditions.len(), initial_sizes.len());
        for (condition, initial) in exec.conditions.iter_mut().zip(initial_sizes) {
            assert_eq!(condition.chunk_size, initial);
            assert!(!condition.use_cpu_time);

            condition.observe_chunk(initial, Duration::from_millis(4));
            assert_eq!(condition.chunk_size, initial.div_ceil(2));
            assert!(condition.use_cpu_time);

            // A slow tail measured in CPU time can shrink all the way to one.
            condition.observe_chunk(1, Duration::from_millis(2));
            assert_eq!(condition.chunk_size, 1);
            assert!(condition.use_cpu_time);
            // At exactly half the target, switch back without growing.
            condition.observe_chunk(1, Duration::from_micros(500));
            assert_eq!(condition.chunk_size, 1);
            assert!(!condition.use_cpu_time);
        }
    }

    #[test]
    fn test_chunk_size_adapts_to_full_chunks_and_short_tails() {
        let expr = RpnExpressionBuilder::new_for_test()
            .push_constant_for_test(1i64)
            .build_for_test();
        let mut condition = Condition::new(expr, ExpressionWorkloadHint::default());
        for (size, rows, micros, expected) in [
            (1, 1, 200, 4),    // A one-row start can grow after the first sample.
            (32, 32, 400, 80), // Proportional growth.
            (32, 32, 0, 128),  // At most 4x, even below clock resolution.
            (512, 512, 100, BATCH_MAX_SIZE),
            (32, 32, 499, 64),
            (32, 32, 500, 32),
            (32, 32, 501, 32),
            (32, 32, 1000, 32),
            (32, 32, 1500, 32),
            (32, 32, 1501, 21),
            (32, 32, 2000, 16),
            (32, 8, 100, 32), // A fast tail cannot justify growth.
            (32, 8, 1500, 32),
            (32, 8, 2000, 4), // A slow tail still requires shrinking.
            (32, 7, 8000, 4), // Halve the actual tail length, rounding up.
            (1, 1, 5000, 1),
        ] {
            condition.chunk_size = size;
            condition.use_cpu_time = false;
            condition.observe_chunk(rows, Duration::from_micros(micros));
            assert_eq!(
                condition.chunk_size, expected,
                "size={size}, rows={rows}, micros={micros}"
            );
            assert_eq!(condition.use_cpu_time, micros > 500);
        }
    }

    // Exhaust each poll's time slice without sleeping or relying on clock
    // resolution.
    fn run_with_checkpoints(
        exec: &mut BatchSelectionExecutor<MockExecutor>,
    ) -> (BatchExecuteResult, usize) {
        let mut batch = exec.next_batch(BATCH_MAX_SIZE);
        let mut yields = 0;
        let result = block_on(poll_fn(|cx| {
            let _guard = PollRescheduleContextGuard::new(std::time::Instant::now(), Duration::ZERO);
            let poll = batch.as_mut().poll(cx);
            if poll.is_pending() {
                yields += 1;
            }
            poll
        }));
        (result, yields)
    }

    #[test]
    fn test_scalar_predicate_warns_once_per_batch() {
        use tidb_query_datatype::expr::Flag;

        // Both strings trigger a truncation warning during boolean conversion.
        // Use more rows than the initial chunk size to catch repeated conversion.
        for (literal, matches) in [("1x", true), ("0x", false)] {
            let rows: Vec<_> = (0..64).rev().collect();
            let src = MockExecutor::new(
                vec![FieldTypeTp::LongLong.into()],
                vec![BatchExecuteResult {
                    physical_columns: LazyBatchColumnVec::from(vec![VectorValue::Int(
                        vec![Some(1); rows.len()].into(),
                    )]),
                    logical_rows: rows.clone(),
                    warnings: EvalWarnings::default(),
                    is_drained: Ok(BatchExecIsDrain::Drain),
                }],
            );
            let config = Arc::new(EvalConfig::from_flag(Flag::TRUNCATE_AS_WARNING));
            let predicate = ExprDefBuilder::constant_bytes(literal.as_bytes().to_vec()).build();
            let mut exec = BatchSelectionExecutor::new(config, src, vec![predicate]).unwrap();

            let (result, yields) = run_with_checkpoints(&mut exec);
            assert_eq!(result.warnings.warning_cnt, 1);
            assert_eq!(result.logical_rows, if matches { rows } else { vec![] });
            assert!(result.is_drained.unwrap().stop());
            assert_eq!(yields, 0);
        }
    }

    #[test]
    fn test_like_yields_between_chunks_only_with_cooperative_scheduling() {
        const ROWS: usize = 9;
        let make_executor = || {
            // Match once in the first eight rows and once in the tail.
            let mut values = vec![None; ROWS];
            values[ROWS - 1] = Some(b"abc".to_vec());
            values[0] = Some(b"abc".to_vec());
            let src = MockExecutor::new(
                vec![FieldTypeTp::VarChar.into()],
                vec![BatchExecuteResult {
                    physical_columns: LazyBatchColumnVec::from(vec![VectorValue::Bytes(
                        values.into(),
                    )]),
                    logical_rows: (0..ROWS).rev().collect(),
                    warnings: EvalWarnings::default(),
                    is_drained: Ok(BatchExecIsDrain::Drain),
                }],
            );
            let like = ExprDefBuilder::scalar_func(ScalarFuncSig::LikeSig, FieldTypeTp::LongLong)
                .push_child(ExprDefBuilder::column_ref(0, FieldTypeTp::VarChar))
                .push_child(ExprDefBuilder::constant_bytes(b"%b%".to_vec()))
                .push_child(ExprDefBuilder::constant_int(92))
                .build();
            BatchSelectionExecutor::new(Arc::default(), src, vec![like]).unwrap()
        };

        let mut exec = make_executor();
        assert_eq!(exec.conditions[0].chunk_size, 8);
        let (result, yields) = run_with_checkpoints(&mut exec);
        assert_eq!(yields, 2);
        assert_eq!(result.logical_rows, [ROWS - 1, 0]);
        assert!(result.is_drained.unwrap().stop());

        let mut exec = make_executor();
        let result = futures::FutureExt::now_or_never(exec.next_batch(ROWS)).unwrap();
        assert_eq!(result.logical_rows, [ROWS - 1, 0]);
        assert!(result.is_drained.unwrap().stop());
    }

    #[test]
    fn test_chunked_selection_preserves_lazy_rows_across_predicates() {
        use tidb_query_datatype::codec::{Datum, batch::LazyBatchColumn, datum::DatumEncoder};

        let mut col = LazyBatchColumn::raw_with_capacity(8);
        let mut ctx = EvalContext::default();
        for value in 0..8 {
            let mut raw = Vec::new();
            raw.write_datum(&mut ctx, &[Datum::I64(value)], false)
                .unwrap();
            col.mut_raw().push(&raw);
        }
        let src = MockExecutor::new(
            vec![FieldTypeTp::LongLong.into()],
            vec![BatchExecuteResult {
                physical_columns: LazyBatchColumnVec::from(vec![col]),
                logical_rows: vec![6, 0, 3, 4, 7, 2],
                warnings: EvalWarnings::default(),
                is_drained: Ok(BatchExecIsDrain::Drain),
            }],
        );
        // The column reference removes zero. The dense function result must
        // still map back to the original row IDs after each resume.
        let column = || RpnExpressionBuilder::new_for_test().push_column_ref_for_test(0);
        let mut exec = BatchSelectionExecutor::new_for_test(
            src,
            vec![
                column().build_for_test(),
                column()
                    .push_fn_call_for_test(is_even_fn_meta(), 1, FieldTypeTp::LongLong)
                    .build_for_test(),
            ],
        );
        for condition in &mut exec.conditions {
            condition.chunk_size = 1;
        }
        let (result, yields) = run_with_checkpoints(&mut exec);
        assert!(yields > 2);
        assert_eq!(result.logical_rows, [6, 4, 2]);
        assert!(result.is_drained.unwrap().stop());
    }

    fn compare_int(sig: ScalarFuncSig, value: i64) -> Expr {
        ExprDefBuilder::scalar_func(sig, FieldTypeTp::LongLong)
            .push_child(ExprDefBuilder::column_ref(0, FieldTypeTp::LongLong))
            .push_child(ExprDefBuilder::constant_int(value))
            .build()
    }

    fn check_selection_in_both_modes(conditions: Vec<Expr>, chunk_size: usize, expected: &[usize]) {
        use tidb_query_datatype::codec::{Datum, batch::LazyBatchColumn, datum};

        let values = [7, 1, 7, 3, 4, 5, 6, 7];
        let mut column = LazyBatchColumn::raw_with_capacity(values.len());
        let mut ctx = EvalContext::default();
        for &value in &values {
            column
                .mut_raw()
                .push(datum::encode_value(&mut ctx, &[Datum::I64(value)]).unwrap());
        }

        for cooperative in [false, true] {
            let src = MockExecutor::new(
                vec![FieldTypeTp::LongLong.into(); 2],
                vec![BatchExecuteResult {
                    physical_columns: LazyBatchColumnVec::from(vec![
                        column.clone(),
                        column.clone(),
                    ]),
                    logical_rows: vec![6, 0, 3, 4, 7, 1, 5, 2],
                    warnings: EvalWarnings::default(),
                    is_drained: Ok(BatchExecIsDrain::Drain),
                }],
            );
            let mut exec =
                BatchSelectionExecutor::new(Arc::default(), src, conditions.clone()).unwrap();
            for condition in &mut exec.conditions {
                condition.chunk_size = chunk_size;
            }

            let result = if cooperative {
                let (result, yields) = run_with_checkpoints(&mut exec);
                // Only the first chunk size is fixed. Later chunks adapt to runtime.
                if chunk_size < values.len() {
                    assert!(yields >= 2);
                } else {
                    assert_eq!(yields, 1);
                }
                result
            } else {
                futures::FutureExt::now_or_never(exec.next_batch(BATCH_MAX_SIZE)).unwrap()
            };
            assert_eq!(
                result.logical_rows, expected,
                "cooperative={cooperative}, chunk_size={chunk_size}"
            );
            let decoded = result.physical_columns[0].decoded().to_int_vec();
            for &row in expected {
                assert_eq!(decoded[row], Some(values[row]));
            }
            // Only the condition after an empty result references column 1.
            assert!(result.physical_columns[1].is_raw());
            assert_eq!(result.warnings.warning_cnt, 0);
            assert_eq!(result.is_drained.unwrap(), BatchExecIsDrain::Drain);
        }
    }

    #[test]
    fn test_selection_skips_remaining_conditions_when_no_rows_match() {
        // The second case keeps four rows before the next condition eliminates them.
        let skipped = ExprDefBuilder::column_ref(1, FieldTypeTp::LongLong).build();
        for conditions in [
            vec![compare_int(ScalarFuncSig::EqInt, -1), skipped.clone()],
            vec![
                compare_int(ScalarFuncSig::GeInt, 6),
                compare_int(ScalarFuncSig::EqInt, 3),
                skipped,
            ],
        ] {
            check_selection_in_both_modes(conditions, 3, &[]);
        }
    }

    #[test]
    fn test_selection_preserves_matches_across_chunk_boundaries() {
        // Matches include the first and last rows, including a non-divisible tail.
        for size in [1, 3, 4, 8, 32] {
            check_selection_in_both_modes(
                vec![compare_int(ScalarFuncSig::GeInt, 6)],
                size,
                &[6, 0, 7, 2],
            );
        }
    }

    fn or(left: Expr, right: Expr) -> Expr {
        ExprDefBuilder::scalar_func(ScalarFuncSig::LogicalOr, FieldTypeTp::LongLong)
            .push_child(left)
            .push_child(right)
            .build()
    }

    #[test]
    fn test_selection_matches_only_the_last_or_branch() {
        let eq = |value| compare_int(ScalarFuncSig::EqInt, value);
        let predicate = or(or(eq(-1), eq(-2)), eq(7));
        check_selection_in_both_modes(vec![predicate], 3, &[0, 7, 2]);
    }

    #[test]
    fn test_selection_with_independent_errors_and_warnings_across_chunks() {
        use tidb_query_common::error::ErrorInner;
        use tidb_query_datatype::{
            FieldTypeTp::{LongLong, VarChar},
            codec::error::{ERR_DATA_OUT_OF_RANGE, ERR_TRUNCATE_WRONG_VALUE},
            expr::Flag,
        };

        let cast = |offset| {
            ExprDefBuilder::scalar_func(ScalarFuncSig::CastStringAsInt, LongLong)
                .push_child(ExprDefBuilder::column_ref(offset, VarChar))
                .build()
        };
        // The right operand truncates on the first row. The left operand
        // overflows or truncates on the last row, in a separate chunk.
        let run = |cooperative, left, flags| {
            let mut config = EvalConfig::from_flag(flags);
            config.set_max_warning_cnt(1);
            let src = MockExecutor::new(
                vec![LongLong.into(), VarChar.into(), VarChar.into()],
                vec![BatchExecuteResult {
                    physical_columns: LazyBatchColumnVec::from(vec![
                        VectorValue::Int(vec![Some(0), Some(0), Some(i64::MIN)].into()),
                        VectorValue::Bytes(vec![None, None, Some(b"1x".to_vec())].into()),
                        VectorValue::Bytes(vec![Some(b"1y".to_vec()), None, None].into()),
                    ]),
                    logical_rows: vec![0, 1, 2],
                    warnings: config.new_eval_warnings(),
                    is_drained: Ok(BatchExecIsDrain::Drain),
                }],
            );
            let mut exec =
                BatchSelectionExecutor::new(Arc::new(config), src, vec![or(left, cast(2))])
                    .unwrap();
            exec.conditions[0].chunk_size = 1;
            if cooperative {
                run_with_checkpoints(&mut exec).0
            } else {
                futures::FutureExt::now_or_never(exec.next_batch(BATCH_MAX_SIZE)).unwrap()
            }
        };

        for cooperative in [false, true] {
            // Either error can surface first, but the whole batch must fail.
            let negate = ExprDefBuilder::scalar_func(ScalarFuncSig::UnaryMinusInt, LongLong)
                .push_child(ExprDefBuilder::column_ref(0, LongLong))
                .build();
            let failed = run(cooperative, negate, Flag::empty());
            assert!(failed.logical_rows.is_empty());
            let ErrorInner::Evaluate(err) = *failed.is_drained.unwrap_err().0 else {
                panic!("expected a predicate evaluation error");
            };
            assert!(matches!(
                err.code(),
                ERR_DATA_OUT_OF_RANGE | ERR_TRUNCATE_WRONG_VALUE
            ));

            // Count both warnings regardless of which detail fills the single slot.
            let result = run(cooperative, cast(1), Flag::TRUNCATE_AS_WARNING);
            assert_eq!(result.is_drained.unwrap(), BatchExecIsDrain::Drain);
            assert_eq!(result.logical_rows, [0, 2]);
            assert_eq!(result.warnings.warning_cnt, 2);
            assert_eq!(result.warnings.warnings.len(), 1);
        }
    }

    #[test]
    fn test_empty_rows() {
        #[rpn_fn]
        fn foo() -> Result<Option<i64>> {
            // This function should never be called because we filter no rows
            unreachable!()
        }

        let src_exec = MockExecutor::new(
            vec![FieldTypeTp::LongLong.into(), FieldTypeTp::Double.into()],
            vec![
                BatchExecuteResult {
                    physical_columns: LazyBatchColumnVec::empty(),
                    logical_rows: Vec::new(),
                    warnings: EvalWarnings::default(),
                    is_drained: Ok(BatchExecIsDrain::Remain),
                },
                BatchExecuteResult {
                    physical_columns: LazyBatchColumnVec::from(vec![
                        VectorValue::Int(vec![None].into()),
                        VectorValue::Real(vec![None].into()),
                    ]),
                    logical_rows: Vec::new(),
                    warnings: EvalWarnings::default(),
                    is_drained: Ok(BatchExecIsDrain::Remain),
                },
                BatchExecuteResult {
                    physical_columns: LazyBatchColumnVec::empty(),
                    logical_rows: Vec::new(),
                    warnings: EvalWarnings::default(),
                    is_drained: Ok(BatchExecIsDrain::Drain),
                },
            ],
        );

        let mut exec = BatchSelectionExecutor::new_for_test(
            src_exec,
            vec![
                RpnExpressionBuilder::new_for_test()
                    .push_fn_call_for_test(foo_fn_meta(), 0, FieldTypeTp::LongLong)
                    .build_for_test(),
            ],
        );

        // When source executor returns empty rows, selection executor should process
        // correctly. No errors should be generated and the predicate function
        // should not be called.

        let r = block_on(exec.next_batch(1));
        // The scan rows parameter has no effect for mock executor. We don't care.
        // FIXME: A compiler bug prevented us write:
        //    |         assert_eq!(r.logical_rows.as_slice(), &[]);
        //    |         ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^ cannot infer type
        assert!(r.logical_rows.is_empty());
        assert!(r.is_drained.unwrap().is_remain());

        let r = block_on(exec.next_batch(1));
        assert!(r.logical_rows.is_empty());
        assert!(r.is_drained.unwrap().is_remain());

        let r = block_on(exec.next_batch(1));
        assert!(r.logical_rows.is_empty());
        assert!(r.is_drained.unwrap().stop());
    }

    /// Builds an executor that will return these logical data:
    ///
    /// == Schema ==
    /// Col0 (Int)      Col1(Real)
    /// == Call #1 ==
    /// 1               NULL
    /// NULL            7.0
    /// == Call #2 ==
    /// == Call #3 ==
    /// NULL            NULL
    /// (drained)
    fn make_src_executor_using_fixture_1() -> MockExecutor {
        MockExecutor::new(
            vec![FieldTypeTp::LongLong.into(), FieldTypeTp::Double.into()],
            vec![
                BatchExecuteResult {
                    physical_columns: LazyBatchColumnVec::from(vec![
                        VectorValue::Int(vec![None, None, Some(1), None, Some(5)].into()),
                        VectorValue::Real(
                            vec![Real::new(7.0).ok(), Real::new(-5.0).ok(), None, None, None]
                                .into(),
                        ),
                    ]),
                    logical_rows: vec![2, 0],
                    warnings: EvalWarnings::default(),
                    is_drained: Ok(BatchExecIsDrain::Remain),
                },
                BatchExecuteResult {
                    physical_columns: LazyBatchColumnVec::from(vec![
                        VectorValue::Int(vec![None].into()),
                        VectorValue::Real(vec![None].into()),
                    ]),
                    logical_rows: Vec::new(),
                    warnings: EvalWarnings::default(),
                    is_drained: Ok(BatchExecIsDrain::Remain),
                },
                BatchExecuteResult {
                    physical_columns: LazyBatchColumnVec::from(vec![
                        VectorValue::Int(vec![Some(1), None].into()),
                        VectorValue::Real(vec![None, None].into()),
                    ]),
                    logical_rows: vec![1],
                    warnings: EvalWarnings::default(),
                    is_drained: Ok(BatchExecIsDrain::Drain),
                },
            ],
        )
    }

    /// Tests the scenario that there is no predicate or there is a predicate
    /// but always returns true (no data is filtered).
    #[test]
    fn test_no_predicate_or_predicate_always_true() {
        // Build a selection executor without predicate.
        let exec_no_predicate =
            |src_exec: MockExecutor| BatchSelectionExecutor::new_for_test(src_exec, vec![]);

        // Build a selection executor with a predicate that always returns true.
        let exec_predicate_true = |src_exec: MockExecutor| {
            let predicate = RpnExpressionBuilder::new_for_test()
                .push_constant_for_test(1i64)
                .build_for_test();
            BatchSelectionExecutor::new_for_test(src_exec, vec![predicate])
        };

        let executor_builders: Vec<Box<dyn FnOnce(MockExecutor) -> _>> =
            vec![Box::new(exec_no_predicate), Box::new(exec_predicate_true)];

        for exec_builder in executor_builders {
            let src_exec = make_src_executor_using_fixture_1();

            let mut exec = exec_builder(src_exec);

            // The selection executor should return data as it is.

            let r = block_on(exec.next_batch(1));
            assert_eq!(&r.logical_rows, &[2, 0]);
            assert!(r.is_drained.unwrap().is_remain());

            let r = block_on(exec.next_batch(1));
            assert!(r.logical_rows.is_empty());
            assert!(r.is_drained.unwrap().is_remain());

            let r = block_on(exec.next_batch(1));
            assert_eq!(&r.logical_rows, &[1]);
            assert!(r.is_drained.unwrap().stop());
        }
    }

    /// Tests the scenario that the predicate always returns false.
    #[test]
    fn test_predicate_always_false() {
        let src_exec = make_src_executor_using_fixture_1();

        let predicate = RpnExpressionBuilder::new_for_test()
            .push_constant_for_test(0i64)
            .build_for_test();
        let mut exec = BatchSelectionExecutor::new_for_test(src_exec, vec![predicate]);

        // The selection executor should always return empty rows.

        let r = block_on(exec.next_batch(1));
        assert!(r.logical_rows.is_empty());
        assert!(r.is_drained.unwrap().is_remain());

        let r = block_on(exec.next_batch(1));
        assert!(r.logical_rows.is_empty());
        assert!(r.is_drained.unwrap().is_remain());

        let r = block_on(exec.next_batch(1));
        assert!(r.logical_rows.is_empty());
        assert!(r.is_drained.unwrap().stop());
    }

    /// This function returns 1 when the value is even, 0 otherwise.
    #[rpn_fn(nullable)]
    fn is_even(v: Option<&i64>) -> Result<Option<i64>> {
        let r = match v.cloned() {
            None => Some(0),
            Some(v) => {
                if v % 2 == 0 {
                    Some(1)
                } else {
                    Some(0)
                }
            }
        };
        Ok(r)
    }

    /// Builds an executor that will return these logical data:
    ///
    /// == Schema ==
    /// Col0 (Int)      Col1(Int)       Col2(Int)
    /// == Call #1 ==
    /// 4               NULL            1
    /// NULL            NULL            2
    /// 2               4               3
    /// NULL            2               4
    /// == Call #2 ==
    /// == Call #3 ==
    /// NULL            NULL            2
    /// (drained)
    fn make_src_executor_using_fixture_2() -> MockExecutor {
        MockExecutor::new(
            vec![
                FieldTypeTp::LongLong.into(),
                FieldTypeTp::LongLong.into(),
                FieldTypeTp::LongLong.into(),
            ],
            vec![
                BatchExecuteResult {
                    physical_columns: LazyBatchColumnVec::from(vec![
                        VectorValue::Int(vec![Some(2), Some(1), None, Some(4), None].into()),
                        VectorValue::Int(vec![Some(4), None, Some(2), None, None].into()),
                        VectorValue::Int(vec![Some(3), Some(-1), Some(4), Some(1), Some(2)].into()),
                    ]),
                    logical_rows: vec![3, 4, 0, 2],
                    warnings: EvalWarnings::default(),
                    is_drained: Ok(BatchExecIsDrain::Remain),
                },
                BatchExecuteResult {
                    physical_columns: LazyBatchColumnVec::empty(),
                    logical_rows: Vec::new(),
                    warnings: EvalWarnings::default(),
                    is_drained: Ok(BatchExecIsDrain::Remain),
                },
                BatchExecuteResult {
                    physical_columns: LazyBatchColumnVec::from(vec![
                        VectorValue::Int(vec![None, Some(1)].into()),
                        VectorValue::Int(vec![None, Some(-1)].into()),
                        VectorValue::Int(vec![Some(2), Some(42)].into()),
                    ]),
                    logical_rows: vec![0],
                    warnings: EvalWarnings::default(),
                    is_drained: Ok(BatchExecIsDrain::Drain),
                },
            ],
        )
    }

    /// Tests the scenario that the predicate returns both true and false. Rows
    /// that predicate returns false should be removed from the result.
    #[test]
    fn test_predicate_1() {
        let src_exec = make_src_executor_using_fixture_2();

        // Use FnIsEven(column[0]) as the predicate.

        let predicate = RpnExpressionBuilder::new_for_test()
            .push_column_ref_for_test(0)
            .push_fn_call_for_test(is_even_fn_meta(), 1, FieldTypeTp::LongLong)
            .build_for_test();
        let mut exec = BatchSelectionExecutor::new_for_test(src_exec, vec![predicate]);

        let r = block_on(exec.next_batch(1));
        assert_eq!(&r.logical_rows, &[3, 0]);
        assert!(r.is_drained.unwrap().is_remain());

        let r = block_on(exec.next_batch(1));
        assert!(r.logical_rows.is_empty());
        assert!(r.is_drained.unwrap().is_remain());

        let r = block_on(exec.next_batch(1));
        assert!(r.logical_rows.is_empty());
        assert!(r.is_drained.unwrap().stop());
    }

    #[test]
    fn test_predicate_2() {
        let src_exec = make_src_executor_using_fixture_2();

        // Use is_even(column[1]) as the predicate.

        let predicate = RpnExpressionBuilder::new_for_test()
            .push_column_ref_for_test(1)
            .push_fn_call_for_test(is_even_fn_meta(), 1, FieldTypeTp::LongLong)
            .build_for_test();
        let mut exec = BatchSelectionExecutor::new_for_test(src_exec, vec![predicate]);

        let r = block_on(exec.next_batch(1));
        assert_eq!(&r.logical_rows, &[0, 2]);
        assert!(r.is_drained.unwrap().is_remain());

        let r = block_on(exec.next_batch(1));
        assert!(r.logical_rows.is_empty());
        assert!(r.is_drained.unwrap().is_remain());

        let r = block_on(exec.next_batch(1));
        assert!(r.logical_rows.is_empty());
        assert!(r.is_drained.unwrap().stop());
    }

    /// Tests the scenario that there are multiple predicates. Only the row that
    /// all predicates return true should be remained.
    #[test]
    fn test_multiple_predicate_1() {
        // Use [is_even(column[0]), is_even(column[1])] as the predicate.

        let predicate: Vec<_> = (0..=1)
            .map(|offset| {
                move || {
                    RpnExpressionBuilder::new_for_test()
                        .push_column_ref_for_test(offset)
                        .push_fn_call_for_test(is_even_fn_meta(), 1, FieldTypeTp::LongLong)
                        .build_for_test()
                }
            })
            .collect();

        for predicates in [
            vec![predicate[0](), predicate[1]()],
            vec![predicate[1](), predicate[0]()],
        ] {
            let src_exec = make_src_executor_using_fixture_2();
            let mut exec = BatchSelectionExecutor::new_for_test(src_exec, predicates);

            let r = block_on(exec.next_batch(1));
            assert_eq!(&r.logical_rows, &[0]);
            assert!(r.is_drained.unwrap().is_remain());

            let r = block_on(exec.next_batch(1));
            assert!(r.logical_rows.is_empty());
            assert!(r.is_drained.unwrap().is_remain());

            let r = block_on(exec.next_batch(1));
            assert!(r.logical_rows.is_empty());
            assert!(r.is_drained.unwrap().stop());
        }
    }

    #[test]
    fn test_multiple_predicate_2() {
        let predicate: Vec<_> = (0..=2)
            .map(|offset| {
                move || {
                    RpnExpressionBuilder::new_for_test()
                        .push_column_ref_for_test(offset)
                        .push_fn_call_for_test(is_even_fn_meta(), 1, FieldTypeTp::LongLong)
                        .build_for_test()
                }
            })
            .collect();

        for predicates in [
            vec![predicate[0](), predicate[1](), predicate[2]()],
            vec![predicate[1](), predicate[2](), predicate[0]()],
        ] {
            let src_exec = make_src_executor_using_fixture_2();
            let mut exec = BatchSelectionExecutor::new_for_test(src_exec, predicates);

            let r = block_on(exec.next_batch(1));
            assert!(r.logical_rows.is_empty());
            assert!(r.is_drained.unwrap().is_remain());

            let r = block_on(exec.next_batch(1));
            assert!(r.logical_rows.is_empty());
            assert!(r.is_drained.unwrap().is_remain());

            let r = block_on(exec.next_batch(1));
            assert!(r.logical_rows.is_empty());
            assert!(r.is_drained.unwrap().stop());
        }
    }

    fn make_executor_with_predicate_error() -> BatchSelectionExecutor<MockExecutor> {
        /// This function returns error when value is None.
        #[rpn_fn(nullable)]
        fn foo(v: Option<&i64>) -> Result<Option<i64>> {
            match v.cloned() {
                None => Err(other_err!("foo")),
                Some(v) => Ok(Some(v)),
            }
        }

        // The built data is as follows:
        //
        // == Schema ==
        // Col0 (Int)       Col1(Int)
        // == Call #1 ==
        // 4                4
        // 1                2
        // 2                NULL
        // 1                NULL
        // == Call #2 ==
        // (drained)
        let src_exec = MockExecutor::new(
            vec![FieldTypeTp::LongLong.into(), FieldTypeTp::LongLong.into()],
            vec![
                BatchExecuteResult {
                    physical_columns: LazyBatchColumnVec::from(vec![
                        VectorValue::Int(vec![Some(1), Some(4), None, Some(1), Some(2)].into()),
                        VectorValue::Int(vec![None, Some(4), None, Some(2), None].into()),
                    ]),
                    logical_rows: vec![1, 3, 4, 0],
                    warnings: EvalWarnings::default(),
                    is_drained: Ok(BatchExecIsDrain::Remain),
                },
                BatchExecuteResult {
                    physical_columns: LazyBatchColumnVec::from(vec![
                        VectorValue::Int(vec![Some(-5)].into()),
                        VectorValue::Int(vec![Some(5)].into()),
                    ]),
                    logical_rows: Vec::new(),
                    warnings: EvalWarnings::default(),
                    is_drained: Ok(BatchExecIsDrain::Drain),
                },
            ],
        );

        // When evaluating predicates[0], there will be no error. However we will meet
        // errors for predicates[1].

        let predicates = (0..=1)
            .map(|offset| {
                RpnExpressionBuilder::new_for_test()
                    .push_column_ref_for_test(offset)
                    .push_fn_call_for_test(foo_fn_meta(), 1, FieldTypeTp::LongLong)
                    .build_for_test()
            })
            .collect();
        BatchSelectionExecutor::new_for_test(src_exec, predicates)
    }

    #[test]
    fn test_error_after_yield_discards_previously_matched_rows() {
        let mut exec = make_executor_with_predicate_error();
        // The first two rows pass both predicates. The third row fails
        // after the second predicate has already appended a full chunk.
        exec.conditions[1].chunk_size = 2;
        let (result, yields) = run_with_checkpoints(&mut exec);
        assert_eq!(yields, 2);
        assert!(result.logical_rows.is_empty());
        assert!(result.is_drained.unwrap_err().to_string().contains("foo"));
    }

    #[test]
    fn test_predicate_error() {
        let mut exec = make_executor_with_predicate_error();

        // TODO: A more precise result is that the first two rows are returned and error
        // starts from the third row.

        let r = block_on(exec.next_batch(1));
        assert!(r.logical_rows.is_empty());
        r.is_drained.unwrap_err();
    }

    #[test]
    fn test_extra_common_handle_keys() {
        let src = MockExecutor::new(
            vec![FieldTypeTp::LongLong.into(), FieldTypeTp::LongLong.into()],
            vec![BatchExecuteResult {
                physical_columns: LazyBatchColumnVec::with_columns_and_extra_common_handle_keys(
                    vec![
                        VectorValue::Int(
                            vec![Some(10), Some(11), Some(12), Some(13), Some(14), Some(15)].into(),
                        )
                        .into(),
                        VectorValue::Int(
                            vec![Some(20), Some(21), Some(22), Some(23), Some(24), Some(15)].into(),
                        )
                        .into(),
                    ],
                    Some(vec![
                        b"h00".to_vec(),
                        b"h01".to_vec(),
                        b"h02".to_vec(),
                        b"h03".to_vec(),
                        b"h04".to_vec(),
                        b"h05".to_vec(),
                    ]),
                ),
                logical_rows: vec![4, 0, 5, 2, 1, 3],
                warnings: EvalWarnings::default(),
                is_drained: Ok(BatchExecIsDrain::Drain),
            }],
        );

        let mut exec = BatchSelectionExecutor::new_for_test(
            src,
            vec![
                RpnExpressionBuilder::new_for_test()
                    .push_column_ref_for_test(0)
                    .push_fn_call_for_test(is_even_fn_meta(), 1, FieldTypeTp::LongLong)
                    .build_for_test(),
            ],
        );

        let mut r = block_on(exec.next_batch(1));
        assert_eq!(r.logical_rows, vec![4, 0, 2]);
        assert_eq!(
            r.physical_columns.take_extra_common_handle_keys(),
            Some(vec![
                b"h00".to_vec(),
                b"h01".to_vec(),
                b"h02".to_vec(),
                b"h03".to_vec(),
                b"h04".to_vec(),
                b"h05".to_vec(),
            ])
        );
        assert_eq!(r.is_drained.unwrap(), BatchExecIsDrain::Drain);
    }
}
