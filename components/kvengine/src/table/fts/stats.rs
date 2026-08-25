// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::time::Instant;

use async_trait::async_trait;

use crate::table::{
    Result,
    columnar::{Block, ColumnarFilterReader, ColumnarReader, ColumnarRuntimeStats},
    schema_file::Schema,
};

/// Runtime statistics collected by one or more FTS shard readers.
///
/// Time fields are cumulative active CPU/wait time measured at the
/// reader boundary named by the field; they are not statement wall-clock latency.
///
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct FtsRuntimeStats {
    // Query and shard summary.
    /// Number of FTS shard readers represented by this summary.
    pub shard_count: u64,
    /// Cumulative active time in the outermost FTS shard reader.
    pub shard_query_time_sum_ns: u64,
    /// Number of shards that used the full fallback path.
    pub full_fallback_shard_count: u64,
    /// Cumulative outermost-reader active time for full fallback shards.
    pub full_fallback_query_time_sum_ns: u64,
    /// Number of query tokens produced while constructing this FTS query.
    ///
    /// This is a query property. Every shard represented by one executor must
    /// report the same value, so merge keeps one value instead of adding it.
    pub query_token_count: u64,

    // Indexed path.
    /// The index-path counters follow this pipeline:
    /// Tantivy ResultIter yields matching documents
    ///              tantivy_match_count
    ///                       │
    ///                       │ source-local MVCC visibility + handle range checks
    ///                       ▼
    ///           index_source_visible_count
    ///                       │
    ///                       │ soft TopK
    ///                       ▼
    ///     index_cross_source_mvcc_input_count
    ///                       │
    ///                       │ cross-source MVCC deduplication
    ///                       ▼
    ///     index_cross_source_mvcc_output_count
    ///                       │
    ///                       │ final TopK
    ///                       ▼
    ///              final index hits
    /// Cumulative time spent in the complete FTS index path.
    pub index_query_time_sum_ns: u64,
    /// Cumulative time spent preparing delta and stable index search sources,
    /// including global BM25 statistics, before collecting hits.
    pub index_prepare_time_sum_ns: u64,
    /// Number of Tantivy index instances for which `search_new` was invoked.
    pub tantivy_index_count: u64,
    /// Number of documents yielded by Tantivy result iterators.
    pub tantivy_match_count: u64,
    /// Number of Tantivy matches that pass source-local visibility and handle
    /// range checks.
    pub index_source_visible_count: u64,
    /// Number of candidates entering the newer-version check after soft TopK.
    pub index_cross_source_mvcc_input_count: u64,
    /// Number of candidates remaining after the newer-version check and before
    /// final TopK.
    pub index_cross_source_mvcc_output_count: u64,
    /// Cumulative time spent checking candidates for newer versions in other
    /// index sources.
    pub index_cross_source_mvcc_time_sum_ns: u64,

    // Merge and MVCC.
    /// Number of indexed rows actually consumed by the merge reader.
    pub index_hit_count: u64,
    /// Number of unindexed rows actually consumed by the merge reader.
    pub unindexed_read_count: u64,
    /// Cumulative time spent seeking and reading unindexed child readers.
    pub unindexed_read_time_sum_ns: u64,
    /// Number of visible rows emitted by the merge and MVCC stage.
    pub merge_mvcc_output_count: u64,
    /// Inclusive cumulative time spent in the merge and MVCC stage.
    pub merge_mvcc_time_sum_ns: u64,

    // Fallback evaluation.
    /// Number of rows evaluated by a fallback evaluator.
    pub fallback_eval_count: u64,
    /// Number of fallback evaluations that matched before result trimming.
    pub fallback_match_count: u64,
    /// Cumulative fallback reader self time, excluding inner-reader reads.
    pub fallback_eval_time_sum_ns: u64,

    // Filter output and row lookup.
    /// Number of candidate rows emitted by the FTS filter stage.
    pub fts_candidate_count: u64,
    /// Whether at least one exact row lookup call was made.
    pub used_row_lookup: bool,
    /// Cumulative time spent in exact row lookup calls.
    pub row_lookup_time_sum_ns: u64,
}

impl FtsRuntimeStats {
    /// Adds another independent statistics snapshot into this one.
    pub fn merge(&mut self, other: &Self) {
        if other.shard_count > 0 {
            if self.shard_count == 0 {
                self.query_token_count = other.query_token_count;
            } else {
                debug_assert_eq!(self.query_token_count, other.query_token_count);
            }
        }
        self.shard_count += other.shard_count;
        self.shard_query_time_sum_ns += other.shard_query_time_sum_ns;
        self.full_fallback_shard_count += other.full_fallback_shard_count;
        self.full_fallback_query_time_sum_ns += other.full_fallback_query_time_sum_ns;

        self.index_query_time_sum_ns += other.index_query_time_sum_ns;
        self.index_prepare_time_sum_ns += other.index_prepare_time_sum_ns;
        self.tantivy_index_count += other.tantivy_index_count;
        self.tantivy_match_count += other.tantivy_match_count;
        self.index_source_visible_count += other.index_source_visible_count;
        self.index_cross_source_mvcc_input_count += other.index_cross_source_mvcc_input_count;
        self.index_cross_source_mvcc_output_count += other.index_cross_source_mvcc_output_count;
        self.index_cross_source_mvcc_time_sum_ns += other.index_cross_source_mvcc_time_sum_ns;

        self.index_hit_count += other.index_hit_count;
        self.unindexed_read_count += other.unindexed_read_count;
        self.unindexed_read_time_sum_ns += other.unindexed_read_time_sum_ns;

        self.merge_mvcc_output_count += other.merge_mvcc_output_count;
        self.merge_mvcc_time_sum_ns += other.merge_mvcc_time_sum_ns;

        self.fallback_eval_count += other.fallback_eval_count;
        self.fallback_match_count += other.fallback_match_count;
        self.fallback_eval_time_sum_ns += other.fallback_eval_time_sum_ns;

        self.fts_candidate_count += other.fts_candidate_count;
        self.used_row_lookup |= other.used_row_lookup;
        self.row_lookup_time_sum_ns += other.row_lookup_time_sum_ns;
    }
}

#[inline]
pub(crate) fn elapsed_ns(start: Instant) -> u64 {
    start.elapsed().as_nanos() as u64
}

/// Identifies which FTS input path supplied rows to the merge reader.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FtsMergeInputKind {
    /// Rows materialized from Tantivy index hits.
    Indexed,
    /// Rows read from storage that still require fallback evaluation.
    Unindexed,
}

/// Marks an ordinary columnar source as unindexed FTS merge input.
pub(crate) struct FtsUnindexedReader {
    inner: Box<dyn ColumnarReader>,
    runtime_stats: FtsRuntimeStats,
}

impl FtsUnindexedReader {
    pub(crate) fn new(inner: Box<dyn ColumnarReader>) -> Self {
        Self {
            inner,
            runtime_stats: FtsRuntimeStats::default(),
        }
    }
}

#[async_trait]
impl ColumnarReader for FtsUnindexedReader {
    fn schema(&self) -> &Schema {
        self.inner.schema()
    }

    async fn seek(&mut self, handle: &[u8]) -> Result<()> {
        let start = Instant::now();
        let result = self.inner.seek(handle).await;
        self.runtime_stats.unindexed_read_time_sum_ns += elapsed_ns(start);
        result
    }

    async fn read(&mut self, block: &mut Block, limit: usize) -> Result<usize> {
        let start = Instant::now();
        let result = self.inner.read(block, limit).await;
        self.runtime_stats.unindexed_read_time_sum_ns += elapsed_ns(start);
        result
    }

    fn reset(&mut self) -> Result<()> {
        self.inner.reset()
    }

    fn get_remote_segments(&self) -> Result<(Vec<crate::ia::types::FileSegmentIdent>, usize)> {
        self.inner.get_remote_segments()
    }

    fn runtime_stats(&self) -> ColumnarRuntimeStats {
        self.inner.runtime_stats()
    }

    fn fts_runtime_stats(&self) -> FtsRuntimeStats {
        let mut stats = self.runtime_stats;
        stats.merge(&self.inner.fts_runtime_stats());
        stats
    }

    fn fts_merge_input_kind(&self) -> Option<FtsMergeInputKind> {
        Some(FtsMergeInputKind::Unindexed)
    }
}

/// Measures the inclusive merge and MVCC stage around a filter reader.
///
/// `ColumnarMergeReader::seek` eagerly loads the first block from every child.
/// This wrapper stores the requested range and applies it inside the next
/// `try_read_block`, so that preload work is covered by both this stage timer
/// and the outer shard timer.
pub(crate) struct FtsMergeMvccReader<R> {
    inner: R,
    runtime_stats: FtsRuntimeStats,
    pending_range: Option<FtsPendingRange>,
}

enum FtsPendingRange {
    Common {
        start_handle: Vec<u8>,
        end_handle: Vec<u8>,
    },
    Int {
        start_handle: i64,
        end_handle: Option<i64>,
    },
}

impl<R> FtsMergeMvccReader<R> {
    pub(crate) fn new(inner: R) -> Self {
        Self {
            inner,
            runtime_stats: FtsRuntimeStats::default(),
            pending_range: None,
        }
    }
}

#[async_trait]
impl<R: ColumnarFilterReader> ColumnarFilterReader for FtsMergeMvccReader<R> {
    async fn set_handle_range(&mut self, start_handle: &[u8], end_handle: &[u8]) -> Result<()> {
        self.pending_range = Some(FtsPendingRange::Common {
            start_handle: start_handle.to_vec(),
            end_handle: end_handle.to_vec(),
        });
        Ok(())
    }

    async fn set_int_handle_range(
        &mut self,
        start_handle: i64,
        end_handle: Option<i64>,
    ) -> Result<()> {
        self.pending_range = Some(FtsPendingRange::Int {
            start_handle,
            end_handle,
        });
        Ok(())
    }

    fn get_schema(&self) -> &Schema {
        self.inner.get_schema()
    }

    fn reset(&mut self) {
        self.pending_range = None;
        self.inner.reset();
    }

    fn get_remote_segment_stats(&self) -> Result<(usize, usize)> {
        self.inner.get_remote_segment_stats()
    }

    async fn prefetch_ia_remote_segments(
        &mut self,
        tag: &str,
        ia_mgr: &crate::ia::manager::IaManager,
        keyspace_id: u32,
        timeout: std::time::Duration,
    ) -> Result<Option<f64>> {
        self.inner
            .prefetch_ia_remote_segments(tag, ia_mgr, keyspace_id, timeout)
            .await
    }

    async fn try_read_block(&mut self, block: &mut Block, limit: usize) -> Result<(usize, bool)> {
        let start = Instant::now();
        let range_result = match self.pending_range.take() {
            Some(FtsPendingRange::Common {
                start_handle,
                end_handle,
            }) => {
                self.inner
                    .set_handle_range(&start_handle, &end_handle)
                    .await
            }
            Some(FtsPendingRange::Int {
                start_handle,
                end_handle,
            }) => {
                self.inner
                    .set_int_handle_range(start_handle, end_handle)
                    .await
            }
            None => Ok(()),
        };
        if let Err(error) = range_result {
            self.runtime_stats.merge_mvcc_time_sum_ns += elapsed_ns(start);
            return Err(error);
        }
        let result = self.inner.try_read_block(block, limit).await;
        self.runtime_stats.merge_mvcc_time_sum_ns += elapsed_ns(start);
        if let Ok((rows, _)) = result {
            self.runtime_stats.merge_mvcc_output_count += rows as u64;
        }
        result
    }

    fn runtime_stats(&self) -> ColumnarRuntimeStats {
        self.inner.runtime_stats()
    }

    fn fts_runtime_stats(&self) -> FtsRuntimeStats {
        let mut stats = self.runtime_stats;
        stats.merge(&self.inner.fts_runtime_stats());
        stats
    }
}

/// Measures the active time of the outermost reader for one FTS shard.
pub(crate) struct FtsQueryStatsReader {
    inner: Box<dyn ColumnarFilterReader>,
    is_full_fallback: bool,
    runtime_stats: FtsRuntimeStats,
}

impl FtsQueryStatsReader {
    pub(crate) fn new(
        inner: Box<dyn ColumnarFilterReader>,
        is_full_fallback: bool,
        query_token_count: u64,
    ) -> Self {
        let runtime_stats = FtsRuntimeStats {
            shard_count: 1,
            full_fallback_shard_count: u64::from(is_full_fallback),
            query_token_count,
            ..FtsRuntimeStats::default()
        };
        Self {
            inner,
            is_full_fallback,
            runtime_stats,
        }
    }
}

#[async_trait]
impl ColumnarFilterReader for FtsQueryStatsReader {
    async fn set_handle_range(&mut self, start_handle: &[u8], end_handle: &[u8]) -> Result<()> {
        self.inner.set_handle_range(start_handle, end_handle).await
    }

    async fn set_int_handle_range(
        &mut self,
        start_handle: i64,
        end_handle: Option<i64>,
    ) -> Result<()> {
        self.inner
            .set_int_handle_range(start_handle, end_handle)
            .await
    }

    fn get_schema(&self) -> &Schema {
        self.inner.get_schema()
    }

    fn reset(&mut self) {
        self.inner.reset();
    }

    fn get_remote_segment_stats(&self) -> Result<(usize, usize)> {
        self.inner.get_remote_segment_stats()
    }

    async fn prefetch_ia_remote_segments(
        &mut self,
        tag: &str,
        ia_mgr: &crate::ia::manager::IaManager,
        keyspace_id: u32,
        timeout: std::time::Duration,
    ) -> Result<Option<f64>> {
        self.inner
            .prefetch_ia_remote_segments(tag, ia_mgr, keyspace_id, timeout)
            .await
    }

    async fn try_read_block(&mut self, block: &mut Block, limit: usize) -> Result<(usize, bool)> {
        let start = Instant::now();
        let result = self.inner.try_read_block(block, limit).await;
        let elapsed = elapsed_ns(start);
        self.runtime_stats.shard_query_time_sum_ns += elapsed;
        if self.is_full_fallback {
            self.runtime_stats.full_fallback_query_time_sum_ns += elapsed;
        }
        result
    }

    fn runtime_stats(&self) -> ColumnarRuntimeStats {
        self.inner.runtime_stats()
    }

    fn fts_runtime_stats(&self) -> FtsRuntimeStats {
        let mut stats = self.runtime_stats;
        stats.merge(&self.inner.fts_runtime_stats());
        stats
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use async_trait::async_trait;
    use tidb_query_datatype::FieldTypeTp;

    use super::{FtsMergeMvccReader, FtsQueryStatsReader, FtsRuntimeStats, FtsUnindexedReader};
    use crate::table::{
        Error,
        columnar::{Block, ColumnarFilterReader, ColumnarReader, MockColumnarFilterReader},
        fts::{
            IntPk,
            test_util::{SchemaBuilder, new_block},
        },
        schema_file::Schema,
    };

    struct ErrorFilterReader {
        schema: Schema,
    }

    struct SlowColumnarReader {
        schema: Schema,
    }

    #[async_trait]
    impl ColumnarReader for SlowColumnarReader {
        fn schema(&self) -> &Schema {
            &self.schema
        }

        async fn seek(&mut self, _handle: &[u8]) -> Result<(), Error> {
            tokio::time::sleep(Duration::from_millis(1)).await;
            Ok(())
        }

        async fn read(&mut self, _block: &mut Block, _limit: usize) -> Result<usize, Error> {
            tokio::time::sleep(Duration::from_millis(1)).await;
            Ok(0)
        }
    }

    #[async_trait]
    impl ColumnarFilterReader for ErrorFilterReader {
        async fn set_handle_range(
            &mut self,
            _start_handle: &[u8],
            _end_handle: &[u8],
        ) -> Result<(), Error> {
            Ok(())
        }

        async fn set_int_handle_range(
            &mut self,
            _start_handle: i64,
            _end_handle: Option<i64>,
        ) -> Result<(), Error> {
            Ok(())
        }

        fn get_schema(&self) -> &Schema {
            &self.schema
        }

        async fn try_read_block(
            &mut self,
            _block: &mut Block,
            _limit: usize,
        ) -> Result<(usize, bool), Error> {
            tokio::time::sleep(Duration::from_millis(1)).await;
            Err(Error::Other("injected read error".to_string()))
        }
    }

    #[test]
    fn runtime_stats_merge_uses_sum_boolean_or_and_one_query_token_count() {
        let mut lhs = FtsRuntimeStats {
            shard_count: 2,
            shard_query_time_sum_ns: 3,
            full_fallback_shard_count: 4,
            full_fallback_query_time_sum_ns: 5,
            query_token_count: 18,
            index_query_time_sum_ns: 1,
            index_prepare_time_sum_ns: 19,
            tantivy_index_count: 6,
            tantivy_match_count: 20,
            index_source_visible_count: 21,
            index_cross_source_mvcc_input_count: 23,
            index_cross_source_mvcc_output_count: 24,
            index_cross_source_mvcc_time_sum_ns: 22,
            index_hit_count: 9,
            unindexed_read_count: 10,
            unindexed_read_time_sum_ns: 11,
            merge_mvcc_output_count: 8,
            merge_mvcc_time_sum_ns: 7,
            fallback_eval_count: 12,
            fallback_match_count: 14,
            fallback_eval_time_sum_ns: 13,
            fts_candidate_count: 15,
            used_row_lookup: false,
            row_lookup_time_sum_ns: 16,
        };
        lhs.merge(&FtsRuntimeStats {
            shard_count: 3,
            shard_query_time_sum_ns: 4,
            full_fallback_shard_count: 5,
            full_fallback_query_time_sum_ns: 6,
            query_token_count: 18,
            index_query_time_sum_ns: 2,
            index_prepare_time_sum_ns: 20,
            tantivy_index_count: 7,
            tantivy_match_count: 21,
            index_source_visible_count: 22,
            index_cross_source_mvcc_input_count: 24,
            index_cross_source_mvcc_output_count: 25,
            index_cross_source_mvcc_time_sum_ns: 23,
            index_hit_count: 10,
            unindexed_read_count: 11,
            unindexed_read_time_sum_ns: 12,
            merge_mvcc_output_count: 9,
            merge_mvcc_time_sum_ns: 8,
            fallback_eval_count: 13,
            fallback_match_count: 15,
            fallback_eval_time_sum_ns: 14,
            fts_candidate_count: 16,
            used_row_lookup: true,
            row_lookup_time_sum_ns: 17,
        });

        assert_eq!(
            lhs,
            FtsRuntimeStats {
                shard_count: 5,
                shard_query_time_sum_ns: 7,
                full_fallback_shard_count: 9,
                full_fallback_query_time_sum_ns: 11,
                query_token_count: 18,
                index_query_time_sum_ns: 3,
                index_prepare_time_sum_ns: 39,
                tantivy_index_count: 13,
                tantivy_match_count: 41,
                index_source_visible_count: 43,
                index_cross_source_mvcc_input_count: 47,
                index_cross_source_mvcc_output_count: 49,
                index_cross_source_mvcc_time_sum_ns: 45,
                index_hit_count: 19,
                unindexed_read_count: 21,
                unindexed_read_time_sum_ns: 23,
                merge_mvcc_output_count: 17,
                merge_mvcc_time_sum_ns: 15,
                fallback_eval_count: 25,
                fallback_match_count: 29,
                fallback_eval_time_sum_ns: 27,
                fts_candidate_count: 31,
                used_row_lookup: true,
                row_lookup_time_sum_ns: 33,
            }
        );
    }

    #[tokio::test]
    async fn unindexed_reader_times_seek_and_read_with_stable_snapshots() {
        let schema = SchemaBuilder::<IntPk>::new(1).schema();
        let mut reader = FtsUnindexedReader::new(Box::new(SlowColumnarReader {
            schema: schema.clone(),
        }));
        let mut block = Block::new(&schema);

        reader.seek(&[]).await.unwrap();
        let after_seek = reader.fts_runtime_stats();
        assert!(after_seek.unindexed_read_time_sum_ns > 0);

        assert_eq!(reader.read(&mut block, 32).await.unwrap(), 0);
        let after_read = reader.fts_runtime_stats();
        assert!(after_read.unindexed_read_time_sum_ns > after_seek.unindexed_read_time_sum_ns);
        assert_eq!(reader.fts_runtime_stats(), after_read);
    }

    #[tokio::test]
    async fn query_stats_count_one_full_fallback_shard_and_stable_snapshots() {
        let schema = SchemaBuilder::<IntPk>::new(1)
            .column(1, FieldTypeTp::LongLong)
            .schema();
        let source = new_block::<IntPk>(&schema, |row| {
            row(1, 10, false, |datum| datum(1));
        });
        let inner = MockColumnarFilterReader::new(schema.clone(), source);
        let mut reader = FtsQueryStatsReader::new(Box::new(inner), true, 7);
        let mut output = Block::new(&schema);

        assert_eq!(
            reader.try_read_block(&mut output, 32).await.unwrap(),
            (1, true)
        );
        let first_snapshot = reader.fts_runtime_stats();
        assert_eq!(first_snapshot.shard_count, 1);
        assert_eq!(first_snapshot.full_fallback_shard_count, 1);
        assert_eq!(first_snapshot.query_token_count, 7);
        assert_eq!(
            first_snapshot.shard_query_time_sum_ns,
            first_snapshot.full_fallback_query_time_sum_ns
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
        assert_eq!(reader.fts_runtime_stats(), first_snapshot);
    }

    #[tokio::test]
    async fn merge_mvcc_stats_count_successful_output() {
        let schema = SchemaBuilder::<IntPk>::new(1)
            .column(1, FieldTypeTp::LongLong)
            .schema();
        let source = new_block::<IntPk>(&schema, |row| {
            row(1, 10, false, |datum| datum(1));
            row(2, 10, false, |datum| datum(2));
        });
        let inner = MockColumnarFilterReader::new(schema.clone(), source);
        let mut reader = FtsMergeMvccReader::new(inner);
        let mut output = Block::new(&schema);

        assert_eq!(
            reader.try_read_block(&mut output, 32).await.unwrap(),
            (2, true)
        );
        let stats = reader.fts_runtime_stats();
        assert_eq!(stats.merge_mvcc_output_count, 2);
    }

    #[tokio::test]
    async fn query_and_merge_timers_include_error_calls() {
        let schema = SchemaBuilder::<IntPk>::new(1).schema();
        let merge = FtsMergeMvccReader::new(ErrorFilterReader {
            schema: schema.clone(),
        });
        let mut reader = FtsQueryStatsReader::new(Box::new(merge), true, 7);
        let mut output = Block::new(&schema);

        reader.try_read_block(&mut output, 32).await.unwrap_err();
        let stats = reader.fts_runtime_stats();
        assert_eq!(stats.shard_count, 1);
        assert_eq!(stats.full_fallback_shard_count, 1);
        assert_eq!(
            stats.shard_query_time_sum_ns,
            stats.full_fallback_query_time_sum_ns
        );
        assert!(stats.merge_mvcc_time_sum_ns > 0);
        assert_eq!(stats.merge_mvcc_output_count, 0);
    }
}
