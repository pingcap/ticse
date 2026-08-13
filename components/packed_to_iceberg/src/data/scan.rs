// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use api_version::{ApiV2, KvFormat, api_v2::KEYSPACE_PREFIX_LEN};
use arrow_array::RecordBatch;
use kvengine::{ShardMeta, SnapAccess};
use kvproto::coprocessor::KeyRange;
use rfstore::store::RegionSnapshot;
use tidb_query_common::{execute_stats::ExecuteStats, storage::Storage};
use tidb_query_datatype::{codec::table::decode_record_key_handle_range, expr::EvalConfig};
use tidb_query_executors::{
    BatchEnsureDecodedExecutor, BatchProjectionExecutor, BatchTableScanExecutor, ColumnarScanner,
    build_columnar_scanner, columnar_output_offsets, interface::BatchExecutor,
};
use tikv::{coprocessor::dag::TikvStorage, storage::txn::CloudStore};
use tikv_util::codec::number::NumberEncoder;
use txn_types::{TimeStamp, TsSet};

use super::{DATA_FILE_DECODE_BATCH_ROWS, to_arrow::ToArrow};
#[cfg(test)]
use crate::ResolvedExportTable;
use crate::{
    ErrorKind, Result, ResultContext, Schemas,
    context::PackedExportIo,
    snapshot_reader::PackedSnapshotRange,
    utils::{Range, RangeRef},
};

fn new_snapshot_tikv_storage(
    read_ts: TimeStamp,
    snap: SnapAccess,
) -> TikvStorage<CloudStore<RegionSnapshot>> {
    let snapshot = RegionSnapshot::from_snapshot(snap, None, None);
    let store = CloudStore::new(snapshot, read_ts.into_inner(), TsSet::All, false);
    TikvStorage::new(store, false)
}

fn key_range_from(range: RangeRef<'_>) -> KeyRange {
    let mut key_range = KeyRange::default();
    key_range.set_start(range.start().to_vec());
    key_range.set_end(range.end().to_vec());
    key_range
}

fn build_packed_export_executor<F: KvFormat, S: Storage>(
    schema: &Schemas,
    storage: S,
    range: &KeyRange,
    columnar_snap: &SnapAccess,
) -> Result<impl BatchExecutor<StorageStats = S::Statistics>> {
    let table_scan_request = build_table_scan(schema);
    let eval_config = Arc::new(EvalConfig::default());
    let columnar_scanner = build_packed_export_columnar_scanner(
        columnar_snap,
        range,
        &table_scan_request,
        storage.get_read_ts(),
    )?;
    let table_scan_executor = BatchTableScanExecutor::<_, F>::new_force_columnar(
        storage,
        eval_config.clone(),
        table_scan_request,
        columnar_scanner,
    )
    .map_err(|err| {
        ErrorKind::RawMessage(
            format_args!("failed to build packed export table scan executor: {err}").to_string(),
        )
    })?;
    let projection_executor = BatchProjectionExecutor::new(
        eval_config.clone(),
        table_scan_executor,
        build_export_projection_exprs(schema),
    )
    .map_err(|err| {
        ErrorKind::RawMessage(
            format_args!("failed to build packed export coprocessor projection: {err}").to_string(),
        )
    })?;
    Ok(BatchEnsureDecodedExecutor::new(eval_config, projection_executor).collect_summary(0))
}

fn build_packed_export_columnar_scanner(
    snap: &SnapAccess,
    range: &KeyRange,
    table_scan: &tipb::TableScan,
    read_ts: u64,
) -> Result<ColumnarScanner> {
    if let Some(scanner) =
        build_columnar_scanner(Some(snap), std::slice::from_ref(range), table_scan, read_ts)
            .map_err(|err| {
                ErrorKind::RawMessage(
                    format_args!("failed to build packed export columnar scanner: {err}")
                        .to_string(),
                )
            })?
    {
        return Ok(scanner);
    }

    let start_table_key = &range.start[KEYSPACE_PREFIX_LEN..];
    let end_table_key = &range.end[KEYSPACE_PREFIX_LEN..];
    let handle_range = decode_record_key_handle_range(
        start_table_key,
        end_table_key,
        !table_scan.get_primary_column_ids().is_empty(),
    )
    .map_err(|err| {
        ErrorKind::RawMessage(
            format_args!("failed to build packed export handle range: {err}").to_string(),
        )
    })?;
    let reader = snap
        .new_row_backed_columnar_mvcc_reader(
            table_scan.get_table_id(),
            table_scan.get_columns(),
            table_scan.get_primary_column_ids(),
            read_ts,
        )
        .map_err(|err| {
            ErrorKind::RawMessage(
                format_args!("failed to build packed export row-backed reader: {err}").to_string(),
            )
        })?;
    Ok(ColumnarScanner::new(
        Box::new(reader),
        columnar_output_offsets(table_scan),
        ApiV2::get_u32_keyspace_id_by_key(&range.start).unwrap(),
        range.start.clone(),
        handle_range,
    ))
}

fn build_table_scan(schema: &Schemas) -> tipb::TableScan {
    let mut table_scan = tipb::TableScan::default();
    table_scan.set_table_id(schema.table_id());
    table_scan.set_columns(
        schema
            .tipb_scan_columns()
            .cloned()
            .collect::<Vec<_>>()
            .into(),
    );
    table_scan.set_primary_column_ids(schema.primary_column_ids().to_vec());
    table_scan.set_primary_prefix_column_ids(schema.primary_prefix_column_ids().to_vec());
    table_scan
}

fn build_export_projection_exprs(schema: &Schemas) -> Vec<tipb::Expr> {
    schema
        .export_column_scan_offsets()
        .iter()
        .map(|offset| {
            let mut expr = tipb::Expr::default();
            expr.set_tp(tipb::ExprType::ColumnRef);
            expr.mut_val()
                .encode_i64(*offset as i64)
                .expect("encoding column reference offset into Vec cannot fail");
            expr
        })
        .collect()
}

#[cfg(test)]
pub(crate) async fn scan_table_arrow_batches(
    io: Arc<PackedExportIo>,
    read_ts: TimeStamp,
    table: ResolvedExportTable,
    shard_ranges: Vec<(ShardMeta, Range)>,
) -> Result<Vec<RecordBatch>> {
    let schema = Arc::new(Schemas::new(&table)?);
    let scanner = ShardScanner::new(io, read_ts, schema);
    let mut batches = Vec::new();
    for (meta, range) in shard_ranges {
        if let Some(scanned) = scanner.scan_shard(ShardScanTask { meta, range }).await? {
            batches.push(scanned.record_batch);
        }
    }
    Ok(batches)
}

pub(super) struct ShardScanTask {
    pub(super) meta: ShardMeta,
    pub(super) range: Range,
}

pub(super) struct ScannedShard {
    pub(super) shard_id: u64,
    pub(super) shard_data_sequence: u64,
    pub(super) record_batch: RecordBatch,
    pub(super) row_count: u64,
    pub(super) executor_stats: ExecuteStats,
    pub(super) scan_decode_elapsed: Duration,
}

/// Shared scan dependencies cloned into each complete shard export task.
#[derive(Clone)]
pub(super) struct ShardScanner {
    io: Arc<PackedExportIo>,
    read_ts: TimeStamp,
    schemas: Arc<Schemas>,
}

impl ShardScanner {
    pub(super) fn new(io: Arc<PackedExportIo>, read_ts: TimeStamp, schemas: Arc<Schemas>) -> Self {
        Self {
            io,
            read_ts,
            schemas,
        }
    }

    /// Scan and decode one complete shard into at most one Arrow batch.
    ///
    /// Snapshot and executor state is scoped to the inner block, so it is
    /// released before the returned batch enters Parquet encoding.
    pub(super) async fn scan_shard(&self, task: ShardScanTask) -> Result<Option<ScannedShard>> {
        let started = Instant::now();
        let shard_id = task.meta.id;
        let shard_data_sequence = task.meta.data_persisted_log_index();
        let ShardScanTask { meta, range } = task;
        let output = {
            let snapshot_range = self.io.open_shard_snapshot_range(meta, &range).await?;
            let PackedSnapshotRange { snap, range } = snapshot_range;
            let range = key_range_from(range.as_range_ref());
            tikv_util::init_task_local(async {
                let storage = new_snapshot_tikv_storage(self.read_ts, snap.clone());
                let executor = build_packed_export_executor::<ApiV2, _>(
                    &self.schemas,
                    storage,
                    &range,
                    &snap,
                )?;
                let mut to_arrow =
                    ToArrow::new(executor, self.schemas.clone(), DATA_FILE_DECODE_BATCH_ROWS)?;
                to_arrow.next_record_batch().await
            })
            .await?
        };
        let Some(super::to_arrow::ToArrowBatch {
            record_batch,
            executor_stats,
        }) = output
        else {
            return Ok(None);
        };
        let row_count = u64::try_from(record_batch.num_rows()).with_context(format_args!(
            "failed to report row count for {}.{} data file shard",
            self.schemas.database_name(),
            self.schemas.table_name()
        ))?;
        Ok(Some(ScannedShard {
            shard_id,
            shard_data_sequence,
            record_batch,
            row_count,
            executor_stats,
            scan_decode_elapsed: started.elapsed(),
        }))
    }
}
