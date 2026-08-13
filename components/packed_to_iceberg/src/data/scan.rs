// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use api_version::{ApiV2, KvFormat, api_v2::KEYSPACE_PREFIX_LEN};
#[cfg(test)]
use arrow_array::RecordBatch;
use kvengine::{ShardMeta, SnapAccess};
use kvproto::coprocessor::KeyRange;
use rfstore::store::RegionSnapshot;
use tidb_query_common::storage::Storage;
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
    ErrorKind, Result, Schemas,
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
        let mut scanned = scanner.open_shard(ShardScanTask { meta, range }).await?;
        while let Some(batch) = scanned.next_record_batch().await? {
            batches.push(batch.record_batch);
        }
    }
    Ok(batches)
}

pub(super) struct ShardScanTask {
    pub(super) meta: ShardMeta,
    pub(super) range: Range,
}

pub(super) struct ShardBatchScanner {
    pub(super) shard_id: u64,
    to_arrow: Box<dyn NextArrowBatch>,
}

#[async_trait::async_trait]
trait NextArrowBatch: Send {
    async fn next_record_batch(&mut self) -> Result<Option<super::to_arrow::ToArrowBatch>>;
}

#[async_trait::async_trait]
impl<E> NextArrowBatch for ToArrow<E>
where
    E: BatchExecutor + Send,
{
    async fn next_record_batch(&mut self) -> Result<Option<super::to_arrow::ToArrowBatch>> {
        ToArrow::next_record_batch(self).await
    }
}

impl ShardBatchScanner {
    pub(super) async fn next_record_batch(
        &mut self,
    ) -> Result<Option<super::to_arrow::ToArrowBatch>> {
        self.to_arrow.next_record_batch().await
    }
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

    /// Open one shard as a pull-based sequence of bounded Arrow batches.
    pub(super) async fn open_shard(&self, task: ShardScanTask) -> Result<ShardBatchScanner> {
        let shard_id = task.meta.id;
        let ShardScanTask { meta, range } = task;
        let snapshot_range = self.io.open_shard_snapshot_range(meta, &range).await?;
        let PackedSnapshotRange { snap, range } = snapshot_range;
        let range = key_range_from(range.as_range_ref());
        let storage = new_snapshot_tikv_storage(self.read_ts, snap.clone());
        let executor =
            build_packed_export_executor::<ApiV2, _>(&self.schemas, storage, &range, &snap)?;
        let to_arrow = ToArrow::new(executor, self.schemas.clone(), DATA_FILE_DECODE_BATCH_ROWS)?;
        Ok(ShardBatchScanner {
            shard_id,
            to_arrow: Box::new(to_arrow),
        })
    }
}
