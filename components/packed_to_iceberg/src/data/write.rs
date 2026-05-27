// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use iceberg::spec::DataFile as IcebergSpecDataFile;
use tokio::sync::mpsc;

use super::{
    DataFilePartResult, DataFilePipelineConfig, DataFilePipelineWorkEvent, IcebergTableLocation,
    ObjectLocation, ParquetFileStat, PipelinePerfEvent, PipelinePerfEventKind, ScannedDataBatch,
    empty_arrow_batch, scan::ScannedShardBatch,
};
use crate::{ErrorKind, Result, ResultContext, Schemas, context::PackedExportIo};

async fn write_data_file_part_task(
    io: Arc<PackedExportIo>,
    sender: mpsc::UnboundedSender<Result<DataFilePipelineWorkEvent>>,
    data_location: ObjectLocation,
    shard_id: u64,
    batch_idx: usize,
    scanned: ScannedDataBatch,
) -> Result<()> {
    send_write_event(
        &sender,
        DataFilePipelineWorkEvent::Perf(PipelinePerfEvent::new(
            PipelinePerfEventKind::ParquetEncodeStarted {
                shard_id,
                batch_index: batch_idx,
            },
        )),
    )?;
    let parquet = scanned.batch.encode_parquet_bytes()?;
    let parquet_bytes = u64::try_from(parquet.bytes.len()).with_context(format_args!(
        "failed to report encoded parquet size for shard {shard_id} batch {batch_idx}"
    ))?;
    send_write_event(
        &sender,
        DataFilePipelineWorkEvent::Perf(PipelinePerfEvent::new(
            PipelinePerfEventKind::ParquetEncodeFinished {
                shard_id,
                batch_index: batch_idx,
                parquet_bytes,
            },
        )),
    )?;
    send_write_event(
        &sender,
        DataFilePipelineWorkEvent::Perf(PipelinePerfEvent::new(
            PipelinePerfEventKind::DfsWriteStarted {
                shard_id,
                batch_index: batch_idx,
                parquet_bytes,
            },
        )),
    )?;
    let parquet_facts = io
        .write_parquet_object(&parquet, data_location.key())
        .await?;
    send_write_event(
        &sender,
        DataFilePipelineWorkEvent::Perf(PipelinePerfEvent::new(
            PipelinePerfEventKind::DfsWriteFinished {
                shard_id,
                batch_index: batch_idx,
                parquet_bytes: parquet_facts.file_size_bytes,
            },
        )),
    )?;

    let stat = ParquetFileStat {
        shard_id,
        batch_index: batch_idx,
        row_count: scanned.row_count,
        parquet_bytes: parquet_facts.file_size_bytes,
    };
    send_write_event(
        &sender,
        DataFilePipelineWorkEvent::DataFileWritten(DataFilePartResult {
            descriptor: parquet_facts.describe_at_location(data_location.location())?,
            stat,
        }),
    )?;
    Ok(())
}

fn send_write_event(
    sender: &mpsc::UnboundedSender<Result<DataFilePipelineWorkEvent>>,
    event: DataFilePipelineWorkEvent,
) -> Result<()> {
    sender.send(Ok(event)).map_err(|err| {
        ErrorKind::RawMessage(format!(
            "data file write event receiver closed: {:?}",
            err.0
        ))
        .into()
    })
}

pub(super) struct DataFileWriteStage {
    pub(super) io: Arc<PackedExportIo>,
    config: DataFilePipelineConfig,
    table_root: IcebergTableLocation,
    sender: mpsc::UnboundedSender<Result<DataFilePipelineWorkEvent>>,
    pub(super) receiver: Option<mpsc::UnboundedReceiver<Result<DataFilePipelineWorkEvent>>>,
    pub(super) join_set: tokio::task::JoinSet<Result<()>>,
    results: Vec<DataFilePartResult>,
}

impl DataFileWriteStage {
    pub(super) fn new(
        io: Arc<PackedExportIo>,
        config: DataFilePipelineConfig,
        table_root: IcebergTableLocation,
    ) -> Self {
        let (sender, receiver) = mpsc::unbounded_channel();
        Self {
            io,
            config,
            table_root,
            sender,
            receiver: Some(receiver),
            join_set: tokio::task::JoinSet::new(),
            results: Vec::new(),
        }
    }

    pub(super) fn has_pending_work(&self) -> bool {
        !self.join_set.is_empty() || self.has_pending_events()
    }

    pub(super) fn should_poll_receiver(&self) -> bool {
        self.receiver.is_some()
    }

    fn has_pending_events(&self) -> bool {
        self.receiver.is_some()
    }

    pub(super) fn is_idle(&self) -> bool {
        self.join_set.is_empty()
    }

    pub(super) fn close_receiver(&mut self) {
        if !self.sender.is_closed()
            && let Some(receiver) = &mut self.receiver
        {
            receiver.close();
        }
    }

    pub(super) fn spawn_write_task(&mut self, scanned: ScannedShardBatch) {
        let ScannedShardBatch {
            shard_id,
            shard_data_sequence,
            batch_idx,
            scanned,
        } = scanned;
        let data_location = self.table_root.data_location_for_shard_data(
            self.config.cluster_id,
            shard_id,
            shard_data_sequence,
            batch_idx,
        );
        let io = self.io.clone();
        let sender = self.sender.clone();
        self.join_set.spawn(async move {
            write_data_file_part_task(io, sender, data_location, shard_id, batch_idx, scanned).await
        });
    }

    pub(super) fn record_result(&mut self, result: DataFilePartResult) {
        self.results.push(result);
    }

    pub(super) fn take_results(&mut self) -> Vec<DataFilePartResult> {
        std::mem::take(&mut self.results)
    }
}

pub(super) async fn write_empty_data_file(
    io: Arc<PackedExportIo>,
    data_location: ObjectLocation,
    schema: Arc<Schemas>,
) -> Result<IcebergSpecDataFile> {
    let parquet = empty_arrow_batch(schema)?.encode_parquet_bytes()?;
    let parquet_facts = io
        .write_parquet_object(&parquet, data_location.key())
        .await?;
    parquet_facts.describe_at_location(data_location.location())
}
