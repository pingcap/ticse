// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use tokio::sync::mpsc;

use super::{
    DataFilePartResult, DataFilePipelineWorkEvent, PublishedIcebergTableFacts,
    iceberg_parquet::IcebergParquetWriter, scan::ScannedShardBatch,
};
use crate::{Result, Schemas, context::PackedExportTablePublishedEvent};

/// Pipeline stage that schedules Parquet writes and drains write events.
///
/// Object-writing details stay inside `IcebergParquetWriter`; this stage owns
/// only task/channel lifecycle and the completed data-file result list.
pub(super) struct DataFileWriteStage {
    writer: IcebergParquetWriter,
    seed_sender: Option<mpsc::UnboundedSender<Result<DataFilePipelineWorkEvent>>>,
    pub(super) receiver: mpsc::UnboundedReceiver<Result<DataFilePipelineWorkEvent>>,
    pub(super) receiver_drained: bool,
    pub(super) join_set: tokio::task::JoinSet<Result<()>>,
    results: Vec<DataFilePartResult>,
}

impl DataFileWriteStage {
    /// Create a write stage around the object writer.
    pub(super) fn new(writer: IcebergParquetWriter) -> Self {
        let (sender, receiver) = mpsc::unbounded_channel();
        Self {
            writer,
            seed_sender: Some(sender),
            receiver,
            receiver_drained: false,
            join_set: tokio::task::JoinSet::new(),
            results: Vec::new(),
        }
    }

    /// Return whether a write task still needs to be joined.
    ///
    /// The task may already be finished but still present in the `JoinSet`.
    /// Pipeline work is not complete until these task results are observed.
    pub(super) fn has_unjoined_tasks(&self) -> bool {
        !self.join_set.is_empty()
    }

    /// Return whether the write stage can still affect the pipeline.
    ///
    /// A receiver that has not reached `None` counts as pending work because
    /// buffered write events must be drained after all write tasks finish.
    pub(super) fn has_pending_work(&self) -> bool {
        self.has_unjoined_tasks() || !self.receiver_drained
    }

    /// Close the write stage after no future write task can be spawned.
    ///
    /// This drops only the seed sender. Worker tasks hold their own cloned
    /// senders, so the receiver terminates naturally after buffered events are
    /// consumed and those clones are dropped.
    pub(super) fn close(&mut self) {
        self.seed_sender = None;
    }

    /// Spawn one Parquet data-file write task for a scanned shard batch.
    pub(super) fn spawn_write_task(&mut self, scanned: ScannedShardBatch) {
        let sender = self
            .seed_sender
            .as_ref()
            .expect("write seed sender is available while scan events can spawn writers")
            .clone();
        self.join_set
            .spawn(self.writer.put_data_file(sender, scanned));
    }

    /// Record one completed data-file write result for final metadata output.
    pub(super) fn record_result(&mut self, result: DataFilePartResult) {
        self.results.push(result);
    }

    /// Drain completed data-file results from the stage.
    fn take_results(&mut self) -> Vec<DataFilePartResult> {
        std::mem::take(&mut self.results)
    }

    /// Publish completed data-file results through the stage's writer.
    pub(super) async fn publish(
        &mut self,
        schema: Arc<Schemas>,
    ) -> Result<(PackedExportTablePublishedEvent, PublishedIcebergTableFacts)> {
        let descriptors = self
            .take_results()
            .into_iter()
            .map(|result| result.descriptor)
            .collect();
        self.writer.publish(descriptors, schema).await
    }
}
