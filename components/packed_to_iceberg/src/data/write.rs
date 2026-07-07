// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use iceberg::spec::DataFile as IcebergSpecDataFile;
use tokio::sync::mpsc;

use super::{
    FileStat, PipelinePerfEvent, PublishedIcebergTableFacts, iceberg_parquet::IcebergParquetWriter,
    scan::ScannedShardBatch,
};
use crate::{Result, Schemas, context::PackedExportTablePublishedEvent};

pub(super) enum WriteStageEvent {
    DataFileWritten {
        descriptor: IcebergSpecDataFile,
        stat: FileStat,
    },
    Perf(PipelinePerfEvent),
}

/// Pipeline stage that schedules data-file writes and drains write events.
///
/// Object-writing details stay inside `IcebergParquetWriter`; this stage owns
/// only task/channel lifecycle.
pub(super) struct DataFileWriteStage {
    writer: IcebergParquetWriter,
    seed_sender: Option<mpsc::UnboundedSender<Result<WriteStageEvent>>>,
    receiver: mpsc::UnboundedReceiver<Result<WriteStageEvent>>,
    receiver_drained: bool,
    join_set: tokio::task::JoinSet<Result<()>>,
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

    /// Spawn one data-file write task for a scanned shard batch.
    pub(super) fn spawn_write_task(&mut self, scanned: ScannedShardBatch) {
        let sender = self
            .seed_sender
            .as_ref()
            .expect("write seed sender is available while scan events can spawn writers")
            .clone();
        self.join_set
            .spawn(self.writer.put_data_file(sender, scanned));
    }

    pub(super) async fn next_event(&mut self) -> Result<Option<WriteStageEvent>> {
        tokio::select! {
            joined = self.join_set.join_next(), if !self.join_set.is_empty() => {
                joined
                    .expect("write join set is non-empty")
                    .map_err(super::data_file_join_error)??;
                Ok(None)
            }
            written = self.receiver.recv(), if !self.receiver_drained => {
                match written {
                    Some(Ok(event)) => Ok(Some(event)),
                    Some(Err(err)) => Err(err),
                    None => {
                        self.receiver_drained = true;
                        Ok(None)
                    }
                }
            }
        }
    }

    /// Record one completed data-file descriptor for final metadata output.
    pub(super) fn record_data_file(&mut self, descriptor: IcebergSpecDataFile) {
        self.writer.record_data_file(descriptor);
    }

    /// Publish completed data files through the stage's writer.
    pub(super) async fn publish(
        &mut self,
        schema: Arc<Schemas>,
    ) -> Result<(PackedExportTablePublishedEvent, PublishedIcebergTableFacts)> {
        self.writer.publish(schema).await
    }
}
