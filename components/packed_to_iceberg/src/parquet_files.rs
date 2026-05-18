// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

#[cfg(test)]
use std::time::Duration;

use arrow_array::RecordBatch;
use bytes::Bytes;
use parquet::{
    arrow::{ArrowWriter, arrow_writer::ArrowWriterOptions},
    basic::Compression as ParquetCompression,
    file::properties::WriterProperties,
};

use crate::{PackedArrowBatch, Result, ResultContext};

/// One in-memory parquet data file payload built from one Arrow record batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergParquetBytes {
    pub row_count: usize,
    pub bytes: Bytes,
}

/// Minimal persisted-file facts returned after writing one parquet payload to a
/// DFS/object-store key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergDataFileFacts {
    pub object_key: String,
    pub file_size_bytes: u64,
    pub row_count: usize,
}

/// Test-only CPU timing buckets for one in-memory Parquet encode probe.
#[cfg(test)]
#[allow(dead_code)]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct PlaygroundParquetEncodeProfile {
    pub(crate) row_count: usize,
    pub(crate) column_count: usize,
    pub(crate) input_value_count: usize,
    pub(crate) parquet_bytes: usize,
    pub(crate) total_elapsed: Duration,
    pub(crate) schema_elapsed: Duration,
    pub(crate) writer_open_elapsed: Duration,
    pub(crate) row_group_open_elapsed: Duration,
    pub(crate) column_open_elapsed: Duration,
    pub(crate) datum_conversion_elapsed: Duration,
    pub(crate) column_write_elapsed: Duration,
    pub(crate) column_close_elapsed: Duration,
    pub(crate) row_group_finish_columns_elapsed: Duration,
    pub(crate) row_group_close_elapsed: Duration,
    pub(crate) file_finish_elapsed: Duration,
}

impl PackedArrowBatch {
    /// Encode this Arrow batch into one parquet data file payload, ready for a
    /// later DFS/object-store write seam.
    pub(crate) fn encode_parquet_bytes(&self) -> Result<IcebergParquetBytes> {
        encode_record_batch_as_parquet_bytes(
            self.record_batch(),
            self.schema().database_name(),
            self.schema().table_name(),
        )
    }
}

fn encode_record_batch_as_parquet_bytes(
    record_batch: &RecordBatch,
    database_name: &str,
    table_name: &str,
) -> Result<IcebergParquetBytes> {
    let writer_properties = WriterProperties::builder()
        .set_compression(ParquetCompression::SNAPPY)
        .build();
    let options = ArrowWriterOptions::new()
        .with_properties(writer_properties)
        .with_schema_root("schema".to_owned())
        .with_skip_arrow_metadata(true);

    let mut writer = ArrowWriter::try_new_with_options(Vec::new(), record_batch.schema(), options)
        .with_context(format_args!(
            "failed to create Arrow parquet writer for {database_name}.{table_name}"
        ))?;
    writer.write(record_batch).with_context(format_args!(
        "failed to write Arrow record batch as parquet for {database_name}.{table_name}"
    ))?;
    let buffer = writer.into_inner().with_context(format_args!(
        "failed to finish parquet bytes for {database_name}.{table_name}"
    ))?;

    Ok(IcebergParquetBytes {
        row_count: record_batch.num_rows(),
        bytes: Bytes::from(buffer),
    })
}
