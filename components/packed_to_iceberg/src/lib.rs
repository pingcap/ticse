// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Export packed TiDB backup rows as Iceberg tables.
//!
//! `schema::PackedExportTableSchema` normalizes TiDB table metadata once
//! and owns the selected columns, TiPB scan columns, Iceberg schema, Arrow
//! schema, and Arrow value codecs. Decoded scan batches remain data-only.
//! `iceberg_files::data` owns table-scan decoding, Arrow builders, and
//! appending decoded vectors into Arrow record batches.
//! TiDB-type-to-Iceberg-primitive mapping is centralized in
//! `type_codec::tidb_to_iceberg`; Arrow codec/conversion helpers are
//! centralized in `type_codec::arrow`. Parquet files are written through
//! arrow-rs `ArrowWriter`, so Iceberg-to-Arrow schema conversion plus arrow-rs
//! owns the final Parquet physical encoding. The authoritative mapping table
//! lives with the codec implementation in `type_codec`.

#![feature(let_chains)]
#![cfg_attr(not(test), allow(dead_code))]

pub(crate) mod context;
pub(crate) mod error;
pub(crate) mod export;
pub(crate) mod iceberg_files;
pub(crate) mod parquet_files;
pub(crate) mod schema;
pub(crate) mod type_codec;

pub(crate) mod snapshot_reader;
#[cfg(any(test, feature = "testexport"))]
pub mod test_util;

pub use context::{
    PackedExportContext, PackedExportDataWrittenEvent, PackedExportMemoryConfig,
    PackedExportMetadataWrittenEvent, PackedExportProgressEvent, PackedExportProgressObserver,
    PackedExportProgressState,
};
pub use error::{Error, ErrorKind, ParquetTypeConversionError, Result, ResultContext};
pub use export::{ExportColumnFilter, IcebergColumn, IcebergColumnBatch, ResolvedExportTable};
pub(crate) use iceberg_files::data::PackedArrowBatch;
pub use iceberg_files::{
    data::{
        DataFilePipelineEvent, DataFilePipelineState, DataFileScannedBatchEvent,
        PackedExportDataFileTiming,
    },
    metadata::{
        IcebergMetadataFileFacts, IcebergSnapshotManifestFacts, IcebergTableMetadataExt,
        PackedExportTableStatistics, PublishedIcebergTableFacts, WrittenIcebergObject,
    },
};
pub use parquet_files::{IcebergDataFileFacts, IcebergParquetBytes};
pub(crate) use schema::PackedExportTableSchema;

#[cfg(test)]
mod playgrounds;
