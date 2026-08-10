// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Export packed TiDB backup rows as Iceberg tables.
//!
//! `schema::Schemas` derives its state from TiDB table metadata once and owns
//! the full TiPB scan columns, projected export columns, canonical Arrow
//! schema, and Arrow value codecs. Decoded scan batches remain data-only.
//! `data` owns the terminal `ToArrow` adapter, which pulls decoded coprocessor
//! output and appends its logical rows into Arrow record batches.
//! `iceberg_schema` assigns sink-local field IDs, lowers only incompatible
//! Arrow types, and derives the Iceberg schema through iceberg-rust.

#![feature(let_chains)]
#![cfg_attr(not(test), allow(dead_code))]

pub(crate) mod context;
pub(crate) mod data;
pub(crate) mod error;
pub(crate) mod iceberg_schema;
pub(crate) mod parquet_files;
pub(crate) mod schema;
pub(crate) mod type_codec;
pub(crate) mod utils;

pub(crate) mod snapshot_reader;
#[cfg(any(test, feature = "testexport"))]
pub mod test_util;

pub use context::{
    PackedExportContext, PackedExportContextConfig, PackedExportProgressObserver,
    PackedExportTablePublishedEvent,
};
pub use data::{
    DataFilePipelineEvent, DataFileScannedBatchEvent, FileStat, IcebergMetadataFileFacts,
    IcebergSnapshotManifestFacts, IcebergTableMetadataExt, PackedExportTableStatistics,
    PipelinePerfEvent, PipelinePerfEventKind, PipelineScanPerfEventKind,
    PipelineSchedulerPerfEventKind, PipelineWritePerfEventKind, PublishedIcebergTableFacts,
    WrittenIcebergObject,
};
pub use error::{Error, ErrorKind, ParquetTypeConversionError, Result, ResultContext};
pub use parquet_files::{IcebergDataFileFacts, IcebergParquetBytes};
pub(crate) use schema::Schemas;
pub use utils::{ExportColumnFilter, ResolvedExportTable};

#[cfg(test)]
mod playgrounds;
