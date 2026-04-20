// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
#![feature(let_chains)]
#![cfg_attr(not(test), allow(dead_code))]

pub(crate) mod context;
pub(crate) mod export;
pub(crate) mod metadata;
pub(crate) mod parquet;
pub(crate) mod row_schema;
mod types;

pub mod snapshot_reader;

pub use context::PackedExportContext;
pub use export::{load_resolved_export_tables, scan_export_table_rows, table_row_key_range};
pub use row_schema::ExportRowSchema;
pub use types::{
    ExportTableRows, ExportTableTarget, IcebergDataFileDescriptor, IcebergDataFileFacts,
    IcebergDataFileFormat, IcebergField, IcebergMetadataFileFacts, IcebergParquetBytes,
    IcebergPrimitiveType, IcebergSnapshotManifestFacts, IcebergTableBatch,
    IcebergTableMetadataArtifact, IcebergValue, ResolvedExportTable,
};

#[cfg(test)]
mod tests;
