// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
#![feature(let_chains)]
#![cfg_attr(not(test), allow(dead_code))]

pub(crate) mod context;
pub(crate) mod export;
pub(crate) mod metadata;
pub(crate) mod parquet;
pub(crate) mod row_schema;

#[cfg(test)]
pub(crate) mod snapshot_reader {
    pub use native_br::snapshot_reader::*;
}

pub use context::PackedExportContext;
pub use export::{
    ExportTableRows, ExportTableTarget, IcebergField, IcebergPrimitiveType, IcebergTableBatch,
    IcebergValue, ResolvedExportTable, load_resolved_export_tables, scan_export_table_rows,
    table_row_key_range,
};
pub use metadata::{
    IcebergDataFileDescriptor, IcebergDataFileFormat, IcebergMetadataFileFacts,
    IcebergSnapshotManifestFacts, IcebergTableMetadataArtifact,
};
pub use parquet::{IcebergDataFileFacts, IcebergParquetBytes};
pub use row_schema::ExportRowSchema;

#[cfg(test)]
mod tests;
