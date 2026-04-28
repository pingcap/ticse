// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
#![feature(let_chains)]
#![cfg_attr(not(test), allow(dead_code))]

pub(crate) mod context;
pub(crate) mod error;
pub(crate) mod export;
pub(crate) mod metadata;
pub(crate) mod parquet;
pub(crate) mod row_schema;
pub(crate) mod type_codec;

#[cfg(test)]
pub(crate) mod snapshot_reader {
    pub use native_br::snapshot_reader::*;
}

pub use context::PackedExportContext;
pub use error::{
    Error, ErrorKind, ParquetDatumExpectation, ParquetPhysicalType, ParquetTypeConversionError,
    Result, ResultContext, TidbDatumType,
};
pub use export::{
    ExportColumn, ExportColumns, ExportTableTarget, IcebergColumn, IcebergColumnBatch,
    PackedExportRowKeyRange, PackedExportTableSplitPlan, ResolvedExportTable,
};
pub use metadata::{
    IcebergMetadataFileFacts, IcebergSnapshotManifestFacts, IcebergTableMetadataExt,
    PackedExportDataFileTiming, PackedExportProgressObserver, PackedExportPublishReport,
    PackedExportRowKeySplitPublishReport, WrittenIcebergObject,
};
pub use parquet::{IcebergDataFileFacts, IcebergParquetBytes};
pub use row_schema::ExportRowSchema;

#[cfg(test)]
mod tests;
