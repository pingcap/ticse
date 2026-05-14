// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Export packed TiDB backup rows as Iceberg tables.
//!
//! TiDB-to-Iceberg type mapping is centralized in
//! `type_codec::tidb_to_iceberg`; Iceberg-to-Parquet physical encoding is
//! centralized in `type_codec::iceberg_to_parquet`. When editing either
//! mapping, update this package-level table and
//! `components/packed_to_iceberg/MAINTAINER_GUIDE.md` in the same change.
//!
//! | TiDB type(s) | Iceberg type | Parquet physical encoding | Rule |
//! | --- | --- | --- | --- |
//! | `TINYINT`, `SMALLINT`, `MEDIUMINT`, `INT`, `BIGINT`, `YEAR` | `long` | `int64` | Preserve integer values in the widest signed Iceberg integer used by this crate. |
//! | `FLOAT` | `float` | `float` | Preserve TiDB single-precision semantics. |
//! | `DOUBLE` | `double` | `double` | Preserve TiDB double-precision semantics. |
//! | `DATE`, `NEWDATE` | `date` | `int32` | Store days since the Unix epoch. |
//! | `DATETIME`, `TIMESTAMP` | `timestamp` | `int64` | Store microseconds since the Unix epoch without timezone adjustment. |
//! | Non-binary `CHAR`/`VARCHAR`/`TEXT` families (`VARCHAR`, `VAR_STRING`, `STRING`, non-binary `TINYBLOB`/`BLOB`/`MEDIUMBLOB`/`LONGBLOB`) | `string` | `byte_array` | Store UTF-8 text; invalid bytes are lossily decoded at the Parquet seam. |
//! | Binary `CHAR`/`VARCHAR`/`TEXT`/`BLOB` families, `GEOMETRY` | `binary` | `byte_array` | Store opaque bytes exactly. |
//! | `DECIMAL` | `string` | `byte_array` | Preserve exact decimal text until the Parquet seam grows decimal support. |
//! | `TIME`/`DURATION` | `string` | `byte_array` | Preserve TiDB duration text because Iceberg `time` cannot represent negative or >= 24h durations. |
//! | `JSON` | `string` | `byte_array` | Store JSON text. |
//! | `ENUM`, `SET` | `string` | `byte_array` | Store user-visible labels. |
//! | `BIT` | `string` | `byte_array` | Store the decoded bit value textually. |
//! | `VECTOR FLOAT32` | `string` | `byte_array` | Store TiDB vector display text until Iceberg vector/list support is added. |
//! | `NULL`, `UNSPECIFIED` | `string` | `byte_array` | Iceberg has no null/unknown primitive; nullable columns still carry null values through definition levels. |
#![feature(let_chains)]
#![cfg_attr(not(test), allow(dead_code))]

pub(crate) mod context;
pub(crate) mod error;
pub(crate) mod export;
pub(crate) mod iceberg_files;
pub(crate) mod parquet_files;
pub(crate) mod row_schema;
pub(crate) mod type_codec;

pub(crate) mod snapshot_reader;
#[cfg(any(test, feature = "testexport"))]
pub mod test_util;

pub use context::{
    PackedExportContext, PackedExportDataWrittenEvent, PackedExportMetadataWrittenEvent,
    PackedExportProgressEvent, PackedExportProgressObserver, PackedExportProgressState,
};
pub use error::{
    Error, ErrorKind, ParquetDatumExpectation, ParquetPhysicalType, ParquetTypeConversionError,
    Result, ResultContext, TidbDatumType,
};
pub use export::{
    ExportColumn, ExportColumnFilter, ExportColumns, IcebergColumn, IcebergColumnBatch,
    ResolvedExportTable,
};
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
pub use row_schema::ExportRowSchema;

#[cfg(test)]
mod playgrounds;
