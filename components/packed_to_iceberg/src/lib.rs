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
//! owns the final Parquet physical encoding. When editing these
//! mappings, update this package-level table and
//! `components/packed_to_iceberg/MAINTAINER_GUIDE.md` in the same change.
//!
//! | TiDB type(s) | Iceberg type | Parquet physical encoding | Rule |
//! | --- | --- | --- | --- |
//! | `TINYINT`, `SMALLINT`, `MEDIUMINT`, `INT`, `BIGINT`, `YEAR` | `long` | `int64` | Preserve integer values in the widest signed Iceberg integer used by this crate. |
//! | `FLOAT` | `float` | `float` | Preserve TiDB single-precision semantics. |
//! | `DOUBLE` | `double` | `double` | Preserve TiDB double-precision semantics. |
//! | `DATE`, `NEWDATE` | `date` | `int32` | Store days since the Unix epoch. |
//! | `DATETIME`, `TIMESTAMP` | `timestamp` | `int64` | Store the decoded TiDB wall-clock value as microseconds since the Unix epoch, without UTC adjustment. |
//! | Non-binary `CHAR`/`VARCHAR`/`TEXT` families (`VARCHAR`, `VAR_STRING`, `STRING`, non-binary `TINYBLOB`/`BLOB`/`MEDIUMBLOB`/`LONGBLOB`) | `string` | `byte_array` | Store UTF-8 text; invalid bytes are lossily decoded when converting to Parquet strings. |
//! | Binary `CHAR`/`VARCHAR`/`TEXT`/`BLOB` families | `binary` | `byte_array` | Store opaque bytes exactly. |
//! | `DECIMAL(p, s)` with `p <= 38` | `decimal(p, s)` | `int32`, `int64`, or `fixed_len_byte_array` | Preserve exact decimal values with Iceberg precision and scale. |
//! | `TIME`/`DURATION` | `long` | `int64` | Store signed TiDB duration nanoseconds, preserving negative and >= 24h durations. |
//! | `BIT(1)` | `boolean` | `bool` | Store `0` and `1` bit values as booleans. |
//! | `BIT(n)` for `n > 1` | `long` | `int64` | Store the decoded bit value numerically when it fits signed 64-bit output. |
//! | `ENUM` | `string` | `byte_array` | Store user-visible labels. |
//!
//! `NULL`, `UNSPECIFIED`, `JSON`, `SET`, `GEOMETRY`, `VECTOR FLOAT32`,
//! and `DECIMAL` with precision above 38 are rejected before publishing because
//! this crate does not yet have a lossless Iceberg representation for them.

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
pub use error::{
    Error, ErrorKind, ParquetDatumExpectation, ParquetPhysicalType, ParquetTypeConversionError,
    Result, ResultContext, TidbDatumType,
};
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
