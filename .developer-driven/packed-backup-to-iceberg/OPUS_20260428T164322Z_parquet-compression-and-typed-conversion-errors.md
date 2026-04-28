# OPUS: Parquet compression and typed conversion failures

## Intent

The export library already had an in-memory seam:

```rust
let parquet = batch.encode_parquet_bytes()?;
```

That seam is the last pure-memory step before `PackedExportContext` writes the object to DFS. Two caller-visible promises now become stronger at that seam:

1. the emitted Parquet file is compressed with `SNAPPY`;
2. TiDB `Datum` values that cannot be encoded as the Iceberg field type fail with structured data, not only a formatted string.

For packed backup export, this matters because Parquet objects are the large artifacts, and conversion failures are often data-quality or schema-mapping facts that an orchestrator may want to classify, count, or surface per table.

## Compressed data files

`IcebergColumnBatch::encode_parquet_bytes` now builds explicit writer properties:

```rust
let writer_properties = Arc::new(
    WriterProperties::builder()
        .set_compression(ParquetCompression::SNAPPY)
        .build(),
);

SerializedFileWriter::new(Cursor::new(Vec::new()), schema, writer_properties)?;
```

The public return type does not change:

```rust
IcebergParquetBytes {
    row_count,
    bytes,
}
```

The compression choice is therefore an implementation guarantee of the Parquet payload, not a new parameter every caller must carry. A later DFS writer still only needs the object key and the bytes.

The existing Parquet byte example now also checks the file metadata:

```rust
assert!(reader
    .metadata()
    .row_group(0)
    .columns()
    .iter()
    .all(|column| column.compression() == ParquetCompression::SNAPPY));
```

That assertion looks at the column chunks, which is where Parquet records the physical compression codec.

## Structured conversion errors

Before this loop, conversion errors such as "expected integer datum" or "u64 does not fit i64" were returned as `RawMessage(String)`. That was readable for humans but opaque for callers.

The conversion layer now raises:

```rust
ErrorKind::ParquetTypeConversion(ParquetTypeConversionError::UnexpectedDatum {
    row_idx,
    column_name,
    expected,
    actual,
})
```

Other variants carry the same style of facts:

```rust
NonPrimitiveIcebergField { field_name, field_type }
UnsupportedIcebergPrimitive { column_name, iceberg_type }
UnsupportedPhysicalEncoding { column_name, physical_type, iceberg_type }
RequiredFieldNull { row_idx, column_name }
IntegerOutOfRange { row_idx, column_name, value }
InvalidDateTime { row_idx, column_name, year, month, day, hour, minute, second, microsecond }
```

The encoder still returns `packed_to_iceberg::Error`; the improvement is that `Error::kind()` now preserves the exact conversion category.

## Teaching example

Let us encode a `Long` Iceberg field with a TiDB bytes datum:

```rust
let batch = IcebergColumnBatch {
    database_name: "Analytics".to_owned(),
    table_name: "Orders".to_owned(),
    columns: vec![test_iceberg_column(
        test_iceberg_field(1, "id", true, IcebergSpecPrimitiveType::Long),
        vec![Datum::Bytes(b"not an integer".to_vec())],
    )],
};

let err = batch.encode_parquet_bytes().unwrap_err();
```

A caller can now inspect the failure without parsing text:

```rust
match err.kind() {
    ErrorKind::ParquetTypeConversion(ParquetTypeConversionError::UnexpectedDatum {
        row_idx,
        column_name,
        expected,
        actual,
    }) => {
        assert_eq!(*row_idx, 0);
        assert_eq!(column_name, "id");
        assert_eq!(*expected, ParquetDatumExpectation::Integer);
        assert_eq!(*actual, TidbDatumType::Bytes);
    }
    other => panic!("unexpected error: {other:?}"),
}
```

If the datum is corrected to `Datum::I64(7)`, the same batch passes through the normal Parquet path and the resulting file metadata reports `SNAPPY` compression. Thus the example teaches both sides of the seam: successful payloads are compact, and failed conversions are machine-classifiable.

## Boundary

`PackedExportContext` remains the only public type that performs real I/O. The new error facts live in the pure conversion layer: they describe why a column could not become Parquet values before any object-store write begins.

This keeps the export boundary narrow:

- `IcebergColumnBatch` performs schema/value conversion and Parquet encoding in memory;
- `IcebergParquetBytes` carries bytes plus row count;
- `PackedExportContext` writes those bytes to DFS.

## Hardened behavior

Two behaviors are now covered in the nearby test suite:

- encoded Parquet column chunks report `SNAPPY` compression;
- a TiDB datum/type mismatch returns `ParquetTypeConversionError::UnexpectedDatum` with row, column, expected type, and actual type facts.

## Validation

Rust formatting and workspace clippy validation completed after the code and documentation changes. The clippy run still emits existing unrelated chrono deprecation warnings outside `components/packed_to_iceberg`, but it completes successfully.
