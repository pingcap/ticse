# Arrow as the Canonical Type Representation for Packed Export

Status: Implemented

## Decision

Packed export will convert TiDB columns directly to Arrow. The Arrow schema and
record batches are the only intermediate representation shared by sinks.

TiDB `FieldType` remains the authority for decoding coprocessor output. It is
source metadata, not a second intermediate type system. Iceberg becomes a sink
that accepts, minimally lowers, or rejects Arrow types.

## Goals

- Preserve more TiDB value and type information than the current
  TiDB-to-Iceberg-to-Arrow path.
- Keep schema and data in Arrow throughout the shared pipeline.
- Keep Iceberg files and table metadata mutually compatible.
- Reject invalid or lossy conversions explicitly.
- Leave the pull-based `ToArrow` scan boundary unchanged.

This design does not add a custom logical type or column-plan abstraction. It
does not decode raw TiDB KV data in `packed_to_iceberg`.

## Architecture

Before:

```text
TiDB FieldType -> Iceberg schema -> Arrow schema -> RecordBatch -> Parquet
```

Now:

```text
TiDB FieldType -> Arrow schema + RecordBatch
                              |-> Arrow/Parquet sink
                              `-> Iceberg sink
                                    -> field IDs and necessary lowering
                                    -> Iceberg schema and Parquet
```

The Iceberg sink changes only types that Iceberg cannot represent or
`parquet-arrow` cannot write. Other values retain their Arrow type. Arrow cast
kernels attach sink-local field IDs to nested array fields when needed.

### Schema ownership

`Schemas` continues to own the full scan columns, projected export columns,
canonical Arrow schema, and Arrow value codecs. It builds Arrow fields directly
from the original `schema::ColumnInfo` and the corresponding TiPB column.

`PackedExportColumnSchema` retains both forms:

- `schema::ColumnInfo` supplies charset, collation, declared length, scale, and
  enum or set members.
- TiPB `ColumnInfo` is passed to coprocessor executors and interprets the
  returned `VectorValue`.

`validate_cop_output_schema` compares TiDB metadata directly. It no longer
compares types after mapping them to Iceberg.

### Implementation structure

The refactor keeps the current crate and public API. It does not add a sink
trait, registry, or parallel type enum.

| Location | Responsibility after the refactor |
| --- | --- |
| `schema.rs` | TiDB scan and projection metadata, canonical Arrow schema, and Arrow codecs; no Iceberg schema |
| `type_codec.rs` | TiDB `FieldType` and `VectorValue` to Arrow fields and arrays; no Iceberg mapping |
| `iceberg_schema.rs` | Iceberg field IDs, necessary Arrow lowering, and Iceberg schema derivation |
| `data/to_arrow.rs` | Pull decoded executor output into `RecordBatch` |
| `data/iceberg_parquet.rs` | Lower batches, stream them through the official Iceberg writer, and publish the table |
| `iceberg_io.rs` | Adapt the process-local `Dfs` handle to Iceberg `FileIO` |

`PackedArrowBatch` is removed. `RecordBatch` crosses the scan-to-sink boundary
directly. Each shard task pulls bounded batches from `ShardBatchScanner` and
awaits the Iceberg writer before requesting another batch.

Iceberg-rust owns Parquet encoding, data-file descriptions, manifests, manifest
lists, table metadata, and append commits. A second sink can be added as a
sibling Arrow consumer when it is needed.

### Arrow field metadata

Arrow field metadata is not a copy of the TiDB schema. The canonical schema
stores only information needed to interpret a value that its Arrow type cannot
express:

| Key | Value |
| --- | --- |
| `tidb.bit_width` | Exact width of `BIT(n)` |
| `tidb.enum_values` | Full ordered `ENUM` domain |
| `tidb.set_values` | Full ordered `SET` domain |
| `tidb.logical_type` | `json` or `geometry` |

Signedness, nullability, decimal precision and scale, and vector dimensions are
already part of the Arrow schema and are not duplicated. The original TiDB
type, flags, declared length, column ID, charset, collation, and
fractional-seconds precision are also omitted by default. If an export must
support TiDB DDL reconstruction or lineage, it carries a separate, versioned
TiDB schema artifact.

Sink-local Arrow schemas may add metadata required by their format. Iceberg
requires stable field IDs, but the literal `PARQUET:field_id` key is an
arrow-rs bridge: `iceberg::arrow::arrow_schema_to_schema` reads it from Arrow
fields, and the Parquet writer emits it as the Parquet schema field ID. The
Iceberg sink adds the key to its write schema and uses the same IDs for both
schemas. The current new-table export assigns fresh IDs; a future append path
must reuse the table schema's IDs.

The Iceberg writer omits the embedded `ARROW:schema`, so other Arrow field
metadata is not a persistence mechanism for semantics absent from Iceberg.
Such semantics require a separate schema artifact if an
Iceberg export must retain them.

## Canonical TiDB-to-Arrow mapping

| TiDB type | Canonical Arrow representation |
| --- | --- |
| `NULL` | `Null` |
| Signed `TINYINT` | `Int8` |
| Signed `SMALLINT` | `Int16` |
| Signed `MEDIUMINT`, `INT` | `Int32` |
| Signed `BIGINT` | `Int64` |
| Unsigned integer families | Corresponding `UInt8`, `UInt16`, `UInt32`, or `UInt64` |
| `YEAR` | `UInt16` |
| `FLOAT`, `DOUBLE` | `Float32`, `Float64` |
| `DECIMAL(p, s)`, `p <= 38` | `Decimal128(p, s)` |
| `DECIMAL(p, s)`, `38 < p <= 65` | `Decimal256(p, s)` |
| `DATE`, `NEWDATE` | `Date32` |
| `DATETIME` | `Timestamp(Microsecond, None)` |
| `TIMESTAMP` | `Timestamp(Microsecond, UTC)` |
| `TIME` | `Duration(Nanosecond)` |
| `BIT(1)` | `Boolean` |
| `BIT(n)`, `n > 1` | `FixedSizeBinary(ceil(n / 8))`; exact width is metadata |
| Non-binary `CHAR`, `VARCHAR`, and text families | `Utf8`, or `LargeUtf8` when 64-bit offsets are required |
| Binary `BINARY`, `VARBINARY`, and blob families | `FixedSizeBinary`, `Binary`, or `LargeBinary` according to the declared type |
| `ENUM` | `Dictionary(UInt16, Utf8)`; the complete domain is metadata |
| `SET` | `List<Utf8>` in TiDB member order; the complete domain is metadata |
| `JSON` | UTF-8 JSON with `tidb.logical_type=json` metadata |
| `GEOMETRY` | Opaque `Binary` with `tidb.logical_type=geometry` metadata |
| `VECTOR FLOAT32(n)` | `FixedSizeList<Float32, n>` |
| `UNSPECIFIED` or unknown type | Reject |

The `IS_BOOLEAN` flag does not change `TINYINT` to `Boolean`, because MySQL
boolean aliases can contain values other than zero and one. It is a DDL hint,
not part of the canonical value contract.

Text conversion must validate or transcode the declared charset to UTF-8.
`String::from_utf8_lossy` is not permitted. Binary strings remain bytes.

Arrow cannot represent MySQL zero or incomplete dates as `Date32` or
`Timestamp`. Such values are rejected rather than changing the column type for
individual rows.

`TIMESTAMP` is decoded in UTC before it is appended. `DATETIME` remains a
timezone-free wall-clock value.

`NEWDATE`, `SET`, and `GEOMETRY` can be described by the canonical schema, but
the current `tidb_query_*` executor path cannot decode them. Codec construction
rejects them explicitly. The packed export crate will not interpret raw row
encoding to bypass that boundary.

## Value codecs

`ArrowColumnCodec` is compiled from an Arrow field and its source TiDB
`FieldType`. It selects an Arrow builder and validates the expected
`VectorValue` variant. This is an execution optimization, not a separate type
description.

Conversions follow these rules:

- Unsigned integers reinterpret decoded integer bits as the declared unsigned
  type and check the destination range.
- Decimal conversion checks declared precision and scale. `Decimal256` uses an
  `i256` unscaled value.
- Required fields reject nulls.
- Text conversion never replaces invalid bytes.
- Nested builders preserve row nullability and vector or set element order.

## Sinks

### Future Arrow and standalone Parquet

A future Arrow IPC sink can write the canonical schema and batches directly.

A future standalone Parquet sink can pass canonical types to arrow-rs.

Such a sink should retain the embedded `ARROW:schema` metadata. The Iceberg
sink omits it because Iceberg table metadata is authoritative.

### Iceberg

The Iceberg sink assigns field IDs and calls
`iceberg::arrow::arrow_schema_to_schema`. It lowers only unsigned integers and
durations, whose canonical Arrow types cannot be written as the chosen Iceberg
types. `iceberg-rust` and `parquet-arrow` own all other mappings.

| Canonical Arrow type | Iceberg-compatible Arrow type | Iceberg type |
| --- | --- | --- |
| `Boolean` | unchanged | `boolean` |
| `Int8`, `Int16`, `Int32` | unchanged | `int` |
| `Int64` | unchanged | `long` |
| `UInt8`, `UInt16` | `Int32` | `int` |
| `UInt32` | `Int64` | `long` |
| `UInt64` | `Decimal128(20, 0)` | `decimal(20, 0)` |
| `Float32`, `Float64` | unchanged | `float`, `double` |
| `Decimal128(p, s)`, `p <= 38` | unchanged | `decimal(p, s)` |
| `Decimal256` | reject | — |
| `Date32` | unchanged | `date` |
| Timestamp without timezone | unchanged | `timestamp` |
| UTC timestamp | unchanged | `timestamptz` |
| `Duration(Nanosecond)` | `Int64` nanoseconds | `long` |
| UTF-8 and binary families | compatible UTF-8 or binary type | `string`, `binary`, or `fixed` |
| `Dictionary(_, Utf8)` | unchanged; Utf8 schema view for `iceberg-rust` 0.4 | `string` |
| `List<Utf8>` | `List<Utf8>` | `list<string>` |
| JSON UTF-8 | `Utf8` | `string` |
| Geometry bytes | `Binary` | `binary` |
| `FixedSizeList<Float32>` | unchanged | `list<float>` |
| `Null` | reject | — |

These conversions preserve SQL-visible values. Iceberg may not preserve the
original TiDB type identity, such as enum membership or fixed vector dimension.
The canonical Arrow schema remains the richer contract for sinks that retain
it.

The dictionary schema view does not change the batch: `parquet-arrow` already
writes dictionaries as their value type. This workaround can disappear when
the Iceberg Arrow converter accepts dictionaries.

## Errors and publication

Invalid field metadata and sink-incompatible schemas fail during schema
construction, before data files are published. Value errors include table,
column, and row context where available.

There is no fallback from a typed representation to string or binary after
writing begins. A table uses one schema for all batches and files.

## Performance

- Codecs and the Iceberg write schema are built once per table.
- Compatible values are not recoded; nested wrappers may be rebuilt to attach
  field IDs while retaining their Arrow buffers.
- Narrow integer arrays keep the canonical representation compact.
- Field metadata is parsed during schema construction, never per row.

## Refactor status

The refactor is complete: `Schemas` builds canonical Arrow directly; each shard
task carries its `RecordBatch` from scanning into Iceberg lowering and writing;
the Iceberg writer owns schema lowering, field IDs, and Iceberg derivation;
empty tables use the same write schema. JSON and vector codecs are enabled.
Types unsupported by the executor are rejected before scanning.

The initial refactor does not change public export APIs. A standalone Arrow or
Parquet sink can be added without changing the scan pipeline.

## Validation

- The Iceberg lowering test covers unsigned conversion, nested field IDs,
  dictionary/list/vector values, and actual Parquet encoding.
- The full-type failpoint test obtains decoded vectors through `tidb_query_*`
  and reads the published Iceberg metadata and Parquet data together.
- Crate tests cover scan batching, projection, empty tables, and publication.

## Alternatives

Keeping Iceberg as the intermediate schema is simpler but discards or rejects
information before other sinks can use it.

A custom column plan duplicates Arrow schema and becomes another type system.
It is unnecessary. Necessary sink lowering continues to use Arrow schemas and
batches.
