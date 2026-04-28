# OPUS: Metadata happy-path control flow

## Intent

`components/packed_to_iceberg/src/metadata.rs` had many functions where the main Iceberg publish path was interleaved with local error construction. The result was hard to scan: readers had to step through guard formatting, ad-hoc raw messages, and artifact-write details before seeing the actual table metadata, snapshot, manifest, and object-write sequence.

This change keeps each public operation shaped around its happy path and moves repeated failure modes into a small typed error taxonomy.

## Error shape

The old code mostly returned `RawMessage` from each local guard. Several distinct call sites were describing the same classes of failure:

- empty Iceberg values;
- invalid object locations;
- invalid Iceberg operations;
- incompatible batches;
- snapshot-summary overflow.

Those are now explicit `ErrorKind` variants:

```rust
EmptyIcebergValue { name }
InvalidIcebergObjectLocation { location, reason }
InvalidIcebergOperation { operation, reason }
IncompatibleIcebergBatches { reason }
IcebergSnapshotSummaryOverflow { metric, location }
```

The point is not to add many special cases. It is the opposite: similar failures now share one variant and one message shape, while the call site only fills in the few facts that differ.

## Control-flow shape

The public metadata paths now read as a sequence of domain steps.

Publishing initial batches:

```rust
let fresh_batches = first_batch.fresh_publish_batches_with(rest_batches)?;
let table_location = self.object_location(&table_object_key)?;
let descriptors = self
    .write_initial_data_file_descriptors(&table_root, &fresh_batches)
    .await?;
let metadata = fresh_batches[0].build_initial_table_metadata(table_location.location())?;
let appended = metadata.with_initial_append_snapshot_files(&descriptors)?;

self.write_initial_snapshot_manifest_files(&appended, &descriptors).await?;
self.write_initial_metadata(&appended).await
```

The local details still exist, but each helper has a concrete artifact purpose: writing data-file descriptors, staging a manifest Avro file, staging a manifest-list Avro file, or writing one Iceberg object.

## Persisted-object facts

Metadata JSON, manifest Avro, and manifest-list Avro all report the same persisted-object facts:

```rust
WrittenIcebergObject {
    object_key,
    location,
    file_size_bytes,
}
```

The public fact structs now reuse that shape instead of duplicating parallel fields:

```rust
IcebergMetadataFileFacts {
    metadata_file: WrittenIcebergObject,
}

IcebergSnapshotManifestFacts {
    manifest_file: WrittenIcebergObject,
    manifest_list_file: WrittenIcebergObject,
}
```

This keeps object-key, Iceberg location, and byte-size facts grouped together for each written artifact.

## Boundary

`ObjectLocation` remains the verified boundary between DFS object keys and Iceberg `s3://...` locations. Once an `ObjectLocation` exists, callers can derive both views without reparsing:

```rust
object_location.key();
object_location.location();
```

The typed object facts above build on that boundary: each written object records both sides of the same verified value.

## Validation

Ran:

```text
make format
cargo check -p packed_to_iceberg
cargo test -p packed_to_iceberg --features testexport playground_publish_initial_iceberg_table_batches_to_s3_dfs
make clippy
cargo clippy -p packed_to_iceberg --features testexport --no-deps -- -D warnings
```

The workspace clippy run still reports existing unrelated deprecation warnings outside `packed_to_iceberg`; the targeted `packed_to_iceberg` clippy check passes with `-D warnings`.
