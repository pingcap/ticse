# Terms

- **Packed backup**: a backup metadata object plus referenced content files that can be scanned as an offline snapshot.
- **SnapshotKvScanner**: the scanner that reads visible key-value pairs from a fixed snapshot timestamp.
- **Shard**: a key-range partition of the packed snapshot.
- **Tokio runtime**: the async executor used by DFS reads and packed export publishing.
- **maybe_async**: the macro that generates sync and async variants from one async-looking implementation.
- **Iceberg data file**: a Parquet file registered in Iceberg metadata as part of a table snapshot.
