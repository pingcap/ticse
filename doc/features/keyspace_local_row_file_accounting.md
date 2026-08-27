# Keyspace Local Row-File Accounting

## Scope

rfstore reports allocated local disk bytes for SST and Blob files by keyspace.
The values are produced independently by each store, so replicas on different
stores are counted separately. This accounting does not reuse the existing
logical KV size metrics.

## Accounting

The local file-GC scan parses SST and Blob file IDs from the data directories
and reads file-system metadata. On Unix, allocated bytes are
`MetadataExt::blocks() * 512`; other platforms use file length.

Files are deduplicated by `(file_type, file_id)` before aggregation. A file with
one keyspace owner contributes to that keyspace and is classified as `live` or
`pending_gc`.

## Ownership Lifecycle

`RowFileOwnership` is initialized from the current kvengine shards. rfstore
updates it when `ShardMeta` changes. When the last live reference disappears,
the file keeps its previous owner in memory until local file-GC deletes the
physical file.

Ownership state is not persisted. After a restart, live ownership is rebuilt
from current shards, while files that entered `pending_gc` before the restart
have no owner. Such files are omitted from keyspace byte totals and make the
completeness metric zero until file-GC removes them.

Conflicting owners also make the affected keyspaces incomplete and the file is
not included in byte totals.

## Metrics

- `tikv_keyspace_local_row_file_bytes{keyspace_id,component,state}` reports
  allocated bytes. `component` is `sst` or `blob`; `state` is `live` or
  `pending_gc`.
- `tikv_keyspace_local_row_file_complete{keyspace_id}` is `1` when every local
  SST and Blob observed by the scan has an unambiguous owner, otherwise `0`.

## Code Map

- Ownership tracking: `components/rfstore/src/store/row_file.rs`
- Metadata update integration: `components/rfstore/src/store/peer_storage.rs`
- File scan and aggregation: `components/rfstore/src/store/worker/gc.rs`
- Metric definitions: `components/rfstore/src/store/worker/metrics.rs`
