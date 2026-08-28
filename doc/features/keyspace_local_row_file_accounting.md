# Keyspace Local Row-File Accounting

## Scope

rfstore reports allocated local disk bytes for DFS files by keyspace. The
current implementation covers SST, Blob, TxnChunk, Schema, Columnar, Vector,
FTS packed/dedicated, and EncryptionDict files.
The values are produced independently by each store, so replicas on different
stores are counted separately. This accounting does not reuse the existing
logical KV size metrics.

## Accounting

The local file-GC scan parses known file IDs from kvengine data directories and
accounts every file in those directories plus rfengine db/WAL, Importer, and
IA metadata/segment directories. It reads file-system metadata; on Unix,
allocated bytes are
`MetadataExt::blocks() * 512`; other platforms use file length.

Files are deduplicated by `(file_type, file_id)` before aggregation. A file with
one keyspace owner contributes to that keyspace and is classified as `live` or
`pending_gc`; files without a unique owner are counted as shared bytes.

## Ownership Lifecycle

`RowFileOwnership` is initialized from the current kvengine shards. rfstore
updates it when `ShardMeta` changes. When the last live reference disappears,
the file keeps its previous owner in memory until local file-GC deletes the
physical file.

Ownership state is not persisted. After a restart, live ownership is rebuilt
from current shards, while files that entered `pending_gc` before the restart
have no owner and are counted as shared bytes. Shared bytes do not by
themselves make the completeness metric zero.

Conflicting owners also make the affected keyspaces incomplete; the file is
excluded from attributed totals and included in shared bytes.

## Metrics

- `tikv_keyspace_local_row_file_bytes{keyspace_id,component,state}` reports
  allocated bytes for uniquely owned files. `component` is the DFS suffix and
  `state` is `live` or `pending_gc`.
- `tikv_store_local_shared_bytes` reports allocated bytes without a unique
  keyspace owner, including unknown files and owner conflicts.
- `tikv_keyspace_local_row_file_complete{keyspace_id}` is `1` when collection
  succeeds without owner conflicts; shared bytes are still fully accounted.

## External Query

External consumers query these metrics from each TiKV Store's Prometheus
endpoint. To get the local usage of keyspace 42 on a Store, sum all
components and lifecycle states:

```promql
sum(tikv_keyspace_local_row_file_bytes{keyspace_id="42"})
```

Summing across Stores counts each replica and represents the cluster's
physical usage. Filter by the Store label to inspect one replica. Also check
`tikv_keyspace_local_row_file_complete` when consuming the result.

Do not assign `tikv_store_local_shared_bytes` directly to a keyspace. It
includes Importer, rfengine WAL, IA files, unknown files, and files with
conflicting owners. Pending-GC files from before a restart may also be
temporarily shared, and cannot be attributed from these metrics. Values are
updated by the GC cycle; wait for the next successful collection after file
changes.

## Code Map

- Ownership tracking: `components/rfstore/src/store/row_file.rs`
- Metadata update integration: `components/rfstore/src/store/peer_storage.rs`
- File scan and aggregation: `components/rfstore/src/store/worker/gc.rs`
- Metric definitions: `components/rfstore/src/store/worker/metrics.rs`
