# OPUS: async snapshot scan without thread escape

## Loop target

Make packed snapshot scanning safe for both async callers and synchronous playground-style callers, while keeping one scanner implementation easy to read.

The caller-visible value is that export users can build Iceberg batches or publish packed snapshots from normal async code without hitting nested-runtime behavior, and existing synchronous examples can still call the same public async APIs through the DFS runtime.

## Shape of the interface

`SnapshotKvScanner::for_each_visible_kv_in_range` is now written once with `#[maybe_async::both]`:

```rust
scanner.for_each_visible_kv_in_range(start, end, visit)?;
scanner.for_each_visible_kv_in_range_async(start, end, visit).await?;
```

Both variants walk the same shard ranges and invoke the same visitor. The sync variant remains useful for blocking scan workers. The async variant is used by `KvScanner::scan` and by packed-to-Iceberg column scanning.

`get_snap` follows the same pattern. The shared body checks the in-engine shard first, then the snapshot cache. Only the remote materialization step differs:

```rust
self.load_snap_from_change_set(meta)?;
self.load_snap_from_change_set_async(meta).await?;
```

That split keeps the important policy in one place: sync code may use the DFS runtime's `block_on`, while async code awaits `SnapAccess::from_change_set` directly.

## Packed export scan path

`PackedExportContext::scan_table_columns_in_range` now calls the async scanner directly:

```rust
scan_table_columns(self.scanner(), table.clone(), range.clone()).await
```

The old helper created a temporary OS thread only to avoid calling `Runtime::block_on` inside a Tokio runtime. Once snapshot scanning has a real async variant, that thread escape is unnecessary.

For synchronous playgrounds and unit-test fixtures, public async entry points still need a runtime to execute on. The context now chooses the caller's runtime when one exists, otherwise it enters the object DFS runtime:

```rust
if tokio::runtime::Handle::try_current().is_ok() {
    scan.await
} else {
    self.io.object_dfs.get_runtime().block_on(scan)
}
```

The same rule is used for schema loading and initial table publishing.

## Publishing cleanup

Initial data-file publishing now has one path: the bounded parallel scan/write queues. The removed sequential branch had its own chunk scan helper, `InitialShardScanRange`, and a private timing adapter. The active publish path now builds `PackedExportDataFileTiming` directly and returns the same public timing type that observers receive.

## Playground story

Let us try the synchronous fixture path that mirrors how many local examples are written:

```rust
let table = fixture.resolve_orders();
let batch = block_on(fixture.ctx.build_iceberg_table_batch(&table)).unwrap();
assert_eq!(batch.row_count(), 1);
```

This call starts outside Tokio. The context detects that no reactor is active and runs the scan future on the mock object DFS runtime. Inside the scan, `for_each_visible_kv_in_range_async` awaits snapshot materialization instead of hiding a nested `block_on` in `get_snap`.

The publish path exercises the other side of the same rule:

```rust
fixture.ctx.set_playground_initial_data_file_row_limit(2).unwrap();
let facts = fixture.publish_orders_under("warehouse/max-file-rows");
let report = fixture.ctx.last_publish_report().unwrap();
assert_eq!(report.data_files.iter().map(|t| t.row_count).collect::<Vec<_>>(), vec![2, 1]);
```

The synchronous fixture enters the DFS runtime before creating Tokio scan/write tasks, so the bounded publish queue has a reactor available. The resulting report proves that chunking still produces two Iceberg data files with the expected row counts.

## Test decision

No new permanent tests were added. Existing playground tests already cover the important caller-visible seams: direct snapshot scanning, export-column decoding, Iceberg batch building, and chunked initial publishing. The change strengthens those paths rather than adding a new feature surface.
