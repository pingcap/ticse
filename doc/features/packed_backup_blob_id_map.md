# Packed Backup Blob ID Mapping

## Problem

Packed backup unpacking allocates new file IDs to avoid collisions in the
target cluster. Blob files currently keep their original IDs because SST values
contain those IDs in `BlobRef`. Unpacking rejects any existing target blob with
the same ID, even if its contents match. This blocks repeated unpacking and
retries after a partial copy.

See [packing](../../components/native_br/src/packing.rs) and
[blob storage](blob_store.md).

## Metadata and Read Semantics

Add a map to `ChangeSet.Snapshot`:

```protobuf
// BlobRef file ID -> physical blob file ID. Missing entries mean identity.
map<uint64, uint64> blob_id_map = 19;
```

For example, an SST retains `BlobRef.fid = 100`, while the snapshot records
`blob_id_map = {100: 900}` and `blob_creates` lists file `900`.

- Keep `BlobRef`, SST bytes, and blob bytes unchanged during unpacking.
- Use physical IDs for `blob_creates`, DFS access, file caches, retention, and GC.
- Resolve blob references through the map for point reads, scans, prefetch,
  columnar/FTS row reads, and compaction. Keep the existing physical-ID table
  index and centralize reference lookup to avoid mixing the two ID domains.
- Preserve the original `BlobRef` for decoding: blob encryption uses its original
  file ID and offset, even when the physical file has been renamed.
- Store only non-identity mappings. Resolve once, never recursively. Reject
  missing physical targets and conflicting reference IDs, including conflicts
  with identity-mapped files.

## Lifecycle

The map is durable shard state, carried by `ShardMeta` and the corresponding
runtime snapshot state. It must survive every snapshot reconstruction, not only
the packed manifest.

| Operation | Mapping behavior |
| --- | --- |
| Unpack | Allocate one new physical ID per distinct blob file, copy it, update `blob_creates`, and compose the mapping. Publish the manifest after all copies succeed. |
| Pack again | Preserve mappings and enumerate physical files in `content_file_refs`. If `100 -> 900` is migrated again to file `1200`, record `100 -> 1200`. |
| Snapshot/recovery | Preserve mappings through persistence, restart, Raft snapshots, restore-shard, remote reads, online capture, and packed readers. Partial `snapshot_diff` updates must not implicitly clear them. |
| Split/restore alignment | Copy mappings for retained blob files into each resulting shard, including parent state where needed and split initial flush snapshots. |
| Merge | Union compatible mappings for retained files. Reject conflicting mappings before committing the merge; clear mappings with discarded data. |
| Ordinary compaction/PITR | Preserve mappings while existing blob references pass through SST rewrites. Removing an SST alone does not remove its blob mapping. |
| Major compaction | Resolve old references, write new blobs/references using identity IDs, and remove mappings with the deleted physical blob files. Columnar major compaction must also receive the input mapping. |
| Storage-class reload/GC | Preserve mappings across reloads; enumerate and delete physical IDs. |

Each reference ID must identify one physical file within a shard. Combining
states that violate this invariant requires rewriting references first; a
shard-level map cannot represent both meanings of the same reference ID.

## Compatibility

An absent map preserves existing behavior, so new binaries can read old backups
and shard metadata. Old binaries cannot safely read non-identity mappings merely
because protobuf accepts the new field. Enable mapped restores only after all
consumers of the affected shard state support them; rollback requires first
eliminating those mappings.

Remote row and columnar major-compaction requests carry the map as an optional
field under the existing compactor protocol v3. Upgrade all storage nodes,
readers, and compaction workers before enabling blob storage or restoring mapped
backups. Upgraded workers accept v3 requests with either identity or mapped IDs;
rollout ordering ensures mapped requests reach workers that understand them.

## Cost and Validation

For B mapped blob files per shard, metadata, memory, and mapping reconstruction
cost O(B). Shared files can repeat in multiple shard snapshots. A straightforward
read adds one average O(1) hash lookup per resolved blob, with an empty-map fast
path. It adds no object-store reads or per-row allocations. Unpacking retains
server-side copies instead of scanning and rewriting SST contents.

Implementation spans packing, shard metadata/runtime state, snapshot builders,
reference readers, compaction requests, and file lifecycle handling. The main
complexity is preserving the invariant across these paths.

Validate repeated unpack and partial-copy retry; restart and snapshot round
trips; split, merge, and restore alignment; ordinary, row major, and columnar
major compaction; encrypted and IA blobs; repeated pack/unpack; and rejection
of conflicting mappings or missing physical targets.
