# kvengine Architecture Docs

This directory contains a focused, code-driven documentation set for the
kvengine component. Each document targets a specific slice of the system so
maintainers can quickly navigate from architecture to implementation.

## Document Map

- `00_overview.md`
  - System context, component boundaries, and core invariants.
- `01_data_model_and_keys.md`
  - Key encoding, MVCC layout, value format, and file metadata model.
- `02_write_path_and_flush.md`
  - Raft apply -> write path -> memtable lifecycle -> flush and ChangeSet flow.
- `03_read_path_and_iterators.md`
  - Snapshots, read ordering, iterators, and value cache behavior.
- `04_compaction_and_derived_data.md`
  - Compaction scheduler, priorities, and derived formats (columnar/vector/FTS).
- `05_recovery_split_merge_and_tiering.md`
  - Recovery, split/merge lifecycle, DFS and IA tiering behavior.
- `06_performance_optimizations.md`
  - Caches, flow control, concurrency, and latency optimizations.

## Related Docs

- `doc/architecture/kvengine_vector_index.md` for a deep dive on vector index
  pipeline and file format.
