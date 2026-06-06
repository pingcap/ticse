# KVEngine Correctness Bug Discovery: Phase 1 Draft
## Scope
- Modules: rfstore (engine-related only), kvengine, rfengine
- Priority: data loss (highest); also include wrong answer and unavailability (panic/hang)
- Test budget: <= 8s per case
## Inputs
- Internal issue docs
- Git history scan of bug-related commits in `components/kvengine`, `components/rfengine`, `components/rfstore`, `components/tikv_kv/src/rfstore_impls.rs`
## Internal Issue Docs Reviewed
- `.ai/issues/2026-01-17-rfengine-async-wal-io-error.md`
- `.ai/issues/2026-01-17-rfengine-persist-io-error.md`
- `.ai/issues/2026-01-18-kvengine-data-loss-complex-ops.md`
- `.ai/issues/2026-01-18-kvengine-nosuchkey-after-failpoint.md`
- `.ai/issues/2026-01-22-rfengine-wal-decompress-panic.md`
- `.ai/issues/2026-02-09-rfengine-double-writer-secondary-tail-corruption.md`
- `.ai/issues/rfengine-async-wal-compaction-window.md`
- `.ai/issues/rfengine-sync-dir-swallowed-error.md`
- `.ai/issues/2026-01-22-stress-ingest-data-loss.md`
## Bug Pattern -> Scanning Question Mapping
### Pattern: Unhandled IO errors and unwraps cause panic or silent failure
Evidence:
- rfengine async WAL IO error unwrap panic
- rfstore persist unwrap panic on WAL write error
- WAL lz4 decompression error treated as unrecoverable IO error
Derived questions:
- Are WAL/file/manifest IO errors always propagated, not unwrapped or swallowed?
- After fatal IO error, is the store forced into a safe stop (no further writes or compaction)?
### Pattern: Multi-step durability ordering breaks crash safety
Evidence:
- sync_dir error ignored, manifest updated with missing files
- meta persisted before ingest apply, crash makes recovery skip ingest
- ingest/split/merge/compaction crash window loses acknowledged keys
Derived questions:
- For every multi-step persistence flow, is the durable order crash-safe (data before metadata, or guarded by intent log)?
- On crash between steps, does recovery replay or roll back deterministically?
### Pattern: Async vs sync WAL divergence causes data loss windows
Evidence:
- async WAL failure drops compact_wb input, compaction still advances epoch
Derived questions:
- When async WAL fails, are compaction/rotate paths gated to avoid advancing beyond durable sync WAL?
- Is there a defined recovery/rebuild path to resync async WAL state?
### Pattern: Recovery path skips valid data due to incorrect dedup logic
Evidence:
- ingest change set skipped during recovery because meta already advanced
Derived questions:
- Does recovery ever skip applying committed data due to meta-based dedup?
- Are apply operations idempotent so recovery can safely replay them?
### Pattern: Read path returns wrong results (stale/missing/extra)
Evidence:
- commit history includes multiple read/iterator/compaction correctness fixes
Derived questions:
- Can reads observe stale/missing/duplicate keys after compaction/merge/split?
- Are iterators/seek bounds and keyspace prefix handling correct across inner/outer key conversions?
- Are cache/metadata updates ordered with file installs so reads never see partial state?
### Pattern: Recovery aborts on tail corruption or partial writes
Evidence:
- WAL tail corruption or lz4 decompress error aborts open
- double-writer secondary tail corruption blocks startup before load
Derived questions:
- Do all WAL/load paths tolerate last-file tail corruption by truncation?
- Is recovery invoked before strict validation in all startup paths (including double-writer)?
### Pattern: Metadata references missing or partially written files
Evidence:
- NoSuchKey after failpoint in SST creation/rename/sync
Derived questions:
- Are file creation/rename/sync operations atomic with metadata updates?
- On file operation failure, is metadata rollback or cleanup guaranteed?
### Pattern: Cleanup/GC races delete live or just-created files
Evidence:
- commit history includes fixes for GC deleting newly created files and local file GC races
Derived questions:
- Can GC/delete run concurrently with ingest/compaction/merge and remove files still referenced?
- Are reference counts or state machines used to prevent early deletion?
### Pattern: Concurrency ordering gaps across rfstore <-> engine boundaries
Evidence:
- multiple rfstore fixes around apply/preprocess/merge/prepare ordering
Derived questions:
- Are rfstore state transitions and engine apply/persist operations ordered with explicit barriers?
- Do apply workers and background workers have a clear happens-before for split/merge/ingest?
## Draft Scanning Checklist (v0)
1. Multi-step durability: can a crash between any two steps leave metadata pointing to missing data?
2. Error handling: any unwrap/ignore of WAL/file/manifest IO errors? Are errors propagated and gated?
3. Async vs sync WAL: if one side fails, can compaction/rotate advance beyond durable data?
4. Recovery dedup: does recovery ever skip applying committed data due to meta checks?
5. Read correctness: can read/scan return wrong values, extra keys, or missing keys without crash?
6. Tail corruption tolerance: are last-WAL corruption and partial writes handled by truncation?
7. Atomic file ops: are rename/sync errors handled with rollback and directory fsync?
8. GC races: can background GC delete files still referenced by in-flight operations?
9. Cross-component ordering: are rfstore state changes and engine apply/persist ordered and idempotent?
10. Backpressure after fatal error: do background workers keep running after a fatal engine error?
11. Partial IO: are short reads/writes or decompress errors correctly classified as corruption and recovered?
## Next Step
- Use this checklist to partition rfstore/kvengine/rfengine and begin Phase 2 scanning.
