# Split Columns PR Plan

This is the revised execution plan requested on 2026-11-24. It replaces the
previous 11-step schedule with **13 core PRs**: the missing shared-writing work
gets its own PR, and block-grouped query optimization gets an explicit final PR.
PR1–3 keep their numbers. The mapping below accounts for every previous topic.
Read this file before continuing the series and update its progress as work
lands. Further scope or order changes require the user's confirmation.

## Outcome and constraints

Target: `tidbcloud/cloud-storage-engine`, branch `cloud-engine`. Keep 2F1A out of
this series and out of tidbcloud branches.

Deliver the existing Split storage representation and selection policy, its
complete-row read path, and direct-cell Coprocessor TableScan integration. Retain
the approved batch grouping and copy-reduction work as an explicit adaptation
to the merged `cell` interface. Do not replace missing extraction work with a
new format, new thresholds, or speculative abstractions.

- A PR is limited to **4,000 additions plus deletions**, including required
  tests and documents. Moves count both ways. Estimates below are planning
  ranges, not measured future diffs or targets to fill.
- Build and test each increment against its stated predecessors. After a
  predecessor merges, start from the latest main and retain intervening fixes.
- Preserve BlockV1 bytes, its historical block rotation estimate, public byte
  APIs, key ordering, MVCC visibility, sync/async behavior, and error/EOF rules.
- Compatibility follows the current code and selected source changes. Do not
  add historical Split readers, migration protocols, or new compatibility
  promises. Keep the RowV2 flags/checksum handling already merged with PR1.
- Fields remain opaque encoded bytes. Missing, NULL and empty values are
  distinct. Schema defaults belong to the query layer.
- Keep the unified `cell` interface. Do not restore `ColumnReader`,
  `SplitColumnReader`, `with_column_reader`, or `cell_with_reader`, including as
  temporary extraction scaffolding.
- Reuse meaningful tests. Do not add weak tests, duplicate entire old test files,
  or remove required coverage to satisfy the line cap.
- Keep design documents in English and limited to design. Results and full
  review reports belong in PR descriptions and external artifacts.

## Fixed implementation sources

These are source references, not instructions to cherry-pick whole branches.
Current main and merged PR1 govern existing interfaces and upstream fixes.
Extract only the relevant changes and record the source mapping in each PR.

| Reference | Fixed revision(s) | Ownership |
|---|---|---|
| Storage | `e96828a8ad641a18b3bb757ad09959a9d9bb63d4` | Shared writer, iterators, Split codec/builder, SST integration, native row implementation; adapt its obsolete reader APIs. |
| Production | `a2f61441e009111aed17299970ea3f2dc54efb3c` | Configuration, flush, compaction, worker and legacy ingest integration. |
| Failed output cleanup | `7d99ba9caf6a4473b199609d55c7b3aca49237eb` | Drain uploads before deleting failed SST/blob outputs, preserving the original error. |
| Compaction progress | `971dc0465fa6faab57d8a74d2621b155e3b4c1a2` | Resume queued compactions after terminal errors release a running slot. |
| Query path | `a10253344923ae02d1ca8107af2ebe74e0cefcbf` | Retained values through cloud storage, scanners, DAG storage and TableScan. |
| Block grouping | `5f675809833ab3ba3ea89ad17e12d1e39d053ca9` | Experimental producer/consumer grouping by underlying block. |
| Copy reduction | `758a00b022e38e1ee29faba3560bcddb36180173` | Follow-up avoiding fallback-cell staging copies; this patch alone does not implement grouping. |
| Direct cell | `3d56b7b79beb16bc0491e435a520ac9b69e2cf33` | Reader-free API now incorporated into PR1. |
| RowV2 traversal correction | `91019fa21b5f70a3cabfa2bebb7e3335309e83a2` | Flags/checksum correction now incorporated into PR1. |
| Benchmark tools | `678b9d53b3758a3eb297b7f9a2136edf0d3f961f`, `e8e3cc757d4bc4cb902e93ab3ec2218d0f4e1d97` | Separate block/SST and RPC comparison harnesses, plus coarse-clock assertion correction. |
| Tracker | `94a910835b24d4ca6315730eb0855c0fd111a4f0` | Separate task-poll cache-miss accounting optimization. |

The empty-row/allocation correction `863e36e0293a846f348f458dbea460b6a2061d9c`
and BlockV1 read-path correction `e96828a8ad` are already in the Storage source.
Preserve them while extracting; they are not additional missing cherry-picks.
Production includes the two error-path corrections when equivalent behavior is
absent from its actual main. They must not disappear as unrelated cleanup.

## Schedule and progress

Dependencies name required interfaces, not permission to combine PRs. Execution
is sequential against main after the previous increment merges.

| New PR | Deliverable | Previous scope | Required predecessors | Size / status |
|---|---|---|---|---|
| 1 | RowValue, iterator metadata, RowSlice traversal | PR1 | — | Merged #7107 |
| 2 | Extract BlockV1Builder | Delivered part of PR2 | 1 | Merged #7163 |
| 3 | Cache ownership and shared current/old block loading | PR3 | 1–2 | Merged #7220; 592 changed lines |
| 4 | Complete shared block/SST writing | Undelivered part of PR2 | 2 | Code complete; 991 changed lines; PR not yet opened |
| 5 | Separate block and table iterators | PR4 | 1, 3 | Estimate 2.3–2.8k |
| 6 | Split wire primitives, encoders and exact encoding sizes | PR5; explicit primitive extraction from PR7 | 1 | Estimate 2.5–3.6k |
| 7 | Immutable SplitColumnsBlockView and full-row reconstruction | PR6 | 6 | Estimate 3.0–3.6k |
| 8 | Split builder, admission, column selection and candidate comparison | PR7 after primitive extraction | 4, 6–7 | Estimate 3.8–4.0k; measure early |
| 9 | SST format dispatch, Split reads and cached views | PR8 | 3–5, 7–8 | Estimate 3.0–3.8k |
| 10 | Native retained RowValue and lazy direct cells | PR9 | 1, 7, 9 | Estimate 2.0–3.4k |
| 11 | Production write policy and complete integration | PR10, including required failure handling | 4, 8–9 | Estimate 2.3–2.8k |
| 12 | Retained values through Coprocessor TableScan | PR11 query integration | 1, 10; 11 for production E2E | Estimate 2.4–3.4k |
| 13 | Block grouping and copy reduction through the cell interface | Explicit ownership of preserved query optimization | 10, 12 | Estimate 1.0–2.0k; design gate below |

Recorded progress:

- PR1: [#7107](https://github.com/tidbcloud/cloud-storage-engine/pull/7107),
  merged as `d21c340d701c823c2826c494c6d5901a76639cdc`.
- PR2: [#7163](https://github.com/tidbcloud/cloud-storage-engine/pull/7163),
  merged as `e5d540fd4a78d372dea54ca9bb93bcaabd1dcf2f`. This completes the
  extraction only; the remaining original scope is now explicitly PR4.
- PR3: [#7220](https://github.com/tidbcloud/cloud-storage-engine/pull/7220),
  merged as `29569529f0bfcff9b5726098d8918eeb8b31b884`.
- PR4: implemented on `malikhou/refactor_block_writer`, based on main
  `29569529f0bfcff9b5726098d8918eeb8b31b884`. Extracts the shared writer from
  the Storage reference, retaining main's BlockV1 encoding, rotation and failure
  behavior. The 991 changed lines include this plan; a PR has not been opened.
- PR5–13: not implemented in this series. Their reference implementations are
  preserved in the source table; preservation is not delivery to main.

## Increment boundaries

Paths below are relative to the repository; SST module names refer to
`components/kvengine/src/table/sstable/`.

### PR1–3: completed implementation boundaries

- PR1 owns the public RowValue/RowBlock contract, metadata getters and forwarding,
  plus RowSlice field traversal and its flags/checksum correction.
- PR2 owns BlockV1 entry buffering/body encoding. The outer writer still owns
  compression/checksums/indexes. The merged patch does not supply the generic
  shared-writing contract.
- PR3 owns CacheItem/DataBlockHandle and shared current/old section loading.
  Preserve origin-based cache keys, byte APIs, insertion-only shared-buffer
  detachment, bypass ownership, accounting and synchronous-file async fallback.

### PR4: shared writing

Files: `builder.rs`, `blockv1_builder.rs`, relevant existing builder tests.

Deliver the private static BlockBuilder contract, fallible `finish_into`,
`BlockWriter<B>`, `BuilderImpl<B>` and common `encode_block_body`. The public
Builder remains a BlockV1 adapter. Reuse compression, checksums, addressing,
indexes, current/old-version bookkeeping and reusable buffers.

Keep the distinction between soft rotation estimates and exact serialized/hard
sizes, including late old-version links and same-key history. Add Split-specific
admission and prepared-candidate hooks with their actual consumers in PR8;
format dispatch belongs to PR9.

Verify unchanged BlockV1 bytes/rotation, compressed and uncompressed output,
old-version placement, properties and existing failure semantics.

### PR5: iterator separation

Files: `iterator.rs` into `block_iterator.rs` and `table_iterator.rs`, associated
exports and direct callers.

Separate block parsing/navigation from SST current/old-block switching using
PR3's owning handle. Forward `version`, `meta`, `value_len` and existing payload
interfaces. Preserve seek/prev/next_version, reverse scans, EOF recovery,
sync/async behavior and errors. Keep BlockV1 borrowing and its existing fast
read path. Split iterator dispatch arrives in PR9.

Verify the same navigation/MVCC cases before and after extraction, including
block boundaries and current/old I/O errors. Do not introduce row reconstruction
into metadata-only calls.

### PR6: wire primitives and encoding sizes

Extract one private encoding module from the Storage source's codec and builder.
It owns wire constants/tags, RecordKind/BlockMode, widths, varints, byte planes,
state/rank encoding, cumulative column ends, dictionary headers/packed IDs and
fixed/variable dictionary values. Include pure cell-span, column-payload and
inline-record encoding and their exact serialized-size arithmetic.

Concrete builder helpers owned here include `encode_states`, byte-plane writers,
`encode_base_values`, dictionary size/encoding functions, `encode_column`,
`encode_column_run`, `ColumnSerializedSizes`, rank/bitmap sizes, `RowRanks`,
inline record encoders and their varint/token sizes. Keep bounded/checkpointed
key/raw/row ends distinct from cumulative column-value ends.

Statistics, distinct-value tracking, overlap/period heuristics and placement
policy stay in PR8. Pure helpers do not read configuration or choose columns.
Verify independent wire fixtures, bit-width/offset boundaries, empty values,
dictionary ID tails and Missing/NULL/value states. Encoder and decoder tests
must not merely reproduce each other's arithmetic.

### PR7: immutable block view and reconstruction

Files: `split_columns_block_codec.rs` and focused decoder tests.

Deliver SplitColumnsBlockView::open, structural validation, row/key/version/
metadata access and the single decoded column directory. Directory entries
retain the existing 16-byte layout plus parallel IDs; parse eagerly once per
view, without OnceLock. Expose directory memory usage for PR9.

Deliver state/rank/value location, full-row preparation, layout and encoding,
point-read output into caller storage, and reusable forward-cursor support.
Keep original logical lengths and present-field counts available without field
preparation. Preserve Raw/Hybrid, missing/NULL/empty fields, empty rows, mixed
inline/column fields, old links, user metadata, tombstones and BlobRefs.

PR7 owns byte-level lookup/reconstruction, not retained RowValue adapters.
Validate decoder behavior with encoded fixtures and PR6 primitives. Existing
builder-driven directory tests arrive in PR8, avoiding a test dependency on a
future builder. Cache/iterator tests arrive in PR9–10.

### PR8: Split builder and selection

Files: `split_columns_block_builder.rs`, the common writer's consumed hooks,
and focused builder tests.

Own input classification and RowV2 preparation, mutable statistics/size models,
admission and rotation, table-prefix eligibility, row/state/input budgets,
old-version link patching, reset/error state and final body construction.
Retain the existing per-column choice, missing-field budget, overlap/period
heuristics, bounded candidate set and actual compressed-size comparison. Pure
row and pure column are endpoints of Hybrid; a row may mix both sources.

Raw fallback and no table directory remain part of the format. Column values
retain physical row order; dictionary entry ordering does not reorder rows.
Raw remains a mode inside the Split format; it does not turn that block into
BlockV1. The directory describes selected observed IDs, not a complete table
schema.
Retain row-length/present-count summaries, cumulative column byte planes and
packed dictionary IDs. Keep original input available for existing fallbacks.

Add and consume `prepare_finish` / `take_prepared_encoded_body` together: the
common writer must reuse the winning compressed bytes rather than encode or
compress again. Check checksum-bearing and unsupported RowV2 inputs against the
current parser and exact output semantics; traversal support alone must not
silently make an unsupported row eligible for a lossy transformation.

Verify exact size vs emitted bytes, soft/hard limits, table transitions,
missing/NULL/mixed columns, empty converted rows, original-byte fallback,
candidate rejection and resource bounds. Move the existing primitive tests to
PR6 and builder-dependent directory cases here.

Size evidence: the saved builder plus its separate tests is 4,351 lines.
Identified wire helpers/tests remove 886 lines; deferred directory cases add
197, leaving 3,662 source/test lines before hooks/imports/docs. This is not a
verified PR diff. The ignored exhaustive subset oracle belongs to tool work,
not default correctness coverage. Measure this increment before implementation
expands; if it still exceeds 4,000, propose an additional cohesive split.

### PR9: SST integration

Files: SST module dispatch, `sstable.rs`, `cache_item.rs`, both iterators,
`builder.rs`, `l0table.rs`, `table/format.rs`, `table/tiny_meta.rs` and their
relevant tests/callers.

Own BlockFormat and existing format-property interpretation, internal
FormatBuilder/L0 construction, Split block iterator, point reads, current/old
sections, multi-CF L0 offsets and metadata-only recovery paths. Cache an
Arc<SplitColumnsBlockView>, charge body/view/directory once, and reuse it on
hits. Retain PR3 ownership/detachment behavior and generic raw cache callers.

The internal construction seam enables real SST round trips; production format
selection remains PR11. Verify BlockV1/Split and mixed inputs/rewrites,
none/LZ4/Zstd, encryption/checksum coverage, historical versions, embedded L0
offsets, cache bypass/eviction and malformed input/I/O handling. Reuse one view
per cached block. Metadata-only access must not prepare a complete row.

### PR10: native retained row views

Files: codec RowBlock adapters and request-owned inline lookup state, Split
iterator/TableIterator row access and table/concat/merge forwarding.

Use the existing `RowBlock::{set_requested_columns, cell, encode_row}` contract.
Share PR7's immutable directory through PR9's owner; do not add SplitRowBlock,
a second directory or a reader wrapper. Keep request-specific state outside the
shared cached view. Lazy inline indexing and requested-column hints must still
support arbitrary later IDs and concurrent different hints.

Retain the existing full-projection byte-path decision and one-time full-row
materialization. RowValue creation, lengths, versions and metadata do no full-row
preparation. A selected column's Missing state is authoritative; never look for
that field again in inline storage.

Verify ownership after iterator movement/drop and cache eviction, late/different
hints, selected versus inline reads, malformed accessed records, exact full-row
output and metadata-only behavior. Reuse direct-cell tests; adapt useful old
reader tests to observable behavior without restoring the deleted APIs.

### PR11: production writing and failure handling

Sources: Production plus Failed output cleanup and Compaction progress.

Complete inventory:

- Startup/online config, options/config manager and server initialization.
- Capture format/protocol policy when creating normal/initial flush tasks and
  compaction requests; local and remote execution use the same captured policy.
- Standalone WRITE_CF and multi-CF L0 flush; L0/L1+/major row compaction.
- Destroy-range, truncate-ts and trim-over-bound rewrites, SST rotation and
  persistence, required FormatBuilder reset/SnapVersion/lock-CF adapters.
- JSON compaction request defaults and validation; reject unsupported requests
  before worker admission; preserve the existing fallback policy.
- Legacy restore/ingest conversion through EngineCore and rfstore conversion/
  task creation. Keep the existing source exceptions: LOCK_CF/EXTRA_CF, bulk
  load and cloud-worker `/write_sst` continue to use BlockV1.
- On failed building/uploading, drain uploads before removing generated SST/blob
  outputs from the correct filesystem layer and preserve the original error.
  After any terminal result releases a slot, resume pending compactions.

Files span `kvengine/{config,config_manager,options,engine,flush,compaction}.rs`,
`cloud_server/src/tikv_server.rs`, `cloud_worker/src/server.rs`, and rfstore's
`store/{ingest,peer_fsm}.rs`, plus targeted existing integration tests.

Verify policy snapshots, defaults/online validation, local/remote parity,
restart/mixed-format reads, rewrite/restore paths, failed output cleanup and
queue progress. Recheck main before porting failure corrections; preserve any
newer equivalent implementation. Update design/configuration documents here.

### PR12: Coprocessor TableScan integration

Files: `kvengine/src/read.rs`, query-common storage/scanner, cloud store and txn
store, DAG `storage_impl.rs`, executor `util/scan_executor.rs` and
`table_scan_executor.rs`, with focused row-value and storage tests.

Thread retained RowValue through OwnedRowPairEntry/IndexedKvPair and scanner
batches into column filling. TableScan explicitly opts in; ordinary point reads
retain their byte behavior. Preserve opt-in across scanner resets and avoid
premature full-value calls during filtering, statistics or batch construction.
Decode selected cells directly into output columns through `cell`.

Preserve read_ts/MVCC/locks, raw/native mixed batches, common handles and virtual
columns, duplicate/unordered projections, Missing defaults versus explicit NULL,
row sampling, successful-prefix/earliest-error behavior and scheduling/yield
cadence, including final partial batches. Full-row fallback reuses PR10.
Run real Coprocessor end-to-end validation; block microbenchmarks are insufficient.

### PR13: block grouping and copy reduction

Sources: Block grouping and Copy reduction, adapted to the direct-cell contract.
The source experiment is not already delivered by PR1 or automatically
compatible with it.

Deliver grouping by underlying block with physical row indexes and original
output positions, then fill each requested column while retaining output order.
Borrow contiguous cells into the final output and reuse scratch for bytes that
need assembly. Avoid per-cell Vec allocation, copied staging arenas and whole
row clones. Keep mixed inline fields and fallback rows supported.

Before implementation, settle the minimal opaque underlying-block identity.
Per-row SplitIndexedRow wrapper addresses cannot identify a shared block, and
kvengine BlockCacheKey must not leak into query-common dependencies. Keep cell
access unified; no new public reader/batch-decoder interface is implicitly
approved by this plan. Define the concrete setup reuse available under that
contract: grouping alone does not eliminate per-cell lookup/preparation.

Verify one/interleaved blocks, gapped/reversed row indexes, mixed inline/column
rows, lifetimes, Missing/NULL/empty values and earliest-error/output order.
Measure full and partial scans against PR12. If the adaptation cannot preserve
useful performance through `cell`, report the measured/design limitation for a
user decision; do not silently omit this stage or restore a reader API.

## Complete behavior ownership

| Existing requirement or optimization | Owning PRs |
|---|---|
| Metadata-only version/delete/length access; no premature full value | 1, 5, 9–10, 12 |
| BlockV1 encoding, rotation, borrowed reads and common I/O | 2–5, 9 |
| Raw/Hybrid only; one-table eligibility; no table navigation | 6–8 |
| Physical row order; byte-plane cumulative offsets; packed dictionary IDs | 6–8 |
| Missing/NULL/empty semantics and row/column mixed lookup | 6–8, 10, 12–13 |
| AllValue/AllNull omit bitmap streams; mixed states use existing ranks | 6–8 |
| Exact original lengths/counts without field traversal | 7–10, 12 |
| Existing per-column estimates, budgets and compressed candidate policy | 8 |
| One compact immutable parsed directory per cached block | 7, 9–10 |
| Full-row preparation/encoding reuse and forward cursor invalidation | 7, 9–10 |
| Raw records, tombstones, BlobRefs, metadata and old-version links | 7–9, 11–12 |
| Format properties, L0/tiny metadata, mixed formats and recovery | 9, 11 |
| Config, local/remote writes, rewrites and restore conversion | 11 |
| Failed-file cleanup and queued compaction progress | 11 |
| Lazy retained values through real TableScan | 10, 12 |
| Block grouping, stable identity, output ordering and reduced copying | 13 |
| Benchmark harnesses and independent tracker optimization | Supporting work below |

## Supporting work with separate review

These items are assigned explicitly but do not expand the 13 core PRs. The same
4,000-line limit and meaningful-test rules apply to their PRs.

| Item | Scope and source | Timing |
|---|---|---|
| B1 | Block/SST comparison tools from Benchmark tools: storage bytes, blocks, compression and full-row/metadata reads. Keep focused reusable harnesses; omit redundant output/report files and benchmark-like unit tests. | Available before PR8–10 measurements; keep tool changes separate. |
| B2 | RPC/Coprocessor and TPC-E-shaped end-to-end harness from Benchmark tools, with the needed coarse-clock correction and batch comparison cases. | Available before PR11–13 measurements and final integration. |
| T1 | Tracker cache-miss batching from Tracker; preserve task-poll, nesting, thread migration and final observation semantics. | Independently reviewed; hold its version equal on both sides of every Split comparison. |

Build-warning cleanup is separate maintenance, not a prerequisite feature to
copy wholesale. The preserved ARM flag correction `e8383bb0d925d08f310c8eeb30147531466f3310`
and prior allocator fix must be checked against current main; create no duplicate
change when already resolved. Unrelated old branch fixes are neither imported
nor counted as Split delivery.

## Validation and completion gates

Each PR must compile independently, pass `make format`, warning-free
`make clippy` when Rust changes, and targeted tests for its behavior. Use the
existing shared navigation/format cases across supported implementations.
Failpoint tests remain in the dedicated failpoint suite. Run Cargo serially,
with persistent external target/temp storage; do not use `/tmp` for artifacts.

Distribute the saved large test files by behavior. Primitive tests belong to
PR6, decoder fixtures to PR7, builder/candidate tests to PR8, SST/cache/MVCC tests
to PR9, native lifetime/lazy-lookup tests to PR10 and scanner/query tests to
PR12–13. No test may depend on a later implementation merely because its source
file originally combined them.

Reuse the benchmark harnesses for same-period comparisons of BlockV1, the
historical complete Split reference at
`758a00b022e38e1ee29faba3560bcddb36180173`, and the extracted/adapted version.
That historical tree includes production writing and query batching; `e96828a8ad`
does not. Record exact executable source SHAs and build settings for each run.
Use BlockV1 and Split from the same current base for the primary comparison;
report historical-reference differences separately so intervening main changes
are not attributed to the format. Use
64 KiB block targets, LZ4 and Zstd; include uncompressed bytes where explaining
layout overhead. Report equal logical payloads, SST bytes and block counts.
Cover multiple TPC-E-shaped tables, 10–100 columns, thousand-column full rows,
the previously requested 1017–4096-column range, fixed and scattered sparse
columns, NULL-heavy and NULL-light rows, and variable lengths. Retain the 20-byte
and variable-length average-8-byte cases where comparing the earlier results;
an average length must not silently become a fixed width. Include full and
partial TableScan and point reads. Include overlapping SSTs,
multiple versions and read_ts filtering rather than only one SST/one version.

The stated initial goals remain scan CPU within 2x BlockV1 and point-read CPU
approximately 1.3x, with compression and end-to-end latency reported separately.
PR10–13 must preserve the approved complete-row path and evaluate partial-scan
benefits. Do not infer end-to-end results from a block-only benchmark or change
tracker/tool/compiler conditions on only one side.

After PR13, validate the assembled branch through the repository's CSE compose
deployment, restart, targeted flush/compaction/MVCC regression and real
Coprocessor queries. Preserve reproducer commands and results outside design
files. A failed functional gate or unmet performance goal remains explicit work;
compiling alone does not complete the series.

Before each ready-for-review PR, run the repository deep-review skill and paste
the full approved report into its description; otherwise keep it draft. Use
MalikHou <malikhou01@gmail.com>, signed-off commits, git/SSH push and the GitHub
web flow, without gh. Preserve pre-existing user changes.

Track completion by delivered scope, not PR closure or line count. Record the
actual base, source mapping, changed-line count and PR/commit in progress notes.
Version-control this plan so it travels with the series; links to untracked
local plans alone do not preserve the execution agreement.

## Design audit

These are plan-level contracts, not claims that unimplemented stages passed.

| Principle | Status and evidence | Verification |
|---|---|---|
| Open/Closed | Conditional: PR4 supplies one private encoding seam; PR9 owns format dispatch. | Unchanged BlockV1 bytes/rotation; consumers do not branch on codec internals. |
| Liskov Substitution | Conditional: PR5/9 preserve one navigation/MVCC/error contract. | Shared sync/async, seek/version/EOF/error cases and cell/full-row agreement. |
| Dependency Inversion | Conditional: PR11 captures policy at task creation; codecs remain configuration-free. | Local/remote policy parity and direct caller inspection. |
| Single Responsibility | Pass at plan level: wire helpers, selection, directory, caching and query batching have named owners. | Review actual file/symbol ownership at extraction; no second directory/policy implementation. |
| Interface Segregation | Pass at plan level: current cell/encode_row contract is explicit; PR13's identity extension requires a concrete design. | No reader API restoration or engine cache types in query interfaces. |
| Law of Demeter | Conditional: owning handles and direct row operations hide buffers/offsets. | Inspect PR9–13 lifetime and consumer call paths; keep request state private. |
| Composition over Inheritance | Conditional: shared I/O/cache/writing replace parallel pipelines. | PR8 consumes prepared compressed bytes once; PR11 reuses the same builder locally/remotely. |
