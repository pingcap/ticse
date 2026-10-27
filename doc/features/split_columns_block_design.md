# SplitColumnsBlock

## Background and Goals

SplitColumnsBlock is an SST data-block format for CSE. It groups selected
fields across rows to reduce repeated row metadata and improve compression,
while retaining the existing key-value and iterator interfaces. Readers
reconstruct the original TiDB RowV2 value when it is requested.

The design targets smaller complete SSTs with bounded read and write overhead.
The initial read targets, relative to BlockV1 on the same workload, are scan
CPU within 2x and point-read latency around 1.3x. Row reconstruction is an
accepted cost; these targets must be checked through the complete read path.

This document describes the current implementation. Detailed byte layouts,
earlier designs, benchmark results, and reproduction commands are preserved
in the [design history and experiments](split_columns_block_experiments.md).

## Architecture

Split changes the data-block body inside the existing SST pipeline. The
block remains the unit of compression, checksum, cache, and IO. Current and
old-version data sections use the same selected format within an SST.

```mermaid
flowchart LR
    B["SST builder"] --> S["Split block builder"]
    S --> W["BlockWriter"]
    W --> F["SST"]
    F --> T["SsTable"]
    T --> I["Split block iterator"]
    I --> V["Split block view"]
```

| Component | Responsibility |
| --- | --- |
| [SST builder and BlockWriter](../../components/kvengine/src/table/sstable/builder.rs) | Select the format and provide compression settings; retain shared checksum, encryption, block addressing, and index handling. |
| [Split block builder](../../components/kvengine/src/table/sstable/split_columns_block_builder.rs) | Collect row and column statistics, choose placement, and encode candidate bodies. Reuse the shared compressor and pass the encoded winner to BlockWriter. |
| [Split block view](../../components/kvengine/src/table/sstable/split_columns_block_codec.rs) | Own layout interpretation, validation, field lookup, and row reconstruction. |
| [Block iterator](../../components/kvengine/src/table/sstable/block_iterator.rs) | Own navigation and the lifetime of the reconstructed row. |
| [SsTable](../../components/kvengine/src/table/sstable/sstable.rs) | Dispatch reads by persisted format and retain the common point-read, cache, and iterator contracts. |

Format-specific offsets, column states, and placement decisions stay inside
these private block components. Callers continue to consume keys, versions,
metadata, and complete values through the existing SST interfaces.

## Block Layout

The body separates key navigation, row metadata, user metadata, original
values, BlobRefs, and old-version links into streams. It has two modes:

| Mode | Value representation |
| --- | --- |
| Raw | Keep original value bytes. This supports arbitrary keys and values, including blocks spanning tables. |
| Hybrid | Use a column area, a compact row-record area, or both for eligible row values. |

Raw still uses the shared block compressor. It is a mode inside Split; the
SST remains a SplitColumnsBlock SST.

Hybrid is eligible only when the block's keys share one recognized table
record prefix. The writer checks this while collecting rows. The block
stores no table directory, and the reader locates data by the block's row
number. Single-table eligibility does not itself require choosing Hybrid.

### Field Ownership

Placement is decided for an entire column within one block. A selected
column owns that field for every eligible row; its ID does not appear again
in row records. Other fields stay in their row records. Another block can
choose a different column set for the same table.

| Selected columns in a block containing A, B, C | Row area | Column area | Resulting Hybrid layout |
| --- | --- | --- | --- |
| None | A, B, C | Empty | Pure row |
| A, B, C | Empty | A, B, C | Pure column |
| A, C | B | A, C | Mixed row and column |

Pure row and pure column are the two endpoints of the same Hybrid layout.
A mixed row can obtain some fields from each area.

The column directory contains selected IDs observed in this block. It does
not require or represent the complete table schema. Each column distinguishes
a stored value, an explicit NULL, and a missing field for each physical row.
Columns with a value in every row, or NULL in every row, use a uniform state
without per-row bitmaps. Other columns carry state and value-position data.

Row records contain only their actual fields in column-ID order. Missing
fields have no row entry. A column-area field's state determines whether it
is missing, NULL, or has a value. Reconstruction preserves these distinctions;
it does not fill missing fields with NULL or schema defaults.

Column values retain row order. Constant, dictionary, fixed-width, and
variable-width encodings reduce their storage before whole-block compression.
Dictionary entries may be reordered internally while the value-index stream
preserves row association.

## Write Path

### Collect Rows and Choose Block Boundaries

The builder retains original values while collecting statistics for eligible
rows. It tracks field presence, NULLs, value sizes, repetition, and bounded
byte similarity. It also projects Raw, pure-row Hybrid, and pure-column
Hybrid sizes to guide block rotation and choose an initial layout.

Only valid supported row encodings participate in the transformation.
Unsupported values retain their original bytes; tombstones and BlobRefs keep
their own record kinds. Mixed-table keys and resource limits can require a
whole Raw block. At a table boundary, the writer may close a substantial
Hybrid block to preserve its layout, while small ranges can share a Raw block.
Rotation respects user-key boundaries so versions of one key remain together.

### Select Columns at Block Finalization

The finalizer uses a bounded selection process:

1. **Keep an initial layout.** Start with the projected Raw, pure-row, or
   pure-column layout. Hybrid initially needs to save at least 32
   uncompressed bytes over Raw. A pure-column baseline with excessive
   missing-field checks is reconsidered as pure row, subject to the hard
   block-size limit.
2. **Generate a column set.** For each column, compare the row-record bytes
   removable with the cost of its column directory, state, navigation, and
   encoded values. Rank positive savings and select columns within the read
   work and resource budgets. This produces one candidate layout.
3. **Compare complete encoded bodies.** Use the SST's configured compressor
   and level. Replace the current layout only when the candidate saves at
   least 32 encoded bytes. Reuse the winning bytes when writing the block.
   Identical pure-column choices need no duplicate trial.
4. **Optionally try one extension.** With compression enabled, byte similarity
   can justify adding columns excluded by the first size estimate. Apply the
   same budgets and require another actual 32-byte saving before replacing
   the current winner.

The missing-field budget limits the sum of missing-field checks across
selected columns to the number of actual fields in eligible rows, including
explicit NULLs. It limits total work spent checking missing fields across
eligible rows; it does not bound checks or latency for an individual row.
A separate cap bounds the total column-state grid. Both guards apply when
building the candidate set.

Per-column savings guide candidate generation; the whole-block comparison
decides the result. A pure-column baseline may remain even when some of its
columns would not independently enter the candidate set. The process compares
at most the baseline, a size-selected candidate, and one extension, with
shortcuts when choices coincide. It does not search every column subset or
compare every possible layout with compressed Raw on every block.

This policy combines storage estimates, a read-work guard, and actual
compression. Byte similarity is a reason to try a layout, not a prediction
of compressed size. The policy has no calibrated read-CPU or write-CPU model.

## Read Path

A cache miss loads, verifies, and decompresses the selected block through
the existing SST path. The Split view validates the block structure and
locates rows without reconstructing every value. Cache entries can retain
the parsed view together with its backing bytes.

For a requested row:

- Raw returns the original value from the block.
- Hybrid reads the row-owned fields and the selected columns' states and
  values, then merges the ordered column IDs to rebuild the original row.
- Pure-row and pure-column Hybrid use the same contract with one area empty.

Only the requested row is reconstructed. The iterator retains that value
until navigation invalidates it. The current interface returns a complete
row; physical column grouping does not expose a projected-column read API.
Checksums protect stored bytes, structural validation occurs at block open,
and payload validation continues when rows are accessed. Decode failures
must remain errors rather than becoming missing keys or iterator EOF.

## Integration and Compatibility

`kvengine.block-format` selects the format for new WRITE_CF SSTs through the
flush and compaction paths. BlockV1 remains the default; LOCK_CF and EXTRA_CF
retain their existing format. Local and remote compaction carry the selected
format through the existing request and builder boundaries.

This branch replaces the previous Split body in place. Existing Split bytes
are outside its compatibility scope, so matching readers and writers must
be deployed together with data prepared for this format. BlockV1 remains a
separate supported format. A private referenced-value layout is retained
for tests; normal writes use the field ownership described above.

## Validation and Current Limits

Correctness checks compare reconstructed bytes and key/version behavior with
BlockV1 across point reads, forward and reverse iteration, old versions,
missing fields, explicit NULLs, and mixed row/column layouts. They also cover
compression, checksum, cache, fallback records, and invalid data. The main
entry points are the [block builder tests](../../components/kvengine/src/table/sstable/tests/split_columns_block_builder.rs),
[SST format tests](../../components/kvengine/src/table/sstable/tests/test_split_columns.rs),
and [CSE RPC benchmark](../../tests/cloud_engine/engine_basic/test_split_rpc_benchmark.rs).

Performance evaluation uses identical logical inputs and reports complete
SST bytes, block count, read latency/CPU, build CPU, and temporary memory.
Block-level timings explain encoding costs; end-to-end reads establish the
product targets. Different block-rotation policies can change block counts,
so fixed-block comparisons alone do not establish whole-SST savings.

The measurements below were taken on the pingkaicloud implementation captured
by `70c4ba177`; they have not been remeasured after merging tidbcloud main.
The read targets are not yet met across all measured workloads. In the
1,000-column, fully populated TPC-E-derived RPC fixture, warm-cache scan CPU
is 1.62x BlockV1 and point-read P50 is 1.65x. All-present columns avoid
missing-field checks, but reconstructing a wide row still costs CPU. The
fixture's approximately 55% SST saving is specific to its generated values.
See the [measurement and scope](split_columns_block_experiments.md#tpc-e-derived-wide-rpc-results-2026-10-27).
Write cost and temporary memory also remain acceptance concerns when candidate
encoding adds work. The format remains opt-in while those tradeoffs are
evaluated.
