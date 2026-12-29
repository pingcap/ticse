# SplitColumnsBlock

## Background

CSE row SSTs serve point reads, range scans, MVCC version lookup, and compaction.
BlockV1 stores complete values together with their keys. For TiDB RowV2 values,
each row repeats column IDs, offsets, and NULL information. Values from the same
column are separated by other fields, which can limit block compression.

SplitColumnsBlock separates navigation metadata from value data and groups
selected columns across rows. It reduces repeated row structure and exposes
similar bytes to the block compressor. Readers reconstruct the original RowV2
when a caller requests a complete value. The existing KV interface is preserved;
compression, checksums, encryption, caching, and IO remain at block granularity.

## Overview

An SST records its data block format in its properties. Its current and old
version sections use the same codec; different SSTs in an LSM tree may use
different codecs. SplitColumnsBlock changes the data block body and reuses the
existing SST indexes, filters, properties, and footer.

Split has two block modes:

| Mode | Representation |
| --- | --- |
| Raw | Ordinary values retain their original bytes. Tombstones and BlobRefs use separate record kinds. |
| Hybrid | Convertible RowV2 values share a block-level column selection. Selected fields live in the column area; the remaining fields live in row records. |

Raw is a mode within SplitColumnsBlock and uses its header and navigation
metadata. It does not change an individual block into BlockV1.

Hybrid requires all keys in the block to share one recognized table-record
prefix. A block crossing table prefixes uses Raw unless the writer closes the
previous block before admitting the next table. This restriction removes the
need for a table directory. Table identity remains part of the stored key.
A single-table block may still use Raw because of size or resource limits.

Column selection applies to the whole block. Selecting no columns gives row
storage; selecting all observed columns gives column storage; selecting a
subset gives mixed storage. These are cases of the same Hybrid layout. A row
can obtain some fields from its row record and others from the column area.

The column directory contains selected IDs observed in this block. It is not a
complete table schema. The codec preserves missing fields, explicit NULLs, and
encoded cell bytes without applying schema defaults or interpreting SQL types. The KV
interface does not expose column projection or independent column IO.

## Architecture

Format policy is captured by flush and compaction tasks and passed to the SST
builder. The codec does not read runtime configuration. Local execution, remote
execution, and local fallback use the format recorded in the task.

| Component | Responsibility |
| --- | --- |
| [SST builder](../../components/kvengine/src/table/sstable/builder.rs) | Dispatches the format, manages current and old version sections, and writes the shared block frame and indexes. |
| [Split block builder](../../components/kvengine/src/table/sstable/split_columns_block_builder.rs) | Classifies input, tracks column statistics, selects a layout, and serializes the body. |
| [Split block encoding](../../components/kvengine/src/table/sstable/split_columns_encoding.rs) | Defines the wire format and shares encoding, decoding, and size calculations between the builder and reader. |
| [Split block codec](../../components/kvengine/src/table/sstable/split_columns_block_codec.rs) | Opens the block, validates accessed data, locates cells, and reconstructs RowV2. |
| [Block iterator](../../components/kvengine/src/table/sstable/block_iterator.rs) | Owns the current position, row preparation buffer, and forward column cursors. |
| [SST reader](../../components/kvengine/src/table/sstable/sstable.rs) | Selects the codec and uses shared block loading, caching, and version lookup. |

The generic SST writer owns compression, checksum framing, and encryption.
When layout selection has already compressed a winning candidate, the writer
uses those bytes directly instead of compressing the body again.

## Block Layout

The uncompressed body has the following organization. Section offsets are
relative to the start of the body.

```text
+------------------------------------------------------------+
| Header: mode, row count, widths, version base, section ends  |
+------------------------------------------------------------+
| Common key prefix                                          |
+------------------------------------------------------------+
| Row metadata: optional key ends, versions, tags, row stats   |
+------------------------------------------------------------+
| Mode section 1: optional row ends, then column directory     |
+------------------------------------------------------------+
| Mode section 2: optional row records, then column data       |
+------------------------------------------------------------+
| Key suffix bytes                                           |
+------------------------------------------------------------+
| Sparse old-version links                                   |
+------------------------------------------------------------+
| User metadata                                              |
+------------------------------------------------------------+
| Raw value bytes                                            |
+------------------------------------------------------------+
| BlobRefs                                                   |
+------------------------------------------------------------+
```

Raw leaves both mode sections empty. In Hybrid, row-only storage has row ends
and row records; column-only storage has a directory and column data; mixed
storage has both. The header identifies which sections are present.

### Shared row metadata

Each physical record has a key suffix, version delta, and record tag. The tag
distinguishes RawValue, RowV2Columns, Tombstone, and BlobRef, and indicates
whether an old-version link exists. A record represents one version of a key,
so older versions occupy their own records in the old version section.

Raw values, BlobRefs, and old-version links use sparse streams. A checkpoint
every 64 records stores the counts preceding that group; tags within the group
determine the selected record's ordinal. Raw ends locate variable-length
payloads. BlobRefs use fixed-size records. Old-version links contain timestamps
used by the existing SST version lookup path.

When every key suffix has the same length, the key-end width is zero.
The reader divides the suffix area length by the row count to obtain the
stride and locates each suffix by row number. No key ends are stored.

Versions are relative to the minimum version in the block. Version deltas
and end streams use byte planes that group bytes by their position within
each integer. Variable-length key suffixes, raw values and row records store
lengths with an absolute end every 64 entries. Variable-length column values
store cumulative ends so the reader can locate adjacent boundaries directly.
Rank checkpoints and user metadata offsets use little-endian integers.

User metadata is omitted when empty, stored at a fixed width when every record
has the same nonzero length, or addressed through an offset array otherwise.
Hybrid also stores the original RowV2 byte length and present-field count in two
arrays indexed by physical row number. Each array uses byte planes with a
block-wide width of 1, 2, or 4 bytes. The count includes explicit NULLs and
excludes missing fields; other record kinds have zero entries in both arrays.
These values are available while writing and let readers account for bytes and
choose a read path without inspecting fields. Raw mode needs neither array.

### Hybrid row records

A row record contains only present fields whose columns were not selected for
the column area. Entries are ordered by column ID and use unsigned
variable-length integers for counts, ID deltas, and lengths:

```text
present field count
    column ID delta + NULL flag
    value length + encoded cell bytes    // non-NULL fields only
    ...
```

A missing field has no entry. An explicit NULL has an ID and NULL flag but no
value bytes. A non-NULL empty value has an ID and a value length of zero; it
remains distinct from both missing and NULL.

Selected column IDs are removed from every converted row record, including
rows where the selected field is NULL. The column state determines whether
that field exists in a particular row. Fields have exactly one owner, and a
reader rejects an ID appearing in both the row record and column directory.

When a row-record area exists, an empty converted row stores a zero field count.
RawValue, Tombstone, and BlobRef records consume no row-record bytes.

### Column directory and states

Directory entries follow column ID order. Each entry identifies the state and
value encodings. The reader derives bitmap and rank lengths from the state tag
and row count. Only columns with a value bitmap store a non-NULL value count.
The value count and width determine the size of fixed-width payloads.
Short constants can be stored directly in the directory.

Each bit describes one physical row. RawValue, Tombstone and BlobRef records
count as missing for every selected column.

| State encoding | Representation |
| --- | --- |
| AllValue | No bitmap. The physical row number is the value ordinal. |
| AllNull | No bitmap or payload. |
| ValueOrNull | One bitmap. A set bit means value, a clear bit means NULL. |
| ValueOrAbsent | One bitmap. A set bit means value, a clear bit means missing. |
| NullOrAbsent | One bitmap. A set bit means NULL, a clear bit means missing. |
| Bitmaps | One value bitmap and one NULL bitmap. Both clear means missing. Both set is invalid. |

Each bitmap occupies `ceil(row_count / 8)` bytes. A value bitmap has one
`u16` checkpoint per 64-row group after the first. The checkpoint counts
preceding non-NULL values. The first group's count is always zero and is
implicit. For a set value bit at row `r`, the ordinal is

```text
group = floor(r / 64)
value ordinal = rank[group] + popcount(value_bits[group * 64 .. r])
```

The range excludes `r`. NULL and missing cells have no value ordinal.

### Column values

Non-NULL values retain physical row order. State and rank associate them with
rows; no value-sorted row mapping is stored.

| Encoding | Representation |
| --- | --- |
| NoValues | No non-NULL payload. |
| Constant | One copy of the value, inlined into the directory when short. |
| FixedWidth | Equal-width values stored as byte planes. |
| Offset16 / Offset32 | Cumulative end offsets in byte planes followed by the original variable-length bytes. |
| Dictionary | Packed dictionary IDs in row order, optional dictionary offsets, and distinct values. |

Dictionary payloads begin with a count and layout header. IDs use a fixed bit
width of `ceil(log2(distinct values))` and are packed consecutively; readers
extract the selected ID without unpacking the stream. Equal-width dictionary
entries need no offset array. Variable-width entries use cumulative end offsets
before the dictionary bytes. The encoder reuses the ordered dictionary
from column statistics and maps its slots to IDs in byte order. NULLs and
missing fields consume no ID. Encoding selection uses lengths, distinct-value
counts, byte overlap, and repetition distance. A dictionary can remove
repeated values, while fixed widths or offsets can preserve periodic patterns
for the outer compressor. Cell bytes remain opaque to the codec.

## Writing and Layout Selection

The writer first classifies tombstones and BlobRefs, then attempts to parse
ordinary values as RowV2. Unsupported ordinary values retain their original
bytes. Invalid record metadata, malformed BlobRefs, and tombstones with payloads
are rejected. Original values remain available during building so selection
can return to Raw or another valid layout.

### Block boundaries and resource limits

The builder projects body size before admitting the next record. At an allowed
key boundary, it closes a nonempty block when the projected body exceeds the
target. It may also close a Hybrid block when the next key crosses tables and
the current projected size exceeds one quarter of the target. Keeping table
boundaries between blocks allows more blocks to remain eligible for Hybrid.

The target is a soft limit. A group of old versions for the same key is not
split solely to meet it. The final body must satisfy the configured hard limit.
The rotation estimate is monotonic and separate from the exact serialized size.

Conversion has bounded input and state budgets. Current limits include 8 MiB
of convertible RowV2 input, 65,535 physical rows and observed columns, and
16,777,216 cells for both present-field accounting and the row-by-column state
grid.
These constrain conversion work, not the size of every Raw block or total
process memory. Ineligible blocks retain a Raw representation.

### Choosing columns

During building, the size model compares Raw, row-only Hybrid, and column-only
Hybrid. Hybrid must save at least 32 uncompressed bytes over Raw to enter the
initial selection. When a row is admitted, the builder uses its parsed fields
to accumulate the bytes saved by moving each field out of the row record.
A row that triggers rotation leaves these totals unchanged. At finalization,
column selection uses the totals directly without parsing the rows again.

Each column contributes the following estimate.

```text
saving(c) = row-record bytes removed by moving column c
cost(c)   = column directory + states + ranks + encoded values
net(c)    = saving(c) - cost(c)
```

The estimate includes count and length fields, ID encoding, and the change to
the following ID delta after removing a field. Column costs include length
fields and use a conservative directory ID width. Individual savings are local
estimates; moving several columns can change their combined cost.

Let `E` be the number of convertible rows, `P(c)` the number containing column
`c` including NULLs, `F` the total present-field count, and `N` the physical
record count. Positive-net columns are considered in descending net savings,
with column ID breaking ties. The candidate set `S` must satisfy:

```text
sum(E - P(c), c in S) <= F
N * |S| <= maximum column state cells
```

The first condition limits missing-field checks during reconstruction relative
to the actual fields stored. The second bounds the state grid.

When the initial column-only layout exceeds the missing-field budget, the
builder checks Raw and row-only against the hard uncompressed size limit.
If both fit, row-only must save at least 32 bytes over Raw. The builder uses
the projected sizes for uncompressed blocks and compares the actual encoded
sizes when compression is enabled. If only one fits, it becomes the baseline.
If neither fits, the original column-only layout remains the baseline.

### Comparing encoded candidates

With compression enabled, bounded byte-overlap estimates can nominate one
additional column set even when its uncompressed estimate does not win. The
estimate considers redundancy remaining after column value encoding and uses
the same missing-field and state budgets.

After choosing the baseline, the finalizer evaluates one candidate from
positive net savings and at most one overlap extension. It uses the configured
block compressor and level. A replacement must fit the uncompressed hard limit
and save at least 32 encoded bytes over the current winner.

```text
encoded_size(candidate) + 32 <= encoded_size(winner)
```

Identical layouts or the absence of candidates can bypass trial compression.
The selector does not enumerate all column subsets or compare every block
against compressed Raw. Size estimates guide the search; actual encoded size
decides a candidate replacement.

## Reading

The SST reader locates a block through the existing index, loads or reuses its
decompressed body, and selects a record by key and version. Navigation and
version selection use shared row metadata before requesting field data.

The [iterator interface](../../components/kvengine/src/table/table.rs) separates
these operations:

| Operation | Work for a converted Split row |
| --- | --- |
| `version()` / `meta()` | Read version or flags without parsing fields or encoding RowV2. |
| `value_len()` | Read the stored RowV2 length, excluding the Value header and user metadata. No field traversal or RowV2 encoding. |
| `value()` | Prepare field descriptors and encode the complete RowV2 payload when needed. |
| `row_value(Q)` | Offer a field-addressable row for a projection of `Q` stored fields; unsupported rows and count-based fallbacks use `value()`. |

Table, Concat, Merge, and prefixed-row iterators delegate these operations to the
active child. Ordering, MVCC filtering, and exact length accounting use metadata
without preparing row fields. `has_newer` shares the LSM lookup order and checks
SST version metadata without reconstructing a value or resolving its BlobRef.
A lookup returning the value still performs the required reconstruction or
blob read.

### Preparing and reconstructing a row

Preparation reads the row record, checks selected columns at the physical row
number, and locates their values through rank and offsets. It merges both
sources by column ID and computes the RowV2 layout. Encoding then writes the
non-NULL IDs, NULL IDs, offsets, and original cell bytes.

Preparation is needed only for complete bytes. The iterator owns three states
for its current row: unprepared, prepared, and materialized. Encoding reuses the
prepared descriptors; repeated value requests reuse encoded bytes. Metadata
and row-view access do not advance these states. Logical payload length is
separate from valid output length so an unmaterialized row cannot expose an
older row's buffer.

Successful preparation commits forward column cursors once. Reading the exact
next physical row can reuse them; skips, seeks, reverse movement, block changes,
EOF, and errors invalidate reuse at the relevant boundary. Navigation clears
the current row state while retaining reusable allocations. Point gets encode
directly into caller-owned output without an intermediate complete value.

Raw values can borrow block bytes. Tombstones return an empty payload, and
BlobRefs use the existing blob resolution path. Converted rows still require
field traversal and output copying when a full value is requested.

### Coprocessor table scans

TableScan creates one shared, sorted set of distinct requested stored-field IDs
and passes its count `Q` through the scanner. Integer handles and virtual fields
are excluded; common-handle fields count because stored cells take precedence
over key values. `None` retains byte access for ordinary KV scans and IndexScan.
Get, BatchGet, and TableScan point ranges also retain their existing byte interfaces.

For each convertible row, metadata gives its present-field count `P`, including
explicit NULLs and excluding missing fields. When `Q >= P`, Split prepares and
encodes RowV2 through the byte path; otherwise it returns a row view without
preparing the complete row. This is a cost heuristic, not an ID-coverage check:
a sparse row can use bytes even when the requested IDs differ from its present
IDs.

`RowValue` carries either owned bytes or a row reference backed by an immutable
block. The shared `RowBlock` contract exposes encoded field access and complete
row encoding; Split offsets and directory entries remain private to kvengine.
Merge and version filtering retain the existing iterator flow. Only visible
rows reach the storage scanner and then the executor's batch.

Column-only row references retain the cached `SplitColumnsBlockView` and a
physical row number directly. Mixed rows also retain a per-row inline index.
Before decoding a batch, the executor registers the shared requested IDs on its
row views. Registration only records a hint; it does not parse row records or
resolve column-directory entries.

The first inline access validates that row's record and creates one index. With
a hint, the index retains only requested inline cells and the captured set of
covered IDs; without one, it indexes the complete inline record. A covered ID
without an entry is missing. An ID outside the captured set uses a validated
scan of the original record, without creating a second index. Later or concurrent
hints cannot change the existing index's coverage. Selected-column accesses do
not initialize this index, and a selected field's missing state never falls
back to the row area.

Retained references outlive iterator movement, cache eviction, and scanner
destruction. Inline indexes belong to the retained rows. The immutable column
directory is shared with complete-row reads through the block view.

The executor gathers rows in batches bounded by the scan's scheduling cadence.
It groups consecutive views backed by the same block and fills each output
column through `cell` in input order. Rows look up a field in the shared
directory before consulting their own inline index. Variable columns read
adjacent cumulative offsets directly from the block. Unrequested columns
do not prepare value decoders. After each decoded batch, including the final
partial batch, the scanner checks its CPU and wall-time policy.

Column states distinguish missing, NULL, and a stored value; missing inline
fields have no entry. Byte-plane values use reusable cell scratch. SQL defaults,
handles, and virtual columns remain the executor's responsibility. Byte-backed
rows use the existing decoder, so a batch may mix either representation.

Retained row views avoid complete-row preparation, RowV2 encoding, and reparsing
until a caller explicitly requests bytes. Length accounting reads persisted
metadata. Block loading still reads the whole block. A storage or decode error
preserves the complete successful prefix of the output batch.

### Block cache and validation

The cache retains an immutable `Arc<SplitColumnsBlockView>` and its backing
body. Opening the view parses its column directory once and shares it across
point reads and scans. Each decoded entry occupies 16 bytes; a parallel sorted
`u32` ID array supports lookup. Entries hold absolute body
offsets and compact state/value tags. Bitmap and rank extents follow from the
state tag and row count. The decoded entries live only in memory.

Cache accounting includes the body, view, shared allocation overhead, and the
directory arrays. Reads do not change the entry's cache weight. Prepared rows,
forward cursors, and lookup hints remain request-owned.
Metadata-only cache misses also parse the directory, while field payloads remain
undecoded until accessed. Disabling cache insertion can reuse existing hits;
a miss creates a view without inserting it.

Block loading checks the checksum and opens the view by validating its header,
section extents, directory entries, and fixed structural constraints. Field
access validates the row records, states, ordinals, offsets, and dictionary indexes
it uses. Opening a view does not prove every row payload valid. Rank checkpoint
contents also rely on the outer checksum for integrity.

Only `Error::Eof` represents a normal iterator boundary. Decode errors propagate
through fallible interfaces or fail stop where the iterator contract has no
error result; they never become a missing key or an early end of scan. A failed
add or finalization invalidates the builder, which the caller must discard.

Metadata access avoids row reconstruction, but a cache miss still loads,
checks, and decompresses the whole block. The IO unit is unchanged.

Rows carrying a TiDB row-level checksum stay in raw records. RowV2 traversal
checks the trailer layout and excludes it from the cells. Keeping the original
bytes preserves both checksums and the row flags during compaction.

## Configuration and Compatibility

`kvengine.block-format` selects `block` (BlockV1, the default) or
`split-columns-block`. It applies to WRITE_CF flush, ordinary row compaction,
and relevant legacy restore paths. LOCK_CF and EXTRA_CF retain BlockV1.
Bulk load and the cloud worker's `/write_sst` path use the public BlockV1 builder;
later compaction can rewrite those files. Changing the setting affects new
output and does not rewrite existing SSTs.

The SST property `data_block_format = 2` selects SplitColumnsBlock; a missing
property selects BlockV1. Unknown format IDs are errors. The Split body uses
`SPLT` magic and mode values `Raw = 0` and `Hybrid = 4`.

The current Split body replaces earlier layouts while retaining format ID 2
and `SPLT`. Hybrid requires the row-metadata feature flag and rejects blocks
without it; there is no legacy Hybrid reader. Earlier unsupported Split files
must be removed or rewritten by a compatible reader before deploying this
layout. Tags 6 and 7 select cumulative 16-bit and 32-bit column ends. The
reader rejects the previous length/checkpoint tags 2 and 3. Raw retains the
original value bytes and shares the key-suffix encoding with Hybrid. Existing
BlockV1 files remain readable.

All readers must support Split before it is enabled. Remote compaction requires
request protocol 4 to write Split; protocol 3 can only write BlockV1. The block
format can change online, while the compaction request version requires a store
restart. Upgrade readers and workers before enabling the writer policy. Once
Split SSTs exist, disabling new Split output alone does not make older readers
safe to deploy.
