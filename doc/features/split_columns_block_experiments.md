# SplitColumnsBlock: design history and experiments

This notebook preserves the earlier design discussion, byte-level references,
and measurements from successive implementations. Sections labelled current,
implemented, proposed, or next describe the stage at which they were written;
they do not collectively specify today's behavior. Use the
[current design](split_columns_block_design.md) for architecture, field
ownership, and the implemented selection policy. Benchmark settings and
limitations remain attached to their individual results below.

## Original notebook

Status: implementation on `malikhou/split-columns-block-redesign`, using baseline
measurements from `c17c6cb83`. The current Hybrid writer can select an implicit
column directory and inline row records together in one block and one row.
The review below describes the previous SplitColumnsBlock body at that commit;
the replacement and its current selector are specified after it. Previous
SplitColumnsBlock bytes are not a compatibility target.
Use `git show c17c6cb83:<path>` to inspect the exact baseline source;
source links in the review point to the current file locations.

`BlockV1` is the original row-oriented block format (persisted ID 1).
`SplitColumnsBlock` keeps persisted ID 2 and is replaced in place.
`RowV2` names the upstream TiDB row-value encoding, not a block-format version.

## Cloud placement, keyspace, shard, table, and block boundaries

CSE uses keyspaces as tenant key ranges. One keyspace is a contiguous outer
key range that can split into many Regions. Each Region has Raft peers on
stores selected by placement and scheduling; a store holds a local shard for
each peer it hosts. Each Region/shard has an independent logical LSM. A
keyspace can therefore span multiple CSE nodes, while one node can host
shards from multiple keyspaces. The node's `EngineCore` owns many shards and
maintains a `keyspace_id -> shard IDs` map; a single-node integration test
uses keyspaces 42 and 43 at once. The durable SST path uses shared object
storage, while the engine's block/fd caches and background workers are
node-level resources. A keyspace ID separates key ranges and provides a
scope for per-keyspace management. It is a storage identity boundary, not
an automatic dedicated-node, cache, CPU, Raft-log-backup, or access-control
boundary; placement, resource policy, and tenant publication have separate
owners. See the [CSE architecture](../architecture/overview.md),
[multi-tenant storage and backup](rfengine_design.md),
[engine shard map](../../components/kvengine/src/engine.rs), and the
[single-node multi-keyspace test](../../tests/cloud_engine/transaction/pessimistic.rs).
The [keyspace CPU design](keyspace_level_cpu_throttle.md) documents shared
node contention, while [branch publication](online_snapshot_branch.md)
belongs to the deployment control plane.

```text
keyspace K (one outer key range)
  Region R1 -> Raft peers on stores A, B, C -> local shard/LSM on each store
  Region R2 -> Raft peers on stores B, C, D -> local shard/LSM on each store
store B can also host peers for keyspace L
each shard's immutable SST files are stored through the shared DFS
```

A keyspace is a key namespace, not a TiDB table. An API-v2 transactional
outer row key has this shape:

```text
[x][3-byte keyspace ID][t][8-byte encoded table ID][_r][row handle]
     keyspace prefix   |       table record prefix
```

The `_i` separator denotes an index key instead. One keyspace can contain
many table prefixes: `(keyspace 42, table 7)` and `(keyspace 42, table 8)`
share a keyspace but not a table. `(42, 7)` and `(43, 7)` have the same
numeric table ID but different outer key ranges. Inside kvengine,
`InnerKey` strips the transactional keyspace prefix. The previous Split writer
decoded the table ID from that inner key to form contiguous same-table runs;
an invalid table-record key used an `i64::MIN` sentinel, which did not denote
a TiDB table. The replacement writer uses the decoded ID to decide whether
the whole block can be columnized. It does not add a keyspace ID to each block
row or treat one CSE node as one keyspace. See
[API-v2 prefix encoding](../../components/api_version/src/api_v2.rs),
[table key encoding](../../components/tidb_query_datatype/src/codec/table.rs),
[inner-key conversion](../../components/kvengine/src/table/table.rs),
[block writer](../../components/kvengine/src/table/sstable/split_columns_block_builder.rs).

For populated regions, a shard is associated with a keyspace and its SSTs
normally contain inner keys from that keyspace. The shard's logical LSM
includes write, lock, and extra CF state as well as columnar and FTS levels.
Empty bootstrap or transition ranges can cross keyspace boundaries.
Cross-keyspace region merge clears the affected keyspace data because SSTs
may have had the keyspace prefix removed. Native restore can also reuse an
immutable inner-key file under a different keyspace after rewriting range
and schema metadata; the proposed online branch depends on this behavior.
The redesigned body remains independent
of the outer keyspace ID and rely on the established shard/SST context;
matching table IDs from different keyspaces do not identify one table. The
ordinary data path does not imply a block mixes keyspaces. See
[ShardData](../../components/kvengine/src/shard.rs),
[cross-keyspace merge](../../components/kvengine/src/split.rs),
[range eligibility](../../components/rfstore/src/store/peer_fsm.rs), and
[cross-keyspace immutable-file reuse](online_snapshot_branch.md).

## Shared SST envelope and original BlockV1

Both data-block formats live inside the same SST structure:

```text
current-version data blocks | old-version data blocks
current index | old-version index | BinaryFuse8 filter | properties | footer

one stored data block = [4-byte checksum][compressed logical body]
                        optionally encrypted as a whole when written to the SST
```

The data block is the compression and cache unit. A cold point read still
fetches, checks, and decompresses the entire chosen block, regardless of how
its internal rows or columns are indexed. Current and old-version sections
have separate indexes but use the same selected body format within one SST.
The outer [SST writer](../../components/kvengine/src/table/sstable/builder.rs),
[reader](../../components/kvengine/src/table/sstable/sstable.rs), and
[maintainer guide](../../components/kvengine/MAINTAINER_GUIDE.md) describe
that common contract. The replacement below keeps it.

The original `BlockV1` logical body is:

```text
[4-byte format ID = 1][4-byte row count][4-byte start offset per row]
[2-byte common-key-prefix length][common key prefix]
[row 0][row 1]...[row R-1]

row = [2-byte key-suffix length][key suffix][1-byte meta]
      [8-byte version][optional 8-byte first-old-version link]
      [1-byte user-meta length][user meta][original value bytes or BlobRef]
```

The fixed per-row cost, including its entry offset, is 16 bytes before the
key suffix, user metadata, value, and optional old-version link. RowV2 is an
opaque value here: the block does not parse or reshape its columns. The reader
uses the offset array and a binary search of key suffixes, then borrows the
selected value from the decompressed block. The SST point-get API copies the
encoded value into the caller's output buffer before returning it. Old values
reside in the separate old-version section and are reached through the
optional version link. See the [BlockV1 builder](../../components/kvengine/src/table/sstable/blockv1_builder.rs),
[block iterator](../../components/kvengine/src/table/sstable/block_iterator.rs),
and [table iterator](../../components/kvengine/src/table/sstable/table_iterator.rs).

This layout is a good general-purpose baseline: it accepts arbitrary values,
keeps a simple key index, and returns a row without column reconstruction.
Its cost on RowV2 is repeating the RowV2 header, column IDs, and value-end
offsets in every row; dense explicit NULL rows can spend thousands of bytes
per row merely naming NULL columns. Whole-block compression can recover some
repetition but cannot guarantee the same result as physically grouping
columns. It also stores an eight-byte version in every entry, whereas Split
can use one base version and narrow deltas.

`BlockV1` and Split also use different **soft block-rotation rules**.
`BlockV1` checks its historical approximate size before admitting the next
row; the estimate excludes the block header, per-row offsets, and later
old-version links. Split checks the exact prospective uncompressed body,
including the pending row, before admitting it. Therefore a difference in
data-block count reflects both representation and admission policy. Compare
whole SST bytes and read/write work, not block count alone.

## Observed workloads and evidence limits

The measurements in this section were captured before the final two-mode
header consolidation. They establish the effects of the row and column
layouts, but exact compressed bytes may change when a mode tag or packed
parameter changes. Treat them as historical baselines until the same fixture
is rerun on the Raw/Hybrid wire.

A separate post-consolidation check ran the ignored complete-SST benchmark
with 1,024 generated rows, a 64 KiB block target, and Crc32c. The default
Split writer selected column-only Hybrid for fixed columns and row-only Hybrid
for scattered columns. These are whole-SST bytes, including indexes; this
fixture differs from the review comment's body-only method and the 1,200-row
fixture below.

| Shape | Compression | BlockV1 bytes | Raw/Hybrid Split bytes | Split change |
| --- | --- | ---: | ---: | ---: |
| Fixed columns | LZ4 | 97,563 | 86,546 | -11.3% |
| Fixed columns | Zstd3 | 93,382 | 86,160 | -7.7% |
| Scattered columns | LZ4 | 118,403 | 112,539 | -5.0% |
| Scattered columns | Zstd3 | 102,515 | 106,084 | +3.5% |

This confirms the two default Hybrid layouts round-trip through complete
SSTs and retain their expected size behavior in this fixture. It does not
measure a production win for the test-only referenced-value layout or establish
read latency from a release build.

The previous SplitColumnsBlock transposes every eligible RowV2 row in a contiguous
same-table run. Each mixed-state column stores two `ceil(rows / 8)` bitmaps and
one four-byte value-count checkpoint per 64 rows. This is efficient when many
rows share columns. When each row has a few columns drawn from a wide union,
the block pays for mostly empty state. A run with 168 rows and 812 columns
needs 43,848 uncompressed bytes for column state and checkpoints, while its
1,680 eight-byte values occupy 13,440 bytes. These are body components, not
predictions of compressed SST size.

In [zhangjinpeng87's review comment](https://github.com/tidbcloud/cloud-storage-engine/pull/6245#issuecomment-5638586711),
an isolated block-body experiment used 1,000 candidate column IDs and ten
non-NULL values per row. The selected IDs varied between rows, while the other
IDs were absent from each RowV2. With LZ4, the previous Split body used 170.53
bytes per row versus BlockV1's 127.80, an increase of 33.4%. This was not a
complete SST measurement, and the comment treated explicit NULLs as a separate
input shape. Its Zstd3 results show the opposite outcomes directly: with
dispersed IDs and 990 absent columns, BlockV1 used 113.10 versus Split's 129.15
bytes per row; with 990 explicit NULLs, BlockV1 used 306.87 versus Split's
148.05 bytes per row. The original RowV2 rows were 166 and 4,126 bytes,
respectively. Neither the comment nor this fixture models adding 990 columns
to an existing table. The frequency of such dispersed IDs in production is
not established by the experiment.

On the base commit, a local fixture built complete SSTs with 1,200 valid
RowV2 rows, ten distinct pseudorandom eight-byte values per row, a 64 KiB
uncompressed block target, and Crc32. "Fixed" uses the same ten column IDs in
every row; "scattered" selects ten IDs per row from 1,000 candidates. "Omitted"
means an ID is absent from the RowV2; "explicit NULL" means that ID is present
with a NULL marker. The latter shape adds 990 explicit NULL columns per row.
The rows have one table ID, 19-byte keys, and increasing versions. Every
format/compression case round-tripped the original encoded rows byte-for-byte.

| Shape | Compression | BlockV1 B/row | previous SplitColumnsBlock B/row | Split change | Blocks: BlockV1 / Split |
| --- | --- | ---: | ---: | ---: | ---: |
| Fixed, omitted | none | 185.84 | 89.34 | -51.9% | 4 / 2 |
| Fixed, omitted | LZ4 | 97.88 | 84.92 | -13.2% | 4 / 2 |
| Fixed, omitted | Zstd3 | 93.13 | 84.53 | -9.2% | 4 / 2 |
| Scattered, omitted | none | 185.84 | 383.43 | +106.3% | 4 / 8 |
| Scattered, omitted | LZ4 | 129.70 | 172.31 | +32.9% | 4 / 8 |
| Scattered, omitted | Zstd3 | 114.92 | 131.00 | +14.0% | 4 / 8 |
| Fixed, explicit NULL | none | 4148.18 | 94.29 | -97.7% | 75 / 2 |
| Fixed, explicit NULL | LZ4 | 365.96 | 84.95 | -76.8% | 75 / 2 |
| Fixed, explicit NULL | Zstd3 | 231.54 | 84.54 | -63.5% | 75 / 2 |
| Scattered, explicit NULL | none | 4148.18 | 385.26 | -90.7% | 75 / 8 |
| Scattered, explicit NULL | LZ4 | 466.64 | 221.24 | -52.6% | 75 / 8 |
| Scattered, explicit NULL | Zstd3 | 310.44 | 149.82 | -51.7% | 75 / 8 |

These are whole-SST bytes, including indexes and other file overhead. Each
of the 24 cases was built once, so the recorded build times cannot establish
CPU ratios; no point-read latency or peak memory was measured. The difference
in block counts also includes the different rotation rules above. These
results establish a concrete regression for scattered omitted columns and a
benefit for fixed and explicit-NULL columns; they do not establish a universal
compression ratio or a measured improvement for the replacement. The new
layout aims to retain the latter gains while removing the former regression.

The local complete-SST LZ4 **+32.9%** result is for scattered **omitted** IDs:
each row has ten values, while the other candidate IDs are absent and force
mixed column state. It is not the explicit-NULL case. When 990 IDs are
explicitly NULL in every row, the previous Split writer uses `AllNull` for
each such column and stores no per-row state or value bytes for it. BlockV1
retains those 990 IDs in every original RowV2 row, so adding explicit NULLs
grows BlockV1 much more.

### Recheck with the review comment's body-only method

The ignored [reproduction benchmark](../../components/kvengine/src/table/sstable/tests/comment_sparse_benchmark.rs)
uses the review's four input shapes and its measurement boundary. It generates
1,200 rows under one table with 1,000 candidate IDs, ten distinct eight-byte
pseudorandom values per row, 19-byte sequential record keys, versions 1..1200,
and a 64 KiB block target. Fixed rows use IDs `1,101,...,901`; distributed
rows select ten distinct pseudorandom IDs per row. The other IDs are either
omitted or encoded as explicit NULLs. The input RowV2 lengths are exactly 166
and 4,126 bytes. Each builder uses its own block-rotation policy. The test
reads back every full row and verifies its original bytes and version.

Each SST is written without compression so the benchmark can extract its data
block bodies, excluding the four-byte SST checksum word and all SST indexes,
filters, properties, and footer bytes. It compresses **each body separately**
with LZ4 CLI 1.9.4 `-1` and Zstd CLI 1.5.6 `-3`, using named input/output files
and counting the complete compressed frames. The previous Split writer was
tested in a separate worktree at the review's commit
`9e59d8549393ff52f0a61ced7c67791449eb9d3f`; the replacement was tested
on this branch. Both use the same fixture (distributed-ID seed `0x62452026`
and SplitMix64 payloads). The local run compiled Rust tests in debug mode;
no CPU timing is inferred from these size measurements.

| Shape | Codec | BlockV1 B/row | Previous Split B/row | Replacement Split B/row | Blocks: V1 / previous / replacement |
| --- | --- | ---: | ---: | ---: | ---: |
| Fixed, absent | LZ4-1 | 95.94 | 83.14 | 83.09 | 4 / 2 / 2 |
| Fixed, absent | Zstd3 | 91.39 | 82.73 | 82.69 | 4 / 2 / 2 |
| Distributed, absent | LZ4-1 | 127.74 | 170.74 | 110.37 | 4 / 8 / 3 |
| Distributed, absent | Zstd3 | 113.09 | 129.40 | 104.65 | 4 / 8 / 3 |
| Distributed, explicit NULL | LZ4-1 | 464.36 | 219.61 | 219.89 | 75 / 8 / 8 |
| Distributed, explicit NULL | Zstd3 | 307.44 | 147.91 | 147.83 | 75 / 8 / 8 |
| Fixed, explicit NULL | LZ4-1 | 363.58 | 83.18 | 83.12 | 75 / 2 / 2 |
| Fixed, explicit NULL | Zstd3 | 228.38 | 82.75 | 82.70 | 75 / 2 / 2 |

For distributed, absent IDs, the previous Split is 33.7% larger than BlockV1
with LZ4 and 14.4% larger with Zstd3. The replacement is 13.6% smaller than
BlockV1 with LZ4 and 7.5% smaller with Zstd3. Relative to the previous Split,
it reduces the compressed body total by 35.4% and 19.1%, respectively, and
reduces eight blocks to three. Its raw body shrinks from 380.71 to 115.50
bytes per row. The first distributed-absent block holds 365 rows in BlockV1,
168 in the previous Split, and 567 in the replacement. The distributed
explicit-NULL Zstd3 result remains effectively
flat at 147.91 versus 147.83 bytes per row.

The old-writer results closely reproduce the review's reported direction and
sizes, including its eight distributed-absent Split blocks. They are not
byte-identical to the published figures: the original pseudorandom seed,
payload generator, CLI versions, and file-versus-stdin invocation were not
included in the comment. This experiment measures codec body size, not
complete production SST size, build CPU, or selective-column read latency.

### Captured bytes from the distributed-absent blocks

The following are actual **uncompressed data-block bodies** from the same
benchmark, with half-open byte ranges relative to each body. The four-byte SST
checksum before each body is excluded. Both formats start with `SPLT` and a
70-byte header, but their remaining bytes have different layouts.

| Section | Previous Split: 168 rows, 63,838 bytes | Current Split: 567 rows, 65,487 bytes |
| --- | ---: | ---: |
| Header | `[0, 70)` (70 B) | `[0, 70)` (70 B) |
| Common key prefix | `[70, 88)` (18 B) | `[70, 87)` (17 B) |
| Row streams | `[88, 964)` (876 B) | `[87, 3030)` (2,943 B) |
| Table directory | `[964, 1000)` (36 B) | Absent |
| Column directory / sparse row lengths and checkpoints | `[1000, 8798)` (7,798 B) | `[3030, 4164)` (1,134 B) |
| Column area / sparse row records | `[8798, 63670)` (54,872 B) | `[4164, 64353)` (60,189 B) |
| Key suffixes | `[63670, 63838)` (168 B) | `[64353, 65487)` (1,134 B) |

The previous block's 36-byte table entry says table ID 300, first row 0,
168 rows, and 812 columns. Its first column-directory entry is seven bytes,
`01 46 03 08 2a 0c 18`: column-ID delta 1; bitmap state plus fixed-width
values; three values of width eight; 42 bytes of state, 12 bytes of value-rank
checkpoints, and 24 bytes of values. Other mixed-state columns likewise pay
for state across all 168 rows, even when only a few contain that column.

The captured pre-consolidation block has mode `2` (`SparseInline`) and no table or column
directory. Its first row occupies `[4164, 4271)`, 107 bytes. It begins:

~~~text
0a fc 02 08 45 a2 8e 2b 95 fb e6 13 be 02 08 bc 1d bd 40 76 fb 94 db ...
~~

`0a` means ten present cells. `fc 02` is the first cell's encoded ID delta
(`190 << 1`, with a zero NULL bit), `08` is its eight-byte value length, and
`45 a2 8e 2b 95 fb e6 13` is the value for column 190, contiguous in the
row record. The ten IDs in this row are 190, 349, 417, 425, 473, 572, 596,
685, 937, and 998; no bytes name its 990 absent candidate IDs.

The previous format stores the same column-190 value in a **column value
area**, `[19242, 19258)`, shared with its next value in that column:

~~~text
45 fc | a2 63 | 8e 53 | 2b 20 | 95 16 | fb e0 | e6 45 | 13 26
~~

It transposes two eight-byte values into eight two-byte planes. Taking the
first byte of each plane reconstructs the first row's
`45 a2 8e 2b 95 fb e6 13`; the current Split writes those eight bytes together
after the row's ID and length. These **first blocks contain different numbers
of rows** because the writers rotate at different points. Their total byte
lengths cannot be compared as a per-row format result; the 1,200-row totals
above make that comparison.

For fixed-absent IDs, the measured pre-consolidation Split instead selects the
column-only layout (then called Dense): its first
block has 749 rows and 65,464 bytes, a 70-byte column directory
`[3976, 4046)`, and a 59,920-byte value area `[4046, 63966)`. Its first
directory entry, `01 44 ed 05 08 e8 2e`, describes 749 eight-byte values.

### One table with 90 fixed populated columns out of 100

The same [benchmark](../../components/kvengine/src/table/sstable/tests/comment_sparse_benchmark.rs)
also measures a denser, stable column set. Each of 1,200 rows belongs to one
table and has non-NULL eight-byte pseudorandom values in columns 1..90. In one
case columns 91..100 are absent; in the other they are explicitly NULL. Values
are unique across rows and columns, as in the review-style sparse experiment.
The canonical RowV2 inputs are 996 and 1,006 bytes, respectively: column IDs
1..100 use the small RowV2 layout, unlike the 1,000-column experiment. Keys,
versions, target block size, and readback checks are the same as above.

The table below measures **complete SST file bytes** using the production
LZ4 or Zstd3 compressor and Crc32c checksum. The old Split was built at
`9e59d8549393ff52f0a61ced7c67791449eb9d3f`; the replacement was built
on this branch. Every column of results uses exactly the same input rows.

| Other ten columns | Compression | BlockV1 bytes | Previous Split bytes | Replacement Split bytes |
| --- | --- | ---: | ---: | ---: |
| Absent | LZ4 | 893,956 | 874,485 | 874,006 |
| Absent | Zstd3 | 887,672 | 884,231 | 881,423 |
| Explicit NULL | LZ4 | 893,971 | 874,570 | 874,093 |
| Explicit NULL | Zstd3 | 887,909 | 871,120 | 881,817 |

The comment-style **individually compressed block bodies** give the following
bytes per row, excluding all SST framing and metadata:

| Other ten columns | Compression | BlockV1 | Previous Split | Replacement Split |
| --- | --- | ---: | ---: | ---: |
| Absent | LZ4-1 | 743.04 | 726.83 | 726.43 |
| Absent | Zstd3 | 737.62 | 734.83 | 732.49 |
| Explicit NULL | LZ4-1 | 743.05 | 726.90 | 726.51 |
| Explicit NULL | Zstd3 | 737.82 | 723.90 | 732.82 |

BlockV1 makes 19 blocks, with 65 rows in its first block. Both Split writers
make 14 blocks, with 89 rows in their first block. With LZ4, the replacement
SST is about 2.2% smaller than BlockV1 and nearly identical to the previous
Split. With Zstd3, it is about 0.7% smaller than BlockV1 in both cases,
but the explicit-NULL case is **10,697 bytes (1.23%) larger than the previous
Split**. This is a small regression against the previous Split, not a universal
size improvement. The 90 pseudorandom values contribute 720 bytes per row
that these codecs have little opportunity to compress; savings from metadata
are consequently bounded in this particular fixture. These results apply to
fixed populated column IDs and unique eight-byte values; changing the column
set or value distribution may change the comparison.

The two Split writers have identical row boundaries in all 14 blocks and
identical encoded value bytes for the 90 populated columns. The previous wire
format adds a two-byte logical RowV2 length per row and a 36-byte table entry
per block, so the replacement's uncompressed bodies are 2,904 bytes smaller.
With ten explicit NULL columns, the previous format also has 30 more column
directory bytes per full block. Together these bytes make Zstd3 encode all 14
previous-format blocks as compressed blocks; the replacement's first 13 blocks
are stored as raw Zstd blocks. For example, the first explicit-NULL body goes
from 65,421 to 64,397 bytes with Zstd3 in the previous format, while the
replacement's 65,207-byte body becomes 65,221 bytes. With ten absent columns,
both Split writers' first 13 blocks are stored raw. Removing the old length
stream or table entry from an explicit-NULL old-format body changes Zstd's
choice back toward raw blocks. The Zstd3 result therefore comes from its
encoding choice on this high-entropy fixture, not a change to the 90 value
columns. In Zstd 1.5.6, the first old-format NULL block's compressed payload
saves 1,038 bytes, only 14 bytes above the 1,024-byte minimum gain needed to
use a compressed block at this size and compression level.
The replacement's final block has only 43 rows and is still compressed:
its 31,845-byte body becomes 31,153 bytes, with a 706-byte payload gain
against a 499-byte minimum gain.
Changing only the old length-stream value from 996 to 1,006 does not change
Zstd's choice; the extra NULL directory bytes and their shift of the following
data are what tip the previous-format blocks across the threshold. Inserting
only the ten three-byte AllNull descriptors before the previous format's
column area changes its absent-case Zstd3 body total from 881,792 to 868,680
bytes and makes all 14 blocks compressed; appending the same bytes at the end
does not. The same insertion in the replacement format leaves its first 13
blocks raw.

### All-present wide columns against BlockV1

The ignored
[`benchmark_all_present_wide_rows`, `benchmark_all_present_wide_rows_forced_columns`, and `benchmark_all_present_one_byte_forced_columns`](../../components/kvengine/src/table/sstable/tests/comment_sparse_benchmark.rs)
compare complete SST bytes for 64 rows in one table, with 1,017 to 4,096
consecutive columns and a non-NULL value in every cell. They use the same
input rows for BlockV1 and test-forced column-only Split, a 64 KiB block
target, Crc32c, and LZ4 or Zstd level 3 compression. Both fixtures are also
run through the automatic Split selector. Across these tests, all three SST
variants are read back row by row, and every forced Split block is checked
to be column-only. These blocks have no per-column state bitmaps or column
ranks; the column directory and value encoding still cost bytes.
The eight-byte values are deterministic pseudorandom and distinct across
rows and columns. The one-byte values use deterministic pseudorandom bytes.
Both datasets are synthetic.

Each cell below gives `BlockV1 → forced column-only Split` complete SST bytes,
followed by the percent saved against BlockV1:

| Value | Columns | LZ4 bytes | Zstd3 bytes |
| --- | ---: | ---: | ---: |
| 8 B | 1,017 | 629,205 → 527,090 (16.2%) | 603,939 → 522,578 (13.5%) |
| 8 B | 1,500 | 1,034,922 → 773,907 (25.2%) | 963,890 → 770,468 (20.1%) |
| 8 B | 2,048 | 1,571,879 → 1,061,208 (32.5%) | 1,423,020 → 1,051,948 (26.1%) |
| 8 B | 3,072 | 2,365,767 → 1,585,172 (33.0%) | 2,139,616 → 1,577,206 (26.3%) |
| 8 B | 4,096 | 4,183,245 → 2,686,783 (35.8%) | 3,502,000 → 2,127,806 (39.2%) |
| 1 B | 1,017 | 101,694 → 66,228 (34.9%) | 88,657 → 65,926 (25.6%) |
| 1 B | 1,500 | 179,302 → 97,285 (45.7%) | 148,086 → 96,841 (34.6%) |
| 1 B | 2,048 | 268,869 → 132,676 (50.7%) | 216,707 → 132,027 (39.1%) |
| 1 B | 3,072 | 476,216 → 198,699 (58.3%) | 369,605 → 197,684 (46.5%) |
| 1 B | 4,096 | 798,955 → 265,180 (66.8%) | 591,772 → 263,569 (55.5%) |

For the 1,017-column, eight-byte case, the **cell-value payload** is
`64 × 1,017 × 8 = 520,704` bytes. Each input RowV2 record is 16,278 bytes
including its column IDs and offsets; all 64 input keys and wrapped values
total 1,043,648 bytes. The 64 KiB block size is a target based on estimated
uncompressed bytes, not a guarantee about the final compressed block size.

| Codec | BlockV1 complete SST / blocks | Automatic Split complete SST / blocks | Automatic Split layouts |
| --- | ---: | ---: | ---: |
| None | 1,044,010 B / 13 | 570,545 B / 10 | 9 column-only, 1 row-only |
| LZ4 | 629,205 B / 13 | 526,787 B / 10 | 9 column-only, 1 row-only |
| Zstd3 | 603,939 B / 13 | 523,694 B / 10 | 9 column-only, 1 row-only |

The table above this breakdown instead forces all ten Split blocks to be
column-only. For the actual automatic writer, Split saves 102,418 bytes
(16.28%) with LZ4 and 80,245 bytes (13.29%) with Zstd3 against BlockV1.
The builders cut at different estimated sizes, so BlockV1 holds roughly five
of these rows per block while automatic Split holds roughly seven in its
column-only blocks.

With eight-byte values, forced column-only also beats BlockV1 without
compression, but its saving falls from 45.2% at 1,017 columns to 24.9% at
4,096 columns as fewer rows fit in a block and each block repeats the column
directory. Compression changes that relationship, so these uncompressed
percentages are not a selection rule. For 4,096 columns, BlockV1 and forced
Split each make 64 blocks from 64 rows; even with a directory in every Split
block, both compressed Split SSTs remain smaller than BlockV1.

The normal Split writer uses column-only blocks at 1,500 columns for the
eight-byte fixture, but chooses row-only blocks at 3,072 and 4,096 columns
based on its uncompressed-size projection. Forced column-only is smaller
than that row-only choice at 3,072 columns under both codecs (LZ4 by
392,722 bytes; Zstd3 by 230,815 bytes). At 4,096 columns, forced column-only
is 48,124 bytes larger under LZ4 but 284,064 bytes smaller under Zstd3.
All five one-byte fixtures select column-only automatically. The column
choice therefore needs complete compressed-byte and read-cost comparison;
the current uncompressed selector can miss a compressed winner. These results
do not establish a win for other value types, lengths, or block targets.

Run the benchmarks with the persistent Cargo target directory:

~~~sh
CARGO_TARGET_DIR=/root/.cache/cargo-target/cse-split-columns \
  cargo test -p kvengine --lib benchmark_all_present_wide_rows \
  --features testexport -- --ignored --nocapture
CARGO_TARGET_DIR=/root/.cache/cargo-target/cse-split-columns \
  cargo test -p kvengine --lib benchmark_all_present_one_byte_forced_columns \
  --features testexport -- --ignored --nocapture
~~~

### Wide rows with 20-byte values

The ignored
[`benchmark_all_present_wide_twenty_byte_sizes`](../../components/kvengine/src/table/sstable/tests/comment_sparse_benchmark.rs)
extends the all-present fixture to 1,000 and 1,017 columns with 64 rows and
one distinct 20-byte value per cell. The pure cell-value payload is 1,280,000
and 1,301,760 bytes, respectively; the corresponding encoded key and wrapped
RowV2 input totals are 1,794,240 and 1,824,704 bytes. Both writers use a
64 KiB estimated, uncompressed block target. Each SST is read back row by row.

| Columns | Codec | BlockV1 SST / blocks | Automatic Split SST / blocks | Automatic layout | Forced column-only SST / blocks |
| ---: | --- | ---: | ---: | --- | ---: |
| 1,000 | LZ4 | 1,463,937 B / 22 | 1,290,595 B / 22 | 21 column-only, 1 row-only | 1,288,608 B / 22 |
| 1,000 | Zstd3 | 1,426,152 B / 22 | 1,284,685 B / 22 | 21 column-only, 1 row-only | 1,283,243 B / 22 |
| 1,017 | LZ4 | 1,488,723 B / 22 | 1,441,773 B / 32 | 32 row-only | 1,311,764 B / 32 |
| 1,017 | Zstd3 | 1,450,068 B / 22 | 1,400,118 B / 32 | 32 row-only | 1,306,166 B / 32 |

For 1,017 columns, the uncompressed automatic row-only SST is 1,436,980
bytes versus 1,469,268 bytes for forced columns. After compression, forced
columns are instead smaller than automatic Split by 130,009 bytes with LZ4
and 93,952 bytes with Zstd3. This is a measured selector miss for the
synthetic 20-byte values, not a general choice for all wide rows.

### Equal payload, average eight-byte values

The ignored
[`benchmark_equal_payload_wide_length_shapes`](../../components/kvengine/src/table/sstable/tests/comment_sparse_benchmark.rs)
holds the input scale constant at 64 rows, 1,000 columns, and 512,000 bytes
of pure cell values: exactly 8,000 value bytes per row, or eight bytes per
cell **on average**. Every shape has 1,024,384 encoded RowV2 bytes and
1,026,240 encoded key-plus-wrapped-value input bytes. All cells have distinct
pseudorandom values; the same cell's value starts with the same bytes in each
shape. The shapes differ only in value lengths:

- Fixed: every cell is eight bytes, as a control.
- Stable columns: each column has one fixed length from 4, 6, 8, or 14 bytes;
  250 columns use each length, shuffled with a fixed seed.
- Varying rows: each row independently shuffles 250 values of each of those
  lengths, so a column's value length can change from row to row.

The table reports complete SST bytes and data-block counts. The automatic
Split and test-forced column-only Split are both compared against BlockV1;
all three formats pass row-by-row key/value readback.

| Shape | Codec | BlockV1 SST / blocks | Automatic Split SST / blocks | Automatic layout | Forced column-only SST / blocks |
| --- | --- | ---: | ---: | --- | ---: |
| Fixed | None | 1,026,602 B / 13 | 561,042 B / 10 | 9 column-only, 1 row-only | 563,038 B / 10 |
| Fixed | LZ4 | 618,584 B / 13 | 518,013 B / 10 | 9 column-only, 1 row-only | 518,324 B / 10 |
| Fixed | Zstd3 | 594,001 B / 13 | 514,967 B / 10 | 9 column-only, 1 row-only | 513,865 B / 10 |
| Stable columns | None | 1,026,602 B / 13 | 561,042 B / 10 | 9 column-only, 1 row-only | 563,038 B / 10 |
| Stable columns | LZ4 | 619,384 B / 13 | 538,173 B / 10 | 9 column-only, 1 row-only | 539,012 B / 10 |
| Stable columns | Zstd3 | 594,708 B / 13 | 520,685 B / 10 | 9 column-only, 1 row-only | 520,997 B / 10 |
| Varying rows | None | 1,026,602 B / 13 | 642,419 B / 11 | 11 row-only | 685,873 B / 11 |
| Varying rows | LZ4 | 780,876 B / 13 | 644,565 B / 11 | 11 row-only | 622,958 B / 11 |
| Varying rows | Zstd3 | 689,840 B / 13 | 601,995 B / 11 | 11 row-only | 580,707 B / 11 |

The same eight-byte mean and the same total RowV2 input produce different
compressed sizes and even different automatic layouts. For varying rows,
the uncompressed automatic row-only SST beats forced columns by 43,454 bytes,
but forced columns are smaller after LZ4 by 21,607 bytes and after Zstd3 by
21,288 bytes. Automatic Split still beats BlockV1 in every tested shape.
The fixed eight-byte control here uses the same value generator as its two
variable-length peers, which differs from the earlier 1,017-column fixture;
only comparisons within this table hold the value contents constant.

~~~sh
CARGO_TARGET_DIR=/root/.cache/cargo-target/cse-split-columns \
  cargo test -p kvengine --lib benchmark_all_present_wide_twenty_byte_sizes \
  --features testexport -- --ignored --nocapture
CARGO_TARGET_DIR=/root/.cache/cargo-target/cse-split-columns \
  cargo test -p kvengine --lib benchmark_equal_payload_wide_length_shapes \
  --features testexport -- --ignored --nocapture
~~~

### Current 1,000-column storage and read/write costs

The October 26 `benchmark_thousand_column_costs` run reuses the current
TPC-E cost measurement path, with the existing synthetic fixtures below.
It measures the automatic Hybrid selector after the lazy-error reader change,
without forcing a column or row layout. These are low-repetition synthetic
stress cases, not TPC-E tables. All values and input keys are generated before
timing and are identical between Block V1 and Split.

| Case | Rows | Fields returned per row | Cell payload | Encoded keys and values |
| --- | ---: | ---: | ---: | ---: |
| All present, stable column lengths | 64 | 1,000 | 512,000 B | 1,026,240 B |
| All present, lengths shuffled per row | 64 | 1,000 | 512,000 B | 1,026,240 B |
| Random ten values, other IDs absent | 1,200 | 10 | 96,000 B | 234,000 B |
| Random ten values, other IDs explicit NULL | 1,200 | 1,000 | 96,000 B | 4,986,000 B |

The two all-present inputs have 250 values of each length 4, 6, 8, and 14 B
in every row: exactly 8 B on average. Stable columns keep their length across
rows; the second case shuffles lengths again for each row. The sparse inputs
reuse the review-comment fixture's random ID selection and eight-byte values.
An absent field produces no output ID, while an explicit NULL must be present
in the reconstructed RowV2. Thus equal non-NULL payload does not imply equal
input or reconstruction work.

Settings: 64 KiB block target, CRC32C, LZ4 or Zstd level 3, release build,
CPU 127, three rounds with alternating format order. Files are in memory.
`none` disables the block cache and includes block decompression and metadata
loading. `quick-warm` uses a fully warmed 512 MiB Quick cache. Scan samples
for the 64-row cases execute 64 complete traversals within one timer and
normalize to one traversal; the 1,200-row cases execute one traversal.
Each round takes the median of three scan samples after a warmup.

Scan times use thread CPU; point and build times use wall clocks. Scans
obtain every complete RowV2 value and include Split reconstruction, but do
not include downstream field parsing or SQL execution. Full key/value checks
run outside measurement. Point medians use all 64 keys times four for dense
inputs, or 512 deterministic keys times four for sparse inputs, per round.
The logged P99 values are microbenchmark sample statistics.

Complete SST sizes and automatic layouts:

| Case | Codec | Block V1 / Split bytes | Split size change | Block V1 / Split blocks | Split layouts |
| --- | --- | ---: | ---: | ---: | --- |
| Stable lengths | LZ4 | 619,384 / 538,173 | -13.11% | 13 / 10 | 9 column-only, 1 row-only |
| Stable lengths | Zstd-3 | 594,708 / 520,685 | -12.45% | 13 / 10 | 9 column-only, 1 row-only |
| Shuffled lengths | LZ4 | 780,876 / 644,488 | -17.47% | 13 / 11 | 10 row-only, 1 mixed |
| Shuffled lengths | Zstd-3 | 689,840 / 601,995 | -12.73% | 13 / 11 | 11 row-only |
| Random ten, absent | LZ4 | 155,438 / 134,613 | -13.40% | 4 / 3 | 3 row-only |
| Random ten, absent | Zstd-3 | 137,896 / 127,791 | -7.33% | 4 / 3 | 3 row-only |
| Random ten, NULL | LZ4 | 560,162 / 266,088 | -52.50% | 75 / 8 | 8 column-only |
| Random ten, NULL | Zstd-3 | 372,679 / 179,548 | -51.82% | 75 / 8 | 8 column-only |

No block cache: each timing cell is **Block V1 / Split (Split divided by
Block V1)**. Build covers builder creation through SST completion.

| Case | Codec | Build (ms) | Full scan CPU (ms) | Point median (us) |
| --- | --- | ---: | ---: | ---: |
| Stable lengths | LZ4 | 0.464 / 21.869 (47.13x) | 0.130218 / 2.596954 (19.94x) | 11.670 / 84.831 (7.27x) |
| Stable lengths | Zstd-3 | 2.816 / 22.587 (8.02x) | 0.790688 / 2.707303 (3.42x) | 62.840 / 88.221 (1.40x) |
| Shuffled lengths | LZ4 | 0.903 / 21.903 (24.26x) | 0.200490 / 1.555728 (7.76x) | 16.970 / 35.941 (2.12x) |
| Shuffled lengths | Zstd-3 | 3.337 / 23.824 (7.14x) | 1.084052 / 2.201937 (2.03x) | 85.991 / 97.351 (1.13x) |
| Random ten, absent | LZ4 | 0.531 / 6.114 (11.51x) | 0.096300 / 0.483430 (5.02x) | 18.531 / 14.950 (0.81x) |
| Random ten, absent | Zstd-3 | 1.590 / 6.639 (4.18x) | 0.297800 / 0.631260 (2.12x) | 77.711 / 80.431 (1.04x) |
| Random ten, NULL | LZ4 | 2.377 / 130.692 (54.98x) | 0.620300 / 17.752870 (28.62x) | 9.280 / 126.911 (13.68x) |
| Random ten, NULL | Zstd-3 | 5.153 / 133.574 (25.92x) | 1.567960 / 18.024350 (11.50x) | 21.920 / 173.412 (7.91x) |

Warm block cache, using the same convention:

| Case | Codec | Full scan CPU (ms) | Point median (us) |
| --- | --- | ---: | ---: |
| Stable lengths | LZ4 | 0.004761 / 2.462092 (517.14x) | 1.470 / 70.360 (47.86x) |
| Stable lengths | Zstd-3 | 0.005036 / 2.468066 (490.08x) | 1.340 / 70.460 (52.58x) |
| Shuffled lengths | LZ4 | 0.004599 / 1.423212 (309.46x) | 1.460 / 23.970 (16.42x) |
| Shuffled lengths | Zstd-3 | 0.004894 / 1.419520 (290.05x) | 1.380 / 23.910 (17.33x) |
| Random ten, absent | LZ4 | 0.038130 / 0.447320 (11.73x) | 0.620 / 1.020 (1.65x) |
| Random ten, absent | Zstd-3 | 0.038250 / 0.450860 (11.79x) | 0.620 / 1.030 (1.66x) |
| Random ten, NULL | LZ4 | 0.057180 / 17.303510 (302.61x) | 1.020 / 73.591 (72.15x) |
| Random ten, NULL | Zstd-3 | 0.055900 / 17.300190 (309.48x) | 1.020 / 73.591 (72.15x) |

The large warm-scan ratios were checked in a second complete process run.
For example, stable-length Zstd-3 scan CPU changed from 0.005036 / 2.468066 ms
to 0.005061 / 2.511749 ms, and its Split point median stayed near 70.4 us.
The 64-traversal normalization is applied equally to both formats. These
ratios reflect a cheap borrowed-row return in Block V1 versus per-field
reconstruction in Split, not the cost of an entire query. For stable-length
Zstd-3, the first run is about 0.079 us versus 38.564 us per scanned row.
No inference that downstream query work removes this overhead has been tested.

For the Zstd-3 warm-cache run, dividing full-scan thread CPU by row count gives
the following per-row costs. These include iterator navigation and complete
RowV2 materialization; they are not isolated reconstruction-function timings.

| Input and selected layout | Split scan CPU per row | Split point median |
| --- | ---: | ---: |
| All present, stable lengths; 9 column-only blocks and 1 row-only | 38.564 us | 70.460 us |
| All present, shuffled lengths; all row-only | 22.180 us | 23.910 us |
| Random ten values, other IDs absent; all row-only | 0.376 us | 1.030 us |
| Random ten values, other IDs NULL; all column-only | 14.417 us | 73.591 us |

The first two rows use different length distributions, so they are not a
same-input forced-row versus forced-column experiment. Row-only Hybrid still
parses its compact field list and reconstructs RowV2; none of these cases
measures Split Raw returning an untouched original row. The separate
`benchmark_split_hot_block_row_reads` fixture has about 13 fields per row and
cannot supply isolated reconstruction timings for these 1,000-column inputs.

The sparse absent case uses row-only Hybrid and does not probe all 1,000 IDs
to reconstruct ten present fields. Its warm point median is much closer to
Block V1, but still exceeds the approximately 1.3x target. Explicit NULLs
save much more space while requiring all 1,000 output IDs; that case has
substantial scan, point, and writer costs. None of these observations establish
the scan <=2x and hot-point approximately 1.3x targets for 1,000-column inputs.

Evidence under
`/root/.cache/cargo-target/cse-split-columns/bench-baselines/selector/`:
`thousand-none.log`, `thousand-quick-warm.log`,
`thousand-quick-warm-repeat.log`, and `thousand-summary.json`.
The saved executable is `kvengine-thousand-column-costs`; invoke
`benchmark_thousand_column_costs --ignored --nocapture --test-threads=1`
with `CSE_TPCE_BENCH_CACHE=none` or `quick-warm`.
The companion `thousand-tpce-control-{none,quick-warm}.log` reruns preserve
the previous TPC-E input counts, whole-SST bytes, data bytes, and block counts;
their scan CPU times remain close to the previous reader measurements.
All five benchmark invocations pass exact row checks. The only source changes
in this experiment are test-harness reuse and test-only fixture visibility.

### CSE RPC comparison with 1,000-column rows

The ignored
[`benchmark_split_rpc_rowv2_reads`](../../tests/cloud_engine/engine_basic/test_split_rpc_benchmark.rs)
extends measurement to a single-node, single-region CSE integration cluster.
It uses the same generated input for Block V1 and Split, through transaction
writes, a real memtable flush, and a requested major compaction. Both formats
use a 64 KiB data-block target. The default measurement waits for bottom-level
SSTs and verifies their actual block format and Zstd footer codec. Zstd level
is explicitly configured to 3; individual blocks can still be stored without
compression when the codec does not reduce their size. An optional
`CSE_RPC_BENCH_STORAGE=l0` keeps uncompressed L0 files: normal L0 flush does
**not** use LZ4. No production storage or selection code changes for this test.

Measured read paths:

- Point: client routing, KV Get RPC, MVCC/SST lookup, complete RowV2 return,
  and client response receipt. It does not parse SQL fields on the client.
- Scan: paginated Coprocessor RPCs, MVCC/SST iteration, Split reconstruction,
  decoding all 1,000 requested fields, and encoding/receiving the response.
  Each page requests 128 rows. Server CPU is the sum of read-pool
  `poll_cpu_nanos` across pages, excluding gRPC poller and client CPU.
  Unified YATP pools and keyspace fairness are enabled for both formats so
  this request CPU measurement is available.

Both formats disable value caching, Blob separation, columnar reads and
Coprocessor response caching. Assertions require empty memtables, no Blob
files, and the expected format/codec on every measured WRITE_CF SST. A warmup
scan checks every projected field; point reads check exact original RowV2
bytes. Every measured scan checks request errors, SelectResponse errors and
complete output row count after timing. Both formats must produce the same
result hash. Scan correctness maps absent nullable fields to NULL at the
Coprocessor boundary; exact point checks preserve their different stored bytes.

The two all-present fixtures use 1,024 rows, each with 250 fields of each
length 4/6/8/14 bytes: exactly 8,000 bytes of cell payload per row. One keeps
column lengths fixed across rows; the other shuffles lengths per row.
The absent/NULL fixtures use 1,200 rows with ten scattered 8-byte values out
of 1,000 columns. These are synthetic fixtures, not TPC-E records. The dense
row count is larger than the preceding 64-row SST experiment, and transaction
timestamps/user metadata come from real writes, so absolute sizes and times
are separate measurements.

Each format has its own cluster. Three rounds alternate measurement order;
each round measures 256 fixed shuffled point probes and nine full scans.
Reported medians are medians of round medians. Reported P99 values are medians
of round sample P99s; nine scan samples make scan P99 the sample maximum,
not a production tail-latency estimate. Setup wall time includes transactional
loading, flush/compaction and polling and is not isolated writer CPU.
`quick-warm` prewarms a 512 MiB block cache; `none` disables the block cache
but still uses warmed local files/OS caches. This is a CSE KV/Coprocessor RPC
measurement; it does not include TiDB SQL, a remote client, multiple replicas
or object-store reads on the timed path.

#### RPC results (2026-10-26)

Each of the four cases completed in its own process with both cache settings
and three alternating rounds. All four invocations passed. The executable was
built with the repository Release profile and pinned to CPUs 120–127 on this
host. The following values are **Block V1 / Split**, with the Split/V1 ratio
in parentheses. Scan CPU and wall time cover the complete 1,024- or 1,200-row
scan; point times cover one KV Get RPC.

| Input | Block cache | Point P50 (us) | Point sample P99 (us) | Scan server CPU (ms) | Scan wall (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| All present, stable lengths | none | 224.793 / 256.404 (1.14x) | 307.324 / 421.955 | 83.201 / 114.090 (1.37x) | 88.222 / 119.566 (1.36x) |
| All present, stable lengths | quick-warm | 118.231 / 199.323 (1.69x) | 163.252 / 263.474 | 66.267 / 106.884 (1.61x) | 70.965 / 111.745 (1.57x) |
| All present, shuffled lengths | none | 253.814 / 263.514 (1.04x) | 334.405 / 348.125 | 91.588 / 109.104 (1.19x) | 97.115 / 115.133 (1.19x) |
| All present, shuffled lengths | quick-warm | 118.942 / 151.082 (1.27x) | 174.622 / 209.792 | 68.515 / 92.302 (1.35x) | 73.486 / 97.005 (1.32x) |
| Random ten, absent | none | 207.673 / 212.773 (1.02x) | 267.284 / 305.984 | 31.649 / 32.723 (1.03x) | 33.828 / 34.961 (1.03x) |
| Random ten, absent | quick-warm | 111.072 / 108.651 (0.98x) | 165.542 / 156.642 | 31.068 / 31.255 (1.01x) | 33.325 / 33.364 (1.00x) |
| Random ten, NULL | none | 144.422 / 320.224 (2.22x) | 207.243 / 478.917 | 49.533 / 68.726 (1.39x) | 51.939 / 71.085 (1.37x) |
| Random ten, NULL | quick-warm | 114.872 / 208.133 (1.81x) | 157.413 / 274.974 | 48.589 / 67.290 (1.38x) | 50.730 / 69.592 (1.37x) |

Whole WRITE_CF SST sizes below use the warm-cache fixture; each side has one
L3 SST. Application keys/RowV2 values and decoded result hashes are identical
across formats. The independent clusters assign different real transaction
MVCC timestamps; consequently SST bytes can vary slightly between runs/cache
fixtures. These are not byte-identical internal MVCC inputs.

| Input | SST bytes, V1 / Split | Split size change | Data blocks, V1 / Split |
| --- | ---: | ---: | ---: |
| All present, stable lengths | 9,494,971 / 8,324,263 | -12.33% | 205 / 147 |
| All present, shuffled lengths | 11,021,283 / 9,644,514 | -12.49% | 205 / 171 |
| Random ten, absent | 136,365 / 128,781 | -5.56% | 4 / 3 |
| Random ten, NULL | 372,233 / 179,565 | -51.76% | 75 / 8 |

**Within this single-client CSE RPC workload, all scan CPU ratios satisfy
the 2x target (1.01–1.61x), but point latency does not satisfy the approximately
1.3x target across all inputs.** Stable-length all-present warm point reads
are 1.69x; explicit NULL point reads are 1.81x warm and 2.22x without a block
cache. Shuffled-length all-present warm points are 1.27x, and sparse absent
points are close to the baseline. Differences near 1x are not a robust claim
of a performance improvement.

The smaller scan ratios do not reflect a reader optimization in this change.
The baseline now also pays for MVCC, field decoding and result encoding.
For example, stable-length warm scan CPU grows from 66.267 to 106.884 ms:
about 39.7 us of added CPU per row, consistent with the substantial
reconstruction cost diagnosed by the earlier SST experiment. These results
do not establish TiDB SQL latency, production concurrency/QPS, cold object
storage performance, or RPC performance with LZ4.

Evidence is saved under
`/root/.cache/cargo-target/cse-split-columns/bench-baselines/end-to-end/`:
`results.csv`, `summary.json`, and `{stable-4-6-8-14B,row-shuffled-4-6-8-14B,distributed-absent,distributed-null}.log`.
The executable is `cloud-engine-rpc`. Early attempts are retained separately:
the first smoke found an integer/common-handle mismatch in the generated test
request (fixed by clearing common-handle IDs); another smoke and the combined
matrix received SIGKILL. The signal source was not established. Reported
results use only the four independent processes with successful test exits.

Reproduce one case per process after building:

```sh
CARGO_TARGET_DIR=/root/.cache/cargo-target/cse-split-columns \
  cargo test --package tests --test cloud_engine --release --features testexport --no-run
CI=1 LOG_LEVEL=warn LOG_FILE=/root/.cache/cargo-target/cse-split-columns/bench-baselines/end-to-end/reproduce-server.log \
  CSE_RPC_BENCH_CASE=row-shuffled-4-6-8-14B \
  taskset -c 120-127 /root/.cache/cargo-target/cse-split-columns/bench-baselines/end-to-end/cloud-engine-rpc \
  benchmark_split_rpc_rowv2_reads --ignored --nocapture --test-threads=1
```

The saved executable is the measured revision; use the freshly built executable
printed by Cargo when benchmarking later changes. `CSE_RPC_BENCH_CASE` selects
each of the four CSV case names, `CSE_RPC_BENCH_CACHE=none|quick-warm` optionally
restricts caches, and `CSE_RPC_BENCH_ROUNDS` defaults to 3.

### CSE RPC with TPC-E EGen data

The ignored `benchmark_split_rpc_tpce_reads` uses the same transaction loading,
flush/major compaction, block-cache configurations, point probes, scan timing
and correctness checks as the preceding RPC benchmark. The only additions are
private test fixtures and request construction; production storage code is
unchanged. It reads the existing EGen 1.14.0 Customer and Trade flat files whose
provenance and SHA256 hashes are recorded in the TPC-E section below.

- Customer: 1,000 rows, 23 stored fields plus the integer primary key;
  2,522 explicit NULL cells out of 23,000 stored cells.
- Trade: 57,600 rows, 14 stored fields plus the integer primary key; no NULLs
  in this input. The input records are sorted by actual record key before
  loading, keeping each row's expected fields together.

The loader preserves typed integers, decimals, dates, millisecond timestamps,
booleans and strings. The Coprocessor projection includes the primary key and
all stored fields: 24 output columns for Customer and 15 for Trade. A warmup
scan checks every returned field against the parsed source record, and point
probes compare the returned RowV2 bytes exactly. Client field validation is
outside measurement. Every timed scan checks response errors and total row
count. This is a read comparison using TPC-E generated table data, not the
complete TPC-E transaction mix or a TiDB SQL benchmark.

Settings remain a 64 KiB block target, compacted WRITE_CF SSTs configured for
Zstd level 3, three alternating rounds, 256 fixed point probes and nine full
scans per round. The main run requests a 4,096-row paging threshold; a
128-row warm-cache control measures pagination sensitivity. The runner stops
at batch boundaries, so these are thresholds rather than exact page lengths.
CSV output records both `page_rows` and actual warmup `scan_pages`; both
formats must produce the same number of response pages. Each table/cache
configuration runs in a separate process, pinned to CPUs 120–127.

#### TPC-E RPC results (2026-10-27)

All six table/cache/paging configurations completed three alternating rounds
with exact point bytes, every projected field, matching result hashes, and the
expected compacted Zstd-3 SST format. The main 4,096-row paging threshold
produced one response page for Customer and 12 for Trade. Values below are
**Block V1 / Split**, followed by the Split/V1 ratio. Each scan time is for the
whole table; point P99 is the median of three fixed 256-probe sample P99s, not
a production tail-latency estimate.

| Table | Block cache | Point P50 (us) | Point sample P99 (us) | Scan server CPU (ms) | Scan wall (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| Customer | none | 210.405 / 219.695 (1.04x) | 259.866 / 281.347 (1.08x) | 1.610 / 2.593 (1.61x) | 1.824 / 2.830 (1.55x) |
| Customer | quick-warm | 114.253 / 108.103 (0.95x) | 158.564 / 156.064 (0.98x) | 1.309 / 2.278 (1.74x) | 1.526 / 2.517 (1.65x) |
| Trade | none | 250.285 / 245.405 (0.98x) | 376.078 / 301.566 (0.80x) | 66.848 / 102.236 (1.53x) | 70.945 / 106.120 (1.50x) |
| Trade | quick-warm | 117.033 / 118.243 (1.01x) | 162.154 / 173.124 (1.07x) | 59.777 / 97.034 (1.62x) | 64.053 / 101.025 (1.58x) |

The warm-cache fixtures contain one WRITE_CF L3 SST per format. These are
**complete SST file bytes**, including indexes and metadata:

| Table | SST bytes, V1 / Split | Split size change | Data blocks, V1 / Split |
| --- | ---: | ---: | ---: |
| Customer | 80,798 / 63,168 | -21.82% | 4 / 3 |
| Trade | 2,703,257 / 1,918,404 | -29.03% | 126 / 70 |

The application keys and RowV2 values are identical across formats. Separate
transactional loads assign real MVCC timestamps and user metadata, so SST
sizes differ slightly across cache/paging runs even though changing the cache
does not rewrite a file. The table uses the warm 4,096-threshold runs; the
uncached and 128-threshold measurements retain the same block counts.

The warm-cache 128-row threshold checks how extra RPC pages affect the result.
Actual pages are from the validated warmup scan, not `ceil(rows / page_rows)`.
The per-row column is `(Split CPU - V1 CPU) / rows`:

| Table | Actual pages | Point P50, V1 / Split (us) | Scan CPU, V1 / Split (ms) | Scan wall, V1 / Split (ms) | Extra server CPU per row (us) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Customer | 5 | 115.513 / 123.283 (1.07x) | 1.520 / 2.454 (1.61x) | 2.232 / 3.191 (1.43x) | 0.934 |
| Trade | 258 | 118.053 / 108.793 (0.92x) | 68.237 / 106.247 (1.56x) | 103.324 / 139.455 (1.35x) | 0.660 |

Within this single-client local CSE RPC workload, Split scan server CPU is
1.53–1.74x Block V1 at the main paging threshold and 1.56–1.61x in the
128-row control, meeting the 2x scan target. Point P50 is at most 1.07x
Block V1 across these six configurations, within the approximately 1.3x
point-read target. The point results are close to 1x and do not establish a
speedup. The earlier synthetic 1,000-column RPC cases remain separate: some
of their point results exceed that target.

These smaller RPC ratios do not indicate a new Split reader optimization.
The previous warm Zstd-3 SST-only TPC-E scan measured Block V1 / Split CPU at
0.032 / 0.824 ms for Customer and 1.847 / 34.465 ms for Trade. The current
warm 4,096-threshold RPC scans still add 0.969 us and 0.647 us of server CPU
per row, respectively, over Block V1. The RPC baseline also includes MVCC,
field conversion, response encoding and request work; the SST-only and RPC
absolute times are different measurement scopes. Server CPU excludes gRPC
poller and client threads, while scan wall includes paging and network RPC on
this host. Neither path measures TiDB SQL, multi-client QPS, or remote object
storage latency.

Evidence is in
`/root/.cache/cargo-target/cse-split-columns/bench-baselines/end-to-end-tpce-20261027/`:
`results.csv`, `results.json`, `summary.json`, the six per-configuration logs,
and the saved Release executable `cloud-engine-rpc`. The first Trade warm-cache
128-threshold attempt received SIGKILL before producing a result; its cause is
unknown. An independent rerun passed, and only successful exits are in the
result files. The synthetic absent-case regression also passed with the new
harness. `make format` passed. `make clippy RUSTFLAGS='-Cforce-frame-pointers=yes'`
exited successfully without code lint warnings; the flag override avoids the
Makefile's existing unstable ARM feature warning. Cargo still emitted the
existing `nom 2.2.1` future-incompatibility notice.

Reproduce one table/cache/paging configuration per process with the saved
measured executable, for example:

```sh
CI=1 LOG_LEVEL=warn \
LOG_FILE=/root/.cache/cargo-target/cse-split-columns/bench-baselines/end-to-end-tpce-20261027/reproduce-server.log \
TMPDIR=/root/.cache/cse-benchmark-data/split-rpc-tpce \
CSE_TPCE_DATA_DIR=/root/.cache/cse-benchmark-data/tpce-egen-1.14-c1000-w1 \
CSE_TPCE_BENCH_TABLE=customer CSE_RPC_BENCH_CACHE=quick-warm \
CSE_RPC_BENCH_STORAGE=compacted CSE_RPC_BENCH_PAGE_ROWS=4096 CSE_RPC_BENCH_ROUNDS=3 \
  taskset -c 120-127 \
  /root/.cache/cargo-target/cse-split-columns/bench-baselines/end-to-end-tpce-20261027/cloud-engine-rpc \
  benchmark_split_rpc_tpce_reads --ignored --nocapture --test-threads=1
```

Set `CSE_TPCE_BENCH_TABLE=trade`, `CSE_RPC_BENCH_CACHE=none`, or
`CSE_RPC_BENCH_PAGE_ROWS=128` for the other recorded runs. Build a new Release
test executable when measuring a later revision; the saved executable fixes
the code used for these numbers.

#### Fully populated 1,000-column TPC-E-derived fixture

`benchmark_split_rpc_tpce_wide_reads` extends the same RPC harness with 1,024
rows, each containing exactly 1,000 non-NULL stored fields plus an integer
primary key. This is a generated wide-table stress fixture using EGen Trade
values, not a native TPC-E table. Field IDs 2 through 1,001 repeat the 14 Trade
stored-field types in their original order; the source primary key is omitted.
The projection returns all 1,001 columns including the new integer handle.

Source Trade records are sorted by their original handle. Output row `r`,
field group `g` takes its values from source record
`(r + g * 1024) % 57600`. The final group uses only six fields. All 72 groups
within one output row use different source records, and each physical column
uses 1,024 different source records across the output rows. The source Trade
fixture has no NULL stored fields; construction asserts this and the output
field count. The wider fixture reuses some source records across different
output rows, and repeats the source type distribution and low-cardinality
values, so its compression ratio is specific to this construction.

No random strings, padding, or fixed eight-byte cell lengths are introduced.
Encoded cell payload is measured with `RowSlice::values()`, excluding RowV2
column IDs/offsets, record keys and MVCC metadata. All other RPC settings and
correctness checks are reused, with a 128-row paging threshold for wide-row
response size. The source payload and expected fields are prepared before
loading or timing.

#### TPC-E-derived wide RPC results (2026-10-27)

The 1,024 rows contain 1,024,000 non-NULL stored cells. Their encoded cell
payload totals **4,658,093 bytes, averaging 4.549 bytes per cell**. Since
column IDs exceed 255, each RowV2 row has a six-byte header, 1,000 four-byte
column IDs and 1,000 four-byte offsets: **8,006 bytes of RowV2 metadata per
row**. Each API-v2 outer record key is 23 bytes. Thus the input key-plus-RowV2
size is `4,658,093 + 1,024 × (8,006 + 23) = 12,879,789` bytes, before real
transaction MVCC metadata. The source lengths are not forced to eight bytes.

Both cache settings completed three alternating rounds with a 64 KiB block
target, Zstd level 3 after major compaction, 256 fixed point probes and nine
full scans per round. The 128-row paging threshold yielded **five actual
response pages** for both formats. The warmup full-field Coprocessor scan
decoded and checked all 1,001 projected fields per row against the source and
produced the same result hash, `c00f22c6c6a9ed33`, for Block V1 and Split.
Each timed scan checks response errors and `output_counts` after timing; it
does not calculate a hash. Point reads check exact RowV2 bytes after each
timed RPC. The following values are **Block V1 / Split**, with Split/V1 ratios:

| Block cache | Point P50 (us) | Point sample P99 (us) | Scan server CPU (ms) | Scan wall (ms) |
| --- | ---: | ---: | ---: | ---: |
| none | 258.313 / 312.194 (1.21x) | 350.544 / 394.684 (1.13x) | 79.372 / 106.013 (1.34x) | 83.423 / 110.016 (1.32x) |
| quick-warm | 122.751 / 202.862 (1.65x) | 201.392 / 292.703 (1.45x) | 61.695 / 99.820 (1.62x) | 65.423 / 104.133 (1.59x) |

| Block cache | Complete WRITE_CF SST bytes, V1 / Split | Split size change | Data blocks, V1 / Split |
| --- | ---: | ---: | ---: |
| none | 5,019,291 / 2,255,483 | -55.06% | 171 / 79 |
| quick-warm | 5,019,446 / 2,255,475 | -55.07% | 171 / 79 |

Each side has one compacted L3 SST. Separate transactional loads give the
formats and cache runs different MVCC timestamps, explaining small byte
differences between runs; cache selection does not itself rewrite SSTs. Scan
server CPU remains below the 2x Block V1 target in both settings. Warm point
P50 is **1.65x Block V1**, exceeding the approximately 1.3x target; the
no-block-cache point ratio is 1.21x. Disabling the block cache does not make
these cold-disk measurements: local files and OS caches have already been
used. Point P99 is based on fixed samples rather than production traffic.
These results describe a single-client CSE KV/Coprocessor RPC path, not TiDB
SQL or concurrent throughput. The repeated Trade type layout, low-cardinality
values, and reuse of source records across output rows limit how far its
55% storage reduction generalizes to other 1,000-column tables.

The saved Release executable and source logs are under
`/root/.cache/cargo-target/cse-split-columns/bench-baselines/end-to-end-tpce-wide-20261027/`:
`cloud-engine-rpc`, `wide-{none,quick-warm}.log`, `results.csv`, and
`summary.json`. Reproduce one cache setting per process:

```sh
CI=1 LOG_LEVEL=warn \
LOG_FILE=/root/.cache/cargo-target/cse-split-columns/bench-baselines/end-to-end-tpce-wide-20261027/reproduce-server.log \
TMPDIR=/root/.cache/cse-benchmark-data/split-rpc-tpce-wide \
CSE_TPCE_DATA_DIR=/root/.cache/cse-benchmark-data/tpce-egen-1.14-c1000-w1 \
CSE_RPC_BENCH_CACHE=quick-warm CSE_RPC_BENCH_STORAGE=compacted \
CSE_RPC_BENCH_PAGE_ROWS=128 CSE_RPC_BENCH_ROUNDS=3 \
  taskset -c 120-127 \
  /root/.cache/cargo-target/cse-split-columns/bench-baselines/end-to-end-tpce-wide-20261027/cloud-engine-rpc \
  benchmark_split_rpc_tpce_wide_reads --ignored --nocapture --test-threads=1
```

Use `CSE_RPC_BENCH_CACHE=none` for the other recorded result. A new Release
test executable is needed when benchmarking later code; the saved one fixes
the revision measured here.

### All-present 10–100 columns against BlockV1

The ignored
[`benchmark_all_present_small_column_counts` and `benchmark_all_present_twenty_byte_small_column_counts`](../../components/kvengine/src/table/sstable/tests/comment_sparse_benchmark.rs)
use the same one-table, all-non-NULL RowV2 fixture and SST settings as the
wide-column experiment. It tests 10, 20, 50, 90, and 100 consecutive columns,
with either 64 or 1,200 rows and deterministic 1-, 8-, or 20-byte values.
The 8- and 20-byte values are distinct for every row and column; one-byte
values can repeat. Every BlockV1, automatically selected Split, and test-forced
column-only Split SST is read back and its keys and values are checked.

In all 40 one-byte and eight-byte combinations, the automatic Split writer
selected only column-only blocks and produced exactly
the same SST size as test-forced column-only Split. The tables therefore show
`BlockV1 → automatic Split`, with the percent saved against BlockV1. Block
counts are identical for LZ4 and Zstd3 in each row.

For 1,200 rows, eight-byte values fill multiple blocks at every tested width:

| Columns | Value | LZ4 complete SST bytes | Zstd3 complete SST bytes | Blocks, V1 → Split |
| ---: | ---: | ---: | ---: | ---: |
| 10 | 8 B | 116,776 → 101,850 (12.8%) | 111,051 → 101,400 (8.7%) | 3 → 2 |
| 20 | 8 B | 213,530 → 198,746 (6.9%) | 208,551 → 197,941 (5.1%) | 5 → 4 |
| 50 | 8 B | 504,412 → 488,001 (3.3%) | 498,879 → 492,228 (1.3%) | 11 → 8 |
| 90 | 8 B | 893,956 → 874,005 (2.2%) | 887,672 → 881,423 (0.7%) | 19 → 14 |
| 100 | 8 B | 992,825 → 970,698 (2.2%) | 987,457 → 979,667 (0.8%) | 21 → 15 |
| 10 | 1 B | 32,989 → 17,137 (48.1%) | 23,782 → 16,995 (28.5%) | 2 → 1 |
| 20 | 1 B | 45,055 → 29,184 (35.2%) | 36,617 → 28,996 (20.8%) | 2 → 1 |
| 50 | 1 B | 81,256 → 65,450 (19.5%) | 74,913 → 65,120 (13.1%) | 5 → 2 |
| 90 | 1 B | 131,679 → 113,922 (13.5%) | 126,362 → 113,407 (10.3%) | 7 → 2 |
| 100 | 1 B | 144,288 → 125,972 (12.7%) | 138,896 → 125,413 (9.7%) | 8 → 2 |

The 90-column, 1,200-row, eight-byte BlockV1 sizes exactly match the earlier
90-of-100 absent-column fixture: absent columns do not add RowV2 bytes.
At 90–100 columns, Split's saving with distinct eight-byte values narrows to
2.2% with LZ4 and 0.7–0.8% with Zstd3. These are small margins, although the
column directory does not reverse the result in this fixture. With one-byte
values, savings remain at least 12.7% and 9.7%, respectively, at 100 columns.

The 64-row comparison checks small SSTs where fixed framing and partially
filled blocks have more influence:

| Columns | Value | LZ4 complete SST bytes | Zstd3 complete SST bytes | Blocks, V1 → Split |
| ---: | ---: | ---: | ---: | ---: |
| 10 | 8 B | 6,737 → 5,810 (13.8%) | 6,333 → 5,779 (8.7%) | 1 → 1 |
| 20 | 8 B | 11,843 → 10,950 (7.5%) | 11,504 → 10,958 (4.7%) | 1 → 1 |
| 50 | 8 B | 27,218 → 26,373 (3.1%) | 26,984 → 26,321 (2.5%) | 1 → 1 |
| 90 | 8 B | 47,945 → 46,989 (2.0%) | 47,662 → 46,801 (1.8%) | 1 → 1 |
| 100 | 8 B | 53,518 → 52,074 (2.7%) | 53,309 → 52,723 (1.1%) | 2 → 1 |
| 10 | 1 B | 2,255 → 1,313 (41.8%) | 1,673 → 1,298 (22.4%) | 1 → 1 |
| 20 | 1 B | 2,925 → 1,953 (33.2%) | 2,393 → 1,937 (19.1%) | 1 → 1 |
| 50 | 1 B | 4,933 → 3,883 (21.3%) | 4,457 → 3,860 (13.4%) | 1 → 1 |
| 90 | 1 B | 7,678 → 6,454 (15.9%) | 7,265 → 6,421 (11.6%) | 1 → 1 |
| 100 | 1 B | 8,350 → 7,097 (15.0%) | 7,935 → 7,061 (11.0%) | 1 → 1 |

The companion benchmark uses 20-byte distinct values, preserving the first
eight bytes of the eight-byte fixture and adding 12 deterministic bytes. In
all 20 additional combinations, automatic Split again equals test-forced
column-only Split, and every Split block is column-only:

| Rows | Columns | LZ4 complete SST bytes, V1 → Split | Zstd3 complete SST bytes, V1 → Split | Blocks, V1 → Split |
| ---: | ---: | ---: | ---: | ---: |
| 1,200 | 10 | 261,674 → 247,193 | 256,022 → 246,184 | 5 → 4 |
| 1,200 | 20 | 502,274 → 487,990 | 497,237 → 491,135 | 9 → 8 |
| 1,200 | 50 | 1,229,375 → 1,211,992 | 1,224,375 → 1,216,667 | 22 → 19 |
| 1,200 | 90 | 2,203,118 → 2,177,753 | 2,192,780 → 2,191,346 | 38 → 35 |
| 1,200 | 100 | 2,446,700 → 2,419,079 | 2,435,379 → 2,435,564 | 42 → 38 |
| 64 | 10 | 14,432 → 13,520 | 14,024 → 13,516 | 1 → 1 |
| 64 | 20 | 27,172 → 26,370 | 26,872 → 26,643 | 1 → 1 |
| 64 | 50 | 65,952 → 64,979 | 65,803 → 65,223 | 2 → 1 |
| 64 | 90 | 117,985 → 116,509 | 117,263 → 117,338 | 2 → 2 |
| 64 | 100 | 130,928 → 129,360 | 130,486 → 130,258 | 3 → 2 |

Longer distinct values reduce the relative savings in this fixture. With
1,200 rows and 100 columns, Split saves 27,621 bytes under LZ4 but is
185 bytes larger than BlockV1 under Zstd3. With 64 rows and 90 columns, it
is also 75 bytes larger under Zstd3. These tiny reversals are deterministic
for the fixture, not a general threshold at 90 or 100 columns; block
boundaries and compressor decisions can change with the input.

These measurements compare file size, not read latency. The wide-row result
does not predict the narrow-row saving: for example, 100 eight-byte columns
save only 0.8% with Zstd3 at 1,200 rows, while the 4,096-column experiment
above saves 39.2% when all columns are forced out of rows. Neither synthetic
fixture establishes a universal size threshold for choosing column storage.

~~~sh
CARGO_TARGET_DIR=/root/.cache/cargo-target/cse-split-columns \
  cargo test -p kvengine --lib benchmark_all_present_small_column_counts \
  --features testexport -- --ignored --nocapture
CARGO_TARGET_DIR=/root/.cache/cargo-target/cse-split-columns \
  cargo test -p kvengine --lib benchmark_all_present_twenty_byte_small_column_counts \
  --features testexport -- --ignored --nocapture
~~~

### TPC-E EGen data with fixed table schemas

The high-entropy 90-of-100 fixture above is a synthetic stress case. To check
the result against generated business data, the ignored
[TPC-E benchmark](../../components/kvengine/src/table/sstable/tests/tpce_benchmark.rs)
loads `Customer.txt` and `Trade.txt` from EGen 1.14.0 (source commit
`055ce7e76b811ca02204e3dcded85d23da23f415`), generated with 1,000
customers, scale factor 500, and one initial-trade day. The input SHA256 hashes
are `19a93ad81433b5cfc5e3b577ccb2690efd660cb2338cdb1e5f965644510622ee`
for `Customer.txt` and
`9aead393facd0f58a28921fef3bd42a85e41edafd3082e2de26a4475566e735f`
for `Trade.txt`. Each table becomes its own SST.

The benchmark parses fields according to the TPC-E table schema, encodes
integers, decimals, dates, timestamps, booleans, and strings as typed RowV2
values, and puts the primary key in the TiDB record key rather than duplicating
it in the row value. The 1,000 `Customer` rows have 23 stored column IDs each;
20,478 of the 23,000 cells (89.03%) contain values and 2,522 are explicit
NULLs, all in three phone-extension columns. The 57,600 `Trade` rows have 14
stored columns each, all populated in this input. There are no synthetic
100-column rows or random value payloads in this TPC-E comparison.

BlockV1, the previous Split at `9e59d8549393ff52f0a61ced7c67791449eb9d3f`,
and the replacement receive **identical encoded RowV2 key/value bytes**.
Each uses a 64 KiB block target, Crc32c, one current version per key, and the
production SST compressor. Every resulting SST is read back row by row.
The following numbers are **complete SST file bytes**:

| Table | Codec | BlockV1 | Previous Split | Replacement Split | Replacement vs previous |
| --- | --- | ---: | ---: | ---: | ---: |
| Customer | None | 216,123 | 130,554 | 129,511 | -0.80% |
| Customer | LZ4 | 111,615 | 79,521 | 78,497 | -1.29% |
| Customer | Zstd3 | 80,131 | 64,673 | 63,836 | -1.29% |
| Trade | None | 7,551,818 | 3,426,332 | 3,359,080 | -1.96% |
| Trade | LZ4 | 3,454,381 | 2,153,765 | 2,089,074 | -3.00% |
| Trade | Zstd3 | 2,607,129 | 1,856,682 | 1,799,033 | -3.10% |

BlockV1 produces identical bytes at both commits. The replacement makes two
blocks for `Customer`, like the previous Split, and 51 blocks for `Trade` versus
52 previously. Every replacement Split block is column-only under all three
compression settings: two for `Customer` and 51 for `Trade`, with no Raw,
row-only, or mixed blocks. Against BlockV1, the replacement's complete SST is
29.67% smaller for `Customer` with LZ4 and 20.34% smaller with Zstd3; for
`Trade`, it is 39.52% and 31.00% smaller, respectively. With TPC-E generated
values, the replacement is smaller than
the previous Split under all three codecs on both tables. The 90-of-100
Zstd3 regression does not reproduce on these table schemas and values. TPC-E
has no 100-column table in this corpus, so this is a separate workload rather
than a replacement for the synthetic wide-row stress case.

Run the benchmark with `CSE_TPCE_DATA_DIR` pointing to the EGen flat-file
directory:

```bash
CARGO_TARGET_DIR=/root/.cache/cargo-target/cse-split-columns \
CSE_TPCE_DATA_DIR=/path/to/tpce-egen-1.14-c1000-w1 \
  cargo test --package kvengine --lib benchmark_tpce_customer_and_trade \
  --features testexport -- --ignored --nocapture
```

## Review of the previous SplitColumnsBlock format

The decompressed body is not a sequence of column-only records. It retains a
key and row axis, separates values by access pattern, and transposes only
eligible RowV2 values within each contiguous same-table-ID run. An invalid or
non-record key receives the `i64::MIN` sentinel table ID, so that run name
does not imply that every row is a TiDB table record:

```text
[70-byte SPLT header]
[common key prefix]
[row area: key ends | version deltas | row tags | RawValue ends |
           three row-rank counts per 64 rows]
[36-byte table directory entry per contiguous same-table run]
[column directory: ID delta | state/value encoding | counts | lengths]
[column area: per-column state | rank checkpoints | encoded values]
[key suffix bytes]
[old-version links][user metadata][original RawValue bytes][20-byte BlobRefs]
```

The header stores row/run counts, section offsets, the minimum version, and
widths for key ends, version deltas, and RawValue ends. Key ends and RawValue
ends use narrow byte-plane streams with a cumulative checkpoint every 64
positions; lookup scans at most one stride. The row tag distinguishes
RawValue, columnized RowV2, tombstone, and BlobRef, with a separate old-version
bit. One 12-byte row-rank checkpoint every 64 rows contains three four-byte
counts that locate sparse raw values, BlobRefs, and old-version links. A table
directory entry identifies its physical row range and its exact slices of the
global column directory and
column area. See the [codec constants](../../components/kvengine/src/table/sstable/split_columns_block_codec.rs)
and [body writer](../../components/kvengine/src/table/sstable/split_columns_block_builder.rs).

Let `R` be physical rows in the block, `T` contiguous table runs, `Nraw` raw
rows, `Nold` old-version links, `Nblob` BlobRefs, `P` common-prefix bytes,
`S` key-suffix bytes, `U` user-metadata bytes including any offsets, `Q` raw
payload bytes, and `D`/`A` the column directory/area bytes. The exact body
components have this accounting shape (widths depend on their maxima):

```text
70 + P + R*(key_end_width + version_width + 1 tag)
   + Nraw*raw_end_width + 12*ceil(R/64) + 36*T
   + D + A + S + 8*Nold + U + Q + 20*Nblob
```

This is an uncompressed body equation, not an SST size prediction. It makes
two distinctions visible: an all-Raw run still pays the Split header/row/run
streams, and column state is only one part of a columnized run. The whole body
is then compressed once by the common SST writer; sections are not separately
readable from compressed storage.

The previous SplitColumnsBlock has useful special cases. A column with the
same Value or explicit NULL state for every physical row in its run needs no
state bitmap. Column values
can use fixed widths, offsets, a constant, or a dictionary. This explains why
fixed columns and dense explicit NULL rows are strong workloads. A run also
supports RawValue row tags, preserving original RowV2 bytes without changing
the previous SplitColumnsBlock wire. A RawValue, tombstone, or BlobRef row still
counts as a physical row for any columnized run; it can prevent the all-Value or all-NULL state
encoding. See [state encoding](../../components/kvengine/src/table/sstable/split_columns_block_builder.rs)
and [row tags](../../components/kvengine/src/table/sstable/split_columns_block_codec.rs).

| Existing part | Why it is reasonable | Cost or limit |
| --- | --- | --- |
| Common key prefix, narrow row streams, 64-row checkpoints | Save repeated key/version/offset metadata while keeping selected-row access bounded. | Checkpoint lookup scans a stride; the 70-byte header and 36 bytes per run are paid even for Raw runs. |
| Per-table-run columns | Stops rows of unrelated tables from making each other's columns look absent. | Each run has a directory entry; a wide column union within one run remains expensive. |
| `AllValue` / `AllNull` | No state bytes when every physical row has the same presence state. | One RawValue/tombstone/BlobRef row can force mixed-state bitmaps for a column. |
| Two bitmaps and value-rank checkpoints | Distinguish omitted ID, explicit NULL, and Value, with bounded lookup of a value ordinal. | Mixed state pays `2*ceil(Rrun/8)+4*ceil(Rrun/64)` per column, including mostly empty columns. |
| Fixed, offset, constant, dictionary value encodings | Group related values and avoid repeated payloads where possible. | Value encoding choice uses serialized-size/overlap heuristics, not the eventual compressed SST size. |
| Per-row RawValue plus whole-run resource fallback | Preserves unrecognized/invalid RowV2 bytes and bounds state-matrix memory. | The previous writer did not use complete Raw-versus-columnized cost as an economic choice. |

L0 SSTs may overlap one another; L1+ SSTs are non-overlapping **within the
same level**. Adjacent L1+ levels can still have overlapping ranges and are
compacted together. This range invariant says nothing about TiDB table
boundaries. L1+ compaction rotates an output SST at a new user key after its
estimated size exceeds the target, and the SST builder rotates a block by
its block-size admission rule. Neither forces a cut when the table ID
changes. The previous Split writer instead started another table run inside
the same block, and a test constructs one block with table IDs 83 and 84. See the
[level invariant](../../components/kvengine/MAINTAINER_GUIDE.md),
[compaction output](../../components/kvengine/src/compaction.rs),
[block admission](../../components/kvengine/src/table/sstable/builder.rs),
[run creation](../../components/kvengine/src/table/sstable/split_columns_block_builder.rs),
and [two-table block test](../../components/kvengine/src/table/sstable/tests/test_split_columns.rs).

If a shard contains a large contiguous table range, its interior blocks
will normally contain one table; blocks near table boundaries can mix
different tables. If many small tables share a shard, one block may contain
several table runs. A run with the `i64::MIN` sentinel can also represent
non-record keys, so multiple runs do not always mean multiple tables. The
mixed-table fraction is therefore a property of table sizes, key types, and
shard placement, not of the LSM level. The replacement handles mixed blocks
as Raw and can cut a large columnized block at a table boundary. The existing
36-byte run entry costs about 0.055% of a 64 KiB
uncompressed target for a single-run block; forced rotation can create many
underfilled blocks for small tables. For sorted record keys in one SST, each
transition between table IDs can fall inside at most one block, so large
tables with many blocks should have few mixed blocks. That bound says nothing
about the many-small-table case or non-record keys. These are design
tradeoffs, not measured production ratios.

An omitted column ID is not an explicit NULL. Both must survive an exact
RowV2 round trip. A column can use `AllNull` only when **every physical row**
in its run explicitly contains that NULL ID. Existing encoded-value choices
also preserve original scalar bytes; a short constant can live directly in
the directory. These were substantial optimizations in the previous design, and the
replacement keeps them in Dense mode.

For a mixed-state column, previous SplitColumnsBlock stores two `ceil(R / 8)`
bitmaps plus `4 * ceil(R / 64)` bytes of value-rank checkpoints, where `R` includes every
physical row in that run. A scattered run pays this for its `C` distinct
columns even though each row contains only `k` of them. In the first block of
the fixture, `R = 168`, `C = 812`, and `k = 10`: the bitmaps and rank data alone
take 43,848 uncompressed bytes, versus 13,440 bytes of actual values. The
64 KiB admission target is checked against projected uncompressed body size.
The previous SplitColumnsBlock forms eight blocks for this input, while
BlockV1 forms four.
Compression reduces the zero-heavy state, but the complete default-LZ4 SST
is still 32.9% larger than BlockV1 for this input. This is a measured
workload-specific result, not a universal SplitColumnsBlock ratio.

The previous writer changes a whole run to Raw only for resource limits or
when it has no columns. It does not compare the complete Raw and transposed
costs. Its admission projection visits the run's existing column union for
each pending row, and final encoding creates an `R`-entry state array for
each column before rereading the stored RowV2 rows. Both paths can do work
proportional to `R * C`; the exact build-CPU impact still needs a repeated
benchmark. The previous resource fallback was permanent for that run, so an
economic Raw choice must avoid committing too early and losing later
fixed-column gains. See [run projection](../../components/kvengine/src/table/sstable/split_columns_block_builder.rs)
and [encoding](../../components/kvengine/src/table/sstable/split_columns_block_builder.rs).

The previous read path had a different cost. An independent point get creates
a new table iterator; even with a cached decompressed block view, materializing a
columnized RowV2 parses that run's column directory and checks every one of
its `C` columns. It checks state and rank even for a column missing from the
selected row. A forward iterator can reuse column descriptors and cursors
for adjacent rows but still visits all `C` columns per row; seek and reverse
movement clear that reuse. For dense explicit NULL rows, the returned RowV2
itself contains about `C` column IDs, so this work is largely unavoidable.
For scattered missing-column rows, `k` can be far smaller than `C`. Cold
point reads additionally read and decompress the entire block; a row index
cannot remove that outer-block cost. See [point get](../../components/kvengine/src/table/sstable/sstable.rs),
[materialization](../../components/kvengine/src/table/sstable/split_columns_block_codec.rs),
and [iterator cache](../../components/kvengine/src/table/sstable/block_iterator.rs).

The Raw fallback was a serious baseline for the redesign. In those first 168
scattered rows, the original RowV2 payload and two-byte raw ends take
`168 * 166 + 168 * 2 = 28,224` bytes. A previously considered
column-grouped sparse sketch has 320 columns that appear once. With two-byte IDs and offsets, its estimated parts are a 4,882-byte
column index, 336-byte row ends, 2,547-byte posting IDs, 1,680-byte value
ordinals, 5,492-byte descriptors (320 inline single-value constants and 493
fixed-width columns), and 13,440 value bytes: 28,377 bytes total. That sketch also
needs 30 more header/run bytes for one run. These are comparable body parts
before compression, not measured redesigned SST sizes. Removing 43.9 KiB of
previous column state therefore does **not** prove that sketch beats Raw. It
may win when sparse values repeat within columns, but that needs a complete compressed-SST measurement.

The previous SplitColumnsBlock opens a block by validating its header, sections,
table-run extents, and first row-rank checkpoint. It counts RawValue tags at
open, but validates an
individual row tag and its column data only when that row is accessed. The
outer checksum catches corrupted stored blocks when enabled. With no
checksum, unvisited payloads are not fully validated; a late
row-materialization error causes the iterator's `value()` method to panic.
The redesigned reader preserves fail-stop behavior within the existing
`value()` API, whose return type has no error channel. See [view open](../../components/kvengine/src/table/sstable/split_columns_block_codec.rs)
and [value()](../../components/kvengine/src/table/sstable/block_iterator.rs).

## Chosen SplitColumnsBlock body

The SplitColumnsBlock body is replaced in place. Its SST property remains
`data_block_format = 2` and its body magic remains `SPLT`. Readers of this
body accept the layout below; bytes written by the previous implementation
are outside this change's compatibility scope. `BlockV1` remains a separate
format with its own persisted ID.

One block has **one of two persisted modes**. The writer checks table-record
prefixes while it builds the block; no table ID, table count, or table-run
directory is stored. The reader selects a mode once and uses whole-block row
ordinals. It still needs the key/row index to find a row, but does not
navigate from a row to a table run before reading its value.

| Mode | Header value | Eligible block | Value representation |
| --- | ---: | --- | --- |
| Raw | 0 | Any keys, including multiple tables and non-record keys | Original value bytes; tombstones and BlobRefs retain their own row kinds. |
| Hybrid | 4 | One recognized table-record prefix | Optional column directory/area and optional row-end/record area. Pure column, pure row, and implicit mixed layouts share this mode; the test-only referenced layout has an extra wire flag. |

The previous Split header stored a table-run count at the offset now used for
the block mode. It had no mode tags. This reader accepts only mode `0` or `4`
and provides no compatibility path for previous Split bodies.

The two-mode change stays within the private Split builder and view. The
public SST builder and iterator contracts, compression, checksum, cache, and
block addressing remain shared with BlockV1. Reusing the persisted format ID
for the incompatible body is an intentional breaking wire change; the
referenced-value layout remains an experimental writer choice.

| Design principle | Status | Evidence and remaining check |
| --- | --- | --- |
| Open/Closed | Pass | A private mode tag `4` carries the new Hybrid contract; the reader rejects incompatible old tags. |
| Substitution | Conditional | Raw and all Hybrid layouts share `value()` and iterator round-trip tests; release read-speed measurements remain open. |
| Dependency inversion | Pass | The SST writer delegates body selection to the private builder; the view reads validated bytes without configuration access. |
| Single responsibility | Pass | The builder selects and encodes; the view validates and materializes; SST framing stays in the existing outer writer. |
| Interface segregation | Pass | No public iterator or builder method was added for a physical layout. |
| Law of Demeter | Pass | Header tags and section offsets remain inside the private Split codec. |
| Composition over inheritance | Pass | All layouts reuse the existing SST compression, checksum, cache, and navigation path. |

For example, take three rows with `A=10, B=NULL`; `A=20, C=30`; and `A=30`.
The column-only Hybrid layout groups `A`'s three values together and records
that `B` and `C` occur only in selected rows. The row-only layout stores each
row's actual cells: `(A=10, B=NULL)`, `(A=20, C=30)`, and `(A=30)`. Column-only
favors repeated column sets; row-only avoids per-column state for IDs that
are absent from most rows.
Both distinguish an omitted ID from an explicit NULL.

The one-table rule is a **writer choice**, not a reader invariant that
requires scanning all keys at open. The column representation is
schema-blind, so decoding does not need a stored table ID. The writer uses
`Option<i64>` from `check_record_key` and `decode_table_id`; a missing or
different table ID makes the whole candidate Raw. This avoids treating the
previous `i64::MIN` sentinel as a real table identity.

### Exact body sections

The outer SST writer still owns LZ4/Zstd compression, checksum, encryption,
block addressing, cache admission, indexes, and current/old-version
sections. Raw skips row-to-column transposition only; it does not disable
outer compression. A decompressed SplitColumnsBlock body has this layout:

~~~text
[70-byte SPLT header][common key prefix][row area]
[mode section 1][mode section 2]
[key suffixes][old-version links][user metadata][raw values][BlobRefs]
~~~

The row area is common to all modes:

~~~text
[key ends][version deltas][row tags][RawValue ends]
[one 12-byte rank checkpoint per 64 rows]
~~~

Key ends and RawValue ends use byte-plane fields that store lengths and a
cumulative checkpoint every 64 entries. The three rank counts locate
RawValue rows, BlobRefs, and old-version links. Row tags distinguish
RawValue, columnized row, tombstone, and BlobRef. All rows retain the same
key/version/user-metadata navigation regardless of mode.

| Header byte offset | Field |
| ---: | --- |
| 0 | `SPLT` magic, four bytes |
| 4 | flags, `u16` |
| 6 | physical row count, `u32` |
| 10 | block mode, `u8`; bytes 11–13 reserved and zero |
| 14 | common key prefix length, `u32` |
| 18–21 | key-end width, version-delta width, RawValue-end width, user-metadata mode |
| 22 | minimum version, `u64` |
| 30 | row-area start, `u32` |
| 34 | mode parameter, `u32` |
| 38 | mode section 1 start; also row-area end, `u32` |
| 42 | mode section 2 start; also section 1 end, `u32` |
| 46 | key-suffix start; also section 2 end, `u32` |
| 50, 54, 58, 62, 66 | old-version, user-metadata, raw-value, BlobRef, and body-end offsets, `u32` each |

Raw requires parameter zero and two empty mode sections. Every ordinary
value, including a recognizable row, is a RawValue whose original bytes live
in the raw arena. A mixed-table block therefore contains **no table
navigation metadata and no column area**.

Hybrid packs `(column_count << 8) | row_end_width` in the mode parameter.
`row_end_width` is zero, two, or four. A positive column count with zero row
end width is the **column-only layout**: section 1 is the column directory,
and section 2 is the column state and encoded-value area.
Every physical row participates in column state: a RawValue, tombstone, or
BlobRef row is absent from every column. A single such row can change an
AllValue column to a bitmap state. This layout retains the previous per-column
value encodings, but no table entry surrounds its directory.

The column directory is ordered by **column ID**. Within each column, the
writer encounters rows in block order and appends non-NULL values in that
same order; it does not sort the rows by value. For an `AllValue` column, the
physical row number is its value ordinal. For a mixed-state column, the
state bit for that row says Value, NULL, or Absent, and the number of earlier
Value bits is its value ordinal; rank checkpoints bound this count. For
example, states `[Value, Absent, NULL, Value]` with stored values `[x, y]`
map rows zero and three to `x` and `y`. A dictionary encoding may sort its
*distinct dictionary entries*, but its value-index stream remains in row
order. Grouping bytes from the same column, plus Constant, Dictionary,
fixed-width byte planes, and outer compression, provides compression
without sorting full values and losing row lookup.

The previous Split writer used the same row-ordered column values and the
same inner encodings. The implicit mixed layout changes the presence and
navigation bytes around those values, not the order of the values.
Those extra row ends, IDs, and references can still change the final LZ4 or
Zstd result, so the column-only case must avoid their cost and a mixed choice
must pass complete compressed-SST and read-speed measurements.

A zero column count and positive row end width is the **row-only layout**.
Section 1 contains one byte-plane bounded end per physical row. Section 2
contains concatenated row records. A columnized row record is:

~~~text
[canonical ULEB32 present-cell count]
for each present cell, in ascending column-ID order:
    [canonical ULEB64((ID delta << 1) | is_null)]
    if not NULL: [canonical ULEB32 value length][original value bytes]
~~~

The previous ID starts at zero for each row. An omitted ID has no entry;
`is_null = 1` means an explicit NULL. Non-columnized rows own empty slices.
A valid empty row has a one-byte zero-count record. The bounded-end stream
locates one row by reading at most one prior checkpoint and one 64-row
stride. Within the row there is no per-column index: the current point-get
reader parses every present cell and reconstructs the whole original row.
Reconstruction writes the canonical TiDB row encoding and preserves the
original bytes for eligible input. Unsupported or noncanonical input remains
RawValue.

### Implicit row-and-column layout within Hybrid

The implemented mixed layout uses a column directory and row records in the
same block. The writer chooses column IDs for the directory; **every selected
ID is omitted from each row record**, even on rows where that field has a
value or an explicit NULL. The directory's state for the physical row number
says Absent, NULL, or Value. Value states locate the next value in that
column's row-ordered value stream. Other present IDs, including their explicit
NULL markers or inline value bytes, remain in that row's sorted record. A
missing row-record ID outside the directory is Absent.

For a selected row, the reader parses its row record and merges those sorted
IDs with the directory's sorted IDs. It emits a directory ID only when that
row's state is NULL or Value. It rejects a row record that duplicates a
directory ID. This allows one RowV2 to contain values from both sections while
preserving the difference between an omitted field and explicit NULL. The
column state is indexed by physical row number, so RawValue, tombstone, and
BlobRef rows appear Absent in every selected column.

The ordinary mixed layout uses the same Hybrid mode parameter as pure column
and pure row layouts: the upper bits hold column count and the low byte holds
row-end width. Both are nonzero in a mixed block. The high mode-parameter bit
is reserved for the separate test-only referenced layout described next.

### Referenced-value layout within Hybrid

The referenced-value layout is a private Hybrid candidate for measuring
selective transposition. The reader accepts it, while normal SST writing does
not select it. Tests opt in to this candidate; row-only Hybrid remains the
normal sparse-row choice. This layout keeps each row's present IDs and
explicit NULL markers in a row record;
only values from selected columns move to a column area. The row's block
position is implicit. A missing ID has no entry and remains missing when
RowV2 is reconstructed; it never becomes NULL or a schema default.

~~~text
header mode = Hybrid (4)
mode parameter = (external column count << 8) | row-end width (2 or 4)
section 1 = byte-plane cumulative row ends | external column directory
section 2 = row-record arena | external column-value area

each columnized row record:
    canonical ULEB32 present-cell count
    for each present cell in increasing column-ID order:
        canonical ULEB64((ID delta << 1) | is_null)
        if non-NULL: one value token, followed by its payload if required

value token 0..7   = inline length; original value bytes follow
value token 8      = canonical ULEB32 inline length; bytes follow
value token 9..254 = external column-local ordinal 0..245
value token 255    = canonical ULEB32 external ordinal follows
~~~

The directory uses the Dense column descriptor and value encodings, but each
external column has only values: row records already describe presence and
NULL, so there are no per-column state bitmaps or ranks. A Constant column
uses ordinal zero in each of its row entries. Other external columns use the
ordinal of that value within its own column array. For example, if a column
appears in rows 0 and 32, row 32 points to ordinal one; reading it needs no
scan of rows 1..31. The reader finds a selected row through the row-end
stream, parses its present cells, and binary-searches the decoded directory
for an external ID. An iterator caches that directory for subsequent rows;
each `SsTable::get` currently creates a fresh iterator. All original value
bytes and the shared key, metadata, RawValue, BlobRef, and old-version streams
keep their existing meaning.

The builder collects value count, distinct count, width, and byte-size
statistics while parsing the incoming RowV2. For each prospective row it
updates Hybrid choices only for that row's touched columns. A column can move
out only after observing a repeated value and only when its encoded column
payload, directory, and row locator cost beat its inline value cost. The
complete Hybrid body size is maintained incrementally, including changes in
neighboring directory ID-delta widths. It participates in the exact
`uncompressed_size` calculation and hard block-size check when the test
candidate is enabled. At block close, the chosen body is encoded once and
the common SST writer compresses it once. This selection uses uncompressed
bytes; it does not know whether LZ4 or Zstd can already compress the repeated
row values. As a result, an uncompressed win cannot guarantee a smaller
compressed SST or faster point reads.

The distributed-absent fixture explains why transposing every value is not a
safe default. Its first SparseInline block has 567 rows, 997 distinct
columns, and 5,670 eight-byte values. Its 60,189-byte row-record area has
567 bytes of cell counts, 8,592 bytes of ID tags, 5,670 length bytes, and
45,360 value bytes. Even a minimal two-byte-per-column directory would add
1,994 bytes if each length byte were replaced by a one-byte ordinal. The
actual candidate requires more directory fields. A column with no repeated
value therefore stays inline, preserving the sparse case's row storage.

### Fully present columns and the transposition decision

There are two different meanings of "transpose every present column." If a
column has a value in every physical row, Dense already stores it once in the
block directory and places its values in a column array. Its `AllValue` state
needs no presence bitmap, and the row number is the value ordinal. A column
that is explicitly NULL in every physical row uses `AllNull` and stores no
values. A column present in every RowV2 row may still need a state bitmap when
the block also has tombstones, BlobRefs, or RawValue rows; a mix of values and
explicit NULLs also uses the current two-bitmap state and rank stream. Thus
"not absent" and "has a value" must be counted separately.

Forcing all such columns through Hybrid would retain a count, ID tag, and
external ordinal in every row record, plus row ends, even though Dense can
locate an all-value column directly from the row number. With 1,024 rows of one
identical eight-byte value, a Dense constant column needs only its small
directory entry, while a Hybrid record pays roughly five navigation bytes per
row before the shared value. Hybrid's present-cell record is useful when other
columns are sparse; it is not the right representation for an entirely regular
block.

The target is one **Hybrid block mode** with two optional physical parts:
a block-level column directory and value area, and a row-end stream with row
records. Cells have three possible roles within those parts:

- An **implicit column** has its ID only in the directory. Its Dense-style
  state maps the eligible RowV2 ordinal to Absent, NULL, or a value ordinal.
  One shared rank maps physical rows to eligible ordinals. This suits
  columns present in most rows when their state and read costs are justified.
- A **row-inline cell** keeps its ID, NULL marker, and any value in that row's
  record. Missing IDs have no entry. This suits scattered or short values.
- A **row-referenced cell** keeps its ID and value ordinal in that row's
  record, while the value lives in a column array. This can share repeated
  scattered values without making the reader scan every scattered column.
  The current opt-in Hybrid tests this role; it needs a measured compressed
  size and read win before becoming a normal writer choice.

The row-record cell count includes both inline and referenced cells; it
excludes implicit columns. Moving a scattered value to a column array never
removes that cell's ID from the row record. Otherwise the reader could only
discover its presence by checking every scattered column's state.

For a columnized row, the block has one authoritative place to decide each
column's presence:

~~~text
if ID is an implicit column in the block directory:
    map this physical row to its eligible RowV2 ordinal
    inspect that column's state for this eligible ordinal
    Absent -> omit ID; Null -> emit explicit NULL; Value -> read column value
otherwise:
    inspect this row's listed cells
    no ID -> omit ID; ID with NULL/inline/reference -> emit that cell
~~~

A referenced column's directory entry describes where its values live; it
does not establish presence in a row. Only that row's ID entry does. An
implicit ID must not also occur in any row record. Without an `AllValue` or
`AllNull` guarantee, an implicit column therefore needs an explicit per-row
presence state; the table ID, block column directory, or a value offset alone
cannot distinguish missing from columnized. A future shared row-shape entry
could replace that state only if it explicitly identifies the IDs present in
the row. Missing IDs stay missing in the reconstructed RowV2; applying a SQL
default belongs above the block reader.

The initial merged layout needs only implicit columns and row-inline cells;
the referenced role is an optional extension behind the same private block
view. RawValue, tombstone, and BlobRef rows are Absent in every implicit
column and own no row record. One shared row-rank mapping excludes those rows
from implicit-column state while preserving their existing read path.

The two parts must be independently optional, with no empty-part tax:

~~~text
only implicit directory + column area     = column-only Hybrid
only row ends + row-record area            = row-only Hybrid
both parts                                = proposed implicit/row mixed Hybrid
~~~

For the initial two-role layout, the header can store
`(implicit_column_count << 8) | row_end_width`, with
`row_end_width` equal to zero, two, or four. Section 1 is the optional row-end
stream followed by the optional column directory; section 2 is the optional
row-record area followed by the optional column-value area. The final row end
locates the column-value area. A constant stored inline in the directory can
leave the column-value area empty even when a column is selected. If the
referenced role is enabled, directory entries must identify their role and
row records must distinguish inline values from ordinals. The mixed layout
also needs an explicit header sublayout marker and shared RowV2 rank: the
current both-parts encoding already means referenced values and must not be
silently reinterpreted.
If both implicit-column count and row-end width are zero, the writer uses Raw
instead of an empty Hybrid body.

The pure column case writes no row ends or per-row column IDs; the pure row
case writes no column directory. The row records keep SparseInline's existing
length encoding when there are no referenced cells. A reference-enabled row
record needs a value token for its external ordinal. For a mixed row the
reader walks the implicit column states and its row record in increasing ID
order, merging them into the original RowV2. It resolves a referenced value
only after encountering that ID in the row record. If a row has no remaining
cells while other rows use row records, it has a zero-count record. An
implicit ID cannot also appear in a row record. The currently implemented
referenced layout is not this merged implicit-column/row-inline format: it
requires both parts and repeats each external ID and ordinal in each
applicable row, including fully present columns. Simply
selecting all columns or renaming modes would retain that cost. A value/NULL
column present in every row may eventually benefit from a single NULL
bitmap, but that requires a separate wire state and reader validation.

For example, rows `{A=11, B=x}`, `{A=12}`, and `{A=13, B=NULL}` can store
column `A` as `[11, 12, 13]`, while their row records hold `{B=x}`, `{}`, and
`{B=NULL}`. The middle row omits `B` entirely; the last retains an explicit
NULL. The implicit column's ID appears once in the block directory, not in
each row record.

For a referenced sparse column, suppose rows are `{F=7, A=long, B=x}`,
`{F=8, B=y}`, and `{F=9, A=long}`. Column `F` is implicit and has values
`[7, 8, 9]`; the column area can hold the repeated `A` value once. The row
records still say `{A:ref(0), B:x}`, `{B:y}`, and `{A:ref(0)}`. Their cell
counts are two, one, and one. The middle row has no `A` entry, so `A` is
missing there. It cannot be inferred from `ref(0)` in another row. Even if
all ten present cells in a 1,000-column sparse row use column references,
that row still carries their ten IDs and ten references.

Column count alone cannot decide the layout. If a block has 1,000 candidate
columns but only ten scattered cells per row, placing all 1,000 in the
implicit directory makes a point read inspect 1,000 states. With 1,000
physical rows, each mixed-state implicit column also costs
`2*ceil(1000/8) + 4*ceil(1000/64) = 314` state/rank bytes before its
directory or values: 100 such columns cost 31,400 bytes, and 1,000 cost
314,000 bytes. Those scattered cells must remain row-listed, inline or by
reference, so a read visits approximately `implicit columns + present
row-listed cells`; the current Dense reader does traverse every directory
column. If all 1,000 columns are present in every RowV2 row,
reconstructing the row necessarily emits 1,000 cells, while `AllValue` and
`AllNull` columns need no per-row state bitmap in the proposed layout. Mixed
physical record kinds can still force the current column-only layout's
two-bitmap state even for otherwise regular columns; the proposed shared
RowV2 rank avoids that cost for its mixed layout and pays one shared index.

#### Reusing the single-table column set

Single-table eligibility lets the block share one dictionary of column IDs
observed in its input rows. The writer currently knows the table ID from each
record key, but neither the builder nor the block reader has a table schema
that determines the exact IDs stored in a row. Rows of the same table can
contain different encoded column sets; an omitted ID must remain omitted
rather than be reconstructed from the current schema. The dictionary must
therefore be derived from the block's actual rows and stored with the block.

An optional row-shape dictionary could store a frequently repeated ordered
set of present column ordinals once. Each applicable row would identify that
shape instead of repeating its IDs, and the reader would enumerate only the
shape's members. A row with an uncommon set would keep a short ordered list
of block-local ordinals. The shape describes *presence*, including explicit
NULL cells; NULL versus value still needs its own state. When every row has
the same shape, a per-row shape ID is unnecessary.

This helps only when field sets repeat. If a table declares 1,000 columns but
the block's rows all contain the same ten, the observed block dictionary has
only ten IDs. If 1,000 different IDs occur across the block and each row has
ten scattered ones, a 1,000-bit row-membership bitmap costs 125 bytes per
row, whereas ten one- or two-byte local ordinals cost roughly 10–20 bytes
before list framing. A shape dictionary with mostly unique shapes would add
bytes and lookup work. The writer must compare full encoded and compressed
costs and read work before enabling it. A shape ID also does not locate a
sparse column's value in its array: that still requires a per-row ordinal or
per-column rank information. Mixed physical row kinds likewise require a
mapping before an all-present RowV2 column can use a compact RowV2-only row
ordinal.

Today the builder compares the **complete uncompressed body size** of Raw,
column-only Hybrid, and row-only Hybrid after each prospective row. The
column-only layout pays one directory
entry per column, its encoded values, and, for columns with mixed
absent/NULL/value states, `2 * ceil(rows / 8) + 4 * ceil(rows / 64)` bytes of
state and rank data before directory lengths. The row-only layout pays a two- or
four-byte row end per physical row and, for every present cell, an ID-delta
tag plus its inline length and value bytes; absent cells cost zero. The
smaller Hybrid layout wins only if it saves at least 32 bytes
against Raw. This is a whole-block byte comparison, not a fixed presence or
distinct-count threshold, and it does not include the SST compressor or read
cost. In the merged design, per-column statistics can nominate block-level
columns, but the final comparison must price the whole block because removing
an ID changes neighboring row-ID deltas and row-record lengths.

Presence or distinct-value ratio alone is not a selection threshold. The
builder already tracks each column's value count, NULL count, total and
distinct value bytes, distinct count, width, and bounded byte overlap.
The current projection derives Absent from physical row count; the proposed
implicit-column selector uses eligible RowV2 row count and one shared row-rank
mapping.
The following **uncompressed** marginal cost is a cheap nomination signal,
not the final rule for a compressed block:

~~~text
row_cost(column) = its marginal row-record bytes, including ID deltas,
                   lengths, inline values, and any external locators
column_cost(column) = directory + state/rank + encoded column values
gain(column) = row_cost(column) - column_cost(column)
~~~

The `column_cost` includes the result of Dense's **inner value encoding**,
not the raw sum of values. The current statistics calculate its byte length
exactly without writing the column: NoValues has no value bytes; Constant
stores one value; FixedWidth stores `value_count * width` bytes; Offset16/32
stores all value bytes plus two or four bytes per value; Dictionary stores a
four-byte header, distinct values and their two- or four-byte ends, and one-
or two-byte indexes per value. For 1,000 eight-byte values with ten distinct
values, the fixed-width value area is 8,000 bytes while a one-byte-index
dictionary value area is `4 + 10*2 + 10*8 + 1,000 = 1,104` bytes, before
state and directory costs. State bitmaps, rank checkpoints, column-ID deltas,
and directory lengths are counted separately. The encoding selector
can deliberately choose a slightly larger dictionary when bounded overlap
statistics suggest that outer compression will gain more; the selected
**uncompressed** length is still exact.

An all-value or all-NULL column has no state bitmap; a sparsely populated
column usually must repay the bitmap and directory before moving out of the
row records. For 567 rows, one mixed-state column pays 178 state/rank bytes
before its directory and values, so five short occurrences normally stay in
the row records. For 1,024 all-value rows, the state cost is zero and moving
the column can remove 1,024 row-ID tags. The builder can use its maintained
counts and value-layout costs to shortlist columns, then calculate the
**complete projected body size** of that choice from the retained RowV2 values
without serializing candidate bodies.
For a selected column set `A`, the direct score is
`gain(A) = all-inline body bytes - mixed(A) body bytes`; common key and metadata
streams cancel. A codec-aware production policy would require its calibrated
compressed-gain estimate to exceed a safety margin and its predicted read
work to stay within a measured budget.
The whole-body calculation matters: removing an ID changes the next ID delta,
the cell count can cross a varint width boundary, and the row-end width can
change. A positive per-column uncompressed gain is therefore guidance, not a
sum that can be trusted without this final accounting. The **current** writer
encodes only its chosen layout once. The proposed selector and bounded writer
comparison are specified below.

The missing parts of a runtime rule are a codec-aware estimate with measured
error and a read budget. A single duplicate or the current 32-byte whole-block
saving is not evidence of a read-speed win. Uncompressed savings cannot be a
necessary condition under compression: grouping values may repay larger
metadata. In offline benchmarks, encode and compress candidates on identical
rows and record compressed bytes, build CPU, peak memory, cold/cached point
gets, and scans. LZ4 and Zstd can favor different layouts even when their
uncompressed sizes have the opposite order. Fixed-width byte planes, ordered
dictionary values, and section boundaries change the actual byte sequence,
so whole-block compressed length cannot be derived exactly from counts and
encoded lengths alone. The proposed writer therefore estimates many plans but
actually compresses only a bounded set of finalists; it never benchmarks
reads while writing a block.

As an initial experimental gate, compare against the best current mode and
require at least 3% fewer **compressed complete-SST bytes** with no more than
5% regression in either point-get or scan time. These are provisional
guardrails, not an established optimum or a hard-coded production selector.
They must be calibrated across codecs, cache states, fixed and scattered
columns, explicit NULLs, and generated business data before enabling another
mode. The mixed Hybrid fixture below would fail this gate under LZ4 and pass
its measured size and read parts under Zstd3; the 90-of-100 fixture has no
read measurement, so it cannot yet pass the gate.

The current byte token deliberately keeps lengths over seven in an extra
ULEB byte. An experiment encoding lengths through 63 directly reduced read
work but made the mixed fixture's Zstd SST grow from 148,829 to 159,909
bytes. It also made Zstd point gets slower. The result is a concrete example
of token layout changing outer compression even when the uncompressed body
shrinks, so that experiment was reverted. The complete SST measurements and
the decision to keep the referenced-value layout opt-in are recorded below.

### Value order and prefix encoding

Column IDs in the directory are sorted, but ordinary values within each
column remain in physical-row order. A row number, or a state bitmap plus
rank, therefore identifies its value ordinal without a row-to-sorted-value
map. The current value encodings are NoValues, Constant, FixedWidth byte
planes, variable-width values with ends, and Dictionary. Dictionary sorts its
distinct byte strings and keeps row-ordered indexes, but stores each distinct
string in full. The bounded-overlap statistic influences the choice between
base and dictionary encodings; it does not encode a prefix. The block's common
key prefix applies to keys, not column values.

Transposing a column and prefix-encoding its values are separate choices.
Sorting all values is not required for either of these prefix options:

- Store a prefix shared by every non-NULL value in one column once, followed
  by row-ordered suffixes and their ends. A selected row reads that prefix and
  one suffix directly. This only helps when the shared prefix repays its
  length and directory metadata after outer SST compression.
- Encode each value against its predecessor in row order. This helps only when
  adjacent rows share prefixes. Random reads need full-value restart entries
  and their offsets so reconstruction examines a bounded number of values.

The next production encoding experiment should front-code the existing sorted
dictionary: keep a complete value at each restart, store a common-prefix
length and suffix for later entries, and retain the existing row-ordered
dictionary-index stream. Restart offsets bound point-read work. Sorting a
column whose values are all distinct instead needs an additional mapping from
row ordinal to sorted ordinal; 1,024 distinct values require about 2 KiB for
two-byte ordinals before restart metadata. Such a choice must repay that map,
its decoding cost, and the extra write work. The current referenced-value
selector requires an exact repeated value, so it would not even nominate a
unique-value column with a long shared prefix until its gate is changed.

The writer should first estimate each candidate's encoded bytes and point-read
work, including state, row IDs, dictionary indexes, prefix lengths, suffix
ends, and restarts. Complete compressed-SST and read measurements under both
LZ4 and Zstd then decide whether the new encoding and its selection rule are
worth enabling; a smaller uncompressed column area alone is insufficient.

The [column-order experiments](split_columns_order_experiment.md) compare valid
TPC-E SSTs under four column-ID assignments and compression-only candidate
value streams across repeated, unique, prefix-rich, absent, and explicit-NULL
data. The current row-ordered value stream wins for the measured TPC-E fields.
Sorting all values is the best candidate only for one crafted prefix-rich case
under LZ4; a low-cardinality random case favors the dictionary even though
sorting also improves on its raw value stream. Column-ID assignment changes
compressed SST size even when uncompressed
size and block count stay fixed, but no tested order is uniformly best. Keep
ordinary values in row order and do not introduce a universal sorting rule.

### Byte layouts seen by LZ4 and Zstd

The [LZ4 block format](https://github.com/lz4/lz4/blob/dev/doc/lz4_Block_format.md)
stores unmatched literal bytes and matches against earlier bytes. Matches
start at four bytes, cannot reach farther back than 65,535 bytes, and have no
entropy-coding stage. The [Zstd format](https://github.com/facebook/zstd/blob/dev/doc/zstd_compression_format.md)
also uses backward matches; it can Huffman-code unmatched literals and
entropy-code match lengths and offsets. In CSE, `BlockWriter` calls
`LZ4_compress_default` or `ZSTD_compress` separately for each SST data-block
body. Repetition in a different SST block cannot help either call. The default
64 KiB target is a soft rotation threshold, so an actual block may be larger
than LZ4's match distance.

These mechanisms suggest candidate byte layouts, not universal selection
rules. A repeated row template may compress as well as a transposed column;
grouping column values may instead expose longer nearby matches. Fixed-width
byte planes can gather constant high bytes, while random value bytes remain
hard to compress in either orientation. A sparse state bitmap can be large
before compression yet mostly zero and cheap afterward. An explicit dictionary
or prefix encoding can save bytes, but can also remove repetitions that Zstd
would have matched directly. Sorted values need a row-to-value mapping and
must pay for that mapping and its read work.

A small isolated probe used the locally installed `liblz4.so.1` and
`libzstd.so.1` through the same one-shot APIs called by the SST writer on
1,024 little-endian `u64` values. Both inputs were 8,192 bytes: one
kept values in row order, the other grouped eight byte positions into planes.
The library builds may differ from CSE's linked versions. The figures exclude
SST metadata and are only a mechanism check:

| Values | LZ4 row / planes | Zstd3 row / planes |
| --- | ---: | ---: |
| Consecutive small integers | 4,098 / 319 B | 1,612 / 294 B |
| Independent random 64-bit values | 8,226 / 8,226 B | 8,202 / 8,202 B |
| A 256-value random period repeated four times | 2,090 / 2,110 B | 2,069 / 2,087 B |

The current fixed-width column codec already uses byte planes. Its benefit
must still be compared with row layout on complete blocks: the repeated-period
probe favors row order slightly, and the existing [long-period test](../../components/kvengine/src/table/sstable/tests/test_split_columns.rs)
shows that Zstd can beat an explicit dictionary when the original value stream
contains a long repeated segment. The next full-body experiments should vary
state encoding, common-prefix or restart-based text encoding, dictionary versus
original value stream, and row-listed versus referenced values. Keep the input
rows and block boundary fixed to isolate byte layout; then allow normal block
rotation and compare complete SST bytes, build CPU, point gets, and scans under
the configured codec.

A bounded sample of **encoded bytes**, rather than only column density, can
nominate candidates: nearby repeated four-byte anchors and run lengths are
signals for LZ4, while repeated anchors and skewed byte frequencies can also
inform a Zstd estimate. These probes do not reproduce either compressor's
match selection or Zstd's actual literal stream. Their error must be calibrated
against full-body compression, including a row layout that preserves repeated
row templates. In particular, a mostly zero sparse bitmap is allowed to
compete after compression even when its uncompressed size exceeds a row list.

### Unified Hybrid selection model

The current writer keeps Raw and Hybrid as the only block modes. Within Hybrid,
the implicit mixed layout places **each selected column** in the directory and
leaves other present columns in inline row records. It supports reading both
sources for the same RowV2. The candidate search is deliberately bounded; the
later options in this section remain design ideas rather than shipped rules.

#### Implemented two-role layout and selection rule

For a recognized single-table block, the mixed Hybrid body has one
block-local directory of **implicit** column IDs and sorted sparse row records
for every other present ID. The directory is not a table schema. A row record
contains a count and ascending ID deltas; each entry contains explicit NULL
or an inline value. A missing row entry whose ID is outside the directory is
Absent. An ID in the directory must never appear in an ordinary row record.
The high mode-parameter bit marks the separate test-only referenced layout,
whose row records retain the selected IDs. Ordinary directory-plus-row bodies
use implicit ownership without that bit.

Each implicit directory entry names a state encoding and, when it has Values,
a value encoding and its byte range. State is indexed by **physical row
number**: RawValue, tombstone, and BlobRef rows are Absent for every selected
column. Current state encodings use AllValue, AllNull, or two bitmaps with
rank checkpoints for mixed states. Non-NULL values remain in row order and use
the existing Constant, Dictionary, FixedWidth, or Offset value encodings.
Row records and column values are merged by ascending ID to reconstruct the
original RowV2 bytes. The ordinary mixed writer uses inline values for
row-listed fields; it does not write external references or row patches.

The existing uncompressed projection first selects a baseline among Raw,
column-only Hybrid, and row-only Hybrid, with a minimum 32-byte transform
saving. At finalization, the writer computes for each column the **exact
row-record bytes removed if that ID alone moves to the directory**: count
width, ID tag and following delta, value-length field, and inline value bytes.
It subtracts projected column-state, value, and directory bytes, using
`var_u32_len(id)` as a conservative directory ID cost instead of the final
delta between selected IDs. A column is eligible only if this uncompressed
marginal saving is positive. Eligible columns are sorted by saving, then ID;
the writer admits them while total Absent states probed across selected
columns stay at or below the number of present RowV2 cells and the state-cell
cap holds. These checks produce **one** selected-ID set, not a search over
all subsets or a fixed presence-percentage threshold.

If the baseline was column-only and its total Absent states exceed the number
of present RowV2 cells, row-only Hybrid becomes the comparison baseline.
The writer then encodes that baseline and the generated mixed candidate in
full and measures their actual body sizes with the configured no-compression,
LZ4, or Zstd codec. The candidate wins only when it saves at least 32 encoded
body bytes against the baseline; smaller gains keep the baseline. The
candidate becomes ordinary column-only when it selects every observed ID.
The compressor measures candidates during this choice, and `BlockWriter`
frames the already encoded winner for the SST.

This rule optimizes only among the baseline and one generated candidate for
the already fixed block boundary. Individual marginal savings do not add
exactly when selected IDs are adjacent, and the heuristic can miss a layout
that is larger before compression but smaller afterward. The aggregate empty
probe cap also does not impose a per-row latency bound. Complete-SST size,
point reads, scans, and write CPU still need direct measurements.

#### Read/write work and next selection step

Keep the selected column-ID set as the single Hybrid placement decision;
empty and complete sets remain its row and column endpoints. Optimize the
existing read and write work before changing how that set is selected. The
first two steps below are implemented; the third remains a proposal:

1. Reuse row-record positioning for sequential reads at the row-only endpoint,
   just as mixed reads already do. Parse inline cells with a cursor while
   merging them with column cells, so materialization needs only one collected
   cell vector. Payload bytes are currently copied only into the final RowV2;
   removing the temporary cell vector removes descriptor work, not a second
   payload copy. A private inline-cell cursor validates the record as it is
   consumed. Both row-only and mixed readers accumulate the final RowV2 layout
   while collecting cells. The next-row cursor becomes reusable only after
   successful output; failures clear it, and nonsequential reads reposition.
2. During encoding of each candidate body, parse each original row once and
   distribute its cells to row records and selected columns together. Reuse
   sorted column IDs when constructing output instead of temporary tree maps. Pure
   column and mixed output share one encoder with a sorted input vector; its
   two-pointer walk compacts inline cells in the existing scratch vector.
   Column bytes append directly after row records without a temporary arena.
   Retain the statistics required for exact block admission and hard limits;
   moving all size calculation to finalization would change those contracts.
3. Then improve the per-column gain estimate: inline cost minus column cost,
   including state, ranks, directory, and value encoding. A bounded sample with
   the configured codec may improve candidate generation, but must preserve
   row context and be calibrated against complete blocks. The current positive
   uncompressed-gain filter can exclude columns that help after compression.
   Keep one generated set and at most two complete compression attempts
   (baseline and candidate), reusing the winner's bytes.

Validate each step against the immediately preceding implementation using
identical release fixtures. First compare hot-block materialization, then
complete SST point reads, scans, build time, bytes, and block counts. Changes
to estimate quality must also cover scattered omissions, explicit NULLs,
fixed columns, and repeated values. Shared SST APIs, framing, exact body-size
accounting, block boundaries, column selection, and row output semantics remain
the acceptance boundary for the first two steps.

The implementation stays inside the existing builder and codec. Its design
checks are:

| Principle | Status | Evidence and verification |
| --- | --- | --- |
| Open/Closed | Pass | Existing wire tags, column encodings, and selector rules are unchanged; compare complete SST sizes and block counts. |
| Substitution | Pass | Raw, row-only, column-only, and mixed reads retain exact Value bytes, ordering, and error behavior; run existing conformance tests and navigation/corruption regressions. |
| Dependency inversion | Pass | No new dependency on configuration, I/O, or global state enters either codec. |
| Single responsibility | Pass | The private inline cursor validates one record; the collector merges cells; existing output code reconstructs RowV2. |
| Interface segregation | Pass | No public method, trait, or new persistent mode is added. |
| Law of Demeter | Pass | New cursors, cell spans, and column inputs remain private to their owning modules. |
| Composition | Pass | Both writer endpoints reuse the same column encoder and existing row/column serialization; outer SST framing and caching are reused. |

##### Read/write optimization validation (2026-10-26)

The comparison uses the saved release executable from immediately before these
two changes, identical deterministic fixtures, and 64 KiB SST block targets.
It measures the production default selector. The separately reported test-only
referenced layout is not used for the conclusions here.

All five fixtures have 1,024 rows. Complete SST bytes and block/layout counts
are unchanged for both LZ4 and Zstd level 3:

| Fixture | LZ4 SST bytes, before = after | Zstd3 SST bytes, before = after | Blocks and layout |
| --- | ---: | ---: | --- |
| Fixed present columns | 86,546 | 86,160 | 2 column-only |
| Scattered 10-of-1000 present columns | 112,539 | 106,084 | 2 row-only |
| Explicit NULLs | 86,582 | 86,171 | 2 column-only |
| Mixed short tables | 12,842 | 5,829 | 2 Raw |
| Repeated and random columns | 163,135 | 158,776 | 4 mixed + 1 row-only |

The unfiltered manual SST benchmark also exercises a historical forced-row
comparison for a single column with 16 repeated values. That assertion already
fails in the saved pre-change executable: final selection restores column-only
layout after the helper forces row-only. It is excluded from this comparison;
the five fixture filters above each run successfully. The normal focused test
suite still covers repeated-value encodings.

Inspection of the first optimized binary found a new function call and stack
return for every inline cell. An ordinary inline hint left these calls in
place. The private cursor's `next_cell` therefore forces inlining to keep its
descriptor return inside the materialization loop.

Final timing samples pin both executables to the same idle CPU (127), alternate
their order, and take the median of five paired runs. Each run also uses the
benchmark's internal repeated samples. The mixed fixture's results are:

| Metric | Codec | Before | After | Time reduction |
| --- | --- | ---: | ---: | ---: |
| Full scan, 1,024 rows | LZ4 | 0.889 ms | 0.852 ms | 4.2% |
| Full scan, 1,024 rows | Zstd3 | 1.026 ms | 0.995 ms | 3.0% |
| Add loop, including block rotations | LZ4 | 7.122 ms | 6.793 ms | 4.6% |
| Add loop, including block rotations | Zstd3 | 8.356 ms | 8.047 ms | 3.7% |
| Final finish | LZ4 | 0.072 ms | 0.070 ms | 3.5% |
| Final finish | Zstd3 | 0.093 ms | 0.092 ms | 1.4% |
| 128 point gets | LZ4 | 2.455 ms | 2.431 ms | 1.0% |
| 128 point gets | Zstd3 | 7.143 ms | 7.158 ms | -0.2% |

The row-only hot-block test excludes decompression and SST lookup and reads
191 rows for 30 rounds. Sequential reuse improves from **3.799 to 3.398 ms
(10.6%)**. Point reads improve from 4.040 to 3.866 ms with fresh buffers and
3.823 to 3.679 ms with reused allocations. Complete-SST point reads remain
effectively unchanged; these changes do not remove RowV2 reconstruction or the
existing per-row write-side size/statistics work.

The initial CPU-0 samples varied substantially even for unchanged Block V1
operations and are not used for the timing conclusions. The five-fixture table
above establishes size/layout invariance; the timing claims here use the paired
mixed and hot-block measurements.

A separate five-pair Raw rerun checked a single-pass timing outlier. Median
scans were 0.373 to 0.346 ms for LZ4 and 0.401 to 0.376 ms for Zstd3; the
apparent Raw slowdown did not repeat.

Validation gates:

- `cargo test --package kvengine --lib --features testexport split_columns`:
  **70 passed, 3 manual benchmarks ignored**; the release run also passes all
  70 tests after the final inline change. The manual comparisons above run the
  selected benchmark filters explicitly.
- `make format` and `git diff --check`: clean.
- Default `make clippy` finishes but emits the existing ARM
  `-Ctarget-feature=-outline-atomics` toolchain warning. A second run uses the
  command-local override
  `make clippy RUSTFLAGS='-Cforce-frame-pointers=yes -Dwarnings'` and completes
  without source-code warnings. Repository build configuration is untouched.
- The **strict zero-warning gate remains open**: Cargo still reports the
  existing `nom 2.2.1` future-incompatibility warning (trailing semicolons in
  expression-position macros). This is recorded separately from the successful
  code-lint check; it is not a clean overall warning gate. Dependency changes
  are outside the two approved codec/builder optimizations. Release compilation
  also retains the pre-existing FTS `debug_assert_scores_non_null` dead-code
  warning.

#### Joint storage, read, and write selection proposal

This is a proposal, not an implemented selector. The objective is to minimize
compressed storage while keeping end-to-end point-read, scan, and write
regressions within acceptable budgets, with bounded temporary memory. Complete
row reconstruction is an accepted cost of the format and must be disclosed in
the product design. Its presence alone must not disqualify a column placement.
The first-version read targets are **scan CPU at most 2x Block V1** and
**point-read latency around 1.3x Block V1**. Measure scans using thread CPU time;
report point-read wall-time median and sample P99 separately, for both warmed
block caches and reads requiring decompression. These local SST measurements
do not replace production end-to-end validation. Write/memory budgets and cost
coefficients still require measurement and calibration. Storage, reads, and
writes can conflict, so this does not claim
simultaneous global minima for all three.

The decision remains one selected-column set per block. An empty set is
row-only, the complete set is column-only, and a subset is mixed. A column's
ownership is fixed within the block. Values retain row order, absent and NULL
remain distinct, and reconstruction returns the same original row bytes.

For each candidate column, estimate the marginal effects relative to the
currently selected set. Reconstruction work common to the compared layouts does
not affect their ordering. Placement-dependent work still matters, and complete
reconstruction remains included in end-to-end measurements:

Accepting reconstruction does not excuse avoidable repeated traversal, temporary
allocation, or repeated value decoding. These remain optimization targets.

- Storage: compressed bytes saved after including value encoding, state/rank
  data, directory entries, remaining row records, and shared section overhead.
  The current uncompressed positive-gain condition must not permanently exclude
  candidates. Independent column savings are not additive: row-count varints,
  neighboring ID deltas, and removing the entire row-record section interact.
- Point reads: additional directory/state lookup, rank, value decoding, and
  merging work caused by the placement. Validate the complete fetch,
  decompression, and row reconstruction path offline. Cache hits and misses
  need separate measurements; fewer compressed bytes alone do not predict
  hot-block latency.
- Scans: placement-dependent sequential state/value cursor work, inline parsing,
  and column/row merging. End-to-end scans include reconstruction and
  decompression. Point-read rank work must not be charged to a scan that already
  reuses a forward cursor.
- Writes: incremental statistics, selection, encoding, compression, and memory
  allocation. Additional sampling or estimation work has a block-wide budget,
  rather than a separate unbounded allowance for every observed column.

The online selector should use counts and bounded features already available
in the builder, with codec-specific storage estimates and read-operation costs
calibrated offline. It must not run a decoder timing benchmark or compress a
complete block for every column. The compressed-size estimator remains an open
design item: isolated-column compression loses row correlations, while short
samples can miss repetition distance. A bounded sample is evidence for candidate
generation, not a guarantee of full-block size.

Generate one candidate set aimed at the smallest estimated compressed size
within the read and write budgets. A column may add read work and still be
selected if the complete layout stays within those budgets; zero added read
work is not a per-column requirement. Update affected shared costs as the set
changes. Evaluate empty/full endpoints using the same cost model rather than
requiring all marginal single-column scores to be positive. The existing
baseline competes with this one candidate using actual configured-codec
compression; reuse the encoded winner. This protects storage against the
baseline for the same fixed block boundary, but cannot guarantee the best of
all possible column sets or block boundaries. Read/write budgets based on
estimates require end-to-end validation, including accepted reconstruction
costs.

Implementation boundary and validation:

- First measure current end-to-end reads/writes against the read targets and
  establish write/memory budgets; use decoder-operation measurements to explain and estimate placement
  differences. Then change private builder selection. Preserve exact
  admission/hard-size accounting, public SST/iterator APIs, Raw/Hybrid wire
  semantics, and existing framing.
- Use the same logical input for complete SST comparisons against both current
  Split and Block V1. Include TPC-E-derived values, variable lengths, dense rows,
  scattered omissions, and explicit NULLs. Report bytes, blocks, point latency
  including P99, scan throughput, write throughput, total build CPU, and peak
  temporary memory. Include fetch/decompression/reconstruction in the complete
  read path; isolated codec timings diagnose costs but do not establish
  end-to-end acceptance. Full SST results must include changes in block count.
- Use Block V1 as the product-level performance baseline. Compare with the
  existing Hybrid layout at identical block boundaries to diagnose costs added
  by selection; this diagnostic comparison does not replace the full SST test.
  Until the read targets are met and write/memory budgets are established and
  measured, the proposal's performance constraints remain unverified.
- A test-only exhaustive search on small column sets can measure how often the
  bounded selector misses better layouts. Keep it outside production writes.
- Treat the current absent-probe cap as a guard only: it neither prices fully
  populated columns nor bounds worst-row latency.

| Principle | Status | Evidence / remaining verification |
| --- | --- | --- |
| Open/Closed | Pass | Private selector changes reuse the existing wire encoders; validate unchanged decoding contracts. |
| Substitution | Conditional | Exact-row tests remain mandatory; read/write cost models and budgets need measurement before acceptance. |
| Dependency inversion | Pass | Codec settings and immutable statistics enter through existing builder arguments; no runtime global tuning or control-plane dependency. |
| Single responsibility | Pass | Selection estimates placement costs; existing codecs encode/decode; benchmarks calibrate costs offline. |
| Interface segregation | Pass | No new public SST or iterator methods are proposed. |
| Law of Demeter | Pass | Cell statistics, placement sets, and cost details stay private to the builder. |
| Composition | Pass | Reuse existing row/column encoders, compression, and prepared winner bytes. |

#### Bounded experiment for columns excluded by raw size

The next implementation experiment is narrower than the joint cost model above.
An adjacent-value overlap counter is not a compressed-size estimate: the same
matches may already be available in the row layout. It can, however, justify
testing a grouping that the positive-uncompressed-gain filter would exclude.

Preserve the existing selector's encoded winner first. Starting with that
winner's selected columns, consider columns whose uncompressed cost increases
but whose existing overlap statistics could cover that increase. Use overlap in
the actually selected value representation: adjacent input values for plain
value streams, distinct-value overlap for dictionaries, and no duplicate credit
for constant or NULL-only streams. Keep the existing state-cell and absent-probe
guards for the complete extended set.

Encode at most one such extension and keep it only if actual configured-codec
compression saves at least 32 additional bytes. Keep the previous winner's
encoded bytes for fallback. No extra trial is needed with compression disabled,
no eligible extension, or an already column-only winner. This experiment changes
the upper bound from two to three complete candidate encodings/compressions,
without introducing per-column compression or a sampled-size estimator.

This preserves existing compressed-size wins at fixed block boundaries. Its
extra write work and any read regression require measurement before retaining
the experiment. It still misses other column subsets, is not a calibrated cost
model, and does not establish the product's end-to-end regression budget.
Production changes are confined to private builder selection; the wire format,
read APIs, codecs, and block admission accounting stay unchanged. Tiny exhaustive
tests and complete TPC-E SST measurements provide the acceptance evidence.

#### Possible later encodings and search refinements

The rest of this section explores choices beyond that implementation:
default-state exceptions, row patches, external references, codec-aware
candidate generation, and multiple compression finalists. These are not
current writer or reader capabilities unless explicitly identified as such.

The goal is smaller complete SSTs within measured read, write-CPU, and memory
budgets. The online selector compares complete bodies for a fixed set of rows;
block boundaries have already been chosen, so it cannot optimize the whole SST
globally. It does not classify the block as a named data shape. For each
eligible row and column ID observed anywhere in the block, the logical state
is Absent, explicit NULL, or Value. A column can choose Absent, NULL, or Value
as its default state for eligible rows. `Value` as a state does not imply that
the value bytes are equal. Exceptions can be placed in a shared
row record or in that column's state stream. Implicit Value columns keep their
values in row order in a column stream; row-listed values can stay inline or
reference a column stream. State placement and value encoding are separate
choices within those navigation rules.

The block's table ID is not a schema: an ID omitted from a RowV2 remains
absent, and an explicit NULL remains a present field.

Absence costs no *row-record entry* for a `RowListed` ID. For an `Implicit`
ID, the reader still needs a block-local state rule. An `AllValue` or
`AllNull` directory entry needs no per-row state bytes because every eligible
row has the same state. Otherwise, a bitmap or a sorted exception list records
which row ordinals differ from the column's default state. For example, if
column 1 is Value in rows 0 and 2, Absent in row 1, and explicit NULL in row
3, two state bitmaps can mark Value at `{0, 2}` and NULL at `{3}`; neither bit
is set for row 1, so it is Absent. The value stream contains only the values
from rows 0 and 2, in that order. A sparse exception list can instead name
the non-default rows. It charges bytes for its entries, but not one entry for
each default-Absent row. A column absent from every row needs no directory
entry at all. Arbitrary per-row absence cannot be inferred from a row ordinal
alone.

The reader resolves a field ID by its directory role and row record. If an
`Implicit` entry exists, its state rule decides whether this row has a value,
NULL, or an absent field; an ordinary row entry for that ID is forbidden.
Otherwise the ID is `RowListed`: a row entry determines presence and whether
its value is inline or externally referenced, and no row entry means Absent.
The initial two-role implementation uses inline `RowListed` values; external
references and default-state row patches are separate candidates described
below. This lookup rule does not require a table-wide schema.

For example, a four-row block could place columns 1 and 2 in the implicit
directory and leave sparse column 100 in row records:

~~~text
row       column 1    column 2    column 100
0         "a0"        NULL        Absent
1         Absent      NULL        "x"
2         "a2"        NULL        Absent
3         NULL        NULL        "y"

directory:
  id=1: Value rows {0,2}, NULL row {3}, values ["a0","a2"]
  id=2: AllNull
row records:
  row 0: []
  row 1: [100:"x"]
  row 2: []
  row 3: [100:"y"]
~~~

For row 1, the decoder skips implicit ID 1 because its state is Absent,
emits implicit ID 2 as explicit NULL, and emits row-listed ID 100 with value
`"x"`. For row 3, it emits IDs 1 and 2 as NULL plus ID 100 as `"y"`.
The decoder merges the two sorted ID sources; it does not assume that an ID
missing from the row record is absent until it checks whether that ID has an
implicit directory role. This small example shows the lookup rule, not a
claim that a four-row block would select these roles by size.

This gives one finite set of encoding choices for every column, regardless of
the input distribution:

- Default Absent with row-listed present fields, or a column-local sparse
  presence list when its read cost is acceptable.
- Default NULL with Value/Absent exceptions, or default Value with NULL/Absent
  exceptions. An all-NULL or all-Value column has no state stream. Where only
  two states occur, compare one bitmap with a sorted exception list or runs;
  where all three occur, compare typed exceptions with two bitmaps and rank.
- For present Value cells, compare the supported Constant, Dictionary,
  FixedWidth, or Offset column encodings. A row-listed field may instead hold
  inline bytes or reference the column stream; its directory entry never
  establishes field presence.

A row record and a column exception stream are two arrangements of the same
state changes. A default-NULL column with row overrides is therefore a choice
within this grammar, not an added case-specific mode. Each column ID has one
explicit directory role so the reader knows whether the directory determines
presence, or whether a row entry does.

The wire contract has two directory roles. `RowListed` means only a sorted row
entry establishes that field's presence; its value can be inline or a
reference into a column-local value stream. An ID with no directory entry is
also `RowListed` with inline values. `Implicit` carries one default state
(Absent, explicit NULL, or Value), one exception source, and an optional value
stream. The exception source is `None`, a column-local state stream, or sorted
row patches; it is never both for one ID. Row patches are considered for a
default-NULL column because they let the reader merge a few overrides while
emitting many implicit NULLs. Default-Value columns use a column-local
exception stream and value-rank checkpoints to locate their present values.
A row entry for an `Implicit` ID is legal only with the row-patch exception
source; that entry replaces the implicit state or value for this row. A row
entry must distinguish a missing field,
explicit NULL, inline Value, and referenced Value. These roles get explicit
wire tags; the current reader's “directory plus rows means referenced values”
inference cannot decode them safely. The builder admits this layout only when
all keys share a recognized table ID; that ID is not persisted in the body.
A cross-table block stays Raw.

To read one RowV2, obtain its eligible-row ordinal from one shared mapping,
use that ordinal and the column's value rank to locate implicit states and
row-ordered column values, then
merge the sorted implicit IDs and that row's sorted entries. State exceptions
use rank/checkpoints or bounded searches for point reads and advancing cursors
for scans. An absent result is omitted from RowV2; an explicit NULL is emitted.
RawValue, tombstone, and BlobRef rows keep their existing physical-row path
and do not add per-column state bits. The current shared row-rank checkpoints
do not count RowV2 rows, so add one shared RowV2 cumulative count per
checkpoint (or an equivalent shared rank); scans can maintain that count
incrementally. When a row patch references a column-local value stream, it
carries that value's ordinal or an equivalent direct locator. The reader must
validate duplicate IDs,
illegal role/override pairs, offsets, ranks, and exception order before use.
For a row listing ten fields among 1,000 observed IDs, the reader must be able
to return those ten fields without probing 1,000 implicit directory entries.
If referenced values force directory parsing or lookup on a cold point read,
charge that work to the read-cost gate; the simple row-inline candidate needs
no such directory.

For each column, count non-NULL values `V` and explicit NULLs `U` among `N`
columnizable rows; `A = N - V - U` is the number of absent cells. Collect these
counts, value bytes, distinct values, widths, and bounded overlap while
visiting only present input cells. Do not allocate an `N * observed IDs` state
matrix merely to decide whether a column should be implicit. Non-RowV2,
tombstone, and BlobRef rows need an explicit shared physical-row-to-RowV2
ordinal mapping if column state is indexed only by columnizable rows. That
mapping should be evaluated against physical-row state: one exceptional row
must not force hundreds of otherwise AllNull columns to carry separate
bitmaps unless the shared mapping costs more. Counts alone do not decide the
layout: record exception positions and runs, actual row ID deltas, value
bytes, and correlations such as repeated sets of IDs within a row.

The **one selection metric** is a column's marginal whole-block encoded-byte
gain under the configured codec, conditional on the current block plan `P`:

~~~text
L(P)           = length of encode_block_body(encode_complete_body(P), codec)
G(c, e | P)    = L(P) - L(P with column c using encoding e)
score(c, e | P)= G(c, e | P), if point-read, scan, build-CPU, and memory
                 budgets hold; otherwise the encoding is ineligible
~~~

Here `e` includes the default state, exception representation, and value
encoding, including a row-listed option. `G` is measured in bytes saved for
this complete block, not in present-cell count. To report a percentage, divide
by `L(P)`; normalization does not change the choice for this fixed block. A
positive `G` means that change saves encoded bytes among feasible plans.
Presence rate `(V + U) / N`, explicit-NULL rate `U / N`, value repetition,
state runs, and lengths are **inputs to the cost estimate**, not thresholds.
Consequently, ten present fields out of 1,000 possible IDs is a fixture, not
a selector rule: the same rates can produce different winners when values or
their order differ.

The normal writer cannot compute exact `G` for every column and encoding:
LZ4 and Zstd compress the complete block and do not provide additive costs
for its sections. Use exact uncompressed component lengths and bounded
samples of actual encoded bytes to estimate `G` and its codec-specific error;
shortlist plausible plans, including plans that grow before compression.
Recompute each complete-body estimate after changing `P`, because row ends,
neighboring ID deltas, directory deltas, and codec matches make marginal gains
non-additive. Test small groups of correlated columns as well as individual
changes. `BlockWriter` then measures exact `L` for at most three finalists.
The read and write budgets are independently measured gates rather than
arbitrary penalties converted into byte units.

The following shapes check that the selector generates useful candidates;
they do not mandate which one wins. A new shape should add a fixture, not
another selector condition.

| Input shape | Candidate to evaluate | Reason |
| --- | --- | --- |
| Stable columns with a value in every eligible row | Implicit AllValue column with the cheapest value encoding. | The row ordinal locates the value; no per-row field ID or presence state. |
| Columns explicitly NULL in every eligible row | Implicit AllNull column with no value area. | The column ID appears once; every output row still contains that explicit NULL. |
| Dense values with a few NULL or absent exceptions | Implicit default Value; use one bit for a single exception kind, or typed sparse exceptions when both NULL and absent occur. | The state must preserve NULL versus absent; a one-bit stream alone cannot distinguish both exception kinds. |
| Dense NULLs with a few values or absent exceptions | Implicit default NULL, with sparse exceptions or row patches. | The repeated NULLs cost no per-row ID; an absent exception must be explicit. |
| Ten random present IDs per row from a union of 1,000; other IDs absent | Compare row-listed IDs with sparse column state and values. | An absent ID costs zero in a row list, but compressed column streams can still win if their complete-block gain and read cost justify them. |
| The same union, but every row has 990 explicit NULLs and ten random values | Block-local default-NULL IDs plus ten value overrides per row; compare with per-column sparse exceptions. | This is not the absent case: the reader must emit all 1,000 present IDs. |
| Rare explicit NULL in an otherwise absent column | Row-listed NULL entry only where present. | A block-level implicit state would charge mostly absent rows. |

For an implicit column, select its state representation independently from its
value representation. AllValue and AllNull use no state stream. A two-state
column can use one bitmap; Value/Absent and Value/NULL need value-rank
checkpoints, while NULL/Absent has no value ordinal to rank. Three states can
use the existing two bitmaps and ranks, or typed sparse exceptions when one
state dominates. Clustered exceptions can also be evaluated as runs. With
1,024 rows, the current two-bitmap plus rank representation costs 320 bytes
per mixed column before its directory. One bitmap plus ranks costs 192 bytes;
a NULL/Absent bitmap with no value rank costs 128 bytes. These are
uncompressed component sizes, not final SST savings. Point reads must locate
exceptions with a bounded binary search or
checkpoint, and scans should advance cursors.

An implicit column's directory entry names its state encoding and value area;
it need not contain one row ID for every value. With 1,024 eligible rows,
1,024 values use `AllValue` and zero state bytes: the value ordinal is the row
ordinal. With 1,000 values and 24 absent rows, a default-Value exception list
can name only those 24 rows; a bitmap is another candidate. With roughly half
the rows carrying values, a bitmap may be smaller and faster than hundreds of
row IDs. With only ten values and 1,014 absent rows, `RowListed` is a natural
candidate because it names only those ten present cells. Choose among these
using actual encoded state bytes, rank/lookup work, and the complete-block
cost; none of the counts alone imposes a fixed threshold.

The number of directory entries is also a read cost. Reconstructing a row
checks each implicit column, so a thousand mostly absent implicit columns
would repeat the wide sparse-block problem even if their state streams
compressed well. Keep such IDs row-listed unless a complete-block saving
repays the measured read work. A thousand AllValue or AllNull columns are
different: rebuilding the original RowV2 must emit those thousand fields, so
the output itself already requires work proportional to that count. Adjacent
AllNull IDs may be encoded as a directory run only if its complete-body and
reader measurements justify the additional wire form.

#### Column state and rank probe

The current mixed-state encoding always writes two bitmaps and one absolute
`u32` value count per 64 rows, even when one bitmap is all zero. Its rank
checkpoints serve random row reads; the forward scan keeps a running rank.
Columnized blocks currently have at most 65,535 physical rows, so absolute
value counts fit `u16`. A narrower checkpoint every 256 rows would reduce
rank bytes at 1,024 rows from 64 to 8, but a random read would count up to
255 preceding state bits instead of 63. Removing an unused state bitmap or
omitting rank entirely for a column with no values is a separate saving.

[`bench_split_column_state_encoding.py`](../../scripts/bench_split_column_state_encoding.py)
uses fixed synthetic states and system LZ4/default and Zstd level 3. Each
number below compresses one **state-and-rank region alone**; it omits
directory tags, values, keys, other columns, and block framing. The exception
list columns also omit their required length/type metadata. These bytes show
codec sensitivity, not a complete-block winner.

| 1,024-row state shape | Current: two bitmaps + `u32`/64, LZ4/Zstd B | Two bitmaps + `u16`/256, LZ4/Zstd B | One bitmap + `u16`/256, LZ4/Zstd B | `u16` exception rows, LZ4/Zstd B |
| --- | ---: | ---: | ---: | ---: |
| 1,000 Value, 24 scattered Absent | 141 / 120 | 86 / 80 | 83 / 82 | 50 / 57 |
| 1,000 Value, 24 consecutive Absent | 77 / 87 | 23 / 32 | 21 / 31 | 50 / 57 |
| 527 Value, 497 scattered Absent | 197 / 207 | 142 / 153 | 138 / 145 | 999 / 801 |
| 980 Value, 20 NULL, 24 Absent | 232 / 178 | 179 / 147 | not applicable | 90 / 97 |

For 24 consecutive missing rows, a single `(start, length)` exception run
compresses to 5/13 bytes in this probe, smaller than either bitmap. For
scattered missing rows the exception list wins; for roughly half the rows
missing, bitmaps win. The one-bitmap case is not always smaller after
compression than two bitmaps because the compressed byte patterns and framing
change. Do not fix a 64- or 256-row checkpoint interval or an exception-count
threshold from this state-only probe. Compare complete SST bytes and random
point reads before changing the wire. A simple first candidate is `u16`/64,
which preserves the present point-read bound while halving uncompressed rank
bytes; `u16`/256 and two-level rank require their own read measurements.

Constant values need state but not a value-rank lookup. A mixed-state
Dictionary column could instead reserve codes for Absent and NULL and store
one code per eligible row, making the row ordinal its value-code position.
That removes separate bitmaps and rank only when the larger index stream and
any wider dictionary code still win after complete-block compression and
read-cost comparison. Neither optimization is implemented by the current
writer.

Reproduce the state-only probe with:

~~~sh
python3 scripts/bench_split_column_state_encoding.py
~~~

The 990-NULL/ten-random-values case also warrants a row-patch candidate. A
directory entry can declare a default NULL for an observed ID; that row's
sorted patch list then replaces selected NULLs with values or marks rare
absences. Patched values can stay inline or reference a column value array.
The reader merges the directory defaults and the short patch list in ID order,
so it does not binary-search a thousand sparse per-column exception lists to
build one row. This deliberately permits a directory ID in a row patch only
when its directory role explicitly allows overrides; ordinary implicit IDs
must still be disjoint from row-listed IDs. Consecutive default-NULL IDs may
be stored as a directory run if that beats individual descriptors. Compare
this representation with per-column exception lists using complete encoded
blocks and point-read measurements before fixing its wire form.

Row patches would need an additional explicit wire rule. The current reader
interprets an ordinary directory-plus-row body as implicit columns and row
listed fields; the high mode-parameter bit selects the test-only referenced
layout. It has no row-patch role. Any future role must keep these cases
unambiguous and reconstruct the exact RowV2 presence and NULL markers.

The selector first computes the exact **uncompressed** length of each feasible
state and value encoding from the actual rows. Its full-body projection adds
the shared header, keys, row ends, sorted row ID deltas, directory entries,
state and value streams, and offsets. The SST-size estimate also accounts for
block framing, index entries, and possible block rotation; future input makes
the last term approximate until a complete SST is built. Each candidate
receives an estimated codec size and a read-work score: fields actually
emitted, state probes, exception lookups, value fetches, and prefix restarts.
Exact uncompressed length is the size objective only when compression is off;
under LZ4 or Zstd it is an accounting input, never a safe rejection rule.
Probing 1,000 implicit columns to emit ten fields is expensive. Emitting 1,000
explicit NULL fields necessarily costs work even with a short stored
representation. Point and scan measurements calibrate the read-work limit.

Start from Raw, all-row Hybrid, and all-implicit Hybrid. Search a bounded set
of single-column changes and grouped changes among columns with correlated
presence or adjacent IDs; keep the best few full-block candidates within the
read, CPU, and memory budgets. Opening a row section adds row ends for every
physical row; removing one ID changes the next ID delta, and changing the
selected set can change row-end width. Uncompressed column gains can nominate
some moves; codec-oriented value and state samples must also nominate moves
whose uncompressed body grows. After each move, recompute the complete
projected block size. No fixed presence or NULL percentage chooses a layout.
Apply state-memory limits to
selected implicit columns and retained cells, not to `N * all observed IDs`;
the current global matrix bound can otherwise force a very wide sparse block
to Raw before row-listing is considered.

The selection objective for a fixed row range is the **actual encoded block
body length among generated finalists** under the configured no-compression,
LZ4, or Zstd codec, subject
to a point-get, scan, write-CPU, and memory budget. Raw remains a legal
fallback. A candidate with more uncompressed bytes can produce fewer
compressed bytes. Shortlist by codec-aware estimates while retaining row,
column, and mixed byte layouts; do not discard a candidate solely because its
uncompressed body is larger. Two blocks can have identical per-column counts,
widths, and distinct-value counts yet different row co-occurrence, value order,
and compressed sizes. Estimate
compression from actual encoded byte samples or codec-calibrated features,
and track the observed estimation error by codec. The offline oracle should
encode each candidate on identical input and measure complete SST size, build
CPU, peak memory, cold/cached point gets, and scans. The offline search can
evaluate more candidates than the normal writer; its best measured candidate
is a reference within the tested encoding grammar, not proof of a global
optimum. Compare production size with that reference on held-out fixtures to
measure selection regret. A new data shape should change the candidate grammar
only when it exposes a genuinely new encoding opportunity.

The selected writer design has two stages. The Split selector uses exact
uncompressed component accounting and bounded encoded-byte samples to generate
feasible full-body plans. It scores read work before shortlisting, keeps
different row/column shapes represented when their estimated codec sizes are
within the calibrated error range, and passes at most three complete bodies
to `BlockWriter`, always including the valid primary plan. A clear winner uses
one body; close results can use two or
three. With compression off, the exact smallest generated legal body wins without a
compression probe. With LZ4 or Zstd, `BlockWriter` compresses each finalist
using the configured codec and level, retains the smallest encoded bytes, and
writes those bytes directly into the existing checksum, index, and encryption
path. The compressor is never called from the Split builder. A mostly-zero
bitmap can therefore win even if it was larger before compression.

This requires one **private** candidate-visitor operation on `BlockBuilder`,
with the existing single-body `finish_into()` as its default for BlockV1.
Split supplies its bounded finalists and each exact uncompressed length.
`uncompressed_size()` and `finish_into()` remain an exact pair for the primary
preselected candidate used by the existing hard-limit check; they do not claim
to describe the eventual compressed winner. The writer checks every extra
candidate's exact length and uncompressed hard limit before compression. It
reuses scratch buffers and keeps the best compressed body, avoiding a second
compression of the winner. The soft `estimated_size()` remains a monotonic
rotation signal. Neither real compression at this boundary nor three finalists
can undo an earlier block cut, guarantee that an ungenerated layout wins, or
guarantee a globally smallest SST. Cap the extra bodies' total encoded bytes,
compression CPU, and peak scratch memory; if the cap is hit, use the already
valid primary candidate. The measured write throughput gate decides whether
multi-finalist selection can ship in the normal writer.

The existing referenced-value fixture saves 0.6% LZ4 SST bytes while slowing
128 point gets by 39%, so an uncompressed or compressed size win alone cannot
justify enabling that role for production.

The acceptance fixtures must keep input keys and RowV2 bytes identical across
candidates: fixed dense values; stable all-NULL columns; one NULL or one absent
exception in a dense column; 1,000 observed IDs with ten random values and 990
absent fields per row; the same IDs with 990 explicit NULLs per row; clustered
NULL runs; and blocks containing raw rows, tombstones, or BlobRefs. Add paired
fixtures with identical per-column counts but repeated versus shuffled row ID
sets, clustered versus scattered NULL positions, and distinct-value counts
with different byte entropy. Include ID-delta, row-end-width, and block-rotation
boundaries. Verify byte-for-byte row reconstruction, absent-versus-NULL
semantics, corrupted-role
rejection, complete-SST bytes with no compression, LZ4, and Zstd, and
point/scan latency. Report selector size regret against the offline oracle on
held-out fixtures. TPC-E Customer and Trade provide additional fixed-schema
data, but their shapes do not replace the wide random-presence cases.

The implementation boundary is the private Split selector, its wire/view
decoder, and the private candidate-visitor boundary in `BlockWriter`. Public
SST iterator and builder APIs stay unchanged. Implement role validation and
byte-exact row reconstruction first, then bounded candidate generation and
writer-owned compression comparison. Enable additional finalists in the normal
writer only after their write-CPU and peak-memory gates are measured. Keep
value streams in row order; sorting raw values would require a row-to-value
mapping and must compete as a separate dictionary encoding, not silently
change navigation. The existing fixed-width byte planes and dictionary codec
remain candidates. Restart-based prefix coding for dictionary/text bytes is
added only if its complete-body and read-cost measurements justify it.

| Design principle | Status | Design rule and verification |
| --- | --- | --- |
| Open/Closed | Conditional | Give the two directory roles explicit wire tags; verify incompatible role combinations are rejected. Their byte values and compatibility boundary remain to be specified. |
| Liskov substitution | Conditional | Every selected layout must reproduce identical RowV2 bytes and iterator seek/reverse behavior; run the same conformance cases and read benchmarks for each. |
| Dependency inversion | Pass | Pass a validated codec choice into the private selector for its estimate; `BlockWriter` alone owns real compression. Verify the constructor path. |
| Single responsibility | Pass | The selector scores layouts, the codec validates and encodes roles, the iterator reconstructs rows, and `BlockWriter` compresses. Review module ownership after implementation. |
| Interface segregation | Conditional | Keep public SST interfaces unchanged; add only a private candidate visitor with a single-body default. Check that BlockV1 still uses one body and that the candidate contract does not leak to callers. |
| Law of Demeter | Pass | The Split view owns role tags, offsets, and state lookup; SST callers only use the iterator. Check direct consumers. |
| Composition over inheritance | Pass | Reuse the existing SST framing, compression, checksum, cache, and navigation pipeline. Verify shared writer and reader paths remain in use. |

### Writer policy and exact size accounting

The builder keeps the original input value bytes until finalization. For a
single-table candidate it projects the complete Raw body and the column-only
and row-only Hybrid bodies, including common-prefix changes, row widths,
RawValue ends, column state or row records, metadata, and section offsets.
At finalization it can encode and compress the baseline and one selected-ID
candidate to compare them; the SST writer frames the selected encoded body.
Resource limits and invalid row encoding force individual values or the
entire block to Raw as appropriate.
Tests can explicitly add the referenced-value Hybrid layout to this
projection; normal writers skip its statistics and selection entirely.

At a table-record boundary the writer chooses between closing the current
block and starting a new one, or retaining both tables in one Raw block.
A cut can preserve a large transformed block; mixed Raw can pack short
table ranges without underfilled blocks. The choice is streaming: the
writer does not know the size of the next table at its first row. Current
policy requires a transformed body to save at least 32 uncompressed bytes;
it cuts a transformed block at a table boundary once that block exceeds one
quarter of the soft target. These are initial heuristics; complete compressed
SST bytes, build CPU,
and point/scan latency must be measured on mixed-table traces before tuning
them. An empty block still accepts a row above the soft target, subject to
the shared hard body-size limit.

`uncompressed_size` must equal the bytes emitted by `finish_into`.
`estimated_size` remains a monotonically non-decreasing soft rotation
estimate even if a mode switch shrinks the exact selected body. The
current-version and old-version block builders both apply the policy; they
rotate only at a new user key, so versions of one key remain together.

### Reader and corruption contract

Block open checks magic, mode, reserved bytes, widths, row-count bounds,
section order, final body end, mode parameter, and mode-section extents.
It does not scan every row or materialize column values. Selected-row
access checks its row tag, key and value bounds, ranks, and mode-specific
payload. Row records additionally require canonical varints, positive
increasing IDs within `u32`, exact value lengths, complete row-slice
consumption, and empty slices for non-columnized rows. A row record may not
repeat an ID owned by an implicit column.

The reader returns the original Raw value directly. Column-only, row-only,
and implicit mixed Hybrid reconstruct only the requested row; iterator navigation
invalidates its cached materialization. The existing iterator and point-get
contracts stay format-independent. A selected-data decode error through
their infallible methods fails stop; it must never become a missing key or
EOF. The outer checksum protects stored bytes when enabled. With no
checksum, untouched payloads remain lazily validated.

### Validation and performance gates

Targeted tests cover Raw blocks with multiple tables and special records,
single-table Dense and SparseInline blocks, selected-row byte equality,
forward/reverse seek, old-version links, width and 64-row boundaries,
malformed mode fields and selected sparse records, compression/checksum,
cache, and compaction rewrite. The same behavior scenarios run through
BlockV1 and SplitColumnsBlock where their contracts overlap.

Use identical pre-generated rows to compare complete compressed SST bytes,
block count/utilization, full build CPU, peak builder memory, cold/hot
point gets, and scans. Include many short tables and two substantial
fixed/NULL-heavy tables in one key range; the latter can favor a boundary
cut or the previous per-run format over mixed Raw. The previous synthetic
one-table measurements above do not establish the mixed-table result.

### Original Split read baseline

The original Split benchmark is distinct from the pre-optimization Hybrid
measurements above. The archived binary identifies commit
`91afc35f10ea26868e83f68f23fd5ea51ce1d2a6` on `malikhou/add_SplitColumnsBlock`.
Its SHA256 is
`d7e59c5801ce351b148ac69b33d42febfd09e215574b321d7041c33f1905dd95`.
This is an earlier original-Split revision, not the redesign base `c17c6cb83`;
reader and writer changes exist between those commits.

Both comparison formats use identical RowV2 input, 64 KiB target blocks,
Zstd level 3, CRC32C, and one current version per key. TPC-E uses EGen 1.14.0
ordinary tables: 31 tables and 1,481,326 rows, excluding NewsItem. Reads use
InMemFile. Disabled caching includes repeated metadata/data loading and
decompression, without physical disk or network I/O. Hot caching is a fully
warmed 1 GiB block cache.

The August 17 archived point-read results use 100,000 deterministic queries,
one warmup, and six measured runs. These are median thread CPU costs per
operation, not single-request wall latency or P99:

| Workload | Cache | Block V1 CPU/get | Original Split CPU/get | Split / V1 |
| --- | --- | ---: | ---: | ---: |
| TPC-E | Hot | 2.412 us | 2.994 us | 1.241x |
| TPC-E | Disabled | 160.896 us | 157.795 us | 0.981x |
| TPC-C | Hot | 2.108 us | 3.768 us | 1.788x |
| TPC-C | Disabled | 105.755 us | 110.340 us | 1.043x |

On October 26, the exact archived binary was rerun on CPU 126 for TPC-E
`full_value_scan`, with one warmup and six measured runs. This scan consumes
the complete value for every row and includes Split reconstruction. Both
RowV2 formats have identical counts, payload bytes, and result digests:

| Cache | Block V1 total CPU | Original Split total CPU | Split / V1 |
| --- | ---: | ---: | ---: |
| Disabled, including decompression | 133.101 ms | 369.064 ms | 2.773x |
| Hot | 45.651 ms | 334.663 ms | 7.331x |

Thus the archived TPC-E hot point-read result supports the approximately 1.3x
CPU target, while the full-value scan rerun does not meet the 2x target.
Key-only navigation results cannot establish full-value scan performance.
The archived TPC-E whole SST sizes are 24,745,041 bytes for Block V1 and
16,585,789 bytes for original Split, a 32.973% reduction. The much smaller
Customer/Trade-only Hybrid benchmark has different table weights, queries,
timing, and result consumption; its ratios must not be compared directly with
this original-Split aggregate.

Evidence and reproducibility:

- Archived report and point logs:
  `/root/.cache/cse-split-columns-benchmark/results/2026-08-17-rowv2-block-ab-head-91afc35f/`.
- Exact archived binary:
  `/root/.cache/cse-split-columns-benchmark/binaries/2026-08-17-rowv2-block-ab-head-91afc35f`.
- Full-value scan rerun:
  `/root/.cache/cargo-target/cse-split-columns/bench-baselines/selector/old-split-91afc35f-tpce-full-scan.log`.
- Rerun settings: `CSE_ROW_FORMAT_BENCH_PHASE=tpce-read-cpu`,
  `CSE_ROW_FORMAT_READ_OPERATION=full_value_scan`,
  `CSE_ROW_FORMAT_READ_CACHE_MODE=all`,
  `CSE_TPCE_DATA_DIR=/root/.cache/cse-benchmark-data/tpce-egen-1.14-c1000-w1`.

### Same-harness old Split and Hybrid comparison

The October 26 comparison below uses the redesign base `c17c6cb83`, rebuilt
with the same internal `benchmark_tpce_selector_costs` harness as Hybrid.
It supersedes any inference about redesign regressions made by comparing the
31-table archived aggregate with the Customer/Trade-only benchmark.

Inputs are the same EGen Customer (1,000 rows) and Trade (57,600 rows), with
64 KiB target blocks, CRC32C, LZ4 or Zstd level 3. Both binaries use the same
release profile, toolchain, loader, probes, and result consumption. Runs are
serial on CPU 127. Each measurement is the median of three rounds; scan
rounds contain one warmup and three measured traversals. Point rounds contain
512 deterministic keys, each read four times. Complete returned values are
validated outside the timed point-read region. All Block V1 whole-SST sizes,
data sizes, row counts, and block counts match exactly across binaries.

The three measured revisions are:

- **Old:** original Split at `c17c6cb83`, with benchmark-only additions.
- **Hybrid before:** the redesigned reader before the lazy-error change,
  including the bounded compressed-candidate selector.
- **Hybrid current:** the same layout and selector with lazy error construction
  in the reconstruction hot path. This does not change stored bytes.

`none` disables the block cache, including cached filters and indexes; it
includes decompression but uses an in-memory file. `quick-warm` uses an
independent, fully warmed 512 MiB Quick cache per format and round. Neither
mode measures physical disk or network I/O. The current harness consumes the
returned key/value slices with `black_box`; the archived harness did extra
sampled digest work. Their ratios must remain separate.

Each following cell is **Old / Hybrid before / Hybrid current**. Scan values
are wall milliseconds because the saved Hybrid-before binary predates the
thread-CPU timer. CPU results for the current binary are reported separately.

| Table / codec | Full scan, no block cache (ms) | Full scan, warm cache (ms) | Warm point median (us) |
| --- | ---: | ---: | ---: |
| Customer / LZ4 | 1.382 / 1.601 / 0.873 | 1.327 / 1.540 / 0.813 | 3.180 / 3.410 / 2.650 |
| Customer / Zstd-3 | 1.510 / 1.725 / 1.010 | 1.327 / 1.556 / 0.823 | 3.180 / 3.280 / 2.570 |
| Trade / LZ4 | 63.094 / 69.126 / 35.658 | 60.575 / 67.855 / 34.657 | 2.780 / 3.170 / 2.580 |
| Trade / Zstd-3 | 65.984 / 73.211 / 38.393 | 60.488 / 67.966 / 34.464 | 2.910 / 3.070 / 2.440 |

Before the lazy-error change, Hybrid takes 9.6–17.2% longer to scan these
inputs than old Split. It is not a several-fold redesign regression. After
that change, scans take 33.1–43.5% less time than old Split and warm point
medians take 7.2–19.2% less time. With no block cache, current point medians
remain 2.1–3.5% above old Split; much of that operation loads and decodes a
whole block and its metadata. These two tables do not establish performance
for sparse, NULL-heavy, or mixed-table inputs.

Current performance still misses the scan CPU target. Each cell below is
**Block V1 / Hybrid current**, with their ratio in parentheses:

| Table / codec | Scan CPU, no block cache (ms) | Scan CPU, warm cache (ms) | Warm point median (us) |
| --- | ---: | ---: | ---: |
| Customer / LZ4 | 0.112 / 0.874 (7.80x) | 0.032 / 0.814 (25.44x) | 0.610 / 2.650 (4.34x) |
| Customer / Zstd-3 | 0.291 / 1.010 (3.47x) | 0.032 / 0.824 (25.75x) | 0.620 / 2.570 (4.15x) |
| Trade / LZ4 | 4.512 / 35.537 (7.88x) | 1.845 / 34.527 (18.71x) | 0.940 / 2.580 (2.74x) |
| Trade / Zstd-3 | 10.810 / 38.284 (3.54x) | 1.847 / 34.465 (18.66x) | 0.850 / 2.440 (2.87x) |

No-cache current point medians are 0.98–1.22x Block V1, but that does not
establish the approximately 1.3x target for cache hits. Very short Customer
scans also have a small denominator; use the absolute times alongside ratios.
Point timings here are wall latency, not the archived CPU/get metric.

Build wall times below use the no-cache run, from builder construction through
`finish`, excluding table open, validation, and cache setup. Reader optimization
does not target building; small differences between Hybrid binaries should
not be attributed to that change. Sizes and block counts are identical for
both Hybrid binaries.

| Table / codec | Build, Old / Hybrid before / current (ms) | Whole SST, Block V1 / Old / Hybrid (bytes) | Blocks, Block V1 / Old / Hybrid |
| --- | ---: | ---: | ---: |
| Customer / LZ4 | 8.553 / 11.279 / 11.357 | 111,615 / 78,559 / 78,276 | 4 / 2 / 2 |
| Customer / Zstd-3 | 8.910 / 12.196 / 12.238 | 80,131 / 63,870 / 63,188 | 4 / 2 / 2 |
| Trade / LZ4 | 319.216 / 354.533 / 350.917 | 3,454,381 / 2,090,885 / 2,089,074 | 111 / 51 / 51 |
| Trade / Zstd-3 | 330.036 / 369.876 / 360.991 | 2,607,129 / 1,798,811 / 1,799,033 | 111 / 51 / 51 |

Code and assembly establish the following causes and limits:

- Both Split revisions gather column values and then reconstruct the complete
  RowV2 header, IDs, offsets, and payload. Block V1 can borrow the stored row.
  This inherited cost explains why removing table navigation does not make
  Split approach Block V1 automatically, especially with warm blocks.
- In the same-harness old binary, `column_value` and `RowV2LayoutBuilder::add`
  are inlined. The Hybrid-before binary calls them per non-NULL value and per
  present field, respectively, adding calls and argument spills. Pure-column
  Hybrid also checks an empty row cursor; it does not parse row records or do
  an actual row/column merge. These are observed extra operations, not a
  separately timed attribution of the entire 9.6–17.2% regression.
- Eager error construction is inherited. The old and Hybrid-before binaries
  have identical 1,836-byte output functions with 24 static error-drop call
  sites; that count is not the number executed per field. Lazy construction
  removes those success-path calls and restores layout-builder inlining.
  The archived `91afc35f` external binary has different inlining and removes
  several such calls already, further limiting cross-harness comparisons.
- Old writing already parses and transposes values and maintains compression
  statistics. Hybrid additionally measures inline row records and scans rows
  at block completion to select columns. It can encode/compress alternative
  layouts. A final pure-column block does not prove only one candidate was
  tried. The current benchmark does not count candidate builds, so their
  individual contribution to the measured build regression is unquantified.

Evidence is under
`/root/.cache/cargo-target/cse-split-columns/bench-baselines/selector/`:
`paired-{old-c17,new-before-reader,new-after-reader}-{none,quick-warm}.log`
and `paired-summary.json`. Saved binaries are `kvengine-old-c17`,
`kvengine-after-selector`, and `kvengine-after-reader`. Run each with
`benchmark_tpce_selector_costs --ignored --nocapture --test-threads=1`,
`CSE_TPCE_BENCH_CACHE=none` or `quick-warm`, and the same `CSE_TPCE_DATA_DIR`
used above. The old worktree's production codecs are unchanged.

Validation: the focused release Split suite passed 73 tests (four manual tests
ignored), and all six paired benchmark invocations passed exact value checks.
`make format` and diff whitespace checks passed. `make clippy` with
`RUSTFLAGS='-Cforce-frame-pointers=yes -Dwarnings'` completed without code
diagnostics; Cargo still reports the pre-existing `nom 2.2.1` dependency
future-incompatibility notice.

### Replacement microbenchmark

For each input shape, the ignored `benchmark_split_sst_formats` test builds a
complete SST for each format from the same 1,024 pre-generated rows. The first
three shapes use mixed eight-byte non-NULL values; short-table rows use one
64-byte value each. The test uses a 64 KiB block target, LZ4, and Crc32c. The
previous Split writer was measured at `c17c6cb83` in an isolated worktree with
the identical benchmark. All four BlockV1 file sizes matched exactly between
the old and current runs. Each duration is the median of five optimized runs
after one warmup. Add includes block rotation; finish includes final encoding
and SST completion. Read tests open
the in-memory SST with no block cache and compare original RowV2 bytes during
128 evenly spaced point gets and a full scan. Each cell gives `BlockV1 / old
Split / current Split`; all times are milliseconds. The two revisions ran
sequentially, so small time differences are not conclusive.

| Input shape | Complete SST bytes | Add (ms) | Finish (ms) |
| --- | ---: | ---: | ---: |
| Ten fixed columns | 97,563 / 86,593 / 86,555 | 0.222 / 2.124 / 2.166 | 0.040 / 0.183 / 0.184 |
| Ten scattered columns from 1,000 IDs | 118,403 / 176,280 / 112,532 | 0.222 / 29.595 / 3.808 | 0.108 / 0.362 / 0.498 |
| Ten values plus 990 explicit NULLs | 372,992 / 86,632 / 86,591 | 1.089 / 95.053 / 65.696 | 0.071 / 8.684 / 8.379 |
| 128 short tables, eight rows each | 16,476 / 11,246 / 12,842 | 0.088 / 0.708 / 0.271 | 0.052 / 0.092 / 0.107 |

| Input shape | 128 point gets (ms) | Full scan (ms) |
| --- | ---: | ---: |
| Ten fixed columns | 1.723 / 1.560 / 1.596 | 0.071 / 0.600 / 0.655 |
| Ten scattered columns from 1,000 IDs | 1.767 / 11.077 / 3.809 | 0.083 / 10.161 / 0.607 |
| Ten values plus 990 explicit NULLs | 0.789 / 6.483 / 7.003 | 0.685 / 14.513 / 17.139 |
| 128 short tables, eight rows each | 1.311 / 1.455 / 1.626 | 0.061 / 0.227 / 0.358 |

In the scattered, omitted-ID fixture, the old Split SST is 48.9% larger than
BlockV1 (176,280 versus 118,403 bytes). This uses different rows and values
from the 1,200-row fixture above, where the measured increase was 32.9%; both
show the same regression. The current Split SST is 5.0% smaller than BlockV1
and 36.2% smaller than old Split (112,532 bytes). Its point gets and scans
are also much faster than old Split. Fixed-column and explicit-NULL file
sizes stay nearly equal to old Split. Adding 990 explicit NULLs to fixed
columns grows old Split by only 39 bytes, but grows BlockV1 by 275,429 bytes
in this fixture. For many short tables, the current Split SST grows from 11,246
to 12,842 bytes, and its scan slows from 0.227 to 0.358 ms, while add is
faster.
Dense scans rebuild RowV2 values while BlockV1 can borrow original bytes;
explicit NULL also requires processing about 1,000 IDs per selected row.

This fixture does not measure peak builder memory, disk/network latency, a
populated block cache, or production workload mix, so it cannot establish
end-to-end QPS or justify changing the format selection policy for deployed
workloads. It does establish material CPU cost against BlockV1, especially
for explicit NULL rows.

When pending RowV2 IDs exactly match the existing sorted columns, the writer
now traverses column statistics in order instead of doing two tree searches
per cell. This is a write-path change only and does not alter the body bytes.

### Hybrid candidate measurements

The earlier ignored `benchmark_split_sst_formats` run below predates the
implicit mixed selector. It compares BlockV1, the then-normal Split writer,
and a test-only Split writer with the referenced-value layout enabled. Each
build uses the same 1,024 pre-encoded rows, a 64 KiB
block target, Crc32c, and either LZ4 or Zstd level 3. The mixed fixture has a
repeated 96-byte value, a repeated short value, one unique 48-byte value, and
ten unique eight-byte values from scattered IDs, missing cells, and explicit
NULLs.
Sizes are complete SST bytes; read timings are medians from optimized builds
with no block cache, so each point get includes block loading and
decompression. Isolated reruns of the mixed fixture agreed closely after
warmup.

| Mixed fixture | Default layouts | Referenced layout | Change |
| --- | ---: | ---: | ---: |
| LZ4 SST bytes | 167,841 | 166,844 | -0.6% |
| LZ4, 128 point gets | 2.44 ms | 3.39 ms | +39% |
| LZ4, full scan | 0.78 ms | 0.82 ms | +5% |
| Zstd3 SST bytes | 159,748 | 148,829 | -6.8% |
| Zstd3, 128 point gets | 7.71 ms | 6.77 ms | -12% |
| Zstd3, full scan | 0.93 ms | 0.91 ms | about -3% |

The referenced layout emitted three blocks rather than the normal writer's
five for this fixture. The normal writer used row-only Hybrid; the test
candidate used row records plus referenced column values. The fixed-column,
scattered-column, explicit-NULL, and short-table fixtures selected the same
column-only Hybrid, row-only Hybrid, column-only Hybrid, and Raw layouts with
and without the test switch, so their SST bytes and read behavior did not
change. Enabling the referenced layout still adds write-side statistics on
those rows; for the explicit-NULL fixture it raised add time from about 90 to
141 ms per 1,024 rows in the optimized run. Leaving the candidate disabled
avoids that extra work.

`benchmark_split_hot_block_row_reads` separately opens one body and measures
RowV2 reconstruction without SST lookup or decompression. It distinguishes
fresh point-read buffers from a reused scan buffer. The cold point-read
penalty on LZ4 is therefore not explained by a single operation: a fresh
iterator parses the Hybrid directory, reconstructs the row, and decompresses
its chosen block. The benchmark does not measure a populated block cache,
peak builder memory, production workload mix, or end-to-end QPS. No EGen
TPC-E flat-file dataset was available for the Hybrid benchmark. The LZ4 result
does not justify enabling the **referenced-value** layout in production.

A subsequent optimized run compares BlockV1 with the current automatic Split
writer on the same 1,024-row mixed repeated/random fixture. Both use 64 KiB
blocks, Crc32c, and the indicated codec. The automatic writer selected four
implicit mixed blocks and one row-only block under both codecs. Times are
medians from this local microbenchmark, not production latency targets.

| Codec | BlockV1 SST | Current Split SST | 128 point gets, BlockV1 / Split | Full scan, BlockV1 / Split |
| --- | ---: | ---: | ---: | ---: |
| LZ4 | 176,421 B | 163,135 B | 29.28 / 40.02 ms | 1.76 / 18.41 ms |
| Zstd3 | 163,971 B | 158,776 B | 63.95 / 67.86 ms | 3.31 / 19.28 ms |

The current automatic Split files are smaller in this fixture, while point
gets and especially scans take more CPU. These measurements make read-speed
work and representative workload tests necessary before treating the size
gain as an end-to-end improvement. They do not isolate the mixed layout from
other current Split encoding and read-path costs. The repeated run above
includes a cursor that advances sequential row-record ends without summing
from the preceding 64-row checkpoint each time; it reduced debug scan time
slightly but did not remove RowV2 reconstruction cost. The median add loops
were 3.71 / 130.95 ms with LZ4 and 11.88 / 143.04 ms with Zstd3 for
BlockV1 / Split; these include block rotation and do not isolate the final
layout selector.

The same fixture was also built with the repository's release profile. The
body bytes and block counts were identical to the debug run; times below are
release medians for BlockV1 / current automatic Split:

| Codec | Add 1,024 rows | 128 point gets | Full scan |
| --- | ---: | ---: | ---: |
| LZ4 | 0.383 / 7.151 ms | 1.517 / 2.409 ms | 0.113 / 0.882 ms |
| Zstd3 | 1.549 / 8.351 ms | 6.250 / 7.130 ms | 0.321 / 1.026 ms |

The release run confirms that this fixture's size saving comes with slower
reads and writes. In particular, the LZ4 scan takes about 7.8 times as long
as BlockV1, and the Zstd3 scan about 3.2 times as long. The format remains
opt-in; these data do not support enabling it for a read-sensitive workload.

## Implementation boundary and design audit

~~~text
SST BuilderImpl -> SplitColumnsBlockBuilder -> block body bytes
SST SsTable    -> SplitColumnsBlockIterator -> SplitColumnsBlockView
BlockWriter owns compression settings, checksum, encryption, and indexes;
the Split finalizer passes its already encoded winning body for framing
~~~

The new choice stays inside the Split writer; the common SST interfaces and
outer block services remain unchanged. The reader view owns wire offsets and
validation, while the iterator owns navigation and materialization lifetime.

| Principle | Status | Evidence and remaining gate |
| --- | --- | --- |
| Open/Closed | Violation by explicit requirement | ID 2 and `SPLT` now mean a different body. Old Split bytes are unsupported; deploy matching readers and writers together. |
| Liskov substitution | Conditional | Both bodies use the same SST iterator and builder contracts, with seek, reverse, old-version, error, and byte-equality tests. The microbenchmark above shows substantial build and scan CPU costs; production workload and cache measurements remain open. |
| Dependency inversion | Pass | Format selection stays at SST construction; the body codec reads no configuration or transport state. |
| Single responsibility | Conditional | The view validates and decodes, and the iterator manages navigation. The 3,000-line builder currently combines statistics, layout selection, and serialization; keep these responsibilities distinct when changing the selector. |
| Interface segregation | Pass | No format-specific method is added to the public SST or iterator interfaces. |
| Law of Demeter | Pass | SST callers use the iterator; wire offsets and tags stay inside the Split view and builder. |
| Composition over inheritance | Pass | The format reuses the shared SST writer, reader, compression, cache, checksum, and old-version sections. |

The deliberate versioning exception is contained to SplitColumnsBlock. A
deployment containing earlier Split SSTs or an earlier Split writer cannot
use this reader safely. BlockV1 remains a separate unchanged body.

## Current Hybrid review: table navigation and live layouts

The production Split writer emits Raw or Hybrid. Hybrid has one selected-column
set: empty gives pure row records, all observed IDs gives pure columns, and a
proper subset gives row and column data in the same block. Selected IDs live
only in the column directory, while other present cells stay in row records.
The decoder merges both sorted sources when both sections exist. A different
referenced-value Hybrid body can be written and read only through its test
switch; its high mode-parameter flag distinguishes it from the implicit mixed
body.

The old per-table-run writer and `table_for_row` lookup are gone. The Split
format entry point, RowV2 parsing, per-column state and value encodings, and
shared SST framing remain. `encode_column_run` is still a helper name, but it
now encodes one block-wide column directory. Raw is a mode inside the new
Split body; it is not a BlockV1 body.

The previous body stored one 36-byte directory entry per contiguous table
run. The replacement keeps the 70-byte header but no table-run directory:
its direct, uncompressed structural saving is `36 * old_run_count` bytes per
otherwise comparable block. One run saves 36 bytes, about 0.055% of a 64 KiB
uncompressed target; ten runs would save 360 bytes, about 0.55%. Neither
number predicts compressed SST bytes. The old point reader searched the
table-run directory for a cold row and cached the selected run for forward
iteration. The new reader uses a block-wide row ordinal, but a column-only
point read still decodes the column directory and visits the block's columns
to reconstruct the row. An isolated read-speed benefit from removing table
navigation has not been measured.

The [replacement microbenchmark](#replacement-microbenchmark) measures the
complete format change, not this directory alone. For ten fixed columns its
LZ4 SST changes from 86,593 to 86,555 bytes, while 128 point gets change
from 1.560 to 1.596 ms; the small timing difference is inconclusive. For
128 short tables with eight rows each, the new mixed-table Raw policy changes
the LZ4 SST from 11,246 to 12,842 bytes and a full scan from 0.227 to 0.358
ms. This policy cost can outweigh the removed directory; the benchmark does
not isolate the directory's contribution.

The streaming size projection still compares complete **uncompressed** Raw,
column-only, and row-only bodies, with a 32-byte minimum transform saving.
At block finalization, the implemented selector builds one additional set of
implicit IDs from positive marginal uncompressed savings, caps total empty
state probes at the number of present RowV2 cells, and compares the complete
candidate and baseline under the configured codec, and reuses the encoded
winner when writing the block. This is a bounded
heuristic, not a per-column compressed optimum. The earlier
[equal-payload benchmark](#equal-payload-average-eight-byte-values) predates
this final comparison: its automatic row-only SST was 21,607 bytes larger
than forced columns with LZ4 and 21,288 bytes larger with Zstd3. That result
demonstrates the limit of the former uncompressed-only decision, but does not
measure this selector. The test-only referenced layout made LZ4 point gets
39% slower in its mixed fixture. The current automatic mixed-fixture run above
shows a size gain but much slower scans; representative point and scan loads,
build CPU, and peak memory still need measurement.

### Forced columns for scattered 10-of-1,000 rows

The ignored
[`benchmark_scattered_sparse_forced_columns`](../../components/kvengine/src/table/sstable/tests/test_split_columns.rs)
uses the exact 1,024-row scattered fixture from
[`benchmark_split_sst_formats`](../../components/kvengine/src/table/sstable/tests/test_split_columns.rs).
Each row contains ten distinct 8-byte values at column IDs selected by a
deterministic dispersed sequence from 1,000 candidate IDs; the other 990 IDs
are absent, not NULL. Pure cell values total 81,920 bytes, and encoded keys
plus wrapped values total 199,680 bytes. All writers use a 64 KiB
uncompressed block target and Crc32c. Each complete SST passes row-by-row
key, version, and value readback; every forced Split block is column-only.

| Codec | BlockV1 SST / blocks | Automatic row-only Split SST / blocks | Forced column-only Split SST / blocks |
| --- | ---: | ---: | ---: |
| LZ4 | 118,403 B / 3 | 112,539 B / 2 | 176,127 B / 7 |
| Zstd3 | 102,515 B / 3 | 106,084 B / 2 | 115,771 B / 7 |

Forced columns increase complete SST bytes over BlockV1 by 48.8% with LZ4
and 12.9% with Zstd3. The extra per-column presence state and directory also
reduce rows per block. The current automatic writer selects two row-only
blocks and no implicit mixed blocks for this sparse fixture under either
codec. These column IDs are deterministically dispersed, not independent
random draws, and a different value-repetition pattern could change which
columns are worth externalizing.

## Local deployment and SQL validation (2026-10-27)

These results cover the pingkaicloud source captured by `70c4ba177`, before
the tidbcloud main merge. They do not validate the later tidbcloud build.

The release binaries were deployed with the topology and component
versions from `scripts/docker-compose`: PD, MinIO, three CSE stores, a compaction
worker, a coprocessor worker, and separate TiDB processes for SYSTEM and a normal
keyspace. This ARM64 host has no container runtime, so the services ran as native
processes. PD and TiDB came from the corresponding ARM64 images; MinIO was built
from the same source release as the compose image. All generated files, service
data, temporary directories, and logs are under
`/root/.cache/cse-deploy-split-20261027`; Cargo artifacts remain under
`/root/.cache/cargo-target/cse-split-columns`.

Each store's live configuration confirmed `block-format = "split-columns-block"`
and `compaction-request-version = 4`. Local compaction fallback was disabled.
Worker logs, successful requests, and the resulting referenced files confirmed
that remote compaction ran. After compaction and again after restarting all nine
services, the target leaders had no L0 files or pending major compaction and their
WRITE_CF files were at L3. Each keyspace had 15 referenced WRITE_CF SST copies
across the three stores, all with the Split format; this count includes replicas.

### SQL coverage and physical layout

Both keyspaces passed all five stages: seed, verification after flush/compaction,
mutation, verification after a second flush/compaction, and verification after a
full service restart. Together these stages executed 696 checks, including
repeated checks of the same behavior. Queries compare complete fields and row
counts, with hashes retained as evidence. Coverage includes point hits/misses,
forward/reverse scans, pagination, secondary indexes, typed values,
transaction commit/rollback and snapshot isolation, updates, deletes,
and adding columns to previously persisted rows. A separate check writes distinct
values under the same database/table/primary key in both keyspaces and verifies
their isolation before and after restart.

After restart, 18 additional historical-read checks passed using
`AS OF TIMESTAMP '2026-10-27 04:42:00'`, within the recorded interval between seed
completion and mutation. Full scans of the typed, wide, and transaction tables
matched their seed contents. Point reads recovered deleted rows and the prior
account balance, while current reads returned the updated state. The table that
underwent DDL was excluded from this historical-query check.

Each keyspace initially held 642 rows across four tables. The wide table used
256 rows with 1,000 non-primary-key fields, all non-NULL. Values came from typed
TPC-E EGen Trade data, expanded across columns; this is a derived wide-table
fixture, not the native TPC-E schema or transaction benchmark. After mutation,
the wide table held 250 rows with 320 SQL NULL fields. The four tables held 629 rows,
plus a separate isolation-marker row.

Decompressing the seed's referenced wide-table SST confirmed 70 Hybrid blocks
per keyspace:
48 mixed blocks, 21 column-only blocks, and one row-only block. They held
218,824 values in the column area and 37,176 values in row records, totaling all
256,000 fields. This verifies actual row/column mixing through SQL and the
deployed storage path. The deployment uses the compose block-size default of
32 KiB; these counts are not the earlier 64 KiB benchmark results.

The schema-evolution fixture also exercised distinct persisted missing and NULL
states. For its added column with default 7, the final current-version block
contained 59 values, 42 explicit NULLs, and 43 missing fields. The old-version
block retained only the original column. SQL NULL does not invariably imply a
stored NULL marker: in this fixture, the nullable column whose default is NULL
used missing-field states for those rows.

### Evidence and limits

Targeted regression binaries rebuilt from the current workspace passed 217
distinct KV tests: 208 SST tests, six format/compaction tests, and three additional
format/configuration tests. The separate 29-test format filter overlaps 26 SST
tests, so those are counted once. Seventeen ignored SST tests were not part of
this run. All ten selected Cloud integration tests passed, covering point reads,
four remote-scan variants, default values, reverse scans, and snapshot handling.

The first remote-scan run failed an existing assertion that every successful IA
read must have a positive measured duration. Its coarse clock can report zero
for reads shorter than a clock tick. The test now checks remote-read counts and
bytes and continues to compare returned values without requiring a nonzero
duration. All four scan variants passed after this test-only correction; the
original failure and isolated reproduction remain in the logs.

`make format` and `git diff --check` passed. The default `make clippy` invocation
emitted an ARM64 warning for the Makefile's experimental `outline-atomics`
compiler option. Re-running the complete target with the command-line override
`make clippy 'RUSTFLAGS=-Cforce-frame-pointers=yes'` removed that warning without
disabling lint checks. It exited successfully with no workspace Clippy lint
diagnostics, but Cargo still reported the existing `procinfo -> nom 2.2.1`
future-incompatibility warning. The repository's warning-free gate is therefore
**not passed**. The old dependency's expression macros need a separate dependency
fix; `logs/clippy.log` and `logs/clippy-native.log` preserve both runs.

The deployment directory contains `cluster.py`, `sql_regression.py`,
`sql_historical_regression.py`, `keyspace_isolation.py`, `storage_check.py`, and
`inspect_sst_format.py`.
`evidence/current-build.json` records source and binary hashes;
`evidence/sql-summary.json` records all ten SQL runs. The `storage-*` directories
retain HTTP responses, current file references, CF classifications, and decoded
block layouts. `seed-hybrid-block-audit.json` and `final-hybrid-block-audit.json`
retain detailed physical-layout checks.

An initial TiKV-3 process exited without a panic, signal, or OOM record; its cause
remains undetermined. It recovered, and the subsequent full restart and data
checks passed. The local launcher now records child exit codes and signals, and
the stores have explicit memory budgets instead of deriving them from the host.
This functional deployment validation does not establish the BlockV1-relative
CPU or latency targets and does not replace a sustained load or failure-injection
test.

## tidbcloud main synchronization validation (2026-10-27)

The tidbcloud branch incorporates `cloud-engine` at `5266be35e1` and the Hybrid
redesign from the pingkaicloud branch. Merge regression checks passed 493 distinct
tests: 456 KV tests, 12 tracker tests, 13 worker tests, 11 Cloud integration tests,
and one resource-metering integration test. The KV filters executed 488 tests
with 32 repeats; 17 manual benchmarks remained ignored. Coverage includes Blob
size metadata for both formats, streamed compaction, failed-upload cleanup,
disabled-cache reads, remote compaction, point reads, scans, and snapshots.

Formatting passed. The complete Clippy target exited successfully with no
workspace lint diagnostics; the existing `nom 2.2.1` future-incompatibility
warning still leaves the warning-free gate unmet. Logs and the deduplicated test
inventory are under `/root/.cache/cse-sync-split-20261027/tidb-validation`.
The SQL deployment and performance measurements above retain their original
pingkaicloud provenance.
