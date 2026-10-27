# Split column ordering experiments

Measured on 2026-10-19. These are two different questions: the physical order
of *columns* in one block, and the order of *values within one column*. The
current Split writer orders columns by ID, keeps ordinary values in row order,
and sorts only distinct dictionary values.

## Column order in valid TPC-E SSTs

The ignored `benchmark_tpce_split_column_id_order` test in
[`tpce_benchmark.rs`](../../components/kvengine/src/table/sstable/tests/tpce_benchmark.rs)
used EGen 1.14.0 Customer and Trade flat files, the first 1,000 rows of each,
one table per SST, a 64 KiB soft block target, CRC32C, and the production Split
writer with no compression, LZ4, or Zstd level 3. It constructed four valid
SSTs per table: original ID assignment, reversed assignment, fields grouped
by value type, and one deterministic shuffle. Every file was read back and
compared with its input RowV2 values. Each assignment used the same keys,
field values, and set of IDs, but assigned different IDs to fields. This
changes the logical column names as well as their physical order. It is a
controlled *proxy* for column order, not a payload-only reorder of an otherwise
identical SST; the current wire format cannot express the latter.
Inspection of every decoded block header showed column-only Hybrid in all
variants and codecs: two blocks for Customer and one for Trade.

| Table, 1,000 rows | Column assignment | No compression SST B | LZ4 SST B | Zstd3 SST B | Blocks |
| --- | --- | ---: | ---: | ---: | ---: |
| Customer | Original | 129,511 | 78,497 | 63,836 | 2 |
| Customer | Reverse | 129,511 | 77,884 | 63,163 | 2 |
| Customer | Group by type | 129,511 | 78,372 | 63,617 | 2 |
| Customer | Deterministic shuffle | 129,511 | 76,726 | 62,779 | 2 |
| Trade | Original | 59,005 | 36,322 | 31,577 | 1 |
| Trade | Reverse | 59,005 | 36,358 | 31,631 | 1 |
| Trade | Group by type | 59,005 | 36,236 | 31,478 | 1 |
| Trade | Deterministic shuffle | 59,005 | 36,249 | 31,517 | 1 |

The no-compression bytes and block counts match across all assignments. The
best sampled Customer assignment is 2.26% smaller with LZ4 and 1.66% smaller
with Zstd3 than the original; the best sampled Trade assignment is only 0.24%
and 0.31% smaller. Reverse order helps Customer but hurts Trade. Grouping by
value type does not win consistently. One favorable shuffle does not establish
that randomizing columns is a useful policy. These measurements do not price
the extra directory offsets that an implementation would need to reorder
physical payloads while preserving logical IDs.

Run the full SST comparison with:

~~~sh
CARGO_TARGET_DIR=/root/.cache/cargo-target/cse-split-columns \
CSE_TPCE_DATA_DIR=/path/to/egen-flat-files \
cargo test -p kvengine --lib benchmark_tpce_split_column_id_order \
  --features testexport -- --ignored --nocapture
~~~

## Value order within one column

[`bench_split_column_value_order.py`](../../scripts/bench_split_column_value_order.py)
compares the current row-ordered value stream with a hypothetical lexically
sorted stream plus a row-to-sorted-position map. It also compares the current
shape of a sorted distinct-value dictionary with a row-order dictionary ID
stream. Fixed-width values use byte planes; variable-width values use the
current length/checkpoint arrangement; mixed state includes the same two
bitmaps and 64-row value-rank checkpoints in every alternative. The map uses
the smallest 1-, 2-, or 4-byte ordinal width and byte planes. Each case has at
most 1,024 rows and one candidate region is under 64 KiB. System
`LZ4_compress_default` 1.9.3 and `ZSTD_compress` 1.5.5 level 3 compressed each
complete *single-column candidate region*. The synthetic seed is `0xC5E6245`.
The TPC-E cases read selected fields from EGen Customer and Trade flat files.

| Value shape | LZ4 row / sorted+map B | Zstd3 row / sorted+map B | Observation |
| --- | ---: | ---: | --- |
| Already lexically sorted text | 169 / 169 | 146 / 146 | No map is needed when order is unchanged. |
| Increasing little-endian `u64` | 319 / 1,397 | 294 / 1,372 | Byte-lexical sorting destroys useful row-order byte-plane runs. |
| Shuffled unique `u64` | 1,850 / 2,889 | 1,524 / 2,599 | The ordinal map costs more than the new matches save. |
| 16 random values, shuffled across rows | 16,440 / 3,165 | 14,532 / 2,122 | Sorting helps, but a 16-entry dictionary is still smaller: 1,323 / 964 B. |
| 256 values in a repeated row-order period | 4,214 / 13,636 | 4,158 / 16,625 | Sorting breaks a strong row-order repetition; dictionary also loses. |
| Unique random 32-byte values | 32,898 / 34,502 | 32,778 / 34,140 | No compressible structure repays the map. |
| Shuffled strings from 16 common-prefix families | 3,631 / 2,189 | 1,751 / 1,792 | LZ4 gains 39.7%; Zstd grows 2.3%. |
| 10% values, rest absent | 1,961 / 2,071 | 1,957 / 2,067 | Mapping the few values still loses. |
| 10% values, rest explicit NULL | 2,066 / 2,176 | 2,074 / 2,183 | Same conclusion, with NULL presence preserved. |
| TPC-E Customer last name | 7,250 / 8,988 | 4,870 / 6,556 | Row order wins. |
| TPC-E Customer email | 10,440 / 11,880 | 7,587 / 9,289 | Row order wins. |
| TPC-E Customer nullable extension field | 434 / 470 | 322 / 380 | 946 explicit NULLs; row order wins. |
| TPC-E Trade symbol | 4,411 / 4,970 | 2,822 / 3,495 | Row order wins. |
| TPC-E Trade execution name | 9,832 / 10,206 | 6,785 / 7,701 | Row order wins. |

### The 16-value case against row storage

The single-column candidate sizes above cannot be compared directly with a
row-store SST: they omit keys, RowV2 records, block framing, and the SST index.
On 2026-10-20, the ignored
[`benchmark_split_sst_formats`](../../components/kvengine/src/table/sstable/tests/test_split_columns.rs)
test used the *same 1,024 value bytes* as the `random_repeat_16` probe. It put
each 16-byte value in column ID 1 of a RowV2 record, with 1,024 ordered keys in
one table, version 1, a 64 KiB block target, and CRC32C. All three wrote one
data block. The default Split writer selected column-only Hybrid with Dictionary
value encoding. A test-only switch also forced the same Split input into row-only
Hybrid. The test checks each block layout and reads every row back.

| Complete SST | BlockV1 row storage | Split row-only Hybrid | Split dictionary column | Column saving vs Split row-only |
| --- | ---: | ---: | ---: | ---: |
| LZ4 | 14,588 B | 8,369 B | 5,485 B | 34.5% |
| Zstd3 | 7,937 B | 5,255 B | 4,661 B | 11.3% |

The default Split column layout is also 62.4% smaller under LZ4 and 41.3%
smaller under Zstd3 than BlockV1. These are size measurements for this one
synthetic shape, not a general rule for all low-cardinality columns.

The hypothetical value-sorted stream with a row map has no full-SST writer or
reader and is not part of this comparison. The 3,165 B LZ4 and 2,122 B Zstd3
figures above are single-column candidate bytes, so they must not be compared
directly with the SST sizes in this table.

To reproduce the exact input, concatenate the generated probe values and pass
the resulting file to the SST benchmark:

~~~sh
python3 - <<'PY'
import runpy
from pathlib import Path
for name, values, _ in runpy.run_path('scripts/bench_split_column_value_order.py')['generated_cases']():
    if name == 'random_repeat_16':
        Path('/root/.cache/cse-repeat16-values.bin').write_bytes(b''.join(values))
        break
PY
CARGO_TARGET_DIR=/root/.cache/cargo-target/cse-split-columns \
CSE_SPLIT_BENCH_CASE=random-repeat-16-single-column \
CSE_SPLIT_BENCH_REPEAT16_VALUES=/root/.cache/cse-repeat16-values.bin \
cargo test -p kvengine --lib benchmark_split_sst_formats \
  --features testexport -- --ignored --nocapture
~~~

For a constant value, sorting has no effect. The probe encodes it as a regular
value stream; the production Constant encoding stores it more compactly.
Dictionary entries are already sorted by the current writer, but sorting
distinct entries does not guarantee a smaller *complete* dictionary because
the row-order index stream changes with the assigned dictionary IDs. In the
periodic 256-value case the sorted dictionary is 4,900 B with LZ4 and 4,889 B
with Zstd3, both larger than the unsorted row-order value stream.
For TPC-E Customer email, sorting dictionary entries reduces that dictionary
candidate from 13,386 to 13,071 B under LZ4 and from 10,962 to 10,709 B under
Zstd3, but the row-order value stream is smaller still: 10,440 and 7,587 B.
The Trade symbol candidate shows why an uncompressed selector can be misled:
its dictionary region is 5,420 B before compression versus 6,477 B for the
row-order region, but after LZ4 it is 5,198 versus 4,411 B, and after Zstd3
it is 4,003 versus 2,822 B. This is a single-column result; shared full-block
matches can change the comparison.

Run the candidate-region comparison with:

~~~sh
python3 scripts/bench_split_column_value_order.py \
  --tpce-data-dir /path/to/egen-flat-files
~~~

The single-column experiment is **not a valid Split block or SST**. It omits
keys, directory, row records, block framing, index, block rotation, and the
production selector. The hypothetical sorted-value layout has no reader, so
its point-read and scan times were not measured. This is evidence about codec
response to candidate bytes, not a shipping decision. A production choice
must compare complete encoded blocks, include the required mapping and
directory, and pass read-speed and write-cost gates.

## Design conclusion

Keep ordinary column values in row order by default. Preserve the current
sorted distinct-value dictionary as one candidate, and evaluate explicit
prefix/restart encoding separately. Value sorting with a row map is justified
only by a measured positive *whole-block* compressed-byte gain that also pays
its read and write costs. Do not add a fixed column-order or value-sort rule
based on density, distinct count, common-prefix length, or codec name alone.
Physical reordering of columns needs an ID-ordered directory with explicit
payload offsets; the small and workload-dependent gains observed here do not
yet justify that wire and read-path cost.
