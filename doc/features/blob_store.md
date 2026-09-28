# Blob Store

## Background

When compacting an LSM tree, data entries need to be read from persistent storage, reorganized, and then written back to persistent storage. As a result, the same entry may be written multiple times, leading to a problem known as write amplification. To address this issue, in certain scenarios, it is beneficial to store larger values in a separate location that is infrequently modified. During compaction, only keys and references to the values are reorganized, significantly reducing write amplification. Additionally, using a blob store can reduce the need for read I/O in certain scenarios where only the key needs to be read, such as the data load phase during compaction. Based on these facts, blob store has been implemented.

## Overview

Please refer to [`blobtable.rs`](../../components/kvengine/src/table/blobtable/blobtable.rs) for more details about data serialization.

Some facts:

* Blob tables are not associated with any layers; a blob table can be referenced by multiple SSTs from different layers simultaneously.
* A blob table can be referenced by two shards simultaneously after a split.
* Blob table do not organize data in blocks. Checksum and compression are performed at the granularity of a single blob.

## Writing to the Blob Store

In Memtable and L0, we do not differentiate between values of different sizes. The blob store is only enabled when entries are written into L1+ SSTs by a compaction (L0, L1+ or major compaction), after the following conditions are checked:

1. Whether the blob store feature is enabled for the keyspace.
2. Whether the size of the values that qualify for the blob store reaches `BlobTableBuilderOptions::target_blob_table_size` (to avoid generating too many small blob tables during a single compaction). Flush and compaction record it in each WRITE_CF SST as the `blob_eligible_inline_size` property: the uncompressed bytes of inline values of at least `min_blob_size`, counting every version. Compressed file sizes would hide compressible large values, and a KV-size estimate would net small values against large ones. Tables without the property, built by older versions, fall back to that KV-size estimate.

If both conditions are met, blob store is enabled. Once blob store is enabled, if the value's `val.value_len() >= BlobTableBuilderOptions::min_blob_size`, the value is added to the blob table, and a `BlobRef` is returned. This `BlobRef` is then written to the SST for on-demand reading. When a blob table exceeds `BlobTableBuilderOptions::max_blob_table_size`, the current blob table is finalized and rotated to the next empty blob table.

An L0 table containing only WRITE_CF data can be moved down to L1 without being rewritten. When the table holds enough large values to build a blob table, it is compacted instead, otherwise its values would stay inline.

An output SST is rotated when its size plus the size of the blobs it references exceeds the target table size, so each SST covers a bounded amount of logical data. Region split keys and buckets are sampled at SST boundaries. An SST keeps all versions of a key, but a blob table can rotate between them, because a key may retain any number of large versions and a blob table must stay below 4GiB.

## Enabling Blob Storage

Enable blob storage for a keyspace only after every TiKV node runs a version that installs blob tables created by L1+ compactions, and do not roll back below that version while it is enabled. Older versions install them only for L0 compactions, so an older replica applying an L1+ compaction that separated values would reference blob tables it never loaded. Older remote compactors ignore the request to separate values in L1+ compactions, so they are safe.

## Reading Blob

During a point-get operation, if the value read from the SST is a `BlobRef`, the corresponding blob table is accessed for reading.

During iteration, you can choose to dereference the blob or not. If dereferencing is selected, the target data segment is checked firstly in the blob_prefetcher. If it is not present, the data starting from the target data segment is loaded from the file into the blob_prefetcher, and then the target segment data is decompressed.

## GC Blob

Each SST has a property called `in_use_total_blob_size` that records the stored (compressed) length of the blobs referenced by that SST, and a property called `blob_refs` that breaks it down per blob table: the number of referenced blobs and their stored length for each blob table ID. Additionally, each shard keeps track of all referenced blob tables, whose footers record their stored blob size. The difference is the blob garbage:

$$Garbage = \sum_{}^{all\space blob\space tables}{StoredBlobSizeInShardRange} - \sum_{}^{all\space ssts}{InUseTotalBlobSize}$$

Blob garbage is reclaimed only by a major compaction, which rewrites every SST and blob table of the shard. So whenever the shard's state changes and `refresh_compaction_priority()` is called, the garbage is weighed against that rewrite. A major compaction is triggered when both hold:

$$Garbage \ge BlobGcMinGarbageSize \quad and \quad \frac{Garbage}{\sum{SstSize} + \sum{StoredBlobSizeInShardRange}} \ge BlobGcGarbageRatio$$

A ratio on blob bytes alone would let a single small blob table pull a rewrite of a shard whose data is mostly inline. The priority score is the garbage ratio, so blob GC never outranks a size-triggered compaction.

After a split, both children keep the SSTs and blob tables crossing the split key, but each references only its own part of them. So only the part of a blob table within the shard range is counted, and, like the shard size statistics, half of the size and of the referenced blob size of an SST crossing the shard boundary.

The major compaction combines all persisted SST files based on column families into the lowest level. At the same time, all blobs are reorganized by reading them from the original blob tables and writing them into the new blob tables.

If the blob store is disabled for the keyspace while a shard still has blob tables, a major compaction is scheduled as well. It inlines the referenced values and drops the blob tables.

## Storage Class

Blob tables follow the shard's storage class like L1+ WRITE_CF SSTs. In an IA shard only their table meta is kept locally and blobs are read on demand, which matters because blob tables hold most of the bytes of a blob-enabled shard. A storage class change reloads the existing blob tables together with the SSTs.

Under automatic transition rules, a blob table moves to IA by the age of its `max_ts` property, the largest version of the values it stores. A blob table built by major compaction takes the `max_ts` of the newest value copied into it, so like an SST it stays local while any of its values is recent.

## Others

We also explored the option that enabling the blob store when flushing the memtable to L0. However, due to the smaller size of the data set at this stage, it easily leads to the generation of very small blob tables, which is not conducive to efficient resource utilization and meta data management. Therefore, we later adopted the approach of enabling the blob store during L0 compaction to L1.
