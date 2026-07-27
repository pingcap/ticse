## Features Documentation

This directory contains documentation for various features such as **Native Backup and Restore**.

The purpose of these documents is to provide an **INDEX** of codes associated with these features. As sections of CSE codes are organized by modules (e.g. [`rfstore`](https://github.com/tidbcloud/cloud-storage-engine/tree/cloud-engine/components/rfstore)), it can be challenging to read codes of a feature as they would be distributed across different modules.

These documents aim to address this issue to some extent.

However, it should be noted that documents tend to become outdated as we, the developers, are not fond of writing them. Therefore, these documents only maintain an index of **CRITICAL** code path at the **MODULE** level. This enables us to minimize the effort required to maintain documentation over time while still ensuring that essential information is captured.

Finally, code reviewers should ensure to update these documents so the index remains current. This is the last measure to keep them up to date.

## Block Cache Entry Pinning

By default, `kvengine` pins returned data, index, and filter cache entries while readers hold them. This prevents duplicate loads but makes the configured cache capacity a soft limit. Set `kvengine.block-cache-strict-capacity-limit` to `true` to enforce a strict limit; readers can still use retained data safely, but its cache mapping may be evicted and loaded again. Cache-neutral reads reuse hits without admitting misses.

Critical code paths:

- [`components/kvengine/src/table/sstable/`](../../components/kvengine/src/table/sstable/) implements block-cache entry ownership, loading, and SST iterator lifetime handling.
- [`components/kvengine/src/table/txn_file.rs`](../../components/kvengine/src/table/txn_file.rs) retains block handles for TxnChunk iterators.
- [`components/kvengine/src/config.rs`](../../components/kvengine/src/config.rs) and [`components/kvengine/src/engine.rs`](../../components/kvengine/src/engine.rs) define and apply the capacity mode.
