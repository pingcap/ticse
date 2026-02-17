# Performance Analysis — cloud-storage-engine

**Date:** 2026-02-17
**Toolchain:** nightly-2026-02-17 (rustc 1.95.0-nightly)
**Branch:** cloud-engine

## Overview

This analysis identifies potential low-performance areas across the codebase, organized
into four categories. Each category has a dedicated report with file:line citations.

**Total issues found: 50+**
- Critical: 4
- High: 14
- Medium: 20+
- Low: 10+

## Reports

| # | Report | Status | Issues |
|---|--------|--------|--------|
| 1 | [Read/Write Hot Paths](./01-read-write-hot-paths.md) | Done | 16 |
| 2 | [DFS / S3 Layer](./02-dfs-s3-layer.md) | Done | 13 |
| 3 | [Lock Contention](./03-lock-contention.md) | Done | 13 |
| 4 | [Memory Allocation](./04-memory-allocation.md) | Done | 14 |
| 5 | [Top 10 Fixes](./05-top-10-fixes.md) | Done | 10 |

## Top 10 Highest-Impact Fixes (Quick Reference)

| # | Fix | Impact | Effort |
|---|-----|--------|--------|
| 1 | Replace `Shard::data` RwLock with `ArcSwap` | Eliminates lock on every read | Low |
| 2 | Increase S3 runtime threads (2 -> CPU count) | Unblocks parallel S3 I/O | Trivial |
| 3 | Replace `SeqCst` with `Acquire`/`Release` in skip list | Removes memory fences on ARM | Low |
| 4 | Add IA segment prefetching for sequential scans | Hides S3 latency | Medium |
| 5 | Fix OverlaidFs double-GET | Halves base-layer read latency | Trivial |
| 6 | Replace `RegionReadProgressRegistry` with DashMap | Removes global lock | Low |
| 7 | Wrap `encryption_key` in `Arc` | Removes 25+ clones in read path | Low |
| 8 | Pre-size `SkIterator` buffers | Removes first-use alloc per scan | Trivial |
| 9 | Add jitter + max cap to S3 retry | Prevents thundering herd | Trivial |
| 10 | Per-thread `get_hint` instead of Mutex | Removes lock per point-get | Low |
