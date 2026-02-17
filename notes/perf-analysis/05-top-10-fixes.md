# 5. Top 10 Highest-Impact Fixes

Prioritized by impact-to-effort ratio. Each fix is cross-referenced to its detailed
analysis in the corresponding report.

---

## 1. Replace `Shard::data` RwLock with `ArcSwap`

**Report:** [Lock Contention #3.1](./03-lock-contention.md#31-shardget_data--rwlock--clone-on-every-access)

| Impact | Effort | Category |
|--------|--------|----------|
| Eliminates lock on every read | Low | Lock Contention |

**Current:** `get_data()` acquires `RwLock<ShardData>` and deep-clones `ShardData` on
every call. Called 40+ times across compaction, flush, and read paths.

**After:** `ArcSwap<ShardData>` gives lock-free reads (just an Arc load). Writers
atomically swap in a new snapshot. No clone needed for readers.

```rust
// Before
pub(crate) data: RwLock<ShardData>,
pub(crate) fn get_data(&self) -> ShardData {
    self.data.read().unwrap().clone()
}

// After
pub(crate) data: arc_swap::ArcSwap<ShardData>,
pub(crate) fn get_data(&self) -> arc_swap::Guard<Arc<ShardData>> {
    self.data.load()
}
```

---

## 2. Increase S3 Runtime Threads (2 → CPU count)

**Report:** [DFS/S3 #2.1](./02-dfs-s3-layer.md#21-s3fs-runtime-has-only-2-worker-threads)

| Impact | Effort | Category |
|--------|--------|----------|
| Unblocks parallel S3 I/O | Trivial | S3 Layer |

**Current:** `tokio::runtime::Builder::new_multi_thread().worker_threads(2)` — all S3
GET/PUT/DELETE/LIST/COPY share 2 threads.

**After:** Scale to available CPUs:
```rust
.worker_threads(std::thread::available_parallelism().map(|p| p.get().max(4)).unwrap_or(4))
```

---

## 3. Replace `SeqCst` with `Acquire`/`Release` in Skip List

**Report:** [Lock Contention #3.10](./03-lock-contention.md#310-seqcst-ordering-everywhere-in-skip-list),
[Read/Write #1.1](./01-read-write-hot-paths.md#11-seqcst-atomic-ordering-everywhere-in-skip-list)

| Impact | Effort | Category |
|--------|--------|----------|
| Removes memory fences on ARM | Low | Atomic Ordering |

**Current:** Every skip-list read/write uses `SeqCst`, emitting full `dmb ish` barriers
on ARM.

**After:** Use `Acquire` for loads, `Release` for stores, `AcqRel` for CAS, `Relaxed`
for the RNG seed and arena stats. On ARM this replaces `dmb ish` with cheaper
`ldar`/`stlr`.

---

## 4. Add Jitter + Max Cap to S3 Retry

**Report:** [DFS/S3 #2.2](./02-dfs-s3-layer.md#22-exponential-backoff-without-jitter-thundering-herd)

| Impact | Effort | Category |
|--------|--------|----------|
| Prevents thundering herd | Trivial | S3 Layer |

**Current:** `2^retry * base_interval` — deterministic, synchronized retries.

**After:**
```rust
let base = 2u32.pow(retry_cnt) * base_interval;
let jitter = rand::thread_rng().gen_range(0..=base / 2);
let sleep = (base + jitter).min(MAX_RETRY_SLEEP);
```

---

## 5. Per-Thread `get_hint` Instead of Mutex

**Report:** [Lock Contention #3.2](./03-lock-contention.md#32-mutex-on-get_hint-in-point-get-hot-path),
[Read/Write #1.2](./01-read-write-hot-paths.md#12-mutex-on-get_hint-in-the-point-get-hot-path)

| Impact | Effort | Category |
|--------|--------|----------|
| Removes lock per point-get | Low | Lock Contention |

**Current:** `Mutex<Hint>` acquired on every point-get for CF 0 memtable.

**After:** Use `thread_local!` storage or pass `Hint` as a caller-owned parameter.

---

## 6. Wrap `encryption_key` in `Arc`

**Report:** [Memory Allocation #4.3](./04-memory-allocation.md#43-encryption_keyclone-25-times-in-read-path),
[Read/Write #1.5](./01-read-write-hot-paths.md#15-excessive-encryption_keyclone-25-times-in-read-path)

| Impact | Effort | Category |
|--------|--------|----------|
| Removes 25+ clones in read path | Low | Memory Allocation |

**Current:** `encryption_key.clone()` at 25 call sites — heap allocation if key is
heap-allocated.

**After:** `Arc<EncryptionKey>` — clone is a ref-count bump (single atomic increment).

---

## 7. Hoist Buffers Out of `contains_in_older_table`

**Report:** [Memory Allocation #4.1](./04-memory-allocation.md#41-vecnew-allocations-per-delete-in-contains_in_older_table),
[Read/Write #1.3](./01-read-write-hot-paths.md#13-vecnew-allocations-per-delete-in-contains_in_older_table)

| Impact | Effort | Category |
|--------|--------|----------|
| Removes 3+ allocs per delete | Trivial | Memory Allocation |

**Current:** 3+ `vec![]` allocations per call, called for every delete in a write batch.

**After:** Pass a reusable buffer from the caller; hoist `outer_val_owner` outside the
loop.

---

## 8. Replace CDC/resolved_ts `store_meta` Mutex with DashMap

**Report:** [Lock Contention #3.3](./03-lock-contention.md#33-cdc-store_meta--global-mutex-serializing-all-cdc-operations),
[Lock Contention #3.4](./03-lock-contention.md#34-resolved_ts-store_meta--same-pattern-different-component)

| Impact | Effort | Category |
|--------|--------|----------|
| Removes global lock on region metadata | Low | Lock Contention |

**Current:** `Arc<Mutex<S>>` serializes all CDC and resolved_ts operations behind one
lock.

**After:** `DashMap` for per-region granularity, or `parking_lot::RwLock` for mostly-
read workloads.

---

## 9. Enum Dispatch for Iterator Inner Loop

**Report:** [Memory Allocation #4.4](./04-memory-allocation.md#44-boxdyn-iterator-virtual-dispatch-in-scan-inner-loop),
[Read/Write #1.6](./01-read-write-hot-paths.md#16-boxdyn-iterator-virtual-dispatch-in-scan-inner-loop)

| Impact | Effort | Category |
|--------|--------|----------|
| Eliminates vtable dispatch in scan loop | Medium | Memory / Dispatch |

**Current:** `Box<dyn table::Iterator>` — every `next()`, `seek()`, `key()`, `value()`
goes through vtable indirection.

**After:** Enum with variants for MergeIterator, ConcatIterator, SkipListIterator.
Compiler can inline and optimize the hot path.

---

## 10. Fix Cache-Line False Sharing on Shard Atomics

**Report:** [Lock Contention #3.9](./03-lock-contention.md#39-cache-line-false-sharing-on-adjacent-atomicu64-fields)

| Impact | Effort | Category |
|--------|--------|----------|
| Reduces cross-core cache invalidation | Trivial | Lock Contention |

**Current:** 16+ `AtomicU64` fields packed consecutively — ~8 per cache line. Threads
updating different fields cause false-sharing bouncing.

**After:** Add `#[repr(align(64))]` padding between hot atomics, or group by update
frequency.
