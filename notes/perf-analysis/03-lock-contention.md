# 3. Lock Contention — Performance Analysis

## CRITICAL

### 3.1 `Shard::get_data()` — RwLock + Clone on Every Access

**File:** `components/kvengine/src/shard.rs:2020-2021`

```rust
pub(crate) fn get_data(&self) -> ShardData {
    self.data.read().unwrap().clone()
}
```

Called from **40+ hot-path locations** (compaction, flush, reads, state checks at lines
571, 652, 684, 785, 903, 914, 924, 929, 934, 939, 944, 961, 993, 997, 1001, 1005,
1025, 1095, 1752, 1758, 1764, 1770, 2077, 2102, 2118, 2122, 2127, 2159, 2182, 2186,
2195, 2222, ...).

Every call:
1. Acquires the RwLock (serializes even concurrent readers vs writers)
2. **Deep-clones** the entire `ShardData` structure (memtable lists, level metadata, etc.)
3. Releases the lock

This is the single biggest contention point in the engine. Compaction, flush, and read
paths all compete for this lock.

**Fix:** Replace `RwLock<ShardData>` with `ArcSwap<ShardData>`:
- Reads become lock-free (`arc_swap::Guard` load)
- Writers atomically swap in a new `Arc<ShardData>`
- No clone needed on reads — just an Arc ref-count bump

---

### 3.2 `Mutex` on `get_hint` in Point-Get Hot Path

**File:** `components/kvengine/src/read.rs:378, 668`

```rust
get_hint: Mutex<Hint>,                         // field definition

let mut hint = self.get_hint.lock().unwrap();   // per point-get
tbl.get_with_hint(inner_key, version, &mut hint, out_val_owner)
```

Acquired on **every point get** for the first memtable + CF 0 (the write CF — the
hottest path). `Hint` is only 240 bytes. All concurrent point-gets serialize here.

**Fix:** Use thread-local `Hint` or pass as a parameter from the caller.

---

### 3.3 CDC `store_meta` — Global Mutex Serializing All CDC Operations

**File:** `components/cdc/src/endpoint.rs:425, 467, 1440`

```rust
store_meta: Arc<StdMutex<S>>,
```

All CDC operations requiring store metadata (region tracking, metadata queries)
serialize behind a single standard-library Mutex. CDC is a high-throughput path
processing change events for all regions.

**Fix:** Replace with `DashMap` for per-region metadata, or use `parking_lot::RwLock`.

---

### 3.4 `resolved_ts` `store_meta` — Same Pattern, Different Component

**File:** `components/resolved_ts/src/endpoint.rs:370, 648`

```rust
store_meta: Arc<Mutex<S>>,
```

The resolved_ts endpoint computes safe timestamps for all regions continuously. Each
region's read-progress calculation requires `store_meta` access, serializing all
concurrent region updates behind one Mutex.

**Fix:** Per-region locks or `DashMap` for region-level granularity.

---

## HIGH

### 3.5 `RwLock<ShardPendingOperations>` — Reader/Writer Contention

**File:** `components/kvengine/src/shard.rs:117`

```rust
pub(crate) pending_ops: RwLock<ShardPendingOperations>,
```

Accessed at 30+ sites: read-locked for `get_storage_class_spec()` (line 2093),
`storage_class_spec_equals()` (line 2098), and compaction checks; write-locked during
`merge_del_prefix()` (line 736), config changes, and `refresh_compaction_priority()`.

The `refresh_compaction_priority()` function (lines 1095-1254) acquires multiple
sequential write locks on `compaction_priority` while holding a read lock on
`pending_ops`, creating lock-ordering risk and reader starvation.

**Fix:** Split into independent atomic fields for each sub-structure
(`storage_class_spec`, `del_prefixes`, `truncate_ts`, etc.), or use `ArcSwap`.

---

### 3.6 `RwLock<Option<CompactionPriority>>` — Sequential Writes

**File:** `components/kvengine/src/shard.rs:152`

```rust
pub(crate) compaction_priority: RwLock<Option<CompactionPriority>>,
```

In `refresh_compaction_priority()`, multiple early-return branches each acquire and
release this write lock:

```rust
*self.compaction_priority.write().unwrap() = Some(l0_to_columnar);   // 1100
*self.compaction_priority.write().unwrap() = Some(DestroyRange);     // 1106
*self.compaction_priority.write().unwrap() = Some(TruncateTs);       // 1109
*self.compaction_priority.write().unwrap() = Some(TrimOverBound);    // 1112
```

Each branch acquires/releases the lock separately, creating unnecessary lock churn.

**Fix:** Compute the priority first, then write once. Or use an `AtomicU8` encoding
the enum variant (CompactionPriority has few variants).

---

### 3.7 Mutex on `remote_compactors` List

**File:** `components/kvengine/src/compaction.rs:185, 206, 223, 233`

```rust
let mut remote_compactors = self.remote_compactors.lock().unwrap();
```

`get_remote_compactor()` is called before every remote compaction decision. Multiple
shards competing for compactor selection serialize through this Mutex.

**Fix:** Use atomic round-robin index with lock-free read of a `Vec` behind `ArcSwap`.

---

## MEDIUM

### 3.8 File Lock Hash Slots — 1024 May Be Insufficient

**File:** `components/kvengine/src/engine.rs:81, 1188-1190`

```rust
const FILE_LOCK_SLOTS: usize = 1024;

pub fn lock_file(&self, file_id: u64) -> MutexGuard<'_, ()> {
    let idx = file_id as usize % FILE_LOCK_SLOTS;
    self.file_locks[idx].lock().unwrap()
}
```

With 1024 slots and potentially millions of file operations, hash collisions are likely.
Used during `prepare_change_set` (prepare.rs:882, 902, 925, 948) for concurrent file
preparation.

**Fix:** Increase to 8192+ slots, or use `DashMap` with per-file locks.

---

### 3.9 Cache-Line False Sharing on Adjacent AtomicU64 Fields

**File:** `components/kvengine/src/shard.rs:121-150`

```rust
pub(crate) base_version: AtomicU64,              // 121
pub(crate) estimated_size: AtomicU64,             // 123
pub(crate) estimated_entries: AtomicU64,          // 124
pub(crate) max_ts: AtomicU64,                     // 125
pub(crate) estimated_kv_size: AtomicU64,          // 126
pub(crate) estimated_ia_kv_size: AtomicU64,       // 127
pub(crate) estimated_columnar_size: AtomicU64,    // 128
pub(crate) estimated_columnar_kv_size: AtomicU64, // 129
pub(crate) sst_max_ts: AtomicU64,                 // 131
...
pub(crate) write_sequence: AtomicU64,             // 150
```

16+ `AtomicU64` fields packed consecutively. On a 64-byte cache line, ~8 atomics share
one line. Threads updating different fields (e.g., `write_sequence` vs `max_ts`) cause
false-sharing cache-line bouncing across cores.

**Fix:** Add `#[repr(align(64))]` padding between hot atomics, or group by update
frequency (write-hot vs read-mostly).

---

### 3.10 `SeqCst` Ordering Everywhere in Skip List

**File:** `components/kvengine/src/table/memtable/skl.rs`, `arena.rs`

```rust
fn get_next_off(&self, h: usize) -> ArenaAddr {
    ArenaAddr(self.tower[h].load(SeqCst))          // per lookup step
}
fn cas_next_off(&self, h: usize, current: ArenaAddr, new: ArenaAddr) -> bool {
    self.tower[h].compare_exchange(current.0, new.0, SeqCst, SeqCst)
}
fn next_rand(&self) -> u32 {
    let mut x = self.rnd_x.load(SeqCst);           // per insert
    self.rnd_x.store(x, SeqCst);
}
```

`SeqCst` emits full memory barriers on all architectures. Since writes are single-
threaded (comment at skl.rs:351), most can be relaxed:
- Tower traversal reads → `Acquire`
- CAS on insert → `AcqRel`
- Random seed → `Relaxed`
- Arena allocation → `Relaxed` load + `Release` store

On **ARM (aarch64)**, `SeqCst` emits `dmb ish` which is significantly more expensive
than `Acquire`/`Release` (`ldar`/`stlr`).

**Fix:** Replace with appropriate `Acquire`/`Release`/`Relaxed` orderings.

---

### 3.11 `Mutex` on `worker_handles`

**File:** `components/kvengine/src/engine.rs:462, 1276`

```rust
pub(crate) worker_handles: Mutex<Vec<thread::JoinHandle<()>>>,
```

Only used during engine startup (`add_worker_handle`) and shutdown (`join_workers`).
Low contention but still blocking during these phases.

**Fix:** Use `OnceCell` or collect handles without a lock during startup.

---

### 3.12 `pending_ops.read()` Called Multiple Times in `get_storage_class_spec`

**File:** `components/kvengine/src/shard.rs:2092-2098`

```rust
pub fn get_storage_class_spec(&self) -> StorageClassSpec {
    self.pending_ops.read().unwrap().storage_class_spec.clone()
}

pub fn storage_class_spec_equals(&self, spec: &StorageClassSpec) -> bool {
    &self.pending_ops.read().unwrap().storage_class_spec == spec
}
```

Each method separately acquires the RwLock. Callers that need both clone + comparison
end up acquiring the lock twice.

**Fix:** Extract `storage_class_spec` into its own `ArcSwap<StorageClassSpec>`.

---

### 3.13 `unapplied_pending_files` Mutex in Shard

**File:** `components/kvengine/src/shard.rs:308`

```rust
unapplied_pending_files: Mutex<BTreeMap<...>>,
```

Accessed during apply operations. If many change sets arrive concurrently, this
serializes their application.

**Fix:** Use `DashMap` or batch apply operations.
