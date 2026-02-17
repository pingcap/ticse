# 1. Read/Write Hot Paths — Performance Analysis

## CRITICAL

### 1.1 `SeqCst` Atomic Ordering Everywhere in Skip List

**Files:** `components/kvengine/src/table/memtable/skl.rs`, `arena.rs`

The skip list is the core data structure hit by every read and write. It uses `SeqCst`
(the most expensive ordering) pervasively, generating full memory barriers on all
architectures.

```rust
// skl.rs:161 — Node value access
fn get_val_addr(&self) -> ArenaAddr {
    ArenaAddr(self.value_addr.load(SeqCst))
}

// skl.rs:169 — Tower traversal (called per skip-list lookup step)
fn get_next_off(&self, h: usize) -> ArenaAddr {
    ArenaAddr(self.tower[h].load(SeqCst))
}

// skl.rs:173 — CAS on insert
fn cas_next_off(&self, h: usize, current: ArenaAddr, new: ArenaAddr) -> bool {
    let result = self.tower[h].compare_exchange(current.0, new.0, SeqCst, SeqCst);
    result.is_ok()
}

// skl.rs:276-280 — Random number generator on every insert
fn next_rand(&self) -> u32 {
    let mut x = self.rnd_x.load(SeqCst);
    // ... xorshift ...
    self.rnd_x.store(x, SeqCst);
    x
}
```

**Why it matters:** Since writes are single-threaded (comment at line 351 confirms),
most `SeqCst` could be relaxed:
- `get_next_off` on reads → `Acquire`
- Tower CAS → `AcqRel` (not `SeqCst`)
- Random seed → `Relaxed`
- Arena allocation → `Relaxed` load + `Release` store

On x86 the difference is small. **On ARM (aarch64)**, each `SeqCst` emits a `dmb ish`
barrier which is significantly more expensive than `Acquire`/`Release` (which use
`ldar`/`stlr`).

**Fix:** Replace all `SeqCst` with appropriate `Acquire`/`Release`/`Relaxed` orderings.

---

### 1.2 Mutex on `get_hint` in the Point-Get Hot Path

**File:** `components/kvengine/src/read.rs:668`

```rust
for i in 0..self.data.mem_tbls.len() {
    let tbl = self.data.mem_tbls.as_slice()[i].get_cf(cf);
    let v = if i == 0 && cf == 0 {
        let mut hint = self.get_hint.lock().unwrap();  // <-- Mutex per point-get
        tbl.get_with_hint(inner_key, version, &mut hint, out_val_owner)
    } else {
        tbl.get(inner_key, version, out_val_owner)
    };
```

Defined at `read.rs:378`:
```rust
get_hint: Mutex<Hint>,
```

This `Mutex` is acquired on **every point get** for the first memtable + CF 0 (the
write CF — the hottest path). `Hint` is only 240 bytes and could be stored per-thread
or per-request.

**Fix:** Use thread-local `Hint` or pass it as a parameter from the caller.

---

## HIGH

### 1.3 `Vec::new()` Allocations Per-Delete in `contains_in_older_table`

**File:** `components/kvengine/src/read.rs:970-1002`

```rust
pub(crate) fn contains_in_older_table(&self, key: InnerKey<'_>, cf: usize) -> bool {
    let mut outer_val_owner = vec![];         // allocation 1
    for tbl in &self.data.mem_tbls[1..] {
        let val = tbl.get_cf(cf).get(key, u64::MAX, &mut outer_val_owner);
        ...
    }
    for l0 in &self.data.l0_tbls {
        let mut owned_val = vec![];           // allocation 2, per L0 table
        ...
    }
    for l in self.data.get_cf(cf).levels.as_slice() {
        if let Some(tbl) = l.get_table(key) {
            let mut owned_val = vec![];       // allocation 3, per level
            ...
        }
    }
```

Called from `put_batch_impl` (skl.rs:313) for **every delete entry** in a write batch.
Each invocation allocates 3+ temporary Vecs that are immediately dropped.

**Fix:** Hoist buffers out of the loop or pass a reusable buffer.

---

### 1.4 `multi_get` is Sequential, Not Batched

**File:** `components/kvengine/src/read.rs:708-715`

```rust
pub async fn multi_get(&self, cf: usize, keys: &[Vec<u8>], version: u64) -> Vec<Item<'_>> {
    let mut items = Vec::with_capacity(keys.len());
    for key in keys {
        let item = self.get(cf, key, version).await;
        items.push(item);
    }
    items
}
```

Sequential point lookups with no batching. Each `get()` independently traverses
memtables, L0, and Ln tables. A batch implementation could sort keys, share bloom
filter checks, and do a single pass per memtable.

**Fix:** Implement sorted multi-get with per-table batch lookups.

---

### 1.5 Excessive `encryption_key.clone()` (~25 times in read path)

**File:** `components/kvengine/src/read.rs` (lines 404, 454, 480, 497, 525, 538, 552,
588, 1257, 1438, 1658, 1671, 1687, 1740, 1752, 1787, 1805, 1835, 1847, 1920, 1941,
2022, 2082, 2388)

```rust
// read.rs:454 — new_iterator_skip_blob
encryption_key: self.encryption_key.clone(),

// read.rs:588 — fetch_blob, called per blob ref
.get_by_ref(&blob_ref, &mut decryption_buf, self.encryption_key.clone())
```

Cloned on every iterator creation and every blob fetch. If `EncryptionKey` is heap-
allocated, this is a heap alloc per blob read.

**Fix:** Wrap in `Arc<EncryptionKey>` (or pass `&EncryptionKey` where lifetimes allow).

---

### 1.6 `Box<dyn Iterator>` Virtual Dispatch in Scan Inner Loop

**File:** `components/kvengine/src/read.rs:727-766, 2298`

```rust
fn new_table_iterator(...) -> Box<dyn table::Iterator> {
    let mut iters: Vec<Box<dyn table::Iterator>> = Vec::new();
    for mem_tbl in &self.data.mem_tbls {
        iters.push(mem_tbl.get_cf(cf).new_iterator(reversed)); // Box<dyn> per memtable
    }
    ...
    table::new_merge_iterator(iters, reversed) // returns Box<dyn>
}
```

The outer `Iterator` struct stores `inner: Box<dyn table::Iterator>` (line 2298).
Every `next()`, `seek()`, `key()`, `value()` call goes through vtable dispatch in the
hottest inner loop of every scan.

**Fix:** Use an enum-based dispatch for common iterator types (MergeIterator,
ConcatIterator, SkipListIterator) to eliminate indirection.

---

## MEDIUM

### 1.7 `build_skl_data` — Triple Allocation Per Row

**File:** `components/kvengine/src/read.rs:1265-1299`

```rust
let key = mem_iterator.key().to_vec();    // alloc 1: key copy
mvcc_rows.push(table::Row {
    key: key.clone(),                      // alloc 2: key clone
    value: mem_iterator.val().to_vec(),    // alloc 3: value copy
});
```

Also reverses via `pop()/push()` instead of `.reverse()`:
```rust
for _ in 0..mvcc_rows.len() {
    rows.push(mvcc_rows.pop().unwrap());
}
```

**Fix:** Avoid the redundant `key.clone()`. Use `mvcc_rows.reverse()`.

---

### 1.8 Inner `.collect::<Vec<_>>()` in `get_columnar_levels`

**File:** `components/kvengine/src/read.rs:955-967`

```rust
self.data.col_levels.levels.iter()
    .flat_map(|l| {
        l.files.iter()
            .map(|f| (f.clone(), l.level))
            .collect::<Vec<_>>()       // <-- unnecessary intermediate Vec
    })
    .collect()
```

**Fix:** Remove the inner `.collect::<Vec<_>>()` — `flat_map` works with iterators.

---

### 1.9 `lock_txn_files.clone()` in Write Path

**File:** `components/kvengine/src/write.rs:327, 341`

```rust
let mut lock_txn_files = old_data.lock_txn_files.clone(); // deep clone
let mut mem_tbls = old_data.mem_tbls.clone();              // deep clone
```

Happens on every transaction file write.

**Fix:** Use `Arc`-wrapped inner data or copy-on-write patterns.

---

### 1.10 Entire `lock_txn_files` Cloned to Filter One Entry

**File:** `components/kvengine/src/read.rs:1480`

```rust
let mut other_lock_txn_files = self.data.lock_txn_files.clone();
other_lock_txn_files.retain(|f| f.start_ts() != txn_file.start_ts());
```

**Fix:** Iterate and check inline instead of clone+filter.

---

### 1.11 `String` Allocation in `set_property`

**File:** `components/kvengine/src/write.rs:95-98`

```rust
pub fn set_property(&mut self, key: &str, val: &[u8]) {
    self.properties.insert(key.to_string(), Bytes::copy_from_slice(val));
}
```

Allocates a new String from &str on every call.

**Fix:** Use `Cow<str>` or intern the small set of known property keys.

---

### 1.12 `data.clone()` on Every Iterator Creation

**File:** `components/kvengine/src/read.rs:440, 483, 513, 540, 1243`

```rust
let data = self.data.clone(); // ShardData clone
```

If `ShardData` is `Arc`-wrapped this is just a ref-count bump (cheap). Verify
the inner types don't do deep copies.

---

### 1.13 `remote_url.clone()` Inside `.any()` Comparison

**File:** `components/kvengine/src/compaction.rs:190`

```rust
if remote_compactors.remote_urls.iter()
    .any(|x| x.remote_url == remote_url.clone())  // unnecessary clone
```

**Fix:** Use `&remote_url` or `remote_url.as_str()` for comparison.

---

### 1.14 `get_remote_compactors` Clones Full Structs Then Extracts URLs

**File:** `components/kvengine/src/compaction.rs:221-230`

```rust
self.remote_compactors.lock().unwrap()
    .remote_urls.clone()        // clones Vec<RemoteCompactor>
    .into_iter()
    .map(|r| r.remote_url)     // then extracts just the URL
    .collect()
```

**Fix:** `.iter().map(|r| r.remote_url.clone()).collect()`.

---

## LOW

### 1.15 `prev_key` Pattern in Flush

**File:** `components/kvengine/src/flush.rs:450-459`

`truncate(0) + extend_from_slice` is reasonable (reuses capacity), but inconsistent
with `BytesMut` usage elsewhere. Minor.

### 1.16 Arena `SeqCst` on Single-Threaded Alloc

**File:** `components/kvengine/src/table/memtable/arena.rs:362`

Load uses `SeqCst` but store uses `Release`. Should be `Relaxed` + `Release` since
writes are single-threaded.
