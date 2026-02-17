# 4. Memory Allocation — Performance Analysis

## CRITICAL

### 4.1 `Vec::new()` Allocations Per-Delete in `contains_in_older_table`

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
Each call allocates 3+ temporary Vecs that are immediately dropped.

**Fix:** Hoist buffers out of the loop, pass a reusable buffer from the caller.

---

## HIGH

### 4.2 `build_skl_data` — Triple Allocation Per Row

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

**Fix:** Avoid redundant `key.clone()`. Use `mvcc_rows.reverse()`.

---

### 4.3 `encryption_key.clone()` ~25 Times in Read Path

**File:** `components/kvengine/src/read.rs` (lines 404, 454, 480, 497, 525, 538, 552,
588, 1257, 1438, 1658, 1671, 1687, 1740, 1752, 1787, 1805, 1835, 1847, 1920, 1941,
2022, 2082, 2388)

```rust
encryption_key: self.encryption_key.clone(),  // iterator creation
.get_by_ref(&blob_ref, &mut decryption_buf, self.encryption_key.clone())  // blob fetch
```

Cloned on every iterator creation and every blob fetch. If `EncryptionKey` is heap-
allocated, each clone is a heap allocation.

**Fix:** Wrap in `Arc<EncryptionKey>` or pass `&EncryptionKey` where lifetimes allow.

---

### 4.4 `Box<dyn Iterator>` Virtual Dispatch in Scan Inner Loop

**File:** `components/kvengine/src/read.rs:727-766, 2298`

```rust
fn new_table_iterator(...) -> Box<dyn table::Iterator> {
    let mut iters: Vec<Box<dyn table::Iterator>> = Vec::new();
    for mem_tbl in &self.data.mem_tbls {
        iters.push(mem_tbl.get_cf(cf).new_iterator(reversed));
    }
    ...
    table::new_merge_iterator(iters, reversed)
}
```

The outer `Iterator` struct stores `inner: Box<dyn table::Iterator>` (line 2298).
Every `next()`, `seek()`, `key()`, `value()` call goes through vtable dispatch.

**Fix:** Use enum-based dispatch for common iterator types (MergeIterator,
ConcatIterator, SkipListIterator).

---

### 4.5 Massive Vec Cloning in Apply Path

**File:** `components/kvengine/src/apply.rs:265-414`

```rust
let mut scf_builders = vec![];
let mut l0_tbls = vec![];
...
l0_tbls.push(l0_tbl.clone());          // L0Table clone per table
scf.add_table(tbl.clone(), ...);       // SsTable clone per table
col_levels.add_file(..., col_file.clone());  // ColumnarFile clone per file
```

Snapshot construction clones every L0Table, SsTable, ColumnarFile, and VectorIndexFile.
Called on every raft apply.

**Fix:** Use `Arc` for table types to make clones into ref-count bumps.

---

## MEDIUM

### 4.6 Inner `.collect::<Vec<_>>()` in `get_columnar_levels`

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

**Fix:** Remove inner `.collect::<Vec<_>>()` — `flat_map` works with iterators directly.

---

### 4.7 `lock_txn_files.clone()` + `mem_tbls.clone()` in Write Path

**File:** `components/kvengine/src/write.rs:327, 341`

```rust
let mut lock_txn_files = old_data.lock_txn_files.clone();  // deep clone
let mut mem_tbls = old_data.mem_tbls.clone();               // deep clone
```

Happens on every transaction file write.

**Fix:** Use `Arc`-wrapped inner data or copy-on-write patterns.

---

### 4.8 Entire `lock_txn_files` Cloned to Filter One Entry

**File:** `components/kvengine/src/read.rs:1480`

```rust
let mut other_lock_txn_files = self.data.lock_txn_files.clone();
other_lock_txn_files.retain(|f| f.start_ts() != txn_file.start_ts());
```

**Fix:** Iterate and check inline instead of clone+filter.

---

### 4.9 `String` Allocation in `set_property`

**File:** `components/kvengine/src/write.rs:95-98`

```rust
pub fn set_property(&mut self, key: &str, val: &[u8]) {
    self.properties.insert(key.to_string(), Bytes::copy_from_slice(val));
}
```

Allocates a new `String` from `&str` on every call. The set of property keys is small
and well-known.

**Fix:** Use `Cow<str>` or intern the known property keys.

---

### 4.10 `data.clone()` on Every Iterator Creation

**File:** `components/kvengine/src/read.rs:440, 483, 513, 540, 1243`

```rust
let data = self.data.clone(); // ShardData clone
```

If `ShardData` is `Arc`-wrapped, this is just a ref-count bump (cheap). Verify the inner
types don't do deep copies.

**Fix:** Confirm `ShardData` is `Arc`-wrapped. If not, wrap it.

---

### 4.11 Vec Allocations in Codec Decode Path

**File:** `components/codec/src/byte.rs:485`

```rust
fn read_comparable_bytes(&mut self) -> Result<Vec<u8>> {
    let mut buf = vec![0; self.bytes().len()];  // full-size alloc
    let (read, written) = MemComparableByteCodec::try_decode_first(self.bytes(), &mut buf)?;
    self.advance(read);
    buf.truncate(written);
    Ok(buf)
}
```

Allocates a full-size buffer then truncates. Called in the hot decode path.

**Fix:** Pre-calculate exact size, or use a buffer pool / reusable scratch buffer.

---

## LOW

### 4.12 `prev_key` Pattern in Flush

**File:** `components/kvengine/src/flush.rs:450-459`

`truncate(0) + extend_from_slice` is reasonable (reuses capacity), but inconsistent with
`BytesMut` usage elsewhere. Minor.

---

### 4.13 Double Clone in Shard Metadata

**File:** `components/kvengine/src/shard.rs:3427, 3464`

```rust
.map(|(k, v)| (k.clone(), v.clone()))
```

Cloning both key and value for metadata copies. Could use references or Cow.

---

### 4.14 Range Clones in Shard Split

**File:** `components/kvengine/src/shard.rs:3832`

```rust
ranges.push((start.clone(), prefix.clone()));
start = prefix_next.clone();
```

Multiple `Bytes` clones during split. Since `Bytes` is Arc-based, this is cheap (ref-count
bumps), but still unnecessary if move semantics suffice.
