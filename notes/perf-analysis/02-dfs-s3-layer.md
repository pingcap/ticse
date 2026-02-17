# 2. DFS / S3 Layer — Performance Analysis

## CRITICAL

### 2.1 S3Fs Runtime Has Only 2 Worker Threads

**File:** `components/kvengine/src/dfs/s3.rs:346-347`

```rust
let runtime = tokio::runtime::Builder::new_multi_thread()
    .worker_threads(2)
```

The S3Fs tokio runtime is hardcoded to 2 worker threads. All S3 operations — GET, PUT,
DELETE, LIST, COPY — share this runtime. On systems with 8–32+ cores, this creates an
artificial serialization bottleneck for concurrent I/O.

**Why it matters:** Under high-throughput workloads, S3 requests queue behind only 2
threads. This caps parallel S3 I/O regardless of available CPU or network bandwidth.

**Fix:** Make thread count proportional to available CPUs:
```rust
let num_threads = std::thread::available_parallelism()
    .map(|p| p.get().max(4))
    .unwrap_or(4);
```

---

### 2.2 Exponential Backoff Without Jitter (Thundering Herd)

**Files:** `components/kvengine/src/dfs/s3.rs:511, 597, 662, 724, 1152, 1214, 1319`

```rust
let retry_sleep = 2u32.pow(*retry_cnt) * self.opts.retry_sleep_interval.0;
```

All retry operations use deterministic exponential backoff with no random jitter. With
`max_retry_count=9` (config.rs:126), multiple clients failing simultaneously will retry
at exactly the same times, causing synchronized traffic spikes.

**Why it matters:** In a distributed system under load, this creates thundering-herd
retry storms that amplify rather than relieve S3 congestion.

**Fix:** Add jitter and cap:
```rust
let base = 2u32.pow(*retry_cnt) * self.opts.retry_sleep_interval.0;
let jitter = rand::thread_rng().gen_range(0..=base / 2);
let capped = (base + jitter).min(MAX_RETRY_SLEEP);
```

---

## HIGH

### 2.3 Unnecessary HEAD Request After COPY (Verification Overhead)

**File:** `components/kvengine/src/dfs/s3.rs:1355-1366`

```rust
if self.verifier.should_verify() {
    let size = self
        .object_size(target_key.to_string(), target_key.to_string())
        .await
        .unwrap_or_default();
    if size == 0 {
        return Err(dfs::Error::S3(format!(
            "failed to copy object from {} to {}",
            source_key, target_key
        )));
    }
}
```

After every verified copy, a HEAD request is issued. The `OperationVerifier` (lines
1910-1930) samples 1-in-1000, but the first 1000 copies all get an extra HEAD. S3 copy
operations are atomic — they either succeed or fail; there is no partial state.

**Fix:** Trust the copy result, or verify asynchronously in the background.

---

### 2.4 Sequential CRC32 Before Spawning in `put_objects`

**File:** `components/kvengine/src/dfs/s3.rs:1406-1428`

```rust
let put_object = |key: String, data: Bytes| {
    let checksum = if self.is_on_aws() {
        Some(crc32fast::hash(&data))   // CPU-bound, runs before spawn
    } else {
        None
    };
    async move {
        fs.put_object_with_options(full_key, data, ...)
    }
};
for (key, data) in objects {
    handles.push(runtime.spawn(put_object(key, data)));
}
```

CRC32 is calculated sequentially in the closure *before* the async task is spawned. For
bulk puts of many objects, all checksums are computed serially before any uploads begin.

**Fix:** Move CRC calculation into the spawned task so it runs concurrently.

---

### 2.5 Hardcoded 256 KB HTTP Read Buffer

**File:** `components/kvengine/src/dfs/s3.rs:283-284`

```rust
let mut config = rusoto_core::HttpConfig::new();
config.read_buf_size(256 * 1024);
```

The read buffer is fixed at 256 KB. Small metadata reads waste memory; large file reads
may need frequent reallocation. No configuration knob exists.

**Fix:** Make buffer size configurable via `ConnOptions`.

---

### 2.6 Incomplete Read Speed Limiter Coverage

**File:** `components/kvengine/src/dfs/s3.rs:267, 333, 915-921`

```rust
if need_throttle {
    if let Some(read_speed_limiter) = self.read_speed_limiter.as_ref() {
        let sleep_dur = read_speed_limiter.consume_duration(chunk.len());
        if !sleep_dur.is_zero() {
            tokio::time::sleep(sleep_dur).await;
        }
    }
}
```

The limiter only applies when `need_throttle=true`, which is set only in
`get_object_to_writer`. HEAD, LIST, and EXIST operations bypass throttling entirely.
Under bandwidth constraints, unthrottled metadata operations can starve data reads.

**Fix:** Apply throttling to all read-class operations, or make it configurable.

---

## MEDIUM

### 2.7 Data Clone in Overlay FS Create

**File:** `components/kvengine/src/dfs/s3_overlay.rs:93-94`

```rust
async fn create(&self, file_id: u64, data: Bytes, opts: Options) -> Result<()> {
    self.overlay.create(file_id, data.clone(), opts).await?;
```

`Bytes::clone()` is cheap (Arc bump), but for large files during creation this is still
an unnecessary reference that delays deallocation of the source buffer.

**Fix:** Move `data` into the overlay call if the caller doesn't need it afterward.

---

### 2.8 Excessive INFO Logging on Every S3 Operation

**Files:** `components/kvengine/src/dfs/s3.rs:677, 797-800, 973-979, 1183-1188`

```rust
let start_time_with_retry = Instant::now();   // two Instants per op
let start_time = Instant::now_coarse();

info!(
    "head object {}, takes {:?}, retry {}",
    &file_name, duration_with_retry, retry_cnt
);
```

Every S3 operation creates two `Instant` objects, formats a log string, and logs at INFO
level — even for successful fast-path operations. At thousands of ops/sec this adds
measurable CPU overhead.

**Fix:** Log successful operations at DEBUG. Reserve INFO for retries and errors.

---

### 2.9 `get_remote_compactors` Clones Full Structs Then Extracts URLs

**File:** `components/kvengine/src/compaction.rs:221-230`

```rust
self.remote_compactors
    .lock().unwrap()
    .remote_urls.clone()         // clones Vec<RemoteCompactor>
    .into_iter()
    .map(|r| r.remote_url)      // then extracts just the URL
    .collect()
```

Clones the entire `Vec<RemoteCompactor>` just to extract URL strings.

**Fix:** `.iter().map(|r| r.remote_url.clone()).collect()`.

---

### 2.10 `remote_url.clone()` Inside `.any()` Comparison

**File:** `components/kvengine/src/compaction.rs:190`

```rust
if remote_compactors.remote_urls.iter()
    .any(|x| x.remote_url == remote_url.clone())  // unnecessary clone
```

Clones `remote_url` on every comparison in the linear scan.

**Fix:** Use `&remote_url` or `remote_url.as_str()`.

---

### 2.11 No Connection Pool Size Limits

**File:** `components/kvengine/src/dfs/s3.rs:283-330`

```rust
config.pool_idle_timeout(Some(options.pool_idle_timeout.0));   // 30s
http_connector.set_keepalive(Some(options.keep_alive_duration.0)); // 20s
```

No maximum pool size is configured. Under burst traffic the pool can grow unbounded,
potentially exhausting file descriptors. No warmup or utilization metrics.

**Fix:** Add `max_connections` to `ConnOptions` and enforce it.

---

### 2.12 Tag String Allocations on Every Copy

**File:** `components/kvengine/src/dfs/s3.rs:1844-1852`

```rust
pub fn from_url_encoded(query: &str) -> Tagging {
    for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
        tagging.tag_set.tag.push(Tag {
            key: key.into_owned(),     // allocates String
            value: value.into_owned(), // allocates String
        });
    }
}
```

Every copy operation re-creates the same `"deleted"="true"` tag from scratch.

**Fix:** Use a `LazyLock<Tagging>` constant for well-known tags.

---

### 2.13 XML Re-parsing on List Retry

**File:** `components/kvengine/src/dfs/s3.rs:537-607`

```rust
let body_str = body.to_str().unwrap();
let list: ListObjects = quick_xml::de::from_str(body_str).unwrap();
```

If a list operation retries, the full XML response is re-fetched and re-parsed from
scratch. For large object listings this causes repeated CPU-intensive deserialization.

**Fix:** Cache parsed results or use continuation tokens to avoid re-work.
