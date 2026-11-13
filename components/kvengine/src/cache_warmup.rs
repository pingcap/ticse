// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Local cache capture/replay across orderly store restarts. Startup replay
//! delays only voluntary leader transfers, never Raft replication or elections.

use std::{
    collections::HashSet,
    fs,
    io::Read,
    mem::size_of,
    sync::{Arc, atomic::Ordering},
    thread,
    time::{Duration, Instant},
};

use bytes::Bytes;
use parking_lot::Mutex;
use tikv_util::{
    memory::{MemoryLimiter, MemoryLimiterGuard},
    sys::{SysQuota, thread::StdThreadBuildWrapper},
};

use crate::{
    Engine, WRITE_CF,
    table::{
        self,
        file::{File, LocalFile},
        sstable::{BlockCache, BlockCacheKey, CacheItem, Index, SsTable},
    },
};

const MANIFEST_VERSION: u32 = 2;
const MANIFEST_FILE: &str = "cache-warmup.json";
const MAX_MEMORY_BYTES: usize = 64 << 20;
const MAX_MANIFEST_BYTES: u64 = MAX_MEMORY_BYTES as u64;
const READ_BYTES_PER_SECOND: u64 = 32 << 20;
const STARTUP_TIMEOUT: Duration = Duration::from_secs(5 * 60);
// Includes capture's bounded hash sets and spare Vec capacity, not just the
// serialized record. Capture never retains cached data payloads in the
// manifest.
const CAPTURE_BYTES_PER_RECORD: usize = 512;
const MAX_RECORDS: usize = MAX_MEMORY_BYTES / CAPTURE_BYTES_PER_RECORD;

/// Coverage of the resident-block snapshot taken during shutdown.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CaptureStats {
    pub shards: usize,
    pub tables: usize,
    pub indexes: usize,
    pub index_entries: usize,
    pub resident_blocks: usize,
    pub selected_blocks: usize,
    #[serde(default)]
    pub selected_filters: usize,
    pub selected_read_bytes: u64,
    pub selected_cache_bytes: u64,
    pub limit_reached: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Source {
    shard: u64,
    incarnation: u64,
    keyspace: u32,
    level: usize,
    table_slot: usize,
    file: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Record {
    source: Source,
    // Version 1 stored a block position; None adds a resident filter in v2.
    position: Option<u32>,
    key: BlockCacheKey,
    decoded_len: usize,
}

/// Versioned, identity-only resident snapshot. Callers must bound serialized
/// input before deserialization (at most 64 MiB).
/// Replay independently validates record count, memory and all physical ranges.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CacheWarmupManifest {
    version: u32,
    engine: u64,
    records: Vec<Record>,
    pub capture: CaptureStats,
}

/// Progress of the single automatic startup replay. A synchronous read may
/// remain in flight after the transfer-admission deadline.
#[derive(Clone, Debug, Default)]
pub struct WarmupReport {
    pub read_bytes: u64,
    pub read_operations: u64,
    pub inserted_items: u64,
    pub inserted_weight: u64,
    pub completed_blocks: u64,
    pub completed_filters: u64,
    pub stale_blocks: u64,
    pub failed_blocks: u64,
    pub skipped_publications: u64,
    pub timed_out: bool,
    pub worker_running: bool,
    /// Expected data-block and filter cache weight after filtering unusable
    /// references.
    pub planned_weight: u64,
    /// Successfully warmed data-block and filter cache weight.
    pub warmed_weight: u64,
}

impl WarmupReport {
    fn mostly_warmed(&self) -> bool {
        self.planned_weight > 0
            && self.warmed_weight >= self.planned_weight - self.planned_weight / 10
    }
}

pub(crate) struct StartupWarmup {
    started: Instant,
    timeout: Duration,
    report: Arc<Mutex<WarmupReport>>,
}

impl StartupWarmup {
    fn ready(&self) -> bool {
        if self.started.elapsed() >= self.timeout {
            return true;
        }
        let report = self.report.lock();
        (report.planned_weight == 0 && !report.worker_running) || report.mostly_warmed()
    }
}

fn invalid(message: &str) -> table::Error {
    table::Error::Other(message.to_owned())
}

impl Engine {
    /// Starts one background replay after store recovery. Missing or invalid
    /// cache hints simply release leader-transfer admission.
    pub fn start_cache_warmup(&self) {
        if self.opts.for_restore || self.cache.warmup_capacity() == 0 {
            return;
        }
        let state = StartupWarmup {
            started: Instant::now(),
            timeout: startup_timeout(),
            report: Arc::new(Mutex::new(WarmupReport {
                worker_running: true,
                ..Default::default()
            })),
        };
        if self.startup_cache_warmup.set(state).is_err() {
            return;
        }
        let engine = self.clone();
        let result = thread::Builder::new()
            .name("cache-warmup".to_owned())
            .spawn_wrapper(move || {
                let result = engine.restore_cache_warmup();
                if let Err(err) = result {
                    engine.startup_cache_warmup.get().unwrap().report.lock().worker_running = false;
                    warn!("skip startup cache warmup"; "engine" => engine.get_engine_id(), "error" => %err);
                }
            });
        if let Err(err) = result {
            self.startup_cache_warmup
                .get()
                .unwrap()
                .report
                .lock()
                .worker_running = false;
            warn!("start cache warmup failed"; "error" => %err);
        }
    }

    /// Whether startup replay permits voluntary leader transfer. This check
    /// never waits for disk IO, including an outstanding timed-out read.
    pub fn cache_warmup_ready(&self) -> bool {
        self.startup_cache_warmup
            .get()
            .is_none_or(StartupWarmup::ready)
    }

    fn restore_cache_warmup(&self) -> anyhow::Result<()> {
        let path = self.opts.local_dirs[0].join(MANIFEST_FILE);
        let file = match fs::File::open(&path) {
            Ok(file) => file,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                self.startup_cache_warmup
                    .get()
                    .unwrap()
                    .report
                    .lock()
                    .worker_running = false;
                return Ok(());
            }
            Err(err) => return Err(err.into()),
        };
        // Consume the hint once; a crash during this startup must not replay an
        // old working set on every later restart.
        fs::remove_file(&path)?;
        let mut bytes = Vec::new();
        file.take(MAX_MANIFEST_BYTES + 1).read_to_end(&mut bytes)?;
        anyhow::ensure!(
            bytes.len() as u64 <= MAX_MANIFEST_BYTES,
            "oversized warmup manifest"
        );
        let manifest = serde_json::from_slice(&bytes)?;
        drop(bytes);
        let report = self.replay_cache_warmup(manifest)?;
        info!("startup cache warmup finished"; "engine" => self.get_engine_id(), "report" => ?report);
        Ok(())
    }

    pub(crate) fn save_cache_warmup(&self) -> anyhow::Result<()> {
        // Only running stores persist hints, not restore/compaction engines.
        if self.startup_cache_warmup.get().is_none() {
            return Ok(());
        }
        let manifest = self.capture_cache_warmup();
        let bytes = serde_json::to_vec(&manifest)?;
        anyhow::ensure!(
            bytes.len() as u64 <= MAX_MANIFEST_BYTES,
            "oversized warmup manifest"
        );
        let path = self.opts.local_dirs[0].join(MANIFEST_FILE);
        let temporary = path.with_extension("tmp");
        fs::write(&temporary, bytes)?;
        fs::rename(temporary, path)?;
        info!("saved restart cache warmup"; "engine" => self.get_engine_id(), "capture" => ?manifest.capture);
        Ok(())
    }

    /// Captures resident WRITE_CF L1+ blocks and filters without disk reads or
    /// updating access accounting. Snapshot time and metadata memory are
    /// bounded so shutdown does not scan an unbounded working set.
    pub fn capture_cache_warmup(&self) -> CacheWarmupManifest {
        let deadline = Instant::now() + Duration::from_secs(1);
        let mut manifest = CacheWarmupManifest {
            version: MANIFEST_VERSION,
            engine: self.get_engine_id(),
            records: Vec::new(),
            capture: CaptureStats::default(),
        };
        let mut keys = HashSet::new();
        // Only selected files enter this set, keeping it bounded by record count.
        let mut files = HashSet::new();
        'capture: for (_, shard) in self.shards.pin().iter() {
            if Instant::now() >= deadline {
                manifest.capture.limit_reached = true;
                break;
            }
            manifest.capture.shards += 1;
            let data = shard.get_data();
            for (level, tables) in data.cfs[WRITE_CF].levels.iter().enumerate() {
                for (table_slot, table) in tables.tables.iter().enumerate() {
                    if Instant::now() >= deadline {
                        manifest.capture.limit_reached = true;
                        break 'capture;
                    }
                    manifest.capture.tables += 1;
                    if files.contains(&table.id()) || table.warmup_local_file().is_none() {
                        continue;
                    }
                    let source = Source {
                        shard: shard.id,
                        incarnation: shard.ver,
                        keyspace: shard.keyspace_id,
                        level,
                        table_slot,
                        file: table.id(),
                    };
                    let (filter_key, _, filter_len) = table.warmup_filter_location();
                    let cached_filter = self
                        .cache
                        .peek_warmup(&filter_key)
                        .filter(|item| matches!(item, CacheItem::Filter(_)));
                    let filter_captured = cached_filter.is_some();
                    if let Some(item) = cached_filter {
                        if manifest.records.len() == MAX_RECORDS {
                            manifest.capture.limit_reached = true;
                            break 'capture;
                        }
                        manifest.records.push(Record {
                            source: source.clone(),
                            position: None,
                            key: filter_key,
                            decoded_len: item.size(),
                        });
                        files.insert(source.file);
                        manifest.capture.selected_filters += 1;
                        manifest.capture.selected_read_bytes += filter_len as u64;
                        manifest.capture.selected_cache_bytes +=
                            BlockCache::warmup_weight(&filter_key, &item);
                    }
                    let Some(index) = table.warmup_cached_index() else {
                        continue;
                    };
                    manifest.capture.indexes += 1;
                    let (index_key, index_item) = table.warmup_index_item(index.clone());
                    let index_weight = BlockCache::warmup_weight(&index_key, &index_item);
                    let mut index_captured = false;
                    for position in 0..index.num_blocks() {
                        if manifest.records.len() == MAX_RECORDS || Instant::now() >= deadline {
                            manifest.capture.limit_reached = true;
                            break 'capture;
                        }
                        manifest.capture.index_entries += 1;
                        let Ok((key, _, encoded_len)) =
                            table.warmup_block_location(&index, position as u32)
                        else {
                            continue;
                        };
                        let Some(CacheItem::Block(block)) = self.cache.peek_warmup(&key) else {
                            continue;
                        };
                        manifest.capture.resident_blocks += 1;
                        if !keys.insert(key) {
                            continue;
                        }
                        let decoded_len = block.len();
                        let weight = BlockCache::warmup_weight(&key, &CacheItem::Block(block));
                        if !index_captured {
                            files.insert(source.file);
                            index_captured = true;
                            manifest.capture.selected_read_bytes += table.current_index_size();
                            manifest.capture.selected_cache_bytes += index_weight;
                            if !filter_captured && filter_len > 0 {
                                manifest.capture.selected_read_bytes += filter_len as u64;
                                manifest.capture.selected_cache_bytes +=
                                    BlockCache::warmup_payload_weight(
                                        filter_len + size_of::<xorf::BinaryFuse8>(),
                                    );
                            }
                        }
                        manifest.records.push(Record {
                            source: source.clone(),
                            position: Some(position as u32),
                            key,
                            decoded_len,
                        });
                        manifest.capture.selected_blocks += 1;
                        manifest.capture.selected_read_bytes += encoded_len as u64;
                        manifest.capture.selected_cache_bytes += weight;
                    }
                }
            }
        }
        manifest
    }

    // Runs on the startup coordinator; admission observes its deadline
    // independently, without joining a blocked IO operation.
    fn replay_cache_warmup(
        &self,
        mut manifest: CacheWarmupManifest,
    ) -> table::Result<WarmupReport> {
        let manifest_memory =
            manifest.records.capacity() * size_of::<Record>() + size_of::<CacheWarmupManifest>();
        if !(1..=MANIFEST_VERSION).contains(&manifest.version)
            || manifest.engine != self.get_engine_id()
            || manifest.records.len() > MAX_RECORDS
            || manifest_memory >= MAX_MEMORY_BYTES
        {
            return Err(invalid("invalid warmup manifest"));
        }
        let state = self.startup_cache_warmup.get().unwrap();
        let mut replay = Replay {
            engine: self.clone(),
            started: state.started,
            timeout: state.timeout,
            report: state.report.clone(),
            memory: MemoryLimiter::new((MAX_MEMORY_BYTES - manifest_memory) as u64, None),
            scheduled_bytes: Mutex::new(0),
            records: Vec::new(),
            next: Mutex::new(0),
        };
        // Select live, local, decodable blocks that fit the actual cache,
        // including their index and filter dependencies. No IO or key resolution here.
        let mut remaining = self.cache.warmup_capacity();
        let mut last_file = None;
        let mut index_selected = false;
        let mut filter_selected = false;
        manifest.records.retain(|record| {
            let Some(table) = replay.resolve(&record.source) else {
                return false;
            };
            if table.warmup_local_file().is_none()
                || (record.position.is_some() && table.warmup_encryption_key().is_err())
            {
                return false;
            }
            if last_file != Some(table.id()) {
                last_file = Some(table.id());
                index_selected = false;
                filter_selected = false;
            }
            let mut weight = BlockCache::warmup_payload_weight(record.decoded_len);
            if record.position.is_some() {
                if !index_selected {
                    weight = weight.saturating_add(BlockCache::warmup_payload_weight(
                        table.current_index_size() as usize + size_of::<Index>(),
                    ));
                }
                if !filter_selected && table.filter_size() > 0 {
                    weight = weight.saturating_add(BlockCache::warmup_payload_weight(
                        table.filter_size() as usize + size_of::<xorf::BinaryFuse8>(),
                    ));
                }
            } else if table.filter_size() == 0 {
                return false;
            }
            if weight > remaining {
                return false;
            }
            remaining -= weight;
            index_selected |= record.position.is_some();
            filter_selected = true;
            true
        });
        replay.report.lock().planned_weight = manifest
            .records
            .iter()
            .map(|record| BlockCache::warmup_payload_weight(record.decoded_len))
            .fold(0, u64::saturating_add);
        let concurrency =
            warmup_concurrency(self.cache_warmup_concurrency, SysQuota::cpu_cores_quota()).min(
                manifest
                    .records
                    .chunk_by(|a, b| a.source == b.source)
                    .count(),
            );
        replay.records = manifest.records;
        let replay = Arc::new(replay);
        let mut workers = Vec::new();
        for worker in 1..concurrency {
            let replay = replay.clone();
            match thread::Builder::new()
                .name(format!("cache-warmup-{worker}"))
                .spawn_wrapper(move || replay.run())
            {
                Ok(handle) => workers.push(handle),
                Err(err) => {
                    warn!("start cache warmup worker failed"; "error" => %err);
                    break;
                }
            }
        }
        replay.run();
        for worker in workers {
            worker.join().unwrap();
        }
        replay.report.lock().worker_running = false;
        let result = replay.report.lock().clone();
        Ok(result)
    }
}

fn warmup_concurrency(configured: usize, cpu_quota: f64) -> usize {
    if configured == 0 {
        ((cpu_quota / 8.0).ceil() as usize).clamp(1, 4)
    } else {
        configured
    }
}

fn startup_timeout() -> Duration {
    fail::fail_point!("cache_warmup_startup_timeout", |ms| {
        Duration::from_millis(ms.unwrap().parse().unwrap())
    });
    STARTUP_TIMEOUT
}

struct Replay {
    engine: Engine,
    started: Instant,
    timeout: Duration,
    report: Arc<Mutex<WarmupReport>>,
    memory: MemoryLimiter,
    scheduled_bytes: Mutex<u64>,
    records: Vec<Record>,
    next: Mutex<usize>,
}

impl Replay {
    fn stopped(&self) -> bool {
        self.engine.shutting_down.load(Ordering::Acquire)
            || self.started.elapsed() >= self.timeout
            || self.report.lock().mostly_warmed()
    }

    fn resolve(&self, source: &Source) -> Option<SsTable> {
        let shard = self.engine.get_shard(source.shard)?;
        if shard.ver != source.incarnation || shard.keyspace_id != source.keyspace {
            return None;
        }
        let data = shard.get_data();
        let table = data.cfs[WRITE_CF]
            .levels
            .get(source.level)?
            .tables
            .get(source.table_slot)?;
        // SST ids identify immutable files; physical ranges come from this table.
        (table.id() == source.file).then(|| table.clone())
    }

    fn memory_fits(&self, bytes: usize) -> bool {
        bytes as u64 <= self.memory.capacity()
    }

    fn reserve_memory(&self, bytes: usize) -> table::Result<MemoryLimiterGuard> {
        if !self.memory_fits(bytes) {
            return Err(invalid("warmup memory budget exhausted"));
        }
        while !self.stopped() {
            if let Ok(guard) = self.memory.acquire(bytes as u64) {
                return Ok(guard);
            }
            thread::sleep(Duration::from_millis(5));
        }
        Err(invalid("warmup cancelled"))
    }

    fn read(&self, file: &dyn File, offset: u64, length: usize) -> table::Result<Bytes> {
        if offset
            .checked_add(length as u64)
            .is_none_or(|end| end > file.size())
        {
            return Err(table::Error::InvalidFileSize);
        }
        // Reserve a distinct slot in the shared rate budget before waiting.
        // Cancelled or failed operations do not refund their slot.
        let due = {
            let mut scheduled = self.scheduled_bytes.lock();
            *scheduled += length as u64;
            Duration::from_secs_f64(*scheduled as f64 / READ_BYTES_PER_SECOND as f64)
        };
        while !self.stopped()
            && (self.started.elapsed() < due
                || tikv_util::sys::memory_usage_reaches_high_water(&mut 0))
        {
            thread::sleep(Duration::from_millis(5));
        }
        if self.stopped() {
            return Err(invalid("warmup cancelled"));
        }
        let mut report = self.report.lock();
        report.read_bytes += length as u64;
        report.read_operations += 1;
        drop(report);
        // Own the exact allocation, even when the backing is an InMemFile.
        let mut raw = vec![0; length];
        fail::fail_point!("cache_warmup_before_read");
        file.read_at(&mut raw, offset)?;
        if self.stopped() {
            return Err(invalid("warmup cancelled"));
        }
        Ok(Bytes::from(raw))
    }

    fn publish(&self, source: &Source, key: BlockCacheKey, item: CacheItem) -> bool {
        if self.stopped() {
            return false;
        }
        let weight = BlockCache::warmup_weight(&key, &item);
        if tikv_util::sys::memory_usage_reaches_high_water(&mut 0) {
            self.report.lock().skipped_publications += 1;
        } else if self.resolve(source).is_none() {
            self.report.lock().stale_blocks += 1;
        } else if !self.stopped() && self.engine.cache.publish_warmup(key, item) {
            let mut report = self.report.lock();
            report.inserted_weight += weight;
            report.inserted_items += 1;
        } else {
            self.report.lock().skipped_publications += 1;
        }
        self.engine.cache.peek_warmup(&key).is_some()
    }

    fn run(&self) {
        while !self.stopped() {
            let records = {
                let mut next = self.next.lock();
                let pending = &self.records[*next..];
                let Some(first) = pending.first() else { break };
                let count = pending
                    .iter()
                    .take_while(|r| r.source == first.source)
                    .count();
                *next += count;
                &pending[..count]
            };
            let source = &records[0].source;
            let Some(table) = self.resolve(source) else {
                self.report.lock().stale_blocks += records.len() as u64;
                continue;
            };
            if records.iter().any(|r| r.position.is_some())
                && table.warmup_encryption_key().is_err()
            {
                self.report.lock().failed_blocks += records.len() as u64;
                continue;
            }
            let Some(file) = table.warmup_local_file() else {
                self.report.lock().stale_blocks += records.len() as u64;
                continue;
            };
            // Opening through the shared FD cache would claim its initializer
            // and could make foreground reads wait behind a slow open. Use a
            // private descriptor for this batch instead.
            let file: Arc<dyn File> = if let Some(path) = file.path() {
                match LocalFile::open(file.id(), path) {
                    Ok(local) => Arc::new(local),
                    Err(_) => {
                        self.report.lock().failed_blocks += records.len() as u64;
                        continue;
                    }
                }
            } else {
                file
            };
            if table.filter_size() > 0 {
                match self.replay_filter(&table, file.as_ref(), source) {
                    Ok(Some(size)) => {
                        let (key, ..) = table.warmup_filter_location();
                        for record in records.iter().filter(|r| r.position.is_none()) {
                            if record.key == key && record.decoded_len == size {
                                self.report.lock().warmed_weight +=
                                    BlockCache::warmup_payload_weight(size);
                            } else {
                                self.report.lock().failed_blocks += 1;
                            }
                        }
                    }
                    Ok(None) => {}
                    Err(_) => {
                        self.report.lock().failed_blocks += records.len() as u64;
                        continue;
                    }
                }
            }
            if self.stopped() || records.iter().all(|r| r.position.is_none()) {
                continue;
            }
            if self
                .replay_data(&table, file.as_ref(), source, records)
                .is_err()
            {
                self.report.lock().failed_blocks +=
                    records.iter().filter(|r| r.position.is_some()).count() as u64;
            }
        }
        if self.started.elapsed() >= self.timeout {
            self.report.lock().timed_out = true;
        }
    }

    fn replay_data(
        &self,
        table: &SsTable,
        file: &dyn File,
        source: &Source,
        records: &[Record],
    ) -> table::Result<()> {
        let index_len = table.current_index_size() as usize;
        let index_bytes = index_len + size_of::<Index>();
        let mut index_memory = self.reserve_memory(index_bytes)?;
        let read_index = || {
            self.read(file, table.index_offset() as u64, index_len)
                .and_then(|raw| table.warmup_decode_index(raw))
        };
        let mut index = read_index()?;
        let block_bytes = records
            .iter()
            .filter_map(|record| {
                let position = record.position?;
                let (_, _, length) = table.warmup_block_location(&index, position).ok()?;
                let bytes = length
                    .saturating_mul(2)
                    .saturating_add(record.decoded_len)
                    .saturating_add(32);
                self.memory_fits(index_bytes.saturating_add(bytes))
                    .then_some(bytes)
            })
            .max()
            .unwrap_or(0);
        // Reserve the largest block once for this table. If other workers hold
        // the budget, release the index before waiting so they can finish.
        let _block_memory = match self.memory.acquire(block_bytes as u64) {
            Ok(guard) => Some(guard),
            Err(_) => {
                drop(index);
                drop(index_memory);
                index_memory = self.reserve_memory(index_bytes + block_bytes)?;
                index = read_index()?;
                None
            }
        };
        let (index_key, index_item) = table.warmup_index_item(index.clone());
        self.publish(source, index_key, index_item);
        for record in records.iter().filter(|r| r.position.is_some()) {
            if self.stopped() {
                break;
            }
            if self.replay_block(table, file, &index, record).is_err() {
                self.report.lock().failed_blocks += 1;
            }
        }
        drop(index);
        drop(index_memory);
        Ok(())
    }

    fn replay_filter(
        &self,
        table: &SsTable,
        file: &dyn File,
        source: &Source,
    ) -> table::Result<Option<usize>> {
        let (key, offset, length) = table.warmup_filter_location();
        let _memory;
        let item = if let Some(item @ CacheItem::Filter(_)) = self.engine.cache.peek_warmup(&key) {
            item
        } else {
            _memory = self.reserve_memory(length + size_of::<xorf::BinaryFuse8>())?;
            let raw = self.read(file, offset as u64, length)?;
            table.warmup_decode_filter(raw)?
        };
        let size = item.size();
        if !self.publish(source, key, item) {
            // Cache rejection must not prevent warming this table's data.
            return Ok(None);
        }
        self.report.lock().completed_filters += 1;
        Ok(Some(size))
    }

    fn replay_block(
        &self,
        table: &SsTable,
        file: &dyn File,
        index: &Index,
        record: &Record,
    ) -> table::Result<()> {
        if self.resolve(&record.source).is_none() {
            self.report.lock().stale_blocks += 1;
            return Ok(());
        }
        let (key, offset, length) = table.warmup_block_location(index, record.position.unwrap())?;
        if key != record.key {
            return Err(invalid("warmup block identity mismatch"));
        }
        let memory = length
            .saturating_mul(2)
            .saturating_add(record.decoded_len)
            .saturating_add(table.current_index_size() as usize)
            .saturating_add(size_of::<Index>() + 32);
        if !self.memory_fits(memory) {
            return Err(invalid("warmup memory budget exhausted"));
        }
        let weight = BlockCache::warmup_payload_weight(record.decoded_len);
        let raw = self.read(file, offset as u64, length)?;
        let block = table.warmup_decode_block(raw, key, offset, record.decoded_len)?;
        if self.publish(&record.source, key, CacheItem::Block(block)) {
            self.report.lock().warmed_weight += weight;
        }
        self.report.lock().completed_blocks += 1;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
