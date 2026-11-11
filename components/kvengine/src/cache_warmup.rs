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
    sync::{Arc, atomic::Ordering, mpsc},
    thread,
    time::{Duration, Instant},
};

use bytes::Bytes;
use parking_lot::Mutex;
use tikv_util::sys::thread::StdThreadBuildWrapper;

use crate::{
    Engine, EngineCore, WRITE_CF,
    table::{
        self,
        file::{File, LocalFile},
        sstable::{BlockCache, BlockCacheKey, CacheItem, Index, SsTable},
    },
};

const MANIFEST_VERSION: u32 = 1;
const MAX_RECORDS: usize = 16_384;
const MANIFEST_FILE: &str = "cache-warmup.json";
const MAX_MANIFEST_BYTES: u64 = 8 << 20;
const STARTUP_TIMEOUT: Duration = Duration::from_secs(5 * 60);
// Includes capture's bounded hash sets and spare Vec capacity, not just the
// serialized record. Capture never retains cached data payloads in the
// manifest.
const CAPTURE_BYTES_PER_RECORD: usize = 256;

/// Bounds both successful capture and unsuccessful probes. All limits must be
/// positive. A partial result includes the number of objects actually
/// inspected.
#[derive(Clone, Debug)]
pub struct CaptureLimits {
    pub shards: usize,
    pub tables: usize,
    pub index_entries: usize,
    pub manifest_bytes: usize,
    pub timeout: Duration,
}

/// Resource bounds for one replay.
#[derive(Clone, Debug)]
pub struct WarmupBudget {
    pub read_bytes: u64,
    pub read_operations: u64,
    pub memory_bytes: usize,
    pub cache_bytes: u64,
    pub bytes_per_second: u64,
    pub timeout: Duration,
}

/// The same manifest and order are used for both experimental modes.
#[derive(Clone, Copy, Debug)]
pub enum WarmupMode {
    OsOnly,
    QuickCache,
}

/// Capture coverage is relative to the inspected cohort, not the whole engine.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CaptureStats {
    pub shards: usize,
    pub tables: usize,
    pub indexes: usize,
    pub index_entries: usize,
    pub resident_blocks: usize,
    pub selected_blocks: usize,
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
    position: u32,
    key: BlockCacheKey,
    decoded_len: usize,
}

/// Versioned, identity-only resident snapshot. Callers must bound serialized
/// input before deserialization (at most 8 MiB).
/// Replay independently validates record count, memory and all physical ranges.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CacheWarmupManifest {
    version: u32,
    engine: u64,
    records: Vec<Record>,
    pub capture: CaptureStats,
}

/// A point-in-time replay summary. On timeout a synchronous read may still be
/// in flight; the engine remains busy until that worker actually exits.
#[derive(Clone, Debug, Default)]
pub struct WarmupReport {
    pub read_bytes: u64,
    pub read_operations: u64,
    pub inserted_items: u64,
    pub inserted_weight: u64,
    pub completed_blocks: u64,
    pub stale_blocks: u64,
    pub failed_blocks: u64,
    pub skipped_publications: u64,
    pub budget_exhausted: bool,
    pub timed_out: bool,
    pub worker_running: bool,
    /// Expected data-block cache weight after filtering unusable references.
    pub planned_weight: u64,
    /// Successfully published or already resident data-block cache weight.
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
        !report.worker_running || report.mostly_warmed()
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
        let report = self.replay_cache_warmup_inner(
            manifest,
            WarmupMode::QuickCache,
            WarmupBudget {
                read_bytes: 256 << 20,
                read_operations: 1_000_000,
                memory_bytes: 64 << 20,
                cache_bytes: self.cache.warmup_capacity().min(256 << 20),
                bytes_per_second: 32 << 20,
                timeout: self.startup_cache_warmup.get().unwrap().timeout,
            },
            true,
        )?;
        info!("startup cache warmup finished"; "engine" => self.get_engine_id(), "report" => ?report);
        Ok(())
    }

    pub(crate) fn save_cache_warmup(&self) -> anyhow::Result<()> {
        // Only running stores persist hints, not restore/compaction engines.
        if self.startup_cache_warmup.get().is_none() {
            return Ok(());
        }
        let shards: Vec<_> = self.shards.pin().keys().take(1024).copied().collect();
        let manifest = self.capture_cache_warmup(
            &shards,
            &CaptureLimits {
                shards: 1024,
                tables: 65_536,
                index_entries: 1_000_000,
                manifest_bytes: MAX_RECORDS * CAPTURE_BYTES_PER_RECORD,
                timeout: Duration::from_secs(1),
            },
        )?;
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

    /// Captures resident current-version WRITE_CF L1+ blocks from an explicit
    /// bounded cohort, without disk reads or foreground cache-access
    /// accounting.
    pub fn capture_cache_warmup(
        &self,
        shards: &[u64],
        limits: &CaptureLimits,
    ) -> table::Result<CacheWarmupManifest> {
        let capacity = limits.manifest_bytes / CAPTURE_BYTES_PER_RECORD;
        if capacity == 0
            || capacity > MAX_RECORDS
            || limits.shards == 0
            || limits.shards > 1024
            || limits.tables == 0
            || limits.tables > 65_536
            || limits.index_entries == 0
            || limits.index_entries > 1_000_000
            || limits.timeout.is_zero()
            || limits.timeout > Duration::from_secs(5)
        {
            return Err(invalid("invalid cache capture limits"));
        }
        let deadline = Instant::now() + limits.timeout;
        let mut manifest = CacheWarmupManifest {
            version: MANIFEST_VERSION,
            engine: self.get_engine_id(),
            records: Vec::with_capacity(capacity),
            capture: CaptureStats::default(),
        };
        let mut keys = HashSet::with_capacity(capacity);
        // Only selected files enter this set, keeping it bounded by record count.
        let mut files = HashSet::with_capacity(capacity);
        'capture: for id in shards {
            if manifest.capture.shards >= limits.shards || Instant::now() >= deadline {
                manifest.capture.limit_reached = true;
                break;
            }
            manifest.capture.shards += 1;
            let Some(shard) = self.get_shard(*id) else {
                continue;
            };
            let data = shard.get_data();
            for (level, tables) in data.cfs[WRITE_CF].levels.iter().enumerate() {
                for (table_slot, table) in tables.tables.iter().enumerate() {
                    if manifest.capture.tables >= limits.tables || Instant::now() >= deadline {
                        manifest.capture.limit_reached = true;
                        break 'capture;
                    }
                    manifest.capture.tables += 1;
                    if files.contains(&table.id()) || table.warmup_local_file().is_none() {
                        continue;
                    }
                    let Some(index) = table.warmup_cached_index() else {
                        continue;
                    };
                    manifest.capture.indexes += 1;
                    let source = Source {
                        shard: shard.id,
                        incarnation: shard.ver,
                        keyspace: shard.keyspace_id,
                        level,
                        table_slot,
                        file: table.id(),
                    };
                    let (index_key, index_item) = table.warmup_index_item(index.clone());
                    let index_weight = BlockCache::warmup_weight(&index_key, &index_item);
                    for position in 0..index.num_blocks() {
                        if manifest.capture.index_entries >= limits.index_entries
                            || manifest.records.len() == capacity
                            || Instant::now() >= deadline
                        {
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
                        if files.insert(source.file) {
                            manifest.capture.selected_read_bytes += table.current_index_size();
                            manifest.capture.selected_cache_bytes += index_weight;
                        }
                        manifest.records.push(Record {
                            source: source.clone(),
                            position: position as u32,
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
        Ok(manifest)
    }

    /// Replays one manifest with a caller deadline independent of disk
    /// progress. A timed-out worker retains the engine's single replay slot
    /// and resources.
    pub fn replay_cache_warmup(
        &self,
        manifest: CacheWarmupManifest,
        mode: WarmupMode,
        budget: WarmupBudget,
    ) -> table::Result<WarmupReport> {
        self.replay_cache_warmup_inner(manifest, mode, budget, false)
    }

    fn replay_cache_warmup_inner(
        &self,
        mut manifest: CacheWarmupManifest,
        mode: WarmupMode,
        budget: WarmupBudget,
        startup: bool,
    ) -> table::Result<WarmupReport> {
        let manifest_memory =
            manifest.records.capacity() * size_of::<Record>() + size_of::<CacheWarmupManifest>();
        if manifest.version != MANIFEST_VERSION
            || manifest.engine != self.get_engine_id()
            || manifest.records.len() > MAX_RECORDS
            || manifest_memory >= budget.memory_bytes
            || budget.memory_bytes > 64 << 20
            || budget.read_bytes == 0
            || budget.read_bytes > 256 << 20
            || budget.read_operations == 0
            || budget.read_operations > 1_000_000
            || budget.cache_bytes == 0
            || budget.cache_bytes > 256 << 20
            || budget.bytes_per_second == 0
            || budget.bytes_per_second > 256 << 20
            || budget.timeout.is_zero()
            || budget.timeout > STARTUP_TIMEOUT
        {
            return Err(invalid("invalid warmup manifest or budget"));
        }
        if self.shutting_down.load(Ordering::Acquire)
            || self
                .cache_warmup_running
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
        {
            return Err(invalid("cache warmup is busy or engine is shutting down"));
        }
        let slot = WorkerSlot(self.core.clone());
        let timeout = budget.timeout;
        let (started, report) = if startup {
            let state = self.startup_cache_warmup.get().unwrap();
            (state.started, state.report.clone())
        } else {
            (
                Instant::now(),
                Arc::new(Mutex::new(WarmupReport {
                    worker_running: true,
                    ..Default::default()
                })),
            )
        };
        let mut replay = Replay {
            engine: self.clone(),
            budget,
            mode,
            started,
            report: report.clone(),
            manifest_memory,
            selected_weight: 0,
            stop_at_majority: startup,
        };
        let (tx, rx) = mpsc::channel();
        let worker = move || {
            if startup {
                // Count only live, decodable blocks, without IO or key resolution.
                manifest.records.retain(|record| {
                    replay
                        .resolve(&record.source)
                        .is_some_and(|table| table.warmup_encryption_key().is_ok())
                });
                replay.report.lock().planned_weight = manifest
                    .records
                    .iter()
                    .map(|record| BlockCache::warmup_payload_weight(record.decoded_len))
                    .fold(0, u64::saturating_add);
            }
            replay.run(&manifest);
            // Release the plan before making another worker admissible.
            drop(manifest);
            drop(slot);
            replay.report.lock().worker_running = false;
            let _ = tx.send(());
        };
        if startup {
            // Already on the startup worker. Transfer admission observes the
            // shared progress/deadline without waiting for this call to return.
            worker();
        } else {
            thread::Builder::new()
                .name("cache-warmup".to_owned())
                .spawn_wrapper(worker)
                .map_err(|err| invalid(&err.to_string()))?;
            if rx
                .recv_timeout(timeout.saturating_sub(started.elapsed()))
                .is_err()
            {
                report.lock().timed_out = true;
            }
        }
        let result = report.lock().clone();
        Ok(result)
    }
}

fn startup_timeout() -> Duration {
    fail::fail_point!("cache_warmup_startup_timeout", |ms| {
        Duration::from_millis(ms.unwrap().parse().unwrap())
    });
    STARTUP_TIMEOUT
}

struct WorkerSlot(Arc<EngineCore>);
impl Drop for WorkerSlot {
    fn drop(&mut self) {
        self.0.cache_warmup_running.store(false, Ordering::Release);
    }
}

struct Replay {
    engine: Engine,
    budget: WarmupBudget,
    mode: WarmupMode,
    started: Instant,
    report: Arc<Mutex<WarmupReport>>,
    manifest_memory: usize,
    selected_weight: u64,
    stop_at_majority: bool,
}

impl Replay {
    fn stopped(&self) -> bool {
        self.engine.shutting_down.load(Ordering::Acquire)
            || self.started.elapsed() >= self.budget.timeout
            || (self.stop_at_majority && self.report.lock().mostly_warmed())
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
        let fits = bytes
            <= self
                .budget
                .memory_bytes
                .saturating_sub(self.manifest_memory);
        if !fits {
            self.report.lock().budget_exhausted = true;
        }
        fits
    }

    fn read(&mut self, file: &dyn File, offset: u64, length: usize) -> table::Result<Bytes> {
        if offset
            .checked_add(length as u64)
            .is_none_or(|end| end > file.size())
        {
            return Err(table::Error::InvalidFileSize);
        }
        let mut report = self.report.lock();
        if length as u64 > self.budget.read_bytes.saturating_sub(report.read_bytes)
            || report.read_operations >= self.budget.read_operations
        {
            report.budget_exhausted = true;
            return Err(invalid("warmup read budget exhausted"));
        }
        // Pace before each operation, including the first, without refunding
        // failed reads or duplicates. Sleep in cancellable short intervals.
        let due = Duration::from_secs_f64(
            (report.read_bytes + length as u64) as f64 / self.budget.bytes_per_second as f64,
        );
        drop(report);
        while !self.stopped()
            && (self.started.elapsed() < due
                || tikv_util::sys::memory_usage_reaches_high_water(&mut 0))
        {
            thread::sleep(Duration::from_millis(5));
        }
        if self.stopped() {
            return Err(invalid("warmup cancelled"));
        }
        report = self.report.lock();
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

    fn publish(&self, source: &Source, key: BlockCacheKey, item: CacheItem) {
        if matches!(self.mode, WarmupMode::OsOnly) || self.stopped() {
            return;
        }
        fail::fail_point!("cache_warmup_before_publish");
        let weight = BlockCache::warmup_weight(&key, &item);
        let capacity = self.engine.cache.warmup_capacity();
        let inserted_weight = self.report.lock().inserted_weight;
        if weight
            > self
                .budget
                .cache_bytes
                .min(capacity)
                .saturating_sub(inserted_weight)
            || tikv_util::sys::memory_usage_reaches_high_water(&mut 0)
        {
            self.report.lock().budget_exhausted = true;
        } else if self.resolve(source).is_none() {
            self.report.lock().stale_blocks += 1;
        } else if !self.stopped() && self.engine.cache.publish_warmup(key, item) {
            let mut report = self.report.lock();
            report.inserted_weight += weight;
            report.inserted_items += 1;
        } else {
            self.report.lock().skipped_publications += 1;
        }
    }

    fn run(&mut self, manifest: &CacheWarmupManifest) {
        for records in manifest.records.chunk_by(|a, b| a.source == b.source) {
            if self.stopped() {
                break;
            }
            let source = &records[0].source;
            let Some(table) = self.resolve(source) else {
                self.report.lock().stale_blocks += records.len() as u64;
                continue;
            };
            if matches!(self.mode, WarmupMode::QuickCache) && table.warmup_encryption_key().is_err()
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
            let index_len = table.current_index_size() as usize;
            let index_weight = BlockCache::warmup_payload_weight(index_len + size_of::<Index>());
            let remaining = self.budget.cache_bytes.saturating_sub(self.selected_weight);
            if !records.iter().any(|record| {
                index_weight.saturating_add(BlockCache::warmup_payload_weight(record.decoded_len))
                    <= remaining
            }) {
                self.report.lock().budget_exhausted = true;
                continue;
            }
            if !self.memory_fits(index_len + size_of::<Index>()) {
                continue;
            }
            let index = self
                .read(file.as_ref(), table.index_offset() as u64, index_len)
                .and_then(|raw| table.warmup_decode_index(raw));
            let index = match index {
                Ok(index) => index,
                Err(_) => {
                    self.report.lock().failed_blocks += records.len() as u64;
                    continue;
                }
            };
            let (index_key, index_item) = table.warmup_index_item(index.clone());
            self.selected_weight += index_weight;
            self.publish(source, index_key, index_item);
            for record in records {
                if self.stopped() {
                    break;
                }
                let result = self.replay_block(&table, file.as_ref(), &index, record);
                if result.is_err() {
                    self.report.lock().failed_blocks += 1;
                }
            }
        }
        if self.started.elapsed() >= self.budget.timeout {
            self.report.lock().timed_out = true;
        }
    }

    fn replay_block(
        &mut self,
        table: &SsTable,
        file: &dyn File,
        index: &Index,
        record: &Record,
    ) -> table::Result<()> {
        if self.resolve(&record.source).is_none() {
            self.report.lock().stale_blocks += 1;
            return Ok(());
        }
        let (key, offset, length) = table.warmup_block_location(index, record.position)?;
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
        if weight > self.budget.cache_bytes.saturating_sub(self.selected_weight) {
            self.report.lock().budget_exhausted = true;
            return Err(invalid("warmup cache budget exhausted"));
        }
        self.selected_weight += weight;
        let raw = self.read(file, offset as u64, length)?;
        if matches!(self.mode, WarmupMode::QuickCache) {
            let block = table.warmup_decode_block(raw, key, offset, record.decoded_len)?;
            self.publish(&record.source, key, CacheItem::Block(block));
            if self.engine.cache.peek_warmup(&key).is_some() {
                self.report.lock().warmed_weight += weight;
            }
        }
        self.report.lock().completed_blocks += 1;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
