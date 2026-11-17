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
    io::{BufReader, BufWriter, Write},
    mem::size_of,
    sync::{Arc, atomic::Ordering},
    thread,
    time::{Duration, Instant},
};

use bytes::Bytes;
use parking_lot::Mutex;
use serde::de::{self, DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor};
use tikv_util::sys::{self, SysQuota, thread::StdThreadBuildWrapper};

use crate::{
    Engine, WRITE_CF,
    table::{
        self,
        file::{FdCache, File, LocalFile},
        sstable::{BlockCache, BlockCacheKey, CacheItem, Index, SsTable},
    },
};

const MANIFEST_VERSION: u32 = 2;
const MANIFEST_FILE: &str = "cache-warmup.json";
const STARTUP_TIMEOUT: Duration = Duration::from_secs(5 * 60);

/// Coverage of the resident-block snapshot taken during shutdown.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CaptureStats {
    pub selected_blocks: usize,
    #[serde(default)]
    pub selected_filters: usize,
    pub selected_cache_bytes: u64,
    #[serde(default)]
    pub truncated: bool,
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

/// Versioned, identity-only resident snapshot. Metadata scales with the number
/// of resident items; cached payloads are not retained here. Replay validates
/// live identities and physical ranges before reading SST data.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CacheWarmupManifest {
    version: u32,
    engine: u64,
    records: Vec<Record>,
    pub capture: CaptureStats,
}

fn manifest_record_limit(cache_capacity: u64) -> usize {
    // A quarter of the cache is available for manifest metadata. Four record
    // widths cover Vec growth (old + new allocation) and both deduplication sets.
    (cache_capacity / 4 / (4 * size_of::<Record>()) as u64) as usize
}

// Keep the existing JSON format while bounding allocation before loading
// records. Excess records are parsed without retaining them, including after
// downsizing.
struct ManifestReader(usize);

impl<'de> Visitor<'de> for ManifestReader {
    type Value = CacheWarmupManifest;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a cache warmup manifest")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        #[derive(Deserialize)]
        #[serde(field_identifier, rename_all = "snake_case")]
        enum Field {
            Version,
            Engine,
            Records,
            Capture,
            #[serde(other)]
            Ignore,
        }
        let (mut version, mut engine, mut records, mut capture) = (None, None, None, None);
        while let Some(field) = map.next_key()? {
            match field {
                Field::Version => version = Some(map.next_value()?),
                Field::Engine => engine = Some(map.next_value()?),
                Field::Capture => capture = Some(map.next_value::<CaptureStats>()?),
                Field::Records => {
                    if records.is_some() {
                        return Err(de::Error::duplicate_field("records"));
                    }
                    records = Some(map.next_value_seed(RecordReader(self.0))?);
                }
                Field::Ignore => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        let (records, truncated) = records.ok_or_else(|| de::Error::missing_field("records"))?;
        let mut capture = capture.ok_or_else(|| de::Error::missing_field("capture"))?;
        capture.truncated |= truncated;
        Ok(CacheWarmupManifest {
            version: version.ok_or_else(|| de::Error::missing_field("version"))?,
            engine: engine.ok_or_else(|| de::Error::missing_field("engine"))?,
            records,
            capture,
        })
    }
}

struct RecordReader(usize);

impl<'de> DeserializeSeed<'de> for RecordReader {
    type Value = (Vec<Record>, bool);

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_seq(self)
    }
}

impl<'de> Visitor<'de> for RecordReader {
    type Value = (Vec<Record>, bool);

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("cache warmup records")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut records = Vec::with_capacity(self.0.min(1));
        while records.len() < self.0 {
            let Some(record) = seq.next_element()? else {
                return Ok((records, false));
            };
            records.push(record);
        }
        let mut truncated = false;
        while seq.next_element::<IgnoredAny>()?.is_some() {
            truncated = true;
        }
        Ok((records, truncated))
    }
}

/// Progress of the single automatic startup replay. A synchronous read may
/// remain in flight after the transfer-admission deadline.
#[derive(Clone, Debug, Default)]
struct WarmupReport {
    read_bytes: u64,
    read_operations: u64,
    completed_blocks: u64,
    completed_filters: u64,
    stale_blocks: u64,
    failed_blocks: u64,
    timed_out: bool,
    worker_running: bool,
    /// Expected data-block and filter cache weight after filtering unusable
    /// references.
    planned_weight: u64,
    /// Successfully warmed data-block and filter cache weight.
    warmed_weight: u64,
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
    // Serialize hint consumption and publication, independently of replay.
    manifest_lock: Mutex<()>,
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
            manifest_lock: Mutex::new(()),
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
                engine.startup_cache_warmup.get().unwrap().report.lock().worker_running = false;
                if let Err(err) = result {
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
        let guard = self
            .startup_cache_warmup
            .get()
            .unwrap()
            .manifest_lock
            .lock();
        if self.shutting_down.load(Ordering::Acquire) {
            return Ok(());
        }
        let file = match fs::File::open(&path) {
            Ok(file) => file,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(err.into()),
        };
        // Consume the hint once; a crash during this startup must not replay an
        // old working set on every later restart.
        fail::fail_point!("cache_warmup_hint_opened");
        fs::remove_file(&path)?;
        drop(guard);
        let mut deserializer = serde_json::Deserializer::from_reader(BufReader::new(file));
        let manifest = serde::Deserializer::deserialize_map(
            &mut deserializer,
            ManifestReader(manifest_record_limit(self.cache.warmup_capacity())),
        )?;
        deserializer.end()?;
        if manifest.capture.truncated {
            info!("startup cache warmup manifest truncated"; "records" => manifest.records.len());
        }
        let report = self.replay_cache_warmup(manifest)?;
        info!("startup cache warmup finished"; "engine" => self.get_engine_id(), "report" => ?report);
        Ok(())
    }

    pub(crate) fn save_cache_warmup(&self) -> anyhow::Result<()> {
        // Only running stores persist hints, not restore/compaction engines.
        let Some(state) = self.startup_cache_warmup.get() else {
            return Ok(());
        };
        let manifest = self.capture_cache_warmup();
        let path = self.opts.local_dirs[0].join(MANIFEST_FILE);
        let temporary = path.with_extension("tmp");
        let mut writer = BufWriter::new(fs::File::create(&temporary)?);
        serde_json::to_writer(&mut writer, &manifest)?;
        writer.flush()?;
        drop(writer);
        fail::fail_point!("cache_warmup_before_hint_publish");
        let guard = state.manifest_lock.lock();
        fs::rename(temporary, path)?;
        drop(guard);
        info!("saved restart cache warmup"; "engine" => self.get_engine_id(), "capture" => ?manifest.capture);
        Ok(())
    }

    /// Captures resident WRITE_CF L1+ blocks and filters without updating
    /// access accounting. Reads missing indexes locally to locate resident
    /// data blocks. Manifest metadata is capped at a quarter of cache
    /// capacity.
    pub fn capture_cache_warmup(&self) -> CacheWarmupManifest {
        let record_limit = manifest_record_limit(self.cache.warmup_capacity());
        let mut manifest = CacheWarmupManifest {
            version: MANIFEST_VERSION,
            engine: self.get_engine_id(),
            records: Vec::with_capacity(record_limit.min(1)),
            capture: CaptureStats::default(),
        };
        let mut keys = HashSet::new();
        // Only selected files enter this set, keeping it bounded by record count.
        let mut files = HashSet::new();
        for (_, shard) in self.shards.pin().iter() {
            let data = shard.get_data();
            for (level, tables) in data.cfs[WRITE_CF].levels.iter().enumerate() {
                for (table_slot, table) in tables.tables.iter().enumerate() {
                    if files.contains(&table.id()) {
                        continue;
                    }
                    let Some(file) = table.warmup_local_file() else {
                        continue;
                    };
                    let source = Source {
                        shard: shard.id,
                        incarnation: shard.ver,
                        keyspace: shard.keyspace_id,
                        level,
                        table_slot,
                        file: table.id(),
                    };
                    let (filter_key, ..) = table.warmup_filter_location();
                    let cached_filter = self
                        .cache
                        .peek_warmup(&filter_key)
                        .filter(|item| matches!(item, CacheItem::Filter(_)));
                    if let Some(item) = cached_filter {
                        if manifest.records.len() == record_limit {
                            manifest.capture.truncated = true;
                            return manifest;
                        }
                        manifest.records.push(Record {
                            source: source.clone(),
                            position: None,
                            key: filter_key,
                            decoded_len: item.size(),
                        });
                        files.insert(source.file);
                        manifest.capture.selected_filters += 1;
                        manifest.capture.selected_cache_bytes +=
                            BlockCache::warmup_weight(&filter_key, &item);
                    }
                    let Some(index) = table.warmup_cached_index().or_else(|| {
                        file.read(
                            table.index_offset() as u64,
                            table.current_index_size() as usize,
                        )
                        .and_then(|raw| table.warmup_decode_index(raw))
                        .ok()
                    }) else {
                        continue;
                    };
                    let records_before = manifest.records.len();
                    for position in 0..index.num_blocks() {
                        let Ok((key, ..)) = table.warmup_block_location(&index, position as u32)
                        else {
                            continue;
                        };
                        let Some(CacheItem::Block(block)) = self.cache.peek_warmup(&key) else {
                            continue;
                        };
                        if keys.contains(&key) {
                            continue;
                        }
                        if manifest.records.len() == record_limit {
                            manifest.capture.truncated = true;
                            return manifest;
                        }
                        keys.insert(key);
                        let decoded_len = block.len();
                        let weight = BlockCache::warmup_weight(&key, &CacheItem::Block(block));
                        manifest.records.push(Record {
                            source: source.clone(),
                            position: Some(position as u32),
                            key,
                            decoded_len,
                        });
                        manifest.capture.selected_blocks += 1;
                        manifest.capture.selected_cache_bytes += weight;
                    }
                    if manifest.records.len() > records_before {
                        files.insert(source.file);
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
        if !(1..=MANIFEST_VERSION).contains(&manifest.version)
            || manifest.engine != self.get_engine_id()
        {
            return Err(invalid("invalid warmup manifest"));
        }
        let state = self.startup_cache_warmup.get().unwrap();
        let mut replay = Replay {
            engine: self.clone(),
            started: state.started,
            timeout: state.timeout,
            report: state.report.clone(),
            records: Vec::new(),
            next: Mutex::new(0),
        };
        // Select live, local, decodable blocks that fit the actual cache,
        // including their index and filter dependencies. No IO or key resolution here.
        let mut remaining = self.cache.warmup_capacity();
        let mut last_source = None;
        let mut last_table = None;
        let mut last_file = None;
        let mut index_selected = false;
        let mut filter_selected = false;
        manifest.records.retain(|record| {
            if last_source.as_ref() != Some(&record.source) {
                last_source = Some(record.source.clone());
                last_table = replay
                    .resolve(&record.source)
                    .filter(|table| table.warmup_local_file().is_some());
            }
            let Some(table) = &last_table else {
                return false;
            };
            if record.position.is_some() && table.warmup_encryption_key().is_err() {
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

    fn read(&self, file: &dyn File, offset: u64, length: usize) -> table::Result<Bytes> {
        // Ranges come from the validated footer or warmup_block_location.
        while !self.stopped() && tikv_util::sys::memory_usage_reaches_high_water(&mut 0) {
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
        if self.resolve(source).is_none() {
            self.report.lock().stale_blocks += 1;
            return false;
        }
        if !sys::memory_usage_reaches_high_water(&mut 0) {
            self.engine.cache.publish_warmup(key, item);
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
            // private cache instead, opening only on a cache miss and reusing
            // the known immutable file size.
            let file: Arc<dyn File> = if let Some(path) = file.path() {
                match LocalFile::open_ext(
                    file.id(),
                    path,
                    Some(file.size()),
                    Some(FdCache::new(2)),
                    false,
                ) {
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
        let index = match table.warmup_cached_index() {
            Some(index) => index,
            None => {
                let raw = self.read(file, table.index_offset() as u64, index_len)?;
                table.warmup_decode_index(raw)?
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
        Ok(())
    }

    fn replay_filter(
        &self,
        table: &SsTable,
        file: &dyn File,
        source: &Source,
    ) -> table::Result<Option<usize>> {
        let (key, offset, length) = table.warmup_filter_location();
        let item = if let Some(item @ CacheItem::Filter(_)) = self.engine.cache.peek_warmup(&key) {
            item
        } else {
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
        let block = if let Some(CacheItem::Block(block)) = self.engine.cache.peek_warmup(&key) {
            if block.len() != record.decoded_len {
                return Err(table::Error::InvalidFileSize);
            }
            block
        } else {
            let raw = self.read(file, offset as u64, length)?;
            table.warmup_decode_block(raw, key, offset, record.decoded_len)?
        };
        let weight = BlockCache::warmup_payload_weight(record.decoded_len);
        let warmed = self.publish(&record.source, key, CacheItem::Block(block));
        let mut report = self.report.lock();
        if warmed {
            report.warmed_weight += weight;
        }
        report.completed_blocks += 1;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
