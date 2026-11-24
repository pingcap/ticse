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
    collections::{HashMap, HashSet, VecDeque, hash_map::Entry},
    fs,
    io::{BufReader, BufWriter, Write},
    mem::size_of,
    sync::{Arc, atomic::Ordering},
    thread,
    time::{Duration, Instant},
};

use bytes::Bytes;
use cloud_encryption::EncryptionKey;
use parking_lot::Mutex;
use serde::de::{SeqAccess, Visitor};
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
    /// Resident candidates whose recorded file has no eligible local WRITE_CF
    /// L1+ source. Includes removed files and files in other CFs or levels.
    #[serde(default)]
    pub unmatched_source_bytes: u64,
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

#[derive(Clone, Debug)]
struct Record {
    // Version 1 stored a block position; None adds a resident filter in v2.
    position: Option<u32>,
    key: BlockCacheKey,
    decoded_len: usize,
}

impl Record {
    fn weight(&self) -> u64 {
        BlockCache::warmup_payload_weight(self.decoded_len)
    }
}

/// One SST task owns its records, which are freed when its worker finishes.
#[derive(Clone, Debug)]
struct TableRecords {
    source: Source,
    records: Vec<Record>,
}

/// Versioned, identity-only resident snapshot. Metadata scales with the number
/// of resident items; cached payloads are not retained here. Replay validates
/// live identities and physical ranges before reading SST data.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CacheWarmupManifest {
    version: u32,
    engine: u64,
    #[serde(rename = "records", with = "manifest_records")]
    tables: VecDeque<TableRecords>,
    pub capture: CaptureStats,
}

// Preserve the flat v1/v2 disk format without building a second flat array.
mod manifest_records {
    use super::*;

    #[derive(Serialize, Deserialize)]
    struct Entry<S> {
        source: S,
        position: Option<u32>,
        key: BlockCacheKey,
        decoded_len: usize,
    }

    pub fn serialize<S: serde::Serializer>(
        tables: &VecDeque<TableRecords>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(tables.iter().flat_map(|table| {
            table.records.iter().map(move |r| Entry {
                source: &table.source,
                position: r.position,
                key: r.key,
                decoded_len: r.decoded_len,
            })
        }))
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<VecDeque<TableRecords>, D::Error> {
        struct Tables;
        impl<'de> Visitor<'de> for Tables {
            type Value = VecDeque<TableRecords>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("cache warmup records")
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut tables = VecDeque::<TableRecords>::new();
                while let Some(entry) = seq.next_element::<Entry<Source>>()? {
                    if tables.back().is_none_or(|t| t.source != entry.source) {
                        tables.push_back(TableRecords {
                            source: entry.source,
                            records: Vec::new(),
                        });
                    }
                    tables.back_mut().unwrap().records.push(Record {
                        position: entry.position,
                        key: entry.key,
                        decoded_len: entry.decoded_len,
                    });
                }
                Ok(tables)
            }
        }
        deserializer.deserialize_seq(Tables)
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
    /// Expected data-block and filter cache weight after filtering unusable
    /// references. None means startup has not finished selecting work.
    planned_weight: Option<u64>,
    /// Successfully warmed data-block and filter cache weight.
    warmed_weight: u64,
}

impl WarmupReport {
    fn mostly_warmed(&self) -> bool {
        self.planned_weight
            .is_some_and(|weight| self.warmed_weight >= weight - weight / 10)
    }
}

pub(crate) struct StartupWarmup {
    deadline: Instant,
    report: Arc<Mutex<WarmupReport>>,
    // Serialize hint consumption and publication, independently of replay.
    manifest_lock: Mutex<()>,
}

impl StartupWarmup {
    fn new() -> Self {
        Self {
            deadline: Instant::now() + startup_timeout(),
            report: Default::default(),
            manifest_lock: Mutex::new(()),
        }
    }

    fn ready(&self) -> bool {
        Instant::now() >= self.deadline || self.report.lock().mostly_warmed()
    }
}

fn invalid(message: &str) -> table::Error {
    table::Error::Other(message.to_owned())
}

impl Engine {
    /// Starts one background replay after store recovery. Missing or invalid
    /// cache hints simply release leader-transfer admission.
    pub fn start_cache_warmup(&self) {
        if self.opts.for_restore || self.cache.warmup_limits().0 == 0 {
            return;
        }
        if self.startup_cache_warmup.set(StartupWarmup::new()).is_err() {
            return;
        }
        let engine = self.clone();
        let state = self.startup_cache_warmup.get().unwrap();
        let report = state.report.clone();
        let result = thread::Builder::new()
            .name("cache-warmup".to_owned())
            .spawn_wrapper(move || {
                let result = engine.restore_cache_warmup();
                report.lock().planned_weight.get_or_insert(0);
                if let Err(err) = result {
                    warn!("skip startup cache warmup"; "engine" => engine.get_engine_id(), "error" => %err);
                }
            });
        if let Err(err) = result {
            state.report.lock().planned_weight = Some(0);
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
        let state = self.startup_cache_warmup.get().unwrap();
        let guard = state.manifest_lock.lock();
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
        let manifest = serde_json::from_reader(BufReader::new(file))?;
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

    /// Joins resident block and filter identities to live, local WRITE_CF L1+
    /// files. Capturing a hint never opens a file or loads an evicted index.
    pub fn capture_cache_warmup(&self) -> CacheWarmupManifest {
        let mut manifest = CacheWarmupManifest {
            version: MANIFEST_VERSION,
            engine: self.get_engine_id(),
            tables: VecDeque::new(),
            capture: CaptureStats::default(),
        };
        let mut by_file = HashMap::<u64, Vec<Record>>::new();
        let mut candidate_weight = 0;
        let mut seen = HashSet::new();
        self.cache
            .visit_warmup_items(|file, position, key, decoded_len| {
                // A fill racing the cache walk can reinsert an evicted key in a
                // later slot. Keep one record per logical cache identity.
                if !seen.insert(key) {
                    return;
                }
                by_file.entry(file).or_default().push(Record {
                    position,
                    key,
                    decoded_len,
                });
                candidate_weight += BlockCache::warmup_payload_weight(decoded_len);
            });
        drop(seen);
        for (_, shard) in self.shards.pin().iter() {
            if by_file.is_empty() {
                break;
            }
            let data = shard.get_data();
            for (level, tables) in data.cfs[WRITE_CF].levels.iter().enumerate() {
                for (table_slot, table) in tables.tables.iter().enumerate() {
                    let Entry::Occupied(entry) = by_file.entry(table.id()) else {
                        continue;
                    };
                    if table.warmup_local_file().is_none() {
                        continue;
                    }
                    // Removing the group selects a single live owner for shared SSTs.
                    let mut records = entry.remove();
                    let filter_key = table.filter_cache_key();
                    records.retain(|r| r.position.is_some() || r.key == filter_key);
                    if records.is_empty() {
                        continue;
                    }
                    // Budget the explicit filter before its dependent blocks and
                    // replay data in physical order despite cache iteration order.
                    records.sort_unstable_by_key(|r| r.position);
                    let filters = usize::from(records[0].position.is_none());
                    manifest.capture.selected_filters += filters;
                    manifest.capture.selected_blocks += records.len() - filters;
                    manifest.capture.selected_cache_bytes +=
                        records.iter().map(Record::weight).sum::<u64>();
                    let source = Source {
                        shard: shard.id,
                        incarnation: shard.ver,
                        keyspace: shard.keyspace_id,
                        level,
                        table_slot,
                        file: table.id(),
                    };
                    manifest.tables.push_back(TableRecords { source, records });
                }
            }
        }
        manifest.capture.unmatched_source_bytes =
            candidate_weight - manifest.capture.selected_cache_bytes;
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
        // Select live, local, decodable blocks that fit the actual cache,
        // including their index and filter dependencies. No IO or key resolution here.
        let (mut remaining, item_limit) = self.cache.warmup_limits();
        let mut planned_weight = 0;
        manifest.tables.retain_mut(|task| {
            let Some(table) = task
                .source
                .resolve(self)
                .filter(|t| t.warmup_local_file().is_some())
            else {
                return false;
            };
            let key_ready = table.warmup_encryption_key().is_ok();
            // Dependencies that cannot reside in the cache only need private scratch space.
            let resident = |encoded, overhead| {
                let weight = BlockCache::warmup_payload_weight(encoded + overhead);
                if encoded > 0 && weight <= item_limit {
                    weight
                } else {
                    0
                }
            };
            let mut index = resident(table.current_index_size() as usize, size_of::<Index>());
            let mut filter = resident(table.filter_size() as usize, size_of::<xorf::BinaryFuse8>());
            task.records.retain(|record| {
                let payload = record.weight();
                let data = record.position.is_some();
                if payload > item_limit
                    || (data && !key_ready)
                    || (!data && table.filter_size() == 0)
                {
                    return false;
                }
                let cost = if data {
                    payload.saturating_add(index).saturating_add(filter)
                } else {
                    payload
                };
                if cost > remaining {
                    return false;
                }
                remaining -= cost;
                planned_weight += payload;
                filter = 0;
                if data {
                    index = 0;
                }
                true
            });
            !task.records.is_empty()
        });
        state.report.lock().planned_weight = Some(planned_weight);
        let concurrency =
            warmup_concurrency(self.cache_warmup_concurrency, SysQuota::cpu_cores_quota())
                .min(manifest.tables.len());
        let replay = Arc::new(Replay {
            engine: self.clone(),
            deadline: state.deadline,
            report: state.report.clone(),
            pending: Mutex::new(manifest.tables),
            item_limit,
        });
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
        Ok(state.report.lock().clone())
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
    item_limit: u64,
    deadline: Instant,
    report: Arc<Mutex<WarmupReport>>,
    pending: Mutex<VecDeque<TableRecords>>,
}

impl Source {
    // Slots are hints. Ingest and compaction can move the same immutable SST.
    fn resolve(&mut self, engine: &Engine) -> Option<SsTable> {
        let shard = engine.get_shard(self.shard)?;
        if shard.ver != self.incarnation || shard.keyspace_id != self.keyspace {
            return None;
        }
        let data = shard.get_data();
        let levels = &data.cfs[WRITE_CF].levels;
        if let Some(table) = levels
            .get(self.level)
            .and_then(|level| level.tables.get(self.table_slot))
            .filter(|t| t.id() == self.file)
        {
            return Some(table.clone());
        }
        for (level, l) in levels.iter().enumerate() {
            if let Some((slot, table)) = l
                .tables
                .iter()
                .enumerate()
                .find(|(_, t)| t.id() == self.file)
            {
                (self.level, self.table_slot) = (level, slot);
                return Some(table.clone());
            }
        }
        None
    }
}

impl Replay {
    fn stopped(&self) -> bool {
        self.engine.shutting_down.load(Ordering::Acquire)
            || Instant::now() >= self.deadline
            || self.report.lock().mostly_warmed()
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

    fn publish(&self, source: &mut Source, key: BlockCacheKey, item: CacheItem) -> bool {
        if self.stopped() {
            return false;
        }
        if source.resolve(&self.engine).is_none() {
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
            let Some(mut task) = self.pending.lock().pop_front() else {
                break;
            };
            let mut records = task.records.as_slice();
            if self.replay_table(&mut task.source, &mut records).is_err() {
                self.report.lock().failed_blocks += records.len() as u64;
            }
        }
        // Release unstarted tasks when another worker is still blocked in IO.
        self.pending.lock().clear();
        if Instant::now() >= self.deadline {
            self.report.lock().timed_out = true;
        }
    }

    fn replay_table(&self, source: &mut Source, records: &mut &[Record]) -> table::Result<()> {
        let local = source
            .resolve(&self.engine)
            .and_then(|table| table.warmup_local_file().map(|file| (table, file)));
        let Some((table, mut file)) = local else {
            self.report.lock().stale_blocks += records.len() as u64;
            return Ok(());
        };
        // A private FD cache opens lazily and never claims a foreground initializer.
        if let Some(path) = file.path() {
            file = Arc::new(LocalFile::open_ext(
                file.id(),
                path,
                Some(file.size()),
                Some(FdCache::new(2)),
                false,
            )?);
        }
        let file = file.as_ref();
        // A captured filter, when present, precedes its data blocks. Advance
        // past it only after success so a later index error counts just the data.
        let filter = records.first().filter(|r| r.position.is_none());
        self.replay_filter(&table, file, source, filter)?;
        if filter.is_some() {
            *records = &records[1..];
        }
        if records.is_empty() || self.stopped() {
            return Ok(());
        }
        let key = table
            .warmup_encryption_key()
            .map_err(|err| table::Error::Other(err.to_string()))?;
        let index_len = table.current_index_size() as usize;
        let index = match table.warmup_cached_index() {
            Some(index) => index,
            None => {
                let raw = self.read(file, table.index_offset() as u64, index_len)?;
                table.warmup_decode_index(raw)?
            }
        };
        self.publish(
            source,
            table.index_cache_key(),
            CacheItem::Index(index.clone()),
        );
        for (i, record) in records.iter().enumerate() {
            if self.stopped() {
                break;
            }
            if source.resolve(&self.engine).is_none() {
                self.report.lock().stale_blocks += (records.len() - i) as u64;
                break;
            }
            if self
                .replay_block(&table, file, source, &index, record, key.as_ref())
                .is_err()
            {
                self.report.lock().failed_blocks += 1;
            }
        }
        Ok(())
    }

    fn replay_filter(
        &self,
        table: &SsTable,
        file: &dyn File,
        source: &mut Source,
        record: Option<&Record>,
    ) -> table::Result<()> {
        let length = table.filter_size();
        // The on-disk filter is a lower bound on its cache weight. An
        // oversized implicit filter has no use as a private data dependency.
        if length == 0 || (record.is_none() && length > self.item_limit) {
            return Ok(());
        }
        let key = table.filter_cache_key();
        let item = if let Some(item @ CacheItem::Filter(_)) = self.engine.cache.peek_warmup(&key) {
            item
        } else {
            let raw = self.read(file, table.filter_offset() as u64, length as usize)?;
            table.warmup_decode_filter(raw)?
        };
        let size = item.size();
        if self.publish(source, key, item) {
            let mut report = self.report.lock();
            report.completed_filters += 1;
            if let Some(record) = record {
                if record.key != key || record.decoded_len != size {
                    report.failed_blocks += 1;
                } else {
                    report.warmed_weight += BlockCache::warmup_payload_weight(size);
                }
            }
        }
        Ok(())
    }

    fn replay_block(
        &self,
        table: &SsTable,
        file: &dyn File,
        source: &mut Source,
        index: &Index,
        record: &Record,
        encryption_key: Option<&EncryptionKey>,
    ) -> table::Result<()> {
        let position = record
            .position
            .ok_or_else(|| invalid("unexpected filter in data records"))?;
        let (key, offset, length) = table.warmup_block_location(index, position)?;
        if key != record.key {
            return Err(invalid("warmup block identity mismatch"));
        }
        let cached = self
            .engine
            .cache
            .peek_warmup(&key)
            .and_then(CacheItem::into_block);
        let block = match cached {
            Some(block) => block,
            None => {
                let raw = self.read(file, offset as u64, length)?;
                table.warmup_decode_block(raw, key, offset, record.decoded_len, encryption_key)?
            }
        };
        if block.len() != record.decoded_len {
            return Err(table::Error::InvalidFileSize);
        }
        let warmed = self.publish(
            source,
            key,
            CacheItem::SstBlock {
                file: source.file,
                position,
                bytes: block,
            },
        );
        let mut report = self.report.lock();
        if warmed {
            report.warmed_weight += record.weight();
        }
        report.completed_blocks += 1;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
