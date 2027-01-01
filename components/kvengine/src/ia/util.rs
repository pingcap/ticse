// Copyright 2024 PingCAP, Inc.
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

use std::{
    collections::HashMap,
    fs,
    io::Write,
    os::unix::fs::FileExt,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};

use async_trait::async_trait;
use bytes::{Buf, Bytes};
use dashmap::DashMap;
use online_config::OnlineConfig;
use quick_cache::sync::{Cache, GuardResult};
use tikv_util::{
    config::{AbsoluteOrPercentSize, ReadableDuration, ReadableSize},
    sys::SysQuota,
};

use crate::{
    IoContext,
    disk_sync_progress::record_local_dir_sync_success,
    ia::{
        flow_control::{IA_IO_RATE_LIMITER_REFILL_PERIOD_DEF, IaIoRateLimiter},
        manager::{
            DiskBudgetConfig, IaManagerOptions, QueueOptions, validate_cache_capacity_ratio,
            validate_cache_capacity_shrink_step, validate_max_disk_usage,
        },
        types::SegmentHandle,
    },
    table::{Error, Result, file::LocalFile, get_local_dir},
};

pub const TEMPORARY_FILE_SUFFIX: &str = "tmp";

/// LocalStore is used to provide uniform access to both local disk and memory.
#[async_trait]
pub trait LocalStore: Send + Sync {
    /// Return the path of store. Will be `None` when it's in memory.
    fn main_paths(&self) -> &[PathBuf];

    fn init(&self) -> Result<()>;

    /// Return the existed keys & suffixes in the store from last startup.
    fn scan(&self) -> Result<HashMap<String /* suffix */, Vec<String> /* keys */>>;

    fn save(&self, file_id: u64, key: &str, data: Bytes) -> Result<()>;

    /// Read exactly `buf.len()` bytes into `buf` starting at `offset`.
    fn read_at(&self, file_id: u64, key: &str, buf: &mut [u8], offset: u64) -> Result<Option<()>>;

    fn read(&self, file_id: u64, key: &str, start_off: u64, end_off: u64) -> Result<Option<Bytes>>;

    fn remove(&self, file_id: u64, key: &str) -> Result<Option<()>>;

    /// Get a handle to hold the underlying data from being removed.
    fn handle(&self, file_id: u64, key: &str) -> Result<Option<SegmentHandle>>;
}

pub(crate) fn new_local_store(
    paths: Vec<PathBuf>,
    fd_cache_capacity: usize,
    io_limiter: IaIoRateLimiter,
) -> Arc<dyn LocalStore> {
    if !paths.is_empty() {
        Arc::new(LocalFileStore::new_with_io_limiter(
            paths,
            fd_cache_capacity,
            io_limiter,
        )) as _
    } else {
        Arc::new(LocalMemoryStore::default()) as _
    }
}

macro_rules! try_fs {
    ($e:expr) => {{
        match $e {
            Ok(f) => Ok(f),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Ok(None);
            }
            Err(err) => Err(err),
        }
    }};
}

macro_rules! try_open {
    ($path:expr) => {{ try_fs!(std::fs::File::open($path)) }};
}

#[macro_export]
macro_rules! try_some {
    ($expr:expr) => {{
        match $expr {
            Some(v) => v,
            None => return Ok(None),
        }
    }};
}

pub struct LocalFileStore {
    dirs: Vec<PathBuf>,
    fd_cache: Arc<Cache<String, Arc<std::fs::File>>>,
    io_limiter: IaIoRateLimiter,
}

impl LocalFileStore {
    pub fn new(dirs: Vec<PathBuf>, fd_cache_capacity: usize) -> Self {
        Self::new_with_io_limiter(dirs, fd_cache_capacity, IaIoRateLimiter::unlimited())
    }

    pub(crate) fn new_with_io_limiter(
        dirs: Vec<PathBuf>,
        fd_cache_capacity: usize,
        io_limiter: IaIoRateLimiter,
    ) -> Self {
        let fd_cache = Arc::new(Cache::new(fd_cache_capacity));
        Self {
            dirs,
            fd_cache,
            io_limiter,
        }
    }

    fn open_file(&self, file_id: u64, key: &str) -> Result<Option<Arc<std::fs::File>>> {
        let dir = get_local_dir(&self.dirs, file_id);
        let f = match self.fd_cache.get_value_or_guard(key, None) {
            GuardResult::Value(file) => file,
            GuardResult::Guard(placeholder) => {
                let path = dir.join(key);
                debug!("FileDataStore.open_file cache miss"; "file_id" => file_id, "key" => key, "path" => ?path);
                let f = try_open!(path).table_ctx(file_id, format!("open.{key}"))?;
                let arc_f = Arc::new(f);
                let _ = placeholder.insert(arc_f.clone());
                arc_f
            }
            GuardResult::Timeout => unreachable!(),
        };
        Ok(Some(f))
    }
}

#[async_trait]
impl LocalStore for LocalFileStore {
    fn main_paths(&self) -> &[PathBuf] {
        &self.dirs
    }

    fn init(&self) -> Result<()> {
        for dir in &self.dirs {
            fs::create_dir_all(dir).table_ctx(0, format!("create_dir.{:?}", dir))?;
        }
        Ok(())
    }

    fn scan(&self) -> Result<HashMap<String /* suffix */, Vec<String> /* keys */>> {
        let mut map = HashMap::new();
        for dir in &self.dirs {
            if !dir.is_dir() {
                return Err(Error::Io(format!("not a directory: {:?}", dir)));
            }
            let entries = fs::read_dir(dir).table_ctx(0, format!("read_dir.{:?}", dir))?;
            for entry in entries {
                let entry = entry.table_ctx(0, "entry")?;
                let path = entry.path();
                if path.is_file() {
                    let key = path.file_name().unwrap().to_string_lossy().into_owned();
                    let suffix = path
                        .extension()
                        .unwrap_or_default()
                        .to_string_lossy()
                        .into_owned();
                    map.entry(suffix).or_insert_with(Vec::new).push(key);
                }
            }
        }
        Ok(map)
    }

    fn save(&self, file_id: u64, key: &str, data: Bytes) -> Result<()> {
        lazy_static::lazy_static! {
            static ref TMP_ID: AtomicU64 = AtomicU64::new(0);
        }

        let tmp_filename = format!(
            "{}.{}.{}",
            key,
            TMP_ID.fetch_add(1, Relaxed),
            TEMPORARY_FILE_SUFFIX
        );
        let dir = get_local_dir(&self.dirs, file_id);
        let tmp_path = dir.join(tmp_filename);
        let mut f = fs::File::create(&tmp_path).table_ctx(file_id, format!("create_tmp.{key}"))?;

        let local_write_charge = self.io_limiter.throttle_local_write(data.len() as u64);
        f.write_all(&data)
            .table_ctx(file_id, format!("write_tmp.{key}"))?;
        f.sync_data()
            .table_ctx(file_id, format!("sync_tmp.{key}"))?;

        let path = dir.join(key);
        fs::rename(&tmp_path, &path).table_ctx(file_id, format!("rename.{key}"))?;
        record_local_dir_sync_success(dir);
        local_write_charge.commit();

        debug!("FileDataStore.save"; "file_id" => file_id, "key" => key, "path" => ?path);
        Ok(())
    }

    fn read_at(&self, file_id: u64, key: &str, buf: &mut [u8], offset: u64) -> Result<Option<()>> {
        let f = try_some!(self.open_file(file_id, key)?);
        f.read_exact_at(buf, offset)
            .table_ctx(file_id, format!("read_exact.{key}"))?;
        Ok(Some(()))
    }

    fn read(&self, file_id: u64, key: &str, start_off: u64, end_off: u64) -> Result<Option<Bytes>> {
        let mut buf = vec![0; (end_off - start_off) as usize];
        try_some!(self.read_at(file_id, key, &mut buf, start_off)?);
        Ok(Some(Bytes::from(buf)))
    }

    fn remove(&self, file_id: u64, key: &str) -> Result<Option<()>> {
        let dir = get_local_dir(&self.dirs, file_id);
        let path = dir.join(key);
        self.fd_cache.remove(key);
        try_fs!(std::fs::remove_file(path)).table_ctx(file_id, format!("remove.{key}"))?;
        Ok(Some(()))
    }

    fn handle(&self, file_id: u64, key: &str) -> Result<Option<SegmentHandle>> {
        let f = try_some!(self.open_file(file_id, key)?);
        let dir = get_local_dir(&self.dirs, file_id);
        let path = dir.join(key);
        let local_file = LocalFile::from_file(file_id, path, f)?;
        Ok(Some(local_file.into()))
    }
}

#[derive(Default)]
pub(crate) struct LocalMemoryStore {
    m: DashMap<String, Bytes>,
}

impl LocalMemoryStore {
    fn get(&self, key: &str) -> Option<Bytes> {
        self.m.get(key).map(|x| x.value().clone())
    }

    fn get_with_check(&self, key: &str, end_off: u64) -> Result<Option<Bytes>> {
        let data = try_some!(self.get(key));
        if end_off > data.len() as u64 {
            return Err(Error::Io(format!(
                "read out of range, key: {}, end_off: {}, data length: {}",
                key,
                end_off,
                data.len()
            )));
        }
        Ok(Some(data))
    }
}

#[async_trait]
impl LocalStore for LocalMemoryStore {
    fn main_paths(&self) -> &[PathBuf] {
        &[]
    }

    fn init(&self) -> Result<()> {
        Ok(())
    }

    fn scan(&self) -> Result<HashMap<String /* suffix */, Vec<String> /* keys */>> {
        Ok(HashMap::new())
    }

    fn save(&self, _file_id: u64, key: &str, data: Bytes) -> Result<()> {
        self.m.insert(key.to_owned(), data);
        Ok(())
    }

    fn read_at(&self, _file_id: u64, key: &str, buf: &mut [u8], offset: u64) -> Result<Option<()>> {
        let end_off = offset + buf.len() as u64;
        let data = try_some!(self.get_with_check(key, end_off)?);
        buf.copy_from_slice(&data[offset as usize..end_off as usize]);
        Ok(Some(()))
    }

    fn read(
        &self,
        _file_id: u64,
        key: &str,
        start_off: u64,
        end_off: u64,
    ) -> Result<Option<Bytes>> {
        let data = try_some!(self.get_with_check(key, end_off)?);
        Ok(Some(Bytes::copy_from_slice(
            data.slice(start_off as usize..end_off as usize).chunk(),
        )))
    }

    fn remove(&self, _file_id: u64, key: &str) -> Result<Option<()>> {
        Ok(self.m.remove(key).map(|_| ()))
    }

    fn handle(&self, file_id: u64, key: &str) -> Result<Option<SegmentHandle>> {
        let data = try_some!(self.get(key));
        Ok(Some(SegmentHandle::from_bytes(file_id, data)))
    }
}

const IA_SEGMENT_SIZE_DEF: i64 = 1 << 20; // 1MiB
const IA_FREQ_UPDATE_INTERVAL_DEF: Duration = Duration::from_secs(60);
const IA_DFS_CONCURRENCY_DEF: usize = 512;
const IA_DFS_KEYSPACE_CONCURRENCY_DEF: usize = 192;
const IA_FD_CACHE_CAPACITY_DEF: usize = 102400; // 100k
const MAIN_QUEUE_CAPACITY_FACTOR: i64 = 10;
const IA_TABLE_META_MTIME_INTERVAL_DEF: Duration = Duration::from_secs(3600); // 1 hour
const IA_DYNAMIC_CACHE_CAPACITY_DEF: bool = false;
// With three replicas and balanced leaders, leader replicas account for
// roughly a third of each store's IA data.
const IA_CACHE_CAP_TO_TOTAL_DATA_SIZE_RATIO_DEF: f64 = 0.33;
// Default total-disk watermark for dynamic IA cache: above 80% auto-scale
// expansion threshold so disk expansion still triggers, below 90% critical
// alert.
pub const IA_MAX_DISK_USAGE_DEF: f64 = 0.85;
const IA_CACHE_CAPACITY_SHRINK_STEP_DEF: ReadableSize = ReadableSize::gb(4);
const IA_REMOTE_READ_MAX_THROUGHPUT_DEF: ReadableSize = ReadableSize::mb(500);
const IA_LOCAL_WRITE_MAX_THROUGHPUT_DEF: ReadableSize = ReadableSize::mb(500);
const TRANSITION_MAX_THROUGHPUT_DEF: ReadableSize = ReadableSize::mb(100);
const TRANSITION_MAX_REGIONS_DEF: usize = 4;
const TRANSITION_WAIT_TIMEOUT_DEF: Duration = Duration::from_secs(10 * 60);

const SYNC_READ_TIMEOUT: Duration = Duration::from_secs(3);

const AUTO_IA_CHECK_INTERVAL_DEF: Duration = Duration::from_secs(60 * 60); // 1 hour

#[derive(Clone, Debug)]
pub enum IaCapacity {
    Manual {
        small_queue: QueueOptions,
        main_queue: QueueOptions,
    },
    MemoryCap(AbsoluteOrPercentSize),
    /// Small queue in memory and a configured main-queue target.
    MemoryAndDiskCap(
        AbsoluteOrPercentSize, // mem_cap
        Vec<PathBuf>,          // local_dirs
        AbsoluteOrPercentSize, // main_queue_cap
    ),
}

impl Default for IaCapacity {
    fn default() -> Self {
        IaCapacity::MemoryCap(AbsoluteOrPercentSize::Percent(20.0))
    }
}

impl IaCapacity {
    #[cfg(any(test, feature = "testexport"))]
    pub fn set_parent_dir(&mut self, parent: PathBuf) {
        match self {
            IaCapacity::Manual {
                small_queue,
                main_queue,
            } => {
                for path in &mut small_queue.paths {
                    *path = parent.join(&path);
                }
                for path in &mut main_queue.paths {
                    *path = parent.join(&path);
                }
            }
            IaCapacity::MemoryAndDiskCap(_, dirs, _) => {
                for dir in dirs {
                    *dir = parent.join(&dir);
                }
            }
            IaCapacity::MemoryCap(..) => {}
        }
    }
}

#[derive(Default)]
pub struct IaManagerOptionsBuilder {
    capacity: Option<IaCapacity>,
    segment_size: Option<i64>,
    freq_update_interval: Option<Duration>,
    dfs_concurrency: Option<usize>,
    dfs_keyspace_concurrency: Option<usize>,
    fd_cache_capacity: Option<usize>,
    table_meta_mtime_interval: Option<Duration>,
    dynamic_capacity: bool,
    max_disk_usage: Option<f64>,
    cache_cap_to_total_data_size_ratio: Option<f64>,
    cache_capacity_shrink_step: Option<ReadableSize>,
    keyspace_isolation: bool,

    disable_sync_read: bool,
    sync_read_concurrency: Option<usize>,
    sync_read_timeout: Option<Duration>,
    remote_read_max_throughput: Option<ReadableSize>,
    local_write_max_throughput: Option<ReadableSize>,
    io_rate_limiter_refill_period: Option<Duration>,
    transition_max_throughput: Option<ReadableSize>,
    transition_max_regions: Option<usize>,
    transition_wait_timeout: Option<Duration>,
}

impl IaManagerOptionsBuilder {
    pub fn capacity(mut self, capacity: IaCapacity) -> Self {
        self.capacity = Some(capacity);
        self
    }

    pub fn segment_size(mut self, size: i64) -> Self {
        self.segment_size = Some(size);
        self
    }

    pub fn freq_update_interval(mut self, interval: Duration) -> Self {
        self.freq_update_interval = Some(interval);
        self
    }

    pub fn dfs_concurrency(mut self, concurrency: usize, keyspace_concurrency: usize) -> Self {
        self.dfs_concurrency = Some(concurrency);
        self.dfs_keyspace_concurrency = Some(keyspace_concurrency);
        self
    }

    pub fn fd_cache_capacity(mut self, capacity: usize) -> Self {
        self.fd_cache_capacity = Some(capacity);
        self
    }

    pub fn table_meta_mtime_interval(mut self, interval: Duration) -> Self {
        self.table_meta_mtime_interval = Some(interval);
        self
    }

    pub fn dynamic_capacity(mut self, enable: bool) -> Self {
        self.dynamic_capacity = enable;
        self
    }

    /// Set the total-disk usage watermark (in `(0.0, 1.0]`) bounding dynamic
    /// disk-backed IA cache capacity.
    pub fn max_disk_usage(mut self, max_disk_usage: f64) -> Self {
        self.max_disk_usage = Some(max_disk_usage);
        self
    }

    pub fn cache_cap_to_total_data_size_ratio(mut self, ratio: f64) -> Self {
        self.cache_cap_to_total_data_size_ratio = Some(ratio);
        self
    }

    /// Give each keyspace its own main queue with a hard capacity.
    pub fn keyspace_isolation(mut self, enable: bool) -> Self {
        self.keyspace_isolation = enable;
        self
    }

    /// Set the maximum main-queue capacity decrease per periodic
    /// reconciliation.
    pub fn cache_capacity_shrink_step(mut self, step: ReadableSize) -> Self {
        self.cache_capacity_shrink_step = Some(step);
        self
    }

    pub fn sync_read(mut self, disable: bool, concurrency: usize, timeout: Duration) -> Self {
        self.disable_sync_read = disable;
        self.sync_read_concurrency = Some(concurrency);
        self.sync_read_timeout = Some(timeout);
        self
    }

    pub fn remote_read_max_throughput(mut self, max_throughput: ReadableSize) -> Self {
        self.remote_read_max_throughput = Some(max_throughput);
        self
    }

    pub fn local_write_max_throughput(mut self, max_throughput: ReadableSize) -> Self {
        self.local_write_max_throughput = Some(max_throughput);
        self
    }

    pub fn io_rate_limiter_refill_period(mut self, refill_period: Duration) -> Self {
        self.io_rate_limiter_refill_period = Some(refill_period);
        self
    }

    pub fn transition_limiter(
        mut self,
        max_throughput: ReadableSize,
        max_regions: usize,
        wait_timeout: Duration,
    ) -> Self {
        self.transition_max_throughput = Some(max_throughput);
        self.transition_max_regions = Some(max_regions);
        self.transition_wait_timeout = Some(wait_timeout);
        self
    }

    #[cfg(any(test, feature = "testexport"))]
    pub fn disable_sync_read(mut self) -> Self {
        self.disable_sync_read = true;
        self
    }

    pub fn build(mut self) -> Result<IaManagerOptions> {
        let segment_size = self.segment_size.unwrap_or(IA_SEGMENT_SIZE_DEF);
        let freq_update_interval = self
            .freq_update_interval
            .unwrap_or(IA_FREQ_UPDATE_INTERVAL_DEF);
        let dfs_concurrency = self.dfs_concurrency.unwrap_or(IA_DFS_CONCURRENCY_DEF);
        let dfs_keyspace_concurrency = self
            .dfs_keyspace_concurrency
            .unwrap_or(IA_DFS_KEYSPACE_CONCURRENCY_DEF);
        let fd_cache_capacity = self.fd_cache_capacity.unwrap_or(IA_FD_CACHE_CAPACITY_DEF);
        let table_meta_mtime_interval = self
            .table_meta_mtime_interval
            .unwrap_or(IA_TABLE_META_MTIME_INTERVAL_DEF);
        let cache_cap_to_total_data_size_ratio = self
            .cache_cap_to_total_data_size_ratio
            .unwrap_or(IA_CACHE_CAP_TO_TOTAL_DATA_SIZE_RATIO_DEF);
        validate_cache_capacity_ratio(cache_cap_to_total_data_size_ratio)?;
        let cache_capacity_shrink_step = self
            .cache_capacity_shrink_step
            .unwrap_or(IA_CACHE_CAPACITY_SHRINK_STEP_DEF);
        validate_cache_capacity_shrink_step(cache_capacity_shrink_step)?;
        let io_rate_limiter_refill_period = self
            .io_rate_limiter_refill_period
            .unwrap_or(IA_IO_RATE_LIMITER_REFILL_PERIOD_DEF);
        if io_rate_limiter_refill_period.is_zero() {
            return Err(Error::IaMgr(
                "IA IO rate limiter refill period must be positive".to_string(),
            ));
        }
        let transition_max_regions = self
            .transition_max_regions
            .unwrap_or(TRANSITION_MAX_REGIONS_DEF);
        if transition_max_regions == 0 {
            return Err(Error::IaMgr(
                "IA to Standard transition max regions must be positive".to_string(),
            ));
        }
        let transition_wait_timeout = self
            .transition_wait_timeout
            .unwrap_or(TRANSITION_WAIT_TIMEOUT_DEF);
        if transition_wait_timeout.is_zero() {
            return Err(Error::IaMgr(
                "IA to Standard transition wait timeout must be positive".to_string(),
            ));
        }

        let (mem_cap, disk_cap, main_store_paths) = match self.capacity.take().unwrap_or_default() {
            IaCapacity::Manual {
                small_queue,
                main_queue,
            } => {
                assert!(
                    small_queue.paths.is_empty(),
                    "small queue must be in memory"
                );
                (
                    small_queue.cap,
                    (main_queue.cap as u64).into(),
                    main_queue.paths,
                )
            }
            IaCapacity::MemoryCap(cap) => {
                let total = cap.as_memory_size() as i64;
                let small = total / MAIN_QUEUE_CAPACITY_FACTOR;
                (small, ((total - small) as u64).into(), vec![])
            }
            IaCapacity::MemoryAndDiskCap(mem_cap, paths, disk_cap) => {
                (mem_cap.as_memory_size() as i64, disk_cap, paths)
            }
        };
        let max_disk_usage = self.max_disk_usage.unwrap_or(IA_MAX_DISK_USAGE_DEF);
        validate_max_disk_usage(max_disk_usage)?;
        let options = IaManagerOptions {
            bounded_memory_store: false,
            memory_limiter: None,
            mem_cap: mem_cap.into(),
            disk_budget: std::sync::Mutex::new(DiskBudgetConfig {
                disk_cap,
                max_disk_usage,
            }),
            main_store_paths,
            segment_size,
            freq_update_interval,
            dfs_concurrency,
            dfs_keyspace_concurrency,
            fd_cache_capacity,
            table_meta_mtime_interval,
            dynamic_capacity: self.dynamic_capacity,
            cache_cap_to_total_data_size_ratio: cache_cap_to_total_data_size_ratio.into(),
            cache_capacity_shrink_step: cache_capacity_shrink_step.into(),
            keyspace_isolation: self.keyspace_isolation,
            disable_sync_read: self.disable_sync_read,
            sync_read_concurrency: self
                .sync_read_concurrency
                .unwrap_or_else(|| SysQuota::cpu_cores_quota() as usize / 2),
            sync_read_timeout: self.sync_read_timeout.unwrap_or(SYNC_READ_TIMEOUT),
            remote_read_max_throughput: self
                .remote_read_max_throughput
                .unwrap_or(IA_REMOTE_READ_MAX_THROUGHPUT_DEF),
            local_write_max_throughput: self
                .local_write_max_throughput
                .unwrap_or(IA_LOCAL_WRITE_MAX_THROUGHPUT_DEF),
            io_rate_limiter_refill_period,
            transition_max_throughput: self
                .transition_max_throughput
                .unwrap_or(TRANSITION_MAX_THROUGHPUT_DEF),
            transition_max_regions,
            transition_wait_timeout,
        };
        Ok(options)
    }
}

/// The config of IA (Infrequent Access). The worker selects the disk or memory
/// main-queue target according to its configured segment-store backend.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, OnlineConfig)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct IaConfig {
    /// Small-queue capacity. Zero bypasses the small queue; remote reads still
    /// reserve temporary memory before entering the main queue.
    /// Switching between zero and nonzero requires a restart.
    pub mem_cap: AbsoluteOrPercentSize,
    /// Main-queue IA cache ceiling for disk-backed IA. Percentages use the
    /// filesystem total; ready dynamic managers additionally bound the budget
    /// by `max-disk-usage` minus estimated non-IA disk usage. Ignored by
    /// memory-backed IA.
    pub disk_cap: AbsoluteOrPercentSize,
    /// Total-disk usage watermark in `(0.0, 1.0]` for ready dynamic disk-backed
    /// IA managers. Defaults to `0.85` (above 80% auto-scale disk expansion and
    /// below 90% critical disk alerts). Ignored in fixed-capacity and
    /// memory-backed modes.
    pub max_disk_usage: f64,
    /// Main-queue capacity target for memory-backed IA. Percentages use the
    /// process/container memory limit, so the same setting follows worker
    /// resizing. The effective capacity can be smaller because the shared
    /// memory budget also covers the small queue, block and metadata caches,
    /// in-flight reads, and retained backing; in particular, it is capped by
    /// `retention_limit - mem-cap`. Ignored by disk-backed IA.
    #[online_config(skip)]
    pub memory_main_queue_cap: AbsoluteOrPercentSize,
    #[online_config(skip)]
    pub segment_size: i64,
    #[online_config(skip)]
    pub freq_update_interval: ReadableDuration,
    #[online_config(skip)]
    pub dfs_concurrency: usize,
    #[online_config(skip)]
    pub dfs_keyspace_concurrency: usize,
    #[online_config(skip)]
    pub fd_cache_capacity: usize,
    #[online_config(skip)]
    pub table_meta_mtime_interval: ReadableDuration,
    /// Whether periodic IA data-size reports dynamically adjust queue
    /// capacities. When disabled, the configured small and main capacities are
    /// the queue-capacity targets.
    #[online_config(skip)]
    pub dynamic_capacity: bool,
    pub cache_cap_to_total_data_size_ratio: f64,
    /// Maximum main-queue capacity decrease applied by one periodic
    /// reconciliation. With keyspace isolation, each shrinking keyspace queue
    /// adds up to this much to a node-wide allowance split by excess, so one
    /// queue may drop more. The small queue uses a proportional step.
    pub cache_capacity_shrink_step: ReadableSize,
    /// Give each keyspace its own main queue with a capacity derived from the
    /// keyspace `ia_cache_ratio` in PD keyspace meta, which TiKV then watches
    /// through PD `WatchKeyspaces` and panics if PD does not support it.
    /// Keyspaces without the key use `cache-cap-to-total-data-size-ratio`.
    /// Takes effect only with `dynamic-capacity`; ignored otherwise.
    ///
    /// Default is false.
    #[online_config(skip)]
    pub keyspace_isolation: bool,

    #[online_config(skip)]
    pub disable_sync_read: bool,
    #[online_config(skip)]
    pub sync_read_timeout: ReadableDuration,
    #[online_config(skip)]
    pub force_ia: bool,
    #[online_config(skip)]
    pub auto_ia_check_interval: ReadableDuration,
    pub remote_read_max_throughput: ReadableSize,
    pub local_write_max_throughput: ReadableSize,
    #[online_config(skip)]
    pub io_rate_limiter_refill_period: ReadableDuration,
    pub ia_to_standard_transition_max_throughput: ReadableSize,
    pub ia_to_standard_transition_max_regions: usize,
    pub ia_to_standard_transition_wait_timeout: ReadableDuration,
}

impl Default for IaConfig {
    fn default() -> Self {
        Self {
            mem_cap: AbsoluteOrPercentSize::Percent(15.0),
            disk_cap: AbsoluteOrPercentSize::Percent(90.0),
            max_disk_usage: IA_MAX_DISK_USAGE_DEF,
            memory_main_queue_cap: AbsoluteOrPercentSize::Percent(100.0),
            segment_size: IA_SEGMENT_SIZE_DEF,
            freq_update_interval: ReadableDuration(IA_FREQ_UPDATE_INTERVAL_DEF),
            dfs_concurrency: IA_DFS_CONCURRENCY_DEF,
            dfs_keyspace_concurrency: IA_DFS_KEYSPACE_CONCURRENCY_DEF,
            fd_cache_capacity: IA_FD_CACHE_CAPACITY_DEF,
            table_meta_mtime_interval: ReadableDuration(IA_TABLE_META_MTIME_INTERVAL_DEF),
            dynamic_capacity: IA_DYNAMIC_CACHE_CAPACITY_DEF,
            cache_cap_to_total_data_size_ratio: IA_CACHE_CAP_TO_TOTAL_DATA_SIZE_RATIO_DEF,
            cache_capacity_shrink_step: IA_CACHE_CAPACITY_SHRINK_STEP_DEF,
            keyspace_isolation: false,
            disable_sync_read: false,
            sync_read_timeout: ReadableDuration(SYNC_READ_TIMEOUT),
            force_ia: false,
            auto_ia_check_interval: ReadableDuration(AUTO_IA_CHECK_INTERVAL_DEF),
            remote_read_max_throughput: IA_REMOTE_READ_MAX_THROUGHPUT_DEF,
            local_write_max_throughput: IA_LOCAL_WRITE_MAX_THROUGHPUT_DEF,
            io_rate_limiter_refill_period: ReadableDuration(IA_IO_RATE_LIMITER_REFILL_PERIOD_DEF),
            ia_to_standard_transition_max_throughput: TRANSITION_MAX_THROUGHPUT_DEF,
            ia_to_standard_transition_max_regions: TRANSITION_MAX_REGIONS_DEF,
            ia_to_standard_transition_wait_timeout: ReadableDuration(TRANSITION_WAIT_TIMEOUT_DEF),
        }
    }
}

impl IaConfig {
    pub fn to_manager_options(&self, data_paths: Vec<PathBuf>) -> Result<IaManagerOptions> {
        self.to_manager_options_with_main_queue_cap(data_paths, self.disk_cap)
    }

    pub fn to_manager_options_with_main_queue_cap(
        &self,
        data_paths: Vec<PathBuf>,
        main_queue_cap: AbsoluteOrPercentSize,
    ) -> Result<IaManagerOptions> {
        let cap = IaCapacity::MemoryAndDiskCap(self.mem_cap, data_paths, main_queue_cap);
        let sync_read_concurrency = if self.disable_sync_read {
            0
        } else {
            SysQuota::cpu_cores_quota() as usize / 2
        };
        IaManagerOptionsBuilder::default()
            .capacity(cap)
            .segment_size(self.segment_size)
            .freq_update_interval(self.freq_update_interval.0)
            .dfs_concurrency(self.dfs_concurrency, self.dfs_keyspace_concurrency)
            .fd_cache_capacity(self.fd_cache_capacity)
            .table_meta_mtime_interval(self.table_meta_mtime_interval.0)
            .dynamic_capacity(self.dynamic_capacity)
            .max_disk_usage(self.max_disk_usage)
            .cache_cap_to_total_data_size_ratio(self.cache_cap_to_total_data_size_ratio)
            .cache_capacity_shrink_step(self.cache_capacity_shrink_step)
            .keyspace_isolation(self.keyspace_isolation)
            .sync_read(
                self.disable_sync_read,
                sync_read_concurrency,
                self.sync_read_timeout.0,
            )
            .remote_read_max_throughput(self.remote_read_max_throughput)
            .local_write_max_throughput(self.local_write_max_throughput)
            .io_rate_limiter_refill_period(self.io_rate_limiter_refill_period.0)
            .transition_limiter(
                self.ia_to_standard_transition_max_throughput,
                self.ia_to_standard_transition_max_regions,
                self.ia_to_standard_transition_wait_timeout.0,
            )
            .build()
    }

    pub fn disabled() -> Self {
        Self {
            mem_cap: 0.into(),
            disk_cap: 0.into(),
            memory_main_queue_cap: 0.into(),
            ..Default::default()
        }
    }
}

#[cfg(any(test, feature = "testexport"))]
pub mod test_util {
    #[cfg(feature = "debug-trace-ia-segments")]
    use crate::ia::debug::SegmentAction;
    use crate::ia::{
        queue::{QueueItem, QueueItemPos},
        types::{FileSegmentData, FileSegmentIdent},
    };

    #[cfg(feature = "debug-trace-ia-segments")]
    fn dump_segment_action_history(ident: FileSegmentIdent) -> Vec<SegmentAction> {
        crate::ia::debug::dump_segment_action_history(ident)
    }

    #[cfg(not(feature = "debug-trace-ia-segments"))]
    fn dump_segment_action_history(_ident: FileSegmentIdent) -> &'static str {
        "(disabled)"
    }

    pub fn verify_local_segments(
        segments: &[(FileSegmentIdent, FileSegmentData, Option<QueueItem>)],
        small_cap: i64,
        main_cap: i64,
        expected_total_size: Option<u64>,
    ) {
        let mut total_size = 0;
        let mut small_cached_size = 0;
        let mut main_cached_size = 0;
        let mut disk_backed_small_size = 0;
        for (ident, segment, queue_item) in segments {
            let history = dump_segment_action_history(*ident);
            debug!("verify_local_segments"; "ident" => ?ident, "segment" => ?segment,
                "queue_item" => ?queue_item, "history" => ?history);

            total_size += ident.size();
            match &segment {
                FileSegmentData::InMem(_) => {
                    small_cached_size += ident.size();
                }
                FileSegmentData::InStore => {
                    main_cached_size += ident.size();
                }
            }

            match queue_item {
                None => {
                    panic!(
                        "pos mismatch, not in queue: ident: {:?}, segment: {:?}, history: {:?}",
                        ident, segment, history
                    );
                }
                Some(queue_item) => match (&queue_item.pos, segment) {
                    (QueueItemPos::Small, FileSegmentData::InMem(_))
                    | (QueueItemPos::Main, FileSegmentData::InStore) => {}
                    (QueueItemPos::Small, FileSegmentData::InStore) => {
                        // Tolerate this case.
                        // Happen when the movement to main store is delayed to execute after
                        // another evict and insert to memory for the same segment.
                        // See https://github.com/tidbcloud/cloud-storage-engine/issues/1993#issuecomment-2567583092.
                        warn!("pos mismatch, queue: {:?}, store: {:?}", queue_item.pos, segment;
                                "ident" =>?ident, "segment" => ?segment, "queue_item" => ?queue_item, "history" => ?history);
                        disk_backed_small_size += ident.size();
                    }
                    (QueueItemPos::Main, FileSegmentData::InMem(_)) => {
                        panic!(
                            "pos mismatch, ident: {:?}, queue_item: {:?}, segment: {:?}, history: {:?}",
                            ident, queue_item, segment, history
                        );
                    }
                },
            }
        }

        if let Some(expected_total_size) = expected_total_size {
            assert!(total_size <= expected_total_size);
        }

        info!("cached size";
            "small_cached_size" => small_cached_size,
            "small_cap" => small_cap,
            "main_cached_size" => main_cached_size,
            "main_cap" => main_cap,
            "total_size" => total_size,
        );
        // A delayed save can leave a re-admitted small-queue entry on disk.
        // It still consumes small-queue capacity; bound bytes rather than an
        // arbitrary number of entries, which depends on segment sizes.
        let small_queue_size = small_cached_size + disk_backed_small_size;
        assert!(
            small_queue_size as i64 <= small_cap,
            "total_size: {}, small_queue_size: {}, small_cap: {}, segments: {:?}",
            total_size,
            small_queue_size,
            small_cap,
            segments
        );
        assert!(
            main_cached_size as i64 <= main_cap + disk_backed_small_size as i64,
            "total_size: {}, main_cached_size: {}, main_cap: {}, segments: {:?}",
            total_size,
            main_cached_size,
            main_cap,
            segments
        );
    }
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;
    use crate::ia::{
        queue::{QueueItem, QueueItemPos},
        types::{FileSegmentData, FileSegmentIdent},
        util::test_util::verify_local_segments,
    };

    // Model saves completing after the same segments were re-admitted to small.
    fn disk_backed_small_segments(
        count: u64,
        size: u64,
    ) -> Vec<(FileSegmentIdent, FileSegmentData, Option<QueueItem>)> {
        (0..count)
            .map(|i| {
                (
                    FileSegmentIdent::new(42, i * size, (i + 1) * size),
                    FileSegmentData::InStore,
                    Some(QueueItem {
                        meta: Default::default(),
                        pos: QueueItemPos::Small,
                    }),
                )
            })
            .collect()
    }

    #[test]
    fn test_disk_backed_small_queue_within_capacity() {
        // Four 66-byte entries fit; the old three-entry limit rejected this state.
        verify_local_segments(&disk_backed_small_segments(4, 66), 300, 0, Some(264));
    }

    #[test]
    #[should_panic(expected = "small_queue_size")]
    fn test_disk_backed_small_queue_exceeding_capacity() {
        // Even three entries must fail when their total exceeds small capacity.
        verify_local_segments(&disk_backed_small_segments(3, 110), 300, 0, Some(330));
    }

    #[test]
    fn test_capacity_builder_resolves_memory_and_preserves_disk_percentage_without_io() {
        let options = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::MemoryCap(AbsoluteOrPercentSize::Percent(20.0)))
            .build()
            .unwrap();
        let total = AbsoluteOrPercentSize::Percent(20.0).as_memory_size() as i64;
        assert_eq!(options.mem_cap.load(), total / MAIN_QUEUE_CAPACITY_FACTOR);
        assert_eq!(
            options.disk_budget_config().disk_cap,
            ((total - options.mem_cap.load()) as u64).into()
        );
        assert!(options.main_store_paths.is_empty());

        let temp_dir = TempDir::new().unwrap();
        let segment_path = temp_dir.path().join("missing/segments");
        let options = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::MemoryAndDiskCap(
                AbsoluteOrPercentSize::Percent(10.0),
                vec![segment_path.clone()],
                AbsoluteOrPercentSize::Percent(50.0),
            ))
            .build()
            .unwrap();
        assert_eq!(
            options.mem_cap.load(),
            AbsoluteOrPercentSize::Percent(10.0).as_memory_size() as i64
        );
        assert_eq!(
            options.disk_budget_config().disk_cap,
            AbsoluteOrPercentSize::Percent(50.0)
        );
        assert_eq!(options.main_store_paths, vec![segment_path.clone()]);
        assert!(!segment_path.exists());
    }

    #[test]
    fn test_ia_io_rate_limiter_default_refill_period_is_locked() {
        let cfg = IaConfig::default();
        assert_eq!(
            cfg.io_rate_limiter_refill_period,
            ReadableDuration::millis(100)
        );

        let options = IaManagerOptionsBuilder::default().build().unwrap();
        assert_eq!(
            options.io_rate_limiter_refill_period,
            IA_IO_RATE_LIMITER_REFILL_PERIOD_DEF
        );
        assert_eq!(
            options.cache_capacity_shrink_step.load(),
            IA_CACHE_CAPACITY_SHRINK_STEP_DEF
        );
        assert_eq!(
            options.transition_max_throughput,
            TRANSITION_MAX_THROUGHPUT_DEF
        );
        assert_eq!(options.transition_max_regions, TRANSITION_MAX_REGIONS_DEF);
        assert_eq!(options.transition_wait_timeout, TRANSITION_WAIT_TIMEOUT_DEF);
    }

    #[test]
    fn test_manager_options_reject_invalid_cache_capacity_ratio() {
        for invalid_ratio in [-0.1, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let err = IaManagerOptionsBuilder::default()
                .cache_cap_to_total_data_size_ratio(invalid_ratio)
                .build()
                .unwrap_err();
            assert!(
                err.to_string()
                    .contains("cache-cap-to-total-data-size-ratio"),
                "unexpected error for {}: {}",
                invalid_ratio,
                err
            );
        }
    }

    #[test]
    fn test_manager_options_reject_zero_cache_capacity_shrink_step() {
        let err = IaManagerOptionsBuilder::default()
            .cache_capacity_shrink_step(ReadableSize(0))
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("cache-capacity-shrink-step"));
    }
}
