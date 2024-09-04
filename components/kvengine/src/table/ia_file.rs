// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{assert_matches::debug_assert_matches, cmp, fmt, ops, path::PathBuf, sync::{
    atomic::{AtomicI64, Ordering::Relaxed},
    Arc,
}};
use std::hash::Hash;
use std::io::SeekFrom;
use std::sync::atomic::AtomicU64;
use async_recursion::async_recursion;
use bytes::Bytes;
use crossbeam_queue::ArrayQueue;
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use futures::future::BoxFuture;
use lz4::BlockSize::Default;
use tokio::fs;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::{mpsc, Mutex, OwnedMutexGuard};
use engine_traits::GetObjectOptions;
use super::{Error, Result};
use crate::dfs::{Dfs, FileType, S3Fs};
use crate::IoContext;

// The channel size should not be too large. Otherwise, if prepare is faster than evict worker, the capacity of the cache will be exceeded.
const EVICT_CHANNEL_SIZE: usize = 32;

/// Infrequent Access File.
///
/// Used for the scene where the data is infrequently accessed. The files are
/// not always kept in local disk, but used some limited capacity through the
/// S3-FIFO algorithm to improve the efficiency of the capacity.
///
/// If the file is not exist in the local disk, it will be downloaded from the
/// remote storage.
///
/// It's a tradeoff between the latency and the cost of local disk.
///
/// See https://github.com/tidbcloud/cloud-storage-engine/issues/1710 for more details.
pub struct IaFile {
    id: u64,
    size: u64,
    ftype: FileType,
    manager: FileSegmentManager,
}

impl IaFile {
    pub async fn open(id: u64, ftype: FileType, manager: FileSegmentManager) -> Self {
        todo!()
    }
}

#[repr(C)]
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct FileSegmentId {
    pub file_id: u64,
    pub start_off: u64,
    pub end_off: u64,
}

impl FileSegmentId {
    fn fingerprint(&self) -> u32 {
        let ptr = unsafe {
            std::slice::from_raw_parts(
                self as *const _ as *const u8,
                std::mem::size_of::<FileSegmentId>(),
            )
        };
        farmhash::fingerprint32(ptr)
    }

    pub fn size(&self) -> u64 {
        self.end_off - self.start_off
    }
}

impl fmt::Display for FileSegmentId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}-{}", self.file_id, self.start_off, self.end_off)
    }
}

#[derive(Clone)]
pub struct FileSegmentManager {
    core: Arc<FileSegmentManagerCore>,
}

impl ops::Deref for FileSegmentManager {
    type Target = FileSegmentManagerCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl FileSegmentManager {
    pub fn new(
        local_path: PathBuf,
        s3fs: S3Fs,
        cache_capacity: i64,
        segment_size: u64,
    ) -> Self {
        let (evict_tx, evict_rx) = mpsc::channel(EVICT_CHANNEL_SIZE);
        let evict_cb = Box::new(move |items: Vec<FileSegmentId>| {
            async move {
                if let Err(err) = evict_tx.send(items).await {
                    warn!("failed to send evict items to channel"; "err" => ?err);
                }
            }
        });

        let queue_len = cache_capacity * 2 / segment_size as i64;
        let core = Arc::new(FileSegmentManagerCore {
            segment_size,
            s3fs,
            local_path,
            local_segments: Default::default(),
            files_total_size: Default::default(),
            fifo: S3Fifo::new(cache_capacity, queue_len as usize, evict_cb),
        });
        let mgr = Self { core };
        tokio::spawn(evict_worker(mgr.clone(), evict_rx));
        mgr
    }

    pub async fn open_file(&self, file_id: u64, ftype: FileType) -> Result<IaFile> {
        let total_size = self.files_total_size.get_locked(file_id).await;
        if *total_size > 0 {
            Ok(IaFile {
                id: file_id,
                size: *total_size,
                ftype,
                manager: self.clone(),
            })
        } else {}
    }
}

pub struct FileSegmentManagerCore {
    segment_size: u64,
    s3fs: S3Fs,
    local_path: PathBuf,
    local_segments: LocalSegmentMap,
    files_total_size: GuardMap<u64 /* file_id */, u64 /* total size of the whole file */>,
    fifo: S3Fifo,
}

// Note:
// * Should NOT cross async boundary when holding reference of `DashMap` to avoid deadlock.
// * Should always acquire segment lock first, then operate on `DashMap`.
impl FileSegmentManagerCore {
    pub async fn read_segment(&self, id: FileSegmentId, ftype: FileType, start_off: u64, end_off: u64) -> Result<Bytes> {
        assert!(id.start_off <= start_off && end_off <= id.end_off);
        let (segment, guard) = self.local_segments.get_locked(id.clone());

        let is_dropped = guard.pos == FifoItemPos::Dropped;

        self.fifo.read(FifoItem { id: id.clone(), segment }, guard).await?;

        if is_dropped {
            let data = self.get_segment_from_remote(&id, ftype).await?;
            self.save_segment_to_local(&id, data.clone()).await?;
            Ok(data.slice((start_off - id.start_off) as usize..(end_off - id.start_off) as usize))
        } else {
            self.get_segment_from_local(&id, start_off, end_off).await
        }
    }

    pub async fn read_footer(&self, file_id: u64, ftype: FileType, total_size: TotalSizeGuard) -> Result<u64> {
        let footer_size = ftype.footer_size();
    }

    async fn evict(&self, id: FileSegmentId) -> bool {
        let (segment, mut guard) = self.local_segments.get_locked(id.clone()).await;
        match guard.pos {
            FifoItemPos::Out => {
                // Note: The segment is not removed from local_segments. As it's not easy to handle the rare condition that a segment was removed in a very short time just after enqueue.

                info!("evict segment"; "id" => id);
                let path = self.local_path.join(self.segment_local_filename(&id));
                if let Err(err) = fs::remove_file(&path).await {
                    warn!("remove segment file failed";
                        "id" => id,
                        "path" => ?path,
                        "err" => ?err);
                }

                guard.pos = FifoItemPos::Dropped;
                true
            }
            FifoItemPos::Main | FifoItemPos::Small => {
                // The segment is prepared again before evict.
                false
            }
            FifoItemPos::Dropped => {
                debug_assert!(false, "segment is already dropped, id: {:?}", id);
                warn!("segment is already dropped, maybe duplicated evict"; "id" => id);
                false
            }
        }
    }

    async fn get_segment_from_remote(&self, id: &FileSegmentId, ftype: FileType) -> Result<Bytes> {
        let opts = GetObjectOptions {
            start_off: Some(id.start_off),
            end_off: Some(id.end_off),
        };
        let file_key = self.s3fs.file_key(id.file_id, ftype);
        let filename = format!("{id}.seg");
        Ok(self.s3fs.get_object(
            file_key, filename, opts,
        ).await?)
    }

    async fn get_first_segment_from_remote(&self, file_id: u64, ftype: FileType) -> Result<(Bytes, u64 /* total_size */)> {
        let opts = GetObjectOptions {
            start_off: Some(0),
            end_off: Some(self.segment_size),
        };
        let file_key = self.s3fs.file_key(file_id, ftype);
        let filename = format!("{}.{}", file_id, ftype.suffix());
        let (data, total_size) = self.s3fs.get_object_ext(
            file_key, filename, opts, true,
        ).await?;
        Ok((data, total_size.unwrap()))
    }

    fn get_total_size(&self, file_id: u64) -> Option<u64> {
        let r = self.files_total_size.get(&file_id)?;
        Some(*r.value())
    }

    fn is_final_segment(&self, id: &FileSegmentId) -> bool {
        id.end_off == self.get_total_size(id.file_id).unwrap()
    }

    fn segment_local_filename(&self, id: &FileSegmentId) -> String {
        let final_mark = if self.is_final_segment(id) {
            "-f"
        } else {
            ""
        };
        format!("{}-{}-{}{}.seg", id.file_id, id.start_off, id.end_off, final_mark)
    }

    async fn save_segment_to_local(&self, id: &FileSegmentId, data: Bytes) -> Result<()> {
        lazy_static::lazy_static! {
            static ref TMP_ID: AtomicU64 = AtomicU64::new(0);
        }

        let filename = self.segment_local_filename(id);
        let path = self.local_path.join(&filename);

        let filename_tmp = format!("{}.{}.tmp", filename, TMP_ID.fetch_add(1, Relaxed));
        let tmp_path = self.local_path.join(&filename_tmp);

        let mut f = fs::File::create(&path).await.table_ctx(id.file_id, "segment.create_tmp")?;
        f.write_all(&data).await.table_ctx(id.file_id, "segment.write_tmp")?;

        fs::rename(&tmp_path, &path).await.table_ctx(id.file_id, "segment.rename_tmp")?;
        Ok(())
    }

    async fn get_segment_from_local(&self, id: &FileSegmentId, start_off: u64, end_off: u64) -> Result<Bytes> {
        let path = self.local_path.join(self.segment_local_filename(&id));
        let mut f = fs::File::open(&path).await.table_ctx(id.file_id, "segment.open")?;

        let pos = start_off - id.start_off;
        let len = end_off - start_off;
        if pos > 0 {
            f.seek(SeekFrom::Start(pos)).await.table_ctx(id.file_id, "segment.seek")?;
        }
        let mut buf = Vec::with_capacity(len as usize);
        f.read_exact(&mut buf).await.table_ctx(id.file_id, "segment.read")?;

        Ok(Bytes::from(buf))
    }
}

async fn evict_worker(mgr: FileSegmentManager, evict_rx: mpsc::Receiver<Vec<FileSegmentId>>) {
    while let Some(items) = evict_rx.recv().await {
        for id in items {
            mgr.evict(id).await;
        }
    }
}

#[derive(Clone)]
pub struct FileSegmentInfo {
    total_size: u64,
    queue_info: Arc<Mutex<FileSegmentQueueInfo>>,
}

impl FileSegmentInfo {
    async fn lock(&self) -> FileSegmentGuard {
        self.queue_info.clone().lock_owned().await
    }
}

struct FileSegmentQueueInfo {
    freq: u8,
    pos: FifoItemPos,
}

type FileSegmentGuard = OwnedMutexGuard<FileSegmentQueueInfo>;

#[derive(Default)]
struct LocalSegmentMap {
    core: DashMap<FileSegmentId, FileSegmentInfo>,
}

impl ops::Deref for LocalSegmentMap {
    type Target = DashMap<FileSegmentId, FileSegmentInfo>;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl LocalSegmentMap {
    async fn get_locked(&self, id: FileSegmentId) -> (FileSegmentInfo, FileSegmentGuard) {
        match self.core.entry(id) {
            Entry::Occupied(entry) => {
                let segment = entry.get().clone();
                drop(entry);
                let guard = segment.lock().await;
                (segment, guard)
            }
            Entry::Vacant(entry) => {
                let segment = FileSegmentInfo {
                    total_size: 0,
                    queue_info: Arc::new(Mutex::new(FileSegmentQueueInfo {
                        freq: 0,
                        pos: FifoItemPos::Dropped,
                    })),
                };
                let guard = segment.queue_info.clone().try_lock_owned().unwrap();
                entry.insert(segment.clone());
                (segment, guard)
            }
        }
    }
}

struct GuardMap<K: Eq + Hash, V> {
    core: DashMap<K, Arc<Mutex<V>>>,
}

impl<K, V> ops::Deref for GuardMap<K, V>
where
    K: Eq + Hash,
{
    type Target = DashMap<K, Arc<Mutex<V>>>;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl<K, V> GuardMap<K, V>
where
    K: Eq + Hash,
    V: Default,
{
    async fn get_locked(&self, key: K) -> OwnedMutexGuard<V> {
        match self.core.entry(key) {
            Entry::Occupied(entry) => {
                let value = entry.get().clone();
                drop(entry);
                value.lock_owned().await
            }
            Entry::Vacant(entry) => {
                let value = Arc::new(Mutex::new(Default::default()));
                let guard = value.clone().try_lock_owned().unwrap();
                entry.insert(value);
                guard
            }
        }
    }
}

type TotalSizeGuard = OwnedMutexGuard<u64>;

// Lifecycle of a segment:
// Dropped -> Small -> Main -> Out -> Dropped
#[repr(u8)]
#[derive(Debug, PartialEq)]
pub enum FifoItemPos {
    Dropped, // The item is newly created of has been dropped.
    Small,
    Main,
    Out, // Out of small and main queues (but maybe in ghost queue).
}

#[derive(Clone)]
pub struct FifoItem {
    id: FileSegmentId,
    segment: FileSegmentInfo,
}

impl FifoItem {
    async fn lock(&self) -> FileSegmentGuard {
        self.segment.lock().await
    }

    fn size(&self) -> u64 {
        self.id.size()
    }
}

pub type EvictCallback = Box<dyn FnMut(Vec<FifoItem>) -> BoxFuture<'static, ()> + Send + Sync>;

pub struct S3Fifo {
    main_queue: Queue,
    small_queue: Queue,
    ghost_queue: Vec<Mutex<Option<FileSegmentId>>>,
    evict_cb: EvictCallback,
}

impl S3Fifo {
    /// `queue_length` is the length of Fifo queue. Normally it should be bigger
    /// than `capacity / average item size`.
    pub fn new(capacity: i64, queue_len: usize, evict_cb: EvictCallback) -> Self {
        let small_cap = capacity / 10;
        let small_len = queue_len / 10;
        let mut ghost_queue = vec![];
        ghost_queue.resize_with(queue_len - small_len, || Mutex::new(None));
        Self {
            main_queue: Queue::new(capacity - small_cap, queue_len - small_len),
            small_queue: Queue::new(small_cap, small_len),
            ghost_queue,
            evict_cb,
        }
    }

    pub async fn read(&self, item: FifoItem, mut guard: FileSegmentGuard) -> Result<()> {
        if item.id.size() > self.small_queue.capacity() as u64 / 2 {
            return Err(Error::Other(format!(
                "too large item, id: {:?}, size: {}",
                item.id,
                item.id.size()
            )));
        }
        if matches!(guard.pos, FifoItemPos::Main | FifoItemPos::Small) {
            guard.freq = cmp::min(guard.freq + 1, 3);
        } else {
            guard.freq = 0;
            if self.is_in_ghost(&item.id).await {
                self.insert_main(item, guard).await
            } else {
                self.insert_small(item, guard).await
            }
        }
        Ok(())
    }

    async fn insert_small(&self, item: FifoItem, mut guard: FileSegmentGuard) {
        guard.pos = FifoItemPos::Small;
        let tail_opt = self.small_queue.push(item);
        drop(guard);

        self.evict_small(tail_opt).await;
    }

    async fn evict_small(&self, mut tail_opt: Option<FifoItem>) {
        let mut evicted_items = vec![];

        while tail_opt.is_some() || self.small_queue.is_oversize() {
            if tail_opt.is_none() {
                tail_opt = self.small_queue.pop();
            }
            let Some(tail) = tail_opt.take() else {
                break;
            };
            let mut guard = tail.lock().await;
            debug_assert_matches!(guard.pos, FifoItemPos::Small);
            if guard.freq > 1 {
                self.insert_main(tail, guard).await;
            } else {
                self.insert_ghost(tail.id.clone()).await;
                guard.pos = FifoItemPos::Out;
                drop(guard);
                evicted_items.push(tail);
            };
        }

        if !evicted_items.is_empty() {
            (self.evict_cb)(evicted_items);
        }
    }

    #[async_recursion]
    async fn insert_main(&self, item: FifoItem, mut guard: FileSegmentGuard) {
        guard.pos = FifoItemPos::Main;
        let tail_opt = self.main_queue.push(item);
        drop(guard);
        self.evict_main(tail_opt).await;
    }

    async fn evict_main(&self, mut tail_opt: Option<FifoItem>) {
        let mut evicted_items = vec![];

        while tail_opt.is_some() || self.main_queue.is_oversize() {
            if tail_opt.is_none() {
                tail_opt = self.main_queue.pop();
            }
            let Some(tail) = tail_opt.take() else {
                break;
            };
            let mut guard = tail.lock().await;
            debug_assert_matches!(guard.pos, FifoItemPos::Main);
            if guard.freq > 0 {
                guard.freq -= 1;
                self.insert_main(tail, guard).await;
            } else {
                guard.pos = FifoItemPos::Out;
                drop(guard);
                evicted_items.push(tail);
            };
        }

        if !evicted_items.is_empty() {
            (self.evict_cb)(evicted_items);
        }
    }

    async fn is_in_ghost(&self, id: &FileSegmentId) -> bool {
        let fingerprint = id.fingerprint();
        self.ghost_queue[fingerprint as usize % self.ghost_queue.len()]
            .lock()
            .await
            .as_ref()
            .map_or(false, |x| x == id)
    }

    async fn insert_ghost(&self, id: FileSegmentId) {
        let fingerprint = id.fingerprint();
        let mut guard = self.ghost_queue[fingerprint as usize % self.ghost_queue.len()]
            .lock()
            .await;
        *guard = Some(id);
    }
}

struct Queue {
    queue: ArrayQueue<FifoItem>,
    cap: i64,
    total_size: AtomicI64,
}

impl Queue {
    fn new(cap: i64, queue_len: usize) -> Self {
        Self {
            queue: ArrayQueue::new(queue_len),
            cap,
            total_size: AtomicI64::new(0),
        }
    }

    fn push(&self, item: FifoItem) -> Option<FifoItem> {
        let mut delta = item.size() as i64;
        let tail = self.queue.force_push(item);
        delta -= tail.as_ref().map_or(0, |tail| tail.size() as i64);
        self.total_size.fetch_add(delta, Relaxed);
        tail
    }

    fn pop(&self) -> Option<FifoItem> {
        let tail = self.queue.pop();
        if let Some(item) = tail.as_ref() {
            self.total_size.fetch_sub(item.size() as i64, Relaxed);
        }
        tail
    }

    fn is_oversize(&self) -> bool {
        self.total_size.load(Relaxed) > self.cap
    }

    fn capacity(&self) -> i64 {
        self.cap
    }
}
