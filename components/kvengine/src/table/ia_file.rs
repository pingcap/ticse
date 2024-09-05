// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{assert_matches::debug_assert_matches, cmp, fmt, ops, path::PathBuf, sync::{
    atomic::{AtomicI64, Ordering::Relaxed},
    Arc,
}};
use std::hash::Hash;
use std::io::SeekFrom;
use std::sync::atomic::AtomicU64;
use async_recursion::async_recursion;
use bytes::{BufMut, Bytes};
use crossbeam_queue::ArrayQueue;
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use futures::future::BoxFuture;
use lz4::BlockSize::Default;
use tokio::fs;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::{mpsc, Mutex, OwnedMutexGuard};
use engine_traits::GetObjectOptions;
use tikv_util::codec::number::U64_SIZE;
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
    mgr: FileSegmentManager,
}

impl IaFile {
    pub async fn open(id: u64, ftype: FileType, manager: FileSegmentManager) -> Self {
        todo!()
    }
}

// When `start_off.is_none()`, it means a segment of last `end_off` bytes.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct FileSegmentIdent {
    pub file_id: u64,
    start_off: Option<u64>,
    end_off: u64,
}

impl FileSegmentIdent {
    pub fn from_offset(file_id: u64, start_off: u64, end_off: u64) -> Self {
        assert!(start_off <= end_off);
        Self {
            file_id,
            start_off: Some(start_off),
            end_off,
        }
    }

    pub fn from_last_bytes(file_id: u64, size: u64) -> Self {
        Self {
            file_id,
            start_off: None,
            end_off: size,
        }
    }

    pub fn fingerprint(&self) -> u32 {
        let mut buf = Vec::with_capacity(U64_SIZE * 3);
        buf.put_u64(self.file_id);
        if let Some(start_off) = self.start_off {
            buf.put_u64(start_off);
        }
        buf.put_u64(self.end_off);
        farmhash::fingerprint32(&buf)
    }

    pub fn size(&self) -> u64 {
        match self.start_off {
            Some(start_off) => self.end_off - start_off,
            None => self.end_off,
        }
    }

    pub fn last_bytes(&self) -> Option<u64> {
        match self.start_off {
            Some(_) => None,
            None => Some(self.end_off)
        }
    }

    pub fn offset(&self) -> Option<(u64, u64)> {
        self.start_off.map(|start_off| (start_off, self.end_off))
    }
}

impl fmt::Display for FileSegmentIdent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.start_off {
            Some(start_off) => {
                write!(f, "{}-{}-{}", self.file_id, start_off, self.end_off)
            }
            None => {
                write!(f, "{}--{}", self.file_id, self.end_off)
            }
        }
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
        let evict_cb = Box::new(move |items: Vec<FileSegmentIdent>| {
            async move {
                if let Err(err) = evict_tx.send(items).await {
                    warn!("failed to send evict items to channel"; "err" => ?err);
                }
            }
        });

        let queue_len = cache_capacity * 4 / segment_size as i64;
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
                mgr: self.clone(),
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

/// Note for implementation
///
/// * Should NOT cross async boundary when holding reference of `DashMap` to avoid deadlock.
/// * Should always acquire segment lock first, then operate on `DashMap`.
impl FileSegmentManagerCore {
    async fn read_segment(&self, ident: FileSegmentIdent, ftype: FileType, start_off: u64, end_off: u64) -> Result<Bytes> {
        let (seg_start_off, seg_end_off) = ident.offset().unwrap();
        assert!(seg_start_off <= start_off && end_off <= seg_end_off);

        let (segment, guard) = self.local_segments.get_locked(ident.clone());
        let is_dropped = guard.pos == FifoItemPos::Dropped;

        self.fifo.read(FifoItem { ident: ident.clone(), segment }, guard).await?;

        if is_dropped {
            let (data, _) = self.get_segment_from_remote(&ident, ftype, false).await?;
            self.save_segment_to_local(&ident, data.clone()).await?;
            Ok(data.slice((start_off - seg_start_off) as usize..(end_off - seg_end_off) as usize))
        } else {
            self.get_segment_from_local(&ident, Some((start_off, end_off))).await
        }
    }

    async fn read_last_segment(&self, ident: FileSegmentIdent, ftype: FileType) -> Result<(Bytes, u64)> {
        let seg_last_bytes = ident.last_bytes().unwrap();

        let (segment, guard) = self.local_segments.get_locked(ident.clone());
        let is_dropped = guard.pos == FifoItemPos::Dropped;

        self.fifo.read(FifoItem { ident: ident.clone(), segment }, guard).await?;

        if is_dropped {
            let (data, total_size) = self.get_segment_from_remote(&ident, ftype, true).await?;
            self.save_segment_to_local(&ident, data.clone()).await?;
            Ok((data, total_size.unwrap()))
        } else {
            let data = self.get_segment_from_local(&ident, None).await?;
            Ok((data, seg_last_bytes))
        }
    }

    async fn read_footer(&self, file_id: u64, ftype: FileType, total_size: TotalSizeGuard) -> Result<u64> {
        debug_assert_eq!(*total_size, 0);
        let footer_size = ftype.footer_size();
    }

    async fn evict(&self, ident: FileSegmentIdent) -> bool {
        let (segment, mut guard) = self.local_segments.get_locked(ident.clone()).await;
        match guard.pos {
            FifoItemPos::Out => {
                // Note: The segment is not removed from local_segments. As it's not easy to handle the rare condition that a segment was removed in a very short time just after enqueue.

                info!("evict segment"; "ident" => ident);
                let path = self.local_path.join(self.segment_local_filename(&ident));
                if let Err(err) = fs::remove_file(&path).await {
                    warn!("remove segment file failed";
                        "ident" => ident,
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
                debug_assert!(false, "segment is already dropped, ident: {:?}", ident);
                warn!("segment is already dropped, maybe duplicated evict"; "ident" => ident);
                false
            }
        }
    }

    async fn get_segment_from_remote(&self, ident: &FileSegmentIdent, ftype: FileType, need_total_size: bool) -> Result<(Bytes, Option<u64>)> {
        let opts = GetObjectOptions {
            start_off: ident.start_off,
            end_off: Some(ident.end_off),
        };
        let file_key = self.s3fs.file_key(ident.file_id, ftype);
        let filename = format!("{ident}.seg");
        Ok(self.s3fs.get_object_ext(
            file_key, filename, opts, need_total_size
        ).await?)
    }

    fn segment_local_filename(&self, ident: &FileSegmentIdent) -> String {
        format!("{ident}.seg")
    }

    async fn save_segment_to_local(&self, ident: &FileSegmentIdent, data: Bytes) -> Result<()> {
        lazy_static::lazy_static! {
            static ref TMP_ID: AtomicU64 = AtomicU64::new(0);
        }

        let filename = self.segment_local_filename(ident);
        let path = self.local_path.join(&filename);

        let filename_tmp = format!("{}.{}.tmp", filename, TMP_ID.fetch_add(1, Relaxed));
        let tmp_path = self.local_path.join(&filename_tmp);

        let mut f = fs::File::create(&path).await.table_ctx(ident.file_id, "segment.create_tmp")?;
        f.write_all(&data).await.table_ctx(ident.file_id, "segment.write_tmp")?;

        fs::rename(&tmp_path, &path).await.table_ctx(ident.file_id, "segment.rename_tmp")?;
        Ok(())
    }

    async fn get_segment_from_local(&self, ident: &FileSegmentIdent, range: Option<(u64, u64)>) -> Result<Bytes> {
        let path = self.local_path.join(self.segment_local_filename(&ident));
        let mut f = fs::File::open(&path).await.table_ctx(ident.file_id, "segment.open")?;

        if let Some((start_off, end_off)) = range {
            let pos = start_off - ident.start_off.unwrap();
            let len = end_off - start_off;
            if pos > 0 {
                f.seek(SeekFrom::Start(pos)).await.table_ctx(ident.file_id, "segment.seek")?;
            }
            let mut buf = Vec::with_capacity(len as usize);
            f.read_exact(&mut buf).await.table_ctx(ident.file_id, "segment.read")?;

            Ok(Bytes::from(buf))
        } else {
            let mut buf = Vec::with_capacity(ident.end_off as usize);
            f.read_exact(&mut buf).await.table_ctx(ident.file_id, "segment.read_last")?;
            Ok(Bytes::from(buf))
        }
    }
}

async fn evict_worker(mgr: FileSegmentManager, mut evict_rx: mpsc::Receiver<Vec<FileSegmentIdent>>) {
    while let Some(segments) = evict_rx.recv().await {
        for ident in segments {
            mgr.evict(ident).await;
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
    core: DashMap<FileSegmentIdent, FileSegmentInfo>,
}

impl ops::Deref for LocalSegmentMap {
    type Target = DashMap<FileSegmentIdent, FileSegmentInfo>;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl LocalSegmentMap {
    async fn get_locked(&self, ident: FileSegmentIdent) -> (FileSegmentInfo, FileSegmentGuard) {
        match self.core.entry(ident) {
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
    ident: FileSegmentIdent,
    segment: FileSegmentInfo,
}

impl FifoItem {
    async fn lock(&self) -> FileSegmentGuard {
        self.segment.lock().await
    }

    fn size(&self) -> u64 {
        self.ident.size()
    }
}

pub type EvictCallback = Box<dyn FnMut(Vec<FifoItem>) -> BoxFuture<'static, ()> + Send + Sync>;

pub struct S3Fifo {
    main_queue: Queue,
    small_queue: Queue,
    ghost_queue: Vec<Mutex<Option<FileSegmentIdent>>>,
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
        if item.ident.size() > self.small_queue.capacity() as u64 / 2 {
            return Err(Error::Other(format!(
                "too large item, ident: {:?}, size: {}",
                item.ident,
                item.ident.size()
            )));
        }
        if matches!(guard.pos, FifoItemPos::Main | FifoItemPos::Small) {
            guard.freq = cmp::min(guard.freq + 1, 3);
        } else {
            guard.freq = 0;
            if self.is_in_ghost(&item.ident).await {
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
                self.insert_ghost(tail.ident.clone()).await;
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

    async fn is_in_ghost(&self, ident: &FileSegmentIdent) -> bool {
        let fingerprint = ident.fingerprint();
        self.ghost_queue[fingerprint as usize % self.ghost_queue.len()]
            .lock()
            .await
            .as_ref()
            .map_or(false, |x| x == ident)
    }

    async fn insert_ghost(&self, ident: FileSegmentIdent) {
        let fingerprint = ident.fingerprint();
        let mut guard = self.ghost_queue[fingerprint as usize % self.ghost_queue.len()]
            .lock()
            .await;
        *guard = Some(ident);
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
