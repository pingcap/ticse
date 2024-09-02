// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    assert_matches::debug_assert_matches,
    cmp, ops,
    path::PathBuf,
    sync::{
        atomic::{AtomicI64, Ordering::Relaxed},
        Arc,
    },
};

use async_recursion::async_recursion;
use crossbeam_queue::ArrayQueue;
use dashmap::DashMap;
use tokio::sync::{Mutex, OwnedMutexGuard};

use super::{Error, Result};
use crate::dfs::{Dfs, FileType};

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
    segments: Vec<FileSegmentId>,
    manager: FileSegmentManager,
}

impl IaFile {
    pub async fn open(id: u64, ftype: FileType, manager: FileSegmentManager) -> Self {}
}

#[repr(C)]
#[derive(Clone, PartialEq, Hash, Debug)]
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

pub struct FileSegmentManager {
    core: Arc<FileSegmentManagerCore>,
}

impl ops::Deref for FileSegmentManager {
    type Target = FileSegmentManagerCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

pub struct FileSegmentManagerCore {
    segments: DashMap<FileSegmentId, FileSegmentInfo>,
    fifo: S3Fifo,
    local_path: PathBuf,
    dfs: Arc<dyn Dfs>,
}

#[derive(Clone)]
pub struct FileSegmentInfo {
    total_size: u64,
    queue_info: Arc<Mutex<FileSegmentQueueInfo>>,
}

struct FileSegmentQueueInfo {
    freq: u8,
    pos: S3FifoItemPos,
}

#[repr(u8)]
#[derive(Debug)]
pub enum S3FifoItemPos {
    Out,
    Main,
    Small,
}

#[derive(Clone)]
pub struct FifoItem {
    id: FileSegmentId,
    info: FileSegmentInfo,
}

impl FifoItem {
    async fn lock(&self) -> OwnedMutexGuard<FileSegmentQueueInfo> {
        self.info.queue_info.clone().lock_owned().await
    }
}

pub type EvictCallback = Box<dyn Fn(Vec<FifoItem>) + Send + Sync>;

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

    pub async fn read(&self, item: FifoItem) -> Result<()> {
        if item.id.size() > self.small_queue.capacity() as u64 / 2 {
            return Err(Error::Other(format!(
                "too large item, id: {:?}, size: {}",
                item.id,
                item.id.size()
            )));
        }
        let mut guard = item.lock().await;
        if matches!(guard.pos, S3FifoItemPos::Main | S3FifoItemPos::Small) {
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

    async fn insert_small(&self, item: FifoItem, mut guard: OwnedMutexGuard<FileSegmentQueueInfo>) {
        guard.pos = S3FifoItemPos::Small;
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
            debug_assert_matches!(guard.pos, S3FifoItemPos::Small);
            if guard.freq > 1 {
                self.insert_main(tail, guard).await;
            } else {
                self.insert_ghost(tail.id.clone()).await;
                guard.pos = S3FifoItemPos::Out;
                drop(guard);
                evicted_items.push(tail);
            };
        }

        if !evicted_items.is_empty() {
            (self.evict_cb)(evicted_items);
        }
    }

    #[async_recursion]
    async fn insert_main(&self, item: FifoItem, mut guard: OwnedMutexGuard<FileSegmentQueueInfo>) {
        guard.pos = S3FifoItemPos::Main;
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
            debug_assert_matches!(guard.pos, S3FifoItemPos::Main);
            if guard.freq > 0 {
                guard.freq -= 1;
                self.insert_main(tail, guard).await;
            } else {
                guard.pos = S3FifoItemPos::Out;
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
        let mut delta = item.info.size as i64;
        let tail = self.queue.force_push(item);
        delta -= tail.as_ref().map_or(0, |tail| tail.info.size as i64);
        self.total_size.fetch_add(delta, Relaxed);
        tail
    }

    fn pop(&self) -> Option<FifoItem> {
        let tail = self.queue.pop();
        if let Some(item) = tail.as_ref() {
            self.total_size.fetch_sub(item.info.size as i64, Relaxed);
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
