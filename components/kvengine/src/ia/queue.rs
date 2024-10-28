// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

//! An implementation of S3-FIFO algorithm.
//!
//! See https://s3fifo.com/ for the paper and relevant materials.
//!
//! Some detail:
//!
//! - Access to different files are lock-free by using the lock-free queue ring
//!   buffer `crossbeam_queue::SegQueue` as underlying data structure.
//!
//! - Access to the same file are serialized by two locks:
//!
//!   - Cache status (whether it's in local disk/memory) is maintained by
//!     `FileSegmentInfo.status` to avoid duplicated download from remote and
//!     save to local. This lock is heavy as the duration of download will be
//!     long.
//!
//!   - Queue status (whether it's in the queue and in which queue) is
//!     maintained by `FileSegmentInfo.queue_info` to keep consistency of the
//!     actual position of the item.
//!
//! - The reason for using two locks is that in process of enqueue, we need to
//!   evict some items because the queue is full. The evict process need to
//!   change queue info of other items, if using only one lock, it is likely to
//!   deadlock as the lock for cache status is heavy as mentioned above.
//!
//! - In enqueue process, we must release the locks of the enqueue item before
//!   change the queue info of the evicted items. Otherwise, the deadlock would
//!   happen.
//!
//! - The eviction process is async for performance reason, but the channel is
//!   bounded to limit the excessive capacity usage.
//!
//! - About ghost queue:
//!
//!   - The ghost queue keep the access frequency after a item has been evicted
//!     from small queue, and determine whether the item is *WARM* and should
//!     enqueue to main on next access.
//!
//!   - Currently a simplified implementation is used (using an array with
//!     length the same as the main queue according to the paper, but timestamp
//!     is not considered), to be cheap for reading & writing. But it may not be
//!     efficiency enough. Subsequently, we need to evaluate and optimize by
//!     simulating the load of real environment.

use std::{
    assert_matches::debug_assert_matches,
    cmp, fmt,
    sync::{
        atomic::{AtomicI64, Ordering::Relaxed},
        Arc,
    },
    time::Duration,
};

use crossbeam_queue::SegQueue;
use tikv_util::time::UnixSecs;
use tokio::sync::{mpsc, Mutex, OwnedMutexGuard};

use crate::{
    ia::{
        manager::{EvictTask, MoveMainTask, WorkerTask},
        types::{FileSegmentIdent, FileSegmentQueueGuard, FileSegmentQueueInfo, GuardMap},
    },
    table::{Error, Result},
};

/// Lifecycle of a segment:
/// Null -> Small -> Main -> ToEvict -> Null
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Default)]
pub(crate) enum FifoItemPos {
    #[default]
    Null, // The item is newly created or has been dropped.
    Small,
    Main,
    ToEvict,
}

#[derive(Clone)]
pub(crate) struct FifoItem {
    pub(crate) ident: FileSegmentIdent,
    pub(crate) queue_info: Arc<Mutex<FileSegmentQueueInfo>>,
}

impl fmt::Debug for FifoItem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut de = f.debug_struct("FifoItem");
        de.field("ident", &self.ident);
        if let Ok(queue_info) = self.queue_info.try_lock() {
            de.field("queue_info", &queue_info);
        } else {
            de.field("queue_info", &"<locked>");
        }
        de.finish()
    }
}

pub(crate) struct S3Fifo {
    items: GuardMap<FileSegmentIdent, FileSegmentQueueInfo>,
    small_queue: Queue,
    main_queue: Queue,
    ghost_queue: Vec<Mutex<Option<FileSegmentIdent>>>,
    pub(crate) worker_tx: mpsc::Sender<WorkerTask>,

    /// Minimum interval to update `FileSegmentQueueInfo.freq`.
    freq_update_interval: Duration,
}

impl S3Fifo {
    /// `small_cap` can be `0` to disable small queue for test.
    pub(crate) fn new(
        small_cap: i64,
        main_cap: i64,
        avg_item_size: i64,
        worker_tx: mpsc::Sender<WorkerTask>,
        freq_update_interval: Duration,
    ) -> Self {
        #[cfg(not(any(test, feature = "testexport")))]
        assert!(small_cap > 0);

        let main_queue_len = main_cap / avg_item_size;
        let mut ghost_queue = vec![];
        ghost_queue.resize_with(main_queue_len as usize, || Mutex::new(None));
        Self {
            items: Default::default(),
            small_queue: Queue::new(small_cap),
            main_queue: Queue::new(main_cap),
            ghost_queue,
            worker_tx,
            freq_update_interval,
        }
    }

    /// `on_enqueue` will NOT be invoked if the item is already in the queue.
    pub(crate) async fn read(
        &self,
        ident: &FileSegmentIdent,
        insert_main: bool,
        on_enqueue: Option<impl FnOnce() + Send>,
    ) -> Result<FifoItemPos> {
        debug!("fifo.read"; "ident" => %ident);
        if self.small_queue.capacity() > 0 && ident.size() > self.small_queue.capacity() as u64 {
            return Err(Error::Other(format!(
                "too large item, ident: {:?}, size: {}",
                ident,
                ident.size()
            )));
        }
        let mut queue_info = self.items.get_locked(ident.clone()).await;
        let pos = if matches!(queue_info.pos, FifoItemPos::Main | FifoItemPos::Small) {
            let now = UnixSecs::now().into_inner();
            if now.saturating_sub(queue_info.access_time) >= self.freq_update_interval.as_secs() {
                queue_info.freq = cmp::min(queue_info.freq + 1, 3);
                queue_info.access_time = now;
            }
            queue_info.pos
        } else {
            queue_info.freq = 0;
            if insert_main || self.small_queue.capacity() == 0 || self.is_in_ghost(ident).await {
                self.insert_main(ident.clone(), queue_info, on_enqueue)
                    .await;
                FifoItemPos::Main
            } else {
                self.insert_small(ident.clone(), queue_info, on_enqueue)
                    .await;
                FifoItemPos::Small
            }
        };
        Ok(pos)
    }

    async fn insert_small(
        &self,
        ident: FileSegmentIdent,
        mut queue_info: FileSegmentQueueGuard,
        on_enqueue: Option<impl FnOnce() + Send>,
    ) {
        queue_info.pos = FifoItemPos::Small;
        self.small_queue.push(ident.clone());
        drop(queue_info);
        if let Some(cb) = on_enqueue {
            cb();
        }

        self.evict_small(&ident).await;
    }

    async fn evict_small(&self, ident: &FileSegmentIdent) {
        debug!("fifo.evict_small"; "for" => %ident);
        let mut evicted_items = vec![];
        let mut move_main_items = vec![];

        while self.small_queue.is_oversize() {
            let Some(tail) = self.small_queue.pop() else {
                break;
            };

            let mut queue_info = self.items.get_locked(tail.clone()).await;
            let mutex = OwnedMutexGuard::mutex(&queue_info).clone();
            debug_assert_matches!(queue_info.pos, FifoItemPos::Small);
            debug!("fifo.evict_tail (small)";
                "tail" => %tail,
                "queue_info" => ?queue_info,
                "for" => %ident);
            if queue_info.freq > 1 {
                self.insert_main(tail.clone(), queue_info, None::<fn()>)
                    .await;
                move_main_items.push(FifoItem {
                    ident: tail,
                    queue_info: mutex,
                });
            } else {
                self.insert_ghost(tail.clone()).await;
                queue_info.pos = FifoItemPos::ToEvict;
                evicted_items.push(FifoItem {
                    ident: tail,
                    queue_info: mutex,
                });
            };
        }

        if !evicted_items.is_empty() {
            debug!("fifo.evict_small notify evict items"; "for" => %ident, "items" => ?evicted_items);
            self.notify_evict_items(evicted_items).await;
        }
        if !move_main_items.is_empty() {
            info!("fifo.evict_small notify move main items"; "for" => %ident, "items" => ?move_main_items);
            self.notify_move_main_items(move_main_items).await;
        }
    }

    async fn insert_main(
        &self,
        ident: FileSegmentIdent,
        mut queue_info: FileSegmentQueueGuard,
        on_enqueue: Option<impl FnOnce() + Send>,
    ) {
        debug!("fifo.insert_main"; "ident" => %ident);

        queue_info.pos = FifoItemPos::Main;
        self.main_queue.push(ident.clone());
        drop(queue_info);
        if let Some(cb) = on_enqueue {
            cb();
        }

        self.evict_main(&ident).await;
    }

    async fn evict_main(&self, ident: &FileSegmentIdent) {
        debug!("fifo.evict_main"; "for" => %ident);
        let mut evicted_items = vec![];

        while self.main_queue.is_oversize() {
            let Some(tail) = self.main_queue.pop() else {
                break;
            };
            let mut queue_info = self.items.get_locked(tail.clone()).await;
            debug_assert_matches!(queue_info.pos, FifoItemPos::Main);
            debug!("fifo.evict_tail (main)";
                "tail" => %tail,
                "queue_info" => ?queue_info,
                "for" => %ident);
            if queue_info.freq > 0 {
                queue_info.freq -= 1;
                self.main_queue.push(tail);
            } else {
                queue_info.pos = FifoItemPos::ToEvict;
                evicted_items.push(FifoItem {
                    ident: tail,
                    queue_info: OwnedMutexGuard::mutex(&queue_info).clone(),
                });
            };
        }

        if !evicted_items.is_empty() {
            debug!("fifo.evict_main send evicted items"; "for" => %ident, "items" => ?evicted_items);
            self.notify_evict_items(evicted_items).await;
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

    pub(crate) async fn evict_item(
        &self,
        ident: &FileSegmentIdent,
    ) -> Option<FileSegmentQueueGuard> {
        let check_evict = |queue_info: &FileSegmentQueueInfo| -> bool {
            match queue_info.pos {
                FifoItemPos::ToEvict => true,
                FifoItemPos::Main | FifoItemPos::Small => {
                    // The segment enqueue again before evict.
                    info!("evict item: skip, the segment is in queue"; "ident" => %ident, "queue_info" => ?queue_info);
                    false
                }
                FifoItemPos::Null => {
                    info!("evict item: skip, the segment is already dropped"; "ident" => %ident);
                    false
                }
            }
        };

        self.items.try_remove_if(ident, check_evict).await
    }

    async fn notify_evict_items(&self, items: Vec<FifoItem>) {
        if let Err(err) = self
            .worker_tx
            .send(WorkerTask::Evict(EvictTask { items, cb: None }))
            .await
        {
            warn!("failed to send evict items to channel"; "err" => ?err);
        }
    }

    async fn notify_move_main_items(&self, items: Vec<FifoItem>) {
        if let Err(err) = self
            .worker_tx
            .send(WorkerTask::MoveMain(MoveMainTask { items }))
            .await
        {
            warn!("failed to send move main items to channel"; "err" => ?err);
        }
    }

    pub(crate) fn get_item(&self, ident: FileSegmentIdent) -> Option<FifoItem> {
        let queue_info = self.items.get(&ident)?.value().clone();
        Some(FifoItem { ident, queue_info })
    }

    #[cfg(any(test, feature = "testexport"))]
    pub(crate) async fn get_locked_item(&self, ident: FileSegmentIdent) -> FileSegmentQueueGuard {
        self.items.get_locked(ident).await
    }
}

struct Queue {
    queue: SegQueue<FileSegmentIdent>,
    cap: i64,
    total_size: AtomicI64,
}

impl Queue {
    fn new(cap: i64) -> Self {
        Self {
            queue: SegQueue::new(),
            cap,
            total_size: AtomicI64::new(0),
        }
    }

    fn push(&self, item: FileSegmentIdent) {
        self.total_size.fetch_add(item.size() as i64, Relaxed);
        self.queue.push(item);
    }

    fn pop(&self) -> Option<FileSegmentIdent> {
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
