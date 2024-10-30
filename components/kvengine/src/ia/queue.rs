// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

//! An *Single-Threading* implementation of S3-FIFO algorithm.

use std::{
    cell::Cell,
    cmp,
    collections::{HashMap, VecDeque},
    fmt,
    thread::JoinHandle,
    time::Duration,
};

use tikv_util::{sys::thread::StdThreadBuildWrapper, time::UnixSecs};

use crate::{
    ia::{
        manager::{EvictTask, MoveMainTask, WorkerTask},
        types::FileSegmentIdent,
    },
    table::{Error, Result},
};

pub(crate) struct S3Fifo {
    core_tx: crossbeam::channel::Sender<CoreTask>,
    core_handle: Option<JoinHandle<()>>,
}

impl S3Fifo {
    /// `small_cap` can be `0` to disable small queue for test.
    pub(crate) fn new(
        small_cap: i64,
        main_cap: i64,
        item_size: i64,
        worker_tx: crossbeam::channel::Sender<WorkerTask>,
        freq_update_interval: Duration,
    ) -> Self {
        let (core_tx, core_rx) = crossbeam::channel::unbounded();
        let core_handle = std::thread::Builder::new()
            .name("s3fifo".to_string())
            .spawn_wrapper(move || {
                let mut core = S3FifoCore::new(
                    small_cap,
                    main_cap,
                    item_size,
                    freq_update_interval,
                    core_rx,
                    worker_tx,
                );
                core.run()
            })
            .unwrap();
        Self {
            core_tx,
            core_handle: Some(core_handle),
        }
    }

    pub(crate) fn stop(&mut self) {
        if let Some(handle) = self.core_handle.take() {
            self.core_tx.send(CoreTask::Stop).unwrap();
            handle.join().unwrap();
            info!("s3fifo stopped");
        }
    }

    pub(crate) fn read(&self, ident: FileSegmentIdent, insert_main: bool) -> Result<()> {
        self.core_tx
            .send(CoreTask::Read {
                ident: ident.clone(),
                insert_main,
            })
            .map_err(|e| Error::IaMgr(format!("read: send failed: {ident}: {e:?}")))?;
        Ok(())
    }

    pub(crate) async fn get_item(&self, ident: FileSegmentIdent) -> Result<Option<QueueItem>> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let cb = Box::new(move |x| {
            let _ = tx.send(x);
        });
        self.core_tx
            .send(CoreTask::GetItem {
                ident: ident.clone(),
                cb,
            })
            .map_err(|e| Error::IaMgr(format!("get_item: send failed: {ident}: {e:?}")))?;
        Ok(rx.await.unwrap())
    }

    pub(crate) async fn flush_tasks(&self) -> Result<()> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let cb = Box::new(move || {
            let _ = tx.send(());
        });
        self.core_tx
            .send(CoreTask::Flush(cb))
            .map_err(|e| Error::IaMgr(format!("flush_tasks: send failed: {e:?}")))?;
        Ok(rx.await.unwrap())
    }
}

impl Drop for S3Fifo {
    fn drop(&mut self) {
        self.stop();
    }
}

enum CoreTask {
    Read {
        ident: FileSegmentIdent,
        insert_main: bool,
    },
    GetItem {
        ident: FileSegmentIdent,
        cb: Box<dyn FnOnce(Option<QueueItem>) + Send>,
    },
    Flush(Box<dyn FnOnce() + Send>),
    Stop,
}

impl fmt::Debug for CoreTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CoreTask::Read { ident, insert_main } => f
                .debug_struct("Read")
                .field("ident", ident)
                .field("insert_main", insert_main)
                .finish(),
            CoreTask::GetItem { ident, cb: _ } => {
                f.debug_struct("GetItem").field("ident", ident).finish()
            }
            CoreTask::Flush(..) => f.debug_struct("Flush").finish(),
            CoreTask::Stop => f.debug_struct("Stop").finish(),
        }
    }
}

struct S3FifoCore {
    // items: HashMap<FileSegmentIdent, Rc<RefCell<FileSegmentQueueInfo>>>,
    small_queue: Queue,
    main_queue: Queue,
    ghost_queue: Vec<Option<FileSegmentIdent>>,

    /// Minimum interval to update `FileSegmentQueueInfo.freq`.
    freq_update_interval: Duration,

    core_rx: crossbeam::channel::Receiver<CoreTask>,
    worker_tx: crossbeam::channel::Sender<WorkerTask>,
}

impl S3FifoCore {
    /// `small_cap` can be `0` to disable small queue for test.
    fn new(
        small_cap: i64,
        main_cap: i64,
        avg_item_size: i64,
        freq_update_interval: Duration,
        core_rx: crossbeam::channel::Receiver<CoreTask>,
        worker_tx: crossbeam::channel::Sender<WorkerTask>,
    ) -> Self {
        #[cfg(not(any(test, feature = "testexport")))]
        assert!(small_cap > 0);

        let main_queue_len = main_cap / avg_item_size;
        let mut ghost_queue = vec![];
        ghost_queue.resize(main_queue_len as usize, None);
        Self {
            // items: Default::default(),
            small_queue: Queue::new(small_cap, avg_item_size),
            main_queue: Queue::new(main_cap, avg_item_size),
            ghost_queue,
            freq_update_interval,
            core_rx,
            worker_tx,
        }
    }

    fn run(&mut self) {
        info!("s3fifo core started");
        while let Ok(task) = self.core_rx.recv() {
            match task {
                CoreTask::Read { ident, insert_main } => match self.read(&ident, insert_main) {
                    Ok(pos) => debug!("read"; "ident" => %ident, "pos" => ?pos),
                    Err(err) => error!("read failed"; "ident" => %ident, "err" => ?err),
                },
                CoreTask::GetItem { ident, cb } => {
                    cb(self.get_item(&ident));
                }
                CoreTask::Flush(cb) => cb(),
                CoreTask::Stop => {
                    break;
                }
            }
        }
    }

    fn get_item(&self, ident: &FileSegmentIdent) -> Option<QueueItem> {
        self.small_queue
            .get(ident)
            .map(|meta| QueueItem::from_small(meta.clone()))
            .or_else(|| {
                self.main_queue
                    .get(ident)
                    .map(|meta| QueueItem::from_main(meta.clone()))
            })
    }

    fn get_item_ref(&self, ident: &FileSegmentIdent) -> Option<(&QueueItemMeta, QueueItemPos)> {
        self.small_queue
            .get(ident)
            .map(|item| (item, QueueItemPos::Small))
            .or_else(|| {
                self.main_queue
                    .get(ident)
                    .map(|item| (item, QueueItemPos::Main))
            })
    }

    fn read(&mut self, ident: &FileSegmentIdent, insert_main: bool) -> Result<QueueItemPos> {
        debug!("fifo.read"; "ident" => %ident);
        if self.small_queue.capacity() > 0 && ident.size() > self.small_queue.capacity() as u64 {
            return Err(Error::IaMgr(format!(
                "too large item, ident: {:?}, size: {}",
                ident,
                ident.size()
            )));
        }
        let pos = if let Some((queue_item, pos)) = self.get_item_ref(ident) {
            queue_item.access(self.freq_update_interval);
            pos
        } else {
            if insert_main || self.small_queue.capacity() == 0 || self.is_in_ghost(&ident) {
                self.insert_main(ident.clone(), None);
                QueueItemPos::Main
            } else {
                self.insert_small(ident.clone());
                QueueItemPos::Small
            }
        };
        Ok(pos)
    }

    fn insert_small(&mut self, ident: FileSegmentIdent) {
        self.small_queue.push(ident.clone(), None);
        self.evict_small(&ident);
    }

    fn evict_small(&mut self, ident: &FileSegmentIdent) {
        debug!("fifo.evict_small"; "for" => %ident);
        let mut evicted_items = vec![];

        while self.small_queue.is_oversize() {
            let Some((tail, queue_item)) = self.small_queue.pop() else {
                break;
            };

            debug!("fifo.evict_tail (small)";
                "tail" => %tail,
                "queue_item" => ?queue_item,
                "for" => %ident);
            if queue_item.freq() > 1 {
                self.insert_main(tail.clone(), Some(queue_item));
            } else {
                self.insert_ghost(tail.clone());
                evicted_items.push(tail);
            };
        }

        if !evicted_items.is_empty() {
            debug!("fifo.evict_small notify evict items"; "for" => %ident, "items" => ?evicted_items);
            self.notify_to_evict(evicted_items);
        }
    }

    fn insert_main(&mut self, ident: FileSegmentIdent, item: Option<QueueItemMeta>) {
        debug!("fifo.insert_main"; "ident" => %ident);

        self.main_queue.push(ident.clone(), item);
        self.notify_enqueue_main(vec![ident.clone()]);

        self.evict_main(&ident);
    }

    fn evict_main(&mut self, ident: &FileSegmentIdent) {
        debug!("fifo.evict_main"; "for" => %ident);
        let mut evicted_items = vec![];

        while self.main_queue.is_oversize() {
            let Some((tail, queue_item)) = self.main_queue.pop() else {
                break;
            };
            debug!("fifo.evict_tail (main)";
                "tail" => %tail,
                "queue_item" => ?queue_item,
                "for" => %ident);
            if queue_item.freq() > 0 {
                queue_item.freq_desc();
                self.main_queue.push(tail, Some(queue_item));
            } else {
                evicted_items.push(tail);
            };
        }

        if !evicted_items.is_empty() {
            debug!("fifo.evict_main send evicted items"; "for" => %ident, "items" => ?evicted_items);
            self.notify_to_evict(evicted_items);
        }
    }

    fn is_in_ghost(&self, ident: &FileSegmentIdent) -> bool {
        let fingerprint = ident.fingerprint();
        let idx = fingerprint as usize % self.ghost_queue.len();
        self.ghost_queue[idx].as_ref().map_or(false, |x| x == ident)
    }

    fn insert_ghost(&mut self, ident: FileSegmentIdent) {
        let fingerprint = ident.fingerprint();
        let idx = fingerprint as usize % self.ghost_queue.len();
        self.ghost_queue[idx] = Some(ident);
    }

    fn notify_to_evict(&self, items: Vec<FileSegmentIdent>) {
        if let Err(err) = self
            .worker_tx
            .send(WorkerTask::Evict(EvictTask { items, cb: None }))
        {
            warn!("failed to send evict items to channel"; "err" => ?err);
        }
    }

    fn notify_enqueue_main(&self, items: Vec<FileSegmentIdent>) {
        if let Err(err) = self
            .worker_tx
            .send(WorkerTask::MoveMain(MoveMainTask { items }))
        {
            warn!("failed to send move main items to channel"; "err" => ?err);
        }
    }
}

#[derive(Clone, Default)]
pub struct QueueItemMeta {
    freq: Cell<u8>,
    access_time: Cell<u64>,
}

impl fmt::Debug for QueueItemMeta {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueueItemMeta")
            .field("freq", &self.freq.get())
            .field("access_time", &self.access_time.get())
            .finish()
    }
}

impl QueueItemMeta {
    pub(crate) fn freq(&self) -> u8 {
        self.freq.get()
    }

    pub(crate) fn freq_desc(&self) {
        self.freq.update(|x| x - 1);
    }

    pub(crate) fn access(&self, freq_update_interval: Duration) {
        let now = UnixSecs::now().into_inner();
        if now.saturating_sub(self.access_time.get()) >= freq_update_interval.as_secs() {
            self.access_time.set(now);
            self.freq.set(cmp::min(self.freq.get() + 1, 3))
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum QueueItemPos {
    Small,
    Main,
}

#[derive(Clone, Debug)]
pub struct QueueItem {
    // For debug info.
    #[allow(dead_code)]
    pub meta: QueueItemMeta,
    pub pos: QueueItemPos,
}

impl QueueItem {
    pub(crate) fn from_small(meta: QueueItemMeta) -> Self {
        Self {
            meta,
            pos: QueueItemPos::Small,
        }
    }

    pub(crate) fn from_main(meta: QueueItemMeta) -> Self {
        Self {
            meta,
            pos: QueueItemPos::Main,
        }
    }
}

struct Queue {
    items: HashMap<FileSegmentIdent, QueueItemMeta>,
    queue: VecDeque<FileSegmentIdent>,
    cap: i64,
    total_size: i64,
}

impl Queue {
    fn new(cap: i64, item_size: i64) -> Self {
        Self {
            items: HashMap::new(),
            queue: VecDeque::with_capacity((cap / item_size) as usize),
            cap,
            total_size: 0,
        }
    }

    fn get(&self, ident: &FileSegmentIdent) -> Option<&QueueItemMeta> {
        self.items.get(ident)
    }

    fn push(&mut self, ident: FileSegmentIdent, item_opt: Option<QueueItemMeta>) {
        self.total_size += ident.size() as i64;
        self.items
            .insert(ident.clone(), item_opt.unwrap_or_default());
        self.queue.push_back(ident);
    }

    fn pop(&mut self) -> Option<(FileSegmentIdent, QueueItemMeta)> {
        let tail = self.queue.pop_front();
        if let Some(ident) = tail {
            self.total_size -= ident.size() as i64;
            let item = self.items.remove(&ident).unwrap();
            Some((ident, item))
        } else {
            None
        }
    }

    fn is_oversize(&self) -> bool {
        self.total_size > self.cap
    }

    fn capacity(&self) -> i64 {
        self.cap
    }
}
