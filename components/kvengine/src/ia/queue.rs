// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

//! An *Single-Threading* implementation of S3-FIFO algorithm.

use std::{
    assert_matches::debug_assert_matches,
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
        queue_mt::{FifoItemPos, FileSegmentQueueInfo},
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

    pub(crate) fn read(&self, ident: FileSegmentIdent, insert_main: bool) {
        if let Err(err) = self.core_tx.send(CoreTask::Read {
            ident: ident.clone(),
            insert_main,
        }) {
            error!("read: send failed"; "ident" => %ident, "err" => ?err);
        }
    }

    pub(crate) async fn get_item(&self, ident: FileSegmentIdent) -> Option<FileSegmentQueueInfo> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let cb = Box::new(move |x| {
            let _ = tx.send(x);
        });
        if let Err(err) = self.core_tx.send(CoreTask::GetItem {
            ident: ident.clone(),
            cb,
        }) {
            error!("get item: send failed"; "ident" => %ident, "err" => ?err);
            None
        } else {
            rx.await.unwrap()
        }
    }

    pub(crate) async fn flush_tasks(&self) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let cb = Box::new(move || {
            let _ = tx.send(());
        });
        if let Err(err) = self.core_tx.send(CoreTask::Flush(cb)) {
            error!("flush tasks: send failed"; "err" => ?err);
        } else {
            rx.await.unwrap()
        }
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
        cb: Box<dyn FnOnce(Option<FileSegmentQueueInfo>) + Send>,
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
            CoreTask::Flush(..) => f.debug_struct("Stop").finish(),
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

type QueueItemMap = HashMap<FileSegmentIdent, FileSegmentQueueInfo>;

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
        let mut items = HashMap::new();
        while let Ok(task) = self.core_rx.recv() {
            match task {
                CoreTask::Read { ident, insert_main } => {
                    match self.read(&ident, &mut items, insert_main) {
                        Ok(pos) => debug!("read"; "ident" => %ident, "pos" => ?pos),
                        Err(err) => error!("read failed"; "ident" => %ident, "err" => ?err),
                    }
                }
                CoreTask::GetItem { ident, cb } => {
                    cb(items.get(&ident).cloned());
                }
                CoreTask::Flush(cb) => cb(),
                CoreTask::Stop => {
                    break;
                }
            }
        }
    }

    fn read(
        &mut self,
        ident: &FileSegmentIdent,
        items: &mut QueueItemMap,
        insert_main: bool,
    ) -> Result<FifoItemPos> {
        debug!("fifo.read"; "ident" => %ident);
        if self.small_queue.capacity() > 0 && ident.size() > self.small_queue.capacity() as u64 {
            return Err(Error::Other(format!(
                "too large item, ident: {:?}, size: {}",
                ident,
                ident.size()
            )));
        }
        let queue_info = items.entry(ident.clone()).or_default();
        let pos = if matches!(queue_info.pos, FifoItemPos::Main | FifoItemPos::Small) {
            let now = UnixSecs::now().into_inner();
            if now.saturating_sub(queue_info.access_time) >= self.freq_update_interval.as_secs() {
                queue_info.freq = cmp::min(queue_info.freq + 1, 3);
                queue_info.access_time = now;
            }
            queue_info.pos
        } else {
            queue_info.freq = 0;
            if insert_main || self.small_queue.capacity() == 0 || self.is_in_ghost(&ident) {
                queue_info.pos = FifoItemPos::Main;
                self.insert_main(ident.clone(), items);
                self.notify_move_main_items(vec![ident.clone()]);
                FifoItemPos::Main
            } else {
                queue_info.pos = FifoItemPos::Small;
                self.insert_small(ident.clone(), items);
                FifoItemPos::Small
            }
        };
        Ok(pos)
    }

    fn insert_small(&mut self, ident: FileSegmentIdent, items: &mut QueueItemMap) {
        // queue_info.pos = FifoItemPos::Small;
        self.small_queue.push(ident.clone());

        self.evict_small(&ident, items);
    }

    fn evict_small(&mut self, ident: &FileSegmentIdent, items: &mut QueueItemMap) {
        debug!("fifo.evict_small"; "for" => %ident);
        let mut evicted_items = vec![];
        let mut move_main_items = vec![];

        while self.small_queue.is_oversize() {
            let Some(tail) = self.small_queue.pop() else {
                break;
            };

            let queue_info = items.get_mut(&tail).unwrap();
            debug_assert_matches!(queue_info.pos, FifoItemPos::Small);
            debug!("fifo.evict_tail (small)";
                "tail" => %tail,
                "queue_info" => ?queue_info,
                "for" => %ident);
            if queue_info.freq > 1 {
                queue_info.pos = FifoItemPos::Main;
                self.insert_main(tail.clone(), items);
                move_main_items.push(tail);
            } else {
                self.insert_ghost(tail.clone());
                // items.remove(&tail);
                queue_info.pos = FifoItemPos::ToEvict;
                evicted_items.push(tail);
            };
        }

        if !evicted_items.is_empty() {
            debug!("fifo.evict_small notify evict items"; "for" => %ident, "items" => ?evicted_items);
            self.notify_evict_items(evicted_items);
        }
        if !move_main_items.is_empty() {
            debug!("fifo.evict_small notify move main items"; "for" => %ident, "items" => ?move_main_items);
            self.notify_move_main_items(move_main_items);
        }
    }

    fn insert_main(&mut self, ident: FileSegmentIdent, items: &mut QueueItemMap) {
        debug!("fifo.insert_main"; "ident" => %ident);

        // queue_info.pos = FifoItemPos::Main;
        self.main_queue.push(ident.clone());

        self.evict_main(&ident, items);
    }

    fn evict_main(&mut self, ident: &FileSegmentIdent, items: &mut QueueItemMap) {
        debug!("fifo.evict_main"; "for" => %ident);
        let mut evicted_items = vec![];

        while self.main_queue.is_oversize() {
            let Some(tail) = self.main_queue.pop() else {
                break;
            };
            let queue_info = items.get_mut(&tail).unwrap();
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
                evicted_items.push(tail);
            };
        }

        if !evicted_items.is_empty() {
            debug!("fifo.evict_main send evicted items"; "for" => %ident, "items" => ?evicted_items);
            self.notify_evict_items(evicted_items);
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

    fn notify_evict_items(&self, items: Vec<FileSegmentIdent>) {
        if let Err(err) = self
            .worker_tx
            .send(WorkerTask::Evict(EvictTask { items, cb: None }))
        {
            warn!("failed to send evict items to channel"; "err" => ?err);
        }
    }

    fn notify_move_main_items(&self, items: Vec<FileSegmentIdent>) {
        if let Err(err) = self
            .worker_tx
            .send(WorkerTask::MoveMain(MoveMainTask { items }))
        {
            warn!("failed to send move main items to channel"; "err" => ?err);
        }
    }
}

struct Queue {
    queue: VecDeque<FileSegmentIdent>,
    cap: i64,
    total_size: i64,
}

impl Queue {
    fn new(cap: i64, item_size: i64) -> Self {
        Self {
            queue: VecDeque::with_capacity((cap / item_size) as usize),
            cap,
            total_size: 0,
        }
    }

    fn push(&mut self, item: FileSegmentIdent) {
        self.total_size += item.size() as i64;
        self.queue.push_back(item);
    }

    fn pop(&mut self) -> Option<FileSegmentIdent> {
        let tail = self.queue.pop_front();
        if let Some(item) = &tail {
            self.total_size -= item.size() as i64;
        }
        tail
    }

    fn is_oversize(&self) -> bool {
        self.total_size > self.cap
    }

    fn capacity(&self) -> i64 {
        self.cap
    }
}
