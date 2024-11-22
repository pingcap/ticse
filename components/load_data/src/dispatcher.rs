// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cmp::{Ordering, Reverse},
    collections::{BinaryHeap, HashMap, HashSet},
    fs, mem,
    sync::{Arc, Mutex, RwLock},
};

use bytes::{Buf, Bytes};
use dashmap::DashMap;
use kvengine::{get_shard_property, ENCRYPTION_KEY};
use tikv_util::{
    error, info,
    mpsc::{Receiver, Sender},
    time::Instant,
};

use crate::{
    checkpoint_storage::{LoadDataCheckpointCtx, LoadDataWorkerState, LocalFileCheckpointStorage},
    error::Result,
    kv::DuplicateEntry,
    task::{
        get_common_prefix, get_shard_meta, FlushResult, FlushStates, LoadDataConfig,
        LoadDataContext, LoadTaskMsg, LoadTaskScheduler, LoadTaskStates, PutChunkResult,
        TaskContext, WritersStates, GET_SHARD_META_TIMEOUT,
    },
    worker::{BuildingWorker, BuildingWorkerMsg, FileMeta, KvPairsWorker, KvPairsWorkerMsg},
};

pub struct Dispatcher {
    config: LoadDataConfig,
    ctx: LoadDataContext,
    task_ctx: TaskContext,
    worker_nums: u64,
    scheduler: LoadTaskScheduler,
    receiver: Receiver<LoadTaskMsg>,
    kvpairs_worker_senders: HashMap<u64, Sender<KvPairsWorkerMsg>>,
    building_worker_senders: HashMap<u64, Sender<BuildingWorkerMsg>>,
    writer2worker: HashMap<u64, u64>,
    next_worker: u64,
    checkpoint_store: Arc<Mutex<LocalFileCheckpointStorage>>,
}

impl Dispatcher {
    pub fn new(
        config: LoadDataConfig,
        ctx: LoadDataContext,
        task_ctx: TaskContext,
        mut checkpoint_ctx: LoadDataCheckpointCtx,
        ended_tasks: Arc<DashMap<String, (i64, Option<String>)>>, /* task_id -> (end_time,
                                                                   * Option<keyspace_id>) */
    ) -> Self {
        let worker_nums = config.worker_nums as u64;

        let mut writer2worker = HashMap::default();
        let mut flushed_files = 0;
        let mut created_files = 0;
        let mut total_kvs = 0;
        for worker_id in 0..worker_nums {
            let worker_ctx = checkpoint_ctx.get_kvpairs_worker_ctx(worker_id);
            for writer_id in worker_ctx.flushed_chunk_ids.keys() {
                writer2worker.insert(*writer_id, worker_id);
            }
            flushed_files += worker_ctx.l0_file_metas.len() + worker_ctx.l1_file_metas.len();

            let worker_ctx = checkpoint_ctx.get_building_worker_ctx(worker_id);
            for sst_meta in &worker_ctx.sst_metas {
                total_kvs += sst_meta.keys
            }
            created_files += worker_ctx.sst_metas.len();
        }
        let finished = checkpoint_ctx.get_state() == LoadDataWorkerState::IngestedSst;
        let duplicated_entries = checkpoint_ctx.get_duplicated_entries();

        let states = LoadTaskStates {
            task_id: task_ctx.task_id.clone(),
            canceled: checkpoint_ctx.canceled,
            finished,
            error: checkpoint_ctx.error.clone(),
            flushed_files,
            created_files,
            total_kvs,
            ingested_regions: 0,
            duplicated_entries,
        };

        let mut checkpoint_store =
            LocalFileCheckpointStorage::new(checkpoint_ctx, ctx.dir.clone()).unwrap();
        if !checkpoint_store.get_is_recover() {
            // TODO(zeminzhou): for a smooth transition
            checkpoint_store.set_new_model();
            checkpoint_store.flush_checkpoint_ctx().unwrap();
        }
        let checkpoint_store = Arc::new(Mutex::new(checkpoint_store));

        let (sender, receiver) = tikv_util::mpsc::unbounded();
        let scheduler = LoadTaskScheduler {
            sender,
            states: Arc::new(RwLock::new(states)),
            writers: Arc::new(RwLock::new(WritersStates::default())),
            checkpoint_store: checkpoint_store.clone(),
            thread_handle: None,
            ended_tasks,
            keyspace_id: Arc::new(Mutex::new(None)),
        };

        Self {
            config,
            ctx,
            task_ctx,
            worker_nums,
            scheduler,
            writer2worker,
            next_worker: 0,
            receiver,
            kvpairs_worker_senders: HashMap::default(),
            building_worker_senders: HashMap::default(),
            checkpoint_store,
        }
    }

    pub fn run(&mut self) {
        while let Ok(msg) = self.receiver.recv() {
            match msg {
                LoadTaskMsg::AddChunk {
                    writer_id,
                    chunk_id,
                    chunk_data,
                    cb,
                } => {
                    if self.scheduler.is_canceled() || self.scheduler.is_finished() {
                        let result = PutChunkResult {
                            handled_chunk_id: 0,
                            flushed_chunk_id: 0,
                            canceled: self.scheduler.is_canceled(),
                            finished: self.scheduler.is_finished(),
                            error: self.scheduler.error_msg(),
                        };
                        info!(
                            "{} dispatcher skip chunk, canceled: {}, finished: {}, error message: {}",
                            self.task_ctx.task_id, result.canceled, result.finished, result.error,
                        );
                        cb(result);
                        continue;
                    }
                    if self.task_ctx.inner_key_off.is_none() {
                        if let Err(err) = self.set_inner_key_off_and_encryption_key(&chunk_data) {
                            error!(
                                "{} dispatcher failed to set inner key off, error: {:?}",
                                self.task_ctx.task_id, err
                            );
                            self.scheduler.cancel(format!(
                                "{} dispatcher error: {:?}",
                                self.task_ctx.task_id, err
                            ));
                            continue;
                        }
                    }

                    let worker_id = self.pick_worker(writer_id);
                    let sender = self.get_worker_sender(worker_id);
                    sender
                        .send(KvPairsWorkerMsg::AddChunk {
                            writer_id,
                            chunk_id,
                            chunk_data,
                            cb,
                        })
                        .unwrap();
                }
                LoadTaskMsg::Build { compression_type } => {
                    if self.scheduler.is_canceled() || self.scheduler.is_finished() {
                        continue;
                    }
                    self.build(compression_type);
                }
                LoadTaskMsg::Flush {
                    writer_id,
                    flush_file_count,
                    cb,
                } => {
                    if self.scheduler.is_canceled() || self.scheduler.is_finished() {
                        let flush_result = FlushResult {
                            flushed_chunk_ids: HashMap::default(),
                            canceled: self.scheduler.is_canceled(),
                            finished: self.scheduler.is_finished(),
                            error: self.scheduler.error_msg(),
                        };
                        info!(
                            "{} dispatcher skip flushing, canceled: {}, finished: {}, error message: {}",
                            self.task_ctx.task_id,
                            flush_result.canceled,
                            flush_result.finished,
                            flush_result.error,
                        );
                        cb(FlushStates::FlushResult { flush_result });
                        continue;
                    }

                    let worker_id = self.pick_worker(writer_id);
                    let sender = self.kvpairs_worker_senders.get(&worker_id).unwrap();
                    sender
                        .send(KvPairsWorkerMsg::Flush {
                            writer_id,
                            flush_file_count,
                            cb,
                        })
                        .unwrap();
                }
                LoadTaskMsg::Cleanup => {
                    info!("{} dispatcher cleanup", self.task_ctx.task_id);
                    for sender in self.kvpairs_worker_senders.values() {
                        sender.send(KvPairsWorkerMsg::Cleanup).unwrap();
                    }
                    for sender in self.building_worker_senders.values() {
                        sender.send(BuildingWorkerMsg::Cleanup).unwrap();
                    }
                    self.checkpoint_store
                        .lock()
                        .unwrap()
                        .clean_checkpoint_data();
                    let task_dir = self.ctx.dir.join(self.task_ctx.task_id.as_str());
                    let _ = fs::remove_dir_all(&task_dir);
                }
                LoadTaskMsg::QueryUnhandledChunks { mut chunk_ids, cb } => {
                    // TODO
                    let mut res: HashMap<u64, u64> = HashMap::new();
                    for (writer_id, chunk_id) in chunk_ids.drain() {
                        if self.scheduler.get_flushed_chunk(&writer_id) < chunk_id {
                            res.insert(writer_id, chunk_id);
                        }
                    }
                    cb(res);
                }
            }
        }
    }

    fn pick_worker(&mut self, writer_id: u64) -> u64 {
        let worker = self.writer2worker.entry(writer_id).or_insert_with(|| {
            let worker = self.next_worker;
            self.next_worker = (worker + 1) % self.worker_nums;
            worker
        });
        *worker
    }

    fn get_worker_sender(&mut self, worker_id: u64) -> &Sender<KvPairsWorkerMsg> {
        let sender = self
            .kvpairs_worker_senders
            .entry(worker_id)
            .or_insert_with(|| {
                let (sender, receiver) = tikv_util::mpsc::unbounded();
                let mut worker = KvPairsWorker::new(
                    worker_id,
                    self.config.clone(),
                    self.ctx.clone(),
                    self.task_ctx.clone(),
                    receiver,
                    self.scheduler.clone(),
                    self.checkpoint_store.clone(),
                );
                std::thread::spawn(move || {
                    worker.run();
                });
                sender
            });
        sender
    }

    pub fn get_scheduler(&self) -> LoadTaskScheduler {
        self.scheduler.clone()
    }

    fn set_inner_key_off_and_encryption_key(&mut self, chunk_data: &Bytes) -> Result<()> {
        if self.task_ctx.inner_key_off.is_none() {
            let mut checkpoint_guard = self.checkpoint_store.lock().unwrap();
            let mut first_key = checkpoint_guard.checkpoint_ctx.get_first_key();
            if first_key.is_empty() {
                let key_len = (&chunk_data[0..]).get_u16_le();
                first_key = chunk_data.slice(2..2 + key_len as usize);
                checkpoint_guard.update_first_key(first_key.clone())?;
            }

            let shard_meta = self.ctx.runtime.block_on(get_shard_meta(
                self.ctx.pd.clone(),
                first_key.chunk(),
                GET_SHARD_META_TIMEOUT,
            ))?;
            let snapshot = shard_meta.get_snapshot();
            self.task_ctx.inner_key_off = Some(snapshot.inner_key_off as usize);
            self.task_ctx.outer_key_prefix =
                first_key.slice(..snapshot.inner_key_off as usize).to_vec();
            self.task_ctx.encryption_key =
                get_shard_property(ENCRYPTION_KEY, snapshot.get_properties()).map(|exported_key| {
                    self.ctx
                        .master_key
                        .decrypt_encryption_key(&exported_key)
                        .unwrap()
                });
        }
        Ok(())
    }

    fn collect_file_metas(&mut self) -> (Vec<FileMeta>, Vec<DuplicateEntry>, Vec<u8>) {
        let mut futs = Vec::with_capacity(self.kvpairs_worker_senders.len());
        let worker_ids: Vec<u64> = self
            .writer2worker
            .values()
            .cloned()
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();

        // `worker_ids` is empty means no data
        if worker_ids.is_empty() {
            return (vec![], vec![], vec![]);
        }
        let skip_sort = self.worker_nums == 1;
        for worker_id in worker_ids {
            let (cb, fut) = tikv_util::future::paired_future_callback();
            futs.push(fut);
            let sender = self.get_worker_sender(worker_id);
            sender
                .send(KvPairsWorkerMsg::CollectFileMetas { skip_sort, cb })
                .unwrap();
        }

        let mut file_metas = vec![];
        let mut dup_entries = vec![];
        let checkpoint_guard = self.checkpoint_store.lock().unwrap();
        let first_key = checkpoint_guard.checkpoint_ctx.get_first_key();
        let mut key_comm_prefix = first_key
            .slice(self.task_ctx.inner_key_off.unwrap()..)
            .to_vec();
        drop(checkpoint_guard);

        for fut in futs {
            let mut result = self.ctx.runtime.block_on(fut).unwrap();
            file_metas.append(&mut result.0);
            dup_entries.append(&mut result.1);
            key_comm_prefix = get_common_prefix(&key_comm_prefix, &result.2);
        }

        file_metas.sort_by(|a, b| {
            let order = a.first_key.cmp(&b.first_key);
            if order == Ordering::Equal {
                return a.last_key.cmp(&b.last_key);
            }
            order
        });
        (file_metas, dup_entries, key_comm_prefix)
    }

    fn build(&mut self, compression_type: u8) {
        let start = Instant::now();
        let mut checkpoint_guard = self.checkpoint_store.lock().unwrap();
        if checkpoint_guard.get_state() < LoadDataWorkerState::BuildingSst {
            if let Err(err) = checkpoint_guard.update_build_msg(compression_type) {
                error!(
                    "{} dispatcher failed to update build msg: {:?}",
                    self.task_ctx.task_id, err
                );
                self.scheduler.cancel(format!(
                    "{} dispatcher error: {:?}",
                    self.task_ctx.task_id, err
                ));
                return;
            }
        }
        drop(checkpoint_guard);

        let (file_metas, mut dup_entries, key_comm_prefix) = self.collect_file_metas();
        if self.scheduler.is_canceled() {
            info!(
                "{} is canceled, error message: {}",
                self.task_ctx.task_id,
                self.scheduler.error_msg(),
            );
            return;
        }

        if !file_metas.is_empty() {
            let mut building_dup_entries =
                self.build_sst(file_metas, key_comm_prefix, compression_type);
            if self.scheduler.is_canceled() {
                info!(
                    "{} is canceled, error message: {}",
                    self.task_ctx.task_id,
                    self.scheduler.error_msg(),
                );
                return;
            }

            dup_entries.append(&mut building_dup_entries);
            dup_entries.sort_by(|a, b| a.key.cmp(&b.key));
            let mut tmp = Vec::with_capacity(dup_entries.len());
            while let Some(mut dup_entry) = dup_entries.pop() {
                while !dup_entries.is_empty() && dup_entry.key == dup_entries.last().unwrap().key {
                    dup_entry
                        .values
                        .append(&mut dup_entries.pop().unwrap().values);
                }
                tmp.push(dup_entry);
            }
            dup_entries = tmp;
        }

        let mut checkpoint_guard = self.checkpoint_store.lock().unwrap();
        if let Err(err) = checkpoint_guard.set_ingested(dup_entries.clone()) {
            error!(
                "{} failed to update load data worker state to IngestedSst, error: {:?}",
                self.task_ctx.task_id, err
            );
        }

        info!(
            "{} dispatcher finish building with duplicated entries: {}, takes {:?}",
            self.task_ctx.task_id,
            dup_entries.len(),
            start.saturating_elapsed(),
        );
        self.scheduler.set_finished(dup_entries);
    }

    fn build_sst(
        &mut self,
        file_metas: Vec<FileMeta>,
        key_comm_prefix: Vec<u8>,
        compression_type: u8,
    ) -> Vec<DuplicateEntry> {
        for worker_id in 0..self.worker_nums {
            let (sender, receiver) = tikv_util::mpsc::unbounded();
            self.building_worker_senders.insert(worker_id, sender);
            let mut worker = BuildingWorker::new(
                worker_id,
                self.config.clone(),
                self.ctx.clone(),
                self.task_ctx.clone(),
                key_comm_prefix.clone(),
                receiver,
                self.scheduler.clone(),
                self.checkpoint_store.clone(),
            );
            std::thread::spawn(move || {
                worker.run();
            });
        }

        let mut total_kv_size = 0;
        for file_meta in &file_metas {
            total_kv_size += file_meta.kv_size;
        }
        let ranges_group_size = total_kv_size / self.worker_nums as usize;

        let mut ranges_splitter = RangesSplitter::new(file_metas, ranges_group_size);
        let mut futs = Vec::with_capacity(self.worker_nums as usize);
        for worker_id in 0..self.worker_nums {
            let (first_key, last_key, file_metas) = ranges_splitter.split_one_ranges_group();
            info!(
                "{} dispatcher splits one group for worker-{}, first_key: {:?}, last_key: {:?}, file metas: {}",
                self.task_ctx.task_id,
                worker_id,
                first_key,
                last_key,
                file_metas.len()
            );

            let (cb, fut) = tikv_util::future::paired_future_callback();
            futs.push(fut);
            self.building_worker_senders
                .get(&worker_id)
                .unwrap()
                .send(BuildingWorkerMsg::BuildAndIngest {
                    first_key,
                    last_key,
                    file_metas,
                    compression_type,
                    cb,
                })
                .unwrap();
        }
        assert!(ranges_splitter.is_empty());

        let mut dup_entries = vec![];
        for fut in futs {
            let mut cur_dup_entries = self.ctx.runtime.block_on(fut).unwrap();
            dup_entries.append(&mut cur_dup_entries);
        }
        dup_entries
    }
}

#[derive(Clone, Eq, PartialEq)]
struct HeapElem {
    key: Vec<u8>,
    file_meta: FileMeta,
}

impl Ord for HeapElem {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key.cmp(&other.key)
    }
}

impl PartialOrd for HeapElem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

struct RangesSplitter {
    ranges_heap: BinaryHeap<Reverse<HeapElem>>,
    active_ranges_heap: BinaryHeap<Reverse<HeapElem>>,
    ranges_group_size: usize,
    cur_group_size: usize,
    last_first_key: Vec<u8>,
}

impl RangesSplitter {
    fn new(file_metas: Vec<FileMeta>, ranges_group_size: usize) -> RangesSplitter {
        Self {
            ranges_heap: BinaryHeap::from(
                file_metas
                    .into_iter()
                    .map(|file_meta| {
                        Reverse(HeapElem {
                            key: file_meta.first_key.clone(),
                            file_meta,
                        })
                    })
                    .collect::<Vec<_>>(),
            ),
            active_ranges_heap: BinaryHeap::default(),
            ranges_group_size,
            cur_group_size: 0,
            last_first_key: vec![],
        }
    }

    fn split_one_ranges_group(&mut self) -> (Vec<u8>, Vec<u8>, Vec<FileMeta>) {
        while let Some(heap_elem) = self.ranges_heap.pop() {
            let last_first_key = heap_elem.0.key;
            let file_meta = heap_elem.0.file_meta;

            self.cur_group_size += file_meta.kv_size;
            self.active_ranges_heap.push(Reverse(HeapElem {
                key: file_meta.last_key.clone(),
                file_meta,
            }));

            if self.cur_group_size > self.ranges_group_size {
                let ranges_group: Vec<FileMeta> = self
                    .active_ranges_heap
                    .clone()
                    .into_vec()
                    .into_iter()
                    .map(|heap_elem| heap_elem.0.file_meta)
                    .collect();
                while let Some(heap_elem) = self.active_ranges_heap.peek() {
                    if heap_elem.0.key < last_first_key {
                        self.active_ranges_heap.pop().unwrap();
                        continue;
                    }
                    break;
                }
                let first_key = mem::take(&mut self.last_first_key);
                self.last_first_key = last_first_key.clone();
                self.cur_group_size = 0;
                return (first_key, last_first_key, ranges_group);
            }
        }
        let ranges_group: Vec<FileMeta> = self
            .active_ranges_heap
            .drain()
            .map(|heap_elem| heap_elem.0.file_meta)
            .collect();
        (mem::take(&mut self.last_first_key), vec![], ranges_group)
    }

    fn is_empty(&self) -> bool {
        self.ranges_heap.is_empty() && self.active_ranges_heap.is_empty()
    }
}
