// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, RwLock},
};

use bytes::{Buf, Bytes};
use dashmap::DashMap;
use kvengine::{get_shard_property, ENCRYPTION_KEY};
use tikv_util::{
    error, info,
    mpsc::{Receiver, Sender},
};

use crate::{
    checkpoint_storage::{LoadDataCheckpointCtx, LoadDataWorkerState, LocalFileCheckpointStorage},
    error::Result,
    task::{
        get_shard_meta, LoadDataConfig, LoadDataContext, LoadTaskMsg, LoadTaskScheduler,
        LoadTaskStates, PutChunkResult, TaskContext, WritersStates, GET_SHARD_META_TIMEOUT,
    },
    worker::{KvPairsWorker, KvPairsWorkerMsg},
};

pub struct Dispatcher {
    config: LoadDataConfig,
    ctx: LoadDataContext,
    task_ctx: TaskContext,
    worker_count: u64,
    scheduler: LoadTaskScheduler,
    receiver: Receiver<LoadTaskMsg>,
    senders: HashMap<u64, Sender<KvPairsWorkerMsg>>,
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
        let worker_count = 4_u64;

        let mut writer2worker = HashMap::default();
        let (sender, receiver) = tikv_util::mpsc::unbounded();
        let mut states = LoadTaskStates::default();
        if checkpoint_ctx.get_is_recover() {
            if checkpoint_ctx.get_state() == LoadDataWorkerState::AddingChunks {
                for worker_id in 0..worker_count {
                    let worker_ctx = checkpoint_ctx.get_kvpair_worker_ctx(worker_id);
                    for writer_id in worker_ctx.flushed_chunk_ids.keys() {
                        writer2worker.insert(*writer_id, worker_id);
                    }
                }
            } else if checkpoint_ctx.get_state() == LoadDataWorkerState::IngestedSst {
                states.finished = true;
            }
            states.canceled = checkpoint_ctx.canceled;
            states.error = checkpoint_ctx.error.clone();
            states.flushed_files = checkpoint_ctx.get_flushed_file_idx();
            states.created_files = checkpoint_ctx.get_sst_metas().len();
            states.duplicated_entries = checkpoint_ctx.get_duplicated_entries();
        }

        let mut checkpoint_store =
            LocalFileCheckpointStorage::new(checkpoint_ctx.clone(), ctx.dir.clone()).unwrap();
        if !checkpoint_ctx.get_is_recover() {
            checkpoint_store.flush_checkpoint_ctx().unwrap();
        }
        let checkpoint_store = Arc::new(Mutex::new(checkpoint_store));

        states.task_id = task_ctx.task_id.clone();
        let scheduler = LoadTaskScheduler {
            sender,
            states: Arc::new(RwLock::new(states)),
            writers: Arc::new(RwLock::new(WritersStates::default())),
            checkpoint_store: checkpoint_store.clone(),
            thread_handle: None,
            ended_tasks: Arc::clone(&ended_tasks),
            keyspace_id: Arc::new(Mutex::new(None)),
        };

        Self {
            config,
            ctx,
            task_ctx,
            worker_count,
            scheduler,
            writer2worker,
            next_worker: 0,
            receiver,
            senders: HashMap::default(),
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
                    if self.task_ctx.inner_key_off.is_none() {
                        let key_len = (&chunk_data[0..]).get_u16_le();
                        let first_key = chunk_data.slice(2..2 + key_len as usize);
                        if let Err(err) = self.set_inner_key_off_and_encryption_key(first_key) {
                            error!(
                                "{} failed to set inner key off: {:?}",
                                self.task_ctx.task_id, err
                            );
                            self.scheduler.cancel(err.to_string());
                            cb(PutChunkResult {
                                handled_chunk_id: 0,
                                flushed_chunk_id: 0,
                                canceled: true,
                                finished: false,
                                error: err.to_string(),
                            });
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
                    {
                        let mut checkpoint_guard = self.checkpoint_store.lock().unwrap();
                        if let Err(err) = checkpoint_guard.update_build_msg(compression_type) {
                            error!(
                                "{} failed to update build msg: {:?}",
                                self.task_ctx.task_id, err
                            );
                            self.scheduler.cancel(err.to_string());
                            continue;
                        }
                    }
                    let mut futs = Vec::with_capacity(self.senders.len());
                    for sender in self.senders.values() {
                        let (cb, fut) = tikv_util::future::paired_future_callback();
                        futs.push(fut);
                        sender.send(KvPairsWorkerMsg::MergeSort { cb }).unwrap();
                    }

                    let mut l1_file_metas = vec![];
                    let mut duplicated_entries = vec![];
                    for fut in futs {
                        let mut result = self.ctx.runtime.block_on(fut).unwrap();
                        l1_file_metas.append(&mut result.l1_file_metas);
                        duplicated_entries.append(&mut result.duplicated_entries);
                    }
                    for l1_file_meta in &l1_file_metas {
                        info!(
                            "path: {:?}, fisrt key: {:?}, last key: {:?}",
                            l1_file_meta.file_path, l1_file_meta.first_key, l1_file_meta.last_key
                        );
                    }
                    // TODO: update state to ingesting
                }
                LoadTaskMsg::Flush {
                    writer_id,
                    flush_file_count,
                    cb,
                } => {
                    let worker_id = self.pick_worker(writer_id);
                    let sender = self.senders.get(&worker_id).unwrap();
                    sender
                        .send(KvPairsWorkerMsg::Flush {
                            writer_id,
                            flush_file_count,
                            cb,
                        })
                        .unwrap();
                }
                LoadTaskMsg::Cleanup => {
                    // TODO:
                    return;
                }
                LoadTaskMsg::QueryUnhandledChunks { mut chunk_ids, cb } => {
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
            self.next_worker = (worker + 1) % self.worker_count;
            worker
        });
        *worker
    }

    fn get_worker_sender(&mut self, worker_id: u64) -> &Sender<KvPairsWorkerMsg> {
        let sender = self.senders.entry(worker_id).or_insert_with(|| {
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

    pub fn set_inner_key_off_and_encryption_key(&mut self, first_key: Bytes) -> Result<()> {
        if self.task_ctx.inner_key_off.is_none() {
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

            let mut checkpoint_guard = self.checkpoint_store.lock().unwrap();
            checkpoint_guard.update_first_key(first_key)?;
        }
        Ok(())
    }
}
