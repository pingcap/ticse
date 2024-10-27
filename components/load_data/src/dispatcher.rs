// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use dashmap::DashMap;
use tikv_util::mpsc::{Receiver, Sender};

use crate::{
    check_point_storage::{LoadDataCheckPointCtx, LoadDataWorkerState, LocalFileCheckPointStorage},
    task::{
        LoadDataConfig, LoadDataContext, LoadTaskMsg, LoadTaskScheduler, LoadTaskStates,
        LoadTaskWorker, TaskContext, WritersStates,
    },
};

pub struct Dispatcher {
    worker_count: u64,
    scheduler: LoadTaskScheduler,
    writer2worker: HashMap<u64, u64>,
    next_worker: u64,

    receiver: Receiver<LoadTaskMsg>,
    senders: HashMap<u64, Sender<LoadTaskMsg>>,
}

impl Dispatcher {
    pub fn new(
        config: LoadDataConfig,
        ctx: LoadDataContext,
        task_ctx: TaskContext,
        checkpoint_ctx: LoadDataCheckPointCtx,
        ended_tasks: Arc<DashMap<String, (i64, Option<String>)>>, /* task_id -> (end_time,
                                                                   * Option<keyspace_id>) */
    ) -> Self {
        let worker_count = 1_u64;

        let (sender, receiver) = tikv_util::mpsc::unbounded();
        let mut states = LoadTaskStates::default();
        let mut writers = WritersStates::default();
        if checkpoint_ctx.get_is_recover() {
            if checkpoint_ctx.get_state() > LoadDataWorkerState::InitTask {
                writers.flushed_chunk_ids = checkpoint_ctx.get_flushed_chunk_ids();
                writers.handled_chunk_ids = checkpoint_ctx.get_flushed_chunk_ids();
            }

            states.canceled = checkpoint_ctx.canceled;
            if checkpoint_ctx.get_state() == LoadDataWorkerState::IngestedSst {
                states.finished = true;
            }
            states.error = checkpoint_ctx.error.clone();
            states.flushed_files = checkpoint_ctx.get_flushed_file_idx();
            states.created_files = checkpoint_ctx.get_sst_metas().len();
            states.duplicated_entries = checkpoint_ctx.get_duplicated_entries();
        }

        let mut checkpoint_store =
            LocalFileCheckPointStorage::new(checkpoint_ctx.clone(), ctx.dir.clone()).unwrap();
        if !checkpoint_ctx.get_is_recover() {
            checkpoint_store.flush_check_point_ctx().unwrap();
        }
        let checkpoint_store = Arc::new(Mutex::new(checkpoint_store));

        states.task_id = task_ctx.task_id.clone();
        let scheduler = LoadTaskScheduler {
            sender,
            states: Arc::new(Mutex::new(states)),
            writers: Arc::new(Mutex::new(writers)),
            checkpoint_store: checkpoint_store.clone(),
            thread_handle: None,
            ended_tasks: Arc::clone(&ended_tasks),
            keyspace_id: Arc::new(Mutex::new(None)),
        };

        let mut senders = HashMap::default();
        for i in 0..worker_count {
            let (sender, receiver) = tikv_util::mpsc::unbounded();
            senders.insert(i, sender);
            let mut worker = LoadTaskWorker::new(
                config.clone(),
                ctx.clone(),
                task_ctx.clone(),
                checkpoint_store.clone(),
                receiver,
                scheduler.clone(),
            );
            std::thread::spawn(move || {
                worker.run();
            });
        }

        Self {
            worker_count: 1,
            scheduler,
            writer2worker: HashMap::default(),
            next_worker: 0,

            receiver,
            senders,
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
                    let worker_id = self.pick_worker(writer_id);
                    let sender = self.senders.get(&worker_id).unwrap();
                    sender
                        .send(LoadTaskMsg::AddChunk {
                            writer_id,
                            chunk_id,
                            chunk_data,
                            cb,
                        })
                        .unwrap();
                }
                LoadTaskMsg::Build { compression_type } => {
                    for sender in self.senders.values() {
                        sender
                            .send(LoadTaskMsg::Build { compression_type })
                            .unwrap();
                    }
                }
                LoadTaskMsg::Flush {
                    writer_id,
                    flush_file_count,
                    cb,
                } => {
                    let worker_id = self.pick_worker(writer_id);
                    let sender = self.senders.get(&worker_id).unwrap();
                    sender
                        .send(LoadTaskMsg::Flush {
                            writer_id,
                            flush_file_count,
                            cb,
                        })
                        .unwrap();
                }
                LoadTaskMsg::Cleanup => {
                    for sender in self.senders.values() {
                        sender.send(LoadTaskMsg::Cleanup).unwrap();
                    }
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

    pub fn get_scheduler(&self) -> LoadTaskScheduler {
        self.scheduler.clone()
    }
}
