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
    collections::{HashMap, HashSet},
    fs,
    path::PathBuf,
    sync::{Arc, Mutex, RwLock},
    time::Duration,
};

use api_version::ApiV2;
use bytes::{Buf, Bytes};
use http::Request;
use hyper::Body;
use kvengine::encryption_key_from_shard_properties;
use pd_client::PdClient;
use protobuf::Message;
use tikv_util::{
    box_err,
    codec::bytes::encode_bytes,
    error, info,
    mpsc::{Receiver, Sender},
    spawn_anonymous_thread_with,
    sys::{SysQuota, thread::StdThreadBuildWrapper},
    time::Instant,
};

use crate::{
    checkpoint::{
        FileMeta, LoadDataCheckpointCtx, LoadDataWorkerState, LocalFileCheckpointStorage,
    },
    error::{Error, Result},
    kv::DuplicateEntry,
    metrics::{LOAD_DATA_GET_SHARD_META_FAILURES_COUNTER, remove_metrics},
    task::{
        FlushResult, FlushStates, LoadDataConfig, LoadDataContext, LoadTaskMsg, LoadTaskScheduler,
        LoadTaskStates, PutChunkResult, TaskContext,
    },
    worker::{
        BuildingWorker, BuildingWorkerMsg, KvPairsWorker, KvPairsWorkerMsg, get_common_prefix,
        get_leader_store,
    },
};

pub const GET_SHARD_META_TIMEOUT: Duration = Duration::from_secs(36000); // 10h
const TOTAL_CREATE_FILE_CONCURRENCY: usize = 128;
const TOTAL_INGEST_CONCURRENCY: usize = 16;
const MAX_CREATE_FILE_CONCURRENCY_PER_WORKER: usize = 32;
const MAX_INGEST_CONCURRENCY_PER_WORKER: usize = 4;

pub struct Dispatcher {
    config: LoadDataConfig,
    ctx: LoadDataContext,
    task_ctx: TaskContext,
    task_dir: PathBuf,
    kvpairs_worker_num: u64,
    building_worker_num: u64,
    scheduler: LoadTaskScheduler,
    receiver: Receiver<LoadTaskMsg>,
    kvpairs_worker_senders: HashMap<u64, Sender<KvPairsWorkerMsg>>,
    building_worker_senders: HashMap<u64, Sender<BuildingWorkerMsg>>,
    writer2worker: HashMap<u64, u64>,
    next_worker: u64,
    checkpoint_store: Arc<Mutex<LocalFileCheckpointStorage>>,
    flush_file_concurrency: usize,
    create_file_concurrency: usize,
    ingest_concurrency: usize,
}

impl Dispatcher {
    pub fn new(
        config: LoadDataConfig,
        ctx: LoadDataContext,
        task_ctx: TaskContext,
        mut checkpoint_ctx: LoadDataCheckpointCtx,
    ) -> Self {
        let kvpairs_worker_nums = config.kvpairs_worker_num as u64;
        let building_worker_nums = config.building_worker_num as u64;

        if !checkpoint_ctx.get_is_recover()
            && checkpoint_ctx.get_state() == LoadDataWorkerState::InitTask
        {
            checkpoint_ctx.initialize_kvpairs_workers(kvpairs_worker_nums as usize);
        }
        if let Err(err) = checkpoint_ctx.validate_mode() {
            checkpoint_ctx.canceled = true;
            checkpoint_ctx.error = err.to_string();
        }

        let mut writer2worker = HashMap::default();
        let mut flushed_files = 0;
        let mut created_files = 0;
        let mut total_kvs = 0;

        // recover `writer2worker` from checkpoint to ensure that the mapping from
        // `writer` to `worker` is consistent across restart.
        for (&worker_id, worker_ctx) in checkpoint_ctx.kvpairs_workers() {
            for writer_id in worker_ctx.flushed_chunk_ids.keys() {
                writer2worker.insert(*writer_id, worker_id);
            }
            flushed_files += worker_ctx.l0_file_metas.len() + worker_ctx.l1_file_metas.len();
        }

        for worker_ctx in checkpoint_ctx.building_workers().values() {
            if worker_ctx.ingested {
                for sst_meta in &worker_ctx.sst_metas {
                    total_kvs += sst_meta.keys
                }
            }
            created_files += worker_ctx.sst_metas.len();
        }
        // Cleanup also cancels completed tasks. Preserve their committed completion,
        // but verify integrity before exposing success after recovery.
        let mut finished = checkpoint_ctx.get_state() == LoadDataWorkerState::IngestedSst;
        if finished {
            if let Err(err) = checkpoint_ctx.verify_integrity(total_kvs) {
                checkpoint_ctx.canceled = true;
                checkpoint_ctx.error = err.to_string();
                finished = false;
            }
        }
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
            checkpoint_store.flush_checkpoint_ctx().unwrap();
        }
        let checkpoint_store = Arc::new(Mutex::new(checkpoint_store));
        let raw_io_runtime = tokio::runtime::Builder::new_multi_thread()
            .thread_name("file reader")
            .enable_all()
            .build()
            .unwrap();

        let (sender, receiver) = tikv_util::mpsc::unbounded();
        let scheduler = LoadTaskScheduler {
            sender,
            states: Arc::new(RwLock::new(states)),
            checkpoint_store: checkpoint_store.clone(),
            thread_handle: None,
            io_runtime: Arc::new(raw_io_runtime),
        };

        let total_mem = SysQuota::memory_limit_in_bytes();
        let per_worker_mem = total_mem / kvpairs_worker_nums;
        let flush_file_concurrency = calculate_flush_file_concurrency(per_worker_mem);

        let task_dir = ctx.dir.join(task_ctx.task_id.as_str());
        let create_file_concurrency = (TOTAL_CREATE_FILE_CONCURRENCY
            / building_worker_nums as usize)
            .min(MAX_CREATE_FILE_CONCURRENCY_PER_WORKER);
        let ingest_concurrency = (TOTAL_INGEST_CONCURRENCY / building_worker_nums as usize)
            .min(MAX_INGEST_CONCURRENCY_PER_WORKER);

        info!(
            "{} run dispatcher, flush_file_concurrency: {}, create_file_concurrency: {}, ingest_concurrency: {}",
            task_ctx.task_id, flush_file_concurrency, create_file_concurrency, ingest_concurrency
        );
        Self {
            config,
            ctx,
            task_ctx,
            task_dir,
            kvpairs_worker_num: kvpairs_worker_nums,
            building_worker_num: building_worker_nums,
            scheduler,
            writer2worker,
            next_worker: 0,
            receiver,
            kvpairs_worker_senders: HashMap::default(),
            building_worker_senders: HashMap::default(),
            checkpoint_store,
            flush_file_concurrency,
            create_file_concurrency,
            ingest_concurrency,
        }
    }

    pub fn run(&mut self) {
        self.init();
        while let Ok(msg) = self.receiver.recv() {
            match msg {
                LoadTaskMsg::AddChunk {
                    writer_id,
                    chunk_id,
                    chunk_data,
                    cb,
                } => {
                    if self
                        .checkpoint_store
                        .lock()
                        .unwrap()
                        .checkpoint_ctx
                        .receiving_frozen()
                    {
                        let checkpoint = self.checkpoint_store.lock().unwrap();
                        let watermark = checkpoint
                            .checkpoint_ctx
                            .kvpairs_workers()
                            .values()
                            .find_map(|worker| worker.flushed_chunk_ids.get(&writer_id))
                            .copied()
                            .unwrap_or(0);
                        let rejected_after_freeze = !chunk_data.is_empty() && chunk_id > watermark;
                        cb(PutChunkResult {
                            rejected_after_freeze,
                            handled_chunk_id: watermark,
                            flushed_chunk_id: watermark,
                            finished: self.scheduler.is_finished(),
                            canceled: self.scheduler.is_canceled(),
                            error: if rejected_after_freeze {
                                "load data input is frozen".into()
                            } else {
                                self.scheduler.error_msg()
                            },
                        });
                        continue;
                    }
                    if self.scheduler.is_canceled() || self.scheduler.is_finished() {
                        let result = PutChunkResult {
                            handled_chunk_id: 0,
                            flushed_chunk_id: 0,
                            canceled: self.scheduler.is_canceled(),
                            finished: self.scheduler.is_finished(),
                            error: self.scheduler.error_msg(),
                            ..Default::default()
                        };
                        info!(
                            "{} dispatcher skip chunk, canceled: {}, finished: {}, error message: {}",
                            self.task_ctx.task_id, result.canceled, result.finished, result.error,
                        );
                        cb(result);
                        continue;
                    }
                    if self.task_ctx.inner_key_off.is_none() {
                        if chunk_data.is_empty() {
                            cb(PutChunkResult::default());
                            continue;
                        }
                        if let Err(err) = self.init_inner_key_from_chunk(&chunk_data) {
                            error!(
                                "{} dispatcher failed to set inner key off, error: {:?}",
                                self.task_ctx.task_id, err
                            );
                            self.scheduler.cancel(format!(
                                "{} dispatcher error: {:?}",
                                self.task_ctx.task_id, err
                            ));
                            cb(PutChunkResult {
                                handled_chunk_id: 0,
                                flushed_chunk_id: 0,
                                canceled: self.scheduler.is_canceled(),
                                finished: self.scheduler.is_finished(),
                                error: self.scheduler.error_msg(),
                                ..Default::default()
                            });
                            continue;
                        }
                    }

                    let worker_id = self.pick_kvpairs_worker(writer_id);
                    let sender = self.get_kvpairs_worker_sender(worker_id);
                    sender
                        .send(KvPairsWorkerMsg::AddChunk {
                            writer_id,
                            chunk_id,
                            chunk_data,
                            cb,
                        })
                        .unwrap();
                }
                LoadTaskMsg::Build {
                    compression_type,
                    cb,
                } => {
                    if self.scheduler.is_canceled() || self.scheduler.is_finished() {
                        cb(());
                        continue;
                    }
                    self.build(compression_type, cb);
                }
                LoadTaskMsg::Flush {
                    writer_id,
                    flush_file_count,
                    cb,
                } => {
                    if !self.scheduler.is_canceled()
                        && self
                            .checkpoint_store
                            .lock()
                            .unwrap()
                            .checkpoint_ctx
                            .receiving_frozen()
                    {
                        let statistics = self.scheduler.kv_statistics().unwrap();
                        cb(FlushStates::FlushResult {
                            flush_result: FlushResult {
                                flushed_chunk_ids: statistics
                                    .senders
                                    .iter()
                                    .map(|(&id, s)| (id, s.flushed_chunk_id))
                                    .collect(),
                                received_kvs: if statistics.version == 1 {
                                    statistics
                                        .senders
                                        .iter()
                                        .map(|(&id, s)| s.received_kvs.map(|n| (id, n)))
                                        .collect()
                                } else {
                                    None
                                },
                                finished: self.scheduler.is_finished(),
                                ..Default::default()
                            },
                        });
                        continue;
                    }
                    if self.scheduler.is_canceled() || self.scheduler.is_finished() {
                        let flush_result = FlushResult {
                            flushed_chunk_ids: HashMap::default(),
                            received_kvs: None,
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

                    let worker_id = self.pick_kvpairs_worker(writer_id);
                    let sender = self.get_kvpairs_worker_sender(worker_id);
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

                    let _ = fs::remove_dir_all(&self.task_dir);
                    self.checkpoint_store
                        .lock()
                        .unwrap()
                        .clean_checkpoint_data();

                    let keyspace_id = self.task_ctx.keyspace_id.unwrap_or_default().to_string();
                    remove_metrics(&self.task_ctx.task_id, &keyspace_id);
                    return;
                }
            }
        }
    }

    fn init(&mut self) {
        let checkpoint_guard = self.checkpoint_store.lock().unwrap();
        let first_key = checkpoint_guard.checkpoint_ctx.get_first_key();
        drop(checkpoint_guard);
        if !first_key.is_empty() {
            if let Err(err) = self.set_inner_key_off_and_encryption_key(&first_key) {
                error!(
                    "{} dispatcher failed to set inner key off, error: {:?}",
                    self.task_ctx.task_id, err
                );
                self.scheduler.cancel(format!(
                    "{} dispatcher error: {:?}",
                    self.task_ctx.task_id, err
                ));
            }
        }
    }

    fn pick_kvpairs_worker(&mut self, writer_id: u64) -> u64 {
        let worker = self.writer2worker.entry(writer_id).or_insert_with(|| {
            let worker = self.next_worker;
            self.next_worker = (worker + 1) % self.kvpairs_worker_num;
            worker
        });
        *worker
    }

    fn get_kvpairs_worker_sender(&mut self, worker_id: u64) -> &Sender<KvPairsWorkerMsg> {
        let sender = self
            .kvpairs_worker_senders
            .entry(worker_id)
            .or_insert_with(|| {
                let (sender, receiver) = tikv_util::mpsc::unbounded();
                let mut worker = KvPairsWorker::new(
                    worker_id,
                    self.config.clone(),
                    self.task_ctx.clone(),
                    self.task_dir.clone(),
                    self.flush_file_concurrency,
                    receiver,
                    self.scheduler.clone(),
                    self.checkpoint_store.clone(),
                );
                spawn_anonymous_thread_with!(move || {
                    worker.run();
                });
                sender
            });
        sender
    }

    pub fn get_scheduler(&self) -> LoadTaskScheduler {
        self.scheduler.clone()
    }

    fn init_inner_key_from_chunk(&mut self, chunk_data: &Bytes) -> Result<()> {
        let key_len = (&chunk_data[0..]).get_u16_le();
        let first_key = chunk_data.slice(2..2 + key_len as usize);
        self.set_inner_key_off_and_encryption_key(&first_key)?;

        let mut checkpoint_guard = self.checkpoint_store.lock().unwrap();
        checkpoint_guard.update_first_key(first_key)
    }

    fn set_inner_key_off_and_encryption_key(&mut self, first_key: &Bytes) -> Result<()> {
        if self.task_ctx.inner_key_off.is_none() {
            self.task_ctx.keyspace_id = ApiV2::get_u32_keyspace_id_by_key(first_key.chunk());
            let shard_meta = self.ctx.runtime.block_on(get_shard_meta(
                self.ctx.pd.clone(),
                first_key.chunk(),
                GET_SHARD_META_TIMEOUT,
            ))?;
            let snapshot = shard_meta.get_snapshot();
            let keyspace_id = self.task_ctx.keyspace_id.unwrap_or_default();
            self.task_ctx.outer_key_prefix = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
            self.task_ctx.inner_key_off = Some(self.task_ctx.outer_key_prefix.len());
            self.task_ctx.encryption_key = encryption_key_from_shard_properties(
                snapshot.get_properties(),
                self.ctx.encryption_key_manager.clone(),
                &self.ctx.master_key,
                self.task_ctx.keyspace_id,
            )
            .map_err(|err| -> Error { box_err!("failed to resolve encryption key: {}", err) })?;
        }
        Ok(())
    }

    fn collect_file_metas(&mut self) -> (Vec<FileMeta>, Vec<DuplicateEntry>, Vec<u8>) {
        let kvpairs_worker_ids: Vec<u64> = self
            .writer2worker
            .values()
            .cloned()
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();

        // `kvpairs_worker_ids` is empty means no data
        if kvpairs_worker_ids.is_empty() {
            return (vec![], vec![], vec![]);
        }
        let mut futs = Vec::with_capacity(kvpairs_worker_ids.len());
        let skip_sort = self.kvpairs_worker_num == 1;
        for kvpairs_worker_id in kvpairs_worker_ids {
            let (cb, fut) = tikv_util::future::paired_future_callback();
            futs.push(fut);
            let sender = self.get_kvpairs_worker_sender(kvpairs_worker_id);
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

        (file_metas, dup_entries, key_comm_prefix)
    }

    fn build(&mut self, compression_type: u8, cb: Box<dyn FnOnce(()) + Send>) {
        // The dispatcher stops routing PUTs while these FIFO barriers drain every
        // previously routed chunk. Only then may the durable build boundary close.
        if self.checkpoint_store.lock().unwrap().get_state() < LoadDataWorkerState::BuildingSst {
            let mut futures = vec![];
            for sender in self.kvpairs_worker_senders.values() {
                let (cb, future) = tikv_util::future::paired_future_callback();
                sender.send(KvPairsWorkerMsg::Freeze { cb }).unwrap();
                futures.push(future);
            }
            for future in futures {
                if let Err(err) = self.ctx.runtime.block_on(future).unwrap() {
                    self.scheduler
                        .cancel(format!("failed to freeze load data input: {err}"));
                    cb(());
                    return;
                }
            }
            if self.scheduler.is_canceled() {
                cb(());
                return;
            }
        }
        let mut checkpoint_guard = self.checkpoint_store.lock().unwrap();
        if checkpoint_guard.get_state() < LoadDataWorkerState::BuildingSst {
            if let Err(err) = checkpoint_guard.update_build_msg(compression_type) {
                error!(
                    "{} dispatcher failed to update build msg: {:?}",
                    self.task_ctx.task_id, err
                );
                // drop the guard before call `scheduler.cancel`
                drop(checkpoint_guard);
                self.scheduler.cancel(format!(
                    "{} dispatcher error: {:?}",
                    self.task_ctx.task_id, err
                ));
                cb(());
                return;
            }
        }
        drop(checkpoint_guard);
        // make sure the task enters the building state before responding to requests
        cb(());

        let start = Instant::now();
        let (file_metas, mut dup_entries0, key_comm_prefix) = self.collect_file_metas();
        if self.scheduler.is_canceled() {
            info!(
                "{} is canceled, error message: {}",
                self.task_ctx.task_id,
                self.scheduler.error_msg(),
            );
            return;
        }

        let mut dup_entries1 = self.build_sst(file_metas, key_comm_prefix, compression_type);
        if self.scheduler.is_canceled() {
            info!(
                "{} is canceled, error message: {}",
                self.task_ctx.task_id,
                self.scheduler.error_msg(),
            );
            return;
        }

        self.ingest_sst();
        if self.scheduler.is_canceled() {
            info!(
                "{} is canceled, error message: {}",
                self.task_ctx.task_id,
                self.scheduler.error_msg(),
            );
            return;
        }

        // merge duplicated entries
        dup_entries0.append(&mut dup_entries1);
        dup_entries0.sort_by(|a, b| b.key.cmp(&a.key));
        let mut dup_entries = Vec::with_capacity(dup_entries0.len());
        while let Some(mut dup_entry) = dup_entries0.pop() {
            while !dup_entries0.is_empty() && dup_entry.key == dup_entries0.last().unwrap().key {
                dup_entry
                    .values
                    .append(&mut dup_entries0.pop().unwrap().values);
            }
            dup_entries.push(dup_entry);
        }

        let imported_kvs = self.scheduler.states().total_kvs;
        let mut checkpoint_guard = self.checkpoint_store.lock().unwrap();
        if let Err(err) = checkpoint_guard.set_ingested(dup_entries.clone(), imported_kvs) {
            drop(checkpoint_guard);
            self.scheduler.cancel(format!(
                "{} dispatcher failed to complete task: {err}",
                self.task_ctx.task_id,
            ));
            return;
        }
        drop(checkpoint_guard);
        info!(
            "{} dispatcher finish building, duplicated entries: {}, takes {:?}",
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
        let ranges_groups = if file_metas.is_empty() {
            vec![]
        } else {
            RangesSplitter::new(file_metas, self.building_worker_num as usize).split_ranges_groups()
        };
        let plan_result = self
            .checkpoint_store
            .lock()
            .unwrap()
            .set_building_worker_count(ranges_groups.len());
        if let Err(err) = plan_result {
            self.scheduler.cancel(format!(
                "{} dispatcher failed to persist worker plan: {err}",
                self.task_ctx.task_id,
            ));
            return vec![];
        }
        let mut futs = Vec::with_capacity(ranges_groups.len());
        for (worker_id, ranges_group) in ranges_groups.into_iter().enumerate() {
            let worker_id = worker_id as u64;
            let (start_key, end_key, file_metas) = (
                ranges_group.start_key,
                ranges_group.end_key,
                ranges_group.ranges,
            );
            info!(
                "{} dispatcher splits one group for worker-{}, start_key: {:?}, end_key: {:?}, file metas: {}",
                self.task_ctx.task_id,
                worker_id,
                start_key,
                end_key,
                file_metas.len()
            );
            let (cb, fut) = tikv_util::future::paired_future_callback();
            futs.push(fut);
            let sender = self
                .building_worker_senders
                .entry(worker_id)
                .or_insert_with(|| {
                    let (sender, receiver) = tikv_util::mpsc::unbounded();
                    let mut worker = BuildingWorker::new(
                        worker_id,
                        self.config.clone(),
                        self.ctx.clone(),
                        self.task_ctx.clone(),
                        self.create_file_concurrency,
                        self.ingest_concurrency,
                        key_comm_prefix.clone(),
                        receiver,
                        self.scheduler.clone(),
                        self.checkpoint_store.clone(),
                    );
                    spawn_anonymous_thread_with!(move || {
                        worker.run();
                    });
                    sender
                });

            sender
                .send(BuildingWorkerMsg::Build {
                    start_key,
                    end_key,
                    file_metas,
                    compression_type,
                    cb,
                })
                .unwrap();
        }

        let mut dup_entries = vec![];
        for fut in futs {
            let mut cur_dup_entries = self.ctx.runtime.block_on(fut).unwrap();
            dup_entries.append(&mut cur_dup_entries);
        }
        dup_entries
    }

    fn ingest_sst(&mut self) {
        let mut futs = Vec::with_capacity(self.building_worker_num as usize);
        for sender in self.building_worker_senders.values() {
            let (cb, fut) = tikv_util::future::paired_future_callback();
            futs.push(fut);
            sender.send(BuildingWorkerMsg::Ingest { cb }).unwrap();
        }

        for fut in futs {
            self.ctx.runtime.block_on(fut).unwrap();
        }
    }
}

#[derive(Debug)]
struct RangesGroup {
    ranges: Vec<FileMeta>,
    start_key: Vec<u8>,
    end_key: Vec<u8>,
}

struct RangesSplitter {
    group_num: usize,
    file_metas: Vec<FileMeta>,
}

impl RangesSplitter {
    fn new(mut file_metas: Vec<FileMeta>, group_num: usize) -> RangesSplitter {
        file_metas.sort_by(|a, b| a.first_key.cmp(&b.first_key));
        Self {
            group_num,
            file_metas,
        }
    }

    fn split_ranges_groups(&self) -> Vec<RangesGroup> {
        let mut group_len = self.file_metas.len() / self.group_num;
        if !self.file_metas.len().is_multiple_of(self.group_num) {
            group_len += 1;
        }

        let mut ranges_groups: Vec<RangesGroup> = Vec::with_capacity(self.group_num);
        for file_meta in self.file_metas.iter().step_by(group_len) {
            if let Some(last) = ranges_groups.last_mut() {
                if last.start_key == file_meta.first_key {
                    continue;
                }
                last.end_key = file_meta.first_key.clone();
            }
            ranges_groups.push(RangesGroup {
                ranges: vec![],
                start_key: file_meta.first_key.clone(),
                end_key: vec![],
            });
        }

        for file_meta in &self.file_metas {
            for group in &mut ranges_groups {
                if file_meta.last_key < group.start_key
                    || (!group.end_key.is_empty() && file_meta.first_key >= group.end_key)
                {
                    continue;
                }
                group.ranges.push(file_meta.clone());
            }
        }

        ranges_groups
    }
}

// Note: also used by `TxnChunkHandler`.
// TODO: find a better place for this method.
pub async fn get_shard_meta(
    pd: Arc<dyn PdClient>,
    shard_raw_key: &[u8],
    timeout: Duration,
) -> Result<kvenginepb::ChangeSet> {
    let security_mgr = pd.get_security_mgr();
    let http_client = security_mgr.http_client(hyper::Client::builder())?;
    let encoded_key = encode_bytes(shard_raw_key);
    let start_time = Instant::now_coarse();
    let mut retry = 0;
    loop {
        if start_time.saturating_elapsed() >= timeout {
            LOAD_DATA_GET_SHARD_META_FAILURES_COUNTER.reset();
            return Err(Error::Other(box_err!(
                "get_shard_meta failed, key: {:?}",
                shard_raw_key
            )));
        }
        if retry > 0 {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        retry += 1;
        LOAD_DATA_GET_SHARD_META_FAILURES_COUNTER.inc();

        let region_res = pd.get_region_async(&encoded_key).await;
        let shard_id = match region_res {
            Ok(region) => region.get_id(),
            Err(err) => {
                error!(
                    "get_shard_meta: get region error: {:?}, key: {:?}",
                    err, encoded_key
                );
                continue;
            }
        };

        let store_res = get_leader_store(pd.clone() as Arc<dyn PdClient>, shard_id, None).await;
        let store = match store_res {
            Ok(store) => store,
            Err(err) => {
                error!(
                    "get_shard_meta: get leader error: {:?}, key: {:?}, shard_id: {}",
                    err, shard_raw_key, shard_id
                );
                continue;
            }
        };
        let uri = security_mgr.build_uri(format!(
            "{}/kvengine/meta/{}",
            &store.status_address, shard_id
        ))?;
        let req = Request::get(uri).body(Body::from(""))?;
        match http_client.request(req).await {
            Ok(resp) => {
                if resp.status().is_success() {
                    let result = hyper::body::to_bytes(resp.into_body()).await;
                    let body = match result {
                        Ok(body) => body,
                        Err(err) => {
                            error!("get_shard_meta failed, error: {:?}", err);
                            continue;
                        }
                    };
                    let mut cs = kvenginepb::ChangeSet::default();
                    cs.merge_from_bytes(&body)?;
                    if cs.shard_id == 0 {
                        continue;
                    }
                    LOAD_DATA_GET_SHARD_META_FAILURES_COUNTER.reset();
                    return Ok(cs);
                } else {
                    continue;
                }
            }
            Err(e) => {
                error!(
                    "get_shard_meta failed, shard_id: {}, error: {:?}",
                    shard_id, e
                );
                continue;
            }
        }
    }
}

fn calculate_flush_file_concurrency(mem: u64) -> usize {
    let mem_gb = mem / 1024 / 1024 / 1024;
    if mem_gb >= 16 {
        8
    } else if mem_gb >= 8 {
        4
    } else if mem_gb >= 4 {
        2
    } else {
        1
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashSet, mem, path::PathBuf};

    use proptest::prelude::*;
    use rand::prelude::*;
    use tidb_query_datatype::codec::table;

    use super::*;
    use crate::checkpoint::FileMeta;

    fn test_dispatcher(dir: &std::path::Path, checkpoint: LoadDataCheckpointCtx) -> Dispatcher {
        Dispatcher::new(
            LoadDataConfig::default(),
            crate::task::test_load_data_context(dir.to_owned()),
            TaskContext::default(),
            checkpoint,
        )
    }

    #[test]
    fn test_empty_task_passes_integrity_check_and_recovers_finished() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut dispatcher = test_dispatcher(
            dir.path(),
            LoadDataCheckpointCtx::new(TaskContext::default()),
        );
        dispatcher.build(0, Box::new(|()| {}));
        assert!(dispatcher.scheduler.is_finished());
        assert!(!dispatcher.scheduler.is_canceled());
        assert_eq!(dispatcher.scheduler.states().total_kvs, 0);
        let mut checkpoint = dispatcher
            .checkpoint_store
            .lock()
            .unwrap()
            .load_checkpoint_ctx();
        checkpoint.verify_integrity(0).unwrap();
        checkpoint.set_is_recover(true);
        let recovered = test_dispatcher(dir.path(), checkpoint);
        assert!(recovered.scheduler.is_finished());
        assert!(!recovered.scheduler.is_canceled());
    }

    #[test]
    fn test_build_freezes_queued_puts_and_flushes_across_recovery() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut dispatcher = test_dispatcher(
            dir.path(),
            LoadDataCheckpointCtx::new(TaskContext::default()),
        );
        let scheduler = dispatcher.get_scheduler();
        let (at_boundary, wait_boundary) = std::sync::mpsc::channel();
        let (release, wait_release) = std::sync::mpsc::channel();
        scheduler
            .sender
            .send(LoadTaskMsg::Build {
                compression_type: 0,
                cb: Box::new(move |()| {
                    at_boundary.send(()).unwrap();
                    wait_release.recv_timeout(Duration::from_secs(10)).unwrap();
                }),
            })
            .unwrap();
        let thread = std::thread::spawn(move || dispatcher.run());
        wait_boundary.recv_timeout(Duration::from_secs(10)).unwrap();
        let frozen = scheduler.kv_statistics().unwrap();
        assert!(frozen.receiving_frozen);
        assert!(!frozen.integrity_verified);
        let mut boundary = scheduler
            .checkpoint_store
            .lock()
            .unwrap()
            .load_checkpoint_ctx();
        boundary.set_is_recover(true);
        let recovered_boundary = test_dispatcher(dir.path(), boundary);
        assert!(
            recovered_boundary
                .scheduler
                .kv_statistics()
                .unwrap()
                .receiving_frozen
        );
        assert!(!recovered_boundary.scheduler.is_finished());

        // Requests already waiting on build must receive the frozen account.
        let (put_cb, put_result) = tikv_util::future::paired_future_callback();
        scheduler
            .sender
            .send(LoadTaskMsg::AddChunk {
                writer_id: 7,
                chunk_id: 1,
                chunk_data: Bytes::from_static(b"late"),
                cb: put_cb,
            })
            .unwrap();
        let (probe_cb, probe_result) = tikv_util::future::paired_future_callback();
        scheduler
            .sender
            .send(LoadTaskMsg::AddChunk {
                writer_id: 7,
                chunk_id: 1,
                chunk_data: Bytes::new(),
                cb: probe_cb,
            })
            .unwrap();
        let (flush_cb, flush_result) = tikv_util::future::paired_future_callback();
        scheduler
            .sender
            .send(LoadTaskMsg::Flush {
                writer_id: 7,
                flush_file_count: Some(1),
                cb: flush_cb,
            })
            .unwrap();
        release.send(()).unwrap();
        let late = futures::executor::block_on(put_result).unwrap();
        assert!(late.error.contains("frozen"));
        assert_eq!(late.handled_chunk_id, 0);
        assert!(
            futures::executor::block_on(probe_result)
                .unwrap()
                .error
                .is_empty()
        );
        let FlushStates::FlushResult { flush_result } =
            futures::executor::block_on(flush_result).unwrap()
        else {
            panic!("expected committed flush result")
        };
        assert!(flush_result.error.is_empty());
        assert!(flush_result.flushed_chunk_ids.is_empty());
        assert_eq!(scheduler.kv_statistics().unwrap().senders, frozen.senders);
        assert!(scheduler.kv_statistics().unwrap().integrity_verified);

        let mut checkpoint = scheduler
            .checkpoint_store
            .lock()
            .unwrap()
            .load_checkpoint_ctx();
        checkpoint.set_is_recover(true);
        let recovered = test_dispatcher(dir.path(), checkpoint);
        assert!(
            recovered
                .scheduler
                .kv_statistics()
                .unwrap()
                .receiving_frozen
        );
        assert!(recovered.scheduler.is_finished());
        scheduler.sender.send(LoadTaskMsg::Cleanup).unwrap();
        thread.join().unwrap();
    }

    #[test]
    fn test_frozen_retransmissions_preserve_watermarks_and_legacy_unknown_counts() {
        for statistics_version in [0, 1] {
            let dir = tempfile::TempDir::new().unwrap();
            let checkpoint: LoadDataCheckpointCtx = serde_json::from_value(serde_json::json!({
                "integrity_check_version": 1, "kv_statistics_version": statistics_version,
                "building_worker_count": 0, "state": "IngestedSst", "is_recover": true,
                "kvpairs_workers_ctx": {"0": {
                    "flushed_chunk_ids": {"7": 3},
                    "received_kvs": if statistics_version == 1 { serde_json::json!({"7":5}) } else { serde_json::Value::Null }
                }}
            })).unwrap();
            let mut dispatcher = test_dispatcher(dir.path(), checkpoint);
            let scheduler = dispatcher.get_scheduler();
            let original = scheduler.kv_statistics().unwrap();
            let thread = std::thread::spawn(move || dispatcher.run());
            for (chunk, data, accepted) in [
                (2, Bytes::from_static(b"replay"), true),
                (4, Bytes::from_static(b"late"), false),
                (4, Bytes::new(), true),
            ] {
                let (cb, future) = tikv_util::future::paired_future_callback();
                scheduler
                    .sender
                    .send(LoadTaskMsg::AddChunk {
                        writer_id: 7,
                        chunk_id: chunk,
                        chunk_data: data,
                        cb,
                    })
                    .unwrap();
                let result = futures::executor::block_on(future).unwrap();
                assert_eq!(result.flushed_chunk_id, 3);
                assert_eq!(result.handled_chunk_id, 3);
                assert_eq!(result.error.is_empty(), accepted);
                assert_eq!(result.rejected_after_freeze, !accepted);
            }
            let (cb, future) = tikv_util::future::paired_future_callback();
            scheduler
                .sender
                .send(LoadTaskMsg::Flush {
                    writer_id: 7,
                    flush_file_count: None,
                    cb,
                })
                .unwrap();
            let FlushStates::FlushResult { flush_result } =
                futures::executor::block_on(future).unwrap()
            else {
                panic!("expected frozen flush result")
            };
            assert_eq!(flush_result.flushed_chunk_ids[&7], 3);
            assert_eq!(
                flush_result.received_kvs,
                (statistics_version == 1).then(|| HashMap::from([(7, 5)]))
            );
            assert_eq!(scheduler.kv_statistics().unwrap(), original);
            scheduler.sender.send(LoadTaskMsg::Cleanup).unwrap();
            thread.join().unwrap();
        }
    }

    #[test]
    fn test_completed_task_survives_cleanup_and_recovery() {
        for legacy in [false, true] {
            let dir = tempfile::TempDir::new().unwrap();
            let checkpoint = if legacy {
                serde_json::from_str("{}").unwrap()
            } else {
                LoadDataCheckpointCtx::new(TaskContext::default())
            };
            let mut dispatcher = test_dispatcher(dir.path(), checkpoint);
            dispatcher.build(0, Box::new(|()| {}));
            assert!(dispatcher.scheduler.is_finished());

            // DELETE uses cancellation for cleanup after a successful import.
            dispatcher.scheduler.cancel("deleted".to_string());
            assert!(dispatcher.scheduler.is_finished());
            assert!(dispatcher.scheduler.is_canceled());
            let mut checkpoint = dispatcher
                .checkpoint_store
                .lock()
                .unwrap()
                .load_checkpoint_ctx();
            assert_eq!(checkpoint.get_state(), LoadDataWorkerState::IngestedSst);
            assert!(checkpoint.canceled);
            assert_eq!(checkpoint.integrity_check_enabled(), !legacy);
            checkpoint.set_is_recover(true);

            let recovered = test_dispatcher(dir.path(), checkpoint);
            assert!(recovered.scheduler.is_finished());
            assert!(recovered.scheduler.is_canceled());
            assert_eq!(recovered.scheduler.error_msg(), "deleted");
        }
    }

    #[test]
    fn test_checkpointed_completion_wins_over_cleanup_before_publication() {
        let dir = tempfile::TempDir::new().unwrap();
        let dispatcher = test_dispatcher(
            dir.path(),
            LoadDataCheckpointCtx::new(TaskContext::default()),
        );
        {
            let mut storage = dispatcher.checkpoint_store.lock().unwrap();
            storage.update_build_msg(0).unwrap();
            storage.set_building_worker_count(0).unwrap();
            storage.set_ingested(vec![], 0).unwrap();
        }
        assert!(!dispatcher.scheduler.is_finished());

        // Model cleanup arriving after the completion checkpoint commits but before
        // the dispatcher publishes the in-memory finished state.
        dispatcher.scheduler.cancel("deleted".to_string());
        dispatcher.scheduler.set_finished(vec![]);
        assert!(dispatcher.scheduler.is_finished());
        assert!(dispatcher.scheduler.is_canceled());
    }

    #[test]
    fn test_recovery_rejects_invalid_finished_checkpoint() {
        let dir = tempfile::TempDir::new().unwrap();
        let base = serde_json::json!({
            "integrity_check_version": 1,
            "building_worker_count": 1,
            "state": "IngestedSst",
            "is_recover": true,
            "building_workers_ctx": { "0": {
                "ingested": true, "expected_kvs": 5,
                "sst_metas": [{ "keys": 5 }]
            }}
        });
        let valid: LoadDataCheckpointCtx = serde_json::from_value(base.clone()).unwrap();
        let recovered = test_dispatcher(dir.path(), valid);
        assert!(recovered.scheduler.is_finished());
        assert_eq!(recovered.scheduler.states().total_kvs, 5);

        for canceled in [false, true] {
            for (field, value) in [
                ("expected_kvs", serde_json::Value::Null),
                ("expected_kvs", serde_json::json!(4)),
                ("ingested", serde_json::json!(false)),
            ] {
                let mut invalid = base.clone();
                invalid["canceled"] = serde_json::json!(canceled);
                invalid["building_workers_ctx"]["0"][field] = value;
                let recovered =
                    test_dispatcher(dir.path(), serde_json::from_value(invalid).unwrap());
                assert!(!recovered.scheduler.is_finished());
                assert!(recovered.scheduler.is_canceled());
                assert!(recovered.scheduler.error_msg().contains("integrity check"));
            }
        }
        let mut legacy = base;
        legacy
            .as_object_mut()
            .unwrap()
            .remove("integrity_check_version");
        legacy["building_workers_ctx"]["0"]["expected_kvs"] = serde_json::Value::Null;
        let recovered = test_dispatcher(dir.path(), serde_json::from_value(legacy).unwrap());
        assert!(recovered.scheduler.is_finished());
        assert!(!recovered.scheduler.is_canceled());
    }

    #[test]
    fn test_final_checkpoint_write_failure_never_reports_finished() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut dispatcher = test_dispatcher(
            dir.path(),
            LoadDataCheckpointCtx::new(TaskContext::default()),
        );
        {
            let mut storage = dispatcher.checkpoint_store.lock().unwrap();
            storage.update_build_msg(0).unwrap();
            storage.set_building_worker_count(0).unwrap();
        }
        // Make only subsequent checkpoint writes fail, leaving the last durable state
        // readable.
        let temporary = LocalFileCheckpointStorage::get_file_name_by_taskid(String::new())
            + crate::checkpoint::CHECKPOINT_TMP_FILE_SUFFIX;
        fs::create_dir(dir.path().join(temporary)).unwrap();
        dispatcher.build(0, Box::new(|()| {}));
        assert!(dispatcher.scheduler.is_canceled());
        assert!(!dispatcher.scheduler.is_finished());
        let storage = dispatcher.checkpoint_store.lock().unwrap();
        assert_eq!(storage.get_state(), LoadDataWorkerState::BuildingSst);
        assert_eq!(
            storage.load_checkpoint_ctx().get_state(),
            LoadDataWorkerState::BuildingSst
        );
    }

    prop_compose! {
        fn arb_file_metas(min_file_meta_num: usize, max_file_meta_num: usize)
            (file_meta_num in min_file_meta_num..=max_file_meta_num)
            -> Vec<FileMeta> {
                let mut file_metas = Vec::with_capacity(file_meta_num);
                for i in 0..file_meta_num {
                    let mut first_key = get_random_key();
                    let mut last_key = get_random_key();
                    if first_key > last_key {
                        mem::swap(&mut first_key, &mut last_key);
                    }
                    file_metas.push(
                        FileMeta {
                            file_path: PathBuf::from(format!("path{}", i)),
                            kv_count: 10,
                            kv_size: 200,
                            first_key,
                            last_key,
                        }
                    );
                }
                file_metas
        }
    }

    #[test]
    fn test_range_splitter() {
        proptest!(|(
            file_metas in arb_file_metas(1, 100)
        )| {
            let mut rng = thread_rng();
            let group_num: usize = rng.gen_range(4..16);
            let splitter = RangesSplitter::new(file_metas.clone(), group_num);
            let groups = splitter.split_ranges_groups();

            prop_assert!(groups.len() <= group_num);
            let mut prev_end_key = groups.first().unwrap().start_key.clone();
            let mut all_file_metas = HashSet::new();
            for group in &groups {
                if !group.end_key.is_empty() {
                    prop_assert!(group.start_key < group.end_key);
                }
                prop_assert_eq!(group.start_key.as_slice(), prev_end_key.as_slice());
                prev_end_key = group.end_key.clone();

                let mut group_file_metas = HashSet::new();
                // The file meta in the group should overlap with `[group.start_key,
                // group.end_key)`.
                for file_meta in &group.ranges {
                    prop_assert!(file_meta.last_key >= group.start_key);
                    if !group.end_key.is_empty() {
                        prop_assert!(file_meta.first_key < group.end_key);
                    }

                    all_file_metas.insert(file_meta.file_path.to_str().unwrap().to_string());
                    group_file_metas.insert(file_meta.file_path.to_str().unwrap().to_string());
                }
                prop_assert_eq!(group_file_metas.len(), group.ranges.len());

                // The file meta that overlaps with `[group.start_key, group.end_key)` should be
                // in group.
                for file_meta in &file_metas {
                    if (!group.end_key.is_empty() && file_meta.first_key >= group.end_key) ||
                        (file_meta.last_key < group.start_key) {
                            continue;
                    }
                    prop_assert!(group_file_metas.contains(file_meta.file_path.to_str().unwrap()));
                }
            }
            prop_assert_eq!(all_file_metas.len(), file_metas.len());
            prop_assert!(prev_end_key.is_empty());
        });
    }

    fn get_random_key() -> Vec<u8> {
        let mut rng = thread_rng();
        let i: i64 = rng.gen_range(0..50);
        table::encode_row_key(1, i)
    }
}
