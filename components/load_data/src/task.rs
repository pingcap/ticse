// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cmp::{max, min},
    collections::HashMap,
    fs,
    ops::Deref,
    path::PathBuf,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use api_version::{api_v2::KEYSPACE_PREFIX_LEN, ApiV2};
use bytes::{Buf, BufMut, Bytes};
use chrono::Utc;
use cloud_encryption::{EncryptionKey, MasterKey};
use dashmap::DashMap;
use http::Request;
use hyper::Body;
use kvengine::{
    dfs,
    dfs::Options,
    get_shard_property,
    table::{sstable::Builder, ChecksumType, InnerKey, Value},
    IdVer, ShardTag, UserMeta, ENCRYPTION_KEY, WRITE_CF, WRITE_CF_BOTTOM_LEVEL,
};
use kvproto::{metapb, pdpb};
use pd_client::PdClient;
use protobuf::Message;
use rfstore::store::{raw_end_key, raw_start_key};
use serde_derive::{Deserialize, Serialize};
use tidb_query_datatype::codec::table;
use tikv_util::{
    box_err,
    codec::bytes::{decode_bytes, encode_bytes},
    debug, error, info,
    merge_range::MergeRanges,
    mpsc::{Receiver, Sender},
    time::Instant,
    warn,
};

use crate::{
    check_point_storage::{LoadDataCheckPointCtx, LoadDataWorkerState, LocalFileCheckPointStorage},
    error::{Error, Result},
    handler::{DataHandler, OrderedDataHandler, UnorderedDataHandler},
    kv::{DuplicateEntry, MergeIterator, SstMeta},
    metrics::{
        LOAD_DATA_BUILD_SST_COUNTER, LOAD_DATA_BUILD_SST_TIME_MILLIS,
        LOAD_DATA_HANDLE_ADD_CHUNK_COUNTER, LOAD_DATA_HANDLE_ADD_CHUNK_TIME_MILLIS,
        LOAD_DATA_TASK_STATE, LOAD_DATA_WRU_COST_COUNTER,
    },
};

pub const DEFAULT_MAX_IN_MEM_SIZE: usize = 256 * 1024 * 1024; // 256MB
const DEFAULT_FLUSH_BATCH_SIZE: usize = 2 * 1024 * 1024; // 2MB
const DEFAULT_BLOCK_SIZE: usize = 64 * 1024; // 64KB
const DEFAULT_SST_FILE_SIZE: usize = 48 * 1024 * 1024; // 48MB
const DEFAULT_REGION_SIZE: usize = 750 * 1024 * 1024; // 750MB
const DEFAULT_COARSE_SPLIT_SIZE: usize = 32 * 1024 * 1024 * 1024; // 32GB
const DEFAULT_ENABLE_CHECK_POINT: bool = false;

const ZSTD_COMPRESSION_LEVEL: i32 = 3;
const CREATE_FILE_CONCURRENCY: usize = 32;
const INGEST_CONCURRENCY: usize = 4;

const ALLOCATE_ID_TIMEOUT: Duration = Duration::from_secs(10 * 60);
const RETRY_SLEEP_DURATION: Duration = Duration::from_millis(100);
const MAX_RETRY_TIMES: usize = 10;
const MAX_SLEEP_DURATION: Duration = Duration::from_secs(30);
const GET_SHARD_META_TIMEOUT: Duration = Duration::from_secs(60);

// the following constants are used to calculate RU consumption
const DEFAULT_AVG_BATCH_PROPORTION: f64 = 0.5;
const REPLICA_NUMS: f64 = 3.0;

pub struct LoadTaskWorker {
    task_id: String,
    config: LoadDataConfig,
    ctx: LoadDataContext,
    scheduler: LoadTaskScheduler,
    checkpoint_store: Arc<Mutex<LocalFileCheckPointStorage>>,
    cached_file_ids: Vec<u64>,
    receiver: Receiver<LoadTaskMsg>,
    task_dir: PathBuf,

    data_handler: Box<dyn DataHandler>,
}

pub enum LoadTaskMsg {
    AddChunk {
        writer_id: u64,
        chunk_id: u64,
        chunk_data: Bytes,
        cb: Box<dyn FnOnce(PutChunkResult) + Send>,
    },
    Build {
        compression_type: u8,
    },
    Flush {
        flush_file_count: Option<usize>,
        cb: Box<dyn FnOnce(FlushStates) + Send>,
    },
    Cleanup,
    QueryUnhandledChunks {
        chunk_ids: HashMap<u64 /* writer_id */, u64 /* chunk_id */>,
        cb: Box<dyn FnOnce(HashMap<u64, u64>) + Send>,
    },
}

pub enum FlushStates {
    FlushFileCount { flush_file_count: usize },
    FlushResult { flush_result: FlushResult },
}

#[derive(Default, Debug, Serialize, Deserialize, Clone)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct WritersStates {
    pub handled_chunk_ids: HashMap<u64 /* writer_id */, u64 /* chunk_id */>,
    pub flushed_chunk_ids: HashMap<u64 /* writer_id */, u64 /* chunk_id */>,
}

#[derive(Default, Debug, Serialize, Deserialize, Clone)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct PutChunkResult {
    pub handled_chunk_id: u64,
    pub flushed_chunk_id: u64,
    pub canceled: bool,
    pub finished: bool,
    pub error: String,
}

#[derive(Default, Debug, Serialize, Deserialize, Clone)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct FlushResult {
    pub flushed_chunk_ids: HashMap<u64 /* writer_id */, u64 /* chunk_id */>,
    pub canceled: bool,
    pub finished: bool,
    pub error: String,
}

#[derive(Default, Debug, Serialize, Deserialize, Clone)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct LoadTaskStates {
    pub task_id: String,
    pub canceled: bool,
    pub finished: bool,
    pub error: String,
    pub flushed_files: usize,
    pub created_files: usize,
    pub ingested_regions: usize,
    pub total_kvs: usize,
    pub duplicated_entries: Vec<DuplicateEntry>,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
pub struct LoadDataConfig {
    pub max_in_mem_size: usize,
    pub flush_batch_size: usize,
    pub block_size: usize,
    pub sst_file_size: usize,
    pub region_size: usize,
    pub coarse_split_size: usize,
    pub enable_checkpoint: bool,
    pub rg_config: Option<ResourceGroupConfig>,
    pub checksum_type: ChecksumType,
}

impl Default for LoadDataConfig {
    fn default() -> Self {
        Self {
            max_in_mem_size: DEFAULT_MAX_IN_MEM_SIZE,
            flush_batch_size: DEFAULT_FLUSH_BATCH_SIZE,
            block_size: DEFAULT_BLOCK_SIZE,
            sst_file_size: DEFAULT_SST_FILE_SIZE,
            region_size: DEFAULT_REGION_SIZE,
            coarse_split_size: DEFAULT_COARSE_SPLIT_SIZE,
            enable_checkpoint: DEFAULT_ENABLE_CHECK_POINT,
            rg_config: None,
            checksum_type: ChecksumType::Crc32c,
        }
    }
}

#[derive(Default, Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct ResourceGroupConfig {
    pub request_unit: RequestUnit,
}

#[derive(Default, Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct RequestUnit {
    pub write_base_cost: f64,
    pub write_per_batch_base_cost: f64,
    pub write_cost_per_byte: f64,
}

#[derive(Clone)]
pub struct LoadDataContext {
    pub dir: PathBuf,
    pub dfs: Arc<dyn dfs::Dfs>,
    pub pd: Arc<dyn PdClient>,
    pub runtime: Arc<tokio::runtime::Runtime>,
    pub master_key: MasterKey,
}

#[derive(Clone, Default)]
pub struct TaskContext {
    pub task_id: String,
    pub start_ts: u64,
    pub commit_ts: u64,
    pub inner_key_off: Option<usize>,
    pub outer_key_prefix: Vec<u8>,
    pub encryption_key: Option<EncryptionKey>,
    pub ordered_data: bool,
}

#[derive(Clone)]
pub struct LoadTaskScheduler {
    pub sender: Sender<LoadTaskMsg>,
    pub states: Arc<Mutex<LoadTaskStates>>,
    pub writers: Arc<Mutex<WritersStates>>,
    pub thread_handle: Option<Arc<Mutex<std::thread::JoinHandle<()>>>>,
    pub checkpoint_store: Arc<Mutex<LocalFileCheckPointStorage>>,
    pub ended_tasks: Arc<DashMap<String, (i64, Option<String>)>>, /* task_id -> (end_time,
                                                                   * Option<keyspace_id>) */
    pub keyspace_id: Arc<Mutex<Option<String>>>,
}

impl LoadTaskScheduler {
    pub fn cancel(&self, err: String) {
        warn!("canceled {}", err);

        let mut states = self.states.lock().unwrap();
        let mut checkpoint_store_guard = self.checkpoint_store.lock().unwrap();
        checkpoint_store_guard
            .update_cancel_and_errmsg(true, err.clone())
            .unwrap();
        states.canceled = true;
        states.error = err;

        let ts = Utc::now().timestamp();
        let task_id = checkpoint_store_guard.check_point_ctx.task_id.clone();
        LOAD_DATA_TASK_STATE
            .with_label_values(&[&task_id, "cancel"])
            .set(ts as f64);

        let keyspace_id = self.keyspace_id.lock().unwrap().clone();
        self.ended_tasks.insert(task_id, (ts, keyspace_id));
    }

    pub fn set_keyspace_id(&self, keyspace_id: String) {
        let mut keyspace_id_guard = self.keyspace_id.lock().unwrap();
        *keyspace_id_guard = Some(keyspace_id);
    }

    pub fn check_task_thread_finished(&self) {
        let thread_finished = self
            .thread_handle
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .is_finished();
        if thread_finished {
            self.cancel("task thread finished unexpectedly".to_string());
        }
    }

    pub fn is_canceled(&self) -> bool {
        let states = self.states.lock().unwrap();
        states.canceled
    }

    pub fn error_msg(&self) -> String {
        let states = self.states.lock().unwrap();
        states.error.clone()
    }

    pub fn states(&self) -> LoadTaskStates {
        let states = self.states.lock().unwrap();
        states.clone()
    }

    pub(crate) fn add_created_files_count(&self) {
        let mut states = self.states.lock().unwrap();
        states.created_files += 1;
    }

    pub(crate) fn add_ingested_regions(&self) {
        let mut states = self.states.lock().unwrap();
        states.ingested_regions += 1;
    }

    pub(crate) fn set_finished(&self, dup_entries: Vec<DuplicateEntry>) {
        let mut states = self.states.lock().unwrap();
        states.finished = true;
        states.duplicated_entries = dup_entries;
    }

    pub fn is_finished(&self) -> bool {
        let states = self.states.lock().unwrap();
        states.finished
    }

    pub(crate) fn set_flushed_files(&self, flushed_files: usize) {
        let mut states = self.states.lock().unwrap();
        states.flushed_files = flushed_files;
    }

    pub(crate) fn set_total_kvs(&self, total_kvs: usize) {
        let mut states = self.states.lock().unwrap();
        states.total_kvs = total_kvs;
    }

    pub(crate) fn get_handled_chunks(&self) -> HashMap<u64, u64> {
        let writers = self.writers.lock().unwrap();
        writers.handled_chunk_ids.clone()
    }

    pub(crate) fn get_flushed_chunks(&self) -> HashMap<u64, u64> {
        let writers = self.writers.lock().unwrap();
        writers.flushed_chunk_ids.clone()
    }

    pub fn get_handled_chunk(&self, writer_id: &u64) -> u64 {
        let writers = self.writers.lock().unwrap();
        *writers.handled_chunk_ids.get(writer_id).unwrap_or(&0)
    }

    pub fn get_flushed_chunk(&self, writer_id: &u64) -> u64 {
        let writers = self.writers.lock().unwrap();
        *writers.flushed_chunk_ids.get(writer_id).unwrap_or(&0)
    }

    pub(crate) fn update_handled_chunk(&self, writer_id: u64, chunk_id: u64) {
        let mut writers = self.writers.lock().unwrap();
        let handled_chunk_id = writers.handled_chunk_ids.entry(writer_id).or_insert(0);
        assert!(*handled_chunk_id == chunk_id - 1);
        *handled_chunk_id = chunk_id;
    }

    pub(crate) fn update_flushed_chunk(&self, writer_id: u64, chunk_id: u64) {
        let mut writers = self.writers.lock().unwrap();
        let flushed_chunk_id = writers.flushed_chunk_ids.entry(writer_id).or_insert(0);
        assert!(*flushed_chunk_id <= chunk_id);
        *flushed_chunk_id = chunk_id;
        let states = self.states.lock().unwrap();
        debug!(
            "{} update flushed chunk by writer_id:{},chunk_id:{}",
            states.task_id, writer_id, chunk_id
        )
    }

    pub fn set_thread_handle(&mut self, thread_handle: std::thread::JoinHandle<()>) {
        self.thread_handle = Some(Arc::new(Mutex::new(thread_handle)))
    }

    pub async fn query_unhandled_chunks(&self, chunk_ids: HashMap<u64, u64>) -> HashMap<u64, u64> {
        let (cb, fut) = tikv_util::future::paired_future_callback();
        self.sender
            .send(LoadTaskMsg::QueryUnhandledChunks { chunk_ids, cb })
            .unwrap();
        fut.await.unwrap()
    }
}

impl LoadTaskWorker {
    pub fn new(
        config: LoadDataConfig,
        context: LoadDataContext,
        task_ctx: TaskContext,
        checkpoint_ctx: LoadDataCheckPointCtx,
        ended_tasks: Arc<DashMap<String, (i64, Option<String>)>>, /* task_id -> (end_time,
                                                                   * Option<keyspace_id>) */
    ) -> Self {
        let (sender, receiver) = tikv_util::mpsc::unbounded();
        let mut states = LoadTaskStates::default();
        let mut writers = WritersStates::default();

        let is_recover = checkpoint_ctx.get_is_recover();
        if is_recover {
            if checkpoint_ctx.get_state() > LoadDataWorkerState::InitTask {
                writers.flushed_chunk_ids = checkpoint_ctx.get_flushed_chunk_ids();
                writers.handled_chunk_ids = checkpoint_ctx.get_flushed_chunk_ids();
                info!(
                    "{} [checkpoint] recover: flushed_chunk_ids: {:?}, handled_chunk_ids: {:?}",
                    task_ctx.task_id, writers.flushed_chunk_ids, writers.handled_chunk_ids,
                );
            }

            // recover LoadTaskStates
            states.canceled = checkpoint_ctx.canceled;
            if checkpoint_ctx.get_state() == LoadDataWorkerState::IngestedSst {
                states.finished = true;
            }
            states.error = checkpoint_ctx.error.clone();
            states.flushed_files = checkpoint_ctx.get_flushed_file_idx();
            states.created_files = checkpoint_ctx.get_sst_metas().len();
            states.duplicated_entries = checkpoint_ctx.get_duplicated_entries();
        }

        // Init checkpoint info.
        let mut checkpoint_store =
            LocalFileCheckPointStorage::new(checkpoint_ctx.clone(), context.dir.clone()).unwrap();
        if !checkpoint_ctx.get_is_recover() {
            checkpoint_store.flush_check_point_ctx().unwrap();
            checkpoint_store.print_log();
        }
        let checkpoint_store_arc = Arc::new(Mutex::new(checkpoint_store));

        let task_id = task_ctx.task_id.clone();
        states.task_id = task_id.clone();
        let scheduler = LoadTaskScheduler {
            sender,
            states: Arc::new(Mutex::new(states)),
            writers: Arc::new(Mutex::new(writers)),
            thread_handle: None,
            checkpoint_store: checkpoint_store_arc.clone(),
            ended_tasks: Arc::clone(&ended_tasks),
            keyspace_id: Arc::new(Mutex::new(None)),
        };
        let task_dir = context.dir.join(task_id.as_str());

        let data_handler: Box<dyn DataHandler> = if task_ctx.ordered_data {
            Box::new(OrderedDataHandler::new(
                context.clone(),
                task_ctx,
                scheduler.clone(),
                config.sst_file_size,
                config.block_size,
                config.checksum_type,
                0, // TODO: compression_type
            ))
        } else {
            Box::new(UnorderedDataHandler::new(
                context.clone(),
                task_ctx,
                scheduler.clone(),
                task_dir.clone(),
                config.max_in_mem_size,
                config.flush_batch_size,
            ))
        };

        Self {
            config,
            ctx: context,
            task_id,
            task_dir,
            scheduler,
            receiver,
            cached_file_ids: vec![],
            checkpoint_store: checkpoint_store_arc.clone(),
            data_handler,
        }
    }

    pub fn run(&mut self) {
        self.init_task_dir();
        while let Ok(msg) = self.receiver.recv() {
            match msg {
                LoadTaskMsg::AddChunk {
                    writer_id,
                    chunk_id,
                    chunk_data,
                    cb,
                } => {
                    let start_time = std::time::Instant::now();
                    let accepted =
                        self.verify_chunk(writer_id, chunk_id, chunk_data.is_empty(), cb);
                    if accepted {
                        let result = self.handle_add_chunk(writer_id, chunk_id, chunk_data);
                        if let Err(err) = result {
                            error!("{} failed to handle chunk {:?}", self.task_id, err);
                            self.scheduler.cancel(err.to_string());
                        }
                    }
                    let elapsed = start_time.elapsed();
                    LOAD_DATA_HANDLE_ADD_CHUNK_TIME_MILLIS
                        .with_label_values(&[&self.task_id])
                        .inc_by(elapsed.as_millis() as u64);
                    LOAD_DATA_HANDLE_ADD_CHUNK_COUNTER
                        .with_label_values(&[&self.task_id])
                        .inc();
                }
                LoadTaskMsg::Build { compression_type } => {
                    if self.scheduler.is_canceled() {
                        warn!("task {} is canceled, do not build", self.task_id);
                        continue;
                    }
                    if self.scheduler.is_finished() {
                        warn!("task {} is finished, skip build", self.task_id);
                        continue;
                    }

                    let result = self.build(compression_type);
                    if let Err(err) = result {
                        error!("build failed {:?}", err);
                        self.scheduler.cancel(err.to_string());
                    }
                }
                LoadTaskMsg::Flush {
                    flush_file_count,
                    cb,
                } => {
                    self.handle_flush_msg(flush_file_count, cb);
                }
                LoadTaskMsg::Cleanup => {
                    self.remove_local_files();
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

    pub fn get_scheduler(&self) -> LoadTaskScheduler {
        self.scheduler.clone()
    }

    pub(crate) fn handle_flush_msg(
        &mut self,
        flush_file_count: Option<usize>,
        cb: Box<dyn FnOnce(FlushStates) + Send>,
    ) {
        if self.scheduler.is_canceled() {
            warn!("{} is canceled, skip flush", self.task_id);
            let flush_result = FlushResult {
                flushed_chunk_ids: HashMap::new(),
                canceled: true,
                finished: false,
                error: self.scheduler.error_msg(),
            };
            cb(FlushStates::FlushResult { flush_result });
            return;
        }

        if self.scheduler.is_finished() {
            warn!("{} is finished, skip flush", self.task_id);
            let flush_result = FlushResult {
                flushed_chunk_ids: self.scheduler.get_flushed_chunks(),
                canceled: false,
                finished: true,
                error: self.scheduler.error_msg(),
            };
            cb(FlushStates::FlushResult { flush_result });
            return;
        }

        let checkpoint_store_mutex = self.checkpoint_store.clone();
        let mut checkpoint_store_guard = checkpoint_store_mutex.lock().unwrap();
        let result = self
            .data_handler
            .handle_flush(flush_file_count, &mut checkpoint_store_guard);

        match result {
            Ok((flushed, file_count)) => {
                if flushed {
                    let flush_result = FlushResult {
                        flushed_chunk_ids: self.scheduler.get_flushed_chunks(),
                        canceled: false,
                        finished: false,
                        error: self.scheduler.error_msg(),
                    };
                    cb(FlushStates::FlushResult { flush_result });
                } else {
                    cb(FlushStates::FlushFileCount {
                        flush_file_count: file_count,
                    });
                }
            }
            Err(err) => {
                error!("{} failed to flush {:?}", self.task_id, err);
                self.scheduler.cancel(err.to_string());
                let flush_result = FlushResult {
                    flushed_chunk_ids: HashMap::new(),
                    canceled: true,
                    finished: false,
                    error: self.scheduler.error_msg(),
                };
                cb(FlushStates::FlushResult { flush_result });
            }
        }
    }

    pub(crate) fn verify_chunk(
        &self,
        writer_id: u64,
        chunk_id: u64,
        is_empty: bool,
        cb: Box<dyn FnOnce(PutChunkResult) + Send>,
    ) -> bool {
        let handled_chunk_id = self.scheduler.get_handled_chunk(&writer_id);
        let flushed_chunk_id = self.scheduler.get_flushed_chunk(&writer_id);
        let mut put_chunk_res = PutChunkResult {
            handled_chunk_id,
            flushed_chunk_id,
            canceled: self.scheduler.is_canceled(),
            finished: self.scheduler.is_finished(),
            error: self.scheduler.error_msg(),
        };

        if self.scheduler.is_canceled() {
            warn!("{} is canceled, skip add chunk {}", self.task_id, chunk_id);
            cb(put_chunk_res);
            return false;
        }
        if self.scheduler.is_finished() {
            warn!("{} is finished, skip add chunk {}", self.task_id, chunk_id);
            cb(put_chunk_res);
            return false;
        }

        if is_empty {
            warn!(
                "{} skip add chunk, chunk {} is empty for writer {}",
                self.task_id, chunk_id, writer_id
            );
            cb(put_chunk_res);
            return false;
        }
        if handled_chunk_id != chunk_id - 1 {
            warn!(
                "{} skip chunk {} for writer {}, expect chunk {}",
                self.task_id,
                chunk_id,
                writer_id,
                handled_chunk_id + 1
            );
            put_chunk_res.error = format!(
                "skip chunk {} for writer {}, expect chunk {}",
                chunk_id,
                writer_id,
                handled_chunk_id + 1
            );
            cb(put_chunk_res);
            return false;
        }
        self.scheduler.update_handled_chunk(writer_id, chunk_id);
        put_chunk_res.handled_chunk_id = chunk_id;

        // call `cb` early to avoid waiting for flush
        cb(put_chunk_res);
        true
    }

    pub(crate) fn handle_add_chunk(
        &mut self,
        writer_id: u64,
        chunk_id: u64,
        chunk_data: Bytes,
    ) -> Result<()> {
        info!(
            "{} handle add chunk {} with len {} for writer {}",
            self.task_id,
            chunk_id,
            chunk_data.len(),
            writer_id
        );

        let checkpoint_store = self.checkpoint_store.clone();
        let mut checkpoint_store_gurad = checkpoint_store.lock().unwrap();
        if !self.data_handler.inner_key_off_set() {
            let key_len = (&chunk_data[0..]).get_u16_le();
            let first_key = chunk_data.slice(2..2 + key_len as usize);
            let task_ctx = self.data_handler.get_mut_task_ctx();
            set_inner_key_off_and_encryption_key(&self.ctx, task_ctx, first_key.clone())?;

            let key_comm_prefix = first_key.slice(task_ctx.inner_key_off.unwrap()..).to_vec();
            self.data_handler
                .set_key_comm_prefix(key_comm_prefix.clone());
            checkpoint_store_gurad.update_first_key_and_prefix(first_key, key_comm_prefix)?;
        }

        self.data_handler
            .put_chunk(writer_id, chunk_data, &mut checkpoint_store_gurad)?;
        Ok(())
    }

    fn alloc_file_id(&mut self) -> Result<u64> {
        if let Some(id) = self.cached_file_ids.pop() {
            return Ok(id);
        }
        self.cached_file_ids = get_batch_tso(self.ctx.pd.clone())?;

        Ok(self.cached_file_ids.pop().unwrap())
    }

    fn build(&mut self, compression_type: u8) -> Result<()> {
        info!("{} start build", self.task_id);

        let checkpoint_store_mutex = self.checkpoint_store.clone();
        let mut checkpoint_store_guard = checkpoint_store_mutex.lock().unwrap();
        let mut sst_metas = vec![];
        if checkpoint_store_guard.get_state() < LoadDataWorkerState::BuildingSst {
            checkpoint_store_guard.update_build_msg(compression_type)?;
        }

        if checkpoint_store_guard.get_state() == LoadDataWorkerState::BuildingSst {
            // Begin to build sst.
            self.build_sst(
                &mut checkpoint_store_guard,
                &mut sst_metas,
                compression_type,
            )?;
            checkpoint_store_guard
                .flush_check_point_ctx_with_state(LoadDataWorkerState::IngestingSst)?;
        }

        // Begin ingest sst.
        if checkpoint_store_guard.get_state() == LoadDataWorkerState::IngestingSst {
            if checkpoint_store_guard.check_point_ctx.get_is_recover() {
                sst_metas = checkpoint_store_guard.get_sst_meta();
            }
            let keyspace_id = if !sst_metas.is_empty() {
                let task_ctx = self.data_handler.get_task_ctx();
                let key = if task_ctx.outer_key_prefix.is_empty() {
                    sst_metas.first().unwrap().smallest.as_slice()
                } else {
                    task_ctx.outer_key_prefix.as_slice()
                };
                ApiV2::get_keyspace_id_str(key)
            } else {
                "".to_string()
            };

            let mut data_size = 0;
            let mut total_kvs = 0;
            for sst_meta in sst_metas.iter() {
                data_size += sst_meta.uncompressed_size;
                total_kvs += sst_meta.keys;
            }
            self.scheduler.set_total_kvs(total_kvs);
            self.ingest(
                sst_metas,
                checkpoint_store_guard
                    .check_point_ctx
                    .get_duplicated_entries(),
                &mut checkpoint_store_guard,
            )?;

            let mut wru = 0.0;
            if self.config.rg_config.is_some() && !keyspace_id.is_empty() {
                let ru_config = &self.config.rg_config.as_ref().unwrap().request_unit;
                // The calculation formula is a reference to the pd's ru consumption,
                // ref https://github.com/tikv/pd/blob/master/client/resource_group/controller/model.go#L103.
                //
                // `write_base_cost + write_per_batch_base_cost * avg_batch_proportion +
                // write_cost_per_byte * data_size * replica_nums`
                //
                // In the formula, we use the default value of `avg_batch_proportion` and
                // `replica_nums`, which are 0.5 (same as the default value of
                // `avg_batch_proportion` in pd) and 3.0 respectively.
                wru = ru_config.write_base_cost
                    + ru_config.write_per_batch_base_cost * DEFAULT_AVG_BATCH_PROPORTION
                    + ru_config.write_cost_per_byte * data_size as f64 * REPLICA_NUMS;

                LOAD_DATA_WRU_COST_COUNTER
                    .with_label_values(&[&keyspace_id, &self.task_id])
                    .inc_by(wru as u64);

                self.scheduler.set_keyspace_id(keyspace_id.clone());
            }
            info!(
                "{} ingest successfully, data size {}, ru ru_consumption {}, keyspace id {}",
                self.task_id, data_size, wru, keyspace_id
            );
        }
        Ok(())
    }

    fn build_sst(
        &mut self,
        checkpoint_store_guard: &mut MutexGuard<'_, LocalFileCheckPointStorage>,
        sst_metas: &mut Vec<SstMeta>,
        compression_type: u8,
    ) -> Result<()> {
        if !self.data_handler.has_flushed() {
            return Err(Error::CheckError("has unflushed data".to_string()));
        }
        let duplicated_entries = if self.data_handler.need_build() {
            let key_comm_prefix = self.data_handler.get_key_comm_prefix();
            info!(
                "{} start build sst with key common prefix: {:?}",
                self.task_id, key_comm_prefix
            );
            let (tx, rx) = tikv_util::mpsc::unbounded();
            let mut sent_count = 0;
            let mut recv_count = 0;
            let readers = self.data_handler.take_readers();
            if readers.is_empty() {
                info!("{} build empty data", self.task_id);
                self.scheduler.set_finished(vec![]);
                return Ok(());
            }
            let task_ctx = self.data_handler.get_task_ctx();
            let mut merge_iter =
                MergeIterator::new(readers, &task_ctx.outer_key_prefix, key_comm_prefix.len())?;

            let mut errs = vec![];
            while merge_iter.valid() {
                let batch = self.read_batch(&mut merge_iter)?;
                if self.scheduler.is_canceled() {
                    break;
                }
                if batch.is_empty() {
                    break;
                }
                let file_id = self.alloc_file_id();
                if let Err(err) = file_id {
                    errs.push(err);
                    break;
                }
                self.spawn_build_file(file_id.unwrap(), batch, tx.clone(), compression_type);
                sent_count += 1;
                if sent_count > CREATE_FILE_CONCURRENCY {
                    recv_count += 1;
                    match rx.recv().unwrap() {
                        Err(err) => {
                            errs.push(err);
                            break;
                        }
                        Ok(sst_meta) => {
                            sst_metas.push(sst_meta);
                            self.scheduler.add_created_files_count();
                        }
                    }
                }
            }
            for _ in 0..(sent_count - recv_count) {
                match rx.recv().unwrap() {
                    Err(err) => {
                        error!("{} create file failed {}", self.task_id, err);
                        errs.push(err);
                    }
                    Ok(sst_meta) => {
                        sst_metas.push(sst_meta);
                        self.scheduler.add_created_files_count();
                    }
                }
            }
            if !errs.is_empty() {
                return Err(errs.pop().unwrap());
            }
            if !merge_iter.duplicated_entries.is_empty() {
                info!(
                    "got {} duplicated entries, size {}",
                    merge_iter.duplicated_entries.len(),
                    merge_iter.duplicated_entries_size
                );
            }
            info!("{} finish build", self.task_id);
            merge_iter.duplicated_entries
        } else {
            sst_metas.extend(self.data_handler.get_deuplicated_sst_metas());
            vec![]
        };
        checkpoint_store_guard.update_build_result(sst_metas.clone(), duplicated_entries)?;
        Ok(())
    }

    fn spawn_build_file(
        &self,
        file_id: u64,
        mut batch: Vec<u8>,
        sender: Sender<Result<SstMeta>>,
        compression_type: u8,
    ) {
        let start_time = std::time::Instant::now();
        let ctx = self.ctx.clone();
        let block_size = self.config.block_size;
        let task_id = self.task_id.clone();
        let checksum_type = self.config.checksum_type;
        let task_ctx = self.data_handler.get_task_ctx();
        let encryption_key = task_ctx.encryption_key.clone();
        let um = UserMeta::new(task_ctx.start_ts, task_ctx.commit_ts);
        let mut val_buf = Value::encode_buf(0, &um.to_array(), task_ctx.commit_ts, &[]);
        let base_val_len = val_buf.len();

        self.ctx.runtime.spawn(async move {
            info!("{} start build sst file {}", task_id, file_id);
            let mut builder = Builder::new(
                file_id,
                block_size,
                compression_type,
                ZSTD_COMPRESSION_LEVEL,
                checksum_type,
                encryption_key,
            );
            let mut entries = 0;
            let mut offset = 0;
            let mut uncompressed_size = 0;
            while offset < batch.len() {
                let key_len = (&batch[offset..]).get_u16_le() as usize;
                offset += 2;
                let key = &batch[offset..offset + key_len];
                offset += key_len;
                uncompressed_size += key_len;
                let val_len = (&batch[offset..]).get_u32_le() as usize;
                offset += 4;
                let val = &batch[offset..offset + val_len];
                offset += val_len;
                uncompressed_size += base_val_len + val_len;
                val_buf.resize(base_val_len, 0);
                val_buf.extend_from_slice(val);

                // The key is already trimmed prefix, so we can use `from_inner_buf` here.
                let inner_key = InnerKey::from_inner_buf(key);
                builder.add(inner_key, &Value::decode(&val_buf), None);
                entries += 1;
            }
            batch.clear();
            builder.finish(0, &mut batch);
            let data: Bytes = batch.into();
            let sst_meta = SstMeta {
                id: file_id,
                smallest: builder.get_smallest().to_vec(),
                biggest: builder.get_biggest().to_vec(),
                size: data.len(),
                uncompressed_size,
                keys: entries,
            };
            info!("{} finish build sst file {:?}", task_id, sst_meta);
            let opts = Options::default();
            let res = ctx
                .dfs
                .create(file_id, data, opts)
                .await
                .map(|_| sst_meta.clone())
                .map_err(|e| Error::from(e));

            let elapsed = start_time.elapsed();
            LOAD_DATA_BUILD_SST_TIME_MILLIS
                .with_label_values(&[&task_id])
                .inc_by(elapsed.as_millis() as u64);
            LOAD_DATA_BUILD_SST_COUNTER
                .with_label_values(&[&task_id])
                .inc();

            sender.send(res).unwrap();
            debug!("{} finish dfs create sst file", task_id);
        });
    }

    fn read_batch(&mut self, merge_iter: &mut MergeIterator) -> Result<Vec<u8>> {
        let mut buf = Vec::with_capacity(self.config.sst_file_size);
        let mut pre_table_id = 0;
        while merge_iter.valid() {
            let key = merge_iter.key();
            let key_len = key.len();
            let val = merge_iter.value();
            let val_len = val.len();
            if buf.len() + 2 + key_len + 4 + val_len > buf.capacity() {
                return Ok(buf);
            }
            let table_id = if key.starts_with(table::TABLE_PREFIX) {
                table::decode_table_id(key).unwrap()
            } else {
                table::decode_table_id(&key[KEYSPACE_PREFIX_LEN..]).unwrap()
            };
            if pre_table_id != 0 && pre_table_id != table_id {
                return Ok(buf);
            }
            pre_table_id = table_id;

            buf.put_u16_le(key_len as u16);
            buf.extend_from_slice(key);
            buf.put_u32_le(val_len as u32);
            buf.extend_from_slice(val);
            merge_iter.next()?;
        }
        Ok(buf)
    }

    fn split_regions(&self, split_keys: &[Vec<u8>]) -> Result<Vec<u64>> {
        info!("{} start split, keys {:?}", self.task_id, split_keys);
        let mut retry = 0;
        let mut split_keys = split_keys.to_owned();
        let mut new_regions_id = Vec::with_capacity(split_keys.len());
        loop {
            let mut unprocessed_keys = Vec::with_capacity(split_keys.len());
            for split_key in &split_keys {
                let region = self.ctx.pd.get_region(split_key)?;
                let start_key = region.get_start_key();
                if start_key == split_key {
                    new_regions_id.push(region.get_id());
                    continue;
                }
                unprocessed_keys.push(split_key.clone());
            }
            if unprocessed_keys.is_empty() {
                break;
            }

            let result = self
                .ctx
                .runtime
                .block_on(self.ctx.pd.split_regions(unprocessed_keys.clone()));
            match result {
                Err(e) => {
                    error!("{} split failed {:?}", self.task_id, e);
                    if retry >= MAX_RETRY_TIMES {
                        return Err(Error::PdError(e));
                    }
                    std::thread::sleep(std::cmp::min(
                        MAX_SLEEP_DURATION,
                        2_u32.pow(retry as u32) * RETRY_SLEEP_DURATION,
                    ));
                }
                Ok(regions_id) => {
                    new_regions_id.extend_from_slice(&regions_id);
                    break;
                }
            }
            split_keys = unprocessed_keys.clone();
            retry += 1;
        }
        new_regions_id.sort();
        new_regions_id.dedup();
        info!(
            "{} finish split, new regions_id {:?}",
            self.task_id, new_regions_id
        );
        Ok(new_regions_id)
    }

    fn ingest(
        &mut self,
        mut sst_metas: Vec<SstMeta>,
        dup_entries: Vec<DuplicateEntry>,
        checkpoint_store_guard: &mut MutexGuard<'_, LocalFileCheckPointStorage>,
    ) -> Result<()> {
        if sst_metas.is_empty() {
            self.scheduler.set_finished(dup_entries);
            info!("{} ingest empty sst metas", self.task_id);
            checkpoint_store_guard
                .flush_check_point_ctx_with_state(LoadDataWorkerState::IngestedSst)?;
            return Ok(());
        }
        info!("{} start ingest", self.task_id);
        sst_metas.sort_by(|a, b| a.id.cmp(&b.id));
        let task_ctx = self.data_handler.get_task_ctx();
        let outer_key_prefix = task_ctx.outer_key_prefix.to_vec();
        let inner_key_off = task_ctx.inner_key_off.unwrap();
        let coarse_split_keys = gen_split_keys(
            &outer_key_prefix,
            &sst_metas,
            self.config.coarse_split_size,
            true,
        );
        let new_regions_id = self.split_regions(&coarse_split_keys)?;
        let result = self.ctx.pd.scatter_regions_by_id(new_regions_id);
        if let Err(err) = result {
            error!("{} scatter regions failed {:?}", self.task_id, err);
        }
        for i in 0..coarse_split_keys.len() - 1 {
            let mut encoded_start_key = coarse_split_keys[i].as_slice();
            let raw_start_key = decode_bytes(&mut encoded_start_key, false).unwrap();
            let mut encoded_end_key = coarse_split_keys[i + 1].as_slice();
            let raw_end_key = decode_bytes(&mut encoded_end_key, false).unwrap();
            let inner_start_key = InnerKey::from_outer_key(&raw_start_key, inner_key_off);
            let inner_end_key = InnerKey::from_outer_end_key(&raw_end_key, inner_key_off);
            let group_ssts = get_ssts_in_range(&sst_metas, inner_start_key, inner_end_key);
            assert!(
                !group_ssts.is_empty(),
                "raw start {:?}, raw end {:?}, inner start {:?}, inner end {:?}, ssts {:?}",
                raw_start_key,
                raw_end_key,
                inner_start_key,
                inner_end_key,
                sst_metas
            );
            self.ingest_group(group_ssts)?;
        }
        self.scheduler.set_finished(dup_entries);
        info!("{} finished ingest", self.task_id);
        checkpoint_store_guard
            .flush_check_point_ctx_with_state(LoadDataWorkerState::IngestedSst)?;
        Ok(())
    }

    fn is_ingest_error_retryable(err: &Error) -> bool {
        match err {
            Error::RegionNotFound(_)
            | Error::LeaderNotFound(_)
            | Error::RegionError(..)
            | Error::PdError(_)
            | Error::HyperError(_)
            | Error::RegionsIntegrityError(_) => true,
            Error::MultiErrors(errs) => errs.iter().all(Self::is_ingest_error_retryable),
            _ => false,
        }
    }

    fn ingest_group(&self, sst_metas: Vec<SstMeta>) -> Result<()> {
        let task_ctx = self.data_handler.get_task_ctx();
        let outer_key_prefix = task_ctx.outer_key_prefix.to_vec();
        let split_keys = gen_split_keys(
            &outer_key_prefix,
            &sst_metas,
            self.config.region_size,
            false,
        );
        if !split_keys.is_empty() {
            self.split_regions(&split_keys)?;
        }
        let outer_first_key = new_region_key(
            &outer_key_prefix,
            sst_metas.first().unwrap().smallest.as_slice(),
        );
        let outer_last_key = {
            let mut last_key = sst_metas.last().unwrap().biggest.clone();
            last_key.push(0);
            new_region_key(&outer_key_prefix, &last_key)
        };

        let mut success_ranges = MergeRanges::default(); // keys of `success_ranges` are encoded.
        let mut last_error: Option<Error> = None;
        for retry in 0..MAX_RETRY_TIMES {
            match self.ingest_group_to_range(
                &outer_key_prefix,
                &sst_metas,
                outer_first_key.clone(),
                outer_last_key.clone(),
                &mut success_ranges,
            ) {
                Ok(_) => {
                    debug_assert!(success_ranges.covered(&outer_first_key, &outer_last_key));
                    return Ok(());
                }
                Err(err) if Self::is_ingest_error_retryable(&err) => {
                    warn!(
                        "{} ingest_group_to_range failed {:?}, retry {}",
                        self.task_id, err, retry
                    );
                    last_error = Some(err);
                    std::thread::sleep(std::cmp::min(
                        MAX_SLEEP_DURATION,
                        2_u32.pow(retry as u32) * RETRY_SLEEP_DURATION,
                    ));
                }
                Err(err) => return Err(err),
            }
        }
        Err(last_error.unwrap())
    }

    fn ingest_group_to_range(
        &self,
        outer_key_prefix: &[u8],
        sst_metas: &[SstMeta],
        outer_first_key: Vec<u8>,
        outer_last_key: Vec<u8>,
        success_ranges: &mut MergeRanges,
    ) -> Result<()> {
        let mut regions = self.ctx.runtime.block_on(self.ctx.pd.scan_regions(
            outer_first_key.clone(),
            outer_last_key.clone(),
            usize::MAX,
        ))?;
        verify_regions_boundary(&outer_first_key, &outer_last_key, &regions)?;
        debug!("scanned regions {:?}", regions);
        if !success_ranges.is_empty() {
            regions.retain(|region| {
                !success_ranges
                    .covered(&region.get_region().start_key, &region.get_region().end_key)
            });
        }
        info!(
            "{} scanned and filtered regions {:?}",
            self.task_id, regions
        );

        let mut errors = vec![];
        let mut handle_ingest_res = |res: Result<metapb::Region>| match res {
            Ok(region) => {
                let success_start = max(region.get_start_key(), outer_first_key.as_slice());
                let success_end = min(region.get_end_key(), outer_last_key.as_slice());
                success_ranges.insert(success_start.to_vec(), success_end.to_vec());
                self.scheduler.add_ingested_regions();
            }
            Err(err) => errors.push(err),
        };

        let (tx, rx) = tikv_util::mpsc::unbounded();
        let mut msg_cnt = 0;
        let task_ctx = self.data_handler.get_task_ctx();
        for mut pd_region in regions {
            let region = pd_region.get_region();
            let cs = build_ingest_files(
                outer_key_prefix.len(),
                region,
                sst_metas,
                task_ctx.commit_ts,
            );
            if cs.get_ingest_files().get_table_creates().is_empty() {
                continue;
            }
            if self.scheduler.is_canceled() {
                return Err(Error::Canceled);
            }
            let pd_cli = self.ctx.pd.clone();
            let task_id = self.task_id.clone();
            let tx = tx.clone();
            self.ctx.runtime.spawn(async move {
                let region = pd_region.take_region();
                let leader = pd_region.take_leader();
                info!(
                    "{} ingest_group_to_range: region: {:?}, leader: {:?}, cs: {:?}",
                    task_id, region, leader, cs
                );
                let res = ingest_files_to_leader(pd_cli, cs, &region, leader).await;
                let _ = tx.send(res.map(|_| region));
            });
            if msg_cnt < INGEST_CONCURRENCY {
                msg_cnt += 1;
            } else {
                handle_ingest_res(rx.recv().unwrap());
            }
        }
        for _ in 0..msg_cnt {
            handle_ingest_res(rx.recv().unwrap());
        }

        if !errors.is_empty() {
            return Err(Error::MultiErrors(errors));
        }
        Ok(())
    }

    fn init_task_dir(&mut self) {
        if !self.task_dir.is_dir() {
            if let Err(err) = fs::create_dir(&self.task_dir) {
                self.scheduler.cancel(format!("{:?}", err))
            }
        } else {
            if !self.config.enable_checkpoint {
                return;
            }

            let checkpoint_store = self.checkpoint_store.clone();
            let mut checkpoint_store_guard = checkpoint_store.lock().unwrap();
            if checkpoint_store_guard.check_point_ctx.get_is_recover()
                && !checkpoint_store_guard.check_point_ctx.canceled
            {
                info!("{} [checkpoint] recover data handler", self.task_id);
                if let Err(err) = self
                    .data_handler
                    .recover_from_checkpoint(&mut checkpoint_store_guard)
                {
                    self.scheduler.cancel(format!("{:?}", err))
                }
            }
        }
    }

    fn remove_local_files(&self) {
        self.checkpoint_store
            .lock()
            .unwrap()
            .clean_check_point_data();

        if let Err(err) = fs::remove_dir_all(&self.task_dir) {
            error!("failed to remove task {}, {:?}", self.task_id, err);
        } else {
            info!("removed local files for task {}", self.task_id);
        }
    }
}

async fn ingest_files_to_leader(
    pd: Arc<dyn PdClient>,
    cs: kvenginepb::ChangeSet,
    region: &metapb::Region,
    mut leader: metapb::Peer,
) -> Result<()> {
    let security_mgr = pd.get_security_mgr();
    let http_client = security_mgr.http_client(hyper::Client::builder())?;
    // Loop for retry on "not leader".
    loop {
        let store = get_leader_store(
            pd.clone() as Arc<dyn PdClient>,
            region.get_id(),
            Some(&leader),
        )
        .await?;
        let uri = security_mgr.build_uri(format!(
            "{}/ingest_files?cluster_id={}",
            &store.status_address,
            pd.get_cluster_id().unwrap()
        ))?;
        let body = cs.write_to_bytes().unwrap();
        let req = Request::post(uri).body(Body::from(body))?;
        let resp = http_client.request(req).await?;
        if !resp.status().is_success() {
            let body = hyper::body::to_bytes(resp.into_body()).await?;
            let mut errpb = kvproto::errorpb::Error::new();
            errpb.merge_from_bytes(&body).unwrap();
            let tag = ShardTag::new(
                store.get_id(),
                IdVer::new(region.get_id(), region.get_region_epoch().get_version()),
            );
            warn!("{} ingest_files_to_leader failed {:?}", tag, errpb);
            if errpb.has_not_leader() {
                leader = errpb.mut_not_leader().take_leader();
                if leader.store_id == 0 {
                    return Err(Error::LeaderNotFound(region.get_id()));
                }
                continue;
            } else if errpb
                .get_message()
                .starts_with(rfstore::errors::INGEST_OVERLAP_ERROR_TAG)
            {
                return Err(Error::IngestOverlap(errpb.take_message()));
            } else {
                return Err(Error::RegionError(region.get_id(), errpb));
            }
        }
        return Ok(());
    }
}

pub fn set_inner_key_off_and_encryption_key(
    ctx: &LoadDataContext,
    task_ctx: &mut TaskContext,
    first_key: Bytes,
) -> Result<()> {
    if task_ctx.inner_key_off.is_none() {
        let shard_meta = ctx.runtime.block_on(get_shard_meta(
            ctx.pd.clone(),
            first_key.chunk(),
            GET_SHARD_META_TIMEOUT,
        ))?;
        let snapshot = shard_meta.get_snapshot();
        task_ctx.inner_key_off = Some(snapshot.inner_key_off as usize);
        task_ctx.outer_key_prefix = first_key.slice(..snapshot.inner_key_off as usize).to_vec();
        task_ctx.encryption_key = get_shard_property(ENCRYPTION_KEY, snapshot.get_properties())
            .map(|exported_key| {
                ctx.master_key
                    .decrypt_encryption_key(&exported_key)
                    .unwrap()
            });
    }
    Ok(())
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
            return Err(Error::Other(box_err!(
                "get_shard_meta failed, key: {:?}",
                shard_raw_key
            )));
        }
        if retry > 0 {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        retry += 1;

        let region_res = pd.get_region_async(&encoded_key).await;
        if region_res.is_err() {
            error!(
                "get_shard_meta: get region error: {:?}, key: {:?}",
                region_res.unwrap_err(),
                encoded_key
            );
            continue;
        }
        let shard_id = region_res.unwrap().get_id();

        let store_res = get_leader_store(pd.clone() as Arc<dyn PdClient>, shard_id, None).await;
        if store_res.is_err() {
            error!(
                "get_shard_meta: get leader error: {:?}, key: {:?}, shard_id: {}",
                store_res.unwrap_err(),
                shard_raw_key,
                shard_id
            );
            continue;
        }
        let store = store_res.unwrap();
        let uri = security_mgr.build_uri(format!(
            "{}/kvengine/meta/{}",
            &store.status_address, shard_id
        ))?;
        let req = Request::get(uri).body(Body::from(""))?;
        match http_client.request(req).await {
            Ok(resp) => {
                if resp.status().is_success() {
                    let body = hyper::body::to_bytes(resp.into_body()).await?;
                    let mut cs = kvenginepb::ChangeSet::default();
                    cs.merge_from_bytes(&body)?;
                    if cs.shard_id == 0 {
                        continue;
                    }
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

#[allow(clippy::unnecessary_unwrap)]
async fn get_leader_store(
    pd: Arc<dyn PdClient>,
    region_id: u64,
    leader: Option<&metapb::Peer>,
) -> Result<metapb::Store> {
    let store_id = if leader.is_none() || leader.unwrap().store_id == 0 {
        let res = pd.get_region_leader_by_id(region_id).await?;
        if res.is_none() {
            return Err(Error::RegionNotFound(region_id));
        }
        let (_, leader) = res.unwrap();
        if leader.store_id == 0 {
            return Err(Error::LeaderNotFound(region_id));
        }
        leader.store_id
    } else {
        leader.unwrap().store_id
    };
    Ok(pd.get_store_async(store_id).await?)
}

fn build_ingest_files(
    inner_key_off: usize,
    region: &metapb::Region,
    sst_metas: &[SstMeta],
    commit_ts: u64,
) -> kvenginepb::ChangeSet {
    let raw_start_key = raw_start_key(region);
    let inner_start_key = &raw_start_key[inner_key_off..];
    let raw_end_key = raw_end_key(region);
    let inner_end_key = &raw_end_key[inner_key_off..];
    let mut cs = kvenginepb::ChangeSet::default();
    cs.set_shard_id(region.get_id());
    cs.set_shard_ver(region.get_region_epoch().get_version());
    let ingest_files = cs.mut_ingest_files();
    ingest_files.set_max_ts(commit_ts);
    // Don't set INGEST_ID_KEY property to indicate that it's from load data.
    let table_creates = ingest_files.mut_table_creates();
    for sst_meta in sst_metas {
        if sst_meta.biggest.as_slice() < inner_start_key {
            continue;
        }
        if !inner_end_key.is_empty() && sst_meta.smallest.as_slice() >= inner_end_key {
            break;
        }
        let mut table_create = kvenginepb::TableCreate::new();
        table_create.set_id(sst_meta.id);
        table_create.set_cf(WRITE_CF as i32);
        table_create.set_level(WRITE_CF_BOTTOM_LEVEL);
        table_create.set_smallest(sst_meta.smallest.clone());
        table_create.set_biggest(sst_meta.biggest.clone());
        table_creates.push(table_create);
    }
    cs
}

fn gen_split_keys(
    outer_key_prefix: &[u8],
    ssts: &[SstMeta],
    split_size: usize,
    include_bound: bool,
) -> Vec<Vec<u8>> {
    let mut keys = vec![];
    if include_bound {
        keys.push(new_region_key(
            outer_key_prefix,
            ssts.first().unwrap().smallest.as_slice(),
        ));
    }
    let mut size = 0;
    for sst in ssts {
        if size > split_size {
            keys.push(new_region_key(outer_key_prefix, sst.smallest.as_slice()));
            size = 0;
        }
        size += sst.size;
    }
    if include_bound {
        // split at last key so the last region will not be split by other concurrent
        // load_data and get epoch not match error.
        let mut last_key = ssts.last().unwrap().biggest.to_vec();
        last_key.push(0);
        keys.push(new_region_key(outer_key_prefix, last_key.as_slice()));
    }
    keys
}

fn new_region_key(outer_key_prefix: &[u8], raw_key: &[u8]) -> Vec<u8> {
    let mut key = outer_key_prefix.to_vec();
    key.extend_from_slice(raw_key);
    encode_bytes(&key)
}

fn get_ssts_in_range(ssts: &[SstMeta], start: InnerKey<'_>, end: InnerKey<'_>) -> Vec<SstMeta> {
    let position = ssts
        .binary_search_by(|sst| sst.smallest.as_slice().cmp(start.deref()))
        .unwrap();
    let mut matched = vec![];
    for i in position..ssts.len() {
        let sst = &ssts[i];
        if !end.is_empty() && sst.smallest.as_slice() >= end.deref() {
            break;
        }
        matched.push(sst.clone())
    }
    matched
}

pub fn get_common_prefix(k1: &[u8], k2: &[u8]) -> Vec<u8> {
    let len = std::cmp::min(k1.len(), k2.len());
    let mut offset = len;
    for i in 0..len {
        if k1[i] != k2[i] {
            offset = i;
            break;
        }
    }
    k1[..offset].to_vec()
}

fn verify_regions_boundary(
    start_key: &[u8],
    end_key: &[u8],
    regions: &[pdpb::Region],
) -> Result<()> {
    if regions.is_empty() {
        return Err(box_err!("no region"));
    }

    let first_region = regions.first().unwrap();
    let last_region = regions.last().unwrap();
    if first_region.get_region().get_start_key() > start_key {
        return Err(Error::RegionsIntegrityError(format!(
            "unexpected start key of first region: {:?}, start_key: {:?}",
            first_region, start_key
        )));
    } else if last_region.get_region().get_end_key() < end_key {
        return Err(Error::RegionsIntegrityError(format!(
            "unexpected end key of last region: {:?}, end_key: {:?}",
            last_region, end_key
        )));
    }

    for region in regions.windows(2) {
        if region[0].get_region().get_end_key() != region[1].get_region().get_start_key() {
            return Err(Error::RegionsIntegrityError(format!(
                "region boundary not match: {:?}, {:?}",
                region[0], region[1]
            )));
        }
    }

    Ok(())
}

pub fn get_batch_tso(pd: Arc<dyn PdClient>) -> Result<Vec<u64>> {
    let start = Instant::now();
    let count = 64;
    loop {
        match futures::executor::block_on(pd.batch_get_tso(count as u32)) {
            Ok(ts) => {
                let last = ts.into_inner();
                let first = last - count as u64 + 1;
                let batch_tso = (first..=last).rev().collect();
                return Ok(batch_tso);
            }
            Err(err) => {
                error!("failed to allocate file id from PD {:?}", err);
                std::thread::sleep(Duration::from_secs(1));
                if start.saturating_elapsed() > ALLOCATE_ID_TIMEOUT {
                    return Err(Error::PdError(err));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_verify_regions_boundary() {
        let make_key = |key: u64| -> Vec<u8> { format!("k{:02}", key).into_bytes() };
        let make_region = |start: u64, end: u64| -> pdpb::Region {
            let mut region = metapb::Region::default();
            region.set_start_key(make_key(start));
            region.set_end_key(make_key(end));

            let mut pd_region = pdpb::Region::default();
            pd_region.set_region(region);
            pd_region
        };

        let regions1 = vec![
            make_region(1, 2),
            make_region(2, 4),
            make_region(4, 6),
            make_region(6, 10),
            make_region(10, 14),
        ];
        let regions2 = vec![make_region(1, 2), make_region(4, 6)];

        let cases = vec![
            (&regions1, 1, 14, true), // start, end, expect_is_ok
            (&regions1, 1, 2, true),
            (&regions1, 0, 2, false),
            (&regions1, 2, 15, false),
            (&regions2, 1, 6, false),
        ];
        for (idx, (regions, start, end, expect_is_ok)) in cases.into_iter().enumerate() {
            let res = verify_regions_boundary(&make_key(start), &make_key(end), regions);
            assert_eq!(res.is_ok(), expect_is_ok, "case {}: {:?}", idx, res);
        }
    }

    #[test]
    fn test_get_common_prefix() {
        let keys = vec![
            vec![b't', 128, 0, 0, 0, 0, 0, 0, 1, b'_', 1],
            vec![b't', 128, 0, 0, 0, 0, 0, 0, 1, b'_', 2],
            vec![b't', 128, 0, 0, 0, 0, 0, 0, 1, b'_', 3],
        ];
        let mut key_comm_prefix = keys[0].clone();

        for key in keys.iter() {
            key_comm_prefix = get_common_prefix(&key_comm_prefix, key);
        }

        let target_key_comm_prefix = vec![b't', 128, 0, 0, 0, 0, 0, 0, 1, b'_'];
        assert_eq!(key_comm_prefix, target_key_comm_prefix);
    }
}
