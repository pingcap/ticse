// Copyright 2023 PingCAP, Inc.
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
    collections::HashMap,
    fs,
    fs::OpenOptions,
    io::Write,
    mem,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;
use chrono::Utc;
use dashmap::DashMap;
use serde_derive::{Deserialize, Serialize};
use tikv_client::Value;
use tikv_util::{debug, error, info};

use crate::{
    Error,
    kv::{DuplicateEntry, SstMeta},
    metrics::{LOAD_DATA_TASK_STATE, set_running_tasks_gauge},
    task::{
        LoadDataKvStatistics, LoadTaskMsg, LoadTaskScheduler, LoadTaskStates, SenderKvStatistics,
        TaskContext,
    },
};

pub type Result<T> = std::result::Result<T, Error>;
pub const CHECKPOINT_WORKER_PREFIX: &str = "LOAD_DATA_CHECK_POINT_";
pub const CHECKPOINT_TMP_FILE_SUFFIX: &str = ".tmp";

pub const CANCELLED_TASK_EXPIRE_SEC: i64 = 60 * 60; // 1h
pub const FINISHED_TASK_EXPIRE_SEC: i64 = 3 * 60; // 3m
pub const IDLE_TASK_EXPIRE_SEC: i64 = 3 * 60 * 60; // 3h
pub const CLEANUP_INTERVAL_SEC: u64 = 15; // 15s

lazy_static::lazy_static! {
    static ref FILE_LOCK: Mutex<()> = Mutex::new(());
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, PartialOrd, Eq, Ord)]
pub enum LoadDataWorkerState {
    #[default]
    InitTask = 0,
    AddingChunks = 20,
    BuildingSst = 60,
    IngestingSst = 90,
    IngestedSst = 100,
}

impl LoadDataWorkerState {
    pub fn transition(&mut self, new_state: LoadDataWorkerState) -> bool {
        if !self.check_state(new_state) {
            return false;
        }

        *self = new_state;
        true
    }

    pub fn check_state(&self, new_state: LoadDataWorkerState) -> bool {
        if *self == new_state {
            return true;
        }

        match self {
            LoadDataWorkerState::InitTask => {
                if new_state == LoadDataWorkerState::AddingChunks
                    || new_state == LoadDataWorkerState::BuildingSst
                {
                    return true;
                }
            }
            LoadDataWorkerState::AddingChunks => {
                if new_state == LoadDataWorkerState::BuildingSst {
                    return true;
                }
            }
            LoadDataWorkerState::BuildingSst => {
                if new_state == LoadDataWorkerState::IngestingSst
                    || new_state == LoadDataWorkerState::IngestedSst
                {
                    return true;
                }
            }
            LoadDataWorkerState::IngestingSst => {
                if new_state == LoadDataWorkerState::IngestedSst {
                    return true;
                }
            }
            LoadDataWorkerState::IngestedSst => {
                if new_state == LoadDataWorkerState::IngestedSst {
                    return true;
                }
            }
        }
        false
    }

    pub(crate) fn as_str(&self) -> &str {
        match *self {
            LoadDataWorkerState::InitTask => "InitTask",
            LoadDataWorkerState::AddingChunks => "AddingChunks",
            LoadDataWorkerState::BuildingSst => "BuildingSst",
            LoadDataWorkerState::IngestingSst => "IngestingSst",
            LoadDataWorkerState::IngestedSst => "IngestedSst",
        }
    }
}

#[derive(Clone, Serialize, Deserialize, Debug, Default, PartialEq)]
#[serde(default)]
pub struct FileMeta {
    pub file_path: PathBuf,
    pub kv_count: usize,
    pub kv_size: usize,
    pub first_key: Vec<u8>,
    pub last_key: Vec<u8>,
}

#[derive(Clone, Serialize, Deserialize, Debug, Default)]
#[serde(default)]
pub struct KvPairsWorkerCtx {
    pub key_comm_prefix: Vec<u8>,
    pub flushed_chunk_ids: HashMap<u64, u64>,
    pub l0_file_metas: Vec<FileMeta>,
    pub l1_file_metas: Vec<FileMeta>,
    pub duplicated_entries: Vec<DuplicateEntry>,
    /// Cumulative raw KV counts at `flushed_chunk_ids`; absent for legacy
    /// inputs.
    pub received_kvs: Option<HashMap<u64, usize>>,
    /// KVs actually discarded while producing the checkpointed L1 output.
    pub sort_dropped_kvs: Option<usize>,
}

#[derive(Clone, Serialize, Deserialize, Debug, Default)]
#[serde(default)]
pub struct BuildingWorkerCtx {
    pub sst_metas: Vec<SstMeta>,
    pub duplicated_entries: Vec<DuplicateEntry>,
    pub ingested: bool,
    /// KVs actually discarded by the final merge that produced `sst_metas`.
    pub build_dropped_kvs: Option<usize>,
}

#[derive(Clone, Serialize, Deserialize, Debug, Default)]
#[serde(default)]
pub struct LoadDataCheckpointCtx {
    // TaskContext
    pub task_id: String,
    start_ts: u64,
    commit_ts: u64,
    first_key: Bytes,

    // KVPairsWorker & BuildingWorker
    kvpairs_workers_ctx: HashMap<u64 /* worker_id */, KvPairsWorkerCtx>,
    building_workers_ctx: HashMap<u64 /* worker_id */, BuildingWorkerCtx>,

    // Fixed at task creation. Legacy checkpoints must not acquire partial counts
    // after an upgrade and expose them as complete input statistics.
    kv_statistics_version: u32,

    // common
    compression: u8,
    state: LoadDataWorkerState,
    duplicated_entries: Vec<DuplicateEntry>,
    is_recover: bool,
    pub canceled: bool,
    pub error: String,
}

impl LoadDataCheckpointCtx {
    pub fn new(task_ctx: TaskContext) -> Self {
        let now = Utc::now();
        let millis = now.timestamp_millis();
        LOAD_DATA_TASK_STATE
            .with_label_values(&[&task_ctx.task_id, LoadDataWorkerState::InitTask.as_str()])
            .set(millis as f64);

        Self {
            task_id: task_ctx.clone().task_id,
            start_ts: task_ctx.start_ts,
            commit_ts: task_ctx.commit_ts,
            compression: 0,
            state: LoadDataWorkerState::InitTask,
            duplicated_entries: vec![],
            is_recover: false,
            first_key: Default::default(),
            canceled: false,
            error: "".to_string(),
            kvpairs_workers_ctx: HashMap::default(),
            building_workers_ctx: HashMap::default(),
            kv_statistics_version: 1,
        }
    }

    pub fn get_first_key(&self) -> Bytes {
        self.first_key.clone()
    }

    pub fn get_compression(&self) -> u8 {
        self.compression
    }

    pub fn get_state(&self) -> LoadDataWorkerState {
        self.state
    }

    pub fn get_duplicated_entries(&self) -> Vec<DuplicateEntry> {
        self.duplicated_entries.clone()
    }

    pub fn get_is_recover(&self) -> bool {
        self.is_recover
    }

    pub fn set_is_recover(&mut self, is_recover: bool) {
        self.is_recover = is_recover;
    }

    pub fn get_commit_ts(&self) -> u64 {
        self.commit_ts
    }

    pub fn get_start_ts(&self) -> u64 {
        self.start_ts
    }

    pub fn get_task_id(&self) -> String {
        self.task_id.clone()
    }

    pub fn get_kvpairs_worker_ctx(&mut self, worker_id: u64) -> &KvPairsWorkerCtx {
        let enabled = self.kv_statistics_enabled();
        self.kvpairs_workers_ctx
            .entry(worker_id)
            .or_insert_with(|| KvPairsWorkerCtx {
                received_kvs: enabled.then(HashMap::new),
                ..Default::default()
            })
    }

    pub fn get_building_worker_ctx(&mut self, worker_id: u64) -> &BuildingWorkerCtx {
        self.building_workers_ctx.entry(worker_id).or_default()
    }

    /// Whether this task was created with input and deduplication statistics.
    pub fn kv_statistics_enabled(&self) -> bool {
        self.kv_statistics_version == 1
    }

    /// Returns a snapshot without creating missing worker or sender records.
    pub fn kv_statistics(&self) -> LoadDataKvStatistics {
        let mut senders = HashMap::new();
        let mut sort_dropped_kvs = HashMap::new();
        for (&worker_id, worker) in &self.kvpairs_workers_ctx {
            for (&writer_id, &flushed_chunk_id) in &worker.flushed_chunk_ids {
                let received_kvs = worker.received_kvs.as_ref().and_then(|counts| {
                    counts
                        .get(&writer_id)
                        .copied()
                        .or_else(|| (flushed_chunk_id == 0).then_some(0))
                });
                senders.insert(
                    writer_id,
                    SenderKvStatistics {
                        flushed_chunk_id,
                        received_kvs,
                    },
                );
            }
            sort_dropped_kvs.insert(worker_id, worker.sort_dropped_kvs);
        }
        LoadDataKvStatistics {
            version: self.kv_statistics_version,
            senders,
            sort_dropped_kvs,
            build_dropped_kvs: self
                .building_workers_ctx
                .iter()
                .map(|(&id, worker)| (id, worker.build_dropped_kvs))
                .collect(),
        }
    }
}

pub struct LocalFileCheckpointStorage {
    data_path: PathBuf,
    file_name: String,
    pub checkpoint_ctx: LoadDataCheckpointCtx,
}

impl LocalFileCheckpointStorage {
    pub fn get_file_name_by_taskid(task_id: String) -> String {
        CHECKPOINT_WORKER_PREFIX.to_string() + &task_id
    }
    pub fn new(checkpoint_ctx: LoadDataCheckpointCtx, data_path: PathBuf) -> Result<Self> {
        let file_name =
            LocalFileCheckpointStorage::get_file_name_by_taskid(checkpoint_ctx.clone().task_id);

        Ok(Self {
            data_path,
            file_name,
            checkpoint_ctx,
        })
    }

    fn checkpoint_ctx_to_binary(&self) -> Vec<u8> {
        let res = serde_json::to_string(&self.checkpoint_ctx.clone()).unwrap();
        res.as_bytes().to_owned()
    }

    pub fn binary_to_checkpoint(json_str: &str) -> LoadDataCheckpointCtx {
        serde_json::from_str(json_str).unwrap()
    }

    fn write_atomic_file(&mut self, content: &[u8]) -> Result<()> {
        // Get mutex lock.
        let _lock = FILE_LOCK.lock();

        let tmp_file_path = self.file_name.clone() + CHECKPOINT_TMP_FILE_SUFFIX;
        let tmp_file = self.data_path.join(tmp_file_path);

        let mut file = OpenOptions::new()
            .write(true)
            .truncate(true)
            .create(true)
            .open(&tmp_file)?;
        file.write_all(content)?;
        file.flush()?;

        fs::rename(tmp_file, self.get_file_path())?;
        Ok(())
    }

    pub fn clean_checkpoint_data(&self) {
        let task_id = &self.checkpoint_ctx.task_id;
        let file_path = self.get_file_path();
        info!("{} remove checkpoint data :{:?}", task_id, file_path);
        if let Err(err) = fs::remove_file(file_path) {
            if err.kind() != std::io::ErrorKind::NotFound {
                error!("{} failed to delete checkpoint file: {}", task_id, err);
            }
        }
    }

    pub fn update_cancel_and_errmsg(&mut self, canceled: bool, errmsg: String) -> Result<()> {
        self.checkpoint_ctx.canceled = canceled;
        self.checkpoint_ctx.error = errmsg;
        self.flush_checkpoint_ctx()
    }

    fn get_file_path(&self) -> PathBuf {
        self.data_path.join(self.file_name.clone())
    }

    pub fn read_file(path: PathBuf) -> String {
        fs::read_to_string(path).unwrap()
    }

    fn transition(&mut self, new_state: LoadDataWorkerState) -> bool {
        let old_state = self.checkpoint_ctx.state;
        let is_succ = self.checkpoint_ctx.state.transition(new_state);
        if old_state != new_state {
            let now = Utc::now();
            let millis = now.timestamp_millis();
            LOAD_DATA_TASK_STATE
                .with_label_values(&[&self.checkpoint_ctx.task_id, new_state.as_str()])
                .set(millis as f64);
        }
        if !is_succ {
            error!(
                "{} [checkpoint] transition try check state failed, from {:?} to {:?}",
                self.checkpoint_ctx.task_id, old_state, new_state
            );
        } else {
            info!(
                "{} [checkpoint] transition try check state succeed, from {:?} to {:?}",
                self.checkpoint_ctx.task_id, old_state, new_state
            );
        }
        is_succ
    }

    /// Persists the build boundary and known zero sort counts for unused
    /// workers.
    pub fn update_build_msg(&mut self, compression_type: u8) -> Result<()> {
        let previous_compression = self.checkpoint_ctx.compression;
        let previous_state = self.checkpoint_ctx.state;
        let mut empty_workers = vec![];
        if self.checkpoint_ctx.kv_statistics_enabled() {
            // Workers with no persisted input never receive a sort request. Save
            // their known zero with the build boundary, including an empty task.
            for (&id, worker) in &mut self.checkpoint_ctx.kvpairs_workers_ctx {
                if worker.received_kvs.as_ref().is_some_and(HashMap::is_empty)
                    && worker.flushed_chunk_ids.values().all(|&id| id == 0)
                    && worker.l0_file_metas.is_empty()
                    && worker.l1_file_metas.is_empty()
                    && worker.sort_dropped_kvs.is_none()
                {
                    worker.sort_dropped_kvs = Some(0);
                    empty_workers.push(id);
                }
            }
        }
        self.checkpoint_ctx.compression = compression_type;
        if let Err(err) = self.flush_checkpoint_ctx_with_state(LoadDataWorkerState::BuildingSst) {
            self.checkpoint_ctx.compression = previous_compression;
            self.checkpoint_ctx.state = previous_state;
            for id in empty_workers {
                self.checkpoint_ctx
                    .kvpairs_workers_ctx
                    .get_mut(&id)
                    .unwrap()
                    .sort_dropped_kvs = None;
            }
            return Err(err);
        }
        Ok(())
    }

    pub fn get_state(&self) -> LoadDataWorkerState {
        self.checkpoint_ctx.get_state()
    }

    pub fn flush_checkpoint_ctx_with_state(
        &mut self,
        new_state: LoadDataWorkerState,
    ) -> Result<()> {
        let is_succ = self.transition(new_state);

        if !is_succ {
            return Err(Error::CheckError("transition state err".to_string()));
        }
        self.checkpoint_ctx.state = new_state;
        self.flush_checkpoint_ctx()?;
        Ok(())
    }

    pub fn flush_checkpoint_ctx(&mut self) -> Result<()> {
        let value: Value = self.checkpoint_ctx_to_binary().to_vec();
        self.write_atomic_file(value.as_slice())?;
        Ok(())
    }

    pub fn load_checkpoint_ctx(&self) -> LoadDataCheckpointCtx {
        let file_data = LocalFileCheckpointStorage::read_file(self.get_file_path());
        let checkpoint = LocalFileCheckpointStorage::binary_to_checkpoint(file_data.as_str());
        debug!(
            "{} [checkpoint store] loaded checkpoint: {:?},",
            self.checkpoint_ctx.task_id, checkpoint
        );
        checkpoint
    }
}

// The following methods are used by KvPairsWorker & BuildingWorker.
impl LocalFileCheckpointStorage {
    pub fn get_is_recover(&self) -> bool {
        self.checkpoint_ctx.get_is_recover()
    }

    pub fn update_first_key(&mut self, first_key: Bytes) -> Result<()> {
        self.checkpoint_ctx.first_key = first_key;
        self.flush_checkpoint_ctx_with_state(LoadDataWorkerState::AddingChunks)
    }

    /// Commits received counts with the matching chunk watermarks and L0 files.
    pub fn update_l0_flushed_info(
        &mut self,
        worker_id: u64,
        handled_chunk_ids: HashMap<u64, u64>,
        received_kvs: Option<HashMap<u64, usize>>,
        mut l0_file_metas: Vec<FileMeta>,
        key_comm_prefix: Vec<u8>,
    ) -> Result<()> {
        let previous_state = self.checkpoint_ctx.state;
        let worker_ctx = self
            .checkpoint_ctx
            .kvpairs_workers_ctx
            .get_mut(&worker_id)
            .unwrap();
        let previous_chunks = mem::replace(&mut worker_ctx.flushed_chunk_ids, handled_chunk_ids);
        let previous_counts = mem::replace(&mut worker_ctx.received_kvs, received_kvs);
        let previous_prefix = mem::replace(&mut worker_ctx.key_comm_prefix, key_comm_prefix);
        let previous_file_count = worker_ctx.l0_file_metas.len();
        worker_ctx.l0_file_metas.append(&mut l0_file_metas);

        if let Err(err) = self.flush_checkpoint_ctx_with_state(LoadDataWorkerState::AddingChunks) {
            let worker = self
                .checkpoint_ctx
                .kvpairs_workers_ctx
                .get_mut(&worker_id)
                .unwrap();
            worker.flushed_chunk_ids = previous_chunks;
            worker.received_kvs = previous_counts;
            worker.key_comm_prefix = previous_prefix;
            worker.l0_file_metas.truncate(previous_file_count);
            self.checkpoint_ctx.state = previous_state;
            return Err(err);
        }
        Ok(())
    }

    /// Commits the actual deduplication count with its L1 output, including
    /// zero.
    pub fn update_l1_flushed_info(
        &mut self,
        worker_id: u64,
        l1_file_metas: Vec<FileMeta>,
        duplicated_entries: Vec<DuplicateEntry>,
        sort_dropped_kvs: Option<usize>,
    ) -> Result<()> {
        let previous_state = self.checkpoint_ctx.state;
        let worker_ctx = self
            .checkpoint_ctx
            .kvpairs_workers_ctx
            .get_mut(&worker_id)
            .unwrap();
        let previous_files = mem::replace(&mut worker_ctx.l1_file_metas, l1_file_metas);
        let previous_entries = mem::replace(&mut worker_ctx.duplicated_entries, duplicated_entries);
        let previous_count = mem::replace(&mut worker_ctx.sort_dropped_kvs, sort_dropped_kvs);

        if let Err(err) = self.flush_checkpoint_ctx_with_state(LoadDataWorkerState::BuildingSst) {
            let worker = self
                .checkpoint_ctx
                .kvpairs_workers_ctx
                .get_mut(&worker_id)
                .unwrap();
            worker.l1_file_metas = previous_files;
            worker.duplicated_entries = previous_entries;
            worker.sort_dropped_kvs = previous_count;
            self.checkpoint_ctx.state = previous_state;
            return Err(err);
        }
        Ok(())
    }

    /// Commits the final merge's deduplication count with its SST output.
    pub fn update_sst_metas(
        &mut self,
        worker_id: u64,
        sst_metas: Vec<SstMeta>,
        duplicated_entries: Vec<DuplicateEntry>,
        build_dropped_kvs: Option<usize>,
    ) -> Result<()> {
        let previous_state = self.checkpoint_ctx.state;
        let worker_ctx = self
            .checkpoint_ctx
            .building_workers_ctx
            .get_mut(&worker_id)
            .unwrap();

        let previous_files = mem::replace(&mut worker_ctx.sst_metas, sst_metas);
        let previous_entries = mem::replace(&mut worker_ctx.duplicated_entries, duplicated_entries);
        let previous_count = mem::replace(&mut worker_ctx.build_dropped_kvs, build_dropped_kvs);
        if let Err(err) = self.flush_checkpoint_ctx_with_state(LoadDataWorkerState::BuildingSst) {
            let worker = self
                .checkpoint_ctx
                .building_workers_ctx
                .get_mut(&worker_id)
                .unwrap();
            worker.sst_metas = previous_files;
            worker.duplicated_entries = previous_entries;
            worker.build_dropped_kvs = previous_count;
            self.checkpoint_ctx.state = previous_state;
            return Err(err);
        }
        Ok(())
    }

    pub fn set_worker_ingested(&mut self, worker_id: u64) -> Result<()> {
        let worker_ctx = self
            .checkpoint_ctx
            .building_workers_ctx
            .get_mut(&worker_id)
            .unwrap();
        worker_ctx.ingested = true;
        self.flush_checkpoint_ctx_with_state(LoadDataWorkerState::IngestingSst)
    }

    /// Commits task completion and known zero counts for unused builders with
    /// no previously checkpointed output.
    pub fn set_ingested(
        &mut self,
        duplicated_entries: Vec<DuplicateEntry>,
        unused_building_workers: &[u64],
    ) -> Result<()> {
        let previous_state = self.checkpoint_ctx.state;
        let previous_entries = mem::replace(
            &mut self.checkpoint_ctx.duplicated_entries,
            duplicated_entries,
        );
        let mut empty_workers = vec![];
        if self.checkpoint_ctx.kv_statistics_enabled() {
            for worker_id in unused_building_workers {
                let worker = self
                    .checkpoint_ctx
                    .building_workers_ctx
                    .get_mut(worker_id)
                    .unwrap();
                if !worker.ingested
                    && worker.sst_metas.is_empty()
                    && worker.build_dropped_kvs.is_none()
                {
                    worker.build_dropped_kvs = Some(0);
                    empty_workers.push(*worker_id);
                }
            }
        }
        if let Err(err) = self.flush_checkpoint_ctx_with_state(LoadDataWorkerState::IngestedSst) {
            self.checkpoint_ctx.state = previous_state;
            self.checkpoint_ctx.duplicated_entries = previous_entries;
            for worker_id in empty_workers {
                self.checkpoint_ctx
                    .building_workers_ctx
                    .get_mut(&worker_id)
                    .unwrap()
                    .build_dropped_kvs = None;
            }
            return Err(err);
        }
        Ok(())
    }
}

struct TracingTaskState {
    updated_at: i64,
    canceled_at: i64,
    canceled: bool,
    flushed_files: usize,
    created_files: usize,
    ingested_regions: usize,
}

pub struct LoadDataCleanupWorker {
    running_tasks: Arc<DashMap<String, LoadTaskScheduler>>,
    tracing_task_states: HashMap<String, TracingTaskState>,
    cleanup_interval_secs: u64,
    cancelled_task_expire_secs: i64,
    finished_task_expire_secs: i64,
    idle_task_expire_secs: i64,
}

impl LoadDataCleanupWorker {
    pub fn new(
        running_tasks: Arc<DashMap<String, LoadTaskScheduler>>,
        cleanup_interval_secs: u64,
        cancelled_task_expire_secs: i64,
        finished_task_expire_secs: i64,
        idle_task_expire_secs: i64,
    ) -> Self {
        Self {
            running_tasks,
            tracing_task_states: HashMap::default(),
            cleanup_interval_secs,
            cancelled_task_expire_secs,
            finished_task_expire_secs,
            idle_task_expire_secs,
        }
    }

    pub fn run(&mut self) {
        let interval = Duration::from_secs(self.cleanup_interval_secs);
        info!("start to run cleanup worker");
        loop {
            let task_states: Vec<LoadTaskStates> = self
                .running_tasks
                .iter()
                .map(|x| {
                    x.check_task_thread_finished();
                    x.states.read().unwrap().clone()
                })
                .collect();

            let now_timestamp = chrono::Utc::now().timestamp();
            for task_state in task_states {
                let task_id = task_state.task_id;
                let tracing_task_state =
                    self.tracing_task_states
                        .entry(task_id.clone())
                        .or_insert(TracingTaskState {
                            updated_at: now_timestamp,
                            canceled_at: 0,
                            canceled: false,
                            flushed_files: 0,
                            created_files: 0,
                            ingested_regions: 0,
                        });

                if tracing_task_state.flushed_files != task_state.flushed_files
                    || tracing_task_state.created_files != task_state.created_files
                    || tracing_task_state.ingested_regions != task_state.ingested_regions
                {
                    tracing_task_state.flushed_files = task_state.flushed_files;
                    tracing_task_state.created_files = task_state.created_files;
                    tracing_task_state.ingested_regions = task_state.ingested_regions;
                    tracing_task_state.updated_at = now_timestamp;
                }

                if tracing_task_state.canceled != task_state.canceled {
                    tracing_task_state.canceled = task_state.canceled;
                    tracing_task_state.canceled_at = now_timestamp;
                }

                if tracing_task_state.canceled_at > 0 {
                    let duration = now_timestamp - tracing_task_state.canceled_at;
                    if (task_state.finished && duration > self.finished_task_expire_secs)
                        || duration > self.cancelled_task_expire_secs
                    {
                        let log_msg = if task_state.finished {
                            "finished"
                        } else {
                            "canceled"
                        };
                        info!("clean up {} task {}", log_msg, task_id);
                        if let Some((_, scheduler)) = self.running_tasks.remove(&task_id) {
                            scheduler.sender.send(LoadTaskMsg::Cleanup).unwrap();
                        }
                    }
                }

                if now_timestamp - tracing_task_state.updated_at > self.idle_task_expire_secs {
                    info!("clean up idle task {}", task_id,);
                    if let Some((_, scheduler)) = self.running_tasks.remove(&task_id) {
                        scheduler.cancel("gc by cleanup worker".to_string());
                        scheduler.sender.send(LoadTaskMsg::Cleanup).unwrap();
                    }
                }
            }

            let task_ids: Vec<String> = self
                .tracing_task_states
                .iter()
                .map(|x| x.0.clone())
                .collect();
            for task_id in &task_ids {
                if !self.running_tasks.contains_key(task_id) {
                    self.tracing_task_states.remove(task_id);
                }
            }
            set_running_tasks_gauge(self.running_tasks.len());
            std::thread::sleep(interval);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::RwLock;

    use tempfile::TempDir;
    use tikv_util::mpsc::Receiver;

    use super::*;

    #[test]
    fn test_local_file_store() {
        let task_id = "task_id_001".to_string();
        let state = LoadDataWorkerState::AddingChunks;
        let task_ctx = TaskContext {
            task_id: task_id.clone(),
            start_ts: 1_u64,
            commit_ts: 1_u64,
            inner_key_off: None,
            outer_key_prefix: vec![],
            encryption_key: None,
            keyspace_id: None,
        };
        let checkpoint_ctx = LoadDataCheckpointCtx::new(task_ctx);
        let checkpoint_dir = TempDir::new().unwrap();

        let mut store =
            LocalFileCheckpointStorage::new(checkpoint_ctx, checkpoint_dir.path().to_owned())
                .unwrap();
        store.flush_checkpoint_ctx_with_state(state).unwrap();
        let checkpoint_ctx = store.load_checkpoint_ctx();
        assert_eq!(task_id, checkpoint_ctx.task_id);
        assert_eq!(state, checkpoint_ctx.state);

        // add chunks
        // update_first_key
        let expect_first_key = Bytes::from_static(b"test_first_key");
        store.update_first_key(expect_first_key.clone()).unwrap();
        let checkpoint_ctx = store.load_checkpoint_ctx();
        assert_eq!(expect_first_key, checkpoint_ctx.first_key);

        let expect_is_recover = true;
        store.checkpoint_ctx.set_is_recover(true);
        store.flush_checkpoint_ctx().unwrap();
        let checkpoint_ctx = store.load_checkpoint_ctx();
        assert_eq!(expect_is_recover, checkpoint_ctx.is_recover);

        // update_l0_flushed_info
        let _ = store.checkpoint_ctx.get_kvpairs_worker_ctx(0);
        let mut handled_chunk_ids: HashMap<u64, u64> = HashMap::new();
        handled_chunk_ids.insert(1, 100);
        handled_chunk_ids.insert(2, 200);
        handled_chunk_ids.insert(3, 300);
        let l0_file_metas: Vec<FileMeta> = vec![
            FileMeta {
                file_path: PathBuf::from("/path/to/file1"),
                kv_count: 10,
                kv_size: 100,
                first_key: "test_first_key1".as_bytes().to_vec(),
                last_key: "test_last_key1".as_bytes().to_vec(),
            },
            FileMeta {
                file_path: PathBuf::from("/path/to/file2"),
                kv_count: 20,
                kv_size: 200,
                first_key: "test_first_key2".as_bytes().to_vec(),
                last_key: "test_last_key2".as_bytes().to_vec(),
            },
            FileMeta {
                file_path: PathBuf::from("/path/to/file3"),
                kv_count: 30,
                kv_size: 300,
                first_key: "test_first_key3".as_bytes().to_vec(),
                last_key: "test_last_key3".as_bytes().to_vec(),
            },
        ];
        let key_comm_prefix = "test_".as_bytes().to_vec();
        store
            .update_l0_flushed_info(
                0,
                handled_chunk_ids,
                Some(HashMap::from([(1, 10), (2, 20), (3, 30)])),
                l0_file_metas.clone(),
                key_comm_prefix.clone(),
            )
            .unwrap();
        let mut checkpoint_ctx = store.load_checkpoint_ctx();
        let worker_ctx = checkpoint_ctx.get_kvpairs_worker_ctx(0);
        assert_eq!(l0_file_metas, worker_ctx.l0_file_metas);
        assert_eq!(key_comm_prefix, worker_ctx.key_comm_prefix);

        // build sst
        // update_build_msg
        let compression_type = 1;
        store.update_build_msg(compression_type).unwrap();
        let checkpoint_ctx = store.load_checkpoint_ctx();
        assert_eq!(compression_type, checkpoint_ctx.compression);
        assert_eq!(LoadDataWorkerState::BuildingSst, checkpoint_ctx.get_state());

        // update_l1_flushed_info
        let l1_file_metas = l0_file_metas;
        let dup_entries = vec![DuplicateEntry {
            key: "test_duplicated_key".to_string(),
            values: vec![],
        }];
        store
            .update_l1_flushed_info(0, l1_file_metas.clone(), dup_entries.clone(), Some(0))
            .unwrap();
        let mut checkpoint_ctx = store.load_checkpoint_ctx();
        let worker_ctx = checkpoint_ctx.get_kvpairs_worker_ctx(0);
        assert_eq!(l1_file_metas, worker_ctx.l1_file_metas);
        assert_eq!(dup_entries, worker_ctx.duplicated_entries);

        // update_sst_meta
        let _ = store.checkpoint_ctx.get_building_worker_ctx(0);
        let sst_metas = vec![SstMeta {
            id: 1,
            smallest: vec![1, 2, 3],
            biggest: vec![4, 5, 6],
            size: 3,
            meta_offset: 0,
            uncompressed_size: 3,
            keys: 3,
        }];
        store
            .update_sst_metas(0, sst_metas.clone(), dup_entries.clone(), Some(0))
            .unwrap();
        let mut checkpoint_ctx = store.load_checkpoint_ctx();
        let worker_ctx = checkpoint_ctx.get_building_worker_ctx(0);
        assert_eq!(sst_metas, worker_ctx.sst_metas);
        assert_eq!(dup_entries, worker_ctx.duplicated_entries);

        // set_worker_ingested
        store.set_worker_ingested(0).unwrap();
        let mut checkpoint_ctx = store.load_checkpoint_ctx();
        let worker_ctx = checkpoint_ctx.get_building_worker_ctx(0);
        assert!(worker_ctx.ingested);

        // set_ingested
        store.set_ingested(dup_entries.clone(), &[]).unwrap();
        let checkpoint_ctx = store.load_checkpoint_ctx();
        assert_eq!(LoadDataWorkerState::IngestedSst, checkpoint_ctx.get_state());
        assert_eq!(dup_entries, checkpoint_ctx.get_duplicated_entries());
    }

    #[test]
    fn test_kv_statistics_checkpoint_failures_keep_committed_counts() {
        let dir = TempDir::new().unwrap();
        let mut checkpoint = LoadDataCheckpointCtx::new(TaskContext::default());
        checkpoint.get_kvpairs_worker_ctx(0);
        checkpoint.get_building_worker_ctx(0);
        let mut store = LocalFileCheckpointStorage::new(checkpoint, dir.path().to_owned()).unwrap();
        store.flush_checkpoint_ctx().unwrap();
        let tmp = dir
            .path()
            .join(store.file_name.clone() + CHECKPOINT_TMP_FILE_SUFFIX);
        let files = vec![FileMeta {
            kv_count: 2,
            ..Default::default()
        }];

        fs::create_dir(&tmp).unwrap();
        let before = store.checkpoint_ctx.kv_statistics();
        store
            .update_l0_flushed_info(
                0,
                HashMap::from([(7, 1)]),
                Some(HashMap::from([(7, 2)])),
                files.clone(),
                vec![],
            )
            .unwrap_err();
        assert_eq!(store.checkpoint_ctx.kv_statistics(), before);
        assert_eq!(store.load_checkpoint_ctx().kv_statistics(), before);
        assert!(
            store
                .checkpoint_ctx
                .get_kvpairs_worker_ctx(0)
                .l0_file_metas
                .is_empty()
        );
        assert_eq!(store.get_state(), LoadDataWorkerState::InitTask);
        fs::remove_dir(&tmp).unwrap();
        store
            .update_l0_flushed_info(
                0,
                HashMap::from([(7, 1)]),
                Some(HashMap::from([(7, 2)])),
                files.clone(),
                vec![],
            )
            .unwrap();

        fs::create_dir(&tmp).unwrap();
        let before = store.checkpoint_ctx.kv_statistics();
        store
            .update_l1_flushed_info(0, files.clone(), vec![], Some(1))
            .unwrap_err();
        assert_eq!(store.checkpoint_ctx.kv_statistics(), before);
        assert_eq!(store.load_checkpoint_ctx().kv_statistics(), before);
        assert!(
            store
                .checkpoint_ctx
                .get_kvpairs_worker_ctx(0)
                .l1_file_metas
                .is_empty()
        );
        assert_eq!(store.get_state(), LoadDataWorkerState::AddingChunks);
        fs::remove_dir(&tmp).unwrap();
        store
            .update_l1_flushed_info(0, files, vec![], Some(1))
            .unwrap();

        fs::create_dir(&tmp).unwrap();
        let before = store.checkpoint_ctx.kv_statistics();
        store
            .update_sst_metas(0, vec![SstMeta::default()], vec![], Some(0))
            .unwrap_err();
        assert_eq!(store.checkpoint_ctx.kv_statistics(), before);
        assert_eq!(store.load_checkpoint_ctx().kv_statistics(), before);
        assert!(
            store
                .checkpoint_ctx
                .get_building_worker_ctx(0)
                .sst_metas
                .is_empty()
        );
        fs::remove_dir(&tmp).unwrap();
        store
            .update_sst_metas(0, vec![SstMeta::default()], vec![], Some(0))
            .unwrap();
        let recovered = store.load_checkpoint_ctx().kv_statistics();
        assert_eq!(recovered.senders[&7].received_kvs, Some(2));
        assert_eq!(recovered.senders[&7].flushed_chunk_id, 1);
        assert_eq!(recovered.sort_dropped_kvs[&0], Some(1));
        assert_eq!(recovered.build_dropped_kvs[&0], Some(0));
    }

    #[test]
    fn test_build_boundary_records_zero_for_workers_without_persisted_input() {
        let dir = TempDir::new().unwrap();
        let mut checkpoint = LoadDataCheckpointCtx::new(TaskContext::default());
        checkpoint.get_kvpairs_worker_ctx(0);
        checkpoint
            .kvpairs_workers_ctx
            .insert(1, KvPairsWorkerCtx::default());
        checkpoint.kvpairs_workers_ctx.insert(
            2,
            KvPairsWorkerCtx {
                received_kvs: Some(HashMap::new()),
                flushed_chunk_ids: HashMap::from([(7, 1)]),
                ..Default::default()
            },
        );
        let mut store = LocalFileCheckpointStorage::new(checkpoint, dir.path().to_owned()).unwrap();
        store.flush_checkpoint_ctx().unwrap();
        let before = store.checkpoint_ctx.kv_statistics();
        let tmp = dir
            .path()
            .join(store.file_name.clone() + CHECKPOINT_TMP_FILE_SUFFIX);
        fs::create_dir(&tmp).unwrap();
        store.update_build_msg(0).unwrap_err();
        assert_eq!(store.checkpoint_ctx.kv_statistics(), before);
        fs::remove_dir(&tmp).unwrap();
        store.update_build_msg(0).unwrap();
        let counts = store.load_checkpoint_ctx().kv_statistics().sort_dropped_kvs;
        assert_eq!(counts[&0], Some(0));
        assert_eq!(counts[&1], None);
        assert_eq!(counts[&2], None);
    }

    #[test]
    fn test_completion_commits_unused_builder_counts_and_rolls_back_on_failure() {
        for version in [0, 1] {
            let dir = TempDir::new().unwrap();
            let mut checkpoint = LoadDataCheckpointCtx::new(TaskContext::default());
            checkpoint.kv_statistics_version = version;
            checkpoint.building_workers_ctx = HashMap::from([
                (
                    0,
                    BuildingWorkerCtx {
                        ingested: true,
                        build_dropped_kvs: (version == 1).then_some(3),
                        ..Default::default()
                    },
                ),
                (1, BuildingWorkerCtx::default()),
                (2, BuildingWorkerCtx::default()),
                (
                    3,
                    BuildingWorkerCtx {
                        sst_metas: vec![SstMeta::default()],
                        ..Default::default()
                    },
                ),
            ]);
            let mut store =
                LocalFileCheckpointStorage::new(checkpoint, dir.path().to_owned()).unwrap();
            store.update_build_msg(0).unwrap();
            let before = store.checkpoint_ctx.kv_statistics();
            let entries = vec![DuplicateEntry {
                key: "duplicate".to_owned(),
                values: vec![],
            }];

            // A failed completion must keep both memory and disk at the build boundary.
            let tmp = dir
                .path()
                .join(store.file_name.clone() + CHECKPOINT_TMP_FILE_SUFFIX);
            fs::create_dir(&tmp).unwrap();
            store.set_ingested(entries.clone(), &[1, 3]).unwrap_err();
            assert_eq!(store.get_state(), LoadDataWorkerState::BuildingSst);
            assert!(store.checkpoint_ctx.duplicated_entries.is_empty());
            assert_eq!(store.checkpoint_ctx.kv_statistics(), before);
            assert_eq!(store.load_checkpoint_ctx().kv_statistics(), before);

            // Only a new-mode, unused builder without prior output becomes known zero.
            fs::remove_dir(&tmp).unwrap();
            store.set_ingested(entries.clone(), &[1, 3]).unwrap();
            let recovered = store.load_checkpoint_ctx();
            assert_eq!(recovered.get_state(), LoadDataWorkerState::IngestedSst);
            assert_eq!(recovered.get_duplicated_entries(), entries);
            let stats = recovered.kv_statistics();
            assert_eq!(stats, store.checkpoint_ctx.kv_statistics());
            assert_eq!(stats.build_dropped_kvs[&0], (version == 1).then_some(3));
            assert_eq!(stats.build_dropped_kvs[&1], (version == 1).then_some(0));
            assert_eq!(stats.build_dropped_kvs[&2], None);
            assert_eq!(stats.build_dropped_kvs[&3], None);
        }
    }

    #[test]
    fn test_legacy_and_missing_kv_statistics_remain_unknown() {
        let mut legacy = LocalFileCheckpointStorage::binary_to_checkpoint(
            r#"{"kvpairs_workers_ctx":{"0":{"flushed_chunk_ids":{"7":1}}},
            "building_workers_ctx":{"0":{"ingested":true}}}"#,
        );
        assert!(!legacy.kv_statistics_enabled());
        assert_eq!(legacy.kv_statistics().senders[&7].received_kvs, None);
        assert_eq!(legacy.kv_statistics().sort_dropped_kvs[&0], None);
        assert_eq!(legacy.kv_statistics().build_dropped_kvs[&0], None);
        assert_eq!(legacy.get_kvpairs_worker_ctx(1).received_kvs, None);
        let roundtrip: LoadDataCheckpointCtx =
            serde_json::from_slice(&serde_json::to_vec(&legacy).unwrap()).unwrap();
        assert_eq!(roundtrip.kv_statistics(), legacy.kv_statistics());

        // Even a new-mode record with missing counts must not become known zero.
        let mut current = LoadDataCheckpointCtx::new(TaskContext::default());
        current.kvpairs_workers_ctx.insert(
            0,
            KvPairsWorkerCtx {
                flushed_chunk_ids: HashMap::from([(7, 1)]),
                ..Default::default()
            },
        );
        current.get_kvpairs_worker_ctx(0);
        assert_eq!(current.kv_statistics().senders[&7].received_kvs, None);
        let old_flush: crate::task::FlushResult =
            serde_json::from_str(r#"{"flushed-chunk-ids":{"7":1}}"#).unwrap();
        assert_eq!(old_flush.received_kvs, None);
    }

    #[test]
    fn test_load_data_worker_state() {
        let mut state = LoadDataWorkerState::InitTask;
        let is_succ = state.transition(LoadDataWorkerState::InitTask);
        assert_eq!(true, is_succ);

        let is_succ = state.transition(LoadDataWorkerState::AddingChunks);
        assert_eq!(true, is_succ);

        let is_succ = state.transition(LoadDataWorkerState::BuildingSst);
        assert_eq!(true, is_succ);

        let is_succ = state.transition(LoadDataWorkerState::IngestingSst);
        assert_eq!(true, is_succ);

        let is_succ = state.transition(LoadDataWorkerState::IngestedSst);
        assert_eq!(true, is_succ);

        let is_succ = state.transition(LoadDataWorkerState::IngestedSst);
        assert_eq!(true, is_succ);

        let is_succ = state.transition(LoadDataWorkerState::IngestingSst);
        assert_eq!(false, is_succ);
    }

    #[test]
    fn test_checkpoint_default() {
        let _ = LocalFileCheckpointStorage::binary_to_checkpoint("{}");
    }

    #[test]
    fn test_cleanup_worker() {
        let running_tasks: Arc<DashMap<String, LoadTaskScheduler>> = Arc::new(DashMap::new());
        let checkpoint_dir = TempDir::new().unwrap();
        let path = checkpoint_dir.path().to_owned();

        // canceled task
        let task_id = "task_id1".to_string();
        let (scheduler1, receiver1) = make_test_scheduler(task_id.clone(), path.clone());
        scheduler1.cancel("cancel for test".to_string());
        running_tasks.insert(task_id, scheduler1);

        // idle task
        let task_id = "task_id2".to_string();
        let (scheduler2, receiver2) = make_test_scheduler(task_id.clone(), path.clone());
        running_tasks.insert(task_id, scheduler2.clone());

        // normal task
        let task_id = "task_id3".to_string();
        let (scheduler3, receiver3) = make_test_scheduler(task_id.clone(), path.clone());
        running_tasks.insert(task_id, scheduler3.clone());

        // normal finished task
        let task_id = "task_id4".to_string();
        let (scheduler4, receiver4) = make_test_scheduler(task_id.clone(), path);
        scheduler4.states.write().unwrap().finished = true;
        scheduler4.cancel("finished".to_string());
        running_tasks.insert(task_id.to_owned(), scheduler4.clone());

        let mut cleanup_worker = LoadDataCleanupWorker::new(running_tasks.clone(), 1, 10, 5, 10);
        std::thread::spawn(move || {
            cleanup_worker.run();
        });

        for i in 0..10 {
            let mut states = scheduler3.states.write().unwrap();
            states.flushed_files += i;
            drop(states);
            std::thread::sleep(Duration::from_secs(2));
        } // takes 20s = 10 * 2s
        receiver1.try_recv().unwrap();
        receiver2.try_recv().unwrap();
        let msg = receiver3.try_recv();
        assert!(msg.is_err());
        receiver4.try_recv().unwrap();

        assert!(scheduler2.states.read().unwrap().canceled);
        assert!(!scheduler3.states.read().unwrap().canceled);
        assert!(running_tasks.len() == 1);
    }

    fn make_test_scheduler(
        task_id: String,
        path: PathBuf,
    ) -> (LoadTaskScheduler, Receiver<LoadTaskMsg>) {
        let checkpoint_store = make_test_checkpoint_storage(path.to_owned(), task_id.clone());
        let (sender, receiver) = tikv_util::mpsc::unbounded();
        let thread_handle = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_secs(60));
        });
        let scheduler = LoadTaskScheduler {
            sender,
            states: Arc::new(RwLock::new(LoadTaskStates::default())),
            thread_handle: Some(Arc::new(Mutex::new(thread_handle))),
            checkpoint_store: Arc::new(Mutex::new(checkpoint_store)),
            io_runtime: Arc::new(tokio::runtime::Runtime::new().unwrap()),
        };
        let mut states = scheduler.states.write().unwrap();
        states.task_id = task_id;
        drop(states);
        (scheduler, receiver)
    }

    fn make_test_checkpoint_storage(
        checkpoint_dir: PathBuf,
        task_id: String,
    ) -> LocalFileCheckpointStorage {
        let task_ctx = TaskContext {
            task_id,
            start_ts: 1_u64,
            commit_ts: 1_u64,
            inner_key_off: None,
            outer_key_prefix: vec![],
            encryption_key: None,
            keyspace_id: None,
        };

        let checkpoint = LoadDataCheckpointCtx::new(task_ctx);
        let mut store = LocalFileCheckpointStorage::new(checkpoint, checkpoint_dir).unwrap();
        store.flush_checkpoint_ctx().unwrap();
        store
    }
}
