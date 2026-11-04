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
    // Counted from the final merge output, independently of SST metadata.
    pub expected_kvs: Option<usize>,
    /// KVs actually discarded by the final merge that produced `sst_metas`.
    pub build_dropped_kvs: Option<usize>,
}

impl BuildingWorkerCtx {
    /// Verifies that SST generation preserved the final merge output count.
    pub fn verify_kv_count(
        worker_id: u64,
        expected_kvs: Option<usize>,
        sst_metas: &[SstMeta],
    ) -> Result<usize> {
        let expected = expected_kvs.ok_or_else(|| {
            Error::CheckError(format!(
                "integrity check: worker {worker_id} has no expected KV count"
            ))
        })?;
        let actual: usize = sst_metas.iter().map(|meta| meta.keys).sum();
        if expected != actual {
            return Err(Error::CheckError(format!(
                "integrity check: worker {worker_id} expected {expected} KVs, SSTs contain {actual}"
            )));
        }
        Ok(expected)
    }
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

    // Missing version means a legacy task. Never upgrade its verification mode
    // during recovery: its SSTs may predate independent KV counting.
    // An older binary can discard version and count fields when rewriting this
    // checkpoint after rollback. Such tasks intentionally remain legacy after
    // re-upgrade; integrity verification is not guaranteed across rollback.
    integrity_check_version: u32,
    building_worker_count: Option<usize>,
    kvpairs_worker_count: Option<usize>,
    receiving_frozen: bool,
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
            integrity_check_version: 2,
            building_worker_count: None,
            kvpairs_worker_count: None,
            receiving_frozen: false,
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

    /// Returns whether this task requires independent KV count verification.
    pub fn integrity_check_enabled(&self) -> bool {
        self.integrity_check_version != 0
    }

    /// Initializes the receiver plan before a new task's first checkpoint.
    pub fn initialize_kvpairs_workers(&mut self, count: usize) {
        if self.integrity_check_version == 2 && self.kvpairs_worker_count.is_none() {
            self.kvpairs_worker_count = Some(count);
            for id in 0..count as u64 {
                self.get_kvpairs_worker_ctx(id);
            }
        }
    }

    /// Validates the persisted capability combination without promoting old
    /// tasks.
    pub fn validate_mode(&self) -> Result<()> {
        if self.kv_statistics_version > 1
            || self.integrity_check_version > 2
            || (self.integrity_check_version == 2 && self.kv_statistics_version != 1)
        {
            return Err(Error::CheckError(format!(
                "integrity check: unsupported versions: integrity {}, statistics {}",
                self.integrity_check_version, self.kv_statistics_version
            )));
        }
        if self.integrity_check_version == 2 {
            let count = self.kvpairs_worker_count.ok_or_else(|| {
                Error::CheckError("integrity check: missing receiving worker plan".into())
            })?;
            if self.kvpairs_workers_ctx.len() != count
                || (0..count as u64).any(|id| !self.kvpairs_workers_ctx.contains_key(&id))
            {
                return Err(Error::CheckError(
                    "integrity check: missing receiving worker".into(),
                ));
            }
        }
        Ok(())
    }

    /// Whether the durable task phase has closed input, including legacy
    /// builds.
    pub fn receiving_frozen(&self) -> bool {
        self.receiving_frozen || self.state >= LoadDataWorkerState::BuildingSst
    }

    /// Returns receiver records without filling gaps in a recovered checkpoint.
    pub fn kvpairs_workers(&self) -> &HashMap<u64, KvPairsWorkerCtx> {
        &self.kvpairs_workers_ctx
    }

    /// Returns persisted workers without creating missing recovery records.
    pub fn building_workers(&self) -> &HashMap<u64, BuildingWorkerCtx> {
        &self.building_workers_ctx
    }

    /// Checks the worker plans and counts required by the task's fixed mode,
    /// including when recovering a checkpoint already marked as finished.
    pub fn verify_integrity(&self, imported_kvs: usize) -> Result<()> {
        self.validate_mode()?;
        match self.integrity_check_version {
            0 => return Ok(()),
            1 | 2 => {}
            version => {
                return Err(Error::CheckError(format!(
                    "integrity check: unsupported version {version}"
                )));
            }
        }
        let worker_count = self.building_worker_count.ok_or_else(|| {
            Error::CheckError("integrity check: missing building worker plan".to_string())
        })?;
        if self.building_workers_ctx.len() != worker_count {
            return Err(Error::CheckError(format!(
                "integrity check: expected {worker_count} workers, found {}",
                self.building_workers_ctx.len()
            )));
        }
        let mut expected_kvs = 0;
        for worker_id in 0..worker_count as u64 {
            let worker = self.building_workers_ctx.get(&worker_id).ok_or_else(|| {
                Error::CheckError(format!("integrity check: missing worker {worker_id}"))
            })?;
            expected_kvs += BuildingWorkerCtx::verify_kv_count(
                worker_id,
                worker.expected_kvs,
                &worker.sst_metas,
            )?;
            if !worker.ingested {
                return Err(Error::CheckError(format!(
                    "integrity check: worker {worker_id} has not finished ingesting"
                )));
            }
        }
        if expected_kvs != imported_kvs {
            return Err(Error::CheckError(format!(
                "integrity check: expected {expected_kvs} KVs, imported {imported_kvs}"
            )));
        }
        if self.integrity_check_version == 2 {
            self.verify_received_counts(expected_kvs)?;
        }
        Ok(())
    }

    fn verify_received_counts(&self, expected_kvs: usize) -> Result<()> {
        if !self.receiving_frozen {
            return Err(Error::CheckError(
                "integrity check: input is not frozen".into(),
            ));
        }
        let mut received = 0usize;
        let mut l0_kvs = 0usize;
        let mut dropped = 0usize;
        let mut senders = std::collections::HashSet::new();
        let mut files = std::collections::HashSet::new();
        let missing = |name| Error::CheckError(format!("integrity check: missing {name}"));
        let add = |total: &mut usize, count: usize| -> Result<()> {
            *total = total
                .checked_add(count)
                .ok_or_else(|| Error::CheckError("integrity check: KV count overflow".into()))?;
            Ok(())
        };
        for worker in self.kvpairs_workers_ctx.values() {
            let counts = worker
                .received_kvs
                .as_ref()
                .ok_or_else(|| missing("received counts"))?;
            for (&sender, &count) in counts {
                if !senders.insert(sender) || !worker.flushed_chunk_ids.contains_key(&sender) {
                    return Err(Error::CheckError(
                        "integrity check: inconsistent sender records".into(),
                    ));
                }
                add(&mut received, count)?;
            }
            for (&sender, &chunk) in &worker.flushed_chunk_ids {
                if !counts.contains_key(&sender) && chunk != 0 {
                    return Err(missing("sender received count"));
                }
            }
            for file in &worker.l0_file_metas {
                if !files.insert(&file.file_path) {
                    return Err(Error::CheckError(
                        "integrity check: duplicate L0 file".into(),
                    ));
                }
                add(&mut l0_kvs, file.kv_count)?;
            }
            add(
                &mut dropped,
                worker
                    .sort_dropped_kvs
                    .ok_or_else(|| missing("sort dropped count"))?,
            )?;
        }
        for worker in self.building_workers_ctx.values() {
            add(
                &mut dropped,
                worker
                    .build_dropped_kvs
                    .ok_or_else(|| missing("build dropped count"))?,
            )?;
        }
        let mut output_and_dropped = expected_kvs;
        add(&mut output_and_dropped, dropped)?;
        if received != l0_kvs || received != output_and_dropped {
            return Err(Error::CheckError(format!(
                "integrity check: received {received}, L0 {l0_kvs}, output {expected_kvs}, dropped {dropped}"
            )));
        }
        Ok(())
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
            task_id: self.task_id.clone(),
            version: self.kv_statistics_version,
            integrity_check_version: self.integrity_check_version,
            supported_integrity_check_version: 2,
            receiving_frozen: self.receiving_frozen(),
            integrity_verified: self.integrity_check_enabled()
                && self.state == LoadDataWorkerState::IngestedSst
                && self
                    .verify_integrity(
                        self.building_workers_ctx
                            .values()
                            .filter(|w| w.ingested)
                            .flat_map(|w| &w.sst_metas)
                            .map(|m| m.keys)
                            .sum(),
                    )
                    .is_ok(),
            senders,
            sort_dropped_kvs,
            build_dropped_kvs: self
                .building_worker_count
                .map(|count| 0..count as u64)
                .into_iter()
                .flatten()
                .map(|id| (id, None))
                .chain(
                    self.building_workers_ctx
                        .iter()
                        .map(|(&id, worker)| (id, worker.build_dropped_kvs)),
                )
                .collect(),
        }
    }
}

pub struct LocalFileCheckpointStorage {
    data_path: PathBuf,
    file_name: String,
    pub checkpoint_ctx: LoadDataCheckpointCtx,
    committed_statistics: Option<LoadDataKvStatistics>,
}

impl LocalFileCheckpointStorage {
    pub fn get_file_name_by_taskid(task_id: String) -> String {
        CHECKPOINT_WORKER_PREFIX.to_string() + &task_id
    }
    pub fn new(checkpoint_ctx: LoadDataCheckpointCtx, data_path: PathBuf) -> Result<Self> {
        let file_name =
            LocalFileCheckpointStorage::get_file_name_by_taskid(checkpoint_ctx.clone().task_id);

        Ok(Self {
            committed_statistics: checkpoint_ctx
                .get_is_recover()
                .then(|| checkpoint_ctx.kv_statistics()),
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
        let previous_frozen = self.checkpoint_ctx.receiving_frozen;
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
        self.checkpoint_ctx.receiving_frozen = true;
        if let Err(err) = self.flush_checkpoint_ctx_with_state(LoadDataWorkerState::BuildingSst) {
            self.checkpoint_ctx.compression = previous_compression;
            self.checkpoint_ctx.state = previous_state;
            self.checkpoint_ctx.receiving_frozen = previous_frozen;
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
        self.committed_statistics = Some(self.checkpoint_ctx.kv_statistics());
        Ok(())
    }

    /// Returns only statistics from a checkpoint whose write succeeded.
    pub fn committed_kv_statistics(&self) -> Result<LoadDataKvStatistics> {
        self.committed_statistics
            .clone()
            .ok_or_else(|| Error::CheckError("load data task has no committed checkpoint".into()))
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

    /// Commits output and deduplication counts with the SSTs from one build.
    pub fn update_sst_metas(
        &mut self,
        worker_id: u64,
        sst_metas: Vec<SstMeta>,
        duplicated_entries: Vec<DuplicateEntry>,
        expected_kvs: Option<usize>,
        build_dropped_kvs: Option<usize>,
    ) -> Result<()> {
        if self.checkpoint_ctx.integrity_check_enabled() {
            BuildingWorkerCtx::verify_kv_count(worker_id, expected_kvs, &sst_metas)?;
        }
        let previous_state = self.checkpoint_ctx.state;
        let worker_ctx = self
            .checkpoint_ctx
            .building_workers_ctx
            .get_mut(&worker_id)
            .unwrap();

        let previous_files = mem::replace(&mut worker_ctx.sst_metas, sst_metas);
        let previous_entries = mem::replace(&mut worker_ctx.duplicated_entries, duplicated_entries);
        let previous_expected = mem::replace(&mut worker_ctx.expected_kvs, expected_kvs);
        let previous_count = mem::replace(&mut worker_ctx.build_dropped_kvs, build_dropped_kvs);
        if let Err(err) = self.flush_checkpoint_ctx_with_state(LoadDataWorkerState::BuildingSst) {
            let worker = self
                .checkpoint_ctx
                .building_workers_ctx
                .get_mut(&worker_id)
                .unwrap();
            worker.expected_kvs = previous_expected;
            worker.sst_metas = previous_files;
            worker.duplicated_entries = previous_entries;
            worker.build_dropped_kvs = previous_count;
            self.checkpoint_ctx.state = previous_state;
            return Err(err);
        }
        Ok(())
    }

    /// Persists the required worker set before any worker starts building SSTs.
    /// Replanning after recovery must not silently omit a previous worker.
    pub fn set_building_worker_count(&mut self, count: usize) -> Result<()> {
        if !self.checkpoint_ctx.integrity_check_enabled() {
            return Ok(());
        }
        if let Some(previous) = self.checkpoint_ctx.building_worker_count {
            if previous != count {
                return Err(Error::CheckError(format!(
                    "integrity check: building worker count changed from {previous} to {count}"
                )));
            }
            return Ok(());
        }
        if self.checkpoint_ctx.state >= LoadDataWorkerState::IngestingSst
            || !self.checkpoint_ctx.building_workers_ctx.is_empty()
        {
            return Err(Error::CheckError(
                "integrity check: missing worker plan for an existing build".to_string(),
            ));
        }
        self.checkpoint_ctx.building_worker_count = Some(count);
        if let Err(err) = self.flush_checkpoint_ctx() {
            self.checkpoint_ctx.building_worker_count = None;
            return Err(err);
        }
        Ok(())
    }

    pub fn set_worker_ingested(&mut self, worker_id: u64) -> Result<()> {
        let check_integrity = self.checkpoint_ctx.integrity_check_enabled();
        let previous_state = self.checkpoint_ctx.state;
        let worker_ctx = self
            .checkpoint_ctx
            .building_workers_ctx
            .get_mut(&worker_id)
            .unwrap();
        if check_integrity {
            BuildingWorkerCtx::verify_kv_count(
                worker_id,
                worker_ctx.expected_kvs,
                &worker_ctx.sst_metas,
            )?;
        }
        let previous = worker_ctx.ingested;
        worker_ctx.ingested = true;
        if let Err(err) = self.flush_checkpoint_ctx_with_state(LoadDataWorkerState::IngestingSst) {
            self.checkpoint_ctx.state = previous_state;
            self.checkpoint_ctx
                .building_workers_ctx
                .get_mut(&worker_id)
                .unwrap()
                .ingested = previous;
            return Err(err);
        }
        Ok(())
    }

    pub fn set_ingested(
        &mut self,
        duplicated_entries: Vec<DuplicateEntry>,
        imported_kvs: usize,
    ) -> Result<()> {
        if self.checkpoint_ctx.canceled {
            return Err(Error::Canceled);
        }
        self.checkpoint_ctx.verify_integrity(imported_kvs)?;
        let previous_entries = mem::replace(
            &mut self.checkpoint_ctx.duplicated_entries,
            duplicated_entries,
        );
        let previous = self.checkpoint_ctx.state;
        if let Err(err) = self.flush_checkpoint_ctx_with_state(LoadDataWorkerState::IngestedSst) {
            self.checkpoint_ctx.state = previous;
            self.checkpoint_ctx.duplicated_entries = previous_entries;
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
        let mut checkpoint_ctx = LoadDataCheckpointCtx::new(task_ctx);
        checkpoint_ctx.integrity_check_version = 1;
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

        store.set_building_worker_count(1).unwrap();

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
            .update_sst_metas(0, sst_metas.clone(), dup_entries.clone(), Some(3), Some(0))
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
        store.set_ingested(dup_entries.clone(), 3).unwrap();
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
            .update_sst_metas(0, vec![SstMeta::default()], vec![], Some(0), Some(0))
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
            .update_sst_metas(0, vec![SstMeta::default()], vec![], Some(0), Some(0))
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
    fn test_completion_keeps_committed_statistics_on_failure() {
        for version in [0, 1] {
            let dir = TempDir::new().unwrap();
            let mut checkpoint = count_checkpoint(&[0]);
            checkpoint.kv_statistics_version = version;
            checkpoint
                .building_workers_ctx
                .get_mut(&0)
                .unwrap()
                .build_dropped_kvs = (version == 1).then_some(0);
            checkpoint.state = LoadDataWorkerState::BuildingSst;
            let mut store =
                LocalFileCheckpointStorage::new(checkpoint, dir.path().to_owned()).unwrap();
            store.flush_checkpoint_ctx().unwrap();
            let before = store.committed_kv_statistics().unwrap();
            let entries = vec![DuplicateEntry {
                key: "duplicate".into(),
                values: vec![],
            }];
            let tmp = dir
                .path()
                .join(store.file_name.clone() + CHECKPOINT_TMP_FILE_SUFFIX);
            fs::create_dir(&tmp).unwrap();
            store.set_ingested(entries.clone(), 0).unwrap_err();
            assert_eq!(store.get_state(), LoadDataWorkerState::BuildingSst);
            assert!(store.checkpoint_ctx.duplicated_entries.is_empty());
            assert_eq!(store.committed_kv_statistics().unwrap(), before);
            assert_eq!(store.load_checkpoint_ctx().kv_statistics(), before);
            fs::remove_dir(&tmp).unwrap();
            store.set_ingested(entries.clone(), 0).unwrap();
            let recovered = store.load_checkpoint_ctx();
            assert_eq!(recovered.get_duplicated_entries(), entries);
            assert!(recovered.kv_statistics().integrity_verified);
            assert_eq!(
                recovered.kv_statistics().build_dropped_kvs[&0],
                (version == 1).then_some(0)
            );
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
        let checkpoint = LocalFileCheckpointStorage::binary_to_checkpoint("{}");
        assert!(!checkpoint.integrity_check_enabled());
    }

    fn count_checkpoint(counts: &[usize]) -> LoadDataCheckpointCtx {
        let mut checkpoint = LoadDataCheckpointCtx::new(TaskContext::default());
        checkpoint.integrity_check_version = 1;
        checkpoint.building_worker_count = Some(counts.len());
        for (id, count) in counts.iter().copied().enumerate() {
            checkpoint.building_workers_ctx.insert(
                id as u64,
                BuildingWorkerCtx {
                    expected_kvs: Some(count),
                    ingested: true,
                    sst_metas: if count == 0 {
                        vec![]
                    } else {
                        vec![SstMeta {
                            keys: count,
                            ..Default::default()
                        }]
                    },
                    ..Default::default()
                },
            );
        }
        checkpoint
    }

    fn full_count_checkpoint() -> LoadDataCheckpointCtx {
        let mut checkpoint = count_checkpoint(&[3]);
        checkpoint.integrity_check_version = 2;
        checkpoint.initialize_kvpairs_workers(2);
        checkpoint.receiving_frozen = true;
        checkpoint.state = LoadDataWorkerState::IngestedSst;
        let receiver = checkpoint.kvpairs_workers_ctx.get_mut(&0).unwrap();
        receiver.received_kvs = Some(HashMap::from([(7, 6)]));
        receiver.flushed_chunk_ids = HashMap::from([(7, 2)]);
        receiver.l0_file_metas = vec![FileMeta {
            file_path: "input-0".into(),
            kv_count: 6,
            ..Default::default()
        }];
        receiver.sort_dropped_kvs = Some(1);
        checkpoint
            .kvpairs_workers_ctx
            .get_mut(&1)
            .unwrap()
            .sort_dropped_kvs = Some(0);
        checkpoint
            .building_workers_ctx
            .get_mut(&0)
            .unwrap()
            .build_dropped_kvs = Some(2);
        checkpoint
    }

    #[test]
    fn test_full_integrity_rejects_incomplete_or_inconsistent_accounts_on_completion_and_recovery()
    {
        let checkpoint = full_count_checkpoint();
        checkpoint.verify_integrity(3).unwrap();
        assert!(checkpoint.kv_statistics().integrity_verified);
        let original = serde_json::to_value(checkpoint).unwrap();
        for (pointer, value) in [
            ("/receiving_frozen", serde_json::json!(false)),
            ("/kv_statistics_version", serde_json::json!(0)),
            ("/kv_statistics_version", serde_json::json!(9)),
            ("/integrity_check_version", serde_json::json!(9)),
            ("/kvpairs_worker_count", serde_json::Value::Null),
            (
                "/kvpairs_workers_ctx/0/received_kvs",
                serde_json::Value::Null,
            ),
            (
                "/kvpairs_workers_ctx/0/received_kvs/7",
                serde_json::json!(5),
            ),
            (
                "/kvpairs_workers_ctx/0/flushed_chunk_ids",
                serde_json::json!({}),
            ),
            (
                "/kvpairs_workers_ctx/0/l0_file_metas/0/kv_count",
                serde_json::json!(5),
            ),
            (
                "/kvpairs_workers_ctx/0/sort_dropped_kvs",
                serde_json::Value::Null,
            ),
            (
                "/kvpairs_workers_ctx/1/sort_dropped_kvs",
                serde_json::Value::Null,
            ),
            (
                "/building_workers_ctx/0/build_dropped_kvs",
                serde_json::Value::Null,
            ),
            (
                "/building_workers_ctx/0/build_dropped_kvs",
                serde_json::json!(1),
            ),
            ("/building_workers_ctx/0/expected_kvs", serde_json::json!(2)),
            (
                "/building_workers_ctx/0/sst_metas/0/keys",
                serde_json::json!(2),
            ),
            ("/building_worker_count", serde_json::json!(2)),
        ] {
            let dir = TempDir::new().unwrap();
            let mut json = original.clone();
            *json.pointer_mut(pointer).unwrap() = value;
            let mut invalid: LoadDataCheckpointCtx = serde_json::from_value(json).unwrap();
            invalid.verify_integrity(3).expect_err(pointer);
            invalid.state = LoadDataWorkerState::IngestingSst;
            let mut store =
                LocalFileCheckpointStorage::new(invalid.clone(), dir.path().to_owned()).unwrap();
            store.set_ingested(vec![], 3).expect_err(pointer);
            assert_ne!(store.get_state(), LoadDataWorkerState::IngestedSst);
            invalid.state = LoadDataWorkerState::IngestedSst;
            invalid.set_is_recover(true);
            let dispatcher = crate::dispatcher::Dispatcher::new(
                crate::task::LoadDataConfig {
                    kvpairs_worker_num: 2,
                    ..Default::default()
                },
                crate::task::test_load_data_context(dir.path().to_owned()),
                TaskContext::default(),
                invalid,
            );
            assert!(!dispatcher.get_scheduler().is_finished(), "{pointer}");
            assert!(dispatcher.get_scheduler().is_canceled(), "{pointer}");
        }
    }

    #[test]
    fn test_full_integrity_counts_original_l0_files_once_and_requires_receiver_plan() {
        let mut checkpoint = full_count_checkpoint();
        // An L0 can appear in several later ranges; account only its original list.
        let receiver = checkpoint.kvpairs_workers_ctx.get_mut(&0).unwrap();
        receiver.l1_file_metas = vec![receiver.l0_file_metas[0].clone(); 2];
        checkpoint.verify_integrity(3).unwrap();
        checkpoint.kvpairs_workers_ctx.remove(&1);
        checkpoint.verify_integrity(3).unwrap_err();
        let mut checkpoint = full_count_checkpoint();
        let file = checkpoint.kvpairs_workers_ctx[&0].l0_file_metas[0].clone();
        checkpoint
            .kvpairs_workers_ctx
            .get_mut(&0)
            .unwrap()
            .l0_file_metas
            .push(file);
        checkpoint.verify_integrity(3).unwrap_err();
    }

    #[test]
    fn test_integrity_check_requires_complete_workers_and_matching_counts() {
        let checkpoint = count_checkpoint(&[3, 5]);
        checkpoint.verify_integrity(8).unwrap();
        checkpoint.verify_integrity(7).unwrap_err();
        checkpoint.verify_integrity(16).unwrap_err();

        let mut incomplete = checkpoint.clone();
        incomplete.building_workers_ctx.remove(&1);
        incomplete.verify_integrity(3).unwrap_err();
        incomplete
            .building_workers_ctx
            .insert(2, checkpoint.building_workers_ctx[&1].clone());
        incomplete.verify_integrity(8).unwrap_err();

        for worker in [
            BuildingWorkerCtx {
                ingested: false,
                ..checkpoint.building_workers_ctx[&1].clone()
            },
            BuildingWorkerCtx {
                expected_kvs: None,
                ..checkpoint.building_workers_ctx[&1].clone()
            },
            BuildingWorkerCtx {
                expected_kvs: Some(4),
                ..checkpoint.building_workers_ctx[&1].clone()
            },
            BuildingWorkerCtx {
                sst_metas: vec![],
                ..checkpoint.building_workers_ctx[&1].clone()
            },
        ] {
            let mut invalid = checkpoint.clone();
            invalid.building_workers_ctx.insert(1, worker);
            invalid.verify_integrity(8).unwrap_err();
        }
    }

    #[test]
    fn test_integrity_check_distinguishes_empty_from_unknown() {
        count_checkpoint(&[]).verify_integrity(0).unwrap();
        count_checkpoint(&[0]).verify_integrity(0).unwrap();
        let mut checkpoint = count_checkpoint(&[0]);
        checkpoint
            .building_workers_ctx
            .get_mut(&0)
            .unwrap()
            .expected_kvs = None;
        checkpoint.verify_integrity(0).unwrap_err();
        checkpoint.building_worker_count = None;
        checkpoint.building_workers_ctx.clear();
        checkpoint.verify_integrity(0).unwrap_err();
        checkpoint.integrity_check_version = 2;
        checkpoint.verify_integrity(0).unwrap_err();
    }

    #[test]
    fn test_legacy_tasks_keep_their_mode_across_restarts() {
        for state in [
            LoadDataWorkerState::AddingChunks,
            LoadDataWorkerState::IngestingSst,
            LoadDataWorkerState::IngestedSst,
        ] {
            let mut json = serde_json::to_value(count_checkpoint(&[5])).unwrap();
            let object = json.as_object_mut().unwrap();
            object.remove("integrity_check_version");
            object.remove("building_worker_count");
            object["building_workers_ctx"]["0"]
                .as_object_mut()
                .unwrap()
                .remove("expected_kvs");
            object.insert("state".to_string(), serde_json::to_value(state).unwrap());
            let mut checkpoint =
                LocalFileCheckpointStorage::binary_to_checkpoint(&json.to_string());
            checkpoint.set_is_recover(true);
            assert!(!checkpoint.integrity_check_enabled());
            checkpoint.verify_integrity(5).unwrap();
            // New binaries explicitly persist legacy mode rather than promote the task.
            let restored = LocalFileCheckpointStorage::binary_to_checkpoint(
                &serde_json::to_string(&checkpoint).unwrap(),
            );
            assert!(!restored.integrity_check_enabled());
            assert_eq!(restored.get_state(), state);
        }
    }

    #[test]
    fn test_new_task_counts_survive_partial_ingest_and_restart() {
        let dir = TempDir::new().unwrap();
        let mut checkpoint = count_checkpoint(&[3, 5]);
        checkpoint.state = LoadDataWorkerState::BuildingSst;
        checkpoint
            .building_workers_ctx
            .get_mut(&1)
            .unwrap()
            .ingested = false;
        let mut storage =
            LocalFileCheckpointStorage::new(checkpoint, dir.path().to_owned()).unwrap();
        storage.flush_checkpoint_ctx().unwrap();
        let recovered = storage.load_checkpoint_ctx();
        assert!(recovered.integrity_check_enabled());
        recovered.verify_integrity(3).unwrap_err();
        storage.checkpoint_ctx = recovered;
        storage.set_worker_ingested(1).unwrap();
        storage.set_ingested(vec![], 8).unwrap();
        storage.load_checkpoint_ctx().verify_integrity(8).unwrap();
    }

    #[test]
    fn test_sst_metadata_and_expected_count_are_checkpointed_together() {
        let dir = TempDir::new().unwrap();
        let mut storage = LocalFileCheckpointStorage::new(
            LoadDataCheckpointCtx::new(TaskContext::default()),
            dir.path().to_owned(),
        )
        .unwrap();
        storage.set_building_worker_count(1).unwrap();
        storage.checkpoint_ctx.get_building_worker_ctx(0);
        let ssts = vec![SstMeta {
            keys: 3,
            ..Default::default()
        }];
        storage
            .update_sst_metas(0, ssts.clone(), vec![], Some(5), Some(0))
            .unwrap_err();
        assert!(
            storage.checkpoint_ctx.building_workers()[&0]
                .sst_metas
                .is_empty()
        );
        storage
            .update_sst_metas(0, ssts.clone(), vec![], Some(3), Some(0))
            .unwrap();
        storage
            .update_sst_metas(0, vec![], vec![], Some(3), Some(0))
            .unwrap_err();
        let recovered = storage.load_checkpoint_ctx();
        assert_eq!(recovered.building_workers()[&0].expected_kvs, Some(3));
        assert_eq!(recovered.building_workers()[&0].sst_metas, ssts);
    }

    #[test]
    fn test_worker_plan_cannot_be_replaced_on_recovery() {
        let dir = TempDir::new().unwrap();
        let mut storage = LocalFileCheckpointStorage::new(
            LoadDataCheckpointCtx::new(TaskContext::default()),
            dir.path().to_owned(),
        )
        .unwrap();
        storage.set_building_worker_count(2).unwrap();
        storage.checkpoint_ctx = storage.load_checkpoint_ctx();
        storage.set_building_worker_count(2).unwrap();
        storage.set_building_worker_count(1).unwrap_err();
        storage.set_building_worker_count(0).unwrap_err();
        storage.checkpoint_ctx.building_worker_count = None;
        storage.checkpoint_ctx.get_building_worker_ctx(0);
        storage.set_building_worker_count(1).unwrap_err();
        storage.checkpoint_ctx.building_workers_ctx.clear();
        storage.checkpoint_ctx.state = LoadDataWorkerState::IngestingSst;
        storage.set_building_worker_count(0).unwrap_err();
    }

    #[test]
    fn test_canceled_task_cannot_be_marked_ingested() {
        let dir = TempDir::new().unwrap();
        for version in [0, 1] {
            let mut checkpoint = count_checkpoint(&[]);
            checkpoint.integrity_check_version = version;
            checkpoint.canceled = true;
            checkpoint.state = LoadDataWorkerState::BuildingSst;
            let mut storage =
                LocalFileCheckpointStorage::new(checkpoint, dir.path().to_owned()).unwrap();
            assert!(matches!(
                storage.set_ingested(vec![], 0),
                Err(Error::Canceled)
            ));
            assert_eq!(storage.get_state(), LoadDataWorkerState::BuildingSst);
        }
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
