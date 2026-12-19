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

use lazy_static::lazy_static;
use prometheus::*;
use tikv_util::info;

use crate::checkpoint::LoadDataWorkerState;

lazy_static! {
    pub static ref LOAD_DATA_CREATING_FILE_COUNTER: IntCounterVec = register_int_counter_vec!(
        "tikv_worker_load_data_creating_file_counter",
        "Total count file of the worker creating",
        &["task_id", "keyspace_id", "file_type"],
    )
    .unwrap();
    pub static ref LOAD_DATA_INGEST_SST_FILE_COUNTER: IntCounterVec = register_int_counter_vec!(
        "tikv_worker_load_data_ingest_sst_file_counter",
        "Total count sst of the worker ingesting to TiKV",
        &["task_id", "keyspace_id"],
    )
    .unwrap();
    pub static ref LOAD_DATA_WRU_COST_COUNTER: IntCounterVec = register_int_counter_vec!(
        "tikv_worker_load_data_wru_cost_counter",
        "Total count of the write request unit cost for load data",
        &["task_id", "keyspace_id"],
    )
    .unwrap();
    pub static ref LOAD_DATA_TASK_STATE: GaugeVec = register_gauge_vec!(
        "tikv_worker_load_data_task_state",
        "load data task state changes and corresponding times",
        &["task_id", "state"],
    )
    .unwrap();
    pub static ref LOAD_DATA_INGEST_RANEG_GROUP_FAILURES_COUNTER: IntCounterVec =
        register_int_counter_vec!(
            "tikv_worker_load_data_ingest_range_group_failures_counter",
            "Total count of worker scaler failures in ingesting range group",
            &["task_id"],
        )
        .unwrap();
    pub static ref LOAD_DATA_SPLIT_REGION_FAILURES_COUNTER: IntCounterVec =
        register_int_counter_vec!(
            "tikv_worker_load_data_split_region_failures_counter",
            "Total count of worker scaler failures in spliting region",
            &["task_id"],
        )
        .unwrap();
    pub static ref LOAD_DATA_SPLIT_LAST_PROGRESS_TIMESTAMP_SECONDS: GaugeVec = register_gauge_vec!(
        "tikv_worker_load_data_split_last_progress_timestamp_seconds",
        "Unix time of split start or last confirmed progress for an active load data worker",
        &["task_id", "worker_id"],
    )
    .unwrap();
    pub static ref LOAD_DATA_INGEST_LAST_PROGRESS_TIMESTAMP_SECONDS: GaugeVec =
        register_gauge_vec!(
            "tikv_worker_load_data_ingest_last_progress_timestamp_seconds",
            "Unix time of ingest start or last increase in confirmed key range coverage",
            &["task_id", "worker_id"],
        )
        .unwrap();
    pub static ref LOAD_DATA_GET_SHARD_META_FAILURES_COUNTER: IntCounter = register_int_counter!(
        "tikv_worker_load_data_get_shard_meta_failures_counter",
        "Total count of worker scaler failures in getting shard meta",
    )
    .unwrap();
    pub static ref LOAD_DATA_RUNNING_TASKS_GAUGE: IntGauge = register_int_gauge!(
        "tikv_worker_load_data_running_tasks",
        "Current number of load-data tasks running on this node",
    )
    .unwrap();
}

/// Owns one worker's progress series for the lifetime of a split or ingest.
pub(crate) struct WorkerProgress<'a> {
    metric: &'static GaugeVec,
    task_id: &'a str,
    worker_id: String,
    timestamp: Gauge,
}

impl<'a> WorkerProgress<'a> {
    pub(crate) fn start(metric: &'static GaugeVec, task_id: &'a str, worker_id: u64) -> Self {
        let worker_id = worker_id.to_string();
        let timestamp = metric.with_label_values(&[task_id, &worker_id]);
        let progress = Self {
            metric,
            task_id,
            worker_id,
            timestamp,
        };
        progress.record();
        progress
    }

    pub(crate) fn record(&self) {
        self.timestamp.set(chrono::Utc::now().timestamp() as f64);
    }
}

impl Drop for WorkerProgress<'_> {
    fn drop(&mut self) {
        let _ = self
            .metric
            .remove_label_values(&[self.task_id, &self.worker_id]);
    }
}

pub fn set_running_tasks_gauge(task_count: usize) {
    LOAD_DATA_RUNNING_TASKS_GAUGE.set(task_count as i64);
}

pub fn remove_metrics(task_id: &str, keyspace_id: &str) {
    info!("remove cancelled task metrics, task_id: {}", task_id);

    let _ =
        LOAD_DATA_CREATING_FILE_COUNTER.remove_label_values(&[task_id, keyspace_id, "l0_kv_pairs"]);
    let _ =
        LOAD_DATA_CREATING_FILE_COUNTER.remove_label_values(&[task_id, keyspace_id, "l1_kv_pairs"]);
    let _ = LOAD_DATA_CREATING_FILE_COUNTER.remove_label_values(&[task_id, keyspace_id, "sst"]);

    let _ = LOAD_DATA_INGEST_SST_FILE_COUNTER.remove_label_values(&[task_id, keyspace_id]);
    let _ = LOAD_DATA_WRU_COST_COUNTER.remove_label_values(&[task_id, keyspace_id]);
    let _ = LOAD_DATA_INGEST_RANEG_GROUP_FAILURES_COUNTER.remove_label_values(&[task_id]);
    let _ = LOAD_DATA_SPLIT_REGION_FAILURES_COUNTER.remove_label_values(&[task_id]);

    let _ = LOAD_DATA_TASK_STATE
        .remove_label_values(&[task_id, LoadDataWorkerState::InitTask.as_str()]);
    let _ = LOAD_DATA_TASK_STATE
        .remove_label_values(&[task_id, LoadDataWorkerState::AddingChunks.as_str()]);
    let _ = LOAD_DATA_TASK_STATE
        .remove_label_values(&[task_id, LoadDataWorkerState::BuildingSst.as_str()]);
    let _ = LOAD_DATA_TASK_STATE
        .remove_label_values(&[task_id, LoadDataWorkerState::IngestingSst.as_str()]);
    let _ = LOAD_DATA_TASK_STATE
        .remove_label_values(&[task_id, LoadDataWorkerState::IngestedSst.as_str()]);
    let _ = LOAD_DATA_TASK_STATE.remove_label_values(&[task_id, "cancel"]);
}
