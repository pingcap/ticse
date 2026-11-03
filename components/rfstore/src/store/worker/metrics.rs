// Copyright 2026 PingCAP, Inc.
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

lazy_static! {
    pub static ref GC_STATES_ACTIVE_WATCHES: IntGauge = register_int_gauge!(
        "tikv_gc_states_active_watches",
        "Number of accepted GC state subscriptions."
    )
    .unwrap();
    pub static ref GC_STATES_RECONNECTS: IntCounterVec = register_int_counter_vec!(
        "tikv_gc_states_reconnects_total",
        "GC state subscription interruptions and failed attempts.",
        &["reason"]
    )
    .unwrap();
    pub static ref GC_STATES_CHANGES: IntCounter = register_int_counter!(
        "tikv_gc_states_changes_total",
        "Number of GC state changes received from Watch."
    )
    .unwrap();
    pub static ref GC_STATES_CACHE_ENTRIES: IntGauge = register_int_gauge!(
        "tikv_gc_states_cache_entries",
        "Number of scopes in the GC state cache."
    )
    .unwrap();
    pub static ref LOCAL_FILES: IntGauge = register_int_gauge!(
        "rfstore_local_file_on_disk",
        "Number of rfstore local files on disk.",
    )
    .unwrap();
    pub static ref LOCAL_ALIVE_FILES: IntGaugeVec = register_int_gauge_vec!(
        "rfstore_local_file_alive",
        "Number of rfstore local files used by kvengine.",
        &["type"]
    )
    .unwrap();
    pub static ref LOCAL_SKIP_GC_FILES: IntGauge = register_int_gauge!(
        "rfstore_local_file_skip_gc",
        "Number of rfstore local files skipped by gc.",
    )
    .unwrap();
    pub static ref LOCAL_FILE_GC: IntCounterVec = register_int_counter_vec!(
        "rfstore_local_file_gc_total",
        "Total number of rfstore garbage collected of local files.",
        &["type"]
    )
    .unwrap();
    pub static ref LOCAL_PENDING_GC_FILES: IntGauge = register_int_gauge!(
        "rfstore_local_file_pending_gc",
        "Number of rfstore local files pending for gc.",
    )
    .unwrap();
    pub static ref LOCAL_FILE_GC_ERRORS: IntCounterVec = register_int_counter_vec!(
        "rfstore_local_file_error_total",
        "Total number of rfstore local file gc errors.",
        &["type"]
    )
    .unwrap();
    pub static ref CMEK_AUTO_ROTATE_TASKS: IntGauge = register_int_gauge!(
        "rfstore_cmek_auto_rotate_tasks",
        "Number of running CMEK auto-rotate tasks on this store.",
    )
    .unwrap();
    pub static ref CMEK_AUTO_ROTATE_TASK_EVENTS: IntCounterVec = register_int_counter_vec!(
        "rfstore_cmek_auto_rotate_task_events_total",
        "Total number of CMEK auto-rotate task lifecycle events.",
        &["event"]
    )
    .unwrap();
}
