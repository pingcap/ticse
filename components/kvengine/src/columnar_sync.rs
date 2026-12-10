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

use std::{
    collections::HashMap,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use crate::{
    apply::ChangeSetApply,
    metrics::{ENGINE_COLUMNAR_SYNC_BYTES_BY_KEYSPACE_TOTAL, ENGINE_COLUMNAR_SYNC_BYTES_TOTAL},
};

/// Process-wide leader-apply bytes waiting for the next store heartbeat.
///
/// The map is swapped out with `mem::take` under one mutex so an apply that
/// arrives during the swap lands in the new map.
pub struct ColumnarSyncBytes {
    enabled: AtomicBool,
    active: Mutex<HashMap<u32, u64>>,
}

impl ColumnarSyncBytes {
    pub fn new(enabled: bool) -> Self {
        Self {
            enabled: AtomicBool::new(enabled),
            active: Mutex::new(HashMap::new()),
        }
    }

    pub fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    pub fn record(&self, keyspace_id: u32, bytes: u64) {
        if bytes == 0 || !self.enabled() {
            return;
        }
        let mut active = self.active.lock().unwrap();
        *active.entry(keyspace_id).or_default() += bytes;
        drop(active);
        // Same gate and same apply as the heartbeat snapshot. Compaction
        // acceptance does not increment these counters.
        ENGINE_COLUMNAR_SYNC_BYTES_TOTAL.inc_by(bytes);
        ENGINE_COLUMNAR_SYNC_BYTES_BY_KEYSPACE_TOTAL
            .with_label_values(&[&keyspace_id.to_string()])
            .inc_by(bytes);
    }

    /// Record a successful apply when this peer is still the leader.
    pub fn record_leader_apply(&self, is_leader: bool, applied: ChangeSetApply) {
        if !is_leader {
            return;
        }
        if let ChangeSetApply::Applied {
            keyspace_id,
            converted_kv_bytes,
        } = applied
        {
            self.record(keyspace_id, converted_kv_bytes);
        }
    }

    pub fn take(&self) -> HashMap<u32, u64> {
        if !self.enabled() {
            return HashMap::new();
        }
        std::mem::take(&mut *self.active.lock().unwrap())
    }

    pub fn get(&self, keyspace_id: u32) -> u64 {
        self.active
            .lock()
            .unwrap()
            .get(&keyspace_id)
            .copied()
            .unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_engine::new_test_engine;

    #[test]
    fn leader_records_and_follower_does_not() {
        let total_before = crate::metrics::ENGINE_COLUMNAR_SYNC_BYTES_TOTAL.get();
        let keyspace_before = keyspace_metric(7);
        let bytes = ColumnarSyncBytes::new(true);
        bytes.record_leader_apply(
            true,
            ChangeSetApply::Applied {
                keyspace_id: 7,
                converted_kv_bytes: 100,
            },
        );
        bytes.record_leader_apply(
            false,
            ChangeSetApply::Applied {
                keyspace_id: 7,
                converted_kv_bytes: 50,
            },
        );
        bytes.record_leader_apply(true, ChangeSetApply::Skipped);
        bytes.record_leader_apply(
            true,
            ChangeSetApply::Applied {
                keyspace_id: 7,
                converted_kv_bytes: 0,
            },
        );
        assert_eq!(bytes.get(7), 100);
        assert_eq!(
            crate::metrics::ENGINE_COLUMNAR_SYNC_BYTES_TOTAL.get(),
            total_before + 100
        );
        assert_eq!(keyspace_metric(7), keyspace_before + 100);
    }

    #[test]
    fn disabled_meter_drops_records() {
        let total_before = crate::metrics::ENGINE_COLUMNAR_SYNC_BYTES_TOTAL.get();
        let bytes = ColumnarSyncBytes::new(false);
        bytes.record(1, 10);
        assert!(bytes.take().is_empty());
        assert_eq!(bytes.get(1), 0);
        assert_eq!(
            crate::metrics::ENGINE_COLUMNAR_SYNC_BYTES_TOTAL.get(),
            total_before
        );
    }

    #[test]
    fn take_leaves_later_applies_in_the_new_map() {
        let bytes = ColumnarSyncBytes::new(true);
        bytes.record(7, 100);
        bytes.record(9, 50);
        let taken = bytes.take();
        bytes.record(7, 20);
        assert_eq!(taken.get(&7), Some(&100));
        assert_eq!(taken.get(&9), Some(&50));
        assert_eq!(bytes.get(7), 20);
        assert_eq!(bytes.get(9), 0);
    }

    #[test]
    fn duplicated_meta_seq_is_skipped_and_not_recorded() {
        let (engine, _apply_tx) = new_test_engine();
        let shard = engine.get_shard(1).expect("default test shard");
        let mut cs = kvenginepb::ChangeSet::default();
        cs.set_shard_id(shard.id);
        cs.set_shard_ver(shard.ver);
        cs.set_sequence(shard.get_meta_sequence());
        let applied = engine
            .apply_change_set(&crate::apply::ChangeSet::new(cs))
            .unwrap();
        assert_eq!(applied, ChangeSetApply::Skipped);
    }

    fn keyspace_metric(id: u32) -> u64 {
        let wanted = id.to_string();
        prometheus::gather()
            .into_iter()
            .find(|family| family.get_name() == "kv_engine_columnar_sync_bytes_by_keyspace_total")
            .and_then(|family| {
                family.get_metric().iter().find_map(|metric| {
                    let matches = metric.get_label().iter().any(|label| {
                        label.get_name() == "keyspace_id" && label.get_value() == wanted
                    });
                    matches.then_some(metric.get_counter().get_value() as u64)
                })
            })
            .unwrap_or(0)
    }
}
