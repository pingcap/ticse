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

use std::{collections::HashMap, sync::Mutex};

use crate::metrics::{
    ENGINE_COLUMNAR_SYNC_BYTES_BY_KEYSPACE_TOTAL, ENGINE_COLUMNAR_SYNC_BYTES_TOTAL,
};

/// Leader-apply bytes since this process started.
///
/// The map only grows. A store heartbeat copies it under the mutex and does
/// not clear it, so an apply that arrives during the copy stays in the map
/// for the next heartbeat.
pub struct ColumnarSyncBytes {
    enabled: bool,
    totals: Mutex<HashMap<u32, u64>>,
}

impl ColumnarSyncBytes {
    pub fn new(enabled: bool) -> Self {
        Self {
            enabled,
            totals: Mutex::new(HashMap::new()),
        }
    }

    pub fn record(&self, keyspace_id: u32, bytes: u64) {
        if bytes == 0 || !self.enabled {
            return;
        }
        let mut totals = self.totals.lock().unwrap();
        *totals.entry(keyspace_id).or_default() += bytes;
        drop(totals);
        // Same gate and same apply as the totals copied onto the heartbeat.
        // Compaction acceptance does not increment these counters.
        ENGINE_COLUMNAR_SYNC_BYTES_TOTAL.inc_by(bytes);
        ENGINE_COLUMNAR_SYNC_BYTES_BY_KEYSPACE_TOTAL
            .with_label_values(&[&keyspace_id.to_string()])
            .inc_by(bytes);
    }

    /// Clone the current totals. The map is left unchanged.
    ///
    /// Returns `None` when metering is off. Returns `Some` with an empty map
    /// when metering is on and no keyspace has converted yet.
    pub fn snapshot(&self) -> Option<HashMap<u32, u64>> {
        if !self.enabled {
            return None;
        }
        Some(self.totals.lock().unwrap().clone())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Mutex, MutexGuard};

    use super::*;
    use crate::test_engine::{DEF_BLOCK_SIZE, new_test_engine_opt_with_custom_options};

    /// `record` updates process-wide counters, so these tests must not overlap.
    fn metric_lock() -> MutexGuard<'static, ()> {
        static LOCK: Mutex<()> = Mutex::new(());
        LOCK.lock().unwrap()
    }

    #[test]
    fn disabled_meter_drops_records() {
        let _guard = metric_lock();
        let total_before = crate::metrics::ENGINE_COLUMNAR_SYNC_BYTES_TOTAL.get();
        let bytes = ColumnarSyncBytes::new(false);
        bytes.record(1, 10);
        assert!(bytes.snapshot().is_none());
        assert_eq!(
            crate::metrics::ENGINE_COLUMNAR_SYNC_BYTES_TOTAL.get(),
            total_before
        );
    }

    #[test]
    fn snapshot_keeps_totals_and_later_applies() {
        let _guard = metric_lock();
        let bytes = ColumnarSyncBytes::new(true);
        assert!(bytes.snapshot().unwrap().is_empty());
        bytes.record(7, 100);
        bytes.record(9, 50);
        let first = bytes.snapshot().unwrap();
        bytes.record(7, 20);
        let second = bytes.snapshot().unwrap();
        assert_eq!(first.get(&7), Some(&100));
        assert_eq!(first.get(&9), Some(&50));
        assert_eq!(second.get(&7), Some(&120));
        assert_eq!(second.get(&9), Some(&50));
    }

    #[test]
    fn metered_apply_records_converted_bytes_once() {
        let _guard = metric_lock();
        let total_before = crate::metrics::ENGINE_COLUMNAR_SYNC_BYTES_TOTAL.get();
        let (engine, _apply_tx) =
            new_test_engine_opt_with_custom_options(false, DEF_BLOCK_SIZE, "", |opts| {
                opts.enable_columnar_sync_metering = true
            });
        let shard = engine.get_shard(1).expect("default test shard");
        let keyspace_id = shard.keyspace_id;
        let keyspace_before = keyspace_metric(keyspace_id);
        let seq = shard.get_meta_sequence();

        // A leader apply through the metered entry point records the bytes.
        let cs = columnar_change_set(&shard, seq + 1, 100);
        engine.apply_change_set_with_metering(&cs).unwrap();
        assert_eq!(
            engine
                .core
                .columnar_sync_bytes
                .snapshot()
                .unwrap()
                .get(&keyspace_id),
            Some(&100)
        );

        // Replaying the same sequence is skipped before metering.
        engine.apply_change_set_with_metering(&cs).unwrap();
        assert_eq!(
            engine
                .core
                .columnar_sync_bytes
                .snapshot()
                .unwrap()
                .get(&keyspace_id),
            Some(&100)
        );

        // The plain entry point does not record.
        engine
            .apply_change_set(&columnar_change_set(&shard, seq + 2, 50))
            .unwrap();
        assert_eq!(
            engine
                .core
                .columnar_sync_bytes
                .snapshot()
                .unwrap()
                .get(&keyspace_id),
            Some(&100)
        );

        assert_eq!(
            crate::metrics::ENGINE_COLUMNAR_SYNC_BYTES_TOTAL.get(),
            total_before + 100
        );
        assert_eq!(keyspace_metric(keyspace_id), keyspace_before + 100);
    }

    /// Builds a change set that only carries row-to-columnar conversion bytes.
    fn columnar_change_set(
        shard: &crate::Shard,
        sequence: u64,
        converted_kv_bytes: u64,
    ) -> crate::apply::ChangeSet {
        let mut cs = kvenginepb::ChangeSet::default();
        cs.set_shard_id(shard.id);
        cs.set_shard_ver(shard.ver);
        cs.set_sequence(sequence);
        let mut compaction = kvenginepb::ColumnarCompaction::default();
        compaction.set_converted_kv_bytes(converted_kv_bytes);
        cs.set_columnar_compaction(compaction);
        crate::apply::ChangeSet::new(cs)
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
