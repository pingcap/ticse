// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.
//! Coprocessor online config manager.

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use online_config::{ConfigChange, ConfigManager, ConfigValue, Result as CfgResult};
use tikv_alloc::{CopKeyspaceMemoryTracker, CopRequestMemoryTracker};
use tikv_util::{config::ReadableSize, memory::MemoryQuota};

use super::metrics::COPR_KEYSPACE_MEMORY_REJECT_TOTAL;

#[derive(Clone)]
pub(super) struct CopMemoryAdmission {
    keyspace_trackers: Arc<Mutex<HashMap<u32, Arc<CopKeyspaceMemoryTracker>>>>,
    keyspace_fairness_enabled: Arc<AtomicBool>,
    memory_quota: Arc<MemoryQuota>,
    reject_threshold: f64,
}

impl CopMemoryAdmission {
    pub(super) fn new(
        keyspace_fairness_enabled: bool,
        memory_quota: Arc<MemoryQuota>,
        reject_threshold: f64,
    ) -> Self {
        Self {
            keyspace_trackers: Arc::new(Mutex::new(HashMap::new())),
            keyspace_fairness_enabled: Arc::new(AtomicBool::new(keyspace_fairness_enabled)),
            memory_quota,
            reject_threshold,
        }
    }

    pub(super) fn new_request_tracker(&self, keyspace_id: u32) -> Arc<CopRequestMemoryTracker> {
        let mut keyspace_trackers = self.keyspace_trackers.lock().unwrap();
        keyspace_trackers
            .retain(|_, tracker| tracker.active_requests() > 0 || tracker.current_bytes() > 0);
        let keyspace_tracker = keyspace_trackers.entry(keyspace_id).or_default().clone();
        super::metrics::register_cop_keyspace_memory_tracker(keyspace_id, &keyspace_tracker);
        let tracker = Arc::new(CopRequestMemoryTracker::for_keyspace(
            keyspace_tracker,
            keyspace_id,
        ));
        tracker.set_memory_limit_bytes(
            (self.memory_quota.capacity() as f64 * self.reject_threshold) as u64,
        );
        tracker
    }

    pub(super) fn keyspace_fairness_enabled(&self) -> bool {
        self.keyspace_fairness_enabled.load(Ordering::Relaxed)
    }

    pub(super) fn rejects_keyspace(&self, keyspace_id: u32, fair_share_bytes: u64) -> bool {
        if !self.keyspace_fairness_enabled.load(Ordering::Relaxed) {
            return false;
        }

        let mut keyspace_trackers = self.keyspace_trackers.lock().unwrap();
        keyspace_trackers
            .retain(|_, tracker| tracker.active_requests() > 0 || tracker.current_bytes() > 0);
        let current_bytes = keyspace_trackers
            .get(&keyspace_id)
            .map_or(0, |tracker| tracker.current_bytes());
        let active_keyspaces = (keyspace_trackers.len()
            + usize::from(!keyspace_trackers.contains_key(&keyspace_id)))
        .max(1) as u64;
        let fair_share = fair_share_bytes / active_keyspaces;
        if current_bytes > fair_share {
            COPR_KEYSPACE_MEMORY_REJECT_TOTAL.inc();
            true
        } else {
            false
        }
    }
}

pub(super) struct CopConfigManager {
    cop_max_resp_size: Arc<AtomicU64>,
    memory_quota: Arc<MemoryQuota>,
    memory_admission: CopMemoryAdmission,
}

impl CopConfigManager {
    pub fn new(
        cop_max_resp_size: Arc<AtomicU64>,
        memory_quota: Arc<MemoryQuota>,
        memory_admission: CopMemoryAdmission,
    ) -> Self {
        Self {
            cop_max_resp_size,
            memory_quota,
            memory_admission,
        }
    }
}

impl ConfigManager for CopConfigManager {
    fn dispatch(&mut self, mut change: ConfigChange) -> CfgResult<()> {
        if let Some(s) = change.remove("cop_max_resp_size") {
            let new_size: ReadableSize = s.into();
            self.cop_max_resp_size.store(new_size.0, Ordering::Relaxed);
        }
        if let Some(quota) = change.remove("end_point_memory_quota") {
            if quota != ConfigValue::None {
                let cap: ReadableSize = quota.into();
                self.memory_quota.set_capacity(cap.0 as _);
            }
        }
        if let Some(enabled) = change.remove("coprocessor_memory_keyspace_fairness_enabled") {
            if enabled != ConfigValue::None {
                let enabled: bool = enabled.into();
                self.memory_admission
                    .keyspace_fairness_enabled
                    .store(enabled, Ordering::Relaxed);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    // Regression guard: a single dispatch carrying both online keys must
    // update both backing values. Catches a future change that drops the
    // older `cop_max_resp_size` branch when extending this manager.
    #[test]
    fn test_dispatch_handles_both_keys() {
        let max_resp = Arc::new(AtomicU64::new(0));
        let quota = Arc::new(MemoryQuota::new(0));
        let mut mgr = CopConfigManager::new(
            max_resp.clone(),
            quota.clone(),
            CopMemoryAdmission::new(false, quota.clone(), 0.9),
        );

        let mut change: ConfigChange = HashMap::new();
        change.insert(
            "cop_max_resp_size".to_owned(),
            ConfigValue::Size(ReadableSize::mb(64).0),
        );
        change.insert(
            "end_point_memory_quota".to_owned(),
            ConfigValue::Size(ReadableSize::mb(128).0),
        );
        mgr.dispatch(change).unwrap();

        assert_eq!(
            max_resp.load(Ordering::Relaxed),
            ReadableSize::mb(64).0,
            "cop_max_resp_size must still flow through after merge"
        );
        assert_eq!(quota.capacity(), ReadableSize::mb(128).0 as usize);
    }

    // `ConfigValue::None` is the no-op signal in online-config; it must not
    // clobber the quota capacity.
    #[test]
    fn test_dispatch_skips_none_quota() {
        let max_resp = Arc::new(AtomicU64::new(0));
        let quota = Arc::new(MemoryQuota::new(ReadableSize::mb(99).0 as _));
        let mut mgr = CopConfigManager::new(
            max_resp,
            quota.clone(),
            CopMemoryAdmission::new(false, quota.clone(), 0.9),
        );

        let mut change: ConfigChange = HashMap::new();
        change.insert("end_point_memory_quota".to_owned(), ConfigValue::None);
        mgr.dispatch(change).unwrap();

        assert_eq!(quota.capacity(), ReadableSize::mb(99).0 as usize);
    }

    #[test]
    fn request_tracker_records_quota_times_reject_threshold() {
        let quota = Arc::new(MemoryQuota::new(1_000));
        let admission = CopMemoryAdmission::new(false, quota.clone(), 0.9);

        let tracker = admission.new_request_tracker(7);
        assert_eq!(tracker.memory_limit_bytes(), 900);

        quota.set_capacity(2_000);
        let tracker = admission.new_request_tracker(7);
        assert_eq!(tracker.memory_limit_bytes(), 1_800);
    }
}
