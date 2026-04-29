// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

//! Coprocessor online config manager.

use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use online_config::{ConfigChange, ConfigManager, ConfigValue, Result as CfgResult};
use tikv_util::{config::ReadableSize, memory::MemoryQuota};

pub(super) struct CopConfigManager {
    cop_max_resp_size: Arc<AtomicU64>,
    memory_quota: Arc<MemoryQuota>,
}

impl CopConfigManager {
    pub fn new(cop_max_resp_size: Arc<AtomicU64>, memory_quota: Arc<MemoryQuota>) -> Self {
        Self {
            cop_max_resp_size,
            memory_quota,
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
        Ok(())
    }
}
