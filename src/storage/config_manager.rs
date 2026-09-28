// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.

//! Storage online config manager.

use std::{convert::TryInto, sync::Arc};

use concurrency_manager::ConcurrencyManager;
use file_system::{IoPriority, IoRateLimiter, IoType};
use online_config::{ConfigChange, ConfigManager, ConfigValue, Result as CfgResult};
use strum::IntoEnumIterator;
use tikv_kv::Engine;
use tikv_util::config::{ReadableDuration, ReadableSize};

use crate::storage::{
    config::{set_current_extra_cf_scan_mode, ExtraCfScanMode},
    lock_hints::LockHintConfig,
    lock_manager::LockManager,
    TxnScheduler,
};

pub struct StorageConfigManger<E: Engine, L: LockManager> {
    concurrency_manager: ConcurrencyManager,
    io_rate_limiter: Arc<IoRateLimiter>,
    scheduler: TxnScheduler<E, L>,
    lock_hint_config: LockHintConfig,
    // whether scheduler worker pool shares unified read pool.
    use_separated_scheduler_pool: bool,
}

impl<E: Engine, L: LockManager> StorageConfigManger<E, L> {
    pub fn new(
        concurrency_manager: ConcurrencyManager,
        io_rate_limiter: Arc<IoRateLimiter>,
        scheduler: TxnScheduler<E, L>,
        lock_hint_config: LockHintConfig,
        use_separated_scheduler_pool: bool,
    ) -> Self {
        StorageConfigManger {
            concurrency_manager,
            io_rate_limiter,
            scheduler,
            lock_hint_config,
            use_separated_scheduler_pool,
        }
    }
}

// Safety: We only access the `SchedulerPool` in TxnScheduler, so it's thread
// safe here.
unsafe impl<E: Engine, L: LockManager> Send for StorageConfigManger<E, L> {}
unsafe impl<E: Engine, L: LockManager> Sync for StorageConfigManger<E, L> {}

impl<E: Engine, L: LockManager> ConfigManager for StorageConfigManger<E, L> {
    fn dispatch(&mut self, mut change: ConfigChange) -> CfgResult<()> {
        let committed = change
            .remove("committed_locks_allowed_origins")
            .map(String::from);
        let resolved = change
            .remove("resolved_locks_allowed_origins")
            .map(String::from);
        if committed.is_some() || resolved.is_some() {
            self.lock_hint_config
                .update(committed.as_deref(), resolved.as_deref())?;
        }
        if let Some(ConfigValue::Module(mut _block_cache)) = change.remove("block_cache") {
            // TODO: do not support change block-cache.capacity currnetly.
        } else if let Some(ConfigValue::Module(_flow_control)) = change.remove("flow_control") {
            // TODO: support OnlineConfig for kvengine's flow_control
        }
        if let Some(ConfigValue::Module(mut io_rate_limit)) = change.remove("io_rate_limit") {
            if let Some(limit) = io_rate_limit.remove("max_bytes_per_sec") {
                let limit: ReadableSize = limit.into();
                self.io_rate_limiter.set_io_rate_limit(limit.0 as usize);
            }

            for t in IoType::iter() {
                if let Some(priority) = io_rate_limit.remove(&(t.as_str().to_owned() + "_priority"))
                {
                    let priority: IoPriority = priority.try_into()?;
                    self.io_rate_limiter.set_io_priority(t, priority);
                }
            }
        }
        if let Some(v) = change.get("scheduler_worker_pool_size") {
            if self.use_separated_scheduler_pool {
                let pool_size: usize = v.into();
                self.scheduler.scale_pool_size(pool_size);
            } else {
                warn!(
                    "cannot scale scheduler worker pool when config 'use_separated_scheduler_pool' is false."
                );
            }
        }
        if let Some(ConfigValue::Module(mut max_ts)) = change.remove("max_ts") {
            if let Some(v) = max_ts.remove("action_on_invalid_update") {
                let str_v: String = v.into();
                let action: concurrency_manager::ActionOnInvalidMaxTs = str_v.try_into()?;
                self.concurrency_manager
                    .set_action_on_invalid_max_ts_update(action);
            }
            if let Some(v) = max_ts.remove("max_drift") {
                let dur_v: ReadableDuration = v.into();
                self.concurrency_manager.set_max_ts_drift_allowance(dur_v.0);
            }
        }
        if let Some(v) = change.remove("extra_cf_scan_mode") {
            let mode: ExtraCfScanMode = String::from(v).try_into()?;
            set_current_extra_cf_scan_mode(mode);
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::{ConfigController, Module, TikvConfig},
        storage::{
            config::{
                current_extra_cf_scan_mode, set_current_extra_cf_scan_mode, Config, ExtraCfScanMode,
            },
            lock_manager::MockLockManager,
            TestStorageBuilderApiV1,
        },
    };

    #[test]
    fn test_online_lock_hint_policies_validate_and_replace_together() {
        let (mut cfg, _dir) = TikvConfig::with_tmp().unwrap();
        cfg.storage.committed_locks_allowed_origins = "tidb".to_owned();
        cfg.validate().unwrap();
        let storage = TestStorageBuilderApiV1::new(MockLockManager::new())
            .config(cfg.storage.clone())
            .build()
            .unwrap();
        let runtime = storage.get_lock_hint_config();
        let original = runtime.snapshot();
        let controller = ConfigController::new(cfg);
        controller.register(
            Module::Storage,
            Box::new(StorageConfigManger::new(
                storage.get_concurrency_manager(),
                Arc::new(IoRateLimiter::new_for_test()),
                storage.get_scheduler(),
                runtime.clone(),
                false,
            )),
        );

        let mut context = kvproto::kvrpcpb::Context::default();
        context.set_committed_locks(vec![1]);
        context.set_resolved_locks(vec![2]);
        let mut before = context.clone();
        original.filter(&mut before);
        assert!(before.get_committed_locks().is_empty());
        assert_eq!(before.get_resolved_locks(), &[2]);

        controller
            .update(std::collections::HashMap::from([
                (
                    "storage.committed-locks-allowed-origins".to_owned(),
                    "*".to_owned(),
                ),
                (
                    "storage.resolved-locks-allowed-origins".to_owned(),
                    "".to_owned(),
                ),
            ]))
            .unwrap();
        let mut after = context.clone();
        runtime.filter(&mut after);
        assert_eq!(after.get_committed_locks(), &[1]);
        assert!(after.get_resolved_locks().is_empty());

        controller
            .update(std::collections::HashMap::from([
                (
                    "storage.committed-locks-allowed-origins".to_owned(),
                    "".to_owned(),
                ),
                (
                    "storage.resolved-locks-allowed-origins".to_owned(),
                    "!".to_owned(),
                ),
            ]))
            .unwrap_err();
        let mut unchanged = context.clone();
        runtime.filter(&mut unchanged);
        assert_eq!(unchanged, after);

        controller
            .update_config("storage.resolved-locks-allowed-origins", "*")
            .unwrap();
        runtime.filter(&mut context);
        assert_eq!(context.get_committed_locks(), &[1]);
        assert_eq!(context.get_resolved_locks(), &[2]);
    }

    #[test]
    fn test_dispatch_updates_extra_cf_scan_mode_runtime() {
        let storage = TestStorageBuilderApiV1::new(MockLockManager::new())
            .config(Config::default())
            .build()
            .unwrap();
        let mut mgr = StorageConfigManger::new(
            storage.get_concurrency_manager(),
            Arc::new(IoRateLimiter::new_for_test()),
            storage.get_scheduler(),
            storage.get_lock_hint_config(),
            false,
        );

        set_current_extra_cf_scan_mode(ExtraCfScanMode::Legacy);
        assert_eq!(current_extra_cf_scan_mode(), ExtraCfScanMode::Legacy);

        let mut change = ConfigChange::default();
        change.insert(
            "extra_cf_scan_mode".to_owned(),
            ConfigValue::String("pruned".to_owned()),
        );
        mgr.dispatch(change).unwrap();
        assert_eq!(current_extra_cf_scan_mode(), ExtraCfScanMode::Pruned);

        let mut change = ConfigChange::default();
        change.insert(
            "extra_cf_scan_mode".to_owned(),
            ConfigValue::String("both".to_owned()),
        );
        mgr.dispatch(change).unwrap();
        assert_eq!(current_extra_cf_scan_mode(), ExtraCfScanMode::Both);

        let mut change = ConfigChange::default();
        change.insert(
            "extra_cf_scan_mode".to_owned(),
            ConfigValue::String("legacy".to_owned()),
        );
        mgr.dispatch(change).unwrap();
        assert_eq!(current_extra_cf_scan_mode(), ExtraCfScanMode::Legacy);
    }
}
