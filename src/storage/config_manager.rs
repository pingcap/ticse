// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.
//! Storage online config manager.

use std::{
    convert::TryInto,
    sync::{Arc, Mutex},
};

use concurrency_manager::ConcurrencyManager;
use file_system::{IoPriority, IoRateLimiter, IoType};
use online_config::{ConfigChange, ConfigManager, ConfigValue, Result as CfgResult};
use strum::IntoEnumIterator;
use tikv_kv::Engine;
use tikv_util::config::{AbsoluteOrPercentSize, ReadableDuration, ReadableSize};

use crate::storage::{
    TxnScheduler,
    config::{BlockCacheConfig, ExtraCfScanMode, StorageRuntimeConfig},
    lock_manager::LockManager,
};

pub struct StorageConfigManager<E: Engine, L: LockManager> {
    engine: Mutex<E>,
    concurrency_manager: ConcurrencyManager,
    io_rate_limiter: Arc<IoRateLimiter>,
    scheduler: Mutex<TxnScheduler<E, L>>,
    runtime_config: StorageRuntimeConfig,
    // whether scheduler worker pool shares unified read pool.
    use_separated_scheduler_pool: bool,
}

impl<E: Engine, L: LockManager> StorageConfigManager<E, L> {
    pub fn new(
        engine: E,
        concurrency_manager: ConcurrencyManager,
        io_rate_limiter: Arc<IoRateLimiter>,
        scheduler: TxnScheduler<E, L>,
        runtime_config: StorageRuntimeConfig,
        use_separated_scheduler_pool: bool,
    ) -> Self {
        StorageConfigManager {
            engine: Mutex::new(engine),
            concurrency_manager,
            io_rate_limiter,
            scheduler: Mutex::new(scheduler),
            runtime_config,
            use_separated_scheduler_pool,
        }
    }

    fn set_block_cache_capacity(&self, capacity: ConfigValue) -> CfgResult<()> {
        let capacity: AbsoluteOrPercentSize = match capacity {
            ConfigValue::None => BlockCacheConfig::default_capacity(),
            capacity => capacity.try_into()?,
        };
        BlockCacheConfig::validate_capacity(capacity)?;
        let kvengine = self
            .engine
            .lock()
            .unwrap()
            .get_kvengine()
            .ok_or("storage engine does not expose kvengine block cache")?;
        kvengine.set_block_cache_capacity(capacity.as_memory_size())?;
        Ok(())
    }
}

impl<E: Engine, L: LockManager> ConfigManager for StorageConfigManager<E, L> {
    fn precheck_reload(&self, change: &ConfigChange) -> CfgResult<ConfigChange> {
        // These setters publish to the exact shared values loaded by future
        // requests. Pool resizing is scheduled, flow control is ignored, and
        // block-cache updates can clamp or fail depending on the cache backend.
        Ok(online_config::unsupported_reload_changes(
            change,
            &[
                "committed_locks_allowed_origins",
                "resolved_locks_allowed_origins",
                "max_txn_file_locks_per_region",
                "scheduler_async_resolve_lock_batch_interval",
                "range_scan_reschedule_check_keys",
                "range_scan_max_time_slice_us",
                "batch_get_fairness_checkpoint_keys",
                "cloud_store_fair_cpu_checkpoint_entries",
                "read_through_lock_cache_size",
                "enable_get_in_read_pool",
                "max_ts.action_on_invalid_update",
                "extra_cf_scan_mode",
                "io_rate_limit.max_bytes_per_sec",
            ],
        ))
    }

    fn dispatch(&mut self, mut change: ConfigChange) -> CfgResult<()> {
        let committed = change
            .remove("committed_locks_allowed_origins")
            .map(String::from);
        let resolved = change
            .remove("resolved_locks_allowed_origins")
            .map(String::from);
        if committed.is_some() || resolved.is_some() {
            self.runtime_config
                .lock_hints()
                .update(committed.as_deref(), resolved.as_deref())?;
        }
        if let Some(ConfigValue::Module(mut block_cache)) = change.remove("block_cache") {
            if let Some(capacity) = block_cache.remove("capacity") {
                self.set_block_cache_capacity(capacity)?;
            }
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
                self.scheduler.lock().unwrap().scale_pool_size(pool_size);
            } else {
                warn!(
                    "cannot scale scheduler worker pool when config 'use_separated_scheduler_pool' is false."
                );
            }
        }
        if let Some(v) = change.remove("max_txn_file_locks_per_region") {
            let limit: usize = v.into();
            self.scheduler
                .lock()
                .unwrap()
                .set_max_txn_file_locks_per_region(limit);
        }
        if let Some(v) = change.remove("scheduler_async_resolve_lock_batch_interval") {
            let interval: ReadableDuration = v.into();
            self.scheduler
                .lock()
                .unwrap()
                .set_async_resolve_lock_batch_interval(interval.0);
        }
        if let Some(v) = change.remove("range_scan_reschedule_check_keys") {
            self.runtime_config
                .read_reschedule()
                .set_range_scan_reschedule_check_keys(v.into());
        }
        if let Some(v) = change.remove("range_scan_max_time_slice_us") {
            self.runtime_config
                .read_reschedule()
                .set_range_scan_max_time_slice_us(v.into());
        }
        if let Some(v) = change.remove("batch_get_fairness_checkpoint_keys") {
            self.runtime_config
                .read_reschedule()
                .set_batch_get_fairness_checkpoint_keys(v.into());
        }
        if let Some(v) = change.remove("cloud_store_fair_cpu_checkpoint_entries") {
            self.runtime_config
                .read_reschedule()
                .set_cloud_store_fair_cpu_checkpoint_entries(v.into());
        }
        if let Some(v) = change.remove("read_through_lock_cache_size") {
            self.runtime_config
                .set_read_through_lock_cache_size(v.into());
        }
        if let Some(v) = change.remove("enable_get_in_read_pool") {
            self.runtime_config.set_enable_get_in_read_pool(v.into());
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
            self.scheduler.lock().unwrap().set_extra_cf_scan_mode(mode);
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
            TestEngineBuilder, TestStorageBuilderApiV1,
            config::{Config, ExtraCfScanMode},
            lock_manager::MockLockManager,
        },
    };

    #[test]
    fn test_reload_applies_shared_request_settings_and_rejects_ignored_changes() {
        use crate::config::reload::{ReloadCandidate, ReloadError};

        let (mut cfg, _dir) = TikvConfig::with_tmp().unwrap();
        cfg.validate().unwrap();
        let storage = TestStorageBuilderApiV1::new(MockLockManager::new())
            .config(cfg.storage.clone())
            .build()
            .unwrap();
        let runtime = storage.get_runtime_config();
        let old_policy = runtime.lock_hints().snapshot();
        let old_reschedule = runtime.read_reschedule().snapshot();
        let scheduler = storage.get_scheduler();
        let io_limiter = Arc::new(IoRateLimiter::new_for_test());
        let controller = ConfigController::new(cfg);
        controller.register(
            Module::Storage,
            Box::new(StorageConfigManager::new(
                storage.get_engine(),
                storage.get_concurrency_manager(),
                io_limiter.clone(),
                scheduler.clone(),
                runtime.clone(),
                false,
            )),
        );
        let apply = |mixed| {
            controller.reload::<_, ()>(|current| {
                let mut config = current.clone();
                config.storage.committed_locks_allowed_origins = "*".into();
                config.storage.resolved_locks_allowed_origins.clear();
                config.storage.enable_get_in_read_pool = true;
                config.storage.read_through_lock_cache_size = ReadableSize::kb(73);
                config.storage.max_txn_file_locks_per_region = 73;
                config.storage.extra_cf_scan_mode = "legacy".into();
                config.storage.scheduler_async_resolve_lock_batch_interval = ReadableDuration::ZERO;
                config.storage.range_scan_reschedule_check_keys = 73;
                config.storage.range_scan_max_time_slice_us = 1_500;
                config.storage.batch_get_fairness_checkpoint_keys = 73;
                config.storage.cloud_store_fair_cpu_checkpoint_entries = 73;
                config.storage.io_rate_limit.max_bytes_per_sec = ReadableSize::mb(73);
                if mixed {
                    config.storage.flow_control.enable = !config.storage.flow_control.enable;
                }
                Ok(ReloadCandidate {
                    config,
                    restart_required: Vec::new(),
                    metadata: (),
                })
            })
        };
        assert_eq!(
            apply(true).unwrap_err(),
            ReloadError::RestartRequired(vec!["storage.flow-control.enable".into()])
        );
        assert!(!runtime.enable_get_in_read_pool());
        apply(false).unwrap();
        assert!(runtime.enable_get_in_read_pool());
        assert_eq!(runtime.read_through_lock_cache_bytes(), 73 * 1024);
        assert_eq!(scheduler.get_max_txn_file_locks_per_region(), 73);
        assert_eq!(scheduler.extra_cf_scan_mode(), ExtraCfScanMode::Legacy);
        assert!(scheduler.get_async_resolve_lock_batch_interval().is_zero());
        // The limiter rounds the requested rate to its refill quantum, just as
        // at startup; compare the live boundary with that cold-start behavior.
        let cold_limiter = IoRateLimiter::new_for_test();
        cold_limiter.set_io_rate_limit(ReadableSize::mb(73).0 as usize);
        assert_eq!(
            io_limiter.get_io_rate_limit(),
            cold_limiter.get_io_rate_limit()
        );
        assert_ne!(io_limiter.get_io_rate_limit(), 0);
        let cold = StorageRuntimeConfig::new(&controller.get_current().storage);
        assert_eq!(
            runtime.read_reschedule().snapshot(),
            cold.read_reschedule().snapshot()
        );
        assert_ne!(old_reschedule, runtime.read_reschedule().snapshot());
        let mut request = kvproto::kvrpcpb::Context::default();
        request.set_committed_locks(vec![1]);
        request.set_resolved_locks(vec![2]);
        let mut old_request = request.clone();
        old_policy.filter(&mut old_request);
        assert!(old_request.get_committed_locks().is_empty());
        runtime.lock_hints().filter(&mut request);
        assert_eq!(request.get_committed_locks(), &[1]);
        assert!(request.get_resolved_locks().is_empty());
        assert!(!controller.runtime_state_uncertain());
    }

    #[test]
    fn test_reload_updates_live_max_ts_error_policy_but_rejects_deferred_drift() {
        use concurrency_manager::{ActionOnInvalidMaxTs, TsoProvider};

        use crate::config::reload::{ReloadCandidate, ReloadError};

        struct FixedTso;
        impl TsoProvider for FixedTso {
            fn get_tso(&self) -> pd_client::PdFuture<txn_types::TimeStamp> {
                Box::pin(async { Ok(txn_types::TimeStamp::compose(1000, 0)) })
            }
        }
        let (mut cfg, _dir) = TikvConfig::with_tmp().unwrap();
        cfg.storage.max_ts.action_on_invalid_update = "log".into();
        cfg.validate().unwrap();
        let cm = ConcurrencyManager::new_with_config(
            txn_types::TimeStamp::zero(),
            std::time::Duration::from_secs(1),
            ActionOnInvalidMaxTs::Log,
            Some(Arc::new(FixedTso)),
            cfg.storage.max_ts.max_drift.0,
            false,
        );
        cm.set_max_ts_limit(txn_types::TimeStamp::compose(1000, 0));
        cm.update_max_ts(
            txn_types::TimeStamp::compose(1_000_000, 0),
            "test".to_owned(),
        )
        .unwrap();
        let storage = TestStorageBuilderApiV1::new(MockLockManager::new())
            .config(cfg.storage.clone())
            .build()
            .unwrap();
        let controller = ConfigController::new(cfg);
        controller.register(
            Module::Storage,
            Box::new(StorageConfigManager::new(
                storage.get_engine(),
                cm.clone(),
                Arc::new(IoRateLimiter::new_for_test()),
                storage.get_scheduler(),
                storage.get_runtime_config(),
                false,
            )),
        );
        let apply = |drift| {
            controller.reload::<_, ()>(|current| {
                let mut config = current.clone();
                config.storage.max_ts.action_on_invalid_update = "error".into();
                if drift {
                    config.storage.max_ts.max_drift = ReadableDuration::secs(365);
                }
                Ok(ReloadCandidate {
                    config,
                    restart_required: Vec::new(),
                    metadata: (),
                })
            })
        };
        assert_eq!(
            apply(true).unwrap_err(),
            ReloadError::RestartRequired(vec!["storage.max-ts.max-drift".into(),])
        );
        apply(false).unwrap();
        cm.update_max_ts(
            txn_types::TimeStamp::compose(2_000_000, 0),
            "test".to_owned(),
        )
        .unwrap_err();
        assert!(!controller.runtime_state_uncertain());
    }

    #[test]
    fn test_online_lock_hint_policies_validate_and_replace_together() {
        let (mut cfg, _dir) = TikvConfig::with_tmp().unwrap();
        cfg.validate().unwrap();
        let storage = TestStorageBuilderApiV1::new(MockLockManager::new())
            .config(cfg.storage.clone())
            .build()
            .unwrap();
        let runtime = storage.get_runtime_config();
        let original = runtime.lock_hints().snapshot();
        let controller = ConfigController::new(cfg);
        controller.register(
            Module::Storage,
            Box::new(StorageConfigManager::new(
                storage.get_engine(),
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
        runtime.lock_hints().filter(&mut after);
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
        runtime.lock_hints().filter(&mut unchanged);
        assert_eq!(unchanged, after);

        controller
            .update_config("storage.resolved-locks-allowed-origins", "*")
            .unwrap();
        runtime.lock_hints().filter(&mut context);
        assert_eq!(context.get_committed_locks(), &[1]);
        assert_eq!(context.get_resolved_locks(), &[2]);
    }

    #[test]
    fn test_dispatch_updates_only_its_scheduler_extra_cf_scan_mode() {
        let storage = TestStorageBuilderApiV1::new(MockLockManager::new())
            .config(Config::default())
            .build()
            .unwrap();
        let scheduler = storage.get_scheduler();
        let other_storage = TestStorageBuilderApiV1::new(MockLockManager::new())
            .config(Config::default())
            .build()
            .unwrap();
        let other_scheduler = other_storage.get_scheduler();
        let mut mgr = StorageConfigManager::new(
            storage.get_engine(),
            storage.get_concurrency_manager(),
            Arc::new(IoRateLimiter::new_for_test()),
            scheduler.clone(),
            storage.get_runtime_config(),
            false,
        );

        assert_eq!(scheduler.extra_cf_scan_mode(), ExtraCfScanMode::Both);
        assert_eq!(other_scheduler.extra_cf_scan_mode(), ExtraCfScanMode::Both);

        let mut change = ConfigChange::default();
        change.insert(
            "extra_cf_scan_mode".to_owned(),
            ConfigValue::String("pruned".to_owned()),
        );
        mgr.dispatch(change).unwrap();
        assert_eq!(scheduler.extra_cf_scan_mode(), ExtraCfScanMode::Pruned);
        assert_eq!(other_scheduler.extra_cf_scan_mode(), ExtraCfScanMode::Both);

        let mut change = ConfigChange::default();
        change.insert(
            "extra_cf_scan_mode".to_owned(),
            ConfigValue::String("both".to_owned()),
        );
        mgr.dispatch(change).unwrap();
        assert_eq!(scheduler.extra_cf_scan_mode(), ExtraCfScanMode::Both);
        assert_eq!(other_scheduler.extra_cf_scan_mode(), ExtraCfScanMode::Both);

        let mut change = ConfigChange::default();
        change.insert(
            "extra_cf_scan_mode".to_owned(),
            ConfigValue::String("legacy".to_owned()),
        );
        mgr.dispatch(change).unwrap();
        assert_eq!(scheduler.extra_cf_scan_mode(), ExtraCfScanMode::Legacy);
        assert_eq!(other_scheduler.extra_cf_scan_mode(), ExtraCfScanMode::Both);
    }

    #[test]
    fn test_storage_cfg_update_block_cache_on_unsupported_engine() {
        let (mut cfg, _dir) = TikvConfig::with_tmp().unwrap();
        cfg.storage.block_cache.capacity = Some(ReadableSize::kb(1024).into());
        cfg.validate().unwrap();
        let use_separated_scheduler_pool = cfg.storage.use_separated_scheduler_pool;

        let storage = TestStorageBuilderApiV1::from_engine_and_lock_mgr(
            TestEngineBuilder::new().build().unwrap(),
            MockLockManager::new(),
        )
        .config(cfg.storage.clone())
        .build()
        .unwrap();
        let scheduler = storage.get_scheduler();

        let cfg_controller = ConfigController::new(cfg);
        cfg_controller.register(
            Module::Storage,
            Box::new(StorageConfigManager::new(
                storage.get_engine(),
                storage.get_concurrency_manager(),
                Arc::new(IoRateLimiter::new_for_test()),
                scheduler.clone(),
                storage.get_runtime_config(),
                use_separated_scheduler_pool,
            )),
        );

        assert!(storage.get_engine().get_kvengine().is_none());
        assert!(
            cfg_controller
                .update_config("storage.block-cache.capacity", "2MB")
                .is_err()
        );
    }
}
