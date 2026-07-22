// Copyright 2026 PingCAP, Inc.

use std::sync::Arc;

use file_system::IoRateLimiter;
use tikv::{
    config::*,
    storage::{
        TestEngineBuilder, TestStorageBuilderApiV1, config_manager::StorageConfigManager,
        lock_manager::MockLockManager,
    },
};
use tikv_util::config::ReadableDuration;

#[test]
fn test_storage_cfg_update_txn_file_lock_limit() {
    let (mut cfg, _dir) = TikvConfig::with_tmp().unwrap();
    cfg.storage.max_txn_file_locks_per_region = 1;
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
    assert_eq!(scheduler.get_max_txn_file_locks_per_region(), 1);
    assert_eq!(
        scheduler.get_async_resolve_lock_batch_interval(),
        ReadableDuration::millis(500).0
    );

    let cfg_controller = ConfigController::new(cfg);
    cfg_controller.register(
        Module::Storage,
        Box::new(StorageConfigManager::new(
            storage.get_engine(),
            storage.get_concurrency_manager(),
            Arc::new(IoRateLimiter::new_for_test()),
            scheduler.clone(),
            storage.get_batch_get_fairness_checkpoint_keys(),
            storage.get_scan_fairness_checkpoint_entries(),
            use_separated_scheduler_pool,
        )),
    );

    cfg_controller
        .update_config("storage.max-txn-file-locks-per-region", "2")
        .unwrap();
    assert_eq!(scheduler.get_max_txn_file_locks_per_region(), 2);
    assert_eq!(
        cfg_controller
            .get_current()
            .storage
            .max_txn_file_locks_per_region,
        2
    );

    cfg_controller
        .update_config("storage.max-txn-file-locks-per-region", "0")
        .unwrap();
    assert_eq!(scheduler.get_max_txn_file_locks_per_region(), 0);
    assert_eq!(
        cfg_controller
            .get_current()
            .storage
            .max_txn_file_locks_per_region,
        0
    );

    cfg_controller
        .update_config("storage.scheduler-async-resolve-lock-batch-interval", "0s")
        .unwrap();
    assert_eq!(
        scheduler.get_async_resolve_lock_batch_interval(),
        ReadableDuration::ZERO.0
    );
    assert_eq!(
        cfg_controller
            .get_current()
            .storage
            .scheduler_async_resolve_lock_batch_interval,
        ReadableDuration::ZERO
    );
}
