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

use std::sync::{Arc, Barrier, Mutex};

use online_config::{ConfigManager, Result as CfgResult};

use super::*;
use crate::config::{LogConfigManager, Module};

struct Manager {
    name: &'static str,
    calls: Arc<Mutex<Vec<&'static str>>>,
    supported: bool,
    fail: bool,
    panic: bool,
    controller: ConfigController,
}

impl ConfigManager for Manager {
    fn precheck_reload(&self, change: &ConfigChange) -> CfgResult<ConfigChange> {
        Ok(if self.supported {
            ConfigChange::new()
        } else {
            change.clone()
        })
    }

    fn dispatch(&mut self, _: ConfigChange) -> CfgResult<()> {
        // A callback may read the controller without deadlocking.
        self.controller.get_current();
        self.calls.lock().unwrap().push(self.name);
        assert!(!self.panic, "test dispatch panic");
        if self.fail {
            return Err("test dispatch failure".into());
        }
        Ok(())
    }
}

fn fixture() -> (ConfigController, tempfile::TempDir) {
    let (mut config, dir) = TikvConfig::with_tmp().unwrap();
    config.cfg_path = dir.path().join("published.toml").display().to_string();
    config.validate().unwrap();
    (ConfigController::new(config), dir)
}

fn reload(
    controller: &ConfigController,
    edit: impl FnOnce(&mut TikvConfig),
) -> Result<ReloadOutcome<()>, ReloadError<()>> {
    controller.reload(|current| {
        let mut config = current.clone();
        edit(&mut config);
        Ok(ReloadCandidate {
            config,
            restart_required: Vec::new(),
            metadata: (),
        })
    })
}

fn register(
    controller: &ConfigController,
    module: Module,
    name: &'static str,
    calls: &Arc<Mutex<Vec<&'static str>>>,
    supported: bool,
    fail: bool,
    panic: bool,
) {
    controller.register(
        module,
        Box::new(Manager {
            name,
            calls: calls.clone(),
            supported,
            fail,
            panic,
            controller: controller.clone(),
        }),
    );
}

#[test]
fn test_reload_rejects_mixed_static_and_dynamic_changes_before_dispatch() {
    let (controller, _dir) = fixture();
    let calls = Arc::default();
    register(&controller, Module::Log, "log", &calls, true, false, false);
    let original = controller.get_current();
    let error = reload(&controller, |config| {
        config.log.level = slog::Level::Debug.into();
        config.security.master_key.cipher_text = "secret".into();
    })
    .unwrap_err();
    assert_eq!(
        error,
        ReloadError::RestartRequired(vec!["security.master-key.cipher-text".into()])
    );
    assert!(calls.lock().unwrap().is_empty());
    assert_eq!(controller.get_current(), original);
    assert!(!controller.runtime_state_uncertain());
}

#[test]
fn test_reload_validates_candidate_before_restart_classification() {
    let (controller, _dir) = fixture();
    assert_eq!(
        reload(&controller, |config| {
            config.storage.range_scan_max_time_slice_us = 0;
            config.security.master_key.cipher_text = "secret".into();
        })
        .unwrap_err(),
        ReloadError::InvalidConfig
    );
    assert!(!controller.runtime_state_uncertain());
}

#[test]
fn test_reload_runtime_precheck_error_leaves_all_managers_untouched() {
    struct InvalidManager;
    impl ConfigManager for InvalidManager {
        fn precheck_reload(&self, _: &ConfigChange) -> CfgResult<ConfigChange> {
            Err("runtime-specific precondition".into())
        }

        fn dispatch(&mut self, _: ConfigChange) -> CfgResult<()> {
            panic!("precheck rejection must not dispatch");
        }
    }
    let (controller, _dir) = fixture();
    let original = controller.get_current();
    let calls = Arc::default();
    register(&controller, Module::Log, "log", &calls, true, false, false);
    controller.register(Module::Storage, Box::new(InvalidManager));
    assert_eq!(
        reload(&controller, |config| {
            config.log.level = slog::Level::Debug.into();
            config.storage.enable_get_in_read_pool = true;
        })
        .unwrap_err(),
        ReloadError::InvalidConfig
    );
    assert!(calls.lock().unwrap().is_empty());
    assert_eq!(controller.get_current(), original);
    assert!(!controller.runtime_state_uncertain());
}

#[test]
fn test_reload_missing_and_default_deny_managers_apply_nothing() {
    for registered in [false, true] {
        let (controller, _dir) = fixture();
        let calls = Arc::default();
        if registered {
            register(&controller, Module::Log, "log", &calls, false, false, false);
        }
        assert_eq!(
            reload(&controller, |config| config.log.level =
                slog::Level::Debug.into())
            .unwrap_err(),
            ReloadError::RestartRequired(vec!["log.level".into()])
        );
        assert!(calls.lock().unwrap().is_empty());
    }
}

#[test]
fn test_reload_reports_serde_module_names_and_early_consumer_changes() {
    let (controller, _dir) = fixture();
    assert_eq!(
        reload(&controller, |config| {
            config.raft_store.raft_log_gc_threshold += 1;
            config.backup_stream.num_threads += 1;
        })
        .unwrap_err(),
        ReloadError::RestartRequired(vec![
            "log-backup.num-threads".into(),
            "raftstore.raft-log-gc-threshold".into(),
        ])
    );
    let result = controller.reload::<_, ()>(|current| {
        Ok(ReloadCandidate {
            config: current.clone(),
            restart_required: vec!["memory-usage-limit".into()],
            metadata: (),
        })
    });
    assert_eq!(
        result.unwrap_err(),
        ReloadError::RestartRequired(vec!["memory-usage-limit".into()])
    );
}

#[test]
fn test_reload_orders_dispatch_and_retains_only_completed_modules_on_failure() {
    for panic in [false, true] {
        let (controller, _dir) = fixture();
        let calls = Arc::default();
        register(&controller, Module::Log, "log", &calls, true, false, false);
        register(
            &controller,
            Module::Storage,
            "storage",
            &calls,
            true,
            !panic,
            panic,
        );
        let old_storage = controller.get_current().storage;
        let attempt = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            reload(&controller, |config| {
                config.log.level = slog::Level::Debug.into();
                config.storage.enable_get_in_read_pool = !config.storage.enable_get_in_read_pool;
            })
        }));
        if panic {
            attempt.unwrap_err();
        } else {
            assert_eq!(attempt.unwrap().unwrap_err(), ReloadError::ApplyFailed);
        }
        assert_eq!(*calls.lock().unwrap(), ["log", "storage"]);
        assert_eq!(
            controller.get_current().log.level,
            slog::Level::Debug.into()
        );
        assert_eq!(controller.get_current().storage, old_storage);
        assert!(controller.runtime_state_uncertain());
        assert_eq!(
            reload(&controller, |_| {}).unwrap_err(),
            ReloadError::RuntimeStateUncertain
        );
        // A later successful legacy update cannot clear uncertainty.
        controller.update_config("log.level", "info").unwrap();
        assert!(controller.runtime_state_uncertain());
    }
}

#[test]
fn test_reload_success_is_non_persisting_and_rechecks_each_attempt() {
    let (controller, dir) = fixture();
    let calls = Arc::default();
    register(&controller, Module::Log, "log", &calls, true, false, false);
    let path = controller.get_current().cfg_path;
    std::fs::write(&path, "published config").unwrap();
    let last = dir.path().join("last_tikv.toml");
    std::fs::write(&last, "persisted config").unwrap();
    let outcome = reload(&controller, |config| {
        config.log.level = slog::Level::Debug.into()
    })
    .unwrap();
    assert_eq!(outcome.changed_fields, ["log.level"]);
    assert!(!controller.runtime_state_uncertain());
    assert!(
        reload(&controller, |_| {})
            .unwrap()
            .changed_fields
            .is_empty()
    );
    assert_eq!(*calls.lock().unwrap(), ["log"]);
    let error = controller.reload::<(), _>(|_| Err("fresh snapshot mismatch"));
    assert_eq!(
        error.unwrap_err(),
        ReloadError::Resolve("fresh snapshot mismatch")
    );
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "published config");
    assert_eq!(std::fs::read_to_string(last).unwrap(), "persisted config");
}

#[test]
fn test_legacy_missing_or_unproven_manager_taints_even_unchanged_reload() {
    for registered in [false, true] {
        let (controller, _dir) = fixture();
        let calls = Arc::default();
        if registered {
            register(&controller, Module::Log, "log", &calls, false, false, false);
        }
        controller.update_config("log.level", "debug").unwrap();
        assert!(controller.runtime_state_uncertain());
        assert_eq!(
            reload(&controller, |_| {}).unwrap_err(),
            ReloadError::RuntimeStateUncertain
        );
    }
}

#[test]
fn test_legacy_persistence_failure_preserves_confirmed_runtime_application() {
    let (controller, _dir) = fixture();
    let calls = Arc::default();
    register(&controller, Module::Log, "log", &calls, true, false, false);
    let path = controller.get_current().cfg_path;
    std::fs::create_dir(&path).unwrap();
    controller.update_config("log.level", "debug").unwrap_err();
    assert_eq!(
        controller.get_current().log.level,
        slog::Level::Debug.into()
    );
    assert!(!controller.runtime_state_uncertain());
    assert!(
        reload(&controller, |_| {})
            .unwrap()
            .changed_fields
            .is_empty()
    );
}

#[test]
fn test_reload_serializes_resolution_with_post_and_other_reload() {
    for post in [false, true] {
        let (controller, _dir) = fixture();
        let calls = Arc::default();
        register(&controller, Module::Log, "log", &calls, true, false, false);
        register(
            &controller,
            Module::Storage,
            "storage",
            &calls,
            true,
            false,
            false,
        );
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let first = {
            let controller = controller.clone();
            let entered = entered.clone();
            let release = release.clone();
            std::thread::spawn(move || {
                controller
                    .reload::<_, ()>(|current| {
                        entered.wait();
                        release.wait();
                        let mut config = current.clone();
                        config.log.level = slog::Level::Debug.into();
                        Ok(ReloadCandidate {
                            config,
                            restart_required: Vec::new(),
                            metadata: (),
                        })
                    })
                    .unwrap();
            })
        };
        entered.wait();
        controller.writer.try_lock().unwrap_err();
        // Readers do not wait behind IO/resolution.
        controller.get_current();
        let second = {
            let controller = controller.clone();
            std::thread::spawn(move || {
                if post {
                    controller
                        .update_config("storage.enable-get-in-read-pool", "true")
                        .unwrap();
                } else {
                    reload(&controller, |config| {
                        assert_eq!(config.log.level, slog::Level::Debug.into());
                        config.storage.enable_get_in_read_pool = true;
                    })
                    .unwrap();
                }
            })
        };
        release.wait();
        first.join().unwrap();
        second.join().unwrap();
        assert_eq!(*calls.lock().unwrap(), ["log", "storage"]);
        assert!(controller.get_current().storage.enable_get_in_read_pool);
        assert!(!controller.runtime_state_uncertain());
    }
}

#[test]
fn test_log_precheck_is_default_deny_for_future_fields() {
    let change = ConfigChange::from([
        ("level".into(), ConfigValue::String("debug".into())),
        ("txn_info_logging".into(), ConfigValue::Bool(false)),
        ("future_field".into(), ConfigValue::Bool(true)),
    ]);
    let unsupported = LogConfigManager.precheck_reload(&change).unwrap();
    assert_eq!(unsupported.len(), 1);
    assert!(unsupported.contains_key("future_field"));
}

#[test]
fn test_reload_server_switches_match_cold_start_for_future_work() {
    use tikv_util::config::VersionTrack;

    use crate::{
        rpc_worker_pool::RpcTaskType,
        server::config::{RpcWorkerSwitches, ServerConfigManager, TxnProtocolAdmissionConfig},
    };

    struct CopManager;
    impl ConfigManager for CopManager {
        fn dispatch(&mut self, _: ConfigChange) -> CfgResult<()> {
            Ok(())
        }
    }
    let (controller, _dir) = fixture();
    let initial = controller.get_current();
    let switches = RpcWorkerSwitches::new(&initial.server.rpc_worker);
    let admission = TxnProtocolAdmissionConfig::new(initial.server.enable_txn_protocol_admission);
    controller.register(
        Module::Server,
        Box::new(ServerConfigManager::new(
            Arc::new(VersionTrack::new(initial.server.clone())),
            grpcio::ResourceQuota::new(None),
            admission.clone(),
            switches.clone(),
            Box::new(CopManager),
        )),
    );
    let enabled = !initial.server.enable_txn_protocol_admission;
    reload(&controller, |config| {
        config.server.enable_txn_protocol_admission = enabled;
        config.server.rpc_worker.request_enabled = true;
        config.server.rpc_worker.response_enabled = true;
    })
    .unwrap();
    assert_eq!(admission.is_enabled(), enabled);
    let cold = RpcWorkerSwitches::new(&controller.get_current().server.rpc_worker);
    for task in [RpcTaskType::StreamRecv, RpcTaskType::StreamSend] {
        assert_eq!(switches.enabled_for(task), cold.enabled_for(task));
    }
    assert!(!controller.runtime_state_uncertain());
}
