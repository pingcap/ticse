// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use online_config::{ConfigChange, ConfigManager, ConfigValue};
use slog_global::info;

use crate::RfEngine;

/// Applies the online rfengine configuration supported by the running engine.
pub struct RfEngineConfigManager {
    engine: RfEngine,
}

impl RfEngineConfigManager {
    /// Creates a config manager for `engine`.
    pub fn new(engine: RfEngine) -> Self {
        Self { engine }
    }
}

impl ConfigManager for RfEngineConfigManager {
    fn dispatch(&mut self, change: ConfigChange) -> online_config::Result<()> {
        let Some(ConfigValue::Bool(enabled)) = change.get("lightweight_backup") else {
            return Ok(());
        };
        futures::executor::block_on(self.engine.set_lightweight_backup_enabled(*enabled))?;
        info!(
            "rfengine online config changed";
            "lightweight_backup" => enabled,
        );
        Ok(())
    }

    fn dry_run(&self, change: &ConfigChange) -> ConfigChange {
        let mut accepted = change.clone();
        if let Some(ConfigValue::Bool(enabled)) = change.get("lightweight_backup") {
            if !self.engine.can_set_lightweight_backup_enabled(*enabled) {
                accepted.remove("lightweight_backup");
            }
        }
        accepted
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use kvengine::dfs::InMemFs;
    use online_config::{ConfigChange, ConfigManager, ConfigValue};

    use super::RfEngineConfigManager;
    use crate::{RfEngine, RfEngineConfig};

    #[test]
    fn test_dry_run_follows_lightweight_backup_support() {
        let mut change = ConfigChange::new();
        change.insert("lightweight_backup".to_owned(), ConfigValue::Bool(true));

        // Without a DFS worker, `dispatch` cannot turn lightweight backup on.
        let dir = tempfile::tempdir().unwrap();
        let cfg = RfEngineConfig::new(128 * 1024);
        let engine = RfEngine::open(dir.path(), &cfg, None, None).unwrap();
        let mut manager = RfEngineConfigManager::new(engine);
        assert!(manager.dry_run(&change).is_empty());
        manager.dispatch(change.clone()).unwrap_err();

        // It can with a DFS worker and an async WAL writer.
        let dir = tempfile::tempdir().unwrap();
        let wal_sync_dir = tempfile::tempdir().unwrap();
        let mut cfg = RfEngineConfig::new(128 * 1024);
        cfg.wal_sync_dir = wal_sync_dir.path().to_str().unwrap().to_owned();
        let dfs = Arc::new(InMemFs::new());
        let engine = RfEngine::open(dir.path(), &cfg, None, Some(dfs)).unwrap();
        let manager = RfEngineConfigManager::new(engine.clone());
        assert_eq!(manager.dry_run(&change), change);

        // It cannot once the DFS worker thread has exited, as after a sync
        // failure: the worker does not restart.
        engine
            .dfs_worker_exited
            .store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(manager.dry_run(&change).is_empty());
    }
}
