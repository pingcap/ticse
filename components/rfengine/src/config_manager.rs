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
    fn precheck_reload(&self, change: &ConfigChange) -> online_config::Result<ConfigChange> {
        let supported: &[&str] = if self.engine.lightweight_backup_available {
            &["lightweight_backup"]
        } else {
            &[]
        };
        // dispatch waits for the existing DFS-worker transition callback. It
        // acknowledges enablement, not backup health or durable WAL upload.
        Ok(online_config::unsupported_reload_changes(change, supported))
    }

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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_reload_without_startup_dfs_worker_requires_restart_without_application() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::RfEngineConfig::new(128 * 1024);
        config.lightweight_backup = false;
        let engine = RfEngine::open(dir.path(), &config, None, None).unwrap();
        let manager = RfEngineConfigManager::new(engine.clone());
        let change =
            ConfigChange::from([("lightweight_backup".to_owned(), ConfigValue::Bool(true))]);
        assert_eq!(manager.precheck_reload(&change).unwrap(), change);
        assert!(!engine.is_lightweight_backup_enabled());
        engine.close_writer();
        engine.stop_worker(false);
    }
}
