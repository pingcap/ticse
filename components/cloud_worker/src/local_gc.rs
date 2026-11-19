// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{path::PathBuf, sync::Arc};

use kvengine::ia::{
    gc::{IaFileGcState, IaGcConfig, IaGcRunner},
    manager::IaManager,
};
use tikv_util::{config::ReadableDuration, info};

use crate::worker_limiter::WorkerLifecycle;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct LocalGcConfig {
    pub interval: ReadableDuration,
    pub ia: IaGcConfig,
}

impl Default for LocalGcConfig {
    fn default() -> Self {
        Self {
            interval: ReadableDuration::hours(1),
            ia: IaGcConfig::default(),
        }
    }
}

pub struct LocalGcRunner {
    config: LocalGcConfig,
    ia_runner: IaGcRunner,
}

impl LocalGcRunner {
    pub fn new(config: LocalGcConfig, ia_mgr: IaManager, meta_paths: Arc<Vec<PathBuf>>) -> Self {
        let ia_runner = IaGcRunner::new(config.ia.clone(), ia_mgr.clone(), meta_paths);
        Self { config, ia_runner }
    }

    pub(crate) fn run(&mut self, lifecycle: WorkerLifecycle) {
        info!("worker gc runner start"; "config" => ?self.config);

        while lifecycle.is_accepting() {
            self.ia_runner.run(|_| IaFileGcState::NotLive);

            if lifecycle.wait_closed_timeout(self.config.interval.0) {
                break;
            }
        }

        info!("worker gc runner stopped");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn meta_lifetime_controls_worker_not_live_meta_lifetime() {
        let config: LocalGcConfig = toml::from_str(
            r#"
interval = "1h"

[ia]
meta-lifetime = "2h"
"#,
        )
        .unwrap();

        assert_eq!(config.ia.meta_lifetime, ReadableDuration::hours(2));
    }
}
