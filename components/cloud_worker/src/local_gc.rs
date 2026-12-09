// Copyright 2025 PingCAP, Inc.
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
