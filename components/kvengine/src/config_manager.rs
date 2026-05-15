// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Kvengine online config manager.

use online_config::{ConfigChange, ConfigManager, ConfigValue, Result as CfgResult};
use tikv_util::config::ReadableSize;

use crate::context::IaCtx;

pub struct KvEngineConfigManager {
    ia_ctx: IaCtx,
}

impl KvEngineConfigManager {
    pub fn new(ia_ctx: IaCtx) -> Self {
        Self { ia_ctx }
    }
}

impl ConfigManager for KvEngineConfigManager {
    fn dispatch(&mut self, mut change: ConfigChange) -> CfgResult<()> {
        if let Some(ConfigValue::Module(mut ia_change)) = change.remove("ia") {
            let remote_read_max_throughput = ia_change
                .remove("remote_read_max_throughput")
                .map(ReadableSize::from);
            let local_write_max_throughput = ia_change
                .remove("local_write_max_throughput")
                .map(ReadableSize::from);
            if !ia_change.is_empty() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("unsupported kvengine.ia online config: {ia_change:?}"),
                )
                .into());
            }

            match &self.ia_ctx {
                IaCtx::Enabled(ia_mgr, _) => {
                    if let Some(max_throughput) = remote_read_max_throughput {
                        ia_mgr.update_remote_read_rate_limit(max_throughput);
                    }
                    if let Some(max_throughput) = local_write_max_throughput {
                        ia_mgr.update_local_write_rate_limit(max_throughput);
                    }
                }
                IaCtx::Disabled => {
                    if remote_read_max_throughput.is_some() || local_write_max_throughput.is_some()
                    {
                        warn!("skip updating IA IO rate limiter because IA is disabled");
                    }
                }
            }
        }
        if !change.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("unsupported kvengine online config: {change:?}"),
            )
            .into());
        }
        Ok(())
    }
}
