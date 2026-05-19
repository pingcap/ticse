// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Kvengine online config manager.

use std::convert::TryInto;

use online_config::{ConfigChange, ConfigManager, ConfigValue, Result as CfgResult};
use tikv_util::config::{AbsoluteOrPercentSize, ReadableSize};

use crate::{context::IaCtx, ia::util::IaConfig};

pub struct KvEngineConfigManager {
    ia_ctx: IaCtx,
    ia_config: IaConfig,
}

impl KvEngineConfigManager {
    pub fn new(ia_ctx: IaCtx, ia_config: IaConfig) -> Self {
        Self { ia_ctx, ia_config }
    }
}

impl ConfigManager for KvEngineConfigManager {
    fn dispatch(&mut self, mut change: ConfigChange) -> CfgResult<()> {
        if let Some(ConfigValue::Module(mut ia_change)) = change.remove("ia") {
            let mem_cap: Option<AbsoluteOrPercentSize> = ia_change
                .remove("mem_cap")
                .map(TryInto::try_into)
                .transpose()?;
            let disk_cap: Option<AbsoluteOrPercentSize> = ia_change
                .remove("disk_cap")
                .map(TryInto::try_into)
                .transpose()?;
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
                    if mem_cap.is_some() || disk_cap.is_some() {
                        let mut ia_config = self.ia_config.clone();
                        if let Some(mem_cap) = mem_cap {
                            ia_config.mem_cap = mem_cap;
                        }
                        if let Some(disk_cap) = disk_cap {
                            ia_config.disk_cap = disk_cap;
                        }
                        ia_mgr.update_cache_capacity(ia_config.mem_cap, ia_config.disk_cap)?;
                        self.ia_config = ia_config;
                    }
                    if let Some(max_throughput) = remote_read_max_throughput {
                        ia_mgr.update_remote_read_rate_limit(max_throughput);
                    }
                    if let Some(max_throughput) = local_write_max_throughput {
                        ia_mgr.update_local_write_rate_limit(max_throughput);
                    }
                }
                IaCtx::Disabled => {
                    if mem_cap.is_some() || disk_cap.is_some() {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::InvalidInput,
                            "IA cache capacity can not be updated because IA is disabled",
                        )
                        .into());
                    }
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
