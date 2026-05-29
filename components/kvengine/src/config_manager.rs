// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Kvengine online config manager.

use std::sync::Arc;

use online_config::{ConfigChange, ConfigManager, ConfigValue, OnlineConfig, Result as CfgResult};
use slog_global::warn;
use tikv_util::config::VersionTrack;

use crate::{config::Config as KvEngineConfig, context::IaCtx};

pub struct KvEngineConfigManager {
    config: Arc<VersionTrack<KvEngineConfig>>,
    ia_ctx: IaCtx,
}

impl KvEngineConfigManager {
    pub fn new(config: Arc<VersionTrack<KvEngineConfig>>, ia_ctx: IaCtx) -> Self {
        Self { config, ia_ctx }
    }
}

impl ConfigManager for KvEngineConfigManager {
    fn dispatch(&mut self, mut change: ConfigChange) -> CfgResult<()> {
        if change.is_empty() {
            return Ok(());
        }
        warn!(
            "kvengine online config changed";
            "change" => ?change,
        );
        let mut new_config = self.config.value().clone();
        new_config.update(change.clone())?;

        let ia_side_effects = if let Some(ConfigValue::Module(mut ia_change)) = change.remove("ia")
        {
            let mem_cap_changed = ia_change.remove("mem_cap").is_some();
            let disk_cap_changed = ia_change.remove("disk_cap").is_some();
            let remote_read_max_throughput = ia_change
                .remove("remote_read_max_throughput")
                .map(|_| new_config.ia.remote_read_max_throughput);
            let local_write_max_throughput = ia_change
                .remove("local_write_max_throughput")
                .map(|_| new_config.ia.local_write_max_throughput);
            // Reject unknown or non-online IA fields that should not reach runtime.
            if !ia_change.is_empty() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("unsupported kvengine.ia online config: {ia_change:?}"),
                )
                .into());
            }
            Some((
                mem_cap_changed,
                disk_cap_changed,
                remote_read_max_throughput,
                local_write_max_throughput,
            ))
        } else {
            None
        };

        if let Some((
            mem_cap_changed,
            disk_cap_changed,
            remote_read_max_throughput,
            local_write_max_throughput,
        )) = ia_side_effects
        {
            match &self.ia_ctx {
                IaCtx::Enabled(ia_mgr, _) => {
                    if mem_cap_changed || disk_cap_changed {
                        ia_mgr
                            .update_cache_capacity(new_config.ia.mem_cap, new_config.ia.disk_cap)?;
                    }
                    if let Some(max_throughput) = remote_read_max_throughput {
                        ia_mgr.update_remote_read_rate_limit(max_throughput);
                    }
                    if let Some(max_throughput) = local_write_max_throughput {
                        ia_mgr.update_local_write_rate_limit(max_throughput);
                    }
                }
                IaCtx::Disabled => {
                    if mem_cap_changed || disk_cap_changed {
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

        self.config.update(|config| -> CfgResult<()> {
            *config = new_config;
            Ok(())
        })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use online_config::{ConfigValue, OnlineConfig};
    use tikv_util::config::ReadableDuration;

    use super::*;

    fn new_manager(
        cfg: KvEngineConfig,
    ) -> (Arc<VersionTrack<KvEngineConfig>>, KvEngineConfigManager) {
        let track = Arc::new(VersionTrack::new(cfg));
        let mgr = KvEngineConfigManager::new(track.clone(), IaCtx::Disabled);
        (track, mgr)
    }

    #[test]
    fn test_dispatch_applies_online_fields_to_snapshot() {
        let cfg = KvEngineConfig::default();
        let (track, mut mgr) = new_manager(cfg.clone());

        // Build a ConfigChange by diffing two configs. This catches drift
        // between the fields the OnlineConfig derive emits and what the
        // snapshot actually carries — the manager itself just forwards.
        let mut new_cfg = cfg.clone();
        new_cfg.remote_worker_addr = "http://worker:1".into();
        new_cfg.remote_coprocessor_addr = "http://cop:2".into();
        new_cfg.remote_coprocessor_min_blocks_size = 4096;
        new_cfg.remote_coprocessor_num_ranges = 8;
        new_cfg.remote_coprocessor_min_process_duration =
            cfg.remote_coprocessor_min_process_duration + ReadableDuration::millis(1);
        let change: ConfigChange = cfg.diff(&new_cfg);
        assert!(!change.is_empty(), "diff must include the online fields");

        mgr.dispatch(change).unwrap();

        let live = track.value();
        assert_eq!(live.remote_worker_addr, "http://worker:1");
        assert_eq!(live.remote_coprocessor_addr, "http://cop:2");
        assert_eq!(live.remote_coprocessor_min_blocks_size, 4096);
        assert_eq!(live.remote_coprocessor_num_ranges, 8);
        assert_eq!(
            live.remote_coprocessor_min_process_duration,
            new_cfg.remote_coprocessor_min_process_duration
        );
    }

    #[test]
    fn test_dispatch_partial_change_leaves_others_untouched() {
        let mut cfg = KvEngineConfig::default();
        cfg.remote_worker_addr = "init".into();
        cfg.remote_coprocessor_addr = "init".into();
        cfg.remote_coprocessor_min_blocks_size = 1;
        cfg.remote_coprocessor_num_ranges = 2;
        let (track, mut mgr) = new_manager(cfg);

        let mut change = ConfigChange::new();
        change.insert(
            "remote_coprocessor_min_blocks_size".to_string(),
            ConfigValue::Usize(99),
        );
        mgr.dispatch(change).unwrap();

        let live = track.value();
        assert_eq!(live.remote_worker_addr, "init");
        assert_eq!(live.remote_coprocessor_addr, "init");
        assert_eq!(live.remote_coprocessor_min_blocks_size, 99);
        assert_eq!(live.remote_coprocessor_num_ranges, 2);
    }

    #[test]
    fn test_dispatch_empty_change_is_noop() {
        let cfg = KvEngineConfig::default();
        let (track, mut mgr) = new_manager(cfg.clone());

        mgr.dispatch(ConfigChange::new()).unwrap();
        assert_eq!(track.value().remote_worker_addr, cfg.remote_worker_addr);
    }

    #[test]
    fn test_dispatch_rejects_unknown_ia_subkey() {
        let cfg = KvEngineConfig::default();
        let (track, mut mgr) = new_manager(cfg.clone());
        let snapshot_before = track.value().clone();

        let mut ia_change = ConfigChange::new();
        ia_change.insert(
            "remote_read_max_throughput".to_string(),
            ConfigValue::Size(99),
        );
        ia_change.insert("unknown_field".to_string(), ConfigValue::Size(1));
        let mut change = ConfigChange::new();
        change.insert("ia".to_string(), ConfigValue::Module(ia_change));

        let err = mgr.dispatch(change).unwrap_err();
        assert!(
            err.to_string().contains("unknown_field"),
            "expected reject for unknown ia subkey, got: {}",
            err
        );
        // Snapshot must not change when validation fails, otherwise IaManager
        // and snapshot can drift on partial-success paths.
        assert_eq!(*track.value(), snapshot_before);
    }

    #[test]
    fn test_dispatch_rejects_capacity_change_when_ia_disabled() {
        let cfg = KvEngineConfig::default();
        let (track, mut mgr) = new_manager(cfg.clone());
        let snapshot_before = track.value().clone();

        let mut ia_change = ConfigChange::new();
        ia_change.insert("mem_cap".to_string(), ConfigValue::Size(1024));
        let mut change = ConfigChange::new();
        change.insert("ia".to_string(), ConfigValue::Module(ia_change));

        let err = mgr.dispatch(change).unwrap_err();
        assert!(
            err.to_string()
                .contains("IA cache capacity can not be updated because IA is disabled"),
            "expected reject for disabled IA cache update, got: {}",
            err
        );
        assert_eq!(*track.value(), snapshot_before);
    }
}
