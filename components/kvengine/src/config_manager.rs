// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Kvengine online config manager.

use std::sync::Arc;

use online_config::{ConfigChange, ConfigManager, ConfigValue, Result as CfgResult};
use slog_global::warn;
use tikv_util::config::{ReadableDuration, ReadableSize};

use crate::{context::IaCtx, ia::transition::TransitionLimiter, options::Options};

pub struct KvEngineConfigManager {
    ia_ctx: IaCtx,
    opts: Arc<Options>,
}

#[derive(Default)]
struct IaSideEffects {
    remote_read_max_throughput: Option<ReadableSize>,
    local_write_max_throughput: Option<ReadableSize>,
    transition_max_throughput: Option<ReadableSize>,
    transition_max_regions: Option<usize>,
    transition_wait_timeout: Option<ReadableDuration>,
}

impl KvEngineConfigManager {
    pub fn new(ia_ctx: IaCtx, opts: Arc<Options>) -> Self {
        Self { ia_ctx, opts }
    }

    fn collect_ia_side_effects(mut ia_change: ConfigChange) -> CfgResult<IaSideEffects> {
        let remote_read_max_throughput = ia_change
            .remove("remote_read_max_throughput")
            .map(ReadableSize::from);
        let local_write_max_throughput = ia_change
            .remove("local_write_max_throughput")
            .map(ReadableSize::from);
        let transition_max_throughput = ia_change
            .remove("ia_to_standard_transition_max_throughput")
            .map(ReadableSize::from);
        let transition_max_regions = ia_change
            .remove("ia_to_standard_transition_max_regions")
            .map(usize::from);
        let transition_wait_timeout = ia_change
            .remove("ia_to_standard_transition_wait_timeout")
            .map(ReadableDuration::from);
        if !ia_change.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("unsupported kvengine.ia online config: {ia_change:?}"),
            )
            .into());
        }
        if transition_max_regions == Some(0) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "kvengine.ia.ia-to-standard-transition-max-regions should be >= 1",
            )
            .into());
        }
        if transition_wait_timeout
            .as_ref()
            .is_some_and(|timeout| timeout.0.is_zero())
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "kvengine.ia.ia-to-standard-transition-wait-timeout should be > 0",
            )
            .into());
        }
        Ok(IaSideEffects {
            remote_read_max_throughput,
            local_write_max_throughput,
            transition_max_throughput,
            transition_max_regions,
            transition_wait_timeout,
        })
    }

    fn apply_ia_side_effects(&self, side_effects: IaSideEffects) {
        let transition_limiter = self.ia_ctx.transition_limiter();
        Self::apply_transition_side_effects(&transition_limiter, &side_effects);

        match &self.ia_ctx {
            IaCtx::Enabled(ia_mgr, _) => {
                if let Some(max_throughput) = side_effects.remote_read_max_throughput {
                    ia_mgr.update_remote_read_rate_limit(max_throughput);
                }
                if let Some(max_throughput) = side_effects.local_write_max_throughput {
                    ia_mgr.update_local_write_rate_limit(max_throughput);
                }
            }
            IaCtx::Disabled(_) => {
                if side_effects.remote_read_max_throughput.is_some()
                    || side_effects.local_write_max_throughput.is_some()
                {
                    warn!("skip updating IA IO rate limiter because IA is disabled");
                }
            }
        }
    }

    fn apply_transition_side_effects(limiter: &TransitionLimiter, side_effects: &IaSideEffects) {
        if let Some(max_throughput) = side_effects.transition_max_throughput {
            limiter.update_max_throughput(max_throughput);
        }
        if let Some(max_regions) = side_effects.transition_max_regions {
            limiter.update_max_regions(max_regions);
        }
        if let Some(wait_timeout) = side_effects.transition_wait_timeout {
            limiter.update_wait_timeout(wait_timeout.0);
        }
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

        let ia_side_effects = if let Some(ConfigValue::Module(ia_change)) = change.remove("ia") {
            Some(Self::collect_ia_side_effects(ia_change)?)
        } else {
            None
        };
        let compaction_old_data_ratio = change
            .remove("compaction_old_data_ratio")
            .map(config_value_to_compaction_old_data_ratio)
            .transpose()?;
        let compaction_old_data_size = change
            .remove("compaction_old_data_size")
            .map(config_value_to_readable_size)
            .transpose()?;
        if !change.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("unsupported kvengine online config: {change:?}"),
            )
            .into());
        }

        if let Some(ratio) = compaction_old_data_ratio {
            self.opts.set_compaction_old_data_ratio(ratio);
        }
        if let Some(size) = compaction_old_data_size {
            self.opts.set_compaction_old_data_size(size.0);
        }
        if let Some(side_effects) = ia_side_effects {
            self.apply_ia_side_effects(side_effects);
        }
        Ok(())
    }
}

fn validate_compaction_old_data_ratio(ratio: f64) -> CfgResult<f64> {
    if !ratio.is_finite() || ratio <= 0.0 || ratio > 1.0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "compaction-old-data-ratio must be finite and in (0.0, 1.0]",
        )
        .into());
    }
    Ok(ratio)
}

fn config_value_to_compaction_old_data_ratio(value: ConfigValue) -> CfgResult<f64> {
    match value {
        ConfigValue::F64(ratio) => validate_compaction_old_data_ratio(ratio),
        other => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("compaction-old-data-ratio expects f64, got {other:?}"),
        )
        .into()),
    }
}

fn config_value_to_readable_size(value: ConfigValue) -> CfgResult<ReadableSize> {
    match value {
        ConfigValue::Size(size) => Ok(ReadableSize(size)),
        other => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("compaction-old-data-size expects size, got {other:?}"),
        )
        .into()),
    }
}

#[cfg(test)]
mod tests {
    use online_config::{ConfigChange, ConfigValue};
    use tikv_util::config::{ReadableDuration, ReadableSize};

    use super::*;
    use crate::{config::Config as KvEngineConfig, context::IaCtx};

    fn new_manager(cfg: &KvEngineConfig) -> (Arc<Options>, KvEngineConfigManager) {
        let opts = Arc::new(Options::default());
        let mgr = KvEngineConfigManager::new(IaCtx::disabled(&cfg.ia), opts.clone());
        (opts, mgr)
    }

    fn change_ia(ia_change: ConfigChange) -> ConfigChange {
        let mut change = ConfigChange::new();
        change.insert("ia".to_owned(), ConfigValue::Module(ia_change));
        change
    }

    #[test]
    fn test_dispatch_empty_change_is_noop() {
        let cfg = KvEngineConfig::default();
        let (opts, mut mgr) = new_manager(&cfg);

        mgr.dispatch(ConfigChange::new()).unwrap();
        assert_eq!(
            opts.compaction_old_data_ratio(),
            cfg.compaction_old_data_ratio
        );
    }

    #[test]
    fn test_dispatch_updates_ia_to_standard_transition_config() {
        let cfg = KvEngineConfig::default();
        let ia_ctx = IaCtx::disabled(&cfg.ia);
        let limiter = ia_ctx.transition_limiter();
        let opts = Arc::new(Options::default());
        let mut manager = KvEngineConfigManager::new(ia_ctx, opts);
        let mut ia_change = ConfigChange::new();
        ia_change.insert(
            "ia_to_standard_transition_max_throughput".to_owned(),
            ConfigValue::Size(0),
        );
        ia_change.insert(
            "ia_to_standard_transition_max_regions".to_owned(),
            ConfigValue::Usize(2),
        );
        ia_change.insert(
            "ia_to_standard_transition_wait_timeout".to_owned(),
            ConfigValue::Duration(120_000),
        );

        manager.dispatch(change_ia(ia_change)).unwrap();

        assert_eq!(limiter.remote_read_speed_limit(), f64::INFINITY);
        assert_eq!(limiter.max_regions(), 2);
        assert_eq!(limiter.wait_timeout(), ReadableDuration::secs(120).0);
    }

    #[test]
    fn test_dispatch_rejects_invalid_ia_to_standard_transition_config() {
        let cfg = KvEngineConfig::default();
        let (_, mut manager) = new_manager(&cfg);
        let mut ia_change = ConfigChange::new();
        ia_change.insert(
            "ia_to_standard_transition_max_regions".to_owned(),
            ConfigValue::Usize(0),
        );

        let err = manager
            .dispatch(change_ia(ia_change))
            .unwrap_err()
            .to_string();
        assert!(err.contains("ia-to-standard-transition-max-regions"));

        let mut ia_change = ConfigChange::new();
        ia_change.insert(
            "ia_to_standard_transition_wait_timeout".to_owned(),
            ConfigValue::Duration(0),
        );
        let err = manager
            .dispatch(change_ia(ia_change))
            .unwrap_err()
            .to_string();
        assert!(err.contains("ia-to-standard-transition-wait-timeout"));
    }

    #[test]
    fn test_dispatch_rejects_unknown_ia_subkey() {
        let cfg = KvEngineConfig::default();
        let (_, mut manager) = new_manager(&cfg);
        let mut ia_change = ConfigChange::new();
        ia_change.insert(
            "remote_read_max_throughput".to_string(),
            ConfigValue::Size(99),
        );
        ia_change.insert("unknown_field".to_string(), ConfigValue::Size(1));

        let err = manager.dispatch(change_ia(ia_change)).unwrap_err();
        assert!(
            err.to_string().contains("unknown_field"),
            "expected reject for unknown ia subkey, got: {}",
            err
        );
    }

    #[test]
    fn test_dispatch_updates_transition_rate_limit_when_ia_is_disabled() {
        let cfg = KvEngineConfig::default();
        let ia_ctx = IaCtx::disabled(&cfg.ia);
        let limiter = ia_ctx.transition_limiter();
        let opts = Arc::new(Options::default());
        let mut manager = KvEngineConfigManager::new(ia_ctx, opts);
        let mut ia_change = ConfigChange::new();
        ia_change.insert(
            "ia_to_standard_transition_max_throughput".to_owned(),
            ConfigValue::Size(ReadableSize::mb(1).0),
        );

        manager.dispatch(change_ia(ia_change)).unwrap();

        assert_eq!(
            limiter.remote_read_speed_limit(),
            ReadableSize::mb(1).0 as f64
        );
    }

    #[test]
    fn test_dispatch_updates_compaction_old_data_runtime_options() {
        let cfg = KvEngineConfig::default();
        let (opts, mut manager) = new_manager(&cfg);
        let mut change = ConfigChange::new();
        change.insert(
            "compaction_old_data_ratio".to_owned(),
            ConfigValue::F64(0.5),
        );
        change.insert(
            "compaction_old_data_size".to_owned(),
            ConfigValue::Size(ReadableSize::mb(128).0),
        );

        manager.dispatch(change).unwrap();

        assert_eq!(opts.compaction_old_data_ratio(), 0.5);
        assert_eq!(opts.compaction_old_data_size(), ReadableSize::mb(128).0);
    }

    #[test]
    fn test_dispatch_rejects_invalid_compaction_old_data_ratio() {
        let cfg = KvEngineConfig::default();
        let (opts, mut manager) = new_manager(&cfg);
        let ratio_before = opts.compaction_old_data_ratio();
        let mut change = ConfigChange::new();
        change.insert(
            "compaction_old_data_ratio".to_owned(),
            ConfigValue::F64(f64::NAN),
        );

        let err = manager.dispatch(change).unwrap_err().to_string();
        assert!(err.contains("compaction-old-data-ratio"));
        assert_eq!(opts.compaction_old_data_ratio(), ratio_before);
    }
}
