// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Kvengine online config manager.

use std::sync::Arc;

use online_config::{ConfigChange, ConfigManager, ConfigValue, OnlineConfig, Result as CfgResult};
use slog_global::warn;
use tikv_util::{
    config::{ReadableDuration, ReadableSize, VersionTrack},
    time::{monotonic_raw_now, timespec_to_ns},
};

use crate::{
    Engine, config::Config as KvEngineConfig, context::IaCtx, ia::transition::TransitionLimiter,
    options::Options,
};

/// Applies the DFS compaction route to the already-open engine.
pub struct DfsConfigManager {
    engine: Engine,
}

impl DfsConfigManager {
    const REMOTE_COMPACTOR_ADDR: &str = "remote_compactor_addr";

    /// Creates a manager for the running engine.
    pub fn new(engine: Engine) -> Self {
        Self { engine }
    }
}

impl ConfigManager for DfsConfigManager {
    fn dispatch(&mut self, mut change: ConfigChange) -> CfgResult<()> {
        if let Some(ConfigValue::String(url)) = change.remove(Self::REMOTE_COMPACTOR_ADDR) {
            self.engine.set_remote_compactor_addr(url);
        }
        Ok(())
    }

    fn dry_run(&self, change: &ConfigChange) -> ConfigChange {
        let mut accepted = ConfigChange::new();
        if let Some((key, url @ ConfigValue::String(_))) =
            change.get_key_value(Self::REMOTE_COMPACTOR_ADDR)
        {
            accepted.insert(key.clone(), url.clone());
        }
        accepted
    }
}

pub struct KvEngineConfigManager {
    config: Arc<VersionTrack<KvEngineConfig>>,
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
    pub fn new(
        config: Arc<VersionTrack<KvEngineConfig>>,
        ia_ctx: IaCtx,
        opts: Arc<Options>,
    ) -> Self {
        Self {
            config,
            ia_ctx,
            opts,
        }
    }

    fn collect_ia_side_effects(change: &ConfigChange) -> CfgResult<Option<IaSideEffects>> {
        let Some(ConfigValue::Module(ia_change)) = change.get("ia") else {
            return Ok(None);
        };
        let mut ia_change = ia_change.clone();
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
        Ok(Some(IaSideEffects {
            remote_read_max_throughput,
            local_write_max_throughput,
            transition_max_throughput,
            transition_max_regions,
            transition_wait_timeout,
        }))
    }

<<<<<<< HEAD
    fn apply_ia_side_effects(&self, side_effects: IaSideEffects) {
        let transition_limiter = self.ia_ctx.transition_limiter();
        Self::apply_transition_side_effects(&transition_limiter, &side_effects);

=======
    /// Returns the config after `change` and its IA side effects, or an error
    /// if `dispatch` can not apply `change`.
    fn check_change(
        &self,
        change: &ConfigChange,
    ) -> CfgResult<(KvEngineConfig, Option<IaSideEffects>)> {
        let mut new_config = self.config.value().clone();
        new_config.update(change.clone())?;
        new_config.validate()?;
        let ia_side_effects = Self::collect_ia_side_effects(change, &new_config)?;
        if let Some(update) = ia_side_effects
            .as_ref()
            .and_then(|effects| effects.cache_capacity)
        {
            match &self.ia_ctx {
                IaCtx::Enabled(ia_mgr, _) => ia_mgr.check_cache_capacity_config(
                    update.mem_cap,
                    update.disk_cap,
                    update.cache_cap_to_total_data_size_ratio,
                    update.shrink_step,
                )?,
                IaCtx::Disabled(_) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "IA cache capacity can not be updated because IA is disabled",
                    )
                    .into());
                }
            }
        }
        Ok((new_config, ia_side_effects))
    }

    fn apply_ia_side_effects(&self, side_effects: IaSideEffects) -> CfgResult<()> {
>>>>>>> 550c0a1b59 (config: pre-check hot reload changes with a config manager dry run (#7011))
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
<<<<<<< HEAD
=======
                // `check_change` rejects cache capacity changes when IA is disabled.
                debug_assert!(side_effects.cache_capacity.is_none());
>>>>>>> 550c0a1b59 (config: pre-check hot reload changes with a config manager dry run (#7011))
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
    fn dispatch(&mut self, change: ConfigChange) -> CfgResult<()> {
        if change.is_empty() {
            return Ok(());
        }
        warn!(
            "kvengine online config changed";
            "change" => ?change,
        );

<<<<<<< HEAD
        let ia_side_effects = Self::collect_ia_side_effects(&change)?;
=======
        let (new_config, ia_side_effects) = self.check_change(&change)?;
>>>>>>> 550c0a1b59 (config: pre-check hot reload changes with a config manager dry run (#7011))
        let update_compaction_old_data_opts = change.contains_key("compaction_old_data_ratio")
            || change.contains_key("compaction_old_data_size");
        let update_file_gc_ratio_opts = change.contains_key("file_gc_compaction_ratio")
            || change.contains_key("file_gc_l1_input_reclaim_ratio")
            || change.contains_key("file_gc_compaction_max_overlap_ratio");
        let update_file_gc_trigger_interval =
            change.contains_key("file_gc_compaction_min_interval");
        let update_file_gc_allow_l3 = change.contains_key("file_gc_compaction_allow_l3");
        self.config.update(|c| {
            let mut updated = c.clone();
            updated.update(change)?;
            updated.validate()?;
            *c = updated;
            Ok::<(), Box<dyn std::error::Error>>(())
        })?;
        if update_compaction_old_data_opts {
            let cfg = self.config.value();
            self.opts
                .set_compaction_old_data_ratio(cfg.compaction_old_data_ratio);
            self.opts
                .set_compaction_old_data_size(cfg.compaction_old_data_size.0);
        }
        if update_file_gc_ratio_opts {
            let cfg = self.config.value();
            self.opts
                .set_file_gc_compaction_ratio(cfg.file_gc_compaction_ratio);
            self.opts
                .set_file_gc_l1_input_reclaim_ratio(cfg.file_gc_l1_input_reclaim_ratio);
            self.opts
                .set_file_gc_compaction_max_overlap_ratio(cfg.file_gc_compaction_max_overlap_ratio);
        }
        if update_file_gc_trigger_interval {
            let cfg = self.config.value();
            self.opts.set_file_gc_compaction_min_interval_ns(
                cfg.file_gc_compaction_min_interval.0.as_nanos() as u64,
            );
        }
        if update_file_gc_allow_l3 {
            let cfg = self.config.value();
            self.opts
                .set_file_gc_compaction_allow_l3(cfg.file_gc_compaction_allow_l3);
        }
        if update_file_gc_ratio_opts || update_file_gc_allow_l3 {
            self.opts
                .set_file_gc_compaction_config_changed_at(timespec_to_ns(monotonic_raw_now()));
        }
        if let Some(side_effects) = ia_side_effects {
            self.apply_ia_side_effects(side_effects);
        }
        Ok(())
    }

    fn dry_run(&self, change: &ConfigChange) -> ConfigChange {
        // `dispatch` applies every change that passes these checks.
        if self.check_change(change).is_err() {
            return ConfigChange::new();
        }
        change.clone()
    }
}

#[cfg(test)]
mod tests {
    use online_config::{ConfigChange, ConfigValue, OnlineConfig};
    use tikv_util::config::ReadableDuration;

    use super::*;

    fn new_manager(
        cfg: KvEngineConfig,
    ) -> (
        Arc<VersionTrack<KvEngineConfig>>,
        Arc<Options>,
        KvEngineConfigManager,
    ) {
        let ia_ctx = IaCtx::disabled(&cfg.ia);
        let track = Arc::new(VersionTrack::new(cfg));
        let opts = Arc::new(Options::default());
        let mgr = KvEngineConfigManager::new(track.clone(), ia_ctx, opts.clone());
        (track, opts, mgr)
    }

    fn change_ia(ia_change: ConfigChange) -> ConfigChange {
        let mut change = ConfigChange::new();
        change.insert("ia".to_owned(), ConfigValue::Module(ia_change));
        change
    }

    #[test]
    fn test_dispatch_applies_online_fields_to_snapshot() {
        let cfg = KvEngineConfig::default();
        let (track, _, mut mgr) = new_manager(cfg.clone());

        // Build a ConfigChange by diffing two configs. This catches drift
        // between the fields the OnlineConfig derive emits and what the
        // snapshot actually carries; the manager itself just forwards.
        let mut new_cfg = cfg.clone();
        new_cfg.remote_worker_addr = "http://worker:1".into();
        new_cfg.remote_coprocessor_addr = "http://cop:2".into();
        new_cfg.remote_coprocessor_min_blocks_size = 4096;
        new_cfg.remote_coprocessor_num_ranges = 8;
        new_cfg.remote_coprocessor_min_process_duration =
            cfg.remote_coprocessor_min_process_duration + ReadableDuration::millis(1);
        new_cfg.remote_coprocessor_topn_max_pushdown_rows = 12_345;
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
        assert_eq!(live.remote_coprocessor_topn_max_pushdown_rows, 12_345);
    }

    #[test]
    fn test_dispatch_partial_change_leaves_others_untouched() {
        let mut cfg = KvEngineConfig::default();
        cfg.remote_worker_addr = "init".into();
        cfg.remote_coprocessor_addr = "init".into();
        cfg.remote_coprocessor_min_blocks_size = 1;
        cfg.remote_coprocessor_num_ranges = 2;
        let (track, _, mut mgr) = new_manager(cfg);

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
        let (track, _, mut mgr) = new_manager(cfg.clone());

        mgr.dispatch(ConfigChange::new()).unwrap();
        assert_eq!(track.value().remote_worker_addr, cfg.remote_worker_addr);
    }

    #[test]
    fn test_dispatch_rejects_unknown_ia_subkey() {
        let cfg = KvEngineConfig::default();
        let (track, _, mut mgr) = new_manager(cfg.clone());
        let snapshot_before = track.value().clone();

        let mut ia_change = ConfigChange::new();
        ia_change.insert(
            "remote_read_max_throughput".to_string(),
            ConfigValue::Size(99),
        );
        ia_change.insert("unknown_field".to_string(), ConfigValue::Size(1));

        let err = mgr.dispatch(change_ia(ia_change)).unwrap_err();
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
    fn test_dispatch_rejects_non_online_ia_field() {
        let cfg = KvEngineConfig::default();
        let (track, _, mut mgr) = new_manager(cfg.clone());
        let snapshot_before = track.value().clone();

        let mut ia_change = ConfigChange::new();
        ia_change.insert("mem_cap".to_string(), ConfigValue::Size(1024));

        let err = mgr.dispatch(change_ia(ia_change)).unwrap_err();
        assert!(
            err.to_string().contains("mem_cap"),
            "expected reject for non-online ia field, got: {}",
            err
        );
        assert_eq!(*track.value(), snapshot_before);
    }

    #[test]
    fn test_dispatch_updates_ia_to_standard_transition_config() {
        let cfg = KvEngineConfig::default();
        let ia_ctx = IaCtx::disabled(&cfg.ia);
        let limiter = ia_ctx.transition_limiter();
        let track = Arc::new(VersionTrack::new(cfg));
        let opts = Arc::new(Options::default());
        let mut manager = KvEngineConfigManager::new(track.clone(), ia_ctx, opts);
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

        assert_eq!(
            track.value().ia.ia_to_standard_transition_max_throughput,
            ReadableSize(0)
        );
        assert_eq!(track.value().ia.ia_to_standard_transition_max_regions, 2);
        assert_eq!(
            track.value().ia.ia_to_standard_transition_wait_timeout,
            ReadableDuration::secs(120)
        );
        assert_eq!(limiter.remote_read_speed_limit(), f64::INFINITY);
        assert_eq!(limiter.max_regions(), 2);
        assert_eq!(limiter.wait_timeout(), ReadableDuration::secs(120).0);
    }

    #[test]
    fn test_dispatch_rejects_invalid_ia_to_standard_transition_config() {
        let cfg = KvEngineConfig::default();
        let (track, _, mut manager) = new_manager(cfg.clone());
        let snapshot_before = track.value().clone();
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
        assert_eq!(*track.value(), snapshot_before);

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
        assert_eq!(*track.value(), snapshot_before);
    }

    #[test]
    fn test_dispatch_updates_compaction_old_data_runtime_options() {
        let cfg = KvEngineConfig::default();
        let (track, opts, mut manager) = new_manager(cfg.clone());
        let mut new_cfg = cfg.clone();
        new_cfg.compaction_old_data_ratio = 0.5;
        new_cfg.compaction_old_data_size = ReadableSize::mb(128);
        let change = cfg.diff(&new_cfg);

        manager.dispatch(change).unwrap();

        assert_eq!(track.value().compaction_old_data_ratio, 0.5);
        assert_eq!(
            track.value().compaction_old_data_size,
            ReadableSize::mb(128)
        );
        assert_eq!(opts.compaction_old_data_ratio(), 0.5);
        assert_eq!(opts.compaction_old_data_size(), ReadableSize::mb(128).0);
    }

    #[test]
    fn test_dispatch_rejects_invalid_compaction_old_data_ratio() {
        let cfg = KvEngineConfig::default();
        let (track, opts, mut manager) = new_manager(cfg.clone());
        let snapshot_before = track.value().clone();
        let ratio_before = opts.compaction_old_data_ratio();
        let mut change = ConfigChange::new();
        change.insert(
            "compaction_old_data_ratio".to_owned(),
            ConfigValue::F64(f64::NAN),
        );

        let err = manager.dispatch(change).unwrap_err().to_string();
        assert!(err.contains("compaction-old-data-ratio"));
        assert_eq!(*track.value(), snapshot_before);
        assert_eq!(opts.compaction_old_data_ratio(), ratio_before);
    }

    #[test]
    fn test_dispatch_updates_file_gc_ratio_runtime_options() {
        let cfg = KvEngineConfig::default();
        let (track, opts, mut manager) = new_manager(cfg.clone());
        let mut new_cfg = cfg.clone();
        new_cfg.file_gc_compaction_ratio = 0.5;
        new_cfg.file_gc_compaction_max_overlap_ratio = 10.0;
        let change = cfg.diff(&new_cfg);

        manager.dispatch(change).unwrap();

        assert_eq!(track.value().file_gc_compaction_ratio, 0.5);
        assert_eq!(track.value().file_gc_compaction_max_overlap_ratio, 10.0);
        assert_eq!(opts.file_gc_compaction_ratio(), 0.5);
        assert_eq!(opts.file_gc_compaction_max_overlap_ratio(), 10.0);
        // Changing only the input threshold must also refresh the candidate hint.
        let mut entry_cfg = new_cfg.clone();
        entry_cfg.file_gc_l1_input_reclaim_ratio = 0.25;
        opts.set_file_gc_compaction_config_changed_at(0);
        manager.dispatch(new_cfg.diff(&entry_cfg)).unwrap();
        assert_eq!(opts.file_gc_l1_input_reclaim_ratio(), 0.25);
        assert_ne!(opts.file_gc_compaction_config_changed_at(), 0);
    }

    #[test]
    fn test_dispatch_updates_file_gc_trigger_interval_runtime_options() {
        let cfg = KvEngineConfig::default();
        let (track, opts, mut manager) = new_manager(cfg.clone());
        let mut new_cfg = cfg.clone();
        new_cfg.file_gc_compaction_min_interval = ReadableDuration::secs(7);
        let change = cfg.diff(&new_cfg);

        manager.dispatch(change).unwrap();

        assert_eq!(
            track.value().file_gc_compaction_min_interval,
            ReadableDuration::secs(7)
        );
        assert_eq!(
            opts.file_gc_compaction_min_interval_ns(),
            ReadableDuration::secs(7).0.as_nanos() as u64
        );
    }

    #[test]
    fn test_dispatch_stamps_changed_at_only_for_hint_knobs() {
        let cfg = KvEngineConfig::default();

        // A ratio change feeds the candidate hint, so it stamps the marker the
        // leader tick reads to refresh stale hints on write-idle shards.
        let (_, opts, mut manager) = new_manager(cfg.clone());
        assert_eq!(opts.file_gc_compaction_config_changed_at(), 0);
        let mut new_cfg = cfg.clone();
        new_cfg.file_gc_compaction_ratio = 0.5;
        manager.dispatch(cfg.diff(&new_cfg)).unwrap();
        assert_ne!(opts.file_gc_compaction_config_changed_at(), 0);

        // allow_l3 also feeds the hint.
        let (_, opts, mut manager) = new_manager(cfg.clone());
        let mut new_cfg = cfg.clone();
        new_cfg.file_gc_compaction_allow_l3 = !cfg.file_gc_compaction_allow_l3;
        manager.dispatch(cfg.diff(&new_cfg)).unwrap();
        assert_ne!(opts.file_gc_compaction_config_changed_at(), 0);

        // The trigger interval does not feed the hint, so it must not stamp.
        let (_, opts, mut manager) = new_manager(cfg.clone());
        let mut new_cfg = cfg.clone();
        new_cfg.file_gc_compaction_min_interval = ReadableDuration::secs(7);
        manager.dispatch(cfg.diff(&new_cfg)).unwrap();
        assert_eq!(opts.file_gc_compaction_config_changed_at(), 0);
    }

    #[test]
    fn test_dispatch_rejects_invalid_file_gc_compaction_ratio() {
        let cfg = KvEngineConfig::default();
        let (track, opts, mut manager) = new_manager(cfg.clone());
        let snapshot_before = track.value().clone();
        let ratio_before = opts.file_gc_compaction_ratio();
        let mut change = ConfigChange::new();
        change.insert(
            "file_gc_compaction_ratio".to_owned(),
            ConfigValue::F64(f64::NAN),
        );

        let err = manager.dispatch(change).unwrap_err().to_string();
        assert!(err.contains("file-gc-compaction-ratio"));
        assert_eq!(*track.value(), snapshot_before);
        assert_eq!(opts.file_gc_compaction_ratio(), ratio_before);
    }

    #[test]
    fn test_dry_run_accepts_what_dispatch_accepts() {
        let cfg = KvEngineConfig::default();
        let (_track, _opts, manager) = new_manager(cfg.clone());
        let mut new_cfg = cfg.clone();
        new_cfg.compaction_old_data_ratio = 0.5;
        let compaction_change = cfg.diff(&new_cfg);
        assert_eq!(manager.dry_run(&compaction_change), compaction_change);

        // A change that `dispatch` would reject is not accepted at all.
        let mut ia_change = ConfigChange::new();
        ia_change.insert(
            "ia_to_standard_transition_max_regions".to_owned(),
            ConfigValue::Usize(0),
        );
        let mut change = change_ia(ia_change);
        change.extend(compaction_change);
        assert!(manager.dry_run(&change).is_empty());

        // IA is disabled, so `dispatch` would reject a cache capacity change.
        let mut ia_change = ConfigChange::new();
        ia_change.insert(
            "mem_cap".to_owned(),
            ConfigValue::Size(ReadableSize::mb(64).0),
        );
        assert!(manager.dry_run(&change_ia(ia_change)).is_empty());
    }

    #[test]
    fn test_dry_run_checks_cache_capacity_with_enabled_ia() {
        let mut cfg = KvEngineConfig::default();
        cfg.ia.segment_size = 1;
        cfg.ia.mem_cap = 64_u64.into();
        cfg.ia.disk_cap = 100_u64.into();
        let (_track, manager, _ia_mgr) = new_enabled_manager(cfg.clone(), 64, 100);

        // The IA manager accepts this cache capacity change.
        let mut larger_disk = cfg.clone();
        larger_disk.ia.disk_cap = 200_u64.into();
        let change = cfg.diff(&larger_disk);
        assert_eq!(manager.dry_run(&change), change);

        // Changing ia.mem-cap between zero and nonzero requires a restart.
        let mut zero_mem = cfg.clone();
        zero_mem.ia.mem_cap = 0_u64.into();
        assert!(manager.dry_run(&cfg.diff(&zero_mem)).is_empty());
    }
}
