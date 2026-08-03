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
    config::Config as KvEngineConfig, context::IaCtx, ia::transition::TransitionLimiter,
    limiter::DfsLoadConcurrencyManager, options::Options,
};

pub struct KvEngineConfigManager {
    config: Arc<VersionTrack<KvEngineConfig>>,
    ia_ctx: IaCtx,
    opts: Arc<Options>,
    dfs_load_concurrency_manager: Box<dyn DfsLoadConcurrencyManager>,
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
        dfs_load_concurrency_manager: Box<dyn DfsLoadConcurrencyManager>,
    ) -> Self {
        Self {
            config,
            ia_ctx,
            opts,
            dfs_load_concurrency_manager,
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
    fn dispatch(&mut self, change: ConfigChange) -> CfgResult<()> {
        if change.is_empty() {
            return Ok(());
        }
        warn!(
            "kvengine online config changed";
            "change" => ?change,
        );

        let ia_side_effects = Self::collect_ia_side_effects(&change)?;
        let update_compaction_old_data_opts = change.contains_key("compaction_old_data_ratio")
            || change.contains_key("compaction_old_data_size");
        let update_file_gc_ratio_opts = change.contains_key("file_gc_compaction_ratio")
            || change.contains_key("file_gc_compaction_max_overlap_ratio");
        let update_file_gc_trigger_interval =
            change.contains_key("file_gc_compaction_min_interval");
        let update_file_gc_allow_l3 = change.contains_key("file_gc_compaction_allow_l3");
        let update_fts_field_layout_opt =
            change.contains_key("fts_new_index_use_legacy_field_layout");
        let update_dfs_load_concurrency = change.contains_key("dfs_load_concurrency_per_core");
        let mut dfs_load_concurrency = None;
        self.config.update(|c| {
            let mut updated = c.clone();
            updated.update(change)?;
            updated.validate()?;
            if update_dfs_load_concurrency {
                // Compute the absolute limit before committing the snapshot so
                // a CPU-quota or overflow error cannot leave config and the
                // active limiter out of sync.
                dfs_load_concurrency = Some(updated.dfs_load_concurrency()?);
            }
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
        if update_fts_field_layout_opt {
            let cfg = self.config.value();
            self.opts.set_fts_new_index_use_legacy_field_layout(
                cfg.fts_new_index_use_legacy_field_layout,
            );
        }
        if let Some(max_concurrency) = dfs_load_concurrency {
            self.dfs_load_concurrency_manager
                .update_max_concurrency(max_concurrency);
        }
        if update_file_gc_ratio_opts {
            let cfg = self.config.value();
            self.opts
                .set_file_gc_compaction_ratio(cfg.file_gc_compaction_ratio);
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
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use online_config::{ConfigChange, ConfigValue, OnlineConfig};
    use tikv_util::config::ReadableDuration;

    use super::*;

    struct TestDfsLoadConcurrencyManager(Arc<AtomicUsize>);

    impl DfsLoadConcurrencyManager for TestDfsLoadConcurrencyManager {
        fn update_max_concurrency(&self, max_concurrency: usize) {
            self.0.store(max_concurrency, Ordering::Release);
        }
    }

    fn test_dfs_load_concurrency_manager() -> Box<dyn DfsLoadConcurrencyManager> {
        Box::new(TestDfsLoadConcurrencyManager(Arc::new(AtomicUsize::new(0))))
    }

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
        let mgr = KvEngineConfigManager::new(
            track.clone(),
            ia_ctx,
            opts.clone(),
            test_dfs_load_concurrency_manager(),
        );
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
        new_cfg.fts_new_index_use_legacy_field_layout = false;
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
        assert!(!live.fts_new_index_use_legacy_field_layout);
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
    fn test_dispatch_updates_fts_field_layout_runtime_option() {
        let cfg = KvEngineConfig::default();
        let (track, opts, mut mgr) = new_manager(cfg.clone());
        assert!(opts.fts_new_index_use_legacy_field_layout());

        let mut new_cfg = cfg.clone();
        new_cfg.fts_new_index_use_legacy_field_layout = false;
        let change: ConfigChange = cfg.diff(&new_cfg);

        mgr.dispatch(change).unwrap();

        assert!(!track.value().fts_new_index_use_legacy_field_layout);
        assert!(!opts.fts_new_index_use_legacy_field_layout());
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
        let mut manager = KvEngineConfigManager::new(
            track.clone(),
            ia_ctx,
            opts,
            test_dfs_load_concurrency_manager(),
        );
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
}
