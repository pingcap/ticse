// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Kvengine online config manager.

use std::sync::Arc;

use online_config::{ConfigChange, ConfigManager, OnlineConfig, Result as CfgResult};
use slog_global::warn;
use tikv_util::{
    config::VersionTrack,
    time::{monotonic_raw_now, timespec_to_ns},
};

use crate::{config::Config as KvEngineConfig, options::Options};

pub struct KvEngineConfigManager {
    config: Arc<VersionTrack<KvEngineConfig>>,
    opts: Arc<Options>,
}

impl KvEngineConfigManager {
    pub fn new(config: Arc<VersionTrack<KvEngineConfig>>, opts: Arc<Options>) -> Self {
        Self { config, opts }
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

        let update_compaction_old_data_opts = change.contains_key("compaction_old_data_ratio")
            || change.contains_key("compaction_old_data_size");
        let update_file_gc_ratio_opts = change.contains_key("file_gc_compaction_ratio")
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
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use online_config::{ConfigValue, OnlineConfig};
    use tikv_util::config::{ReadableDuration, ReadableSize};

    use super::*;

    fn new_manager(
        cfg: KvEngineConfig,
    ) -> (
        Arc<VersionTrack<KvEngineConfig>>,
        Arc<Options>,
        KvEngineConfigManager,
    ) {
        let track = Arc::new(VersionTrack::new(cfg));
        let opts = Arc::new(Options::default());
        let mgr = KvEngineConfigManager::new(track.clone(), opts.clone());
        (track, opts, mgr)
    }

    #[test]
    fn test_dispatch_applies_online_fields_to_snapshot() {
        let cfg = KvEngineConfig::default();
        let (track, _, mut mgr) = new_manager(cfg.clone());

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
