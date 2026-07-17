// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use online_config::{ConfigChange, ConfigManager, ConfigValue, OnlineConfig};
use tikv_util::{
    config::{ReadableDuration, ReadableSize, VersionTrack},
    mpsc::Sender,
    yatp_pool::FuturePool,
};

use crate::store::{Config, IoWorkerTask};

pub struct RfstoreConfigManager {
    config: Arc<VersionTrack<Config>>,
    initial_local_file_gc_timeout: ReadableDuration,
    io_worker_sender: Sender<Option<IoWorkerTask>>,
    apply_pool: FuturePool,
}

impl RfstoreConfigManager {
    pub(crate) fn new(
        config: Arc<VersionTrack<Config>>,
        io_worker_sender: Sender<Option<IoWorkerTask>>,
        apply_pool: FuturePool,
    ) -> Self {
        let initial_local_file_gc_timeout = config.value().local_file_gc_timeout;
        Self {
            config,
            initial_local_file_gc_timeout,
            io_worker_sender,
            apply_pool,
        }
    }

    #[cfg(any(test, feature = "testexport"))]
    pub fn get_config(&self) -> Config {
        self.config.value().clone()
    }

    #[cfg(any(test, feature = "testexport"))]
    pub fn apply_pool(&self) -> FuturePool {
        self.apply_pool.clone()
    }
}

impl ConfigManager for RfstoreConfigManager {
    fn dispatch(&mut self, change: ConfigChange) -> online_config::Result<()> {
        if let Some(v) = change.get("local_file_gc_timeout") {
            let timeout = ReadableDuration::from(v.clone());
            if timeout < self.initial_local_file_gc_timeout {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!(
                        "raftstore.local-file-gc-timeout must not be less than its startup value {}",
                        self.initial_local_file_gc_timeout
                    ),
                )
                .into());
            }
        }

        if change.contains_key("raft_worker_max_batch_size")
            || change.contains_key("io_worker_min_write_duration")
        {
            let max_batch_size = change
                .get("raft_worker_max_batch_size")
                .map(|v| ReadableSize::from(v.clone()).0 as usize);
            let min_write_duration = change
                .get("io_worker_min_write_duration")
                .map(|v| ReadableDuration::from(v.clone()).0);
            self.io_worker_sender
                .send(Some(IoWorkerTask::UpdateConfig {
                    max_batch_size,
                    min_write_duration,
                }))
                .unwrap();
        }
        if let Some(ConfigValue::Module(apply_change)) = change.get("apply_batch_system") {
            // currently, only support change pool size.
            if let Some(v) = apply_change.get("pool_size") {
                let new_size: usize = v.into();
                let current_size = self.apply_pool.get_pool_size();
                self.apply_pool.scale_pool_size(new_size);
                tikv_util::info!("apply pool thread change"; "current" => current_size, "new" => new_size);
            }
        }

        self.config.update(|c| c.update(change))
    }
}

#[cfg(test)]
mod tests {
    use online_config::{ConfigChange, ConfigValue};
    use tikv_util::{
        mpsc,
        yatp_pool::{Config as YatpPoolConfig, DefaultTicker, YatpPoolBuilder},
    };

    use super::*;

    fn build_apply_pool(name: &str) -> FuturePool {
        let mut builder = YatpPoolBuilder::new(DefaultTicker);
        builder
            .name_prefix(name)
            .config(YatpPoolConfig::default_for_test());
        builder.build_future_pool()
    }

    #[test]
    fn test_dispatch_limits_local_file_gc_timeout_decrease() {
        let config = Config::default();
        let (io_worker_sender, _io_worker_receiver) = mpsc::unbounded();
        let apply_pool = build_apply_pool("rfstore-config-manager-test");
        let mut manager = RfstoreConfigManager::new(
            Arc::new(VersionTrack::new(config)),
            io_worker_sender,
            apply_pool.clone(),
        );

        let update_timeout = |minutes| {
            let mut change = ConfigChange::new();
            change.insert(
                "local_file_gc_timeout".to_owned(),
                ConfigValue::Duration(ReadableDuration::minutes(minutes).as_millis()),
            );
            change
        };

        manager.dispatch(update_timeout(60)).unwrap();
        manager.dispatch(update_timeout(40)).unwrap();
        assert_eq!(
            manager.get_config().local_file_gc_timeout,
            ReadableDuration::minutes(40)
        );

        let err = manager
            .dispatch(update_timeout(20))
            .unwrap_err()
            .to_string();
        assert!(err.contains("must not be less than its startup value 30m"));
        assert_eq!(
            manager.get_config().local_file_gc_timeout,
            ReadableDuration::minutes(40)
        );

        apply_pool.shutdown();
    }
}
