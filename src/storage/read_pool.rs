// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.
//! Distinct thread pools to handle read commands having different priority
//! levels.

use std::sync::{Arc, Mutex};

use file_system::{IoType, set_io_type};
use tikv_util::yatp_pool::{Config, DefaultTicker, FuturePool, PoolTicker, YatpPoolBuilder};

use crate::{
    config::StorageReadPoolConfig,
    storage::{
        kv::{Engine, FlowStatsReporter, destroy_tls_engine, set_tls_engine},
        metrics,
    },
};

#[derive(Clone)]
struct FuturePoolTicker<R: FlowStatsReporter> {
    pub reporter: R,
}

impl<R: FlowStatsReporter> PoolTicker for FuturePoolTicker<R> {
    fn on_tick(&mut self) {
        metrics::tls_flush(&self.reporter);
    }
}

/// Build respective thread pools to handle read commands of different priority
/// levels.
pub fn build_read_pool<E: Engine, R: FlowStatsReporter>(
    config: &StorageReadPoolConfig,
    reporter: R,
    engine: E,
) -> Vec<FuturePool> {
    let names = vec!["store-read-low", "store-read-normal", "store-read-high"];
    let configs: Vec<Config> = config.to_yatp_pool_configs();
    assert_eq!(configs.len(), 3);

    configs
        .into_iter()
        .zip(names)
        .map(|(config, name)| {
            let reporter = reporter.clone();
            let engine = Arc::new(Mutex::new(engine.clone()));
            YatpPoolBuilder::new(FuturePoolTicker { reporter })
                .name_prefix(name)
                .config(config)
                .after_start(move || {
                    set_tls_engine(engine.lock().unwrap().clone());
                    set_io_type(IoType::ForegroundRead);
                    metrics::set_tls_has_read_stats_ticker(true);
                })
                .before_stop(move || unsafe {
                    metrics::set_tls_has_read_stats_ticker(false);
                    // Safety: we call `set_` and `destroy_` with the same engine type.
                    destroy_tls_engine::<E>();
                })
                .build_future_pool()
        })
        .collect()
}

/// Build a thread pool that has default tick behavior for testing.
pub fn build_read_pool_for_test<E: Engine>(
    config: &StorageReadPoolConfig,
    engine: E,
) -> Vec<FuturePool> {
    let names = vec!["store-read-low", "store-read-normal", "store-read-high"];
    let configs: Vec<Config> = config.to_yatp_pool_configs();
    assert_eq!(configs.len(), 3);

    configs
        .into_iter()
        .zip(names)
        .map(|(config, name)| {
            let engine = Arc::new(Mutex::new(engine.clone()));
            YatpPoolBuilder::new(DefaultTicker)
                .config(config)
                .name_prefix(name)
                .after_start(move || {
                    set_tls_engine(engine.lock().unwrap().clone());
                    set_io_type(IoType::ForegroundRead);
                })
                // Safety: we call `set_` and `destroy_` with the same engine type.
                .before_stop(|| unsafe { destroy_tls_engine::<E>() })
                .build_future_pool()
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures::executor::block_on;
    use kvproto::pdpb::QueryKind;
    use raftstore::store::{ReadStats, WriteStats};

    use super::*;
    use crate::storage::TestEngineBuilder;

    #[derive(Clone, Default)]
    struct ReadStatsRecorder {
        read_stats: Arc<Mutex<Vec<ReadStats>>>,
    }

    impl FlowStatsReporter for ReadStatsRecorder {
        fn report_read_stats(&self, read_stats: ReadStats) {
            self.read_stats.lock().unwrap().push(read_stats);
        }

        fn report_write_stats(&self, _write_stats: WriteStats) {}
    }

    #[test]
    fn test_future_read_pool_sets_read_stats_ticker_only_when_ticker_flushes() {
        let config = StorageReadPoolConfig::default_for_test();
        let reporter = ReadStatsRecorder::default();
        let engine = TestEngineBuilder::new().build().unwrap();
        let pools = build_read_pool(&config, reporter.clone(), engine.clone());

        for pool in &pools {
            let task_reporter = reporter.clone();
            block_on(
                pool.spawn_handle(async move {
                    metrics::tls_collect_query(1, b"a", b"z", false, QueryKind::Get);
                    metrics::backdate_tls_read_stats_window_for_test(Duration::from_secs(2));
                    assert!(metrics::tls_maybe_take_sync_read_stats().is_none());
                    metrics::tls_flush(&task_reporter);
                })
                .unwrap(),
            )
            .unwrap();
        }
        assert_eq!(reporter.read_stats.lock().unwrap().len(), 3);

        let test_pools = build_read_pool_for_test(&config, engine);
        for pool in &test_pools {
            block_on(
                pool.spawn_handle(async {
                    metrics::tls_collect_query(1, b"a", b"z", false, QueryKind::Get);
                    metrics::backdate_tls_read_stats_window_for_test(Duration::from_secs(2));
                    let taken = metrics::tls_maybe_take_sync_read_stats().unwrap();
                    assert_eq!(taken.region_infos[&1].query_stats.get_read_query_num(), 1);
                })
                .unwrap(),
            )
            .unwrap();
        }
    }
}
