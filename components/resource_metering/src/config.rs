// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    error::Error,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, Ordering::Relaxed},
    },
};

use online_config::{ConfigChange, OnlineConfig};
use serde_derive::{Deserialize, Serialize};
use tikv_util::config::ReadableDuration;

use crate::{
    AddressChangeNotifier, recorder::ConfigChangeNotifier as RecorderConfigChangeNotifier,
    reporter::ConfigChangeNotifier as ReporterConfigChangeNotifier,
};

const MIN_PRECISION: ReadableDuration = ReadableDuration::millis(100);
const MAX_PRECISION: ReadableDuration = ReadableDuration::hours(1);
const MAX_MAX_RESOURCE_GROUPS: usize = 5_000;
const MIN_REPORT_RECEIVER_INTERVAL: ReadableDuration = ReadableDuration::millis(500);
const DEFAULT_ENABLE_NETWORK_IO_COLLECTION: bool = true;
const DEFAULT_ENABLE_DETAILED_IO_COLLECTION: bool = true;
const NETWORK_IO_COLLECTION_ENABLED: u8 = 1 << 0;
const DETAILED_IO_COLLECTION_ENABLED: u8 = 1 << 1;

/// An atomically published snapshot of the runtime I/O collection switches.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IoCollectionConfigSnapshot(u8);

impl IoCollectionConfigSnapshot {
    const fn new(enable_network_io_collection: bool, enable_detailed_io_collection: bool) -> Self {
        let mut state = 0;
        if enable_network_io_collection {
            state |= NETWORK_IO_COLLECTION_ENABLED;
            if enable_detailed_io_collection {
                state |= DETAILED_IO_COLLECTION_ENABLED;
            }
        }
        Self(state)
    }

    /// Returns whether network and logical I/O collection is enabled.
    pub fn network_io_collection_enabled(self) -> bool {
        self.0 & NETWORK_IO_COLLECTION_ENABLED != 0
    }

    /// Returns whether detailed I/O collection is effective.
    pub fn detailed_io_collection_enabled(self) -> bool {
        self.0 & DETAILED_IO_COLLECTION_ENABLED != 0
    }
}

static IO_COLLECTION_CONFIG: AtomicU8 = AtomicU8::new(
    IoCollectionConfigSnapshot::new(
        DEFAULT_ENABLE_NETWORK_IO_COLLECTION,
        DEFAULT_ENABLE_DETAILED_IO_COLLECTION,
    )
    .0,
);

/// Loads both runtime I/O collection switches from one atomic snapshot.
#[inline]
pub fn io_collection_config() -> IoCollectionConfigSnapshot {
    IoCollectionConfigSnapshot(IO_COLLECTION_CONFIG.load(Relaxed))
}

pub(crate) fn set_io_collection_config(
    enable_network_io_collection: bool,
    enable_detailed_io_collection: bool,
) {
    let config = IoCollectionConfigSnapshot::new(
        enable_network_io_collection,
        enable_detailed_io_collection,
    );
    IO_COLLECTION_CONFIG.store(config.0, Relaxed);
}

/// Public configuration of resource metering module.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, OnlineConfig)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct Config {
    /// Data reporting destination address.
    pub receiver_address: String,

    /// Data reporting interval.
    pub report_receiver_interval: ReadableDuration,

    /// The maximum number of candidate groups by [ResourceMeteringTag] for
    /// each resource dimension.
    ///
    /// With network I/O collection enabled, the reported groups are the union
    /// of candidates selected by CPU, network I/O, and logical I/O. When
    /// detailed I/O collection is also enabled, logical I/O is split into
    /// logical read and logical write, and KV engine backing block-read count
    /// is added as a fifth dimension. The union can exceed this value.
    ///
    /// [ResourceMeteringTag]: crate::ResourceMeteringTag
    pub max_resource_groups: usize,

    /// Sampling window. (only for cpu module)
    pub precision: ReadableDuration,

    /// Whether to collect network traffic and logical I/O. Enabled by default.
    pub enable_network_io_collection: bool,

    /// Whether to collect and attribute detailed I/O for `read_iops` analysis.
    ///
    /// This controls KV engine backing block-read attribution and separate
    /// Top-N selection for logical reads, logical writes, and block reads.
    /// It is effective only when `enable_network_io_collection` is also
    /// enabled. Enabled by default.
    pub enable_detailed_io_collection: bool,
}

impl Default for Config {
    fn default() -> Config {
        Config {
            receiver_address: "".to_string(),
            report_receiver_interval: ReadableDuration::minutes(1),
            max_resource_groups: 100,
            precision: ReadableDuration::secs(1),
            enable_network_io_collection: DEFAULT_ENABLE_NETWORK_IO_COLLECTION,
            enable_detailed_io_collection: DEFAULT_ENABLE_DETAILED_IO_COLLECTION,
        }
    }
}

impl Config {
    /// Returns whether detailed I/O collection is effective for this config.
    pub fn detailed_io_collection_enabled(&self) -> bool {
        self.enable_network_io_collection && self.enable_detailed_io_collection
    }

    /// Check whether the configuration is legal.
    pub fn validate(&self) -> Result<(), Box<dyn Error>> {
        if !self.receiver_address.is_empty() {
            tikv_util::config::check_addr(&self.receiver_address)?;
        }
        if self.precision < MIN_PRECISION || self.precision > MAX_PRECISION {
            return Err(format!(
                "precision must between {} and {}",
                MIN_PRECISION, MAX_PRECISION
            )
            .into());
        }
        if self.max_resource_groups > MAX_MAX_RESOURCE_GROUPS {
            return Err(format!(
                "max resource groups must between {} and {}",
                0, MAX_MAX_RESOURCE_GROUPS
            )
            .into());
        }
        if self.report_receiver_interval < MIN_REPORT_RECEIVER_INTERVAL
            || self.report_receiver_interval > self.precision * 500
        {
            return Err(format!(
                "report interval seconds must between {} and {}",
                MIN_REPORT_RECEIVER_INTERVAL,
                self.precision * 500
            )
            .into());
        }
        Ok(())
    }
}

/// Shared by the recorder and reporter for a single dispatch. The dispatcher
/// holds the lock while enqueueing notifications and publishes the config only
/// after the last enqueue succeeds. An empty slot cancels queued notifications.
pub type PendingConfig = Arc<Mutex<Option<Config>>>;

/// ConfigManager implements [online_config::ConfigManager], which is used
/// to control the dynamic update of the configuration.
pub struct ConfigManager {
    current_config: Config,

    recorder_notifier: RecorderConfigChangeNotifier,
    reporter_notifier: ReporterConfigChangeNotifier,
    address_notifier: AddressChangeNotifier,
}

impl ConfigManager {
    pub fn new(
        current_config: Config,
        recorder_notifier: RecorderConfigChangeNotifier,
        reporter_notifier: ReporterConfigChangeNotifier,
        address_notifier: AddressChangeNotifier,
    ) -> Self {
        ConfigManager {
            current_config,
            recorder_notifier,
            reporter_notifier,
            address_notifier,
        }
    }
}

impl online_config::ConfigManager for ConfigManager {
    fn dispatch(&mut self, change: ConfigChange) -> Result<(), Box<dyn Error>> {
        let mut new_config = self.current_config.clone();
        new_config.update(change)?;
        new_config.validate()?;
        let pending = PendingConfig::default();
        let mut committed = pending.lock().unwrap();
        self.recorder_notifier.notify(pending.clone())?;
        self.reporter_notifier.notify(pending.clone())?;
        // Queue the address last. Once it can change, no fallible enqueue remains.
        if self.current_config.receiver_address != new_config.receiver_address {
            self.address_notifier
                .notify(new_config.receiver_address.clone())?;
        }
        *committed = Some(new_config.clone());
        self.current_config = new_config;
        Ok(())
    }

    fn dry_run(&self, change: &ConfigChange) -> ConfigChange {
        let mut new_config = self.current_config.clone();
        if new_config.update(change.clone()).is_err() || new_config.validate().is_err() {
            return ConfigChange::new();
        }
        let mut accepted = change.clone();
        // Setting an address while none is set registers a data sink, which the
        // reporter can reject after `dispatch` returns. Changing or clearing an
        // address keeps or drops the registered sink.
        if self.current_config.receiver_address.is_empty()
            && !new_config.receiver_address.is_empty()
        {
            accepted.remove("receiver_address");
        }
        accepted
    }
}

#[cfg(test)]
mod tests {
    use tikv_util::config::ReadableDuration;

    use super::*;

    #[test]
    fn test_queue_failure_preserves_committed_metering_config() {
        use online_config::ConfigManager as _;
        use tikv_util::worker::{Runnable, RunnableWithTimer, dummy_scheduler};

        use crate::{
            CollectorRegHandle, IO_COLLECTION_TEST_LOCK, IoCollectionConfigGuard, RecorderBuilder,
            Reporter,
        };

        let _lock = IO_COLLECTION_TEST_LOCK.lock().unwrap();
        let _restore = IoCollectionConfigGuard::set(true, true);
        let (recorder_tx, mut recorder_rx) = dummy_scheduler();
        let (reporter_tx, mut reporter_rx) = dummy_scheduler();
        let (address_tx, _address_rx) = dummy_scheduler();
        let initial = Config::default();
        let mut recorder = RecorderBuilder::default().build();
        let mut reporter = Reporter::new(
            initial.clone(),
            CollectorRegHandle::new(recorder_tx.clone()),
            reporter_tx.clone(),
        );
        let mut manager = ConfigManager::new(
            initial.clone(),
            RecorderConfigChangeNotifier::new(recorder_tx),
            ReporterConfigChangeNotifier::new(reporter_tx),
            AddressChangeNotifier::new(address_tx.clone()),
        );

        let settings = Config {
            enable_network_io_collection: false,
            report_receiver_interval: ReadableDuration::secs(2),
            ..initial.clone()
        };
        let with_address = Config {
            receiver_address: "127.0.0.1:20160".to_owned(),
            ..settings.clone()
        };
        assert_eq!(
            manager.dry_run(&initial.diff(&with_address)),
            initial.diff(&settings)
        );

        // The last enqueue fails after both config notifications are queued.
        address_tx.stop();
        manager.dispatch(initial.diff(&with_address)).unwrap_err();
        recorder.run(recorder_rx.recv().unwrap());
        reporter.run(reporter_rx.recv().unwrap());
        assert!(io_collection_config().network_io_collection_enabled());
        assert_eq!(reporter.get_interval(), initial.report_receiver_interval.0);
        assert_eq!(manager.current_config, initial);

        // The same settings without an address change can still be committed.
        manager.dispatch(initial.diff(&settings)).unwrap();
        recorder.run(recorder_rx.recv().unwrap());
        reporter.run(reporter_rx.recv().unwrap());
        assert!(!io_collection_config().network_io_collection_enabled());
        assert_eq!(reporter.get_interval(), settings.report_receiver_interval.0);
        assert_eq!(manager.current_config, settings);
    }

    #[test]
    fn test_full_reporter_queue_keeps_previous_receiver() {
        use online_config::ConfigManager as _;
        use tikv_util::worker::{LazyWorker, dummy_scheduler};

        let (recorder, _recorder_rx) = dummy_scheduler();
        let reporter = LazyWorker::new_with_pending_capacity("full-metering-reporter", 0);
        let (address, _address_rx) = dummy_scheduler();
        let initial = Config {
            receiver_address: "127.0.0.1:20160".into(),
            ..Config::default()
        };
        let mut manager = ConfigManager::new(
            initial.clone(),
            RecorderConfigChangeNotifier::new(recorder),
            ReporterConfigChangeNotifier::new(reporter.scheduler()),
            AddressChangeNotifier::new(address.clone()),
        );
        let candidate = Config {
            receiver_address: "127.0.0.1:20161".into(),
            ..initial.clone()
        };
        manager.dispatch(initial.diff(&candidate)).unwrap_err();
        assert_eq!(address.pending_tasks(), 0);
        assert_eq!(manager.current_config, initial);
    }

    #[test]
    fn test_dry_run_accepts_changing_or_clearing_receiver() {
        use online_config::ConfigManager as _;
        use tikv_util::worker::dummy_scheduler;

        let (recorder, _recorder_rx) = dummy_scheduler();
        let (reporter, _reporter_rx) = dummy_scheduler();
        let (address, _address_rx) = dummy_scheduler();
        let current = Config {
            receiver_address: "127.0.0.1:20160".into(),
            ..Config::default()
        };
        let manager = ConfigManager::new(
            current.clone(),
            RecorderConfigChangeNotifier::new(recorder),
            ReporterConfigChangeNotifier::new(reporter),
            AddressChangeNotifier::new(address),
        );
        for receiver_address in ["127.0.0.1:20161", ""] {
            let candidate = Config {
                receiver_address: receiver_address.into(),
                ..current.clone()
            };
            let change = current.diff(&candidate);
            assert_eq!(manager.dry_run(&change), change);
        }
    }

    #[test]
    fn test_config_validate() {
        let cfg = Config::default();
        cfg.validate().unwrap(); // Empty address is allowed.
        let cfg = Config {
            receiver_address: "127.0.0.1:6666".to_string(),
            report_receiver_interval: ReadableDuration::minutes(1),
            max_resource_groups: 2000,
            precision: ReadableDuration::secs(1),
            enable_network_io_collection: false,
            enable_detailed_io_collection: false,
        };
        cfg.validate().unwrap();
        let cfg = Config {
            receiver_address: "127.0.0.1:6666".to_string(),
            report_receiver_interval: ReadableDuration::days(999), // invalid
            max_resource_groups: 2000,
            precision: ReadableDuration::secs(1),
            enable_network_io_collection: false,
            enable_detailed_io_collection: false,
        };
        cfg.validate().unwrap_err();
        let cfg = Config {
            receiver_address: "127.0.0.1:6666".to_string(),
            report_receiver_interval: ReadableDuration::minutes(1),
            max_resource_groups: usize::MAX, // invalid
            precision: ReadableDuration::secs(1),
            enable_network_io_collection: false,
            enable_detailed_io_collection: false,
        };
        cfg.validate().unwrap_err();
        let cfg = Config {
            receiver_address: "127.0.0.1:6666".to_string(),
            report_receiver_interval: ReadableDuration::minutes(1),
            max_resource_groups: 2000,
            precision: ReadableDuration::days(999), // invalid
            enable_network_io_collection: false,
            enable_detailed_io_collection: false,
        };
        cfg.validate().unwrap_err();
    }

    #[test]
    fn test_io_collection_enabled_by_default() {
        let cfg = Config::default();
        assert!(cfg.enable_network_io_collection);
        assert!(cfg.enable_detailed_io_collection);
        assert!(cfg.detailed_io_collection_enabled());
    }

    #[test]
    fn test_io_collection_defaults_when_deserializing_legacy_config() {
        for (input, network, detailed, effective_detailed) in [
            ("", true, true, true),
            ("enable-network-io-collection = false", false, true, false),
            ("enable-network-io-collection = true", true, true, true),
            ("enable-detailed-io-collection = false", true, false, false),
        ] {
            let cfg: Config = toml::from_str(input).unwrap();
            assert_eq!(cfg.enable_network_io_collection, network);
            assert_eq!(cfg.enable_detailed_io_collection, detailed);
            assert_eq!(cfg.detailed_io_collection_enabled(), effective_detailed);
        }
    }

    #[test]
    fn test_detailed_io_collection_enabled() {
        for (network, detailed, expected) in [
            (false, false, false),
            (false, true, false),
            (true, false, false),
            (true, true, true),
        ] {
            let cfg = Config {
                enable_network_io_collection: network,
                enable_detailed_io_collection: detailed,
                ..Default::default()
            };
            assert_eq!(cfg.detailed_io_collection_enabled(), expected);

            let snapshot = IoCollectionConfigSnapshot::new(network, detailed);
            assert_eq!(snapshot.network_io_collection_enabled(), network);
            assert_eq!(snapshot.detailed_io_collection_enabled(), expected);
        }
    }
}
