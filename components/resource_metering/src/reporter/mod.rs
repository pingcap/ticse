// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

pub mod collector_impl;
pub mod data_sink;
pub mod data_sink_reg;
pub mod pubsub;
pub mod single_target;

use std::{
    fmt::{self, Display, Formatter},
    sync::Arc,
};

use collections::HashMap;
use kvproto::resource_usage_agent::ResourceUsageRecord;
use tikv_util::{
    time::Duration,
    warn,
    worker::{
        Builder as WorkerBuilder, LazyWorker, Runnable, RunnableWithTimer, ScheduleError, Scheduler,
    },
};

use crate::{
    Config, DataSink, RawRecords, Records, RegionRecords,
    config::PendingConfig,
    handle_records_impl,
    recorder::{CollectorGuard, CollectorRegHandle},
    reporter::{
        collector_impl::CollectorImpl,
        data_sink_reg::{DataSinkId, DataSinkReg, DataSinkRegHandle},
    },
};

/// A structure for reporting statistics through [Client].
///
/// `Reporter` implements [Runnable] and [RunnableWithTimer] to handle [Task]s
/// from the [Scheduler]. It internally aggregates the reported [RawRecords]
/// into [Records] and upload them to the remote server through the `Client`.
///
/// [Runnable]: tikv_util::worker::Runnable
/// [RunnableWithTimer]: tikv_util::worker::RunnableWithTimer
/// [Scheduler]: tikv_util::worker::Scheduler
/// [RawRecords]: crate::model::RawRecords
/// [Records]: crate::model::Records
pub struct Reporter {
    config: Config,
    scheduler: Scheduler<Task>,
    collector_reg_handle: CollectorRegHandle,
    collector: Option<CollectorGuard>,

    data_sinks: HashMap<DataSinkId, Box<dyn DataSink>>,
    records: Records,
    region_records: RegionRecords,
}

impl Runnable for Reporter {
    type Task = Task;

    fn run(&mut self, task: Self::Task) {
        match task {
            Task::Records(records) => self.handle_records(records),
            Task::ConfigChange(pending) => {
                let config = pending.lock().unwrap().clone();
                if let Some(config) = config {
                    self.handle_config_change(config);
                }
            }
            Task::DataSinkReg(data_sink_reg) => self.handle_data_sink_reg(data_sink_reg),
        }
    }

    fn shutdown(&mut self) {
        self.reset();
    }
}

impl RunnableWithTimer for Reporter {
    fn on_timeout(&mut self) {
        self.upload();
    }

    fn get_interval(&self) -> Duration {
        self.config.report_receiver_interval.0
    }
}

impl Reporter {
    pub fn new(
        config: Config,
        collector_reg_handle: CollectorRegHandle,
        scheduler: Scheduler<Task>,
    ) -> Self {
        Self {
            config,
            scheduler,
            collector: None,
            collector_reg_handle,

            data_sinks: HashMap::default(),
            records: Records::default(),
            region_records: RegionRecords::default(),
        }
    }

    fn handle_records(&mut self, records: Arc<RawRecords>) {
        let ts = records.begin_unix_time_secs;
        let n = self.config.max_resource_groups;
        if self.config.enable_network_io_collection {
            let enable_detailed_io_collection = self.config.detailed_io_collection_enabled();
            let (agg_tag_map, agg_region_map) = records.aggregate_by_extra_tag_and_region();
            handle_records_impl(
                &mut self.records,
                true,
                enable_detailed_io_collection,
                &agg_tag_map,
                ts,
                n,
            );
            handle_records_impl(
                &mut self.region_records,
                true,
                enable_detailed_io_collection,
                &agg_region_map,
                ts,
                n,
            );
        } else {
            let agg_map = records.aggregate_by_extra_tag();
            handle_records_impl(&mut self.records, false, false, &agg_map, ts, n);
        }
    }

    fn handle_config_change(&mut self, config: Config) {
        self.config = config;
    }

    fn handle_data_sink_reg(&mut self, data_sink_reg: DataSinkReg) {
        match data_sink_reg {
            DataSinkReg::Register { id, data_sink } => {
                if self.data_sinks.len() >= 10 {
                    warn!("too many datasinks"; "count" => self.data_sinks.len());
                    return;
                }
                self.data_sinks.insert(id, data_sink);

                if self.collector.is_none() {
                    let collector = Box::new(CollectorImpl::new(self.scheduler.clone()));
                    self.collector = Some(self.collector_reg_handle.register(collector, false));
                }
            }
            DataSinkReg::Deregister { id } => {
                self.data_sinks.remove(&id);

                if self.data_sinks.is_empty() {
                    self.collector = None;
                }
            }
        }
    }

    fn upload_grouptag_record(&mut self) {
        // When either of records.records and records.others is not empty, we
        // will report it. Only when the cpu_time of all tags is equal, and the
        // number of tags exceeds the max_resource_group limit, will records.records
        // be empty and records.others not be empty. This means that we will report
        // a batch of data that only contains records.others.
        //
        // See: https://github.com/tikv/tikv/issues/12234
        if self.records.is_empty() {
            // This means records.records and records.others are both empty.
            return;
        }

        // Whether endpoint exists or not, records should be taken in order to reset.
        let records = std::mem::take(&mut self.records);
        let report_data: Arc<Vec<ResourceUsageRecord>> = Arc::new(records.into());
        for data_sink in self.data_sinks.values_mut() {
            if let Err(err) = data_sink.try_send(report_data.clone()) {
                warn!("failed to send data to datasink"; "group_by" => "tag", "error" => ?err);
            }
        }
    }

    fn upload_region_record(&mut self) {
        if !self.config.enable_network_io_collection || self.region_records.is_empty() {
            return;
        }

        // Whether endpoint exists or not, records should be taken in order to reset.
        let region_records = std::mem::take(&mut self.region_records);
        let report_data: Arc<Vec<ResourceUsageRecord>> = Arc::new(region_records.into());
        for data_sink in self.data_sinks.values_mut() {
            if let Err(err) = data_sink.try_send(report_data.clone()) {
                warn!("failed to send data to datasink"; "group_by" => "region" ,"error" => ?err);
            }
        }
    }

    fn upload(&mut self) {
        self.upload_grouptag_record();
        self.upload_region_record();
    }

    fn reset(&mut self) {
        self.collector.take();
        self.records.clear();
        self.region_records.clear();
    }
}

/// `Task` represents a task scheduled in [Reporter].
pub enum Task {
    Records(Arc<RawRecords>),
    ConfigChange(PendingConfig),
    DataSinkReg(DataSinkReg),
}

impl Display for Task {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Task::Records(_) => {
                write!(f, "Records")?;
            }
            Task::ConfigChange(_) => {
                write!(f, "ConfigChange")?;
            }
            Task::DataSinkReg(_) => {
                write!(f, "DataSinkReg")?;
            }
        }
        Ok(())
    }
}

/// [ConfigChangeNotifier] for scheduling [Task::ConfigChange]
pub struct ConfigChangeNotifier {
    scheduler: Scheduler<Task>,
}

impl ConfigChangeNotifier {
    pub(crate) fn new(scheduler: Scheduler<Task>) -> Self {
        Self { scheduler }
    }

    /// Queues a config change that the reporter applies only if `pending`
    /// holds the committed config when the task runs. Fails if the reporter
    /// cannot accept the change, so callers never assume that a dropped change
    /// was applied.
    pub fn notify(&self, pending: PendingConfig) -> Result<(), ScheduleError<Task>> {
        self.scheduler.schedule(Task::ConfigChange(pending))
    }
}

/// Constructs a default [Recorder], start it and return the corresponding
/// [ConfigChangeNotifier], [DataSinkRegHandle] and [LazyWorker].
///
/// This function is intended to simplify external use.
pub fn init_reporter(
    config: Config,
    collector_reg_handle: CollectorRegHandle,
) -> (
    ConfigChangeNotifier,
    DataSinkRegHandle,
    Box<LazyWorker<Task>>,
) {
    let mut reporter_worker = WorkerBuilder::new("resource-metering-reporter")
        .pending_capacity(30)
        .create()
        .lazy_build("resource-metering-reporter");
    let reporter_scheduler = reporter_worker.scheduler();
    let data_sink_reg_handle = DataSinkRegHandle::new(reporter_scheduler.clone());
    let reporter = Reporter::new(config, collector_reg_handle, reporter_scheduler.clone());
    reporter_worker.start_with_timer(reporter);
    (
        ConfigChangeNotifier::new(reporter_scheduler),
        data_sink_reg_handle,
        Box::new(reporter_worker),
    )
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering::SeqCst},
    };

    use collections::HashMap;
    use kvproto::resource_usage_agent::ResourceUsageRecord;
    use tikv_util::{
        config::ReadableDuration,
        worker::{LazyWorker, Runnable, RunnableWithTimer},
    };

    use super::{single_target::SingleTargetDataSink, *};
    use crate::{RawRecord, ReadCpuTag, TagInfos, error::Result};

    #[derive(Default, Clone)]
    struct MockDataSink {
        op_count: Arc<AtomicUsize>,
        region_op_count: Arc<AtomicUsize>,
    }

    impl DataSink for MockDataSink {
        fn try_send(&mut self, _records: Arc<Vec<ResourceUsageRecord>>) -> Result<()> {
            self.op_count.fetch_add(1, SeqCst);
            if !_records.is_empty() && _records[0].has_region_record() {
                self.region_op_count.fetch_add(1, SeqCst);
            }
            Ok(())
        }
    }

    #[test]
    fn test_reporter_basic() {
        let scheduler = LazyWorker::new("test-worker").scheduler();
        let collector_reg_handle = CollectorRegHandle::new_for_test();
        let mut r = Reporter::new(Config::default(), collector_reg_handle, scheduler);

        let client = MockDataSink::default();
        r.run(Task::DataSinkReg(DataSinkReg::Register {
            id: DataSinkId(1),
            data_sink: Box::new(client.clone()),
        }));
        r.run(Task::ConfigChange(Arc::new(Mutex::new(Some(Config {
            receiver_address: "abc".to_string(),
            report_receiver_interval: ReadableDuration::minutes(2),
            max_resource_groups: 3000,
            precision: ReadableDuration::secs(2),
            enable_network_io_collection: false,
            enable_detailed_io_collection: false,
        })))));
        assert_eq!(r.get_interval(), Duration::from_secs(120));
        let mut records = HashMap::default();
        records.insert(
            Arc::new(TagInfos::new(
                0,
                0,
                0,
                ReadCpuTag::Excluded,
                Arc::new(b"12345".to_vec()),
            )),
            RawRecord {
                cpu_time: 1,
                read_keys: 2,
                write_keys: 3,
                network_in_bytes: 4,
                network_out_bytes: 5,
                logical_read_bytes: 6,
                logical_write_bytes: 7,
                ..Default::default()
            },
        );
        r.run(Task::Records(Arc::new(RawRecords {
            begin_unix_time_secs: 123,
            duration: Duration::default(),
            records,
        })));
        r.on_timeout();
        r.shutdown();
        assert_eq!(client.op_count.load(SeqCst), 1);
    }

    #[test]
    fn test_reporter_multiple_data_sinks() {
        let scheduler = LazyWorker::new("test-worker").scheduler();
        let collector_reg_handle = CollectorRegHandle::new_for_test();
        let mut r = Reporter::new(Config::default(), collector_reg_handle, scheduler);
        let ds1 = MockDataSink::default();
        let ds2 = MockDataSink::default();
        let ds3 = MockDataSink::default();
        r.run(Task::DataSinkReg(DataSinkReg::Register {
            id: DataSinkId(1),
            data_sink: Box::new(ds1.clone()),
        }));
        r.run(Task::DataSinkReg(DataSinkReg::Register {
            id: DataSinkId(2),
            data_sink: Box::new(ds2.clone()),
        }));
        r.run(Task::DataSinkReg(DataSinkReg::Register {
            id: DataSinkId(3),
            data_sink: Box::new(ds3.clone()),
        }));

        let mut records = HashMap::default();
        records.insert(
            Arc::new(TagInfos::new(
                0,
                0,
                0,
                ReadCpuTag::Excluded,
                Arc::new(b"12345".to_vec()),
            )),
            RawRecord {
                cpu_time: 1,
                read_keys: 2,
                write_keys: 3,
                network_in_bytes: 4,
                network_out_bytes: 5,
                logical_read_bytes: 6,
                logical_write_bytes: 7,
                ..Default::default()
            },
        );

        r.run(Task::Records(Arc::new(RawRecords {
            begin_unix_time_secs: 123,
            duration: Duration::default(),
            records: records.clone(),
        })));

        r.on_timeout();
        assert_eq!(ds1.op_count.load(SeqCst), 1);
        assert_eq!(ds2.op_count.load(SeqCst), 1);
        assert_eq!(ds3.op_count.load(SeqCst), 1);

        r.run(Task::DataSinkReg(DataSinkReg::Deregister {
            id: DataSinkId(2),
        }));

        r.run(Task::Records(Arc::new(RawRecords {
            begin_unix_time_secs: 123,
            duration: Duration::default(),
            records,
        })));

        r.on_timeout();
        assert_eq!(ds1.op_count.load(SeqCst), 2);
        assert_eq!(ds2.op_count.load(SeqCst), 1);
        assert_eq!(ds3.op_count.load(SeqCst), 2);

        r.shutdown();
    }

    /// Forwards tasks to a shared [Reporter] so that the test can inspect its
    /// state, and signals each processed [Task::Records].
    struct SharedReporter {
        reporter: Arc<Mutex<Reporter>>,
        records_processed: std::sync::mpsc::Sender<()>,
    }

    impl Runnable for SharedReporter {
        type Task = Task;

        fn run(&mut self, task: Task) {
            let is_records = matches!(task, Task::Records(_));
            self.reporter.lock().unwrap().run(task);
            if is_records {
                self.records_processed.send(()).unwrap();
            }
        }
    }

    /// Calls `start` against a reporter that is not running yet, fills the
    /// reporter queue, calls `update` on the started value, and then lets the
    /// reporter process its whole queue.
    ///
    /// Returns the started value, kept alive until the state is read, with the
    /// reporter's data sink count and whether it holds a collector.
    fn run_update_with_full_reporter_queue<T>(
        start: impl FnOnce(DataSinkRegHandle) -> T,
        update: impl FnOnce(&mut T),
    ) -> (T, usize, bool) {
        let mut worker = LazyWorker::new_with_pending_capacity("test-reporter", 2);
        let scheduler = worker.scheduler();
        let reporter = Arc::new(Mutex::new(Reporter::new(
            Config::default(),
            CollectorRegHandle::new_for_test(),
            scheduler.clone(),
        )));

        let mut started = start(DataSinkRegHandle::new(scheduler.clone()));
        while scheduler
            .schedule(Task::ConfigChange(PendingConfig::default()))
            .is_ok()
        {}
        update(&mut started);

        // Process the queue, using a trailing records task as a marker.
        scheduler
            .schedule_force(Task::Records(Arc::new(RawRecords::default())))
            .unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        worker.start(SharedReporter {
            reporter: reporter.clone(),
            records_processed: tx,
        });
        rx.recv_timeout(Duration::from_secs(10)).unwrap();

        let (sink_count, has_collector) = {
            let reporter = reporter.lock().unwrap();
            (reporter.data_sinks.len(), reporter.collector.is_some())
        };
        worker.stop();
        (started, sink_count, has_collector)
    }

    #[test]
    fn test_data_sink_deregister_survives_full_reporter_queue() {
        let (_, sink_count, has_collector) = run_update_with_full_reporter_queue(
            |reg_handle| Some(reg_handle.register(Box::new(MockDataSink::default()))),
            |guard| drop(guard.take()),
        );
        assert_eq!(sink_count, 0);
        assert!(!has_collector);
    }

    #[test]
    fn test_clear_receiver_address_with_full_reporter_queue_matches_fresh_start() {
        let env = Arc::new(grpcio::Environment::new(1));
        let single_target_scheduler = LazyWorker::new("test-single-target").scheduler();

        // Start with a receiver address, then clear it online while the
        // reporter queue is full.
        let (_online, online_sinks, online_collector) = run_update_with_full_reporter_queue(
            |reg_handle| {
                SingleTargetDataSink::new(
                    "127.0.0.1:1".to_owned(),
                    env.clone(),
                    reg_handle,
                    single_target_scheduler.clone(),
                )
            },
            |single_target| {
                single_target.run(single_target::Task::ChangeAddress(String::new()));
            },
        );

        // Start fresh with an empty receiver address.
        let (_fresh, fresh_sinks, fresh_collector) = run_update_with_full_reporter_queue(
            |reg_handle| {
                SingleTargetDataSink::new(
                    String::new(),
                    env.clone(),
                    reg_handle,
                    single_target_scheduler.clone(),
                )
            },
            |_| {},
        );

        assert_eq!(fresh_sinks, 0);
        assert!(!fresh_collector);
        assert_eq!(online_sinks, fresh_sinks);
        assert_eq!(online_collector, fresh_collector);
    }

    #[test]
    fn test_reporter_region_data() {
        let scheduler = LazyWorker::new("test-worker").scheduler();
        let collector_reg_handle = CollectorRegHandle::new_for_test();
        let mut r = Reporter::new(Config::default(), collector_reg_handle, scheduler);

        let client = MockDataSink::default();
        r.run(Task::DataSinkReg(DataSinkReg::Register {
            id: DataSinkId(1),
            data_sink: Box::new(client.clone()),
        }));
        r.run(Task::ConfigChange(Arc::new(Mutex::new(Some(Config {
            receiver_address: "abc".to_string(),
            report_receiver_interval: ReadableDuration::minutes(2),
            max_resource_groups: 3000,
            precision: ReadableDuration::secs(2),
            enable_network_io_collection: true,
            enable_detailed_io_collection: false,
        })))));
        assert_eq!(r.get_interval(), Duration::from_secs(120));
        let mut records = HashMap::default();
        records.insert(
            Arc::new(TagInfos::new(
                0,
                1,
                0,
                ReadCpuTag::Excluded,
                Arc::new(b"12345".to_vec()),
            )),
            RawRecord {
                cpu_time: 1,
                read_keys: 2,
                write_keys: 3,
                network_in_bytes: 4,
                network_out_bytes: 5,
                logical_read_bytes: 6,
                logical_write_bytes: 7,
                ..Default::default()
            },
        );
        r.run(Task::Records(Arc::new(RawRecords {
            begin_unix_time_secs: 123,
            duration: Duration::default(),
            records,
        })));
        r.on_timeout();
        r.shutdown();
        assert_eq!(client.op_count.load(SeqCst), 2);
        assert_eq!(client.region_op_count.load(SeqCst), 1);
    }
}
