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
        registered: Arc<Mutex<Vec<DataSinkId>>>,
        records_processed: std::sync::mpsc::Sender<()>,
    }

    impl Runnable for SharedReporter {
        type Task = Task;

        fn run(&mut self, task: Task) {
            if let Task::DataSinkReg(DataSinkReg::Register { id, .. }) = &task {
                self.registered.lock().unwrap().push(*id);
            }
            let is_records = matches!(task, Task::Records(_));
            self.reporter.lock().unwrap().run(task);
            if is_records {
                self.records_processed.send(()).unwrap();
            }
        }
    }

    /// A reporter with a small queue that it processes only on request, so that
    /// a test can act while the queue is full.
    struct PausedReporter {
        worker: LazyWorker<Task>,
        scheduler: Scheduler<Task>,
        reporter: Arc<Mutex<Reporter>>,
        /// Data sinks whose registration reached the reporter, in order.
        registered: Arc<Mutex<Vec<DataSinkId>>>,
        records_processed: Option<std::sync::mpsc::Receiver<()>>,
    }

    impl PausedReporter {
        fn new() -> Self {
            let worker = LazyWorker::new_with_pending_capacity("test-reporter", 2);
            let scheduler = worker.scheduler();
            let reporter = Arc::new(Mutex::new(Reporter::new(
                Config::default(),
                CollectorRegHandle::new_for_test(),
                scheduler.clone(),
            )));
            Self {
                worker,
                scheduler,
                reporter,
                registered: Arc::default(),
                records_processed: None,
            }
        }

        fn reg_handle(&self) -> DataSinkRegHandle {
            DataSinkRegHandle::new(self.scheduler.clone())
        }

        /// Fills the queue. Call it before the first `process_queue`.
        fn fill_queue(&self) {
            assert!(self.records_processed.is_none());
            while self
                .scheduler
                .schedule(Task::ConfigChange(PendingConfig::default()))
                .is_ok()
            {}
        }

        /// Processes everything queued so far, using a trailing records task as
        /// a marker. The reporter keeps running afterwards.
        fn process_queue(&mut self) {
            self.scheduler
                .schedule_force(Task::Records(Arc::new(RawRecords::default())))
                .unwrap();
            if self.records_processed.is_none() {
                let (tx, rx) = std::sync::mpsc::channel();
                self.worker.start(SharedReporter {
                    reporter: self.reporter.clone(),
                    registered: self.registered.clone(),
                    records_processed: tx,
                });
                self.records_processed = Some(rx);
            }
            self.records_processed
                .as_ref()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
        }

        fn registered(&self) -> Vec<DataSinkId> {
            self.registered.lock().unwrap().clone()
        }

        fn data_sinks(&self) -> Vec<DataSinkId> {
            let reporter = self.reporter.lock().unwrap();
            reporter.data_sinks.keys().copied().collect()
        }

        fn has_collector(&self) -> bool {
            self.reporter.lock().unwrap().collector.is_some()
        }
    }

    impl Drop for PausedReporter {
        fn drop(&mut self) {
            self.worker.stop();
        }
    }

    fn new_single_target(address: &str, reporter: &PausedReporter) -> SingleTargetDataSink {
        SingleTargetDataSink::new(
            address.to_owned(),
            Arc::new(grpcio::Environment::new(1)),
            reporter.reg_handle(),
            LazyWorker::new("test-single-target").scheduler(),
        )
    }

    fn change_address(single_target: &mut SingleTargetDataSink, address: &str) {
        single_target.run(single_target::Task::ChangeAddress(address.to_owned()));
    }

    #[test]
    fn test_data_sink_deregister_survives_full_reporter_queue() {
        let mut reporter = PausedReporter::new();
        let guard = reporter
            .reg_handle()
            .register(Box::new(MockDataSink::default()));
        reporter.fill_queue();
        drop(guard);
        reporter.process_queue();
        assert_eq!(reporter.registered().len(), 1);
        assert!(reporter.data_sinks().is_empty());
        assert!(!reporter.has_collector());
    }

    #[test]
    fn test_clear_receiver_address_with_full_reporter_queue_matches_fresh_start() {
        // Start with a receiver address, then clear it online while the
        // reporter queue is full.
        let mut online = PausedReporter::new();
        let mut online_target = new_single_target("127.0.0.1:1", &online);
        online.fill_queue();
        change_address(&mut online_target, "");
        online.process_queue();
        assert_eq!(online.registered().len(), 1);

        // Start fresh with an empty receiver address.
        let mut fresh = PausedReporter::new();
        let _fresh_target = new_single_target("", &fresh);
        fresh.process_queue();

        assert!(fresh.data_sinks().is_empty());
        assert!(!fresh.has_collector());
        assert_eq!(online.data_sinks(), fresh.data_sinks());
        assert_eq!(online.has_collector(), fresh.has_collector());
    }

    #[test]
    fn test_reset_receiver_address_with_full_reporter_queue_registers_new_sink() {
        let mut reporter = PausedReporter::new();
        let mut single_target = new_single_target("127.0.0.1:1", &reporter);

        // Clear and then set the address while the reporter queue is full.
        reporter.fill_queue();
        change_address(&mut single_target, "");
        change_address(&mut single_target, "127.0.0.1:2");
        reporter.process_queue();

        // Only the sink registered by the second change is live.
        let registered = reporter.registered();
        assert_eq!(registered.len(), 2);
        assert_eq!(reporter.data_sinks(), [registered[1]]);
        assert!(reporter.has_collector());

        // The single target owns the new sink, so clearing removes it.
        change_address(&mut single_target, "");
        reporter.process_queue();
        assert!(reporter.data_sinks().is_empty());
        assert!(!reporter.has_collector());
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
