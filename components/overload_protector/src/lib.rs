// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

#[macro_use]
extern crate serde_derive;

use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicUsize, Ordering::Relaxed},
        Arc, RwLock,
    },
    time::Duration,
};

use tikv_util::{
    config::ReadableDuration,
    info, mpsc,
    mpsc::{Receiver, Sender},
    time::Instant,
};
use txn_types::TimeStamp;

#[derive(Clone, Copy, Debug, Default)]
pub struct CopTaskStats {
    pub task_id: u64,
    pub num_keys: u64,
    pub data_size: u64,
    pub num_reqs: u32,
    pub duration_ms: u32,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct OverloadConfig {
    pub max_keys: u64,
    pub max_data_size: u64,
    pub discard_keys: u64,
    pub process_interval: ReadableDuration,
    pub task_expire: ReadableDuration,
}

impl Default for OverloadConfig {
    fn default() -> Self {
        Self {
            max_keys: 400_000_000,
            max_data_size: 64 * 1024 * 1024 * 1024,
            process_interval: ReadableDuration(Duration::from_secs(60)),
            discard_keys: 10_000,
            task_expire: ReadableDuration(Duration::from_secs(5 * 60)),
        }
    }
}

pub struct OverloadProtectorWorker {
    cop_tasks: HashMap<u64, CopTaskStats>,
    receiver: Receiver<WorkerMsg>,
    protector: OverloadProtector,
    last_process_time: Instant,
    overload_tasks: HashMap<u64, CopTaskStats>,
    config: OverloadConfig,
}

enum WorkerMsg {
    CopTask(CopTaskStats),
    UpdateConfig(Box<OverloadConfig>),
    Stop,
}

impl OverloadProtectorWorker {
    pub fn new(config: OverloadConfig) -> Self {
        let (sender, receiver) = mpsc::unbounded();
        Self {
            cop_tasks: Default::default(),
            receiver,
            protector: OverloadProtector::new(sender),
            last_process_time: Instant::now(),
            overload_tasks: Default::default(),
            config,
        }
    }

    pub fn run(&mut self) {
        info!("overload protector worker run");
        while let Ok(msg) = self.receiver.recv() {
            match msg {
                WorkerMsg::CopTask(stats) => {
                    self.add_cop_task_stats(stats);
                    if self.last_process_time.saturating_elapsed() > self.config.process_interval.0
                    {
                        self.process_cop_task_stats();
                        self.last_process_time = Instant::now();
                    }
                }
                WorkerMsg::UpdateConfig(config) => {
                    self.config = config.into();
                }
                WorkerMsg::Stop => {
                    info!("overload protector worker stopped");
                    break;
                }
            }
        }
    }

    pub fn get_protector(&self) -> OverloadProtector {
        self.protector.clone()
    }

    fn add_cop_task_stats(&mut self, stats: CopTaskStats) {
        let task_id = stats.task_id;
        let old = self
            .cop_tasks
            .entry(task_id)
            .or_insert_with(|| CopTaskStats {
                task_id,
                num_reqs: 0,
                num_keys: 0,
                data_size: 0,
                duration_ms: 0,
            });
        old.num_reqs += 1;
        old.num_keys += stats.num_keys;
        old.data_size += stats.data_size;
        old.duration_ms += stats.duration_ms;
    }

    fn process_cop_task_stats(&mut self) {
        let mut new_tasks = HashMap::with_capacity(self.cop_tasks.len());
        let mut new_overloads = self.overload_tasks.clone();
        let now = TimeStamp::physical_now();
        let task_expire_ms = self.config.task_expire.as_millis();
        for (task_id, stats) in self.cop_tasks.drain() {
            if stats.num_keys < self.config.discard_keys {
                continue;
            }
            if new_overloads.contains_key(&task_id) {
                continue;
            };
            if stats.num_keys > self.config.max_keys || stats.data_size > self.config.max_data_size
            {
                info!("cop task is overloaded"; "task_id" => task_id, "stats" => ?stats);
                new_overloads.insert(task_id, stats);
                continue;
            }
            let task_physical_time = TimeStamp::new(task_id).physical();
            if now.saturating_sub(task_physical_time) > task_expire_ms {
                continue;
            }
            new_tasks.insert(task_id, stats);
        }
        self.cop_tasks = new_tasks;
        if !new_overloads.is_empty() || !self.overload_tasks.is_empty() {
            self.overload_tasks = new_overloads.clone();
            self.protector.update(new_overloads);
        }
    }
}

#[derive(Clone)]
pub struct OverloadProtector {
    core: Arc<OverloadTasksCore>,
}

impl OverloadProtector {
    fn new(sender: Sender<WorkerMsg>) -> Self {
        Self {
            core: Arc::new(OverloadTasksCore {
                tasks: RwLock::new(HashMap::new()),
                task_count: AtomicUsize::new(0),
                sender,
            }),
        }
    }

    pub fn is_overloaded(&self, task_id: u64) -> Option<CopTaskStats> {
        if self.core.task_count.load(Relaxed) == 0 {
            return None;
        }
        let tasks = self.core.tasks.read().unwrap();
        tasks.get(&task_id).cloned()
    }

    pub fn report_cop_task_stats(&self, cop_task_stats: CopTaskStats) {
        if cop_task_stats.task_id == 0 || cop_task_stats.task_id == u64::MAX {
            // discard invalid task id.
            return;
        }
        let _ = self.core.sender.send(WorkerMsg::CopTask(cop_task_stats));
    }

    pub fn update_config(&self, new_config: OverloadConfig) {
        let _ = self.core.sender.send(WorkerMsg::UpdateConfig(Box::new(new_config)));
    }

    pub fn stop(&self) {
        let _ = self.core.sender.send(WorkerMsg::Stop);
    }

    fn update(&self, new_tasks: HashMap<u64, CopTaskStats>) {
        let mut tasks = self.core.tasks.write().unwrap();
        *tasks = new_tasks;
        self.core.task_count.store(tasks.len(), Relaxed);
    }
}

struct OverloadTasksCore {
    tasks: RwLock<HashMap<u64, CopTaskStats>>,
    task_count: AtomicUsize,
    sender: Sender<WorkerMsg>,
}

#[test]
fn test_overload_protector() {
    let mut cfg = OverloadConfig::default();
    cfg.max_keys = 100;
    cfg.discard_keys = 10;
    cfg.max_data_size = 1024;
    cfg.process_interval = ReadableDuration(Duration::from_millis(100));
    cfg.task_expire = ReadableDuration(Duration::from_millis(1000));
    let mut worker = OverloadProtectorWorker::new(cfg);
    let protector = worker.get_protector();
    std::thread::spawn(move || {
        worker.run();
    });
    let physical_now = TimeStamp::physical_now();
    let task_id_1 = TimeStamp::compose(physical_now, 1).into_inner();
    let task_id_2 = TimeStamp::compose(physical_now, 2).into_inner();
    let task_id_3 = TimeStamp::compose(physical_now, 3).into_inner();
    let task_id_4 = TimeStamp::compose(physical_now, 4).into_inner();
    let task_id_5 = TimeStamp::compose(physical_now, 5).into_inner();
    let report_stats = |task_id: u64, keys: u64, data_size: u64| {
        protector.report_cop_task_stats(CopTaskStats {
            task_id,
            num_keys: keys,
            data_size,
            num_reqs: 1,
            duration_ms: 1,
        })
    };
    for _ in 0..20 {
        std::thread::sleep(Duration::from_millis(15));
        // task id 1 is overloaded by key.
        report_stats(task_id_1, 11, 10);
        // task id 2 is overloaded by data size.
        report_stats(task_id_2, 2, 100);
        // task id 3 is discarded.
        report_stats(task_id_3, 1, 1);
        // task id 4 is is not discarded by not overloaded.
        report_stats(task_id_4, 3, 10);
        // task id 5 is is not discarded by not overloaded.
        report_stats(task_id_5, 3, 10);
    }
    assert!(protector.is_overloaded(task_id_1).is_some());
    assert!(protector.is_overloaded(task_id_2).is_some());
    assert!(protector.is_overloaded(task_id_3).is_none());
    assert!(protector.is_overloaded(task_id_4).is_none());
    assert!(protector.is_overloaded(task_id_5).is_none());

    // task id 4 keep report.
    for _ in 0..20 {
        std::thread::sleep(Duration::from_millis(15));
        report_stats(task_id_4, 3, 10);
    }
    assert!(protector.is_overloaded(task_id_4).is_some());

    // task id 5 expires
    std::thread::sleep(Duration::from_millis(1000));
    for _ in 0..20 {
        std::thread::sleep(Duration::from_millis(15));
        report_stats(task_id_5, 3, 10);
    }
    assert!(protector.is_overloaded(task_id_5).is_none());

    protector.stop();
}
