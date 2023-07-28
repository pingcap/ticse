// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicUsize, Ordering::Relaxed},
        Arc, RwLock,
    },
    time::Duration,
};

use tikv_util::{
    mpsc,
    mpsc::{Receiver, Sender},
    time::Instant,
};
use txn_types::TimeStamp;

#[derive(Clone, Copy, Debug, Default)]
pub struct CopTaskStats {
    pub task_id: u64,
    pub num_reqs: u32,
    pub num_keys: u64,
    pub data_size: u64,
    pub duration_ms: u64,
}

pub struct OverloadConfig {
    pub max_keys: u64,
    pub max_data_size: u64,
    pub process_interval: Duration,
    pub discard_keys: u64,
    pub task_expire: Duration,
    pub overload_expire: Duration,
}

impl Default for OverloadConfig {
    fn default() -> Self {
        Self {
            max_keys: 100_000_000,
            max_data_size: 16 * 1024 * 1024 * 1024,
            process_interval: Duration::from_secs(30),
            discard_keys: 10_000,
            task_expire: Duration::from_secs(60),
            overload_expire: Duration::from_secs(12 * 60 * 60),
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
    UpdateConfig(OverloadConfig),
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
        while let Ok(msg) = self.receiver.recv() {
            match msg {
                WorkerMsg::CopTask(stats) => {
                    self.add_cop_task_stats(stats);
                    if self.last_process_time.saturating_elapsed() > self.config.process_interval {
                        self.process_cop_task_stats();
                        self.last_process_time = Instant::now();
                    }
                }
                WorkerMsg::UpdateConfig(config) => {
                    self.config = config;
                }
                WorkerMsg::Stop => {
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
        let mut new_tasks = HashMap::new();
        let mut new_overloads = self.overload_tasks.clone();
        let now = TimeStamp::physical_now();
        let task_expire_ms = self.config.task_expire.as_millis() as u64;
        for (task_id, stats) in self.cop_tasks.drain() {
            if stats.num_keys > self.config.max_keys || stats.data_size > self.config.max_data_size
            {
                new_overloads.insert(task_id, stats);
                continue;
            }
            if stats.num_keys < self.config.discard_keys {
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
            self.update_overload_tasks(new_overloads);
        }
    }

    fn update_overload_tasks(&mut self, mut new_overloads: HashMap<u64, CopTaskStats>) {
        let now = TimeStamp::physical_now();
        let overload_expire_ms = self.config.overload_expire.as_millis() as u64;
        new_overloads.retain(|task_id, _| {
            let task_physical_time = TimeStamp::new(*task_id).physical();
            if now.saturating_sub(task_physical_time) > overload_expire_ms {
                return false;
            }
            true
        });
        self.overload_tasks = new_overloads.clone();
        self.protector.update(new_overloads);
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
        let _ = self.core.sender.send(WorkerMsg::UpdateConfig(new_config));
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
