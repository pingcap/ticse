// Copyright 2025 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::HashMap;

use tikv_util::{
    error,
    poll_watch::Work,
    shared_cpu::SharedCpu,
    sys::{cpu_time::ProcessStat, thread::Pid},
};

use crate::{CpuType, Metric, Resource, ResourceEvent, Scope, Severity};

pub struct ThreadCollector {
    process_id: Pid,
    thread_ids: Vec<Pid>,
}

impl ThreadCollector {
    pub fn new(thread_prefix: String) -> Self {
        let process_id = tikv_util::sys::thread::process_id();
        let mut thread_ids = vec![];
        let thread_name_map = tikv_util::sys::thread::THREAD_NAME_HASHMAP.lock().unwrap();
        for (k, v) in thread_name_map.iter() {
            if v.starts_with(&thread_prefix) {
                thread_ids.push(*k);
            }
        }
        drop(thread_name_map);
        Self {
            process_id,
            thread_ids,
        }
    }

    pub(crate) fn collect_cpu_time(&self) -> f64 {
        let mut cpu_time = 0.0;
        for tid in &self.thread_ids {
            if let Ok(stat) = tikv_util::sys::thread::thread_stat(self.process_id, *tid) {
                cpu_time += stat.total_cpu_time();
            }
        }
        cpu_time
    }
}

pub struct DiskCollector {
    dir: String,
}

impl DiskCollector {
    pub fn new(dir: String) -> Self {
        Self { dir }
    }

    pub(crate) fn collect_used_bytes(&self) -> u64 {
        if self.dir.is_empty() {
            return 0;
        }
        let fs_stats = match fs2::statvfs(self.dir.as_str()) {
            Ok(stats) => stats,
            Err(e) => {
                error!("failed to get fs stats for {}, err {:?}", self.dir, e);
                return 0;
            }
        };
        fs_stats.total_space() - fs_stats.available_space()
    }
}

pub struct ProcessCpuCollector;

impl ProcessCpuCollector {
    pub fn new() -> Self {
        Self
    }

    pub(crate) fn collect_cpu_time(&self) -> Option<f64> {
        ProcessStat::cur_proc_stat()
            .ok()
            .map(|stat| stat.total_cpu_time().as_secs_f64())
    }
}

/// The work of these threads, which may also run on threads shared with other
/// work.
fn work_of(cpu_type: CpuType) -> Option<Work> {
    match cpu_type {
        CpuType::RaftWorker => Some(Work::RaftLoop),
        CpuType::Apply => Some(Work::Apply),
        CpuType::GrpcServer => Some(Work::Network),
        CpuType::UnifiedReadPool => Some(Work::Read),
        _ => None,
    }
}

pub struct ResourceCollector {
    cpu: HashMap<CpuType, ThreadCollector>,
    shared: SharedCpu,
    process: ProcessCpuCollector,
    disk: DiskCollector,
    test: bool,
}

impl ResourceCollector {
    pub fn new(dir: String) -> Self {
        let mut cpu = HashMap::new();
        let thread_prefixes = vec![
            (CpuType::RaftWorker, "raftstore_".to_string()),
            (CpuType::RaftIo, "raft_io".to_string()),
            (CpuType::Apply, "apply_".to_string()),
            (CpuType::StatusServer, "status_server".to_string()),
            (CpuType::PdWorker, "pd_worker_".to_string()),
            (CpuType::GrpcServer, "grpc_server_".to_string()),
            (CpuType::UnifiedReadPool, "unified-read-pool".to_string()),
            (CpuType::RemoteCoprocessor, "remote_coproces".to_string()),
        ];
        for (cpu_type, thread_prefix) in thread_prefixes {
            let raft_worker = ThreadCollector::new(thread_prefix);
            cpu.insert(cpu_type, raft_worker);
        }
        let process = ProcessCpuCollector::new();
        let disk = DiskCollector::new(dir);
        Self {
            cpu,
            shared: SharedCpu::default(),
            process,
            disk,
            test: false,
        }
    }

    pub(crate) fn for_test(&mut self, test: bool) {
        self.test = test;
    }

    pub fn collect_cpu_events(&mut self) -> Option<Vec<ResourceEvent>> {
        if self.test {
            return None;
        }
        let mut cpu_events = Vec::with_capacity(self.cpu.len() + 1);
        if let Some(cpu_time) = self.process.collect_cpu_time() {
            cpu_events.push(ResourceEvent::CollectMetric(Metric {
                resource: Resource::Cpu {
                    cpu_type: CpuType::Total,
                    cpu_time,
                },
                scope: Scope::Global,
                severity: Severity::Normal,
            }));
        }
        self.shared.update();
        for (&cpu_type, thread_collector) in &self.cpu {
            let mut cpu_time = thread_collector.collect_cpu_time();
            if let Some(work) = work_of(cpu_type) {
                cpu_time += self.shared.seconds(work);
            }
            cpu_events.push(ResourceEvent::CollectMetric(Metric {
                resource: Resource::Cpu { cpu_type, cpu_time },
                scope: Scope::Global,
                severity: Severity::Normal,
            }))
        }
        Some(cpu_events)
    }

    pub fn collect_disk_events(&self) -> Option<ResourceEvent> {
        if self.test {
            return None;
        }
        let used_bytes = self.disk.collect_used_bytes();
        let event = ResourceEvent::CollectMetric(Metric {
            resource: Resource::Disk { used_bytes },
            scope: Scope::Global,
            severity: Severity::Normal,
        });
        Some(event)
    }
}
