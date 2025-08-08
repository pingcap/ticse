// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashMap, time::Instant};

use tikv_util::sys::thread::Pid;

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

    pub(crate) fn collect_cpu_time(&self) -> (Instant, f64) {
        let mut cpu_time = 0.0;
        let now = Instant::now();
        for tid in &self.thread_ids {
            if let Ok(stat) = tikv_util::sys::thread::thread_stat(self.process_id, *tid) {
                cpu_time += stat.total_cpu_time();
            }
        }
        (now, cpu_time)
    }
}

pub struct ResourceCollector {
    cpu: HashMap<CpuType, ThreadCollector>,
}

impl Default for ResourceCollector {
    fn default() -> Self {
        Self::new()
    }
}

impl ResourceCollector {
    pub fn new() -> Self {
        let mut cpu = HashMap::new();
        let thread_prefixes = vec![
            (CpuType::RaftWorker, "raftstore_".to_string()),
            (CpuType::RaftIo, "raft_io".to_string()),
            (CpuType::Apply, "apply_".to_string()),
            (CpuType::StatusServer, "status_server".to_string()),
            (CpuType::PdWorker, "pd_worker_".to_string()),
            (CpuType::GrpcServer, "grpc_server_".to_string()),
            (CpuType::UnifiedReadPool, "unified_read_pool_".to_string()),
            (CpuType::RemoteCoprocessor, "remote_coproces".to_string()),
        ];
        for (cpu_type, thread_prefix) in thread_prefixes {
            let raft_worker = ThreadCollector::new(thread_prefix);
            cpu.insert(cpu_type, raft_worker);
        }
        Self { cpu }
    }

    pub fn collect_cpu_events(&self) -> Vec<ResourceEvent> {
        let mut cpu_events = Vec::with_capacity(self.cpu.len());
        for (&cpu_type, thread_collector) in &self.cpu {
            let (_, cpu_time) = thread_collector.collect_cpu_time();
            cpu_events.push(ResourceEvent::CollectMetric(Metric {
                resource: Resource::Cpu { cpu_type, cpu_time },
                scope: Scope::Global,
                severity: Severity::Normal,
            }))
        }
        cpu_events
    }
}
