// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashMap;

use tikv_util::{error, sys::thread::Pid};

use crate::{CpuType, Metric, Resource, ResourceEvent, Scope, Severity};

pub struct ThreadCollector {
    process_id: Pid,
    thread_prefixes: Vec<String>,
    thread_ids: Vec<Pid>,
}

impl ThreadCollector {
    pub fn new(thread_prefix: String) -> Self {
        Self::new_with_prefixes(vec![thread_prefix])
    }

    pub fn new_with_prefixes(thread_prefixes: Vec<String>) -> Self {
        let process_id = tikv_util::sys::thread::process_id();
        let thread_ids = Self::collect_thread_ids(&thread_prefixes);
        Self {
            process_id,
            thread_prefixes,
            thread_ids,
        }
    }

    fn matches_thread_name(thread_prefixes: &[String], thread_name: &str) -> bool {
        thread_prefixes
            .iter()
            .any(|thread_prefix| thread_name.starts_with(thread_prefix))
    }

    fn collect_thread_ids(thread_prefixes: &[String]) -> Vec<Pid> {
        let mut thread_ids = Vec::new();
        let thread_name_map = tikv_util::sys::thread::THREAD_NAME_HASHMAP.lock().unwrap();
        for (k, v) in thread_name_map.iter() {
            if Self::matches_thread_name(thread_prefixes, v) {
                thread_ids.push(*k);
            }
        }
        thread_ids
    }

    fn refresh_if_empty(&mut self) {
        if self.thread_ids.is_empty() {
            self.thread_ids = Self::collect_thread_ids(&self.thread_prefixes);
        }
    }

    pub(crate) fn collect_cpu_time(&mut self) -> f64 {
        self.refresh_if_empty();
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

pub struct ResourceCollector {
    cpu: HashMap<CpuType, ThreadCollector>,
    disk: DiskCollector,
    test: bool,
}

impl ResourceCollector {
    pub fn new(dir: String) -> Self {
        let mut cpu = HashMap::new();
        let thread_prefixes = vec![
            (
                CpuType::RaftWorker,
                vec![
                    "raftstore_".to_string(),
                    "raftstore-".to_string(),
                    "rs-".to_string(),
                ],
            ),
            (CpuType::RaftIo, vec!["raft_io".to_string()]),
            (
                CpuType::Apply,
                vec!["apply_".to_string(), "apply".to_string()],
            ),
            (CpuType::StatusServer, vec!["status_server".to_string()]),
            (CpuType::PdWorker, vec!["pd_worker_".to_string()]),
            (CpuType::GrpcServer, vec!["grpc_server_".to_string()]),
            (
                CpuType::UnifiedReadPool,
                vec!["unified-read-pool".to_string()],
            ),
            (
                CpuType::RemoteCoprocessor,
                vec!["remote_coproces".to_string()],
            ),
        ];
        for (cpu_type, thread_prefixes) in thread_prefixes {
            let raft_worker = ThreadCollector::new_with_prefixes(thread_prefixes);
            cpu.insert(cpu_type, raft_worker);
        }
        let disk = DiskCollector::new(dir);
        Self {
            cpu,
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
        let mut cpu_events = Vec::with_capacity(self.cpu.len());
        for (&cpu_type, thread_collector) in &mut self.cpu {
            let cpu_time = thread_collector.collect_cpu_time();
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn thread_collector_matches_raftstore_v1_v2_and_apply_prefixes() {
        let raft_prefixes = vec![
            "raftstore_".to_string(),
            "raftstore-".to_string(),
            "rs-".to_string(),
        ];
        let apply_prefixes = vec!["apply_".to_string(), "apply".to_string()];

        assert!(ThreadCollector::matches_thread_name(
            &raft_prefixes,
            "raftstore_1_0"
        ));
        assert!(ThreadCollector::matches_thread_name(
            &raft_prefixes,
            "raftstore-1-0"
        ));
        assert!(ThreadCollector::matches_thread_name(
            &raft_prefixes,
            "rs-1-0"
        ));
        assert!(ThreadCollector::matches_thread_name(
            &apply_prefixes,
            "apply-0"
        ));
        assert!(ThreadCollector::matches_thread_name(
            &apply_prefixes,
            "apply_0"
        ));
        assert!(!ThreadCollector::matches_thread_name(
            &raft_prefixes,
            "apply-0"
        ));
    }
}
