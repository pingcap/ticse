// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fmt,
    fmt::{Display, Formatter},
};

use crate::Config;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ResourceType {
    Cpu,
    Memory,
    Disk,
    Network,
    Read,
    Write,
    PendingCompactionWal,
    MemTable,
    L0Table,
}

#[derive(Debug, Clone, Copy)]
pub enum Resource {
    // Physical
    Cpu { cpu_time_ms: u32 },
    Memory { used_bytes: u64 },
    Disk { used_bytes: u64 },
    Network { used_bytes: u64 },
    // Logical
    Read { bytes: u64, cpu_time_ms: u32 },
    Write { bytes: u64 },
    PendingCompactionWal { count: u64 },
    MemTable { bytes: u64 },
    L0Table { bytes: u64 },
}

impl Resource {
    pub(crate) fn resource_type(&self) -> ResourceType {
        match self {
            Resource::Cpu { .. } => ResourceType::Cpu,
            Resource::Memory { .. } => ResourceType::Memory,
            Resource::Disk { .. } => ResourceType::Disk,
            Resource::Network { .. } => ResourceType::Network,
            Resource::Read { .. } => ResourceType::Read,
            Resource::Write { .. } => ResourceType::Write,
            Resource::PendingCompactionWal { .. } => ResourceType::PendingCompactionWal,
            Resource::MemTable { .. } => ResourceType::MemTable,
            Resource::L0Table { .. } => ResourceType::L0Table,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Scope {
    Global,
    Keyspace { keyspace_id: u32 },
    Region { keyspace_id: u32, region_id: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Severity {
    Normal,
    Stressed,
    Critical,
    Exhausted,
}

impl Severity {
    pub(crate) fn get_severity(ratio: f64) -> Severity {
        let mut severity = Severity::Normal;
        if ratio >= 0.25 {
            severity = Severity::Stressed;
        } else if ratio >= 0.50 {
            severity = Severity::Critical;
        } else if ratio >= 0.75 {
            severity = Severity::Exhausted;
        }
        severity
    }

    pub(crate) fn is_not_normal(&self) -> bool {
        !self.eq(&Severity::Normal)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Metric {
    pub resource: Resource,
    pub scope: Scope,
    pub severity: Severity,
}

pub enum Event {
    CollectMetric(Metric),
    UpdateConfig(Config),
    Stop,
}

impl Display for Event {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Event::CollectMetric { .. } => {
                write!(f, "CollectMetric")?;
            }
            Event::UpdateConfig(_) => {
                write!(f, "UpdateConfig")?;
            }
            Event::Stop => {
                write!(f, "Stop")?;
            }
        }
        Ok(())
    }
}
