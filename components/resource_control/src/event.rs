// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fmt,
    fmt::{Display, Formatter},
};

use crate::Config;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ResourceType {
    Cpu { cpu_type: CpuType },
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
    Cpu { cpu_type: CpuType, cpu_time: f64 },
    Memory { used_bytes: u64 },
    Disk { used_bytes: u64 },
    Network { used_bytes: u64 },
    // Logical
    Read { bytes: u64 },
    Write { bytes: u64 },
    PendingCompactionWal { count: u64 },
    MemTable { bytes: u64 },
    L0Table { bytes: u64 },
}

impl Resource {
    pub(crate) fn resource_type(&self) -> ResourceType {
        match self {
            Resource::Cpu { cpu_type, .. } => ResourceType::Cpu {
                cpu_type: *cpu_type,
            },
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
pub enum CpuType {
    ToTal,
    RaftWorker,
    RaftIo,
    Apply,
    StatusServer,
    PdWorker,
    GrpcServer,
    UnifiedReadPool,
    RemoteCoprocessor,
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

#[derive(Debug, Clone, Copy)]
pub struct SeverityThreshold {
    pub stressed: f64,
    pub critical: f64,
    pub exhausted: f64,
}

impl Default for SeverityThreshold {
    fn default() -> SeverityThreshold {
        SeverityThreshold {
            stressed: 0.4,
            critical: 0.7,
            exhausted: 0.9,
        }
    }
}

impl Severity {
    pub(crate) fn get_severity(ratio: f64, severity_threshold: SeverityThreshold) -> Severity {
        let mut severity = Severity::Normal;
        if ratio >= severity_threshold.exhausted {
            severity = Severity::Exhausted;
        } else if ratio >= severity_threshold.critical {
            severity = Severity::Critical;
        } else if ratio >= severity_threshold.stressed {
            severity = Severity::Stressed;
        }
        severity
    }

    pub(crate) fn is_abnormal(&self) -> bool {
        !self.eq(&Severity::Normal)
    }
}

impl Display for Severity {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Severity::Normal => {
                write!(f, "Normal")?;
            }
            Severity::Stressed => {
                write!(f, "Stressed")?;
            }
            Severity::Critical => {
                write!(f, "Critical")?;
            }
            Severity::Exhausted => {
                write!(f, "Exhausted")?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Metric {
    pub resource: Resource,
    pub scope: Scope,
    pub severity: Severity,
}

pub enum ResourceEvent {
    CollectMetric(Metric),
    UpdateConfig(Config),
    Tick,
    Stop,
}

impl Display for ResourceEvent {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            ResourceEvent::CollectMetric { .. } => {
                write!(f, "CollectMetric")?;
            }
            ResourceEvent::UpdateConfig(_) => {
                write!(f, "UpdateConfig")?;
            }
            ResourceEvent::Tick => {
                write!(f, "Tick")?;
            }
            ResourceEvent::Stop => {
                write!(f, "Stop")?;
            }
        }
        Ok(())
    }
}
