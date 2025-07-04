// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ResourceType {
    CPU,
    Memory,
    Disk,
    Network,
    Read,
    Write,
    PendingCompactionWAL,
    MemTable,
    L0Table,
}

#[derive(Debug, Clone, Copy)]
pub enum Resource {
    // Physical
    CPU { cpu_time_ms: u64 },
    Memory { used_bytes: u64 },
    Disk { used_bytes: u64 },
    Network { used_bytes: u64 },
    // Logical
    Read { bytes: u64, cpu_time_ms: u64 },
    Write { bytes: u64 },
    PendingCompactionWAL { count: u64 },
    MemTable { bytes: u64 },
    L0Table { bytes: u64 },
}

impl Resource {
    pub(crate) fn resource_type(&self) -> ResourceType {
        match self {
            Resource::CPU { .. } => ResourceType::CPU,
            Resource::Memory { .. } => ResourceType::Memory,
            Resource::Disk { .. } => ResourceType::Disk,
            Resource::Network { .. } => ResourceType::Network,
            Resource::Read { .. } => ResourceType::Read,
            Resource::Write { .. } => ResourceType::Write,
            Resource::PendingCompactionWAL { .. } => ResourceType::PendingCompactionWAL,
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
pub struct Event {
    pub resource: Resource,
    pub scope: Scope,
    pub severity: Severity,
}
