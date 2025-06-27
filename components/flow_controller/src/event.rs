// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

#[derive(Debug, Clone)]
pub enum Resource {
    // Physical
    CPU { usage: f64 },
    Memory { used_bytes: u64 },
    Disk { used_bytes: u64 },
    NetworkUsage { used_bytes: u64 },
    // Logical
    Read { bytes: u64, cpu_time_ms: u64 },
    Write { bytes: u64 },
    PendingCompactionWAL { count: u64 },
    MemTable { bytes: u64 },
    L0Table { bytes: u64 },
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

#[derive(Debug, Clone)]
pub struct Event {
    pub resource: Resource,
    pub scope: Scope,
    pub severity: Severity,
}
