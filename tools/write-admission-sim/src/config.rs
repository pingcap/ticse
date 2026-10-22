// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use serde::{Deserialize, Serialize};

use crate::controller::CostModel;

/// Effective JSON configuration. Omitted fields use explicit synthetic
/// defaults.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub duration_ms: u64,
    pub warmup_ms: u64,
    pub drain_ms: u64,
    pub cooldown_ms: u64,
    pub report_interval_ms: u64,
    pub lsm_sample_ms: u64,
    pub max_wait_ms: u64,
    pub key_cost: u64,
    pub request_cost: u64,
    pub inflight_count: usize,
    pub inflight_bytes: usize,
    pub pending_bytes: usize,
    pub tenant_pending_bytes: usize,
    pub max_events: u64,
    pub pipeline: Pipeline,
    pub tenants: Vec<Tenant>,
    pub fault: Fault,
    pub pressure_overrides: Vec<PressureOverride>,
}

impl Default for Config {
    fn default() -> Self {
        let cost = CostModel::default();
        Self {
            duration_ms: 25_000,
            warmup_ms: 3_000,
            drain_ms: 30_000,
            cooldown_ms: 10_000,
            report_interval_ms: 100,
            lsm_sample_ms: 10_000,
            max_wait_ms: 3_000,
            key_cost: cost.key_cost,
            request_cost: cost.request_cost,
            inflight_count: 256,
            inflight_bytes: 256 << 20,
            pending_bytes: 256 << 20,
            tenant_pending_bytes: 128 << 20,
            max_events: 5_000_000,
            pipeline: Pipeline::default(),
            tenants: vec![
                Tenant {
                    name: "small".into(),
                    id: 2,
                    start_ms: 0,
                    end_ms: 25_000,
                    qps: Some(300),
                    concurrency: 32,
                    bytes: 128,
                    keys: 1,
                },
                Tenant {
                    name: "noisy".into(),
                    id: 1,
                    start_ms: 5_000,
                    end_ms: 15_000,
                    qps: None,
                    concurrency: 32,
                    bytes: 400 << 10,
                    keys: 400,
                },
            ],
            fault: Fault::default(),
            pressure_overrides: Vec::new(),
        }
    }
}

/// All capacities below describe a synthetic service model, not TiKV defaults.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Pipeline {
    pub scheduler_workers: usize,
    pub scheduler_fixed_us: u64,
    pub scheduler_us_per_key: f64,
    pub wal_fixed_us: u64,
    pub wal_bytes_per_sec: f64,
    pub wal_batch_bytes: usize,
    pub wal_batch_pause_us: u64,
    pub apply_workers: usize,
    pub apply_fixed_us: u64,
    pub apply_us_per_key: f64,
    pub response_us: u64,
    pub flush_bytes_per_sec: f64,
    pub compaction_bytes_per_sec: f64,
    pub memtable_soft_bytes: f64,
    pub l0_soft_bytes: f64,
    pub tenant_memtable_soft_bytes: f64,
    pub flow_retry_us: u64,
}

impl Default for Pipeline {
    fn default() -> Self {
        Self {
            scheduler_workers: 4,
            scheduler_fixed_us: 50,
            scheduler_us_per_key: 0.5,
            wal_fixed_us: 200,
            wal_bytes_per_sec: 1024.0 * (1 << 20) as f64,
            wal_batch_bytes: 4 << 20,
            wal_batch_pause_us: 1_000,
            apply_workers: 4,
            apply_fixed_us: 100,
            apply_us_per_key: 1.0,
            response_us: 5_000,
            flush_bytes_per_sec: 256.0 * (1 << 20) as f64,
            compaction_bytes_per_sec: 256.0 * (1 << 20) as f64,
            memtable_soft_bytes: (1u64 << 30) as f64,
            l0_soft_bytes: (2u64 << 30) as f64,
            tenant_memtable_soft_bytes: (256 << 20) as f64,
            flow_retry_us: 10_000,
        }
    }
}

/// One entry models scheduler commands, NOT SQL transactions or rows.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Tenant {
    pub name: String,
    pub id: u32,
    pub start_ms: u64,
    pub end_ms: u64,
    /// None selects closed-loop; open-loop suppresses arrivals at concurrency.
    pub qps: Option<u64>,
    pub concurrency: usize,
    pub bytes: usize,
    pub keys: usize,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Fault {
    pub start_ms: u64,
    pub end_ms: u64,
    pub wal_capacity_factor: f64,
    pub apply_time_factor: f64,
    pub flush_capacity_factor: f64,
    pub compaction_capacity_factor: f64,
}

impl Default for Fault {
    fn default() -> Self {
        Self {
            start_ms: 8_000,
            end_ms: 14_000,
            wal_capacity_factor: 1.0,
            apply_time_factor: 1.0,
            flush_capacity_factor: 1.0,
            compaction_capacity_factor: 1.0,
        }
    }
}

/// Synthetic sensor input, intentionally independent of service capacities.
/// Frozen sources retain their original generation and timestamp.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PressureOverride {
    pub start_ms: u64,
    pub end_ms: u64,
    pub domain: Domain,
    pub signal: Signal,
}

/// Feedback domains already understood by production admission.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Domain {
    Wal,
    Apply,
    Lsm,
    Memory,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Signal {
    Healthy,
    Hold,
    Pressured,
    Unknown,
    Freeze,
}

impl Config {
    /// Reject invalid units, ambiguous overrides and unbounded virtual
    /// timelines before allocating jobs or running the controller.
    pub fn validate(&self) -> Result<(), String> {
        let p = &self.pipeline;
        let times = [
            self.max_wait_ms,
            self.report_interval_ms,
            self.lsm_sample_ms,
            self.cooldown_ms,
            self.fault.start_ms,
            self.fault.end_ms,
        ];
        if times.iter().any(|ms| *ms > 3_600_000)
            || self.pressure_overrides.iter().any(|o| o.end_ms > 3_600_000)
        {
            return Err("time settings must not exceed one hour".into());
        }
        if self.duration_ms == 0
            || self.warmup_ms >= self.duration_ms
            || self.duration_ms.saturating_add(self.drain_ms) > 3_600_000
            || self.report_interval_ms == 0
            || self.lsm_sample_ms == 0
            || self.max_wait_ms == 0
            || self.max_events == 0
            || self.tenants.is_empty()
            || self.inflight_count == 0
            || self.inflight_bytes == 0
            || self.pending_bytes == 0
            || self.tenant_pending_bytes == 0
            || p.scheduler_workers == 0
            || p.apply_workers == 0
            || p.wal_batch_bytes == 0
            || p.flow_retry_us == 0
            || [
                p.flow_retry_us,
                p.wal_batch_pause_us,
                p.response_us,
                p.scheduler_fixed_us,
                p.apply_fixed_us,
                p.wal_fixed_us,
            ]
            .iter()
            .any(|us| *us > 3_600_000_000)
        {
            return Err("invalid zero capacity/duration, or simulation exceeds one hour".into());
        }
        for value in [
            p.wal_bytes_per_sec,
            p.flush_bytes_per_sec,
            p.compaction_bytes_per_sec,
            p.memtable_soft_bytes,
            p.l0_soft_bytes,
            p.tenant_memtable_soft_bytes,
            self.fault.wal_capacity_factor,
            self.fault.apply_time_factor,
            self.fault.flush_capacity_factor,
            self.fault.compaction_capacity_factor,
        ] {
            if !value.is_finite() || value <= 0.0 {
                return Err(
                    "capacities, soft limits and fault factors must be finite and positive".into(),
                );
            }
        }
        if self.fault.start_ms > self.fault.end_ms
            || [p.scheduler_us_per_key, p.apply_us_per_key]
                .iter()
                .any(|x| !x.is_finite() || *x < 0.0)
        {
            return Err("invalid fault interval or per-key service time".into());
        }
        let model = CostModel {
            key_cost: self.key_cost,
            request_cost: self.request_cost,
        };
        model.validate()?;
        for (i, injection) in self.pressure_overrides.iter().enumerate() {
            if injection.start_ms >= injection.end_ms
                || (injection.domain == Domain::Memory
                    && !matches!(injection.signal, Signal::Healthy | Signal::Pressured))
                || self.pressure_overrides[..i].iter().any(|other| {
                    other.domain == injection.domain
                        && other.start_ms < injection.end_ms
                        && injection.start_ms < other.end_ms
                })
            {
                return Err("invalid or overlapping pressure override".into());
            }
        }
        let mut ids = std::collections::BTreeSet::new();
        for t in &self.tenants {
            if !ids.insert(t.id)
                || t.start_ms >= t.end_ms
                || t.end_ms > self.duration_ms
                || t.concurrency == 0
                || t.bytes == 0
                || matches!(t.qps, Some(0 | 1_000_001..))
                || model.cost(t.bytes, t.keys).is_none()
            {
                return Err(format!("invalid or duplicate tenant {}", t.name));
            }
            let services = [
                p.scheduler_fixed_us as f64 + t.keys as f64 * p.scheduler_us_per_key,
                (p.apply_fixed_us as f64 + t.keys as f64 * p.apply_us_per_key)
                    * self.fault.apply_time_factor.max(1.0),
                p.wal_fixed_us as f64
                    + p.wal_batch_bytes.max(t.bytes) as f64 * 1_000_000.0
                        / (p.wal_bytes_per_sec * self.fault.wal_capacity_factor.min(1.0)),
            ];
            if services
                .iter()
                .any(|us| !us.is_finite() || *us > 3_600_000_000.0)
            {
                return Err("individual service time must not exceed one hour".into());
            }
        }
        Ok(())
    }
}
