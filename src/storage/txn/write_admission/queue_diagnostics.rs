// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

//! Bounded request observations, independent of admission decisions. States
//! describe eligibility at checkpoints, not continuously measured root causes.

use std::time::{Duration, Instant};

/// Fixed eligibility states; no request ID or arbitrary text becomes a label.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueueState {
    TenantFifo,
    ProcessMemory,
    StoreMemory,
    MemoryElastic,
    InflightCount,
    InflightBytes,
    Bootstrap,
    TenantCeiling,
    TenantGuaranteeDebt,
    StoreGuaranteeDebt,
    StoreTotalCredit,
    PrivateReserve,
    TenantElasticCredit,
    StoreElasticCredit,
    IoReopening,
    ElasticClosed,
    LargeCommand,
    ReadyGuarantee,
    ReadyElastic,
    Ready,
}

impl QueueState {
    /// Complete, bounded metric vocabulary in discriminant order.
    pub const ALL: [Self; 20] = [
        Self::TenantFifo,
        Self::ProcessMemory,
        Self::StoreMemory,
        Self::MemoryElastic,
        Self::InflightCount,
        Self::InflightBytes,
        Self::Bootstrap,
        Self::TenantCeiling,
        Self::TenantGuaranteeDebt,
        Self::StoreGuaranteeDebt,
        Self::StoreTotalCredit,
        Self::PrivateReserve,
        Self::TenantElasticCredit,
        Self::StoreElasticCredit,
        Self::IoReopening,
        Self::ElasticClosed,
        Self::LargeCommand,
        Self::ReadyGuarantee,
        Self::ReadyElastic,
        Self::Ready,
    ];

    /// Stable label shared by request counters and sampled logs.
    pub fn label(self) -> &'static str {
        match self {
            Self::TenantFifo => "tenant_fifo",
            Self::ProcessMemory => "process_memory",
            Self::StoreMemory => "store_memory",
            Self::MemoryElastic => "memory_elastic",
            Self::InflightCount => "inflight_count",
            Self::InflightBytes => "inflight_bytes",
            Self::Bootstrap => "bootstrap",
            Self::TenantCeiling => "tenant_ceiling",
            Self::TenantGuaranteeDebt => "tenant_guarantee_debt",
            Self::StoreGuaranteeDebt => "store_guarantee_debt",
            Self::StoreTotalCredit => "store_total_credit",
            Self::PrivateReserve => "private_reserve",
            Self::TenantElasticCredit => "tenant_elastic_credit",
            Self::StoreElasticCredit => "store_elastic_credit",
            Self::IoReopening => "io_reopening",
            Self::ElasticClosed => "elastic_closed",
            Self::LargeCommand => "large_command",
            Self::ReadyGuarantee => "ready_guarantee",
            Self::ReadyElastic => "ready_elastic",
            Self::Ready => "ready",
        }
    }

    /// Whether this checkpoint found an eligibility constraint.
    pub fn blocked(self) -> bool {
        !matches!(
            self,
            Self::ReadyGuarantee | Self::ReadyElastic | Self::Ready
        )
    }
}

/// One coherent controller checkpoint. Credit is in cost units; missing
/// dynamic ledgers use NaN rather than a fabricated zero balance.
#[derive(Clone, Copy, Debug)]
pub struct QueueSnapshot {
    pub state: QueueState,
    pub inflight_count: usize,
    pub inflight_bytes: usize,
    pub tenant_inflight: usize,
    pub guarantee_tokens: f64,
    pub tenant_elastic_tokens: f64,
    pub store_tokens: f64,
    pub store_elastic_tokens: f64,
    pub credit_wait: Option<Duration>,
}

/// Submission-cohort observation, retained through diagnostics/mode changes.
/// Only allowlisted requests allocate this fixed-size record. A seen-state bit
/// means the request was checked in that state, not that it spent its entire
/// queue lifetime blocked by that state.
#[derive(Debug)]
pub struct RequestTrace {
    pub enqueue: QueueSnapshot,
    pub latest: QueueSnapshot,
    pub first_block: Option<QueueState>,
    /// Preserve the last actual constraint after the final ready checkpoint.
    pub last_blocked: Option<QueueSnapshot>,
    pub seen: u32,
    pub checks: u64,
    pub inflight_peak: usize,
    pub max_credit_wait: Duration,
    blocked: [Duration; QueueState::ALL.len()],
    current_state: Option<QueueState>,
    state_since: Instant,
}

impl RequestTrace {
    /// Capture enqueue balances without treating unrefilled credit as a block.
    pub fn new(snapshot: QueueSnapshot, now: Instant) -> Self {
        Self {
            enqueue: snapshot,
            latest: snapshot,
            first_block: None,
            last_blocked: None,
            seen: 0,
            checks: 0,
            inflight_peak: 0,
            max_credit_wait: Duration::ZERO,
            blocked: [Duration::ZERO; QueueState::ALL.len()],
            current_state: None,
            state_since: now,
        }
    }

    /// Remember one actual head check without changing admission state.
    pub fn observe(&mut self, snapshot: QueueSnapshot, now: Instant) {
        if let Some(state) = self.current_state {
            self.blocked[state as usize] += now.saturating_duration_since(self.state_since);
        }
        self.current_state = Some(snapshot.state);
        self.state_since = now;
        self.latest = snapshot;
        self.seen |= 1 << snapshot.state as usize;
        self.checks = self.checks.saturating_add(1);
        self.inflight_peak = self.inflight_peak.max(snapshot.inflight_count);
        self.max_credit_wait = self
            .max_credit_wait
            .max(snapshot.credit_wait.unwrap_or_default());
        if snapshot.state.blocked() && self.first_block.is_none() {
            self.first_block = Some(snapshot.state);
        }
        if snapshot.state.blocked() {
            self.last_blocked = Some(snapshot);
        }
    }

    /// Whether at least one checkpoint observed this state.
    pub fn saw(&self, state: QueueState) -> bool {
        self.seen & (1 << state as usize) != 0
    }

    /// Time attributed to a blocked state between controller checkpoints.
    /// State transitions can only be observed when the queue is polled, so
    /// this is controller residence, not an independently sampled resource
    /// wait.
    pub fn blocked_duration(&self, state: QueueState, now: Instant) -> Duration {
        let mut duration = self.blocked[state as usize];
        if self.current_state == Some(state) {
            duration += now.saturating_duration_since(self.state_since);
        }
        duration
    }
}

/// Producer-side peaks since the previous observation, including work that
/// both arrived and completed between sampler ticks.
#[derive(Clone, Copy, Debug)]
pub struct ResourceWindow {
    pub started_at: Instant,
    pub inflight_count: usize,
    pub inflight_bytes: usize,
    pub pending_count: usize,
    pub pending_bytes: usize,
}

impl ResourceWindow {
    /// Start an empty producer window at the supplied monotonic clock.
    pub fn new(now: Instant) -> Self {
        Self {
            started_at: now,
            inflight_count: 0,
            inflight_bytes: 0,
            pending_count: 0,
            pending_bytes: 0,
        }
    }

    /// Retain maxima before transient work can disappear between samples.
    pub fn observe(
        &mut self,
        inflight_count: usize,
        inflight_bytes: usize,
        pending_count: usize,
        pending_bytes: usize,
    ) {
        self.inflight_count = self.inflight_count.max(inflight_count);
        self.inflight_bytes = self.inflight_bytes.max(inflight_bytes);
        self.pending_count = self.pending_count.max(pending_count);
        self.pending_bytes = self.pending_bytes.max(pending_bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_trace_keeps_distinct_block_states_without_relabeling_ready_as_blocked() {
        let snapshot = QueueSnapshot {
            state: QueueState::ReadyGuarantee,
            inflight_count: 1,
            inflight_bytes: 100,
            tenant_inflight: 1,
            guarantee_tokens: 100.0,
            tenant_elastic_tokens: 0.0,
            store_tokens: 1000.0,
            store_elastic_tokens: 900.0,
            credit_wait: None,
        };
        let now = Instant::now();
        let mut trace = RequestTrace::new(snapshot, now);
        assert_eq!(trace.first_block, None);
        trace.observe(
            QueueSnapshot {
                state: QueueState::TenantElasticCredit,
                credit_wait: Some(Duration::from_millis(4)),
                ..snapshot
            },
            now + Duration::from_millis(2),
        );
        trace.observe(
            QueueSnapshot {
                state: QueueState::InflightCount,
                inflight_count: 256,
                ..snapshot
            },
            now + Duration::from_millis(5),
        );
        trace.observe(snapshot, now + Duration::from_millis(9));
        assert_eq!(trace.first_block, Some(QueueState::TenantElasticCredit));
        assert!(trace.saw(QueueState::InflightCount));
        assert_eq!(trace.inflight_peak, 256);
        assert_eq!(trace.max_credit_wait, Duration::from_millis(4));
        assert_eq!(trace.last_blocked.unwrap().state, QueueState::InflightCount);
        assert_eq!(trace.last_blocked.unwrap().inflight_count, 256);
        assert_eq!(trace.checks, 3);
        assert_eq!(
            trace.blocked_duration(
                QueueState::TenantElasticCredit,
                now + Duration::from_millis(9)
            ),
            Duration::from_millis(3)
        );
        assert_eq!(
            trace.blocked_duration(QueueState::InflightCount, now + Duration::from_millis(9)),
            Duration::from_millis(4)
        );
    }
}
