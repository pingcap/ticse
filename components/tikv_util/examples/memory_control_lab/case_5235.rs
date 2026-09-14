// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Abstracts the complete DFS source buffers remaining after #5584 and before
//! #5648. Both paths have correct, single-request ownership. Only the controlled
//! path reserves bytes before allocation; neither path has a cache or clones.

use std::{collections::BTreeSet, fs::OpenOptions};

use serde::{Deserialize, Serialize};
use serde_json::json;

use super::{
    LabResult, MIB, Report,
    budget::{Account, AdmissionError, Config, MemoryContext, MemoryController, TaskLease},
    check_empty,
    objects::{BufferError, Observer, TrackedBuffer},
    require,
};

const CASE: &str = "CSE-5235-source-buffer";

#[derive(Deserialize, Serialize)]
struct Request {
    id: usize,
    at_ms: u64,
    hold_ms: u64,
    bytes: usize,
}

#[derive(Deserialize, Serialize)]
struct Metadata {
    max_live_allocations: usize,
}

#[derive(Deserialize, Serialize)]
struct Plan {
    schema_version: u32,
    case: String,
    mode: String,
    request_limit: usize,
    metadata: Metadata,
    requests: Vec<Request>,
}

impl Plan {
    fn validate(&self) -> LabResult {
        require(
            self.schema_version == 1 && self.case == CASE && self.mode == "baseline",
            "expected a CSE-5235-source-buffer baseline plan, schema 1",
        )?;
        require(
            (1..=64).contains(&self.request_limit)
                && (1..=512).contains(&self.requests.len())
                && (self.requests.len()..=4096).contains(&self.metadata.max_live_allocations),
            "invalid request or observation bound",
        )?;
        let mut ids = BTreeSet::new();
        let mut previous = 0;
        for request in &self.requests {
            require(
                ids.insert(request.id)
                    && request.at_ms >= previous
                    && request.at_ms <= 20_000
                    && (1..=8_000).contains(&request.hold_ms)
                    && (1..=64 * MIB).contains(&request.bytes),
                "request IDs must be unique; time and payload must be bounded",
            )?;
            previous = request.at_ms;
        }
        Ok(())
    }
}

/// Writes a bounded workload without replacing an existing experiment plan.
pub fn write_default_plan(path: &str) -> LabResult {
    let mut requests: Vec<_> = (0..64)
        .map(|id| Request {
            id,
            at_ms: id as u64 * 30,
            hold_ms: 5_000,
            bytes: if id % 2 == 0 { MIB } else { 32 * MIB },
        })
        .collect();
    // A new arrival after the original responses drain verifies re-admission.
    requests.push(Request {
        id: 64,
        at_ms: 8_000,
        hold_ms: 100,
        bytes: 32 * MIB,
    });
    let plan = Plan {
        schema_version: 1,
        case: CASE.to_owned(),
        mode: "baseline".to_owned(),
        request_limit: 64,
        metadata: Metadata {
            max_live_allocations: requests.len(),
        },
        requests,
    };
    plan.validate()?;
    let file = OpenOptions::new().write(true).create_new(true).open(path)?;
    serde_json::to_writer_pretty(file, &plan)?;
    Ok(())
}

enum Payload {
    Legacy(Vec<u8>),
    Controlled(TrackedBuffer),
}

impl Payload {
    fn bytes(&self) -> usize {
        match self {
            Self::Legacy(data) => data.capacity(),
            Self::Controlled(data) => data.as_slice().len(),
        }
    }
}

enum Allocator {
    Legacy,
    Controlled {
        controller: MemoryController,
        context: MemoryContext,
        observer: Observer,
        _lease: TaskLease,
    },
}

impl Allocator {
    fn new(budget: Option<usize>) -> LabResult<Self> {
        let Some(bytes) = budget else {
            // This branch never constructs any prototype accounting objects.
            return Ok(Self::Legacy);
        };
        let controller = MemoryController::new(Config {
            ordinary: bytes,
            tenant_limit: bytes,
            guarantee: 0,
            control: 0,
            reclaim: 0,
            commit: 0,
            commit_window: 0,
            staging_limit: 0,
            recovery_ms: 100,
        })?;
        let context = controller.context(Account::Keyspace(1), "output");
        let lease = context.activate()?;
        Ok(Self::Controlled {
            controller,
            context,
            observer: Observer::new(),
            _lease: lease,
        })
    }

    fn allocate(&self, bytes: usize) -> LabResult<Option<Payload>> {
        match self {
            Self::Legacy => {
                let mut data = Vec::new();
                data.try_reserve_exact(bytes)?;
                require(data.capacity() == bytes, "unexpected legacy capacity")?;
                data.resize(bytes, 0xa5);
                Ok(Some(Payload::Legacy(data)))
            }
            Self::Controlled {
                context, observer, ..
            } => match TrackedBuffer::new(context, bytes, observer) {
                Ok(data) => Ok(Some(Payload::Controlled(data))),
                Err(BufferError::Admission(AdmissionError::Exhausted(_))) => Ok(None),
                Err(error) => Err(error.into()),
            },
        }
    }

    fn accounting(&self, live_bytes: usize) -> LabResult<(Option<usize>, Option<usize>)> {
        match self {
            Self::Legacy => Ok((None, None)),
            Self::Controlled {
                controller,
                observer,
                ..
            } => {
                let budget = controller.snapshot();
                let observed = observer.snapshot();
                require(
                    budget.backing_reserved == live_bytes
                        && observed.live_bytes == live_bytes
                        && observed.trace_bytes == live_bytes,
                    "request-owned payloads disagree with prototype accounting",
                )?;
                Ok((Some(budget.backing_reserved), Some(observed.trace_bytes)))
            }
        }
    }

    fn check_empty(&self) -> LabResult {
        if let Self::Controlled {
            controller,
            observer,
            ..
        } = self
        {
            check_empty(controller, observer)?;
        }
        Ok(())
    }
}

struct ActiveRequest {
    id: usize,
    release_at_ms: u64,
    payload: Payload,
}

#[derive(Default)]
struct Workload {
    active: Vec<ActiveRequest>,
    offered: usize,
    admitted: usize,
    completed: usize,
    rejected: usize,
    peak_live_bytes: usize,
}

impl Workload {
    fn live_bytes(&self) -> usize {
        self.active
            .iter()
            .map(|request| request.payload.bytes())
            .sum()
    }

    fn snapshot(
        &mut self,
        event: &str,
        allocator: &Allocator,
        budget_bytes: Option<usize>,
        request_limit: usize,
        report: &mut Report,
    ) -> LabResult {
        let live_bytes = self.live_bytes();
        self.peak_live_bytes = self.peak_live_bytes.max(live_bytes);
        let (reserved_bytes, trace_bytes) = allocator.accounting(live_bytes)?;
        report.emit(json!({
            "event": event, "prototype_enabled": budget_bytes.is_some(),
            "budget_bytes": budget_bytes, "reserved_bytes": reserved_bytes,
            "trace_bytes": trace_bytes, "request_limit": request_limit,
            "active_requests": self.active.len(), "live_bytes": live_bytes,
            "peak_live_bytes": self.peak_live_bytes, "offered": self.offered,
            "admitted": self.admitted, "completed": self.completed, "rejected": self.rejected,
        }))
    }
}

/// Runs real, page-touched buffers with one owner per active response. This is
/// a historical mechanism model, not an HTTP replay or a deployed TiKV test.
pub fn run(path: &str, budget_bytes: Option<usize>, report: &mut Report) -> LabResult {
    let plan: Plan = serde_json::from_reader(std::fs::File::open(path)?)?;
    plan.validate()?;
    let allocator = Allocator::new(budget_bytes)?;
    let mut workload = Workload::default();
    let started = std::time::Instant::now();
    report.emit(json!({
        "event": "admission_start", "case": CASE,
        "prototype_enabled": budget_bytes.is_some(), "control_budget_bytes": budget_bytes,
        "request_limit": plan.request_limit, "plan_requests": plan.requests.len(),
        "scope": "Historical post-5584/pre-5648 DFS source-buffer model; no HTTP, cache, clones or detached work.",
    }))?;
    let mut next = 0;
    while next < plan.requests.len() || !workload.active.is_empty() {
        let now = started.elapsed().as_millis() as u64;
        let mut index = 0;
        while index < workload.active.len() {
            if workload.active[index].release_at_ms > now {
                index += 1;
                continue;
            }
            let request = workload.active.remove(index);
            let (id, bytes) = (request.id, request.payload.bytes());
            // Both implementations free their sole payload when the request
            // completes. No other owner can keep it alive.
            drop(request);
            workload.completed += 1;
            report
                .emit(json!({"event": "request_completed", "id": id, "requested_bytes": bytes}))?;
            workload.snapshot(
                "admission_snapshot",
                &allocator,
                budget_bytes,
                plan.request_limit,
                report,
            )?;
        }
        if let Some(request) = plan.requests.get(next).filter(|r| r.at_ms <= now) {
            next += 1;
            workload.offered += 1;
            report.emit(json!({
                "event": "request_offered", "id": request.id,
                "at_ms": request.at_ms, "hold_ms": request.hold_ms,
                "requested_bytes": request.bytes,
            }))?;
            let live_bytes_before = workload.live_bytes();
            let reason = if workload.active.len() >= plan.request_limit {
                Some("request_count")
            } else if let Some(payload) = allocator.allocate(request.bytes)? {
                report.emit(json!({
                    "event": "allocation_completed", "id": request.id,
                    "requested_bytes": payload.bytes(),
                }))?;
                workload.active.push(ActiveRequest {
                    id: request.id,
                    release_at_ms: started.elapsed().as_millis() as u64 + request.hold_ms,
                    payload,
                });
                workload.admitted += 1;
                report.emit(json!({
                    "event": "request_admitted", "id": request.id,
                    "requested_bytes": request.bytes,
                }))?;
                None
            } else {
                Some("bytes")
            };
            if let Some(reason) = reason {
                workload.rejected += 1;
                report.emit(json!({
                    "event": "request_rejected", "id": request.id,
                    "requested_bytes": request.bytes, "reason": reason, "live_bytes_before": live_bytes_before,
                }))?;
            }
            workload.snapshot(
                "admission_snapshot",
                &allocator,
                budget_bytes,
                plan.request_limit,
                report,
            )?;
        } else {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }
    allocator.check_empty()?;
    workload.snapshot(
        "admission_result",
        &allocator,
        budget_bytes,
        plan.request_limit,
        report,
    )?;
    report.emit(json!({"event": "passed", "scenario": "case-5235"}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_admission_rejects_large_accepts_small_and_recovers() {
        let allocator = Allocator::new(Some(64)).unwrap();
        let first = allocator.allocate(48).unwrap().unwrap();
        assert!(allocator.allocate(32).unwrap().is_none());
        allocator.accounting(48).unwrap();
        let small = allocator.allocate(16).unwrap().unwrap();
        allocator.accounting(64).unwrap();
        drop(first);
        let recovered = allocator.allocate(32).unwrap().unwrap();
        allocator.accounting(48).unwrap();
        drop((small, recovered));
        allocator.check_empty().unwrap();
    }

    #[test]
    fn legacy_single_owner_allocations_have_no_prototype_accounting() {
        let allocator = Allocator::new(None).unwrap();
        assert!(matches!(allocator, Allocator::Legacy));
        let payload = allocator.allocate(64).unwrap().unwrap();
        assert_eq!(payload.bytes(), 64);
        assert_eq!(allocator.accounting(64).unwrap(), (None, None));
        drop(payload);
        allocator.check_empty().unwrap();
    }
}
