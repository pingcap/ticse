// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Baseline abstraction of CSE #5402: cache eviction refunds the old segment
//! permit while readers retain the backing. This is not the production cache
//! implementation or a replay of the original SQL workload.

use std::{collections::BTreeSet, fs::OpenOptions};

use serde::{Deserialize, Serialize};
use tikv_util::memory_budget::{MemoryBudget, MemoryReservation};

use super::{budget::MemoryContext, *};

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Request {
    id: usize,
    at_ms: u64,
    hold_ms: u64,
    file_id: usize,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Metadata {
    max_live_allocations: usize,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Plan {
    schema_version: usize,
    case: String,
    mode: String,
    meta_bytes: usize,
    segment_bytes: usize,
    meta_cache_bytes: usize,
    segment_cache_bytes: usize,
    segment_permit_bytes: usize,
    max_active_requests: usize,
    metadata: Metadata,
    requests: Vec<Request>,
}

impl Plan {
    fn validate(&self) -> LabResult {
        require(
            self.schema_version == 1 && self.case == "CSE-5402" && self.mode == "baseline",
            "expected schema 1, CSE-5402 baseline plan",
        )?;
        require(
            (1..=1024).contains(&self.requests.len())
                && self.metadata.max_live_allocations == 2 * self.requests.len(),
            "plan must have 1..=1024 requests and a correct allocation upper bound",
        )?;
        require(
            (1..=256).contains(&self.max_active_requests),
            "max_active_requests must be 1..=256",
        )?;
        require(
            (1..=64 * MIB).contains(&self.meta_bytes)
                && (1..=64 * MIB).contains(&self.segment_bytes)
                && (self.meta_bytes..=512 * MIB).contains(&self.meta_cache_bytes)
                && (self.segment_bytes..=512 * MIB).contains(&self.segment_cache_bytes)
                && (self.segment_cache_bytes + self.segment_bytes..=1024 * MIB)
                    .contains(&self.segment_permit_bytes),
            "invalid object/cache sizes or missing segment loading headroom",
        )?;
        let mut ids = BTreeSet::new();
        let mut previous = 0;
        for request in &self.requests {
            require(
                ids.insert(request.id)
                    && request.at_ms >= previous
                    && request.at_ms <= 30_000
                    && (1..=30_000).contains(&request.hold_ms),
                "request IDs must be unique, arrivals ordered, and times bounded",
            )?;
            previous = request.at_ms;
        }
        Ok(())
    }

    /// Covers every request missing both caches, including temporary loads.
    /// It records actual ownership without imposing effective admission.
    fn shadow_config(&self) -> Config {
        let upper_bound = self.requests.len() * (self.meta_bytes + self.segment_bytes);
        Config {
            ordinary: upper_bound,
            tenant_limit: upper_bound,
            guarantee: 0,
            control: 0,
            reclaim: 0,
            commit: 0,
            commit_window: 0,
            staging_limit: 0,
            recovery_ms: 100,
        }
    }
}

/// Writes a fixed, scaled workload plan without overwriting an existing file.
pub fn write_default_plan(path: &str) -> LabResult {
    let mut requests: Vec<_> = (0..8)
        .map(|id| Request {
            id,
            at_ms: id as u64 * 250,
            hold_ms: 200,
            file_id: id % 4,
        })
        .collect();
    requests.extend((0..160).map(|i| Request {
        id: 8 + i,
        at_ms: 2000 + i as u64 * 50,
        hold_ms: 8000,
        file_id: 100 + if i % 4 == 1 { i - 1 } else { i },
    }));
    let plan = Plan {
        schema_version: 1,
        case: "CSE-5402".into(),
        mode: "baseline".into(),
        meta_bytes: 12 * MIB,
        segment_bytes: 4 * MIB,
        meta_cache_bytes: 96 * MIB,
        segment_cache_bytes: 32 * MIB,
        segment_permit_bytes: 64 * MIB,
        max_active_requests: 64,
        metadata: Metadata {
            max_live_allocations: 2 * requests.len(),
        },
        requests,
    };
    plan.validate()?;
    let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
    serde_json::to_writer_pretty(&mut file, &plan)?;
    file.write_all(b"\n")?;
    Ok(())
}

#[derive(Clone)]
struct Backing {
    id: u64,
    file_id: usize,
    kind: &'static str,
    data: Bytes,
}

struct Entry {
    backing: Backing,
    // Deliberately belongs to the cache entry, not the reader's backing.
    _legacy_permit: Option<MemoryReservation>,
}

struct Cache {
    kind: &'static str,
    object_bytes: usize,
    capacity: usize,
    entries: VecDeque<Entry>,
    hits: usize,
    loads: usize,
    evictions: usize,
}

impl Cache {
    fn new(kind: &'static str, object_bytes: usize, capacity: usize) -> Self {
        Self {
            kind,
            object_bytes,
            capacity,
            entries: VecDeque::new(),
            hits: 0,
            loads: 0,
            evictions: 0,
        }
    }

    fn bytes(&self) -> usize {
        self.entries.len() * self.object_bytes
    }

    fn read(
        &mut self,
        file_id: usize,
        context: &MemoryContext,
        observer: &Observer,
        permit_budget: Option<&MemoryBudget>,
        report: &mut Report,
    ) -> LabResult<Backing> {
        if let Some(entry) = self.entries.iter().find(|e| e.backing.file_id == file_id) {
            self.hits += 1;
            report.emit(json!({
                "event": "case_event", "action": "cache_hit", "kind": self.kind,
                "file_id": file_id, "allocation_id": entry.backing.id,
            }))?;
            return Ok(entry.backing.clone());
        }
        // Acquire before loading. Headroom permits loading an object before
        // insertion evicts an old entry, as in the case's IA cache flow.
        let permit = permit_budget
            .map(|budget| budget.try_reserve(None, self.object_bytes))
            .transpose()?;
        let buffer = TrackedBuffer::new(context, self.object_bytes, observer)?;
        let backing = Backing {
            id: buffer.allocation_id(),
            file_id,
            kind: self.kind,
            data: buffer.into_bytes(),
        };
        self.loads += 1;
        report.emit(json!({
            "event": "case_event", "action": "file_allocated", "kind": self.kind,
            "file_id": file_id, "allocation_id": backing.id, "bytes": backing.data.len(),
        }))?;
        self.entries.push_back(Entry {
            backing: backing.clone(),
            _legacy_permit: permit,
        });
        // FIFO is a deterministic churn model, not the production cache policy.
        while self.bytes() > self.capacity {
            let entry = self.entries.pop_front().unwrap();
            let id = entry.backing.id;
            let old_file = entry.backing.file_id;
            drop(entry);
            self.evictions += 1;
            report.emit(json!({
                "event": "case_event", "action": "cache_evicted", "kind": self.kind,
                "file_id": old_file, "allocation_id": id,
            }))?;
        }
        Ok(backing)
    }
}

struct Reader {
    request_id: usize,
    release_at_ms: u64,
    meta: Backing,
    segment: Backing,
}

struct Workload {
    meta: Cache,
    segment: Cache,
    legacy_budget: MemoryBudget,
    readers: Vec<Reader>,
    offered: usize,
    admitted: usize,
    completed: usize,
    rejected: usize,
}

impl Workload {
    fn new(plan: &Plan) -> Self {
        Self {
            meta: Cache::new("meta", plan.meta_bytes, plan.meta_cache_bytes),
            segment: Cache::new("segment", plan.segment_bytes, plan.segment_cache_bytes),
            legacy_budget: MemoryBudget::new(
                plan.segment_permit_bytes,
                plan.segment_permit_bytes,
                plan.segment_permit_bytes,
            ),
            readers: Vec::new(),
            offered: 0,
            admitted: 0,
            completed: 0,
            rejected: 0,
        }
    }

    /// Inspect only at event boundaries, with no allocation in progress.
    fn sample(
        &self,
        plan: &Plan,
        controller: &MemoryController,
        observer: &Observer,
        report: &mut Report,
    ) -> LabResult {
        check_accounting(controller, observer)?;
        let objects = observer.snapshot();
        let mut live = BTreeMap::new();
        let mut cached = BTreeSet::new();
        for entry in self.meta.entries.iter().chain(&self.segment.entries) {
            let backing = &entry.backing;
            live.insert(backing.id, (backing.kind, backing.data.len()));
            cached.insert(backing.id);
        }
        for reader in &self.readers {
            for backing in [&reader.meta, &reader.segment] {
                live.insert(backing.id, (backing.kind, backing.data.len()));
            }
        }
        require(
            live.len() == objects.allocations.len()
                && objects.allocations.iter().all(|allocation| {
                    live.get(&allocation.id).map(|v| v.1) == Some(allocation.capacity)
                })
                && controller.snapshot().backing_reserved == objects.live_bytes,
            "owner graph, actual live allocations and shadow ledger differ",
        )?;
        require(
            self.meta.bytes() <= plan.meta_cache_bytes
                && self.segment.bytes() <= plan.segment_cache_bytes
                && self.legacy_budget.in_use() == self.segment.bytes()
                && self.legacy_budget.in_use() <= plan.segment_permit_bytes
                && self.readers.len() <= plan.max_active_requests
                && self.offered == self.admitted + self.rejected
                && self.admitted == self.completed + self.readers.len(),
            "legacy cache/permit/request bounds or request conservation violated",
        )?;
        let pinned: usize = live
            .iter()
            .filter(|(id, _)| !cached.contains(id))
            .map(|(_, (_, bytes))| bytes)
            .sum();
        let meta_live: usize = live.values().filter(|v| v.0 == "meta").map(|v| v.1).sum();
        report.emit(json!({
            "event": "case_snapshot", "case": "CSE-5402", "mode": "baseline",
            "meta_cache_bytes": self.meta.bytes(), "segment_cache_bytes": self.segment.bytes(),
            "segment_permit_used_bytes": self.legacy_budget.in_use(),
            "live_bytes": objects.live_bytes, "trace_bytes": objects.trace_bytes,
            "peak_live_bytes": objects.peak_live_bytes,
            "live_meta_bytes": meta_live, "live_segment_bytes": objects.live_bytes - meta_live,
            "pinned_outside_cache_bytes": pinned, "rss_bytes": rss_bytes(),
            "offered": self.offered, "admitted": self.admitted, "completed": self.completed,
            "rejected": self.rejected, "active": self.readers.len(),
            "meta_loads": self.meta.loads, "segment_loads": self.segment.loads,
            "cache_hits": self.meta.hits + self.segment.hits,
            "cache_evictions": self.meta.evictions + self.segment.evictions,
            "invariants_passed": true,
        }))
    }
}

/// Runs only the ownership-bug baseline; external isolation supplies the limit.
pub fn run(path: &str, report: &mut Report) -> LabResult {
    let plan: Plan = serde_json::from_reader(File::open(path)?)?;
    plan.validate()?;
    let controller = MemoryController::new(plan.shadow_config())?;
    let observer = Observer::new();
    let context = controller.context(Account::Keyspace(1), "file");
    let lease = context.activate()?;
    let mut workload = Workload::new(&plan);
    report.emit(json!({
        "event": "case_start", "plan": plan,
        "unified_admission": false, "shadow_budget_bytes": controller.snapshot().total_budget,
        "note": "Synthetic scaled cache/reader ownership baseline, not SQL or production IA. Run under an external cgroup memory limit. Shadow quota covers every planned miss and must never reject."
    }))?;
    let started = Instant::now();
    let mut next = 0;
    workload.sample(&plan, &controller, &observer, report)?;
    while next < plan.requests.len() || !workload.readers.is_empty() {
        let arrival = plan.requests.get(next).map(|r| r.at_ms).unwrap_or(u64::MAX);
        let completion = workload
            .readers
            .iter()
            .map(|r| r.release_at_ms)
            .min()
            .unwrap_or(u64::MAX);
        let due = arrival.min(completion);
        thread::sleep(Duration::from_millis(due).saturating_sub(started.elapsed()));
        if completion <= arrival {
            let index = workload
                .readers
                .iter()
                .position(|r| r.release_at_ms == completion)
                .unwrap();
            let reader = workload.readers.swap_remove(index);
            let request_id = reader.request_id;
            drop(reader);
            workload.completed += 1;
            report.emit(json!({"event": "case_event", "action": "request_completed", "request_id": request_id}))?;
        } else {
            let request = &plan.requests[next];
            next += 1;
            workload.offered += 1;
            let actual_ms = started.elapsed().as_millis() as u64;
            report.emit(json!({
                "event": "case_event", "action": "request_offered", "request_id": request.id,
                "file_id": request.file_id, "planned_at_ms": request.at_ms,
                "actual_at_ms": actual_ms, "arrival_lateness_ms": actual_ms.saturating_sub(request.at_ms),
            }))?;
            if workload.readers.len() == plan.max_active_requests {
                workload.rejected += 1;
                report.emit(json!({"event": "case_event", "action": "request_rejected", "request_id": request.id, "reason": "legacy_request_count"}))?;
            } else {
                let meta =
                    workload
                        .meta
                        .read(request.file_id, &context, &observer, None, report)?;
                let segment = workload.segment.read(
                    request.file_id,
                    &context,
                    &observer,
                    Some(&workload.legacy_budget),
                    report,
                )?;
                workload.readers.push(Reader {
                    request_id: request.id,
                    release_at_ms: actual_ms + request.hold_ms,
                    meta,
                    segment,
                });
                workload.admitted += 1;
                report.emit(json!({"event": "case_event", "action": "request_admitted", "request_id": request.id, "release_at_ms": actual_ms + request.hold_ms}))?;
            }
        }
        workload.sample(&plan, &controller, &observer, report)?;
    }
    workload.meta.entries.clear();
    workload.segment.entries.clear();
    drop(lease);
    check_empty(&controller, &observer)?;
    workload.sample(&plan, &controller, &observer, report)?;
    report.emit(json!({
        "event": "case_complete", "case": "CSE-5402", "mode": "baseline",
        "note": "Plan drained without OOM; this alone does not reproduce the case."
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_eviction_refunds_legacy_permit_while_reader_retains_backing() {
        let controller = MemoryController::new(config()).unwrap();
        let observer = Observer::new();
        let context = controller.context(Account::Keyspace(1), "file");
        let lease = context.activate().unwrap();
        let permit = MemoryBudget::new(2 * KIB, 2 * KIB, 2 * KIB);
        let mut cache = Cache::new("segment", KIB, KIB);
        let mut report = Report {
            writer: Box::new(io::sink()),
            started: Instant::now(),
        };
        let first = cache
            .read(1, &context, &observer, Some(&permit), &mut report)
            .unwrap();
        let hit = cache
            .read(1, &context, &observer, Some(&permit), &mut report)
            .unwrap();
        assert_eq!(first.id, hit.id);
        assert_eq!(observer.snapshot().live_bytes, KIB);
        let second = cache
            .read(2, &context, &observer, Some(&permit), &mut report)
            .unwrap();
        assert_eq!(cache.bytes(), KIB);
        assert_eq!(permit.in_use(), KIB);
        assert_eq!(observer.snapshot().live_bytes, 2 * KIB);
        drop(first);
        assert_eq!(observer.snapshot().live_bytes, 2 * KIB);
        drop(hit);
        assert_eq!(observer.snapshot().live_bytes, KIB);
        drop(second);
        cache.entries.clear();
        drop(lease);
        assert_eq!(permit.in_use(), 0);
        check_empty(&controller, &observer).unwrap();
    }
}
