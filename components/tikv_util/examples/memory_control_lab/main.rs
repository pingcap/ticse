// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! An executable model of the memory-control design, isolated from server
//! paths.

mod budget;
mod case_5235;
mod case_5402;
mod objects;

#[cfg(test)]
mod model_tests;

use std::{
    collections::{BTreeMap, VecDeque},
    error::Error,
    fs::File,
    io::{self, BufWriter, Write},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use bytes::Bytes;
use rand::{Rng, SeedableRng, rngs::StdRng};
use serde_json::{Value, json};

use self::{
    budget::{Account, Config, MemoryController, Pool, Pressure},
    objects::{BoundedQueue, Observer, TrackedBuffer},
};

type LabResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

const KIB: usize = 1024;
const MIB: usize = 1024 * KIB;

struct Options {
    scenario: String,
    workers: usize,
    iterations: usize,
    seed: u64,
    delay_ms: u64,
    ordinary_mib: usize,
    guarantee_mib: usize,
    tenant_limit_mib: usize,
    output: Option<String>,
    case_plan: Option<String>,
    case_control_mib: Option<usize>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            scenario: "all".to_owned(),
            workers: 4,
            iterations: 1000,
            seed: 42,
            delay_ms: 1,
            ordinary_mib: 8,
            guarantee_mib: 1,
            tenant_limit_mib: 6,
            output: None,
            case_plan: None,
            case_control_mib: None,
        }
    }
}

impl Options {
    fn parse() -> LabResult<Option<Self>> {
        let mut options = Self::default();
        let mut args = std::env::args().skip(1);
        while let Some(arg) = args.next() {
            if arg == "--help" || arg == "-h" {
                println!(
                    "memory_control_lab [--scenario all|lifecycle|guarantees|pressure|reserves|mixed]\n\
                     [--workers 4] [--iterations 1000] [--seed 42] [--delay-ms 1]\n\
                     [--ordinary-mib 8] [--guarantee-mib 1] [--tenant-limit-mib 6]\n\
                     [--output report.jsonl]\n\
                     [--scenario case-5402-plan|case-5402 --case-plan plan.json]\n\
                     [--scenario case-5235-plan|case-5235 --case-plan plan.json]\n\
                     [--case-control-mib 384]\n\n\
                     Size and workload options apply to mixed; other scenarios use fixed budgets.\n\
                     Output is JSON Lines. See the adjacent README for scope and interpretation."
                );
                return Ok(None);
            }
            let value = args
                .next()
                .ok_or_else(|| io::Error::other(format!("missing value for {arg}")))?;
            match arg.as_str() {
                "--scenario" => options.scenario = value,
                "--workers" => options.workers = value.parse()?,
                "--iterations" => options.iterations = value.parse()?,
                "--seed" => options.seed = value.parse()?,
                "--delay-ms" => options.delay_ms = value.parse()?,
                "--ordinary-mib" => options.ordinary_mib = value.parse()?,
                "--guarantee-mib" => options.guarantee_mib = value.parse()?,
                "--tenant-limit-mib" => options.tenant_limit_mib = value.parse()?,
                "--output" => options.output = Some(value),
                "--case-plan" => options.case_plan = Some(value),
                "--case-control-mib" => options.case_control_mib = Some(value.parse()?),
                _ => return Err(io::Error::other(format!("unknown option {arg}")).into()),
            }
        }
        require(
            matches!(
                options.scenario.as_str(),
                "all"
                    | "lifecycle"
                    | "guarantees"
                    | "pressure"
                    | "reserves"
                    | "mixed"
                    | "case-5402-plan"
                    | "case-5402"
                    | "case-5235-plan"
                    | "case-5235"
            ),
            "unknown scenario",
        )?;
        require(
            !options.scenario.starts_with("case-") || options.case_plan.is_some(),
            "case scenarios require --case-plan",
        )?;
        if let Some(mib) = options.case_control_mib {
            require(
                matches!(options.scenario.as_str(), "case-5402" | "case-5235")
                    && (1..=512).contains(&mib),
                "case-control-mib requires case-5402 or case-5235 and must be 1..=512",
            )?;
        }
        require(
            (1..=32).contains(&options.workers),
            "workers must be 1..=32",
        )?;
        require(
            (1..=1_000_000).contains(&options.iterations),
            "iterations must be 1..=1000000 per worker",
        )?;
        require(options.delay_ms <= 1000, "delay-ms must be at most 1000")?;
        for value in [
            options.ordinary_mib,
            options.guarantee_mib,
            options.tenant_limit_mib,
        ] {
            require(value <= 4096, "memory sizes must be at most 4096 MiB")?;
        }
        Ok(Some(options))
    }
}

struct Report {
    writer: Box<dyn Write>,
    started: Instant,
}

impl Report {
    fn new(path: Option<&str>) -> LabResult<Self> {
        let writer: Box<dyn Write> = match path {
            Some(path) => Box::new(BufWriter::new(File::create(path)?)),
            None => Box::new(BufWriter::new(io::stdout())),
        };
        Ok(Self {
            writer,
            started: Instant::now(),
        })
    }

    fn emit(&mut self, mut value: Value) -> LabResult {
        value["elapsed_ms"] = json!(self.started.elapsed().as_millis());
        serde_json::to_writer(&mut self.writer, &value)?;
        self.writer.write_all(b"\n")?;
        self.writer.flush()?;
        Ok(())
    }

    /// Separate snapshots are comparable only when the workload is quiescent.
    fn sample(
        &mut self,
        scenario: &str,
        phase: &str,
        controller: &MemoryController,
        observer: &Observer,
        quiescent: bool,
    ) -> LabResult {
        if quiescent {
            check_accounting(controller, observer)?;
        }
        self.emit(json!({
            "event": "snapshot", "scenario": scenario, "phase": phase,
            "quiescent": quiescent,
            "budget": controller.snapshot(), "objects": observer.snapshot(),
            "rss_bytes": rss_bytes(),
            "allocator": tikv_alloc::fetch_stats()?.map(|stats| stats.into_iter().collect::<BTreeMap<_, _>>()),
        }))
    }
}

fn require(condition: bool, message: &str) -> LabResult {
    if condition {
        Ok(())
    } else {
        Err(io::Error::other(message).into())
    }
}

fn config() -> Config {
    Config {
        ordinary: 8 * MIB,
        control: 64 * KIB,
        reclaim: 2 * MIB,
        commit: 2 * MIB,
        commit_window: 512 * KIB,
        guarantee: MIB,
        tenant_limit: 6 * MIB,
        staging_limit: 256 * KIB,
        recovery_ms: 100,
    }
}

fn check_accounting(controller: &MemoryController, observer: &Observer) -> LabResult {
    let budget = controller.snapshot();
    let objects = observer.snapshot();
    require(
        objects.live_bytes <= budget.backing_reserved,
        "live backing exceeds its reservations",
    )?;
    require(
        objects.trace_bytes == objects.live_bytes,
        "trace differs from independently recorded live capacity",
    )?;
    for account in &budget.accounts {
        let live: usize = objects
            .allocations
            .iter()
            .filter(|allocation| allocation.account == account.account)
            .map(|allocation| allocation.capacity)
            .sum();
        require(
            live <= account.total,
            "account live backing exceeds its reservations",
        )?;
    }
    for allocation in &objects.allocations {
        require(
            budget
                .accounts
                .iter()
                .any(|account| account.account == allocation.account),
            "live backing has no budget account",
        )?;
    }
    for (pool, reserved) in [
        (Pool::Ordinary, budget.ordinary_used),
        (Pool::Control, budget.control_used),
        (Pool::Reclaim, budget.reclaim_used),
        (Pool::Commit, budget.commit_used),
    ] {
        let live: usize = objects
            .allocations
            .iter()
            .filter(|allocation| allocation.pool == pool)
            .map(|allocation| allocation.capacity)
            .sum();
        require(
            live <= reserved,
            "pool live backing exceeds its reservations",
        )?;
    }
    require(
        budget.ordinary_used + budget.control_used + budget.reclaim_used + budget.commit_used
            == budget.backing_reserved,
        "pool charges differ from the underlying PR ledger",
    )?;
    require(
        budget.backing_reserved <= budget.total_budget,
        "the fixed physical-share budget was exceeded",
    )
}

fn check_empty(controller: &MemoryController, observer: &Observer) -> LabResult {
    check_accounting(controller, observer)?;
    require(
        controller.snapshot().backing_reserved == 0
            && controller.snapshot().ordinary_committed == 0
            && observer.snapshot().live_bytes == 0,
        "objects, reservations or active guarantees leaked after shutdown",
    )
}

fn rss_bytes() -> Option<usize> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find(|line| line.starts_with("VmRSS:"))?;
    line.split_whitespace()
        .nth(1)?
        .parse::<usize>()
        .ok()?
        .checked_mul(KIB)
}

/// Exercises the main diagram with real backing, a queue, cache, reader and
/// send.
fn lifecycle(report: &mut Report) -> LabResult {
    let controller = MemoryController::new(config())?;
    let observer = Observer::new();
    let input_context = controller.context(Account::Keyspace(1), "input");
    let lease = input_context.activate()?;
    let mut input = TrackedBuffer::new(&input_context, 256 * KIB, &observer)?;
    let original_id = input.allocation_id();
    input.as_mut_slice().fill(37);
    input.grow(512 * KIB)?;
    require(
        input.as_slice()[..256 * KIB].iter().all(|&byte| byte == 37),
        "growth changed the source bytes",
    )?;
    require(
        observer.snapshot().peak_live_bytes >= 768 * KIB,
        "growth did not observe both live allocations",
    )?;
    require(
        input.allocation_id() != original_id && input.reserved_bytes() == 512 * KIB,
        "growth failed to transfer the backing and refund the source",
    )?;
    observer.fail_next_allocation();
    require(
        TrackedBuffer::new(&input_context, 64 * KIB, &observer).is_err(),
        "allocation failure injection did not fail",
    )?;
    require(
        controller.snapshot().ordinary_used == 512 * KIB,
        "failed allocation leaked its reservation",
    )?;
    let mut queue = BoundedQueue::new(2, MIB);
    require(
        queue.try_push(input.into_bytes()).is_ok(),
        "queue admission",
    )?;
    require(queue.len() == 1, "queue did not retain the input")?;
    report.sample("lifecycle", "queued_input", &controller, &observer, true)?;

    let source = queue.pop().ok_or_else(|| io::Error::other("empty queue"))?;
    require(
        queue.is_empty() && queue.bytes() == 0,
        "dequeue did not clear queue bytes",
    )?;
    require(
        controller.snapshot().ordinary_used == 512 * KIB,
        "dequeue incorrectly refunded the source allocation",
    )?;
    let execution = controller.context(Account::Keyspace(1), "execution");
    let mut reserved = execution.reserve(MIB)?;
    report.sample(
        "lifecycle",
        "reserved_before_allocation",
        &controller,
        &observer,
        true,
    )?;
    let result_reservation = reserved.split(768 * KIB)?;
    drop(reserved);
    let mut result = TrackedBuffer::from_reservation(result_reservation, 768 * KIB, &observer)?;
    result.as_mut_slice()[..source.len()].copy_from_slice(&source);
    report.sample(
        "lifecycle",
        "source_and_result",
        &controller,
        &observer,
        true,
    )?;
    drop(source);
    result.reclassify("file")?;
    let cache = result.into_bytes();
    let reader = cache.slice(0..1);
    let send = cache.clone();
    drop(cache);
    drop(lease);
    report.sample(
        "lifecycle",
        "request_done_cache_evicted",
        &controller,
        &observer,
        true,
    )?;
    require(
        controller.snapshot().ordinary_used == 768 * KIB,
        "request completion or cache eviction refunded a live reader",
    )?;
    drop(reader);
    require(
        controller.snapshot().ordinary_used == 768 * KIB,
        "the sending owner lost its reservation",
    )?;
    drop(send);
    check_empty(&controller, &observer)?;
    report.sample(
        "lifecycle",
        "last_send_reference_released",
        &controller,
        &observer,
        true,
    )
}

fn guarantees(report: &mut Report) -> LabResult {
    let mut cfg = config();
    cfg.ordinary = 4 * MIB;
    cfg.tenant_limit = 4 * MIB;
    let controller = MemoryController::new(cfg)?;
    let observer = Observer::new();
    let a = controller.context(Account::Keyspace(1), "input");
    let b = controller.context(Account::Keyspace(2), "file");
    let a_lease = a.activate()?;
    let b_lease = b.activate()?;
    let a_data = TrackedBuffer::new(&a, 3 * MIB, &observer)?;
    require(a.reserve(1).is_err(), "A borrowed B's unused guarantee")?;
    let c = controller.context(Account::Keyspace(3), "input");
    require(
        c.activate().is_err(),
        "activated G without ordinary capacity",
    )?;
    let b_data = TrackedBuffer::new(&b, MIB, &observer)?;
    report.sample(
        "guarantees",
        "b_uses_protected_guarantee",
        &controller,
        &observer,
        true,
    )?;

    drop((a_lease, b_lease));
    require(
        c.activate().is_err(),
        "live objects lost their active guarantees",
    )?;
    drop(a_data);
    let c_lease = c.activate()?;
    let staging = controller.context(Account::Staging, "input");
    let mut parsed = TrackedBuffer::new(&staging, 64 * KIB, &observer)?;
    let before = controller.snapshot().backing_reserved;
    parsed.try_reassign(Account::Keyspace(3))?;
    require(
        controller.snapshot().backing_reserved == before,
        "identity transfer duplicated the total charge",
    )?;
    report.sample(
        "guarantees",
        "identity_transferred",
        &controller,
        &observer,
        true,
    )?;
    drop((parsed, b_data, c_lease));
    check_empty(&controller, &observer)
}

fn pressure(report: &mut Report) -> LabResult {
    let controller = MemoryController::new(config())?;
    let observer = Observer::new();
    let context = controller.context(Account::Keyspace(1), "execution");
    let lease = context.activate()?;
    let mut data = TrackedBuffer::new(&context, 512 * KIB, &observer)?;
    controller.observe_pressure(Pressure::High, 0);
    require(
        controller
            .context(Account::Keyspace(2), "input")
            .activate()
            .is_err(),
        "high pressure admitted a new guarantee",
    )?;
    require(
        context.reserve(MIB).is_err(),
        "high pressure allowed optional growth",
    )?;
    let protected = context.reserve(64 * KIB)?;
    drop(protected);
    controller.observe_pressure(Pressure::Critical, 1);
    let before = controller.snapshot().backing_reserved;
    require(data.grow(MIB).is_err(), "critical pressure allowed growth")?;
    require(
        controller.snapshot().backing_reserved == before,
        "rejected growth modified reservations",
    )?;
    let control = controller.reserve_maintenance(Pool::Control, 16 * KIB)?;
    let control_data = TrackedBuffer::from_reservation(control, 16 * KIB, &observer)?;
    report.sample(
        "pressure",
        "critical_control_still_runs",
        &controller,
        &observer,
        true,
    )?;
    drop(control_data);
    controller.observe_pressure(Pressure::Normal, 2);
    controller.observe_pressure(Pressure::Normal, 101);
    require(
        context.reserve(1).is_err(),
        "pressure recovered before its stable interval",
    )?;
    controller.observe_pressure(Pressure::Normal, 102);
    data.grow(2 * MIB)?;
    controller.set_limits(MIB, MIB)?;
    require(
        context.reserve(1).is_err(),
        "shrinking forgave existing overage",
    )?;
    report.sample(
        "pressure",
        "shrink_keeps_existing_charge",
        &controller,
        &observer,
        true,
    )?;
    drop(data);
    let small = TrackedBuffer::new(&context, 64 * KIB, &observer)?;
    drop((small, lease));
    check_empty(&controller, &observer)
}

fn reserves(report: &mut Report) -> LabResult {
    let controller = MemoryController::new(config())?;
    let observer = Observer::new();
    let ordinary = controller.context(Account::Shared, "file");
    let cache = TrackedBuffer::new(&ordinary, 8 * MIB, &observer)?.into_bytes();
    require(
        ordinary.reserve(1).is_err(),
        "ordinary work borrowed a reserve pool",
    )?;

    let scratch = controller.reserve_maintenance(Pool::Reclaim, 256 * KIB)?;
    let scratch = TrackedBuffer::from_reservation(scratch, 256 * KIB, &observer)?;
    report.sample(
        "reserves",
        "ordinary_full_reclaim_has_workspace",
        &controller,
        &observer,
        true,
    )?;
    drop(cache);
    drop(scratch);

    let mut work = controller.begin_commit(9)?;
    require(work.bytes() == 512 * KIB, "incomplete commit window")?;
    require(
        controller.begin_commit(10).is_err(),
        "started a second partial commit window",
    )?;
    let retained = work.retain(256 * KIB)?;
    let mut retained = TrackedBuffer::from_reservation(retained, 256 * KIB, &observer)?;
    drop(work);
    let tenant = controller.context(Account::Keyspace(9), "input");
    require(
        tenant.activate().is_err(),
        "progress debt admitted ordinary work",
    )?;
    report.sample(
        "reserves",
        "commit_finished_object_still_charged",
        &controller,
        &observer,
        true,
    )?;

    let blocker = TrackedBuffer::new(&ordinary, 8 * MIB, &observer)?;
    require(
        retained.try_repay_commit().is_err(),
        "repaid debt without ordinary capacity",
    )?;
    drop(blocker);
    let next = controller.begin_commit(10)?;
    drop(next);
    retained.try_repay_commit()?;
    let tenant_lease = tenant.activate()?;
    report.sample(
        "reserves",
        "live_object_transferred_to_ordinary",
        &controller,
        &observer,
        true,
    )?;
    drop((retained, tenant_lease));
    check_empty(&controller, &observer)
}

#[derive(Default)]
struct WorkerStats {
    operations: usize,
    allocations: usize,
    completed: usize,
    cancellations: usize,
    rejected: BTreeMap<String, usize>,
    operation_latency: LatencyHistogram,
}

/// Fixed-size logarithmic buckets keep instrumentation independent of run
/// length.
struct LatencyHistogram {
    buckets: [u64; 65],
}

impl Default for LatencyHistogram {
    fn default() -> Self {
        Self { buckets: [0; 65] }
    }
}

impl LatencyHistogram {
    fn record(&mut self, micros: u64) {
        let index = (u64::BITS - micros.leading_zeros()) as usize;
        self.buckets[index] += 1;
    }

    fn merge(&mut self, other: &Self) {
        for (target, source) in self.buckets.iter_mut().zip(other.buckets) {
            *target += source;
        }
    }

    fn percentile_upper_bound(&self, percentile: u64) -> u64 {
        let count: u64 = self.buckets.iter().sum();
        let rank = (count * percentile).div_ceil(100);
        let mut seen = 0;
        for (index, bucket) in self.buckets.iter().enumerate() {
            seen += bucket;
            if seen >= rank {
                return 1u64.checked_shl(index as u32).map_or(u64::MAX, |v| v - 1);
            }
        }
        0
    }
}

impl WorkerStats {
    fn reject(&mut self, error: impl std::fmt::Display) {
        *self.rejected.entry(error.to_string()).or_default() += 1;
    }
}

struct Workload {
    queue: BoundedQueue,
    cache: VecDeque<Bytes>,
    readers: VecDeque<Bytes>,
    sending: VecDeque<Bytes>,
    rng: StdRng,
    stats: WorkerStats,
}

impl Workload {
    fn new(seed: u64) -> Self {
        Self {
            queue: BoundedQueue::new(8, 2 * MIB),
            cache: VecDeque::new(),
            readers: VecDeque::new(),
            sending: VecDeque::new(),
            rng: StdRng::seed_from_u64(seed),
            stats: WorkerStats::default(),
        }
    }

    fn step(&mut self, controller: &MemoryController, observer: &Observer, account: Account) {
        let started = Instant::now();
        match self.rng.gen_range(0..8) {
            0 | 1 => {
                let context = controller.context(account, "input");
                let size = self.rng.gen_range(1..=8) * 32 * KIB;
                match TrackedBuffer::new(&context, size, observer) {
                    Ok(mut input) => {
                        self.stats.allocations += 1;
                        if self.rng.gen_ratio(1, 3) {
                            if let Err(error) = input.grow(size * 2) {
                                self.stats.reject(error);
                            }
                        }
                        if self.queue.try_push(input.into_bytes()).is_err() {
                            self.stats.reject("queue item/byte limit");
                        }
                    }
                    Err(error) => self.stats.reject(error),
                }
            }
            2 => {
                if let Some(input) = self.queue.pop() {
                    self.readers.push_back(input.slice(0..1));
                    if self.readers.len() > 8 {
                        self.readers.pop_front();
                    }
                }
            }
            3 => {
                let context = controller.context(account, "file");
                match TrackedBuffer::new(&context, 256 * KIB, observer) {
                    Ok(file) => {
                        self.stats.allocations += 1;
                        let file = file.into_bytes();
                        self.readers.push_back(file.slice(0..1));
                        self.cache.push_back(file);
                        if self.cache.len() > 4 {
                            self.cache.pop_front();
                        }
                        if self.readers.len() > 8 {
                            self.readers.pop_front();
                        }
                    }
                    Err(error) => self.stats.reject(error),
                }
            }
            4 => {
                if let Some(input) = self.queue.pop() {
                    let context = controller.context(account, "execution");
                    match TrackedBuffer::new(&context, input.len() * 2, observer) {
                        Ok(mut output) => {
                            self.stats.allocations += 1;
                            output.as_mut_slice()[..input.len()].copy_from_slice(&input);
                            output
                                .reclassify("output")
                                .expect("registered output category");
                            self.sending.push_back(output.into_bytes());
                            if self.sending.len() > 4 {
                                self.sending.pop_front();
                                self.stats.completed += 1;
                            }
                        }
                        // A failed conversion drops this attempt's input instead
                        // of waiting for more ordinary memory while retaining it.
                        Err(error) => self.stats.reject(error),
                    }
                }
            }
            5 => {
                if self.sending.pop_front().is_some() {
                    self.stats.completed += 1;
                }
                self.readers.pop_front();
                self.cache.pop_front();
            }
            6 => {
                self.queue.close();
                self.queue = BoundedQueue::new(8, 2 * MIB);
                self.stats.cancellations += 1;
                // Readers and sends deliberately outlive the cancelled input
                // queue.
            }
            _ => {
                self.cache.clear();
                self.readers.pop_front();
            }
        }
        self.stats.operations += 1;
        self.stats
            .operation_latency
            .record(started.elapsed().as_micros().min(u64::MAX as u128) as u64);
    }
}

fn mixed(report: &mut Report, options: &Options) -> LabResult {
    let mut cfg = config();
    cfg.ordinary = options.ordinary_mib * MIB;
    cfg.guarantee = options.guarantee_mib * MIB;
    cfg.tenant_limit = options.tenant_limit_mib * MIB;
    cfg.staging_limit = cfg.staging_limit.min(cfg.ordinary);
    let controller = MemoryController::new(cfg)?;
    let observer = Observer::new();
    let mut leases = Vec::new();
    for id in 1..=options.workers.min(2) {
        leases.push(
            controller
                .context(Account::Keyspace(id as u32), "input")
                .activate()?,
        );
    }
    let finished = Arc::new(AtomicUsize::new(0));
    let cancelled = Arc::new(AtomicBool::new(false));
    let mut threads = Vec::new();
    let start = Instant::now();
    for worker in 0..options.workers {
        let controller = controller.clone();
        let observer = observer.clone();
        let finished = finished.clone();
        let cancelled = cancelled.clone();
        let seed = options.seed.wrapping_add(worker as u64);
        let iterations = options.iterations;
        let delay_ms = options.delay_ms;
        threads.push(thread::spawn(move || {
            // Even a panicking worker must let the sampler stop and join it.
            struct Finished {
                count: Arc<AtomicUsize>,
                cancelled: Arc<AtomicBool>,
            }
            impl Drop for Finished {
                fn drop(&mut self) {
                    if thread::panicking() {
                        self.cancelled.store(true, Ordering::Release);
                    }
                    self.count.fetch_add(1, Ordering::Release);
                }
            }
            let _finished = Finished {
                count: finished,
                cancelled: cancelled.clone(),
            };
            let mut workload = Workload::new(seed);
            let account = Account::Keyspace((worker % 2 + 1) as u32);
            for _ in 0..iterations {
                if cancelled.load(Ordering::Acquire) {
                    break;
                }
                workload.step(&controller, &observer, account);
                if delay_ms > 0 {
                    thread::sleep(Duration::from_millis(delay_ms));
                }
            }
            // Drop every queue/cache/reader/send before publishing completion.
            let stats = std::mem::take(&mut workload.stats);
            drop(workload);
            stats
        }));
    }

    let mut round = 0;
    let mut report_error = None;
    while finished.load(Ordering::Acquire) < options.workers {
        let elapsed = start.elapsed().as_millis().min(u64::MAX as u128) as u64;
        let signal = match round % 20 {
            4..=7 => Pressure::High,
            8..=11 => Pressure::Critical,
            _ => Pressure::Normal,
        };
        controller.observe_pressure(signal, elapsed);
        if let Err(error) = report.sample("mixed", "running", &controller, &observer, false) {
            if report_error.is_none() {
                report_error = Some(error);
            }
            cancelled.store(true, Ordering::Release);
        }
        thread::sleep(Duration::from_millis(50));
        round += 1;
    }

    let mut all = WorkerStats::default();
    for worker in threads {
        let stats = match worker.join() {
            Ok(stats) => stats,
            Err(_) => {
                if report_error.is_none() {
                    report_error = Some(io::Error::other("workload thread panicked").into());
                }
                continue;
            }
        };
        all.operations += stats.operations;
        all.allocations += stats.allocations;
        all.completed += stats.completed;
        all.cancellations += stats.cancellations;
        all.operation_latency.merge(&stats.operation_latency);
        for (reason, count) in stats.rejected {
            *all.rejected.entry(reason).or_default() += count;
        }
    }
    drop(leases);
    check_empty(&controller, &observer)?;
    if let Some(error) = report_error {
        return Err(error);
    }
    report.sample("mixed", "all_owners_released", &controller, &observer, true)?;
    report.emit(json!({
        "event": "workload_result", "scenario": "mixed", "seed": options.seed,
        "workers": options.workers, "iterations_per_worker": options.iterations,
        "operations": all.operations, "allocations": all.allocations,
        "completed_sends": all.completed, "cancelled_queues": all.cancellations,
        "rejected": all.rejected,
        "operations_per_second": all.operations as f64 / start.elapsed().as_secs_f64(),
        "operation_p50_us_upper_bound": all.operation_latency.percentile_upper_bound(50),
        "operation_p99_us_upper_bound": all.operation_latency.percentile_upper_bound(99),
        "note": "Harness operation latency, not SQL latency; running snapshots are asynchronous. A seed fixes per-worker choices, not thread scheduling."
    }))
}

fn run(options: &Options, report: &mut Report) -> LabResult {
    report.emit(json!({
        "event": "start", "base_pr": 6261, "scenario": options.scenario,
        "scope": "Independent prototype: managed buffers and simulated stages; no production RPC, SST, IA or Raft gate is changed.",
    }))?;
    if options.scenario == "case-5402" {
        return case_5402::run(
            options.case_plan.as_deref().unwrap(),
            options.case_control_mib.map(|mib| mib * MIB),
            report,
        );
    }
    if options.scenario == "case-5235" {
        return case_5235::run(
            options.case_plan.as_deref().unwrap(),
            options.case_control_mib.map(|mib| mib * MIB),
            report,
        );
    }
    for (name, scenario) in [
        ("lifecycle", lifecycle as fn(&mut Report) -> LabResult),
        ("guarantees", guarantees),
        ("pressure", pressure),
        ("reserves", reserves),
    ] {
        if options.scenario == "all" || options.scenario == name {
            scenario(report)?;
            report.emit(json!({"event": "scenario_passed", "scenario": name}))?;
        }
    }
    if options.scenario == "all" || options.scenario == "mixed" {
        mixed(report, options)?;
        report.emit(json!({"event": "scenario_passed", "scenario": "mixed"}))?;
    }
    report.emit(json!({"event": "passed", "scenario": options.scenario}))
}

fn main() -> LabResult {
    let Some(options) = Options::parse()? else {
        return Ok(());
    };
    if options.scenario == "case-5402-plan" {
        return case_5402::write_default_plan(options.case_plan.as_deref().unwrap());
    }
    if options.scenario == "case-5235-plan" {
        return case_5235::write_default_plan(options.case_plan.as_deref().unwrap());
    }
    let mut report = Report::new(options.output.as_deref())?;
    match run(&options, &mut report) {
        Ok(()) => Ok(()),
        Err(error) => {
            let _ = report.emit(json!({"event": "failed", "message": error.to_string()}));
            Err(error)
        }
    }
}

#[cfg(test)]
mod scenarios {
    use super::*;

    #[test]
    fn test_diagram_scenarios_release_all_owners_and_guarantees() {
        let mut report = Report {
            writer: Box::new(io::sink()),
            started: Instant::now(),
        };
        lifecycle(&mut report).unwrap();
        guarantees(&mut report).unwrap();
        pressure(&mut report).unwrap();
        reserves(&mut report).unwrap();
    }

    #[test]
    fn test_concurrent_pipeline_returns_to_baseline() {
        let mut report = Report {
            writer: Box::new(io::sink()),
            started: Instant::now(),
        };
        let options = Options {
            iterations: 100,
            delay_ms: 0,
            ..Options::default()
        };
        mixed(&mut report, &options).unwrap();
    }
}
