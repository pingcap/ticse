// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Standalone batch-granularity accounting microbenchmark, not a SQL benchmark.
//!
//! Build from the repository root (no Cargo dependencies or harness needed):
//!
//! ```sh
//! rustc --edition=2018 -O -D warnings \
//!   components/tikv_alloc/benches/cop_memory_tracking.rs \
//!   -o /tmp/opencode/cop-memory-tracking-bench
//! /tmp/opencode/cop-memory-tracking-bench
//! ```
//!
//! Each worker reuses its own request tracker across batches; all workers share
//! one flat tracker and process counters. Request construction, registry locks,
//! payload allocation, estimation, and actual query execution are outside the
//! measurement. Each batch owns 1/4/8 simultaneous charges, grows each once,
//! performs an unchanged resize, shrinks each once, then drops them. There is
//! no per-row accounting. All owners use ScanBatch to expose category
//! contention.
//!
//! The disabled baseline performs the same simulated row work and owner-size
//! changes, but creates no charges. It does not simulate the global enable-flag
//! lookup. `ns_per_batch` is elapsed wall time divided by aggregate completed
//! batches, NOT per-request latency or CPU time. Ratios compare medians of
//! paired, alternating-order runs. Use external CPU affinity and an otherwise
//! idle host for less noisy results; do not interpret ratios as SQL regression
//! percentages.

use std::{
    hint::black_box,
    sync::{Arc, Barrier},
    thread,
    time::{Duration, Instant},
};

// Import the production implementation, without linking the workspace or its
// allocator. Other public tracker APIs are intentionally unused in this driver.
#[allow(dead_code)]
#[path = "../src/memory_tracker.rs"]
mod memory_tracker;

use memory_tracker::{
    CopRequestMemoryCategory, CopRequestMemoryTracker, MemoryCharge, MemoryTracker,
    cop_tracked_memory_total_bytes,
};

const MAX_OWNERS: usize = 8;
const CLOCK_CHECK_BATCHES: u64 = 64;
const CATEGORY: CopRequestMemoryCategory = CopRequestMemoryCategory::ScanBatch;

struct Options {
    threads: Vec<usize>,
    owners: Vec<usize>,
    rows: Vec<usize>,
    duration: Duration,
    warmup: Duration,
    repeats: usize,
}

impl Options {
    fn parse() -> Result<Self, String> {
        let mut options = Self {
            threads: vec![1, 4, 8, 16],
            owners: vec![1, 4, 8],
            rows: vec![0, 1024],
            duration: Duration::from_millis(250),
            warmup: Duration::from_millis(50),
            repeats: 3,
        };
        let mut args = std::env::args().skip(1);
        while let Some(flag) = args.next() {
            if flag == "--help" {
                println!(
                    "Options: --threads 1,4,8,16 --owners 1,4,8 --rows 0,1024 \
                     --duration-ms 250 --warmup-ms 50 --repeats 3"
                );
                std::process::exit(0);
            }
            let value = args
                .next()
                .ok_or_else(|| format!("missing value for {flag}"))?;
            match flag.as_str() {
                "--threads" => options.threads = parse_list(&value, 1, 128)?,
                "--owners" => options.owners = parse_list(&value, 1, MAX_OWNERS)?,
                "--rows" => options.rows = parse_list(&value, 0, 1_000_000)?,
                "--duration-ms" => {
                    options.duration = Duration::from_millis(parse_number(&value, 1, 60_000)?);
                }
                "--warmup-ms" => {
                    options.warmup = Duration::from_millis(parse_number(&value, 0, 60_000)?);
                }
                "--repeats" => {
                    options.repeats = parse_number(&value, 1, 100)? as usize;
                }
                _ => return Err(format!("unknown option: {flag}")),
            }
        }
        Ok(options)
    }
}

fn parse_number(value: &str, min: u64, max: u64) -> Result<u64, String> {
    let number: u64 = value
        .parse()
        .map_err(|_| format!("invalid number: {value}"))?;
    if !(min..=max).contains(&number) {
        return Err(format!("{number} is outside {min}..={max}"));
    }
    Ok(number)
}

fn parse_list(value: &str, min: usize, max: usize) -> Result<Vec<usize>, String> {
    value
        .split(',')
        .map(|part| parse_number(part, min as u64, max as u64).map(|number| number as usize))
        .collect()
}

struct Owner {
    bytes: u64,
    charge: Option<MemoryCharge>,
}

impl Owner {
    fn new<const TRACK: bool>(
        bytes: u64,
        flat: &Arc<MemoryTracker>,
        request: &Arc<CopRequestMemoryTracker>,
    ) -> Self {
        Self {
            bytes,
            charge: TRACK.then(|| flat.charge_for_request(bytes, request, CATEGORY)),
        }
    }

    fn resize(&mut self, bytes: u64) {
        if let Some(charge) = &mut self.charge {
            charge.resize(bytes);
        }
        self.bytes = bytes;
        black_box(self.bytes);
    }
}

/// Keeps charge ownership per batch rather than per simulated row.
fn batch<const TRACK: bool>(
    flat: &Arc<MemoryTracker>,
    request: &Arc<CopRequestMemoryTracker>,
    owner_count: usize,
    payload: &[u64],
    seed: u64,
) -> u64 {
    let mut owners: [Option<Owner>; MAX_OWNERS] = std::array::from_fn(|index| {
        (index < owner_count)
            .then(|| Owner::new::<TRACK>(black_box(4096 * (index as u64 + 1)), flat, request))
    });
    let mut checksum = seed;
    for value in black_box(payload) {
        checksum = checksum
            .rotate_left(7)
            .wrapping_add(*value)
            .wrapping_mul(31);
    }
    for owner in owners.iter_mut().flatten() {
        let grown = owner.bytes + 2048;
        owner.resize(grown);
        owner.resize(grown);
        owner.resize(grown - 1024);
    }
    black_box(checksum)
}

fn run_batches<const TRACK: bool>(
    flat: &Arc<MemoryTracker>,
    request: &Arc<CopRequestMemoryTracker>,
    owner_count: usize,
    payload: &[u64],
    duration: Duration,
) -> u64 {
    let started = Instant::now();
    let mut completed = 0u64;
    let mut checksum = 1u64;
    while started.elapsed() < duration {
        for _ in 0..CLOCK_CHECK_BATCHES {
            checksum = batch::<TRACK>(flat, request, owner_count, payload, checksum);
        }
        completed += CLOCK_CHECK_BATCHES;
    }
    black_box(checksum);
    completed
}

/// Excludes thread creation and warmup, and includes every worker's timed work.
fn sample<const TRACK: bool>(
    options: &Options,
    threads: usize,
    owners: usize,
    rows: usize,
    shared_keyspace: bool,
) -> f64 {
    assert_eq!(cop_tracked_memory_total_bytes(), 0);
    let flat = Arc::new(MemoryTracker::new_for_cop_category(CATEGORY));
    let ready = Arc::new(Barrier::new(threads + 1));
    let start = Arc::new(Barrier::new(threads + 1));
    let elapsed = thread::scope(|scope| {
        let mut handles = Vec::with_capacity(threads);
        for worker in 0..threads {
            let flat = Arc::clone(&flat);
            let ready = Arc::clone(&ready);
            let start = Arc::clone(&start);
            handles.push(scope.spawn(move || {
                let keyspace = if shared_keyspace {
                    1000
                } else {
                    1000 + worker as u32
                };
                let request = Arc::new(CopRequestMemoryTracker::new(keyspace));
                let payload: Vec<u64> = (0..rows as u64).map(|row| row.wrapping_mul(17)).collect();
                run_batches::<TRACK>(&flat, &request, owners, &payload, options.warmup);
                ready.wait();
                start.wait();
                let completed =
                    run_batches::<TRACK>(&flat, &request, owners, &payload, options.duration);
                assert_eq!(request.current_bytes(), 0);
                completed
            }));
        }
        ready.wait();
        let started = Instant::now();
        start.wait();
        let completed: u64 = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .sum();
        started.elapsed().as_secs_f64() / completed as f64 * 1e9
    });
    assert_eq!(flat.current_bytes(), 0);
    assert_eq!(cop_tracked_memory_total_bytes(), 0);
    elapsed
}

fn median(samples: &mut [f64]) -> f64 {
    samples.sort_unstable_by(f64::total_cmp);
    let middle = samples.len() / 2;
    if samples.len().is_multiple_of(2) {
        (samples[middle - 1] + samples[middle]) / 2.0
    } else {
        samples[middle]
    }
}

fn main() -> Result<(), String> {
    let options = Options::parse()?;
    eprintln!(
        "duration_ms={}, warmup_ms={}, repeats={}, available_parallelism={}",
        options.duration.as_millis(),
        options.warmup.as_millis(),
        options.repeats,
        thread::available_parallelism().map_or(0, usize::from),
    );
    eprintln!(
        "Each owner: create, grow, unchanged resize, shrink, drop; \
         request setup and allocation/estimation excluded."
    );
    println!(
        "rows,owners,threads,keyspaces,disabled_ns_per_batch,tracked_ns_per_batch,\
         disabled_batches_per_s,tracked_batches_per_s,time_ratio"
    );
    for &rows in &options.rows {
        for &owners in &options.owners {
            for &threads in &options.threads {
                for shared in [true, false] {
                    let mut disabled = Vec::with_capacity(options.repeats);
                    let mut tracked = Vec::with_capacity(options.repeats);
                    for repeat in 0..options.repeats {
                        // Alternate the order so tracking does not always run
                        // against the same thermal or scheduling conditions.
                        if repeat.is_multiple_of(2) {
                            disabled.push(sample::<false>(&options, threads, owners, rows, shared));
                            tracked.push(sample::<true>(&options, threads, owners, rows, shared));
                        } else {
                            tracked.push(sample::<true>(&options, threads, owners, rows, shared));
                            disabled.push(sample::<false>(&options, threads, owners, rows, shared));
                        }
                    }
                    let disabled = median(&mut disabled);
                    let tracked = median(&mut tracked);
                    println!(
                        "{rows},{owners},{threads},{},{disabled:.2},{tracked:.2},\
                         {:.0},{:.0},{:.3}",
                        if shared { "shared" } else { "separate" },
                        1e9 / disabled,
                        1e9 / tracked,
                        tracked / disabled,
                    );
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parameter_lists_reject_out_of_range_values() {
        assert_eq!(parse_list("1,4,8", 1, MAX_OWNERS).unwrap(), [1, 4, 8]);
        parse_list("0", 1, MAX_OWNERS).unwrap_err();
        parse_list("9", 1, MAX_OWNERS).unwrap_err();
        parse_list("", 1, MAX_OWNERS).unwrap_err();
    }

    #[test]
    fn test_median_handles_even_and_odd_sample_counts() {
        assert_eq!(median(&mut [5.0, 1.0, 3.0]), 3.0);
        assert_eq!(median(&mut [5.0, 1.0, 3.0, 7.0]), 4.0);
    }

    #[test]
    fn test_batch_releases_all_owners_and_disabled_mode_does_not_charge() {
        let flat = Arc::new(MemoryTracker::new_for_cop_category(CATEGORY));
        let request = Arc::new(CopRequestMemoryTracker::new(2000));
        let payload = [17, 34, 51];
        for owners in [1, 4, 8] {
            batch::<false>(&flat, &request, owners, &payload, 1);
            assert_eq!(request.peak_bytes(), 0);
        }
        for owners in [1, 4, 8] {
            batch::<true>(&flat, &request, owners, &payload, 1);
            assert_eq!(request.current_bytes(), 0);
            assert_eq!(flat.current_bytes(), 0);
        }
        assert!(request.peak_bytes() > 0);
    }
}
