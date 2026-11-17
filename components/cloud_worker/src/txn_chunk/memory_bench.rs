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

//! Buffered-builder admission calibration, derived from the historical
//! streaming benchmark. Run alone with jemalloc; process-wide heap samples are
//! not RSS or allocation-event peaks. HTTP transport and DFS are deliberately
//! excluded.

use std::{
    sync::{
        Arc, Barrier, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use bytes::{BufMut, Bytes};
use futures::executor::block_on;
use tikv_util::memory::MemoryLimiter;

use super::*;

// V2: key length (2), key (11), operation (1), action (1), value length (4).
const ENTRY_OVERHEAD: usize = 19;
const MIB: usize = 1024 * 1024;

#[derive(Clone, Copy)]
struct Workload {
    entries: usize,
    value_len: usize,
    input_bytes: usize,
    fragment_bytes: usize,
}

impl Workload {
    fn new(entries: usize, value_len: usize, fragment_bytes: usize) -> Self {
        Self {
            entries,
            value_len,
            input_bytes: entries * (ENTRY_OVERHEAD + value_len),
            fragment_bytes,
        }
    }

    // Retain at most one encoded entry plus the current transport fragment.
    // Shorten the last value to reproduce the historical exact-128-MiB inputs.
    fn body(self) -> Body {
        let last_value_len = self.input_bytes
            - (self.entries - 1) * (ENTRY_OVERHEAD + self.value_len)
            - ENTRY_OVERHEAD;
        assert!(last_value_len <= self.value_len);
        let mut next = 0;
        let mut current = Bytes::new();
        let mut cursor = 0;
        let mut checksum_sent = false;
        let mut crc = crc32fast::Hasher::new();
        let fragments = std::iter::from_fn(move || {
            let mut fragment = Vec::with_capacity(self.fragment_bytes);
            while fragment.len() < self.fragment_bytes {
                if cursor == current.len() {
                    if next < self.entries {
                        let key = format!("key{next:08}");
                        assert_eq!(key.len(), 11);
                        let len = if next + 1 == self.entries {
                            last_value_len
                        } else {
                            self.value_len
                        };
                        let mut entry = Vec::with_capacity(ENTRY_OVERHEAD + len);
                        entry.put_u16_le(key.len() as u16);
                        entry.extend_from_slice(key.as_bytes());
                        entry.push(OP_PUT);
                        entry.push(0);
                        entry.put_u32_le(len as u32);
                        entry.resize(entry.len() + len, 42);
                        crc.update(&entry);
                        current = entry.into();
                        next += 1;
                    } else if !checksum_sent {
                        current = crc.clone().finalize().to_le_bytes().to_vec().into();
                        checksum_sent = true;
                    } else {
                        break;
                    }
                    cursor = 0;
                }
                let len = (self.fragment_bytes - fragment.len()).min(current.len() - cursor);
                fragment.extend_from_slice(&current[cursor..cursor + len]);
                cursor += len;
            }
            (!fragment.is_empty()).then(|| Ok::<_, std::io::Error>(Bytes::from(fragment)))
        });
        Body::wrap_stream(futures::stream::iter(fragments))
    }
}

fn allocated() -> usize {
    static STATS_LOCK: Mutex<()> = Mutex::new(());
    let _guard = STATS_LOCK.lock().unwrap();
    tikv_jemalloc_ctl::epoch::advance().unwrap();
    tikv_jemalloc_ctl::stats::allocated::read().unwrap()
}

/// Sample receive, build, and finish independently. Boundary samples ensure
/// that short phases still record their retained allocations. Epoch refreshes
/// are serialized; samples spanning a phase transition are discarded.
struct HeapSampler {
    stage: Arc<AtomicUsize>,
    worker: thread::JoinHandle<[usize; 3]>,
    boundaries: [usize; 3],
    baseline: usize,
}

impl HeapSampler {
    fn new() -> Self {
        let stage = Arc::new(AtomicUsize::new(0));
        let ready = Arc::new(Barrier::new(2));
        let sampler_stage = stage.clone();
        let sampler_ready = ready.clone();
        let worker = thread::spawn(move || {
            sampler_ready.wait();
            let mut peaks = [0; 3];
            loop {
                let stage = sampler_stage.load(Ordering::SeqCst);
                if stage >= 3 {
                    return peaks;
                }
                let sample = allocated();
                if sampler_stage.load(Ordering::SeqCst) == stage {
                    peaks[stage] = peaks[stage].max(sample);
                }
                thread::sleep(Duration::from_millis(1));
            }
        });
        let baseline = allocated();
        ready.wait();
        Self {
            stage,
            worker,
            boundaries: [0; 3],
            baseline,
        }
    }

    fn sample(&mut self, stage: usize) {
        self.boundaries[stage] = self.boundaries[stage].max(allocated());
    }

    fn advance(&mut self, next: usize) {
        self.sample(next - 1);
        self.stage.store(next, Ordering::SeqCst);
    }

    fn finish(mut self) -> [usize; 3] {
        self.advance(3);
        let boundaries = self.boundaries;
        let baseline = self.baseline;
        let peaks = self.worker.join().unwrap();
        std::array::from_fn(|i| peaks[i].max(boundaries[i]).saturating_sub(baseline))
    }
}

#[test]
#[ignore = "manual heap/admission calibration; run alone with tikv/jemalloc"]
fn measure_txn_chunk_builder_memory() {
    assert!(allocated() > 0, "run with --features tikv/jemalloc");
    let repeats = std::env::var("TXN_MEMORY_BENCH_REPEATS")
        .map(|s| s.parse::<usize>().unwrap())
        .unwrap_or(3);
    assert!(repeats > 0);
    let mut workloads = Vec::new();
    for (entries, value_len) in [(100_000, 256), (64, 512 * 1024)] {
        for fragment_bytes in [4096, 65536] {
            workloads.push(Workload::new(entries, value_len, fragment_bytes));
        }
    }
    for value_len in [256, 512 * 1024] {
        workloads.push(Workload {
            input_bytes: 128 * MIB,
            ..Workload::new(
                (128 * MIB).div_ceil(ENTRY_OVERHEAD + value_len),
                value_len,
                65536,
            )
        });
    }
    // Probe vector growth boundaries, including chunks with very few large rows.
    for entries in [1, 2, 3, 8, 31, 32, 33, 63, 65, 127, 129, 255, 257] {
        workloads.push(Workload::new(entries, 512 * 1024, 65536));
    }
    // Index-heavy entries, target-block-sized values, and unusually large values.
    for (entries, value_len) in [
        (100_000, 0),
        (100_000, 16),
        (100_000, 64),
        (512, 65536),
        (32, MIB),
        (4, 8 * MIB),
    ] {
        workloads.push(Workload::new(entries, value_len, 65536));
    }
    println!(
        "repeat,entries,value_bytes,input_bytes,fragment_bytes,encrypted,receive_ms,build_ms,finish_ms,receive_peak,build_peak,finish_peak,body_capacity,output_bytes,output_capacity,required_factor"
    );
    for workload in workloads {
        for encrypted in [false, true] {
            let key = encrypted
                .then(|| cloud_encryption::MasterKey::new(&[42; 32]).generate_encryption_key());
            let mut expected_output = None;
            for repeat in 0..repeats {
                let fingerprint = measure(workload, key.clone(), repeat);
                if let Some(expected) = expected_output {
                    assert_eq!(fingerprint, expected);
                }
                expected_output = Some(fingerprint);
            }
        }
    }
}

fn measure(workload: Workload, key: Option<EncryptionKey>, repeat: usize) -> (usize, u32) {
    let limiter = MemoryLimiter::new(u64::MAX, None);
    let mut memory = UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
    let body = workload.body();
    let factor = crate::Config::default().txn_chunk_builder_memory_estimate_factor;
    let mut sampler = HeapSampler::new();
    let start = Instant::now();
    let input = block_on(receive_body(body, &mut memory)).unwrap();
    let receive_ms = start.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(input.len(), workload.input_bytes + 4);
    let body_capacity = input.capacity();
    sampler.advance(1);

    let start = Instant::now();
    assert_eq!(
        crc32fast::hash(&input[..workload.input_bytes]),
        (&input[workload.input_bytes..]).get_u32_le()
    );
    reserve_build_memory(input.len(), body_capacity, factor, &mut memory).unwrap();
    let mut builder =
        TxnChunkBuilder::new(155, TARGET_BLOCK_SIZE_DEF, key.clone(), TXN_FILE_FORMAT_V2);
    // Mirror create_txn_chunk's checked insertion loop; use the production
    // receiver, decoder, admission helpers, builder and finalization.
    let mut remaining = &input[..workload.input_bytes];
    let mut previous = None;
    while !remaining.is_empty() {
        let entry = decode_entry(&mut remaining, TXN_CHUNK_API_V2).unwrap();
        let inner_key = InnerKey::from_outer_key(entry.key);
        assert!(previous.is_none_or(|previous| previous < inner_key));
        builder
            .add_entry(inner_key, entry.op, entry.action, entry.value)
            .unwrap();
        previous = Some(inner_key);
    }
    sampler.sample(1);
    drop(input);
    memory.try_release(body_capacity);
    let build_ms = start.elapsed().as_secs_f64() * 1000.0;
    sampler.advance(2);

    let start = Instant::now();
    let mut output = Vec::new();
    builder.finish(&mut output).unwrap();
    sampler.sample(2);
    drop(builder);
    memory
        .try_resize_to(output.capacity(), "memory_finish")
        .unwrap();
    let finish_ms = start.elapsed().as_secs_f64() * 1000.0;
    let [receive_peak, build_peak, finish_peak] = sampler.finish();
    // Build also reserves the receive capacity; finalization does not. Include
    // CRC32 in the denominator, exactly as reserve_build_memory does.
    let required_factor = build_peak.saturating_sub(body_capacity).max(finish_peak) as f64
        / (workload.input_bytes + 4) as f64;
    println!(
        "{repeat},{},{},{},{},{},{receive_ms:.3},{build_ms:.3},{finish_ms:.3},{receive_peak},{build_peak},{finish_peak},{body_capacity},{},{},{required_factor:.4}",
        workload.entries,
        workload.value_len,
        workload.input_bytes,
        workload.fragment_bytes,
        key.is_some(),
        output.len(),
        output.capacity(),
    );
    let fingerprint = (output.len(), crc32fast::hash(&output));
    drop((output, memory));
    assert_eq!(limiter.used(), 0);
    fingerprint
}
