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

//! Opt-in, lazy-input comparison of buffered and streaming construction.
//! Run alone with `cargo test -p cloud_worker --features tikv/jemalloc --lib
//! measure_txn_chunk_streaming -- --ignored --nocapture --test-threads=1`.
//! Heap peaks are sampled allocated
//! bytes, not RSS or exact allocation-event peaks. No DFS/HTTP overhead is
//! timed.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use bytes::{BufMut, Bytes};
use futures::executor::block_on;
use tikv_util::memory::MemoryLimiter;

use super::*;

/// Generate fixed-sized fragments while retaining at most one encoded entry,
/// never a prebuilt request. Include original length/op/action bytes in CRC32.
fn lazy_body(entries: usize, value_len: usize, fragment_size: usize) -> Body {
    let mut next = 0;
    let mut current = Bytes::new();
    let mut cursor = 0;
    let mut checksum_sent = false;
    let mut crc = crc32fast::Hasher::new();
    let fragments = std::iter::from_fn(move || {
        let mut fragment = Vec::with_capacity(fragment_size);
        while fragment.len() < fragment_size {
            if cursor == current.len() {
                if next < entries {
                    let key = format!("key{next:08}");
                    let mut entry = Vec::with_capacity(8 + key.len() + value_len);
                    entry.put_u16_le(key.len() as u16);
                    entry.extend_from_slice(key.as_bytes());
                    entry.push(OP_PUT);
                    entry.push(0);
                    entry.put_u32_le(value_len as u32);
                    entry.resize(entry.len() + value_len, 42);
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
            let len = (fragment_size - fragment.len()).min(current.len() - cursor);
            fragment.extend_from_slice(&current[cursor..cursor + len]);
            cursor += len;
        }
        (!fragment.is_empty()).then(|| Ok::<_, std::io::Error>(Bytes::from(fragment)))
    });
    Body::wrap_stream(futures::stream::iter(fragments))
}

fn allocated() -> usize {
    // Refresh and read only the required counter. The general metrics collector
    // also computes derived statistics that can underflow during concurrent
    // allocation. Serialize refreshes so samples use one consistent epoch.
    static STATS_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _guard = STATS_LOCK.lock().unwrap();
    tikv_jemalloc_ctl::epoch::advance().unwrap();
    tikv_jemalloc_ctl::stats::allocated::read().unwrap()
}

/// Reproduce the old receive-then-build path, including controlled geometric
/// receive growth and its monotonic input-capacity build reservation.
async fn buffered(
    mut body: Body,
    mut builder: TxnChunkBuilder,
    memory: &mut UploadMemoryReservation,
) -> TxnChunkBuilder {
    let mut input = Vec::new();
    while let Some(fragment) = body.data().await {
        let fragment = fragment.unwrap();
        let required_buffer_len = input.len() + fragment.len();
        let growing = required_buffer_len > input.capacity();
        let planned_capacity = if growing {
            required_buffer_len.max(input.capacity() * 2).max(8)
        } else {
            input.capacity()
        };
        // Preserve the old receive-only admission for the buffered baseline.
        let receive_peak =
            fragment.len() + input.capacity() + if growing { planned_capacity } else { 0 };
        memory.try_grow_to(receive_peak, "memory_receive").unwrap();
        reserve_receive_storage(&mut input, planned_capacity).unwrap();
        memory
            .try_grow_to(fragment.len() + input.capacity(), "memory_receive")
            .unwrap();
        input.extend_from_slice(&fragment);
    }
    let data_len = input.len() - 4;
    assert_eq!(
        crc32fast::hash(&input[..data_len]),
        (&input[data_len..]).get_u32_le()
    );
    memory
        .try_grow_to(input.capacity() * 2, "memory_build")
        .unwrap();
    let mut remaining = &input[..data_len];
    let mut previous = None;
    while !remaining.is_empty() {
        let entry = decode_entry(remaining, TXN_CHUNK_API_V2).unwrap().unwrap();
        let key = InnerKey::from_outer_key(entry.key);
        assert!(previous.is_none_or(|previous| previous <= key));
        builder
            .add_entry(key, entry.op, entry.action, entry.value)
            .unwrap();
        previous = Some(key);
        remaining = &remaining[entry.encoded_len..];
    }
    builder
}

#[test]
#[ignore = "manual heap/throughput comparison; run alone"]
fn measure_txn_chunk_streaming() {
    assert!(allocated() > 0, "run with --features tikv/jemalloc");
    println!(
        "mode,entries,value_bytes,fragment_bytes,encrypted,receive_build_ms,finish_ms,receive_build_peak_heap_bytes,finish_peak_heap_bytes,receive_build_mib_per_s"
    );
    for (entries, value_len) in [(100_000, 256), (64, 512 * 1024)] {
        for fragment_size in [4096, 65536] {
            for encrypted in [false, true] {
                for streaming in [false, true] {
                    let encryption_key = encrypted.then(|| {
                        cloud_encryption::MasterKey::new(&[42; 32]).generate_encryption_key()
                    });
                    let limiter = MemoryLimiter::new(u64::MAX, None);
                    let mut memory = UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
                    let body = lazy_body(entries, value_len, fragment_size);
                    let builder = TxnChunkBuilder::new(
                        155,
                        TARGET_BLOCK_SIZE_DEF,
                        encryption_key,
                        TXN_FILE_FORMAT_V2,
                    );
                    let baseline = allocated();
                    let stage = Arc::new(AtomicUsize::new(0));
                    let sampler_stage = stage.clone();
                    let sampler = thread::spawn(move || {
                        let mut peaks = [baseline; 2];
                        loop {
                            let stage = sampler_stage.load(Ordering::SeqCst);
                            if stage >= 2 {
                                return peaks;
                            }
                            let sample = allocated();
                            if sampler_stage.load(Ordering::SeqCst) == stage {
                                peaks[stage] = peaks[stage].max(sample);
                            }
                            thread::sleep(Duration::from_millis(1));
                        }
                    });
                    let start = Instant::now();
                    let mut builder = if streaming {
                        let mut stream = TxnChunkStream::new(builder, TXN_CHUNK_API_V2);
                        block_on(stream.receive(body, &mut memory)).unwrap();
                        stream.into_builder()
                    } else {
                        block_on(buffered(body, builder, &mut memory))
                    };
                    let receive_build = start.elapsed();
                    let before_finish = allocated();
                    stage.store(1, Ordering::SeqCst);
                    let start = Instant::now();
                    let mut output = Vec::new();
                    builder.finish(&mut output).unwrap();
                    let finish = start.elapsed();
                    let after_finish = allocated();
                    stage.store(2, Ordering::SeqCst);
                    let [receive_peak, finish_peak] = sampler.join().unwrap();
                    let mib = (entries * (8 + 11 + value_len) + 4) as f64 / (1024.0 * 1024.0);
                    println!(
                        "{},{entries},{value_len},{fragment_size},{encrypted},{:.3},{:.3},{},{},{:.3}",
                        if streaming { "streaming" } else { "buffered" },
                        receive_build.as_secs_f64() * 1000.0,
                        finish.as_secs_f64() * 1000.0,
                        receive_peak.max(before_finish).saturating_sub(baseline),
                        finish_peak
                            .max(after_finish)
                            .max(before_finish)
                            .saturating_sub(baseline),
                        mib / receive_build.as_secs_f64(),
                    );
                    std::hint::black_box(&output);
                    drop((builder, output, memory));
                    assert_eq!(limiter.used(), 0);
                }
            }
        }
    }
}
