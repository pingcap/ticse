// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
};

use criterion::{Bencher, Criterion};
use crossbeam::channel;
use tikv_util::mpsc;

pub fn bench_multi_producer(c: &mut Criterion) {
    bench_util_channel_multi_producer_1mb(c);
    bench_util_channel_multi_producer_64kb(c);
    bench_util_loose_memory_accounted_multi_producer_4mb_chunk_1mb(c);
    bench_util_loose_memory_accounted_multi_producer_4mb_chunk_64kb(c);
    bench_util_loose_memory_accounted_multi_producer_2mb_chunk_1mb(c);
    bench_util_loose_memory_accounted_multi_producer_2mb_chunk_64kb(c);
}

const MULTI_PRODUCER_PRODUCERS: usize = 32;
const MULTI_PRODUCER_TOTAL_MSG_BYTES: usize = 1024 * 1024 * 1024;
const MULTI_PRODUCER_MSG_BYTES_1MB: usize = 1024 * 1024;
const MULTI_PRODUCER_MSG_BYTES_64KB: usize = 64 * 1024;
const MULTI_PRODUCER_PREFERRED_CHUNK_SIZE_4MB: usize = 4 * 1024 * 1024;
const MULTI_PRODUCER_PREFERRED_CHUNK_SIZE_2MB: usize = 2 * 1024 * 1024;

fn multi_producer_msgs_per_producer(bytes_per_msg: usize) -> usize {
    let bytes_per_producer = MULTI_PRODUCER_TOTAL_MSG_BYTES / MULTI_PRODUCER_PRODUCERS;
    assert_eq!(MULTI_PRODUCER_TOTAL_MSG_BYTES % MULTI_PRODUCER_PRODUCERS, 0);
    assert_eq!(bytes_per_producer % bytes_per_msg, 0);
    bytes_per_producer / bytes_per_msg
}

fn run_multi_producer_bench<Tx, Rx, SpawnReceiver, SendMsg>(
    b: &mut Bencher<'_>,
    producers: usize,
    msgs_per_producer: usize,
    tx: Tx,
    rx: Rx,
    spawn_receiver: SpawnReceiver,
    send_msg: SendMsg,
) where
    Tx: Clone + Send + 'static,
    Rx: Send + 'static,
    SpawnReceiver: FnOnce(Rx, Arc<AtomicUsize>) -> thread::JoinHandle<()>,
    SendMsg: Fn(&Tx, u64) + Copy + Send + 'static,
{
    let start_epoch = Arc::new(AtomicUsize::new(0));
    let done_cnt = Arc::new(AtomicUsize::new(0));
    let recv_cnt = Arc::new(AtomicUsize::new(0));

    let receiver_handle = spawn_receiver(rx, recv_cnt.clone());

    let mut producer_handles = Vec::with_capacity(producers);
    for producer_id in 0..producers {
        let tx = tx.clone();
        let start_epoch = start_epoch.clone();
        let done_cnt = done_cnt.clone();
        producer_handles.push(thread::spawn(move || {
            let mut epoch = 0usize;
            loop {
                while start_epoch.load(Ordering::Acquire) == epoch {
                    thread::yield_now();
                }
                epoch = start_epoch.load(Ordering::Acquire);
                if epoch == usize::MAX {
                    break;
                }

                for msg_idx in 0..msgs_per_producer {
                    let v = (producer_id as u64) << 32 | (msg_idx as u64);
                    send_msg(&tx, v);
                }
                done_cnt.fetch_add(1, Ordering::Release);
            }
        }));
    }

    let per_iter_msgs = producers * msgs_per_producer;
    b.iter(|| {
        done_cnt.store(0, Ordering::Relaxed);
        let start_recv = recv_cnt.load(Ordering::Relaxed);

        let next_epoch = start_epoch.load(Ordering::Relaxed).wrapping_add(1);
        start_epoch.store(next_epoch, Ordering::Release);

        while done_cnt.load(Ordering::Acquire) < producers {
            thread::yield_now();
        }

        let target = start_recv + per_iter_msgs;
        while recv_cnt.load(Ordering::Acquire) < target {
            thread::yield_now();
        }
    });

    start_epoch.store(usize::MAX, Ordering::Release);
    drop(tx);

    for h in producer_handles {
        h.join().unwrap();
    }
    receiver_handle.join().unwrap();
}

fn try_send_accounted_until_success<T>(
    tx: &mpsc::LooseMemoryBoundedSender<T>,
    msg: T,
    bytes: usize,
) {
    let mut msg = msg;
    loop {
        match tx.try_send_accounted(msg, bytes) {
            Ok(()) => return,
            Err(channel::TrySendError::Full(returned_msg)) => {
                msg = returned_msg;
                thread::yield_now();
            }
            Err(channel::TrySendError::Disconnected(_)) => {
                panic!("receiver disconnected during benchmark")
            }
        }
    }
}

fn bench_util_channel_multi_producer_1mb(c: &mut Criterion) {
    c.bench_function("bench_util_channel_multi_producer_1mb", |b| {
        let (tx, rx) = mpsc::unbounded::<u64>();
        run_multi_producer_bench(
            b,
            MULTI_PRODUCER_PRODUCERS,
            multi_producer_msgs_per_producer(MULTI_PRODUCER_MSG_BYTES_1MB),
            tx,
            rx,
            |rx, recv_cnt| {
                thread::spawn(move || {
                    while let Ok(_msg) = rx.recv() {
                        let mut count = 1;
                        while let Ok(_msg) = rx.try_recv() {
                            count += 1;
                        }
                        recv_cnt.fetch_add(count, Ordering::Relaxed);
                    }
                })
            },
            |tx, msg| tx.send(msg).unwrap(),
        );
    });
}

fn bench_util_channel_multi_producer_64kb(c: &mut Criterion) {
    c.bench_function("bench_util_channel_multi_producer_64kb", |b| {
        let (tx, rx) = mpsc::unbounded::<u64>();
        run_multi_producer_bench(
            b,
            MULTI_PRODUCER_PRODUCERS,
            multi_producer_msgs_per_producer(MULTI_PRODUCER_MSG_BYTES_64KB),
            tx,
            rx,
            |rx, recv_cnt| {
                thread::spawn(move || {
                    while let Ok(_msg) = rx.recv() {
                        let mut count = 1;
                        while let Ok(_msg) = rx.try_recv() {
                            count += 1;
                        }
                        recv_cnt.fetch_add(count, Ordering::Relaxed);
                    }
                })
            },
            |tx, msg| tx.send(msg).unwrap(),
        );
    });
}

fn bench_util_loose_memory_accounted_multi_producer_4mb_chunk_1mb(c: &mut Criterion) {
    c.bench_function(
        "bench_util_loose_memory_accounted_multi_producer: 4MB chunk, 1MB message",
        |b| {
            let (tx, rx) = mpsc::loose_memory_bounded::<u64>(
                MULTI_PRODUCER_TOTAL_MSG_BYTES,
                MULTI_PRODUCER_PREFERRED_CHUNK_SIZE_4MB,
            );
            run_multi_producer_bench(
                b,
                MULTI_PRODUCER_PRODUCERS,
                multi_producer_msgs_per_producer(MULTI_PRODUCER_MSG_BYTES_1MB),
                tx,
                rx,
                |rx, recv_cnt| {
                    thread::spawn(move || {
                        while let Ok(_msg) = rx.recv() {
                            let mut count = 1;
                            while let Ok(_msg) = rx.try_recv() {
                                count += 1;
                            }
                            recv_cnt.fetch_add(count, Ordering::Relaxed);
                        }
                    })
                },
                |tx, msg| try_send_accounted_until_success(tx, msg, MULTI_PRODUCER_MSG_BYTES_1MB),
            );
        },
    );
}

fn bench_util_loose_memory_accounted_multi_producer_4mb_chunk_64kb(c: &mut Criterion) {
    c.bench_function(
        "bench_util_loose_memory_accounted_multi_producer: 4MB chunk, 64KB message",
        |b| {
            let (tx, rx) = mpsc::loose_memory_bounded::<u64>(
                MULTI_PRODUCER_TOTAL_MSG_BYTES,
                MULTI_PRODUCER_PREFERRED_CHUNK_SIZE_4MB,
            );
            run_multi_producer_bench(
                b,
                MULTI_PRODUCER_PRODUCERS,
                multi_producer_msgs_per_producer(MULTI_PRODUCER_MSG_BYTES_64KB),
                tx,
                rx,
                |rx, recv_cnt| {
                    thread::spawn(move || {
                        while let Ok(_msg) = rx.recv() {
                            let mut count = 1;
                            while let Ok(_msg) = rx.try_recv() {
                                count += 1;
                            }
                            recv_cnt.fetch_add(count, Ordering::Relaxed);
                        }
                    })
                },
                |tx, msg| try_send_accounted_until_success(tx, msg, MULTI_PRODUCER_MSG_BYTES_64KB),
            );
        },
    );
}

fn bench_util_loose_memory_accounted_multi_producer_2mb_chunk_1mb(c: &mut Criterion) {
    c.bench_function(
        "bench_util_loose_memory_accounted_multi_producer: 2MB chunk, 1MB message",
        |b| {
            let (tx, rx) = mpsc::loose_memory_bounded::<u64>(
                MULTI_PRODUCER_TOTAL_MSG_BYTES,
                MULTI_PRODUCER_PREFERRED_CHUNK_SIZE_2MB,
            );
            run_multi_producer_bench(
                b,
                MULTI_PRODUCER_PRODUCERS,
                multi_producer_msgs_per_producer(MULTI_PRODUCER_MSG_BYTES_1MB),
                tx,
                rx,
                |rx, recv_cnt| {
                    thread::spawn(move || {
                        while let Ok(_msg) = rx.recv() {
                            let mut count = 1;
                            while let Ok(_msg) = rx.try_recv() {
                                count += 1;
                            }
                            recv_cnt.fetch_add(count, Ordering::Relaxed);
                        }
                    })
                },
                |tx, msg| try_send_accounted_until_success(tx, msg, MULTI_PRODUCER_MSG_BYTES_1MB),
            );
        },
    );
}

fn bench_util_loose_memory_accounted_multi_producer_2mb_chunk_64kb(c: &mut Criterion) {
    c.bench_function(
        "bench_util_loose_memory_accounted_multi_producer: 2MB chunk, 64KB message",
        |b| {
            let (tx, rx) = mpsc::loose_memory_bounded::<u64>(
                MULTI_PRODUCER_TOTAL_MSG_BYTES,
                MULTI_PRODUCER_PREFERRED_CHUNK_SIZE_2MB,
            );
            run_multi_producer_bench(
                b,
                MULTI_PRODUCER_PRODUCERS,
                multi_producer_msgs_per_producer(MULTI_PRODUCER_MSG_BYTES_64KB),
                tx,
                rx,
                |rx, recv_cnt| {
                    thread::spawn(move || {
                        while let Ok(_msg) = rx.recv() {
                            let mut count = 1;
                            while let Ok(_msg) = rx.try_recv() {
                                count += 1;
                            }
                            recv_cnt.fetch_add(count, Ordering::Relaxed);
                        }
                    })
                },
                |tx, msg| try_send_accounted_until_success(tx, msg, MULTI_PRODUCER_MSG_BYTES_64KB),
            );
        },
    );
}
