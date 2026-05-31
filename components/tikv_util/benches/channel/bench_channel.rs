// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc::channel as std_channel,
    },
    thread,
};

use criterion::{Bencher, Criterion};
use crossbeam::channel;
use futures::{executor::block_on, stream::StreamExt};
use tikv_util::mpsc;

pub fn bench(c: &mut Criterion) {
    bench_thread_channel(c);
    bench_util_channel(c);
    bench_util_loose(c);
    bench_util_loose_memory_accounted(c);
    bench_util_loose_memory_unaccounted(c);
    bench_util_loose_memory_accounted_near_cap(c);
    bench_crossbeam_channel(c);
    bench_receiver_stream_unbounded_batch(c);
    bench_receiver_stream_unbounded_nobatch(c);
    bench_util_channel_multi_producer_1mb(c);
    bench_util_channel_multi_producer_64kb(c);
    bench_util_loose_memory_accounted_multi_producer_8mb_chunk_1mb(c);
    bench_util_loose_memory_accounted_multi_producer_8mb_chunk_64kb(c);
    bench_util_loose_memory_accounted_multi_producer_2mb_chunk_1mb(c);
    bench_util_loose_memory_accounted_multi_producer_2mb_chunk_64kb(c);
}

fn bench_thread_channel(c: &mut Criterion) {
    c.bench_function("bench_thread_channel", |b| {
        let (tx, rx) = std_channel();

        let t = thread::spawn(move || {
            let mut n2: usize = 0;
            loop {
                let n = rx.recv().unwrap();
                if n == 0 {
                    return n2;
                }
                n2 += 1;
            }
        });

        let mut n1 = 0;
        b.iter(|| {
            n1 += 1;
            tx.send(1).unwrap()
        });

        tx.send(0).unwrap();
        let n2 = t.join().unwrap();
        assert_eq!(n1, n2);
    });
}

fn bench_util_channel(c: &mut Criterion) {
    c.bench_function("bench_util_channel", |b| {
        let (tx, rx) = mpsc::unbounded();

        let t = thread::spawn(move || {
            let mut n2: usize = 0;
            loop {
                let n = rx.recv().unwrap();
                if n == 0 {
                    return n2;
                }
                n2 += 1;
            }
        });

        let mut n1 = 0;
        b.iter(|| {
            n1 += 1;
            tx.send(1).unwrap()
        });

        tx.send(0).unwrap();
        let n2 = t.join().unwrap();
        assert_eq!(n1, n2);
    });
}

fn bench_util_loose(c: &mut Criterion) {
    c.bench_function("bench_util_loose", |b| {
        let (tx, rx) = mpsc::loose_bounded(480_000);

        let t = thread::spawn(move || {
            let mut n2: usize = 0;
            loop {
                let n = rx.recv().unwrap();
                if n == 0 {
                    return n2;
                }
                n2 += 1;
            }
        });

        let mut n1 = 0;
        b.iter(|| {
            n1 += 1;
            while tx.try_send(1).is_err() {}
        });

        while tx.try_send(0).is_err() {}

        let n2 = t.join().unwrap();
        assert_eq!(n1, n2);
    });
}

fn bench_util_loose_memory_accounted(c: &mut Criterion) {
    c.bench_function("bench_util_loose_memory_accounted", |b| {
        let (tx, rx) = mpsc::loose_memory_bounded(
            480_000,
            mpsc::DEFAULT_LOOSE_MEMORY_BOUNDED_PREFERRED_CHUNK_SIZE,
        );

        let t = thread::spawn(move || {
            let mut n2: usize = 0;
            loop {
                let n = rx.recv().unwrap();
                if n == 0 {
                    return n2;
                }
                n2 += 1;
            }
        });

        let mut n1 = 0;
        b.iter(|| {
            n1 += 1;
            while tx.try_send_accounted(1, 1).is_err() {}
        });

        while tx.try_send_accounted(0, 1).is_err() {}

        let n2 = t.join().unwrap();
        assert_eq!(n1, n2);
    });
}

fn bench_util_loose_memory_unaccounted(c: &mut Criterion) {
    c.bench_function("bench_util_loose_memory_unaccounted", |b| {
        let (tx, rx) = mpsc::loose_memory_bounded(
            480_000,
            mpsc::DEFAULT_LOOSE_MEMORY_BOUNDED_PREFERRED_CHUNK_SIZE,
        );

        let t = thread::spawn(move || {
            let mut n2: usize = 0;
            loop {
                let n = rx.recv().unwrap();
                if n == 0 {
                    return n2;
                }
                n2 += 1;
            }
        });

        let mut n1 = 0;
        b.iter(|| {
            n1 += 1;
            tx.try_send_accounted(1, 0).unwrap();
        });

        tx.try_send_accounted(0, 0).unwrap();

        let n2 = t.join().unwrap();
        assert_eq!(n1, n2);
    });
}

fn bench_util_loose_memory_accounted_near_cap(c: &mut Criterion) {
    c.bench_function("bench_util_loose_memory_accounted_near_cap", |b| {
        const BYTES_PER_MSG: usize = 64;
        const PREFERRED_CHUNK_SIZE: usize = BYTES_PER_MSG * 32;
        let cap_bytes = PREFERRED_CHUNK_SIZE + BYTES_PER_MSG;
        let (tx, rx) = mpsc::loose_memory_bounded(cap_bytes, PREFERRED_CHUNK_SIZE);

        let t = thread::spawn(move || {
            let mut n2: usize = 0;
            loop {
                let n = rx.recv().unwrap();
                if n == 0 {
                    return n2;
                }
                n2 += 1;
            }
        });

        let mut n1 = 0;
        b.iter(|| {
            n1 += 1;
            while tx.try_send_accounted(1, BYTES_PER_MSG).is_err() {}
        });

        while tx.try_send_accounted(0, BYTES_PER_MSG).is_err() {}

        let n2 = t.join().unwrap();
        assert_eq!(n1, n2);
    });
}

fn bench_crossbeam_channel(c: &mut Criterion) {
    c.bench_function("bench_crossbeam_channel", |b| {
        let (tx, rx) = channel::unbounded();

        let t = thread::spawn(move || {
            let mut n2: usize = 0;
            loop {
                let n = rx.recv().unwrap();
                if n == 0 {
                    return n2;
                }
                n2 += 1;
            }
        });

        let mut n1 = 0;
        b.iter(|| {
            n1 += 1;
            tx.send(1).unwrap();
        });

        tx.send(0).unwrap();
        let n2 = t.join().unwrap();
        assert_eq!(n1, n2);
    });
}

fn bench_receiver_stream_unbounded_batch(c: &mut Criterion) {
    c.bench_function("bench_receiver_stream_unbounded_batch", |b| {
        let (tx, rx) = mpsc::future::unbounded::<i32>(mpsc::future::WakePolicy::TillReach(8));
        for _ in 0..1 {
            let tx1 = tx.clone();
            thread::spawn(move || {
                (0..usize::MAX)
                    .take_while(|i| tx1.send(*i as i32).is_ok())
                    .count();
            });
        }

        let rx = mpsc::future::BatchReceiver::new(rx, 32, Vec::new, Vec::push);

        let mut rx = Some(block_on(rx.into_future()).1);

        b.iter(|| {
            let mut count = 0;
            let mut rx1 = rx.take().unwrap();
            loop {
                let (item, s) = block_on(rx1.into_future());
                rx1 = s;
                if let Some(v) = item {
                    count += v.len();
                    if count < 10000 {
                        continue;
                    }
                }
                break;
            }
            rx = Some(rx1);
        })
    });
}

fn bench_receiver_stream_unbounded_nobatch(c: &mut Criterion) {
    c.bench_function("bench_receiver_stream_unbounded_nobatch", |b| {
        let (tx, rx) = mpsc::future::unbounded::<i32>(mpsc::future::WakePolicy::Immediately);
        for _ in 0..1 {
            let tx1 = tx.clone();
            thread::spawn(move || {
                (0..usize::MAX)
                    .take_while(|i| tx1.send(*i as i32).is_ok())
                    .count();
            });
        }

        let mut rx = Some(block_on(rx.into_future()).1);
        b.iter(|| {
            let mut count = 0;
            let mut rx1 = rx.take().unwrap();
            loop {
                let (item, s) = block_on(rx1.into_future());
                rx1 = s;
                if item.is_some() {
                    count += 1;
                    if count < 10000 {
                        continue;
                    }
                }
                break;
            }
            rx = Some(rx1);
        })
    });
}

const MULTI_PRODUCER_PRODUCERS: usize = 32;
const MULTI_PRODUCER_TOTAL_MSG_BYTES: usize = 1024 * 1024 * 1024;
const MULTI_PRODUCER_MSG_BYTES_1MB: usize = 1024 * 1024;
const MULTI_PRODUCER_MSG_BYTES_64KB: usize = 64 * 1024;
const MULTI_PRODUCER_PREFERRED_CHUNK_SIZE_8MB: usize = 8 * 1024 * 1024;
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

fn bench_util_loose_memory_accounted_multi_producer_8mb_chunk_1mb(c: &mut Criterion) {
    c.bench_function(
        "bench_util_loose_memory_accounted_multi_producer_8mb_chunk_1mb",
        |b| {
            let (tx, rx) = mpsc::loose_memory_bounded::<u64>(
                MULTI_PRODUCER_TOTAL_MSG_BYTES,
                MULTI_PRODUCER_PREFERRED_CHUNK_SIZE_8MB,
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

fn bench_util_loose_memory_accounted_multi_producer_8mb_chunk_64kb(c: &mut Criterion) {
    c.bench_function(
        "bench_util_loose_memory_accounted_multi_producer_8mb_chunk_64kb",
        |b| {
            let (tx, rx) = mpsc::loose_memory_bounded::<u64>(
                MULTI_PRODUCER_TOTAL_MSG_BYTES,
                MULTI_PRODUCER_PREFERRED_CHUNK_SIZE_8MB,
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
        "bench_util_loose_memory_accounted_multi_producer_2mb_chunk_1mb",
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
        "bench_util_loose_memory_accounted_multi_producer_2mb_chunk_64kb",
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
