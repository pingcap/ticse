// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{sync::mpsc::channel as std_channel, thread};

use criterion::Criterion;
use crossbeam::channel;
use futures::{executor::block_on, stream::StreamExt};
use tikv_util::mpsc;

pub fn bench_channel(c: &mut Criterion) {
    bench_thread_channel(c);
    bench_util_channel(c);
    bench_util_loose(c);
    bench_util_loose_memory_accounted(c);
    bench_util_loose_memory_unaccounted(c);
    bench_util_loose_memory_accounted_near_cap(c);
    bench_crossbeam_channel(c);
}

pub fn bench_receiver_stream(c: &mut Criterion) {
    bench_receiver_stream_unbounded_batch(c);
    bench_receiver_stream_unbounded_nobatch(c);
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
