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

use crossbeam::channel;
use futures::{executor::block_on, stream::StreamExt};
use test::Bencher;
use tikv_util::mpsc;

#[bench]
fn bench_thread_channel(b: &mut Bencher) {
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
}

#[bench]
fn bench_util_channel(b: &mut Bencher) {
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
}

#[bench]
fn bench_util_channel_multi_producer(b: &mut Bencher) {
    const PRODUCERS: usize = 8;
    const MSGS_PER_PRODUCER: usize = 512;

    let (tx, rx) = mpsc::unbounded();

    // Shared state for coordinating iterations.
    let start_epoch = Arc::new(AtomicUsize::new(0));
    let done_cnt = Arc::new(AtomicUsize::new(0));
    let recv_cnt = Arc::new(AtomicUsize::new(0));

    // Spawn receiver.
    let receiver_handle = {
        let recv_cnt = recv_cnt.clone();
        thread::spawn(move || {
            while let Ok(_v) = rx.recv() {
                recv_cnt.fetch_add(1, Ordering::Relaxed);
            }
        })
    };

    // Spawn producers.
    let mut producer_handles = Vec::with_capacity(PRODUCERS);
    for producer_id in 0..PRODUCERS {
        let tx = tx.clone();
        let start_epoch = start_epoch.clone();
        let done_cnt = done_cnt.clone();
        producer_handles.push(thread::spawn(move || {
            let mut epoch = 0usize;
            loop {
                // Wait for next epoch.
                while start_epoch.load(Ordering::Acquire) == epoch {
                    thread::yield_now();
                }
                epoch = start_epoch.load(Ordering::Acquire);
                if epoch == usize::MAX {
                    break;
                }

                for i in 0..MSGS_PER_PRODUCER {
                    let v = (producer_id as u64) << 32 | (i as u64);
                    tx.send(v).unwrap();
                }
                done_cnt.fetch_add(1, Ordering::Release);
            }
        }));
    }

    // Each bencher iteration sends PRODUCERS * MSGS_PER_PRODUCER messages.
    let per_iter_msgs = PRODUCERS * MSGS_PER_PRODUCER;
    b.iter(|| {
        done_cnt.store(0, Ordering::Relaxed);
        let start_recv = recv_cnt.load(Ordering::Relaxed);

        // Start next epoch.
        let next_epoch = start_epoch.load(Ordering::Relaxed).wrapping_add(1);
        start_epoch.store(next_epoch, Ordering::Release);

        // Wait all producers finish.
        while done_cnt.load(Ordering::Acquire) < PRODUCERS {
            thread::yield_now();
        }

        // Wait receiver drains this batch.
        let target = start_recv + per_iter_msgs;
        while recv_cnt.load(Ordering::Acquire) < target {
            thread::yield_now();
        }
    });

    // Tell background threads to exit and close channel.
    start_epoch.store(usize::MAX, Ordering::Release);
    drop(tx);

    for h in producer_handles {
        h.join().unwrap();
    }
    receiver_handle.join().unwrap();
}

#[bench]
fn bench_util_loose(b: &mut Bencher) {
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
}

#[bench]
fn bench_util_loose_memory_accounted(b: &mut Bencher) {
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
}

#[bench]
fn bench_util_loose_memory_accounted_multi_producer(b: &mut Bencher) {
    const PRODUCERS: usize = 8;
    const MSGS_PER_PRODUCER: usize = 512;
    const BYTES_PER_MSG: usize = 64;

    // Use a very large cap to avoid triggering `Full`.
    let cap_bytes = PRODUCERS * MSGS_PER_PRODUCER * BYTES_PER_MSG * 4;
    let (tx, rx) = mpsc::loose_memory_bounded::<u64>(
        cap_bytes,
        mpsc::DEFAULT_LOOSE_MEMORY_BOUNDED_PREFERRED_CHUNK_SIZE,
    );

    // Shared state for coordinating iterations.
    let start_epoch = Arc::new(AtomicUsize::new(0));
    let done_cnt = Arc::new(AtomicUsize::new(0));
    let recv_cnt = Arc::new(AtomicUsize::new(0));

    // Spawn receiver.
    let receiver_handle = {
        let recv_cnt = recv_cnt.clone();
        thread::spawn(move || {
            while let Ok(_v) = rx.recv() {
                recv_cnt.fetch_add(1, Ordering::Relaxed);
            }
        })
    };

    // Spawn producers.
    let mut producer_handles = Vec::with_capacity(PRODUCERS);
    for producer_id in 0..PRODUCERS {
        let tx = tx.clone();
        let start_epoch = start_epoch.clone();
        let done_cnt = done_cnt.clone();
        producer_handles.push(thread::spawn(move || {
            let mut epoch = 0usize;
            loop {
                // Wait for next epoch.
                while start_epoch.load(Ordering::Acquire) == epoch {
                    thread::yield_now();
                }
                epoch = start_epoch.load(Ordering::Acquire);
                if epoch == usize::MAX {
                    break;
                }

                for i in 0..MSGS_PER_PRODUCER {
                    let v = (producer_id as u64) << 32 | (i as u64);
                    tx.try_send_accounted(v, BYTES_PER_MSG).unwrap();
                }
                done_cnt.fetch_add(1, Ordering::Release);
            }
        }));
    }

    // Each bencher iteration sends PRODUCERS * MSGS_PER_PRODUCER accounted
    // messages.
    let per_iter_msgs = PRODUCERS * MSGS_PER_PRODUCER;
    b.iter(|| {
        done_cnt.store(0, Ordering::Relaxed);
        let start_recv = recv_cnt.load(Ordering::Relaxed);

        // Start next epoch.
        let next_epoch = start_epoch.load(Ordering::Relaxed).wrapping_add(1);
        start_epoch.store(next_epoch, Ordering::Release);

        // Wait all producers finish.
        while done_cnt.load(Ordering::Acquire) < PRODUCERS {
            thread::yield_now();
        }

        // Wait receiver drains this batch.
        let target = start_recv + per_iter_msgs;
        while recv_cnt.load(Ordering::Acquire) < target {
            thread::yield_now();
        }
    });

    // Tell background threads to exit and close channel.
    start_epoch.store(usize::MAX, Ordering::Release);
    drop(tx);

    for h in producer_handles {
        h.join().unwrap();
    }
    receiver_handle.join().unwrap();
}

#[bench]
fn bench_util_loose_memory_unaccounted(b: &mut Bencher) {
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
}

#[bench]
fn bench_util_loose_memory_accounted_near_cap(b: &mut Bencher) {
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
}

#[bench]
fn bench_util_loose_memory_accounted_multi_producer_small_chunk(b: &mut Bencher) {
    const PRODUCERS: usize = 8;
    const MSGS_PER_PRODUCER: usize = 512;
    const BYTES_PER_MSG: usize = 64;
    const PREFERRED_CHUNK_SIZE: usize = BYTES_PER_MSG * 32;

    let cap_bytes = PRODUCERS * MSGS_PER_PRODUCER * BYTES_PER_MSG * 4;
    let (tx, rx) = mpsc::loose_memory_bounded::<u64>(cap_bytes, PREFERRED_CHUNK_SIZE);

    let start_epoch = Arc::new(AtomicUsize::new(0));
    let done_cnt = Arc::new(AtomicUsize::new(0));
    let recv_cnt = Arc::new(AtomicUsize::new(0));

    let receiver_handle = {
        let recv_cnt = recv_cnt.clone();
        thread::spawn(move || {
            while let Ok(_v) = rx.recv() {
                recv_cnt.fetch_add(1, Ordering::Relaxed);
            }
        })
    };

    let mut producer_handles = Vec::with_capacity(PRODUCERS);
    for producer_id in 0..PRODUCERS {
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

                for i in 0..MSGS_PER_PRODUCER {
                    let v = (producer_id as u64) << 32 | (i as u64);
                    tx.try_send_accounted(v, BYTES_PER_MSG).unwrap();
                }
                done_cnt.fetch_add(1, Ordering::Release);
            }
        }));
    }

    let per_iter_msgs = PRODUCERS * MSGS_PER_PRODUCER;
    b.iter(|| {
        done_cnt.store(0, Ordering::Relaxed);
        let start_recv = recv_cnt.load(Ordering::Relaxed);

        let next_epoch = start_epoch.load(Ordering::Relaxed).wrapping_add(1);
        start_epoch.store(next_epoch, Ordering::Release);

        while done_cnt.load(Ordering::Acquire) < PRODUCERS {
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

#[bench]
fn bench_crossbeam_channel(b: &mut Bencher) {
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
}

#[bench]
fn bench_receiver_stream_unbounded_batch(b: &mut Bencher) {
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
}

#[bench]
fn bench_receiver_stream_unbounded_nobatch(b: &mut Bencher) {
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
}
