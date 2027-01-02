// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.
//! A module provides the implementation of receiver that supports async/await.

use std::{
    cell::Cell,
    marker::PhantomData,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use crossbeam::{
    channel::{RecvTimeoutError, SendError, TryRecvError},
    queue::{ArrayQueue, SegQueue},
};
use futures::{Stream, StreamExt, task::AtomicWaker};

use crate::future::block_on_timeout;

enum QueueType<T> {
    Unbounded(SegQueue<T>),
    Bounded(ArrayQueue<T>),
}

impl<T> QueueType<T> {
    fn len(&self) -> usize {
        match self {
            QueueType::Unbounded(q) => q.len(),
            QueueType::Bounded(q) => q.len(),
        }
    }

    fn bounded(cap: usize) -> QueueType<T> {
        QueueType::Bounded(ArrayQueue::new(cap))
    }

    fn unbounded() -> QueueType<T> {
        QueueType::Unbounded(SegQueue::new())
    }

    fn push_back(&self, t: T) -> Result<(), SendError<T>> {
        match self {
            QueueType::Unbounded(q) => {
                q.push(t);
                Ok(())
            }
            QueueType::Bounded(q) => q.push(t).map_err(SendError),
        }
    }

    fn pop_front(&self) -> Option<T> {
        match self {
            QueueType::Unbounded(q) => q.pop(),
            QueueType::Bounded(q) => q.pop(),
        }
    }
}

#[derive(Clone, Copy)]
pub enum WakePolicy {
    Immediately,
    TillReach(usize),
}

struct Queue<T> {
    queue: QueueType<T>,
    waker: AtomicWaker,
    // Logical channel state only. The last sender publishes closure before
    // waking the receiver, so both endpoints must retain ownership throughout
    // Drop, even when the other endpoint observes closure and exits immediately.
    liveness: AtomicUsize,
    policy: WakePolicy,
}

impl<T> Queue<T> {
    #[inline]
    fn wake(&self, policy: WakePolicy) {
        match policy {
            WakePolicy::Immediately => self.waker.wake(),
            WakePolicy::TillReach(n) => {
                if self.queue.len() < n {
                    return;
                }
                self.waker.wake();
            }
        }
    }
}

// Endpoint liveness only drives channel semantics. Allocation lifetime is
// owned separately by the endpoints' `Arc<Queue<T>>`.
const SENDER_COUNT_BASE: usize = 1 << 1;
const RECEIVER_COUNT_BASE: usize = 1;

/// A sender keeps the channel storage alive until its own Drop completes.
/// Queued messages that retain a sender for this same channel can form an
/// ownership cycle if the receiver exits without draining them.
pub struct Sender<T> {
    queue: Arc<Queue<T>>,
}

impl<T: Send> Sender<T> {
    /// Sends the message with predefined wake policy.
    #[inline]
    pub fn send(&self, t: T) -> Result<(), SendError<T>> {
        self.send_with(t, self.queue.policy)
    }

    /// Sends the message with the specified wake policy.
    #[inline]
    pub fn send_with(&self, t: T, policy: WakePolicy) -> Result<(), SendError<T>> {
        let queue = &self.queue;
        if queue.liveness.load(Ordering::Acquire) & RECEIVER_COUNT_BASE != 0 {
            let res = queue.queue.push_back(t);
            queue.wake(policy);
            return res;
        }
        Err(SendError(t))
    }
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        let queue = &self.queue;
        queue
            .liveness
            .fetch_add(SENDER_COUNT_BASE, Ordering::Relaxed);
        Self {
            queue: Arc::clone(&self.queue),
        }
    }
}

impl<T> Drop for Sender<T> {
    #[inline]
    fn drop(&mut self) {
        let queue = &self.queue;
        let previous = queue
            .liveness
            .fetch_sub(SENDER_COUNT_BASE, Ordering::Release);
        if previous == SENDER_COUNT_BASE | RECEIVER_COUNT_BASE {
            // The last sender is dropped, we need to wake up the receiver.
            queue.waker.wake();
        }
    }
}

pub struct Receiver<T> {
    queue: Arc<Queue<T>>,
    // Preserve the previous `Send` but not `Sync` behavior.
    _not_sync: PhantomData<Cell<()>>,
    #[cfg(test)]
    after_empty: Option<Box<dyn FnOnce() + Send + Sync>>,
}

impl<T: Send> Stream for Receiver<T> {
    type Item = T;

    #[inline]
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let queue = &self.queue;
        if let Some(t) = queue.queue.pop_front() {
            return Poll::Ready(Some(t));
        }
        queue.waker.register(cx.waker());
        // Recheck after registration, sharing the final-sender race with try_recv.
        match self.get_mut().try_recv() {
            Ok(item) => Poll::Ready(Some(item)),
            Err(TryRecvError::Empty) => Poll::Pending,
            Err(TryRecvError::Disconnected) => Poll::Ready(None),
        }
    }
}

impl<T: Send> Receiver<T> {
    #[inline]
    pub fn try_recv(&mut self) -> Result<T, TryRecvError> {
        let queue = &self.queue;
        if let Some(t) = queue.queue.pop_front() {
            return Ok(t);
        }
        #[cfg(test)]
        if let Some(after_empty) = self.after_empty.take() {
            after_empty();
        }
        if queue.liveness.load(Ordering::Acquire) & !RECEIVER_COUNT_BASE != 0 {
            return Err(TryRecvError::Empty);
        }
        // The last sender can enqueue and close between the empty pop and
        // the acquire load. Only a pop after observing closure proves EOF.
        queue.queue.pop_front().ok_or(TryRecvError::Disconnected)
    }

    pub fn recv_timeout(&mut self, dur: Duration) -> Result<T, RecvTimeoutError> {
        let fut = self.next();
        match block_on_timeout(fut, dur) {
            Ok(Some(v)) => Ok(v),
            Ok(None) => Err(RecvTimeoutError::Disconnected),
            Err(_) => Err(RecvTimeoutError::Timeout),
        }
    }
}

impl<T> Drop for Receiver<T> {
    #[inline]
    fn drop(&mut self) {
        let queue = &self.queue;
        queue
            .liveness
            .fetch_sub(RECEIVER_COUNT_BASE, Ordering::Release);
    }
}

#[inline]
pub fn unbounded<T>(policy: WakePolicy) -> (Sender<T>, Receiver<T>) {
    with_queue(QueueType::unbounded(), policy)
}

#[inline]
pub fn bounded<T>(cap: usize, policy: WakePolicy) -> (Sender<T>, Receiver<T>) {
    with_queue(QueueType::bounded(cap), policy)
}

fn with_queue<T>(queue: QueueType<T>, policy: WakePolicy) -> (Sender<T>, Receiver<T>) {
    let queue = Arc::new(Queue {
        queue,
        waker: AtomicWaker::new(),
        liveness: AtomicUsize::new(SENDER_COUNT_BASE | RECEIVER_COUNT_BASE),
        policy,
    });
    (
        Sender {
            queue: Arc::clone(&queue),
        },
        Receiver {
            queue,
            _not_sync: PhantomData,
            #[cfg(test)]
            after_empty: None,
        },
    )
}

/// `BatchReceiver` is a `futures::Stream`, which returns a batched type.
pub struct BatchReceiver<T, E, I, C> {
    rx: Receiver<T>,
    max_batch_size: usize,
    initializer: I,
    collector: C,
    // An item rejected by the collector is immediately made into the next
    // batch. Drain it before polling the receiver for another first item.
    pending: Option<E>,
}

impl<T, E, I, C> BatchReceiver<T, E, I, C> {
    /// Creates a new `BatchReceiver` with given `initializer` and `collector`.
    /// `initializer` creates a batch containing its first item. `collector`
    /// returns `None` after adding an item, or returns the unhandled item
    /// without changing the batch. That item initializes the next batch.
    /// Initialization happens immediately when the item is rejected; the batch
    /// is retained until the next poll, including if the channel then closes.
    /// Each batch contains at most `max_batch_size` items. A value of zero
    /// still produces singleton batches, as does a value of one.
    pub fn new(rx: Receiver<T>, max_batch_size: usize, initializer: I, collector: C) -> Self
    where
        I: Fn(T) -> E,
        C: FnMut(&mut E, T) -> Option<T>,
    {
        BatchReceiver {
            rx,
            max_batch_size,
            initializer,
            collector,
            pending: None,
        }
    }
}

impl<T, E, I, C> Stream for BatchReceiver<T, E, I, C>
where
    T: Send + Unpin,
    E: Unpin,
    I: Fn(T) -> E + Unpin,
    C: FnMut(&mut E, T) -> Option<T> + Unpin,
{
    type Item = E;

    #[inline]
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let ctx = self.get_mut();
        let mut collector = match ctx.pending.take() {
            Some(c) => c,
            None => match ctx.rx.poll_next_unpin(cx) {
                Poll::Ready(Some(m)) => (ctx.initializer)(m),
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Pending => return Poll::Pending,
            },
        };

        for _ in 1..ctx.max_batch_size {
            if let Poll::Ready(Some(m)) = ctx.rx.poll_next_unpin(cx) {
                if let Some(unhandled) = (ctx.collector)(&mut collector, m) {
                    ctx.pending.replace((ctx.initializer)(unhandled));
                    break;
                }
            } else {
                break;
            }
        }
        Poll::Ready(Some(collector))
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, AtomicUsize},
            mpsc,
        },
        thread, time,
    };

    use futures::{
        future::{self, BoxFuture, FutureExt},
        stream::{self, StreamExt},
        task::{self, ArcWake, Poll},
    };
    use tokio::runtime::{Builder, Runtime};

    use super::*;

    #[test]
    fn test_last_send_between_empty_and_close_is_drained() {
        for bounded_queue in [false, true] {
            let race = || {
                let (tx, mut rx) = if bounded_queue {
                    bounded(1, WakePolicy::Immediately)
                } else {
                    unbounded(WakePolicy::Immediately)
                };
                // Force the final successful send and drop in the exact gap.
                rx.after_empty = Some(Box::new(move || {
                    tx.send(42).unwrap();
                    drop(tx);
                }));
                rx
            };
            let mut cx = Context::from_waker(task::noop_waker_ref());
            let mut rx = race();
            assert_eq!(rx.try_recv(), Ok(42));
            assert_eq!(rx.try_recv(), Err(TryRecvError::Disconnected));
            let mut rx = race();
            assert_eq!(rx.poll_next_unpin(&mut cx), Poll::Ready(Some(42)));
            assert_eq!(rx.poll_next_unpin(&mut cx), Poll::Ready(None));
            let mut batch = BatchReceiver::new(
                race(),
                2,
                |i| vec![i],
                |v, i| {
                    v.push(i);
                    None
                },
            );
            assert_eq!(batch.poll_next_unpin(&mut cx), Poll::Ready(Some(vec![42])));
            assert_eq!(batch.poll_next_unpin(&mut cx), Poll::Ready(None));
        }
    }

    fn spawn_and_wait<S: Stream + Send + 'static>(
        rx_builder: impl FnOnce() -> S,
    ) -> (Runtime, Arc<AtomicUsize>) {
        let msg_counter = Arc::new(AtomicUsize::new(0));
        let msg_counter1 = msg_counter.clone();
        let pool = Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap();
        let (nty, polled) = mpsc::sync_channel(1);
        _ = pool.spawn(
            stream::select(
                rx_builder(),
                stream::poll_fn(move |_| -> Poll<Option<S::Item>> {
                    nty.send(()).unwrap();
                    Poll::Ready(None)
                }),
            )
            .for_each(move |_| {
                msg_counter1.fetch_add(1, Ordering::AcqRel);
                future::ready(())
            }),
        );

        // Wait until the receiver has been polled in the spawned thread.
        polled.recv().unwrap();
        (pool, msg_counter)
    }

    #[test]
    fn test_till_reach_wake() {
        let (tx, rx) = unbounded::<u64>(WakePolicy::TillReach(4));

        let (_pool, msg_counter) = spawn_and_wait(move || rx);

        // Receiver should not be woken up until its length reach specified value.
        for _ in 0..3 {
            tx.send(0).unwrap();
        }
        thread::sleep(time::Duration::from_millis(10));
        assert_eq!(msg_counter.load(Ordering::Acquire), 0);

        tx.send(0).unwrap();
        thread::sleep(time::Duration::from_millis(10));
        assert_eq!(msg_counter.load(Ordering::Acquire), 4);

        // Should start new batch.
        tx.send(0).unwrap();
        thread::sleep(time::Duration::from_millis(10));
        assert_eq!(msg_counter.load(Ordering::Acquire), 4);

        let tx1 = tx.clone();
        drop(tx);
        thread::sleep(time::Duration::from_millis(10));
        assert_eq!(msg_counter.load(Ordering::Acquire), 4);
        // If all senders are dropped, receiver should be woken up.
        drop(tx1);
        thread::sleep(time::Duration::from_millis(10));
        assert_eq!(msg_counter.load(Ordering::Acquire), 5);
    }

    #[test]
    fn test_immediately_wake() {
        let (tx, rx) = unbounded::<u64>(WakePolicy::Immediately);

        let (_pool, msg_counter) = spawn_and_wait(move || rx);

        // Receiver should be woken up immediately.
        for _ in 0..3 {
            tx.send(0).unwrap();
        }
        thread::sleep(time::Duration::from_millis(10));
        assert_eq!(msg_counter.load(Ordering::Acquire), 3);

        tx.send(0).unwrap();
        thread::sleep(time::Duration::from_millis(10));
        assert_eq!(msg_counter.load(Ordering::Acquire), 4);
    }

    #[test]
    fn test_batch_receiver() {
        let (tx, rx) = unbounded::<u64>(WakePolicy::TillReach(4));

        let len = Arc::new(AtomicUsize::new(0));
        let l = len.clone();
        let rx = BatchReceiver::new(
            rx,
            8,
            |v| {
                let mut vec = Vec::with_capacity(4);
                vec.push(v);
                vec
            },
            |vec, v| {
                vec.push(v);
                None
            },
        );
        let (_pool, msg_counter) = spawn_and_wait(move || {
            stream::unfold((rx, l), |(mut rx, l)| async move {
                rx.next().await.map(|i| {
                    l.fetch_add(i.len(), Ordering::SeqCst);
                    (i, (rx, l))
                })
            })
        });

        tx.send(0).unwrap();
        thread::sleep(time::Duration::from_millis(10));
        assert_eq!(msg_counter.load(Ordering::SeqCst), 0);

        // Auto notify with more messages.
        for _ in 0..16 {
            tx.send(0).unwrap();
        }
        thread::sleep(time::Duration::from_millis(10));
        let batch_count = msg_counter.load(Ordering::SeqCst);
        assert!(batch_count < 17, "{}", batch_count);
        assert_eq!(len.load(Ordering::SeqCst), 17);
    }

    fn poll_stream_once<S: Stream + Unpin>(stream: &mut S) -> Poll<Option<S::Item>> {
        let waker = task::noop_waker();
        stream.poll_next_unpin(&mut Context::from_waker(&waker))
    }

    #[test]
    fn test_batch_receiver_count_limit_preserves_order() {
        let values: Vec<u64> = (0..7).collect();
        for max_batch_size in [0, 1, 2, 3, 8] {
            let (tx, rx) = unbounded(WakePolicy::Immediately);
            for &value in &values {
                tx.send(value).unwrap();
            }
            drop(tx);
            let mut batches = BatchReceiver::new(
                rx,
                max_batch_size,
                |value| vec![value],
                |batch: &mut Vec<u64>, value| {
                    batch.push(value);
                    None
                },
            );

            for expected in values.chunks(max_batch_size.max(1)) {
                assert_eq!(
                    poll_stream_once(&mut batches),
                    Poll::Ready(Some(expected.to_vec()))
                );
            }
            assert_eq!(poll_stream_once(&mut batches), Poll::Ready(None));
            assert_eq!(poll_stream_once(&mut batches), Poll::Ready(None));
        }
    }

    #[test]
    fn test_batch_receiver_rejected_item_starts_next_batch() {
        let (tx, rx) = unbounded(WakePolicy::Immediately);
        for value in [4, 5, 100, 3, 6] {
            tx.send(value).unwrap();
        }
        drop(tx);
        let mut batches = BatchReceiver::new(
            rx,
            8,
            |value| vec![value],
            |batch: &mut Vec<u64>, value| {
                if batch.iter().sum::<u64>() + value > 10 {
                    Some(value)
                } else {
                    batch.push(value);
                    None
                }
            },
        );

        for expected in [vec![4, 5], vec![100], vec![3, 6]] {
            assert_eq!(poll_stream_once(&mut batches), Poll::Ready(Some(expected)));
        }
        assert_eq!(poll_stream_once(&mut batches), Poll::Ready(None));
    }

    #[test]
    fn test_batch_receiver_pending_item_counts_toward_batch_limit() {
        let (tx, rx) = unbounded(WakePolicy::Immediately);
        for value in 0..8 {
            tx.send(value).unwrap();
        }
        drop(tx);
        let mut batches = BatchReceiver::new(
            rx,
            3,
            |value| vec![value],
            |batch: &mut Vec<u64>, value| {
                if batch[0] == 0 {
                    Some(value)
                } else {
                    batch.push(value);
                    None
                }
            },
        );

        for expected in [vec![0], vec![1, 2, 3], vec![4, 5, 6], vec![7]] {
            assert_eq!(poll_stream_once(&mut batches), Poll::Ready(Some(expected)));
        }
        assert_eq!(poll_stream_once(&mut batches), Poll::Ready(None));
    }

    #[test]
    fn test_batch_receiver_always_rejecting_collector_makes_progress() {
        let (tx, rx) = unbounded(WakePolicy::Immediately);
        for value in 0..5 {
            tx.send(value).unwrap();
        }
        drop(tx);
        let initialized = Arc::new(AtomicUsize::new(0));
        let init_count = initialized.clone();
        let mut collector_calls = 0;
        let mut batches = BatchReceiver::new(
            rx,
            8,
            move |value| {
                init_count.fetch_add(1, Ordering::Relaxed);
                vec![value]
            },
            |_: &mut Vec<u64>, value| {
                collector_calls += 1;
                Some(value)
            },
        );

        for value in 0..5 {
            assert_eq!(
                poll_stream_once(&mut batches),
                Poll::Ready(Some(vec![value]))
            );
        }
        assert_eq!(poll_stream_once(&mut batches), Poll::Ready(None));
        assert_eq!(initialized.load(Ordering::Relaxed), 5);
        drop(batches);
        assert_eq!(collector_calls, 4);
    }

    #[test]
    fn test_batch_receiver_flushes_pending_batch_without_new_input() {
        let (tx, rx) = unbounded(WakePolicy::Immediately);
        tx.send(1u64).unwrap();
        tx.send(2).unwrap();
        let mut batches = BatchReceiver::new(
            rx,
            8,
            |value| vec![value],
            |_: &mut Vec<u64>, value| Some(value),
        );

        assert_eq!(poll_stream_once(&mut batches), Poll::Ready(Some(vec![1])));
        // The sender remains alive and its queue is empty. The retained batch
        // must still be emitted instead of waiting for another channel item.
        assert_eq!(poll_stream_once(&mut batches), Poll::Ready(Some(vec![2])));
        assert_eq!(poll_stream_once(&mut batches), Poll::Pending);
        drop(tx);
        assert_eq!(poll_stream_once(&mut batches), Poll::Ready(None));
    }

    #[test]
    fn test_batch_receiver_wakes_on_input_and_sender_close() {
        struct WakeFlag(AtomicBool);

        impl ArcWake for WakeFlag {
            fn wake_by_ref(arc_self: &Arc<Self>) {
                arc_self.0.store(true, Ordering::Relaxed);
            }
        }

        let (tx, rx) = unbounded(WakePolicy::Immediately);
        let mut batches = BatchReceiver::new(
            rx,
            8,
            |value| vec![value],
            |batch: &mut Vec<u64>, value| {
                batch.push(value);
                None
            },
        );
        let wake = Arc::new(WakeFlag(AtomicBool::new(false)));
        let waker = task::waker_ref(&wake);
        let mut cx = Context::from_waker(&waker);

        assert_eq!(batches.poll_next_unpin(&mut cx), Poll::Pending);
        tx.send(7).unwrap();
        assert!(wake.0.swap(false, Ordering::Relaxed));
        assert_eq!(batches.poll_next_unpin(&mut cx), Poll::Ready(Some(vec![7])));
        assert_eq!(batches.poll_next_unpin(&mut cx), Poll::Pending);
        drop(tx);
        assert!(wake.0.load(Ordering::Relaxed));
        assert_eq!(batches.poll_next_unpin(&mut cx), Poll::Ready(None));
    }

    #[test]
    fn test_batch_receiver_drop_releases_pending_and_queued_items_once() {
        #[derive(Debug)]
        struct Item {
            id: usize,
            dropped: Arc<Mutex<Vec<usize>>>,
        }

        impl Drop for Item {
            fn drop(&mut self) {
                self.dropped.lock().unwrap().push(self.id);
            }
        }

        let dropped = Arc::new(Mutex::new(Vec::new()));
        let (tx, rx) = unbounded(WakePolicy::Immediately);
        for id in 0..4 {
            tx.send(Item {
                id,
                dropped: dropped.clone(),
            })
            .unwrap();
        }
        let mut batches = BatchReceiver::new(
            rx,
            8,
            |item| vec![item],
            |_: &mut Vec<Item>, item| Some(item),
        );
        let first = match poll_stream_once(&mut batches) {
            Poll::Ready(Some(first)) => first,
            _ => panic!("expected the first batch"),
        };
        assert_eq!(first[0].id, 0);
        drop(first);
        assert_eq!(*dropped.lock().unwrap(), vec![0]);

        drop(batches);
        assert_eq!(*dropped.lock().unwrap(), vec![0, 1]);
        // The underlying channel keeps queued items until both endpoints drop.
        drop(tx);
        let mut items = dropped.lock().unwrap().clone();
        items.sort_unstable();
        assert_eq!(items, vec![0, 1, 2, 3]);
    }

    #[test]
    fn test_batch_receiver_empty_closed_channel_does_not_initialize() {
        let (tx, rx) = unbounded::<u64>(WakePolicy::Immediately);
        drop(tx);
        let mut batches = BatchReceiver::new(
            rx,
            8,
            |_| -> Vec<u64> { panic!("empty channel must not initialize a batch") },
            |_: &mut Vec<u64>, _| -> Option<u64> {
                panic!("empty channel must not collect an item")
            },
        );
        assert_eq!(poll_stream_once(&mut batches), Poll::Ready(None));
        assert_eq!(poll_stream_once(&mut batches), Poll::Ready(None));
    }

    #[test]
    fn test_switch_between_sender_and_receiver() {
        let (tx, mut rx) = unbounded::<i32>(WakePolicy::TillReach(4));
        let future = async move { rx.next().await };
        let task = Task {
            future: Arc::new(Mutex::new(Some(future.boxed()))),
        };
        // Receiver has not received any messages, so the future is not be finished
        // in this tick.
        task.tick();
        assert!(task.future.lock().unwrap().is_some());
        // After sender is dropped, the task will be waked and then it tick self
        // again to advance the progress.
        drop(tx);
        assert!(task.future.lock().unwrap().is_none());
    }

    #[derive(Clone)]
    struct Task {
        future: Arc<Mutex<Option<BoxFuture<'static, Option<i32>>>>>,
    }

    impl Task {
        fn tick(&self) {
            let task = Arc::new(self.clone());
            let mut future_slot = self.future.lock().unwrap();
            if let Some(mut future) = future_slot.take() {
                let waker = task::waker_ref(&task);
                let cx = &mut Context::from_waker(&waker);
                match future.as_mut().poll(cx) {
                    Poll::Pending => {
                        *future_slot = Some(future);
                    }
                    Poll::Ready(None) => {}
                    _ => unimplemented!(),
                }
            }
        }
    }

    impl ArcWake for Task {
        fn wake_by_ref(arc_self: &Arc<Self>) {
            arc_self.tick();
        }
    }

    #[derive(Default)]
    struct SetOnDrop(Arc<AtomicBool>);

    impl Drop for SetOnDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    #[test]
    fn test_last_sender_keeps_queue_alive_while_waking_receiver() {
        struct DropReceiver {
            receiver: Mutex<Option<Receiver<SetOnDrop>>>,
            dropped: Arc<AtomicBool>,
        }

        impl ArcWake for DropReceiver {
            fn wake_by_ref(this: &Arc<Self>) {
                // The receiver can finish before the sender returns from wake.
                drop(this.receiver.lock().unwrap().take().unwrap());
                assert!(!this.dropped.load(Ordering::Acquire));
            }
        }

        let (tx, mut rx) = bounded(1, WakePolicy::TillReach(2));
        let task = Arc::new(DropReceiver {
            receiver: Mutex::new(None),
            dropped: Arc::default(),
        });
        let waker = task::waker_ref(&task);
        let mut cx = Context::from_waker(&waker);
        assert!(rx.poll_next_unpin(&mut cx).is_pending());
        *task.receiver.lock().unwrap() = Some(rx);
        // Leave an item in the queue to observe its lifetime. Only closing the
        // channel wakes the task.
        tx.send(SetOnDrop(task.dropped.clone())).unwrap();
        drop(tx);
        assert!(task.dropped.load(Ordering::Acquire));
    }

    #[test]
    fn test_drop() {
        let dropped = Arc::new(AtomicBool::new(false));
        let (tx, rx) = super::unbounded(WakePolicy::Immediately);
        tx.send(SetOnDrop(dropped.clone())).unwrap();
        drop(tx);
        assert!(!dropped.load(Ordering::SeqCst));

        drop(rx);
        assert!(dropped.load(Ordering::SeqCst));

        let dropped = Arc::new(AtomicBool::new(false));
        let (tx, rx) = super::unbounded(WakePolicy::Immediately);
        tx.send(SetOnDrop(dropped.clone())).unwrap();
        drop(rx);
        assert!(!dropped.load(Ordering::SeqCst));

        tx.send(SetOnDrop::default()).unwrap_err();
        let tx1 = tx.clone();
        drop(tx);
        assert!(!dropped.load(Ordering::SeqCst));

        tx1.send(SetOnDrop::default()).unwrap_err();
        drop(tx1);
        assert!(dropped.load(Ordering::SeqCst));
    }

    #[test]
    fn test_concurrent_endpoint_drop() {
        for _ in 0..100 {
            let dropped = Arc::new(AtomicBool::new(false));
            let (tx, rx) = super::unbounded(WakePolicy::Immediately);
            tx.send(SetOnDrop(dropped.clone())).unwrap();

            thread::scope(|scope| {
                scope.spawn(move || drop(tx));
                scope.spawn(move || drop(rx));
            });

            assert!(dropped.load(Ordering::SeqCst));
        }
    }

    struct ReentrantReceiverWaker {
        receiver: Mutex<Option<Receiver<SetOnDrop>>>,
        dropped: Arc<AtomicBool>,
    }

    impl ArcWake for ReentrantReceiverWaker {
        fn wake_by_ref(arc_self: &Arc<Self>) {
            let receiver = arc_self
                .receiver
                .lock()
                .unwrap()
                .take()
                .expect("receiver already dropped");
            drop(receiver);
            assert!(
                !arc_self.dropped.load(Ordering::SeqCst),
                "payload must stay alive while the last Sender is still in drop"
            );
        }
    }

    // Poll once to register a synchronous waker, queue one item under a wake
    // threshold that does not fire, then drop the last sender. The wake
    // callback drops the receiver; the queued payload must survive until
    // drop(tx) returns.
    fn assert_reentrant_drop_keeps_payload_alive(tx: Sender<SetOnDrop>, rx: Receiver<SetOnDrop>) {
        let dropped = Arc::new(AtomicBool::new(false));
        let receiver_waker = Arc::new(ReentrantReceiverWaker {
            receiver: Mutex::new(Some(rx)),
            dropped: Arc::clone(&dropped),
        });
        {
            let waker = task::waker_ref(&receiver_waker);
            let mut cx = Context::from_waker(&waker);
            let mut receiver = receiver_waker.receiver.lock().unwrap();
            let receiver = receiver.as_mut().unwrap();
            assert!(receiver.poll_next_unpin(&mut cx).is_pending());
        }

        tx.send(SetOnDrop(Arc::clone(&dropped))).unwrap();
        assert!(receiver_waker.receiver.lock().unwrap().is_some());
        drop(tx);
        assert!(dropped.load(Ordering::SeqCst));
        assert!(receiver_waker.receiver.lock().unwrap().is_none());
    }

    #[test]
    fn test_sender_wake_keeps_payload_alive_until_drop_returns() {
        let (tx, rx) = super::unbounded::<SetOnDrop>(WakePolicy::TillReach(2));
        assert_reentrant_drop_keeps_payload_alive(tx, rx);

        let (tx, rx) = super::bounded::<SetOnDrop>(4, WakePolicy::TillReach(2));
        assert_reentrant_drop_keeps_payload_alive(tx, rx);
    }

    #[test]
    fn test_bounded() {
        let (tx, mut rx) = super::bounded(1, WakePolicy::Immediately);
        tx.send(1).unwrap();
        tx.send(2).unwrap_err();
        assert_eq!(rx.try_recv().unwrap(), 1);
        rx.try_recv().unwrap_err();
    }
}
