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

use std::sync::{Arc, Mutex, atomic, atomic::AtomicUsize};

use async_channel;
use dashmap;

/// An asynchronous semaphore whose permit count can be resized at runtime.
///
/// Each permit has a distinct ID. Registered IDs represent the current
/// capacity, and a shared channel holds IDs available for acquisition.
/// Shrinking retires IDs without cancelling their holders. Retired permits may
/// therefore coexist with newly acquired permits until their holders drop them;
/// the new limit is not an immediate hard bound on all outstanding permits.
#[derive(Debug, Clone)]
pub struct ResizableSemaphore(Arc<ResizableSemaphoreInner>);

impl ResizableSemaphore {
    /// Creates a semaphore with `limit` available permits.
    ///
    /// A zero limit leaves acquisitions waiting until capacity is added.
    #[inline]
    pub fn new(limit: usize) -> Self {
        Self(Arc::new(ResizableSemaphoreInner::new(limit)))
    }

    /// Waits for a permit that releases its capacity when dropped, unless the
    /// permit has been retired by shrinking the semaphore.
    #[inline]
    pub async fn acquire(&self) -> SemaphorePermit {
        self.0.acquire().await
    }

    /// Attempts to acquire a permit without waiting for capacity.
    ///
    /// Returns `None` if no valid ID is available.
    #[inline]
    pub fn try_acquire(&self) -> Option<SemaphorePermit> {
        self.0.try_acquire()
    }

    /// Sets the registered permit count without waiting for existing holders.
    ///
    /// Shrinking first retires queued IDs, then other registered IDs if needed.
    /// Increasing the count makes additional permits available to waiters.
    #[inline]
    pub fn set_limit(&self, limit: usize) {
        self.0.set_limit(limit);
    }

    /// Returns the registered permit count, including available and acquired
    /// permits but excluding retired permits still held by callers.
    ///
    /// This read is not atomic with concurrent resizing.
    #[inline]
    pub fn limit(&self) -> usize {
        self.0.limit.load(atomic::Ordering::Relaxed)
    }
}

/// An owned permit that keeps the semaphore alive independently of its handle.
///
/// Dropping it returns its ID to the available queue if the ID is still
/// registered. A retired ID is discarded instead.
#[derive(Debug)]
pub struct SemaphorePermit {
    id: u64,
    inner: Arc<ResizableSemaphoreInner>,
}

static_assertions::assert_not_impl_any!(SemaphorePermit: Clone);

impl Drop for SemaphorePermit {
    fn drop(&mut self) {
        self.inner.release(self.id);
    }
}

#[derive(Debug)]
struct ResizableSemaphoreInner {
    #[cfg(test)]
    hooks: TestHooks,
    // Serializes changes to `all`; acquisition and release do not take this lock.
    resize_mutex: Mutex<()>,
    // Distinct IDs prevent late releases from reviving retired permits.
    seq: atomic::AtomicU64,
    // Registered IDs include both queued and acquired permits.
    all: dashmap::DashSet<u64>,
    // Cached registered capacity, updated after each successful resize.
    limit: AtomicUsize,
    // Both endpoints stay private, live together, and are never explicitly
    // closed. Neither can disappear during an operation, so Closed is
    // impossible. The unbounded queue cannot report Full either.
    rx: async_channel::Receiver<u64>,
    tx: async_channel::Sender<u64>,
}

impl ResizableSemaphoreInner {
    pub fn new(limit: usize) -> Self {
        let all = dashmap::DashSet::with_capacity(limit);
        let (tx, rx) = async_channel::unbounded();
        let seq = atomic::AtomicU64::new(0);
        for _ in 0..limit {
            let id = seq.fetch_add(1, atomic::Ordering::SeqCst) + 1;
            all.insert(id);
            // Full is impossible for an unbounded queue. Closed is impossible
            // while both endpoints are alive and have not yet been shared.
            let _ = tx.try_send(id);
        }

        Self {
            #[cfg(test)]
            hooks: TestHooks::default(),
            resize_mutex: Mutex::default(),
            seq,
            all,
            limit: AtomicUsize::new(limit),
            rx,
            tx,
        }
    }

    async fn acquire(self: &Arc<Self>) -> SemaphorePermit {
        loop {
            // RecvError requires a closed, drained channel. Both private
            // endpoints remain alive and are never explicitly closed, so
            // unwrap is safe. An empty queue waits instead of returning an error.
            let id = self.rx.recv().await.unwrap();

            #[cfg(test)]
            self.hooks.after_receive.pause();

            if !self.all.contains(&id) {
                // A release may enqueue an ID concurrently with its retirement.
                continue;
            }

            #[cfg(test)]
            self.hooks.after_validation.pause();

            return SemaphorePermit {
                id,
                inner: self.clone(),
            };
        }
    }

    fn try_acquire(self: &Arc<Self>) -> Option<SemaphorePermit> {
        loop {
            // Empty is expected when no queued ID is available. Closed cannot
            // occur while both private endpoints are alive and never closed.
            let Ok(id) = self.rx.try_recv() else {
                return None;
            };

            #[cfg(test)]
            self.hooks.after_receive.pause();

            if !self.all.contains(&id) {
                // A release may enqueue an ID concurrently with its retirement.
                continue;
            }

            #[cfg(test)]
            self.hooks.after_validation.pause();

            return Some(SemaphorePermit {
                id,
                inner: self.clone(),
            });
        }
    }

    fn release(self: &Arc<Self>, id: u64) {
        if self.all.contains(&id) {
            #[cfg(test)]
            self.hooks.before_release_send.pause();

            // Retirement may race this check; acquisition skips any stale ID.
            // Full is impossible for an unbounded queue. Closed is impossible
            // while both private endpoints are alive and never closed.
            let _ = self.tx.try_send(id);
        }
    }

    fn set_limit(self: &Arc<Self>, new: usize) {
        #[cfg(test)]
        self.hooks.before_resize_lock.pause();

        // Poisoning is possible only if a previous resize panicked while holding
        // the lock. Keep the entire Result alive: both Ok and PoisonError own a
        // lock guard, so ignoring poisoning still serializes resizes. This does
        // not recover any state left partially updated by that panic.
        let _lock = self.resize_mutex.lock();
        let mut current = self.all.len();
        #[cfg(test)]
        self.hooks.after_resize_read.pause();
        if current == new {
            return;
        }

        if new > current {
            for _ in 0..new - current {
                let id = self.seq.fetch_add(1, atomic::Ordering::Relaxed) + 1;
                self.all.insert(id);
                // Full is impossible for an unbounded queue. Closed is
                // impossible while both private endpoints are alive and never
                // explicitly closed.
                let _ = self.tx.try_send(id);
            }
            self.limit.store(new, atomic::Ordering::Relaxed);
            return;
        }

        while current > new {
            let id = match self.rx.try_recv() {
                // Prefer removing available IDs instead of retiring current holders.
                Ok(id) => id,
                // Empty is expected when all queued IDs have been consumed;
                // Closed is impossible while both private endpoints remain
                // alive and are never explicitly closed. Retire another ID;
                // its holder can finish, but dropping it cannot restore capacity.
                // The resize lock excludes other changes to `all`, and
                // all.len() == current > new, so the set is nonempty.
                // The fallback must find a registered ID, making unwrap safe.
                _ => self.any_id_from_all().unwrap(),
            };

            if self.all.remove(&id).is_some() {
                // The queue may contain retired IDs from a racing release. Only
                // removing a registered ID counts toward the requested shrink.
                current -= 1;
            }
        }
        self.limit.store(new, atomic::Ordering::Relaxed);
    }

    fn any_id_from_all(self: &Arc<Self>) -> Option<u64> {
        // Return only the copied ID so the iterator's shard lock is released
        // before the caller removes that ID from the set.
        self.all.iter().next().map(|e| *e.key())
    }
}

// One-shot, instance-local pauses preserve the actual operation order without
// adding hooks or synchronization to production builds.
#[cfg(test)]
#[derive(Debug, Default)]
struct TestHooks {
    after_receive: TestHook,
    after_validation: TestHook,
    before_release_send: TestHook,
    before_resize_lock: TestHook,
    after_resize_read: TestHook,
}

#[cfg(test)]
#[derive(Debug, Default)]
struct TestHook(Mutex<Option<TestPause>>);

#[cfg(test)]
#[derive(Debug)]
struct TestPause {
    entered: std::sync::mpsc::Sender<()>,
    resume: std::sync::mpsc::Receiver<()>,
}

#[cfg(test)]
const TEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

#[cfg(test)]
impl TestHook {
    fn pause(&self) {
        // Do not retain the hook lock while the test controls this operation.
        let pause = self.0.lock().unwrap().take();
        if let Some(pause) = pause {
            pause.entered.send(()).unwrap();
            pause.resume.recv_timeout(TEST_TIMEOUT).unwrap();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        future::Future,
        pin::Pin,
        sync::{TryLockError, mpsc},
        task::{Context, Poll},
        thread::{self, JoinHandle},
    };

    use futures::{
        executor::LocalPool,
        task::{ArcWake, LocalSpawnExt, noop_waker, waker_ref},
    };

    use super::*;

    #[derive(Default)]
    struct WakeCounter(AtomicUsize);

    impl ArcWake for WakeCounter {
        fn wake_by_ref(arc_self: &Arc<Self>) {
            arc_self.0.fetch_add(1, atomic::Ordering::Relaxed);
        }
    }

    impl WakeCounter {
        fn poll<F: Future>(self: &Arc<Self>, future: Pin<&mut F>) -> Poll<F::Output> {
            let waker = waker_ref(self);
            future.poll(&mut Context::from_waker(&waker))
        }

        fn was_woken(&self) -> bool {
            self.0.load(atomic::Ordering::Relaxed) > 0
        }
    }

    fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
        future.poll(&mut Context::from_waker(&noop_waker()))
    }

    fn expect_ready<T>(poll: Poll<T>) -> T {
        match poll {
            Poll::Ready(value) => value,
            Poll::Pending => panic!("expected the operation to be ready"),
        }
    }

    // Keep every returned permit alive while checking exhaustion.
    fn acquire_available(semaphore: &ResizableSemaphore, count: usize) -> Vec<SemaphorePermit> {
        let permits = (0..count)
            .map(|_| semaphore.try_acquire().expect("missing available permit"))
            .collect();
        assert!(semaphore.try_acquire().is_none(), "unexpected extra permit");
        permits
    }

    struct PauseControl {
        entered: mpsc::Receiver<()>,
        resume: mpsc::Sender<()>,
    }

    impl PauseControl {
        fn wait(&self) {
            self.entered.recv_timeout(TEST_TIMEOUT).unwrap();
        }

        fn resume(self) {
            self.resume.send(()).unwrap();
        }
    }

    impl TestHook {
        fn arm(&self) -> PauseControl {
            let (entered_tx, entered_rx) = mpsc::channel();
            let (resume_tx, resume_rx) = mpsc::channel();
            let previous = self.0.lock().unwrap().replace(TestPause {
                entered: entered_tx,
                resume: resume_rx,
            });
            assert!(previous.is_none(), "hook is already armed");
            PauseControl {
                entered: entered_rx,
                resume: resume_tx,
            }
        }
    }

    fn spawn_worker<T: Send + 'static>(
        operation: impl FnOnce() -> T + Send + 'static,
    ) -> (JoinHandle<T>, mpsc::Receiver<()>) {
        let (completed_tx, completed_rx) = mpsc::channel();
        let worker = thread::spawn(move || {
            let result = operation();
            completed_tx.send(()).unwrap();
            result
        });
        (worker, completed_rx)
    }

    fn join_worker<T>((worker, completed): (JoinHandle<T>, mpsc::Receiver<()>)) -> T {
        // Turn a deadlock into a bounded test failure instead of hanging the suite.
        completed.recv_timeout(TEST_TIMEOUT).unwrap();
        worker.join().unwrap()
    }

    // Produce a stale queued ID through the real release/shrink interleaving,
    // rather than injecting an ID directly into the channel.
    fn semaphore_with_retired_queued_id() -> ResizableSemaphore {
        let semaphore = ResizableSemaphore::new(1);
        assert_eq!(semaphore.limit(), 1);
        let permit = semaphore.try_acquire().unwrap();
        let pause = semaphore.0.hooks.before_release_send.arm();
        let release = spawn_worker(move || drop(permit));

        pause.wait();
        semaphore.set_limit(0);
        assert_eq!(semaphore.limit(), 0);
        pause.resume();
        join_worker(release);
        semaphore
    }

    #[test]
    fn test_exhaustion_and_release_wakes_waiter() {
        let semaphore = ResizableSemaphore::new(3);
        assert_eq!(semaphore.limit(), 3);
        let mut immediate = Box::pin(semaphore.acquire());
        let mut held = vec![expect_ready(poll_once(immediate.as_mut()))];
        held.extend(acquire_available(&semaphore, 2));
        assert_eq!(semaphore.limit(), 3);

        let wake = Arc::new(WakeCounter::default());
        let mut waiting = Box::pin(semaphore.acquire());
        assert!(wake.poll(waiting.as_mut()).is_pending());
        assert!(!wake.was_woken());
        drop(held.pop().unwrap());
        assert!(wake.was_woken());
        let acquired = expect_ready(wake.poll(waiting.as_mut()));
        assert!(semaphore.try_acquire().is_none());
        assert_eq!(semaphore.limit(), 3);

        drop((held, acquired));
        drop(acquire_available(&semaphore, 3));
        assert_eq!(semaphore.limit(), 3);
    }

    #[test]
    fn test_growth_from_zero_wakes_waiter() {
        let semaphore = ResizableSemaphore::new(0);
        assert_eq!(semaphore.limit(), 0);
        assert!(semaphore.try_acquire().is_none());
        let wake = Arc::new(WakeCounter::default());
        let mut waiting = Box::pin(semaphore.acquire());
        assert!(wake.poll(waiting.as_mut()).is_pending());

        semaphore.set_limit(0);
        assert_eq!(semaphore.limit(), 0);
        assert!(wake.poll(waiting.as_mut()).is_pending());
        semaphore.set_limit(3);
        assert_eq!(semaphore.limit(), 3);
        assert!(wake.was_woken());
        let acquired = expect_ready(wake.poll(waiting.as_mut()));
        let others = acquire_available(&semaphore, 2);
        assert_eq!(semaphore.limit(), 3);

        drop((acquired, others));
        drop(acquire_available(&semaphore, 3));
        assert_eq!(semaphore.limit(), 3);
    }

    #[test]
    fn test_growth_wakes_multiple_waiters() {
        let semaphore = ResizableSemaphore::new(0);
        assert_eq!(semaphore.limit(), 0);
        let mut pool = LocalPool::new();
        let (completed_tx, completed_rx) = mpsc::channel();
        for _ in 0..3 {
            let waiting = semaphore.clone();
            let completed = completed_tx.clone();
            pool.spawner()
                .spawn_local(async move {
                    completed.send(waiting.acquire().await).unwrap();
                })
                .unwrap();
        }

        // The executor polls waiting tasks again only when they are notified.
        // Polling every future manually would hide a missing wakeup.
        pool.run_until_stalled();
        assert!(matches!(
            completed_rx.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));
        semaphore.set_limit(2);
        assert_eq!(semaphore.limit(), 2);
        pool.run_until_stalled();
        let first = completed_rx.try_recv().unwrap();
        let second = completed_rx.try_recv().unwrap();
        assert!(matches!(
            completed_rx.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));
        assert!(semaphore.try_acquire().is_none());

        drop(first);
        pool.run_until_stalled();
        let third = completed_rx.try_recv().unwrap();
        assert!(semaphore.try_acquire().is_none());
        assert_eq!(semaphore.limit(), 2);
        drop((second, third));
        drop(acquire_available(&semaphore, 2));
        assert_eq!(semaphore.limit(), 2);
    }

    #[test]
    fn test_growth_adds_only_new_capacity() {
        let semaphore = ResizableSemaphore::new(2);
        assert_eq!(semaphore.limit(), 2);
        let held = acquire_available(&semaphore, 2);

        semaphore.set_limit(5);
        assert_eq!(semaphore.limit(), 5);
        let added = acquire_available(&semaphore, 3);
        drop(held);
        let returned = acquire_available(&semaphore, 2);
        assert_eq!(semaphore.limit(), 5);

        drop((added, returned));
        drop(acquire_available(&semaphore, 5));
        assert_eq!(semaphore.limit(), 5);
    }

    #[test]
    fn test_shrink_retires_available_permits_first() {
        let semaphore = ResizableSemaphore::new(3);
        assert_eq!(semaphore.limit(), 3);
        let held = semaphore.try_acquire().unwrap();

        semaphore.set_limit(1);
        assert_eq!(semaphore.limit(), 1);
        assert!(semaphore.try_acquire().is_none());
        drop(held);
        drop(acquire_available(&semaphore, 1));
        assert_eq!(semaphore.limit(), 1);
    }

    #[test]
    fn test_shrink_retires_both_available_and_held_permits() {
        let semaphore = ResizableSemaphore::new(4);
        assert_eq!(semaphore.limit(), 4);
        let held: Vec<_> = (0..3).map(|_| semaphore.try_acquire().unwrap()).collect();

        // One queued ID must be retired before falling back to a held ID.
        semaphore.set_limit(2);
        assert_eq!(semaphore.limit(), 2);
        assert!(semaphore.try_acquire().is_none());
        drop(held);
        drop(acquire_available(&semaphore, 2));
        assert_eq!(semaphore.limit(), 2);
    }

    #[test]
    fn test_shrink_retires_holders_without_waiting() {
        let semaphore = ResizableSemaphore::new(4);
        assert_eq!(semaphore.limit(), 4);
        let held = acquire_available(&semaphore, 4);

        let resizing = semaphore.clone();
        join_worker(spawn_worker(move || resizing.set_limit(2)));
        assert_eq!(semaphore.limit(), 2);
        assert!(semaphore.try_acquire().is_none());
        drop(held);
        let remaining = acquire_available(&semaphore, 2);
        assert_eq!(semaphore.limit(), 2);

        let resizing = semaphore.clone();
        join_worker(spawn_worker(move || resizing.set_limit(0)));
        assert_eq!(semaphore.limit(), 0);
        drop(remaining);
        assert!(semaphore.try_acquire().is_none());
        assert_eq!(semaphore.limit(), 0);
    }

    #[test]
    fn test_regrowth_does_not_revive_retired_holders() {
        let semaphore = ResizableSemaphore::new(2);
        assert_eq!(semaphore.limit(), 2);
        let old = acquire_available(&semaphore, 2);
        semaphore.set_limit(0);
        assert_eq!(semaphore.limit(), 0);

        // Retired holders may coexist with newly issued permits. Shrinking
        // does not impose an immediate hard bound on outstanding holders.
        semaphore.set_limit(1);
        assert_eq!(semaphore.limit(), 1);
        let current = semaphore.try_acquire().unwrap();
        drop(old);
        assert!(semaphore.try_acquire().is_none());
        assert_eq!(semaphore.limit(), 1);

        drop(current);
        drop(acquire_available(&semaphore, 1));
        assert_eq!(semaphore.limit(), 1);
    }

    #[test]
    fn test_unchanged_limit_does_not_replenish_permits() {
        let semaphore = ResizableSemaphore::new(2);
        assert_eq!(semaphore.limit(), 2);
        let first = semaphore.try_acquire().unwrap();
        semaphore.set_limit(2);
        assert_eq!(semaphore.limit(), 2);
        let second = semaphore.try_acquire().unwrap();

        semaphore.set_limit(2);
        assert_eq!(semaphore.limit(), 2);
        assert!(semaphore.try_acquire().is_none());
        drop(first);
        let returned = semaphore.try_acquire().unwrap();
        assert!(semaphore.try_acquire().is_none());

        drop((second, returned));
        drop(acquire_available(&semaphore, 2));
        assert_eq!(semaphore.limit(), 2);
    }

    #[test]
    fn test_cancelled_waiters_preserve_capacity() {
        for cancel_after_wake in [false, true] {
            let semaphore = ResizableSemaphore::new(0);
            assert_eq!(semaphore.limit(), 0);
            let wake = Arc::new(WakeCounter::default());
            let mut waiting = Box::pin(semaphore.acquire());
            assert!(wake.poll(waiting.as_mut()).is_pending());

            if cancel_after_wake {
                semaphore.set_limit(1);
                assert_eq!(semaphore.limit(), 1);
                assert!(wake.was_woken());
            }
            drop(waiting);
            if !cancel_after_wake {
                semaphore.set_limit(1);
            }
            assert_eq!(semaphore.limit(), 1);
            drop(acquire_available(&semaphore, 1));
            assert_eq!(semaphore.limit(), 1);
        }
    }

    #[test]
    fn test_cancelling_notified_waiter_wakes_another_waiter() {
        let semaphore = ResizableSemaphore::new(0);
        assert_eq!(semaphore.limit(), 0);
        let wakes = [
            Arc::new(WakeCounter::default()),
            Arc::new(WakeCounter::default()),
        ];
        let mut waiters = vec![Box::pin(semaphore.acquire()), Box::pin(semaphore.acquire())];
        for (wake, waiting) in wakes.iter().zip(&mut waiters) {
            assert!(wake.poll(waiting.as_mut()).is_pending());
        }

        semaphore.set_limit(1);
        assert_eq!(semaphore.limit(), 1);
        // Cancel a waiter that actually received a notification, without
        // assuming which waiter was chosen or requiring FIFO scheduling.
        let notified = wakes.iter().position(|wake| wake.was_woken()).unwrap();
        drop(waiters.remove(notified));
        let remaining_wake = &wakes[1 - notified];
        assert!(remaining_wake.was_woken());
        let permit = expect_ready(remaining_wake.poll(waiters[0].as_mut()));
        assert!(semaphore.try_acquire().is_none());
        assert_eq!(semaphore.limit(), 1);

        drop(permit);
        drop(acquire_available(&semaphore, 1));
        assert_eq!(semaphore.limit(), 1);
    }

    #[test]
    fn test_cloned_handles_share_capacity_and_limit() {
        let semaphore = ResizableSemaphore::new(2);
        let other = semaphore.clone();
        assert_eq!(semaphore.limit(), 2);
        assert_eq!(other.limit(), 2);
        let first = semaphore.try_acquire().unwrap();
        let second = other.try_acquire().unwrap();
        assert!(semaphore.try_acquire().is_none());
        assert!(other.try_acquire().is_none());

        other.set_limit(3);
        assert_eq!(semaphore.limit(), 3);
        assert_eq!(other.limit(), 3);
        let third = semaphore.try_acquire().unwrap();
        assert!(other.try_acquire().is_none());
        drop(first);
        let returned = other.try_acquire().unwrap();

        drop((second, third, returned));
        drop(acquire_available(&semaphore, 3));
        assert_eq!(semaphore.limit(), 3);
        assert_eq!(other.limit(), 3);
    }

    #[test]
    fn test_permit_outlives_all_handles() {
        let semaphore = ResizableSemaphore::new(1);
        let other = semaphore.clone();
        assert_eq!(semaphore.limit(), 1);
        assert_eq!(other.limit(), 1);
        let weak = Arc::downgrade(&semaphore.0);
        let permit = semaphore.try_acquire().unwrap();

        drop((semaphore, other));
        assert!(weak.upgrade().is_some());
        drop(permit);
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn test_acquisitions_skip_id_returned_after_retirement() {
        for use_async in [false, true] {
            let semaphore = semaphore_with_retired_queued_id();
            assert_eq!(semaphore.limit(), 0);
            if use_async {
                let mut waiting = Box::pin(semaphore.acquire());
                assert!(poll_once(waiting.as_mut()).is_pending());
                semaphore.set_limit(1);
                assert_eq!(semaphore.limit(), 1);
                let permit = expect_ready(poll_once(waiting.as_mut()));
                assert!(semaphore.try_acquire().is_none());
                drop(permit);
            } else {
                assert!(semaphore.try_acquire().is_none());
                semaphore.set_limit(1);
                assert_eq!(semaphore.limit(), 1);
            }
            drop(acquire_available(&semaphore, 1));
            assert_eq!(semaphore.limit(), 1);
        }
    }

    #[test]
    fn test_shrink_does_not_count_retired_queued_ids_as_capacity() {
        for target in [0, 1, 2] {
            let semaphore = semaphore_with_retired_queued_id();
            semaphore.set_limit(3);
            assert_eq!(semaphore.limit(), 3);
            semaphore.set_limit(target);
            assert_eq!(semaphore.limit(), target);
            drop(acquire_available(&semaphore, target));
            assert_eq!(semaphore.limit(), target);
        }
    }

    #[test]
    fn test_acquisitions_skip_id_retired_after_receive() {
        for use_async in [false, true] {
            let semaphore = ResizableSemaphore::new(1);
            assert_eq!(semaphore.limit(), 1);
            let pause = semaphore.0.hooks.after_receive.arm();
            let worker_semaphore = semaphore.clone();
            let acquire = spawn_worker(move || {
                if use_async {
                    let mut waiting = Box::pin(worker_semaphore.acquire());
                    match poll_once(waiting.as_mut()) {
                        Poll::Ready(permit) => Some(permit),
                        Poll::Pending => None,
                    }
                } else {
                    worker_semaphore.try_acquire()
                }
            });

            // The ID has left the queue but has not passed validation. Shrink
            // must retire it through the held-ID fallback instead.
            pause.wait();
            semaphore.set_limit(0);
            assert_eq!(semaphore.limit(), 0);
            pause.resume();
            assert!(join_worker(acquire).is_none());

            semaphore.set_limit(2);
            assert_eq!(semaphore.limit(), 2);
            drop(acquire_available(&semaphore, 2));
        }
    }

    #[test]
    fn test_acquisitions_return_permit_retired_after_validation() {
        for use_async in [false, true] {
            let semaphore = ResizableSemaphore::new(1);
            assert_eq!(semaphore.limit(), 1);
            let pause = semaphore.0.hooks.after_validation.arm();
            let worker_semaphore = semaphore.clone();
            let acquire = spawn_worker(move || {
                if use_async {
                    let mut acquiring = Box::pin(worker_semaphore.acquire());
                    expect_ready(poll_once(acquiring.as_mut()))
                } else {
                    worker_semaphore.try_acquire().unwrap()
                }
            });

            // Validation succeeded before retirement. Returning the old permit
            // remains valid even though the resize finishes before acquire does.
            pause.wait();
            semaphore.set_limit(0);
            assert_eq!(semaphore.limit(), 0);
            assert!(semaphore.try_acquire().is_none());
            pause.resume();
            let retired = join_worker(acquire);
            assert_eq!(semaphore.limit(), 0);
            assert!(semaphore.try_acquire().is_none());

            semaphore.set_limit(1);
            assert_eq!(semaphore.limit(), 1);
            let current = semaphore.try_acquire().unwrap();
            drop(retired);
            assert!(semaphore.try_acquire().is_none());
            assert_eq!(semaphore.limit(), 1);
            drop(current);
            drop(acquire_available(&semaphore, 1));
            assert_eq!(semaphore.limit(), 1);
        }
    }

    #[test]
    fn test_concurrent_resizes_use_capacity_from_previous_resize() {
        for (first_target, second_target) in [(6, 1), (0, 4), (2, 2)] {
            let semaphore = ResizableSemaphore::new(2);
            assert_eq!(semaphore.limit(), 2);
            let first_pause = semaphore.0.hooks.after_resize_read.arm();
            let first_semaphore = semaphore.clone();
            let first = spawn_worker(move || first_semaphore.set_limit(first_target));

            first_pause.wait();
            // The first resize has read its starting capacity and must still
            // own the mutex while the second resize attempts to enter.
            assert!(matches!(
                semaphore.0.resize_mutex.try_lock(),
                Err(TryLockError::WouldBlock)
            ));
            assert_eq!(semaphore.limit(), 2);

            let second_pause = semaphore.0.hooks.before_resize_lock.arm();
            let second_semaphore = semaphore.clone();
            let second = spawn_worker(move || second_semaphore.set_limit(second_target));
            second_pause.wait();
            second_pause.resume();
            first_pause.resume();

            join_worker(first);
            join_worker(second);
            assert_eq!(semaphore.limit(), second_target);
            drop(acquire_available(&semaphore, second_target));
            assert_eq!(semaphore.limit(), second_target);
        }
    }
}
