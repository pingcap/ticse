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

//! Decides which tasks of a pool run next when the pool has no threads of its
//! own.
//!
//! Such tasks run on threads that belong to another scheduler, which knows
//! nothing about keyspaces and would let the one with the most tasks take the
//! most time. So a task that has something to do needs a turn before the other
//! scheduler hears of it, and keeps the turn until its poll ends. There are
//! only as many turns as the pool would have threads, so few tasks are in the
//! other scheduler's queues at a time, and other work there doesn't wait for
//! all of them. While a turn is free, taking it costs a counter. Otherwise the
//! task waits in the queue that the pool's threads would pop from, with the
//! same fairness, levels and CPU admission.
//!
//! Schedulers like to run a task that was woken by the one before it ahead of
//! all others. If turns went from task to task that way, other work would wait
//! for several of them. So a task that gets the turn of another first lets the
//! rest of its thread's queue run.

use std::{
    cell::Cell,
    future::Future,
    mem,
    pin::Pin,
    ptr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering, fence},
    },
    task::{Context, Poll, Wake, Waker},
    time::{Duration, Instant},
};

use collections::HashMap;
use futures::{compat::Future01CompatExt, future::BoxFuture, task::AtomicWaker};
use parking_lot::Mutex;
use pin_project::{pin_project, pinned_drop};
use yatp::queue::multilevel::{self, LEVEL_NUM, TaskLevelManager};

use super::{
    KeyspaceFairnessLedger, KeyspaceMetricsKeyResolver, KeyspaceQueuePolicy, PoppedSlice,
    QueuedSlice, SliceDispatch, TaskMetadata, YatpDispatchContext, YatpKeyspaceFairQueue,
    install_fair_cpu_permit, maybe_fair_cpu_guard,
};
use crate::timer::GLOBAL_TIMER_HANDLE;

/// After this time a poll is asked to give up the thread, whatever the settings
/// of its pool say. It does so at its next check. Until then, every other task
/// on these threads can have to wait at each of its steps.
const MAX_SLICE: Duration = Duration::from_micros(300);

type Spawner = Arc<dyn Fn(BoxFuture<'static, ()>) + Send + Sync>;

pub struct Turns {
    /// Turns that nobody has.
    free: AtomicUsize,
    /// Whether keyspaces share the turns fairly. Tasks then always go through
    /// the queue, which counts and describes every dispatch.
    fair: bool,
    queue: YatpKeyspaceFairQueue<Waiter>,
    level_time: [Duration; LEVEL_NUM - 1],
    running_times: Mutex<RunningTimes>,
    /// Whether a timer will look at the queue again.
    timer: AtomicBool,
    spawn: Spawner,
}

impl Turns {
    /// Creates turns for as many tasks at a time as `count`. They follow the
    /// settings of `like`, or a single queue with levels without it. `spawn`
    /// starts a task on any thread.
    pub fn new(count: usize, like: Option<&YatpKeyspaceFairQueue>, spawn: Spawner) -> Arc<Self> {
        let queue = match like {
            Some(queue) => queue.new_alike(),
            None => YatpKeyspaceFairQueue::new("", None, None, KeyspaceQueuePolicy::Multilevel, 0),
        };
        Arc::new(Self {
            free: AtomicUsize::new(count),
            fair: like.is_some(),
            queue,
            level_time: multilevel::Config::default().get_level_time_threshold(),
            running_times: Mutex::default(),
            timer: AtomicBool::new(false),
            spawn,
        })
    }

    /// See [`YatpKeyspaceFairQueue::group_count`].
    pub fn group_count(&self) -> usize {
        self.queue.group_count()
    }

    pub fn fairness_ledger(&self) -> Arc<dyn KeyspaceFairnessLedger> {
        self.queue.get_fairness_ledger()
    }

    pub fn metrics_key_resolver(&self) -> KeyspaceMetricsKeyResolver {
        self.queue.get_metrics_key_resolver()
    }

    /// Starts a task that needs a turn for each poll. Tasks with the same
    /// `task_id` share a level, which falls as their polls add up, unless it is
    /// fixed.
    pub fn spawn(
        self: &Arc<Self>,
        metadata: TaskMetadata,
        task_id: u64,
        fixed_level: Option<u8>,
        future: impl Future<Output = ()> + Send + 'static,
    ) {
        let slot = Arc::new(Slot {
            turns: self.clone(),
            metadata,
            task_id,
            fixed_level,
            state: AtomicU8::new(READY),
            ran: Mutex::new(Ran::Alone(Duration::ZERO)),
            grant: Mutex::default(),
            behind: AtomicBool::new(false),
            unborn: Mutex::default(),
            task: AtomicWaker::new(),
        });
        let task = InTurns {
            future,
            waker: slot.clone().into(),
            slot: slot.clone(),
            holds: None,
        };
        *slot.unborn.lock() = Some(Box::pin(task));
        slot.ask();
    }

    fn take_free(&self) -> bool {
        let mut free = self.free.load(Ordering::Relaxed);
        while free > 0 {
            match self.free.compare_exchange_weak(
                free,
                free - 1,
                Ordering::SeqCst,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(now) => free = now,
            }
        }
        false
    }

    /// Takes a turn at once if nobody waits for one.
    fn take_uncontended(&self) -> bool {
        !self.fair && self.queue.inner.is_empty() && self.take_free()
    }

    /// Ends the turn of `from`.
    fn give_back(self: &Arc<Self>, from: &Slot) {
        self.free.fetch_add(1, Ordering::SeqCst);
        self.hand_out(Some(from));
    }

    /// Gives free turns to the tasks that deserve them most. `from` is the task
    /// whose turn just ended, if one did.
    ///
    /// Who adds a waiter or a free turn calls this next, so of two that race,
    /// the later one sees both.
    fn hand_out(self: &Arc<Self>, from: Option<&Slot>) {
        thread_local! {
            static BUSY: Cell<bool> = const { Cell::new(false) };
        }
        // Giving a turn can end a task, which gives the turn back at once. The
        // loop below sees that turn, so there is no need to nest.
        if BUSY.replace(true) {
            return;
        }
        self.hand_out_all(from);
        BUSY.set(false);
    }

    fn hand_out_all(self: &Arc<Self>, from: Option<&Slot>) {
        loop {
            fence(Ordering::SeqCst);
            if self.queue.inner.is_empty() || !self.take_free() {
                return;
            }
            let popped = self.queue.pop_slice();
            if let PoppedSlice::Ready(waiter, mut dispatch) = popped {
                if !self.fair {
                    dispatch.context = Default::default();
                }
                // A task that woke itself is at the end of the queue already.
                let behind = from.is_some_and(|from| !ptr::eq(from, &*waiter.slot));
                if !waiter.slot.grant(waiter.queued_at, dispatch, behind) {
                    // The task is gone.
                    self.free.fetch_add(1, Ordering::SeqCst);
                }
                continue;
            }
            self.free.fetch_add(1, Ordering::SeqCst);
            // If empty, a waiter was counted that isn't visible yet, or that
            // someone else took. Look again.
            if let PoppedSlice::Pending { retry_at } = popped {
                self.look_again_at(retry_at);
                return;
            }
        }
    }

    fn look_again_at(self: &Arc<Self>, at: Instant) {
        if self.timer.swap(true, Ordering::SeqCst) {
            return;
        }
        let turns = self.clone();
        (self.spawn)(Box::pin(async move {
            let _ = GLOBAL_TIMER_HANDLE.delay(at).compat().await;
            turns.timer.store(false, Ordering::SeqCst);
            turns.hand_out(None);
        }));
    }

    fn level(&self, ran: Duration) -> usize {
        self.level_time
            .iter()
            .position(|&limit| ran < limit)
            .unwrap_or(LEVEL_NUM - 1)
    }
}

/// How long the tasks with one ID ran, for those that had to wait.
#[derive(Default)]
struct RunningTimes {
    recent: HashMap<u64, Arc<AtomicU64>>,
    /// Those not asked for since `recent` was started.
    old: HashMap<u64, Arc<AtomicU64>>,
    started: Option<Instant>,
}

impl RunningTimes {
    const KEEP: Duration = Duration::from_secs(10);

    fn get(&mut self, task_id: u64, now: Instant) -> Arc<AtomicU64> {
        if now.duration_since(*self.started.get_or_insert(now)) >= Self::KEEP {
            self.old = mem::take(&mut self.recent);
            self.started = Some(now);
        }
        let old = &mut self.old;
        self.recent
            .entry(task_id)
            .or_insert_with(|| old.remove(&task_id).unwrap_or_default())
            .clone()
    }
}

/// How long a task ran so far.
enum Ran {
    /// The task never had to wait, so nobody asked.
    Alone(Duration),
    /// In nanoseconds, together with the tasks of the same ID.
    Shared(Arc<AtomicU64>),
}

impl Ran {
    fn add(&mut self, time: Duration) {
        match self {
            Ran::Alone(ran) => *ran += time,
            Ran::Shared(ran) => {
                ran.fetch_add(time.as_nanos() as u64, Ordering::Relaxed);
            }
        }
    }
}

/// Nothing to do until a wake.
const IDLE: u8 = 0;
/// Has something to do, but no turn.
const READY: u8 = 1;
/// Has a turn, for a poll that hasn't begun.
const GRANTED: u8 = 2;
const RUNNING: u8 = 3;
/// Woken by or during its own poll.
const WOKEN: u8 = 4;
const GONE: u8 = 5;

/// What the queue and the wakers know of a task.
struct Slot {
    turns: Arc<Turns>,
    metadata: TaskMetadata,
    task_id: u64,
    fixed_level: Option<u8>,
    state: AtomicU8,
    ran: Mutex<Ran>,
    grant: Mutex<Option<(Instant, SliceDispatch)>>,
    /// Whether the next poll must let the rest of its thread's queue go first.
    behind: AtomicBool,
    /// The task before its first turn.
    unborn: Mutex<Option<BoxFuture<'static, ()>>>,
    /// Wakes the task in the scheduler that owns the threads.
    task: AtomicWaker,
}

impl Slot {
    fn change(&self, from: u8, to: u8) -> bool {
        self.state
            .compare_exchange(from, to, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
    }

    /// Asks for a turn. Only who made the task `READY` may call this.
    fn ask(self: &Arc<Self>) {
        let (turns, now) = (&self.turns, Instant::now());
        if turns.take_uncontended() {
            if !self.grant(now, SliceDispatch::default(), false) {
                turns.give_back(self);
            }
            return;
        }
        turns.queue.push_slice(Waiter {
            level: self.level(now),
            slot: self.clone(),
            queued_at: now,
        });
        turns.queue.maintain_queue_if_needed();
        // This may give the turn to this very task.
        turns.hand_out(None);
    }

    fn level(&self, now: Instant) -> usize {
        if let Some(level) = self.fixed_level {
            return level.into();
        }
        let mut ran = self.ran.lock();
        if let Ran::Alone(alone) = *ran {
            let shared = self.turns.running_times.lock().get(self.task_id, now);
            shared.fetch_add(alone.as_nanos() as u64, Ordering::Relaxed);
            *ran = Ran::Shared(shared);
        }
        let Ran::Shared(ran) = &*ran else {
            unreachable!()
        };
        self.turns
            .level(Duration::from_nanos(ran.load(Ordering::Relaxed)))
    }

    /// Gives a turn to the task, which goes `behind` the other work of its
    /// thread if asked to. Returns false if the task is gone.
    fn grant(&self, asked_at: Instant, dispatch: SliceDispatch, behind: bool) -> bool {
        self.behind.store(behind, Ordering::Relaxed);
        *self.grant.lock() = Some((asked_at, dispatch));
        if !self.change(READY, GRANTED) {
            self.grant.lock().take();
            return false;
        }
        let unborn = self.unborn.lock().take();
        match unborn {
            Some(task) => (self.turns.spawn)(task),
            None => self.task.wake(),
        }
        true
    }
}

impl Wake for Slot {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref()
    }

    fn wake_by_ref(self: &Arc<Self>) {
        loop {
            match self.state.load(Ordering::SeqCst) {
                IDLE if self.change(IDLE, READY) => return self.ask(),
                RUNNING if self.change(RUNNING, WOKEN) => return,
                IDLE | RUNNING => {}
                _ => return,
            }
        }
    }
}

/// A task's place in the queue.
struct Waiter {
    slot: Arc<Slot>,
    level: usize,
    queued_at: Instant,
}

impl QueuedSlice for Waiter {
    fn metadata(&mut self) -> TaskMetadata {
        self.slot.metadata
    }

    fn enqueue_time(&mut self) -> Option<Instant> {
        Some(self.queued_at)
    }

    fn level(&mut self, _: &TaskLevelManager) -> usize {
        self.level
    }
}

/// A turn, until dropped.
struct Turn<'a>(&'a Slot);

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        self.0.turns.give_back(self.0);
    }
}

/// A task started by [`Turns::spawn`].
#[pin_project(PinnedDrop)]
struct InTurns<F> {
    #[pin]
    future: F,
    slot: Arc<Slot>,
    /// Asks for a turn, so the future sees this waker instead of the task's.
    waker: Waker,
    /// See [`YatpDispatchContext::record_holds`].
    holds: Option<Arc<AtomicU64>>,
}

impl<F: Future<Output = ()>> Future for InTurns<F> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.project();
        let slot = &*this.slot;
        slot.task.register(cx.waker());
        if slot.state.load(Ordering::SeqCst) == GRANTED
            && slot.behind.swap(false, Ordering::Relaxed)
        {
            // Schedulers put a task that wakes itself at the end.
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        if !slot.change(GRANTED, RUNNING) {
            return Poll::Pending;
        }
        let turn = Turn(slot);
        let (asked_at, dispatch) = slot.grant.lock().take().unwrap();
        if let Some(permit) = dispatch.permit {
            install_fair_cpu_permit(permit);
        }
        let start = Instant::now();
        let context = YatpDispatchContext::install_at(
            Some(asked_at),
            start,
            Some(MAX_SLICE),
            dispatch.context,
        );
        YatpDispatchContext::resume_recording(this.holds.take());
        let cpu = maybe_fair_cpu_guard();
        let result = this.future.poll(&mut Context::from_waker(this.waker));
        drop(cpu);
        *this.holds = YatpDispatchContext::pause_recording();
        drop(context);
        slot.ran.lock().add(start.elapsed());
        if result.is_ready() {
            slot.state.store(GONE, Ordering::SeqCst);
        } else if !slot.change(RUNNING, IDLE) {
            slot.state.store(READY, Ordering::SeqCst);
            // Stand in line before the turn goes to the next one.
            slot.ask();
        }
        drop(turn);
        result
    }
}

#[pinned_drop]
impl<F> PinnedDrop for InTurns<F> {
    fn drop(self: Pin<&mut Self>) {
        if self.slot.state.swap(GONE, Ordering::SeqCst) == GRANTED {
            self.slot.turns.give_back(&self.slot);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::atomic::AtomicI64, thread};

    use futures::{FutureExt, executor::block_on, future::poll_fn, task::noop_waker_ref};
    use tokio::runtime::Builder;

    use super::{
        super::{FairAdmitOutcome, FairQueueAdmissionController, FairQueueAdmissionResult},
        *,
    };
    use crate::yatp_pool::{KeyspaceGroupKey, YatpDispatchContext};

    fn fair_queue(
        controller: Option<Arc<dyn FairQueueAdmissionController>>,
    ) -> YatpKeyspaceFairQueue {
        YatpKeyspaceFairQueue::new(
            "test-turns",
            None,
            controller,
            KeyspaceQueuePolicy::Multilevel,
            0,
        )
    }

    fn keyspace(keyspace_id: u32) -> TaskMetadata {
        TaskMetadata {
            keyspace_id,
            fair_cpu_admission: None,
        }
    }

    fn no_spawn() -> Spawner {
        Arc::new(|_| panic!("nothing to spawn"))
    }

    fn tokio_spawn() -> Spawner {
        Arc::new(|task| {
            tokio::spawn(task);
        })
    }

    /// Keeps the tasks that got their first turn, to be polled by hand.
    #[derive(Clone, Default)]
    struct Started(Arc<Mutex<Vec<BoxFuture<'static, ()>>>>);

    impl Started {
        fn spawner(&self) -> Spawner {
            let started = self.0.clone();
            Arc::new(move |task| started.lock().push(task))
        }

        fn take(&self) -> Vec<BoxFuture<'static, ()>> {
            mem::take(&mut self.0.lock())
        }
    }

    /// Calls `poll` once in each of `count` polls.
    async fn polls(count: usize, mut poll: impl FnMut()) {
        for _ in 0..count {
            poll();
            // Tokio's `yield_now` would delay the wake.
            let mut woken = false;
            poll_fn(|cx| {
                if mem::replace(&mut woken, true) {
                    return Poll::Ready(());
                }
                cx.waker().wake_by_ref();
                Poll::Pending
            })
            .await;
        }
    }

    /// The first poll of a task that got the turn of another, which only lets
    /// others go first.
    fn poll_behind(future: &mut (impl Future<Output = ()> + Unpin)) {
        assert!(!poll_once(future));
    }

    fn poll_once(future: &mut (impl Future<Output = ()> + Unpin)) -> bool {
        future
            .poll_unpin(&mut Context::from_waker(noop_waker_ref()))
            .is_ready()
    }

    #[test]
    fn test_keyspaces_share_turns() {
        // The order in which the polls of both keyspaces ran.
        let run = |like: Option<YatpKeyspaceFairQueue>| {
            let turns = Turns::new(1, like.as_ref(), tokio_spawn());
            let order = Arc::new(Mutex::new(vec![]));
            Builder::new_current_thread()
                .build()
                .unwrap()
                .block_on(async {
                    let (done, mut all_done) = tokio::sync::mpsc::channel::<()>(1);
                    for id in 0..20 {
                        let keyspace_id = if id == 19 { 2 } else { 1 };
                        let (ledger, order) = (turns.fairness_ledger(), order.clone());
                        let done = done.clone();
                        let task = async move {
                            polls(10, || {
                                ledger.increase_vt(KeyspaceGroupKey::Keyspace(keyspace_id), 1_000);
                                order.lock().push(keyspace_id);
                            })
                            .await;
                            drop(done);
                        };
                        let metadata = keyspace(if like.is_some() { keyspace_id } else { 0 });
                        turns.spawn(metadata, id, None, task);
                    }
                    drop(done);
                    assert!(all_done.recv().await.is_none());
                });
            let order = order.lock();
            order.iter().rposition(|id| *id == 2).unwrap()
        };
        // The keyspace with one task among twenty gets every second poll, but
        // only if its keyspace counts.
        assert!(run(Some(fair_queue(None))) < 40);
        assert!(run(None) > 150);
    }

    #[test]
    fn test_no_more_polls_at_a_time_than_turns() {
        let runtime = Builder::new_multi_thread()
            .worker_threads(8)
            .enable_time()
            .build()
            .unwrap();
        let handle = runtime.handle().clone();
        let spawn: Spawner = Arc::new(move |task| {
            handle.spawn(task);
        });
        let turns = Turns::new(3, Some(&fair_queue(None)), spawn);
        let (running, most) = (Arc::new(AtomicI64::new(0)), Arc::new(AtomicI64::new(0)));
        let (done, mut all_done) = tokio::sync::mpsc::channel::<()>(1);
        for id in 0..2_000 {
            let (running, most, done) = (running.clone(), most.clone(), done.clone());
            let task = async move {
                polls(20, || {
                    most.fetch_max(running.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                    std::hint::spin_loop();
                    running.fetch_sub(1, Ordering::SeqCst);
                })
                .await;
                // Woken by something else while others take turns.
                tokio::time::sleep(Duration::from_millis(id % 5)).await;
                drop(done);
            };
            turns.spawn(keyspace(id as u32 % 7), id, None, task);
        }
        drop(done);
        let end = runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(60), all_done.recv()).await
        });
        assert!(end.expect("a task waits for a turn forever").is_none());
        // The last task gives its turn back after it ends.
        while turns.free.load(Ordering::SeqCst) < 3 {
            std::thread::yield_now();
        }
        assert_eq!(most.load(Ordering::SeqCst), 3);
        assert!(turns.queue.inner.is_empty());
    }

    #[test]
    fn test_a_turn_from_another_task_goes_behind_other_work() {
        let runtime = Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap();
        let spawn: Spawner = {
            let handle = runtime.handle().clone();
            Arc::new(move |task| {
                handle.spawn(task);
            })
        };
        let turns = Turns::new(1, None, spawn);
        let ran = Arc::new(AtomicI64::new(0));
        let waits = Arc::new(Mutex::new(vec![]));
        let (done, mut all_done) = tokio::sync::mpsc::channel::<()>(1);
        for id in 0..10 {
            let (ran, waits, done) = (ran.clone(), waits.clone(), done.clone());
            let task = async move {
                polls(100, || {
                    let at = ran.fetch_add(1, Ordering::SeqCst) + 1;
                    if at % 10 == 0 {
                        let (ran, waits, done) = (ran.clone(), waits.clone(), done.clone());
                        tokio::spawn(async move {
                            waits.lock().push(ran.load(Ordering::SeqCst) - at);
                            drop(done);
                        });
                    }
                })
                .await;
            };
            turns.spawn(keyspace(0), id, None, task);
        }
        drop(done);
        runtime.block_on(async { assert!(all_done.recv().await.is_none()) });
        // How many polls of the pool's tasks ran before the other work.
        let waits = waits.lock();
        assert_eq!(waits.len(), 100);
        assert!(waits.iter().all(|&polls| polls <= 1), "{:?}", *waits);
    }

    #[test]
    fn test_holds_are_recorded_for_the_step_that_causes_them() {
        async fn hold(ms: u64) {
            thread::sleep(Duration::from_millis(ms));
            tokio::task::yield_now().await;
        }

        let runtime = Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap();
        let handle = runtime.handle().clone();
        let turns = Turns::new(
            1,
            None,
            Arc::new(move |task| {
                handle.spawn(task);
            }),
        );
        let (tx, rx) = futures::channel::oneshot::channel();
        turns.spawn(keyspace(0), 1, None, async move {
            let [long, short] = [(), ()].map(|_| Arc::new(AtomicU64::new(0)));
            hold(40).await;
            thread::sleep(Duration::from_millis(40));
            for _ in 0..2 {
                assert_eq!(YatpDispatchContext::record_holds(&long), Some(MAX_SLICE));
                hold(1).await;
                hold(20).await;
                hold(1).await;
                thread::sleep(Duration::from_millis(1));
                YatpDispatchContext::record_holds(&short);
                hold(1).await;
            }
            tx.send([long, short].map(|ns| Duration::from_nanos(ns.load(Ordering::Relaxed))))
                .unwrap();
        });
        let [long, short] = runtime.block_on(rx).unwrap();
        assert!(long >= Duration::from_millis(20), "{:?}", long);
        assert!(long < Duration::from_millis(40), "{:?}", long);
        assert!(short >= Duration::from_millis(1), "{:?}", short);
        assert!(short < Duration::from_millis(20), "{:?}", short);

        // Nothing is recorded on the threads of a pool.
        let longest = Arc::default();
        assert_eq!(YatpDispatchContext::record_holds(&longest), None);
        assert_eq!(Arc::strong_count(&longest), 1);
    }

    #[test]
    fn test_only_tasks_with_a_turn_are_started() {
        let started = Started::default();
        let turns = Turns::new(2, Some(&fair_queue(None)), started.spawner());
        for id in 0..5 {
            turns.spawn(keyspace(1), id, None, polls(1, || {}));
        }
        let mut first = started.take();
        assert_eq!(first.len(), 2);
        // Each poll frees a turn, which starts another task. The polled task
        // woke itself and is behind those in the queue.
        assert!(!poll_once(&mut first[0]));
        assert_eq!(started.0.lock().len(), 1);
        assert!(!poll_once(&mut first[1]));
        assert_eq!(started.0.lock().len(), 2);
        // Such a turn doesn't end with the first poll.
        poll_behind(&mut started.0.lock()[0]);
        assert_eq!(started.0.lock().len(), 2);
        // No turn yet, so this poll does nothing.
        assert!(!poll_once(&mut first[0]));
        assert_eq!(started.0.lock().len(), 2);
    }

    #[test]
    fn test_dropped_tasks_return_their_turns() {
        let started = Started::default();
        let turns = Turns::new(1, Some(&fair_queue(None)), started.spawner());
        // Ends with its first poll.
        let spawn = || turns.spawn(keyspace(1), 0, None, async {});
        for _ in 0..3 {
            spawn();
        }
        let mut tasks = started.take();
        assert_eq!(tasks.len(), 1);
        // Dropped with a turn, which goes to the next task.
        tasks.clear();
        let mut tasks = started.take();
        assert_eq!(tasks.len(), 1);
        poll_behind(&mut tasks[0]);
        assert!(poll_once(&mut tasks[0]));
        assert_eq!(started.take().len(), 1);
        assert_eq!(turns.free.load(Ordering::SeqCst), 1);

        // Dropped while it waits.
        turns.spawn(keyspace(1), 0, None, polls(1, || {}));
        let mut waiting = started.take();
        spawn();
        assert!(!poll_once(&mut waiting[0]));
        assert_eq!(started.0.lock().len(), 1);
        drop(waiting);
        let last = &mut started.take()[0];
        poll_behind(last);
        assert!(poll_once(last));
        assert_eq!(turns.free.load(Ordering::SeqCst), 1);
        assert!(turns.queue.inner.is_empty());
    }

    #[test]
    fn test_a_closed_runtime_ends_all_tasks() {
        // Many tasks that end as soon as they start don't use up the stack.
        let turns = Turns::new(1, Some(&fair_queue(None)), Arc::new(drop));
        assert!(turns.take_free());
        for id in 0..100_000 {
            turns.spawn(keyspace(1), id, None, async {});
        }
        turns.free.fetch_add(1, Ordering::SeqCst);
        turns.hand_out(None);
        assert_eq!(turns.free.load(Ordering::SeqCst), 1);
        assert!(turns.queue.inner.is_empty());
    }

    #[test]
    fn test_tasks_see_their_dispatch() {
        // The group and the number of tasks that went ahead, of a task that got a
        // turn at once and of one that waited.
        let seen = |like: Option<&YatpKeyspaceFairQueue>| {
            let started = Started::default();
            let turns = Turns::new(1, like, started.spawner());
            let seen = Arc::new(Mutex::new(vec![]));
            let log = seen.clone();
            let look = move || {
                YatpDispatchContext::with_tls(|context| {
                    let context = context.unwrap();
                    assert!(context.schedule_time().is_some());
                    log.lock().push((
                        context.fair_queue_group(),
                        context.fair_queue_waited_task_slices(),
                    ));
                })
            };
            turns.spawn(keyspace(6), 0, None, polls(1, look.clone()));
            turns.spawn(keyspace(7), 0, None, polls(1, look));
            // Any keyspace may be next while both used the same.
            turns
                .fairness_ledger()
                .increase_vt(KeyspaceGroupKey::Keyspace(7), 1);
            poll_once(&mut started.take()[0]);
            let second = &mut started.take()[0];
            poll_behind(second);
            poll_once(second);
            YatpDispatchContext::with_tls(|context| assert!(context.is_none()));
            let seen = seen.lock().clone();
            seen
        };
        let group = |keyspace_id| Some(KeyspaceGroupKey::Keyspace(keyspace_id));
        // The first task yields, and its next poll also goes ahead of the second.
        assert_eq!(
            seen(Some(&fair_queue(None))),
            [(group(6), Some(0)), (group(7), Some(1))]
        );
        assert_eq!(seen(None), [(None, None), (None, None)]);
    }

    #[test]
    fn test_admission_delays_turns() {
        struct OpensAt(Instant);
        impl FairQueueAdmissionController for OpensAt {
            fn precheck(&self) -> FairQueueAdmissionResult {
                if Instant::now() < self.0 {
                    FairQueueAdmissionResult::Pending { retry_at: self.0 }
                } else {
                    FairQueueAdmissionResult::Ready
                }
            }

            fn admit(&self, _: u32, _: u8, _: Option<Instant>) -> FairAdmitOutcome {
                FairAdmitOutcome::Bypassed
            }
        }
        let opens = Instant::now() + Duration::from_millis(50);
        let queue = fair_queue(Some(Arc::new(OpensAt(opens))));
        let turns = Turns::new(
            2,
            Some(&queue),
            Arc::new(|task| {
                std::thread::spawn(move || block_on(task));
            }),
        );
        let (done, ended) = std::sync::mpsc::channel();
        for id in 0..5 {
            let done = done.clone();
            turns.spawn(keyspace(id), 0, None, async move {
                done.send(Instant::now()).unwrap();
            });
        }
        for _ in 0..5 {
            let ended = ended.recv_timeout(Duration::from_secs(60)).unwrap();
            assert!(ended >= opens);
        }
    }

    #[test]
    fn test_levels_follow_running_time() {
        let turns = Turns::new(1, None, no_spawn());
        let level = |millis| turns.level(Duration::from_millis(millis));
        assert_eq!([level(0), level(5), level(99), level(100)], [0, 1, 1, 2]);

        let mut times = RunningTimes::default();
        let start = Instant::now();
        times.get(1, start).store(9, Ordering::Relaxed);
        times.get(2, start).store(9, Ordering::Relaxed);
        // Those in use stay, the others are forgotten.
        for ages in 1..=3 {
            let ran = times.get(1, start + RunningTimes::KEEP * ages);
            assert_eq!(ran.load(Ordering::Relaxed), 9);
        }
        let ran = times.get(2, start + RunningTimes::KEEP * 3);
        assert_eq!(ran.load(Ordering::Relaxed), 0);
    }
}
