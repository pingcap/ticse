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

//! Measures how long tasks keep a thread that they share with others, and
//! what kept it.

use std::{
    cell::Cell,
    future::Future,
    pin::Pin,
    task::{Context, Poll},
    time::{Duration, Instant},
};

use cpu_time::ThreadTime;
use lazy_static::lazy_static;
use prometheus::{
    Histogram, HistogramVec, IntCounterVec, exponential_buckets, register_histogram,
    register_histogram_vec, register_int_counter_vec,
};

use crate::{
    shared_cpu::note_poll,
    sys::thread::{GRPC_SERVER_THREAD, UNIFIED_READ_POOL_THREAD},
    task_timer::sleep_until,
};

/// The kinds of work that share threads.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Work {
    /// Client connections and Raft messages from other stores.
    Network,
    /// Connections that only pass requests on to another server.
    Forward,
    /// What the unified read pool does on its own threads.
    Read,
    /// What the scheduler's worker pool does on its own threads.
    Command,
    Apply,
    RaftLoop,
}

pub const WORKS: [Work; 6] = [
    Work::Network,
    Work::Forward,
    Work::Read,
    Work::Command,
    Work::Apply,
    Work::RaftLoop,
];

impl Work {
    pub fn name(self) -> &'static str {
        match self {
            Work::Network => "network",
            Work::Forward => "forward",
            Work::Read => "pool_read",
            Work::Command => "scheduler_command",
            Work::Apply => "apply",
            Work::RaftLoop => "raft_loop",
        }
    }

    /// The name of the threads that do this work when it has its own.
    pub fn own_threads(self) -> &'static str {
        match self {
            Work::Network | Work::Forward => GRPC_SERVER_THREAD,
            Work::Read => UNIFIED_READ_POOL_THREAD,
            Work::Command => "sched-worker",
            Work::Apply => "apply",
            Work::RaftLoop => "rfstore",
        }
    }
}

/// A poll that takes longer counts as slow.
const SLOW_POLL: Duration = Duration::from_millis(1);

/// Every read poll is measured, as these are few and long, and one of this many
/// other polls. Many of those take a few microseconds only, and two clocks and
/// a histogram would add several percent to them.
const SAMPLE_INTERVAL: u32 = 8;

lazy_static! {
    static ref POLL_DURATION: HistogramVec = register_histogram_vec!(
        "tikv_shared_worker_poll_duration_seconds",
        "How long a task keeps a shared worker before the worker's other tasks run. Has all polls of pool_read and one of 8 of the other types",
        &["type"],
        exponential_buckets(0.000004, 4.0, 10).unwrap() // 4us ~ 1s
    )
    .unwrap();
    static ref SLOW_POLLS: IntCounterVec = register_int_counter_vec!(
        "tikv_shared_worker_slow_poll_total",
        "Polls above 1 ms on a shared worker, by what took at least half of the time: a call that waits, no_cpu (the thread was ready but did not run), or other (the task's own work). One of 8 polls is measured and counts for 8, except that pool_read has all",
        &["type", "cause"]
    )
    .unwrap();
    static ref TIMER_DELAY: Histogram = register_histogram!(
        "tikv_shared_worker_timer_delay_seconds",
        "How late a timer woke a task on the shared workers, up to 1 ms of which is rounding. Workers that all have work also notice network messages this late",
        exponential_buckets(0.0005, 2.0, 12).unwrap() // 0.5ms ~ 1s
    )
    .unwrap();
    static ref BLOCKED: HistogramVec = register_histogram_vec!(
        "tikv_shared_worker_blocked_duration_seconds",
        "How long a task blocked a shared worker in a call that waits",
        &["type", "cause"],
        exponential_buckets(0.000004, 4.0, 10).unwrap() // 4us ~ 1s
    )
    .unwrap();
}

/// How often [`watch_timers`] sets a timer.
const TIMER_INTERVAL: Duration = Duration::from_millis(100);

/// Measures how late the threads that run this task notice a timer.
pub async fn watch_timers() {
    loop {
        let due = Instant::now() + TIMER_INTERVAL;
        sleep_until(due).await;
        TIMER_DELAY.observe(due.elapsed().as_secs_f64());
    }
}

/// The poll that runs on this thread.
#[derive(Clone, Copy)]
struct Current {
    work: Work,
    /// The cause that blocked the longest so far.
    cause: &'static str,
    blocked: Duration,
    /// All causes together.
    blocked_total: Duration,
}

thread_local! {
    static CURRENT: Cell<Option<Current>> = const { Cell::new(None) };
    static POLLS: Cell<u32> = const { Cell::new(0) };
}

/// Whether a task of a request runs on this thread, on whatever runtime. Ask
/// this and not `tokio::runtime::Handle::try_current`: the shared workers need
/// not be Tokio's.
pub fn in_request_task() -> bool {
    CURRENT.get().is_some()
}

/// Measures a part of the poll that runs on this thread.
#[derive(Clone, Copy)]
pub struct Stopwatch {
    work: Work,
    start: Instant,
    blocked: Duration,
}

impl Stopwatch {
    /// Returns `None` on a thread that has one kind of work only.
    pub fn start() -> Option<Self> {
        let current = CURRENT.get()?;
        Some(Self {
            work: current.work,
            start: Instant::now(),
            blocked: current.blocked_total,
        })
    }

    /// The work, and how long it kept the thread without blocking it.
    pub fn stop(self) -> (Work, Duration) {
        let blocked = CURRENT.get().map_or(self.blocked, |now| now.blocked_total);
        let blocked = blocked.saturating_sub(self.blocked);
        (self.work, self.start.elapsed().saturating_sub(blocked))
    }
}

/// What the polls of each kind of work cost, for tests that hold a request to a
/// budget. A poll inside another one belongs to the outer one's work.
#[cfg(feature = "testexport")]
pub mod costs {
    use std::{
        cell::Cell,
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicU64, Ordering},
        },
        task::{Wake, Waker},
    };

    use super::{CURRENT, WORKS, Work};

    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub struct Cost {
        pub polls: u64,
        pub allocations: u64,
        pub bytes: u64,
        /// Polls that a thread other than a worker asked for: the work came
        /// back from that thread.
        pub hand_offs: u64,
        /// How often the kernel took the worker's thread off its CPU because a
        /// poll waited: for a lock, a file or another thread. Linux only.
        pub waits: u64,
    }

    static COSTS: [[AtomicU64; 5]; WORKS.len()] =
        [const { [const { AtomicU64::new(0) }; 5] }; WORKS.len()];

    thread_local! {
        static IS_WORKER: Cell<bool> = const { Cell::new(false) };
    }

    /// Since the process started.
    pub fn of(work: Work) -> Cost {
        let [polls, allocations, bytes, hand_offs, waits] = COSTS[work as usize]
            .each_ref()
            .map(|sum| sum.load(Ordering::Relaxed));
        Cost {
            polls,
            allocations,
            bytes,
            hand_offs,
            waits,
        }
    }

    fn thread_waits() -> u64 {
        #[cfg(target_os = "linux")]
        {
            // SAFETY: the kernel fills the struct, for which zeros are valid.
            let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
            assert_eq!(
                unsafe { libc::getrusage(libc::RUSAGE_THREAD, &mut usage) },
                0
            );
            usage.ru_nvcsw as u64
        }
        #[cfg(not(target_os = "linux"))]
        0
    }

    /// Passes a wake on and remembers whether it came from outside.
    struct Noted {
        waker: Waker,
        from_outside: AtomicBool,
    }

    impl Wake for Noted {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            if !IS_WORKER.get() {
                self.from_outside.store(true, Ordering::Relaxed);
            }
            self.waker.wake_by_ref();
        }
    }

    /// A task's waker for the tasks and threads that it waits for.
    #[derive(Default)]
    pub(super) struct Wakes(Option<Arc<Noted>>);

    impl Wakes {
        /// The waker to poll with, and whether this poll was asked for from
        /// outside.
        pub(super) fn waker(&mut self, waker: &Waker) -> (Waker, bool) {
            let mut from_outside = false;
            if let Some(noted) = &self.0 {
                from_outside = noted.from_outside.swap(false, Ordering::Relaxed);
                if noted.waker.will_wake(waker) {
                    return (noted.clone().into(), from_outside);
                }
            }
            let noted = Arc::new(Noted {
                waker: waker.clone(),
                from_outside: AtomicBool::new(false),
            });
            self.0 = Some(noted.clone());
            (noted.into(), from_outside)
        }
    }

    pub(super) struct Poll {
        work: Work,
        hand_off: bool,
        /// `None` in the poll of another task.
        before: Option<[u64; 3]>,
    }

    fn so_far() -> [u64; 3] {
        let (count, bytes) = tikv_alloc::count::thread_allocated();
        [count, bytes, thread_waits()]
    }

    impl Poll {
        /// Call it before the poll becomes the current one.
        pub(super) fn start(work: Work, hand_off: bool) -> Self {
            IS_WORKER.set(true);
            Self {
                work,
                hand_off,
                before: CURRENT.get().is_none().then(so_far),
            }
        }
    }

    impl Drop for Poll {
        fn drop(&mut self) {
            let Some(before) = self.before else {
                return;
            };
            let after = so_far();
            let [count, bytes, waits] = [0, 1, 2].map(|i| after[i] - before[i]);
            let more = [1, count, bytes, u64::from(self.hand_off), waits];
            for (sum, more) in COSTS[self.work as usize].iter().zip(more) {
                sum.fetch_add(more, Ordering::Relaxed);
            }
        }
    }
}

/// Measures the polls of a task that shares its thread.
pub fn watch<F: Future>(work: Work, future: F) -> Watched<F> {
    Watched {
        work,
        duration: POLL_DURATION.with_label_values(&[work.name()]),
        #[cfg(feature = "testexport")]
        wakes: costs::Wakes::default(),
        future,
    }
}

#[pin_project::pin_project]
pub struct Watched<F> {
    work: Work,
    duration: Histogram,
    #[cfg(feature = "testexport")]
    wakes: costs::Wakes,
    #[pin]
    future: F,
}

impl<F: Future> Future for Watched<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let this = self.project();
        #[cfg(feature = "testexport")]
        let (waker, hand_off) = this.wakes.waker(cx.waker());
        #[cfg(feature = "testexport")]
        let cx = &mut Context::from_waker(&waker);
        #[cfg(feature = "testexport")]
        let _cost = costs::Poll::start(*this.work, hand_off);
        let outer = CURRENT.replace(Some(Current {
            work: *this.work,
            cause: "",
            blocked: Duration::ZERO,
            blocked_total: Duration::ZERO,
        }));
        // The guard also restores the outer poll when this one panics.
        let end = Restore(outer);
        let weight = if *this.work == Work::Read {
            1
        } else {
            let polls = POLLS.get();
            POLLS.set(polls.wrapping_add(1));
            if !polls.is_multiple_of(SAMPLE_INTERVAL) {
                return this.future.poll(cx);
            }
            SAMPLE_INTERVAL
        };
        let cpu = ThreadTime::now();
        let start = Instant::now();
        let result = this.future.poll(cx);
        let elapsed = start.elapsed();
        let current = CURRENT.get().unwrap();
        drop(end);
        this.duration.observe(elapsed.as_secs_f64());
        let held = elapsed.saturating_sub(current.blocked_total);
        note_poll(current.work, held * weight);
        if elapsed >= SLOW_POLL {
            let cause = if current.blocked >= elapsed / 2 {
                current.cause
            } else if held.saturating_sub(cpu.elapsed()) >= elapsed / 2 {
                "no_cpu"
            } else {
                "other"
            };
            SLOW_POLLS
                .with_label_values(&[current.work.name(), cause])
                .inc_by(weight as u64);
        }
        result
    }
}

struct Restore(Option<Current>);

impl Drop for Restore {
    fn drop(&mut self) {
        CURRENT.set(self.0);
    }
}

/// Runs a call that may wait. On a shared worker the wait is counted against
/// the task that made it.
pub fn blocking<T>(cause: &'static str, call: impl FnOnce() -> T) -> T {
    if CURRENT.get().is_none() {
        return call();
    }
    let start = Instant::now();
    let result = call();
    let blocked = start.elapsed();
    if let Some(mut current) = CURRENT.get() {
        BLOCKED
            .with_label_values(&[current.work.name(), cause])
            .observe(blocked.as_secs_f64());
        current.blocked_total += blocked;
        if blocked > current.blocked {
            current.cause = cause;
            current.blocked = blocked;
        }
        CURRENT.set(Some(current));
    }
    result
}

#[cfg(test)]
mod tests {
    use std::thread::sleep;

    use super::*;
    use crate::shared_cpu::thread_polls;

    #[tokio::test]
    async fn test_late_timers_are_counted() {
        let before = (TIMER_DELAY.get_sample_count(), TIMER_DELAY.get_sample_sum());
        let timers = tokio::spawn(watch_timers());
        tokio::task::yield_now().await;
        // Keeps the only thread past the first timer.
        sleep(TIMER_INTERVAL * 2);
        while TIMER_DELAY.get_sample_count() == before.0 {
            tokio::task::yield_now().await;
        }
        timers.abort();
        let late = TIMER_DELAY.get_sample_sum() - before.1;
        assert!(late >= TIMER_INTERVAL.as_secs_f64() * 0.9, "{}", late);
    }

    #[test]
    fn test_slow_polls_name_their_cause() {
        let slow = |cause: &str| SLOW_POLLS.with_label_values(&["apply", cause]).get();
        let polls = || {
            POLL_DURATION
                .with_label_values(&["apply"])
                .get_sample_count()
        };
        let run = |step: fn()| {
            POLLS.set(0);
            futures::executor::block_on(watch(Work::Apply, async { step() }))
        };
        // One measured poll stands for this many.
        let all = SAMPLE_INTERVAL as u64;

        run(|| {});
        assert_eq!((polls(), slow("no_cpu"), slow("disk")), (1, 0, 0));
        run(|| sleep(SLOW_POLL * 2));
        assert_eq!((polls(), slow("no_cpu"), slow("disk")), (2, all, 0));
        run(|| {
            blocking("lock", || {});
            blocking("disk", || sleep(SLOW_POLL * 5));
        });
        assert_eq!((polls(), slow("no_cpu"), slow("disk")), (3, all, all));
        assert_eq!(slow("lock"), 0);
        // The second poll's 2 ms at least, without the disk's 5 ms.
        let polls = thread_polls().unwrap().load();
        assert!((2_000_000..5_000_000).contains(&(polls[Work::Apply as usize] / all)));

        run(|| {
            sleep(SLOW_POLL);
            let watch = Stopwatch::start().unwrap();
            sleep(SLOW_POLL * 2);
            blocking("disk", || sleep(SLOW_POLL * 5));
            let (work, time) = watch.stop();
            assert_eq!(work, Work::Apply);
            assert!((SLOW_POLL * 2..SLOW_POLL * 5).contains(&time), "{:?}", time);
        });

        // Nothing is counted on a thread of its own.
        assert!(Stopwatch::start().is_none());
        blocking("disk", || {});
        let blocked = BLOCKED.with_label_values(&["apply", "disk"]);
        assert_eq!(blocked.get_sample_count(), 2);
        assert!(CURRENT.get().is_none());
    }

    #[test]
    fn test_slow_polls_without_a_cpu() {
        fn work(time: Duration) {
            let cpu = ThreadTime::now();
            while cpu.elapsed() < time {}
        }
        let slow = |work: Work| {
            ["no_cpu", "other"]
                .map(|cause| SLOW_POLLS.with_label_values(&[work.name(), cause]).get())
        };
        let run = |kind, step: fn()| futures::executor::block_on(watch(kind, async { step() }));

        run(Work::Read, || {
            sleep(SLOW_POLL * 20);
            work(SLOW_POLL);
        });
        assert_eq!(slow(Work::Read), [1, 0]);
        // A busy machine may take the CPU away once.
        for _ in 0..5 {
            run(Work::Read, || work(SLOW_POLL * 2));
        }
        assert!(slow(Work::Read)[1] > 0);
    }

    #[test]
    fn test_one_of_the_short_polls_stands_for_its_neighbours() {
        let polls = || {
            POLL_DURATION
                .with_label_values(&["scheduler_command"])
                .get_sample_count()
        };
        let slow = || {
            SLOW_POLLS
                .with_label_values(&["scheduler_command", "no_cpu"])
                .get()
        };
        let time = || thread_polls().unwrap().load()[Work::Command as usize];
        let run = |step: fn()| futures::executor::block_on(watch(Work::Command, async { step() }));
        let (polls_before, slow_before, time_before) = (polls(), slow(), time());
        for i in 0..SAMPLE_INTERVAL * 2 {
            POLLS.set(i);
            run(|| {
                sleep(SLOW_POLL * 2);
                // Unmeasured polls still know their work and what blocks them.
                assert_eq!(Stopwatch::start().unwrap().stop().0, Work::Command);
            });
            assert!(CURRENT.get().is_none());
        }
        assert_eq!(polls() - polls_before, 2);
        assert_eq!(slow() - slow_before, SAMPLE_INTERVAL as u64 * 2);
        let slept = SLOW_POLL * 2 * SAMPLE_INTERVAL * 2;
        assert!(time() - time_before >= slept.as_nanos() as u64);
    }
}
