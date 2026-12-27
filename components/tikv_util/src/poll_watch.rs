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

use lazy_static::lazy_static;
use prometheus::{
    Histogram, HistogramVec, IntCounterVec, exponential_buckets, register_histogram_vec,
    register_int_counter_vec,
};

/// A poll that takes longer counts as slow.
const SLOW_POLL: Duration = Duration::from_millis(1);

lazy_static! {
    static ref POLL_DURATION: HistogramVec = register_histogram_vec!(
        "tikv_shared_worker_poll_duration_seconds",
        "How long a task keeps a shared worker before the worker's other tasks run",
        &["type"],
        exponential_buckets(0.000004, 4.0, 10).unwrap() // 4us ~ 1s
    )
    .unwrap();
    static ref SLOW_POLLS: IntCounterVec = register_int_counter_vec!(
        "tikv_shared_worker_slow_poll_total",
        "Polls above 1 ms on a shared worker, by what took at least half of the time",
        &["type", "cause"]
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

/// The poll that runs on this thread.
#[derive(Clone, Copy)]
struct Current {
    kind: &'static str,
    /// The cause that blocked the longest so far.
    cause: &'static str,
    blocked: Duration,
}

thread_local! {
    static CURRENT: Cell<Option<Current>> = const { Cell::new(None) };
}

/// Measures every poll of a task that shares its thread.
pub fn watch<F: Future>(kind: &'static str, future: F) -> Watched<F> {
    Watched {
        kind,
        duration: POLL_DURATION.with_label_values(&[kind]),
        future,
    }
}

#[pin_project::pin_project]
pub struct Watched<F> {
    kind: &'static str,
    duration: Histogram,
    #[pin]
    future: F,
}

impl<F: Future> Future for Watched<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let this = self.project();
        let outer = CURRENT.replace(Some(Current {
            kind: *this.kind,
            cause: "",
            blocked: Duration::ZERO,
        }));
        let start = Instant::now();
        // The guard also restores the outer poll when this one panics.
        let end = Restore(outer);
        let result = this.future.poll(cx);
        let elapsed = start.elapsed();
        let current = CURRENT.get().unwrap();
        drop(end);
        this.duration.observe(elapsed.as_secs_f64());
        if elapsed >= SLOW_POLL {
            let cause = if current.blocked >= elapsed / 2 {
                current.cause
            } else {
                "other"
            };
            SLOW_POLLS.with_label_values(&[current.kind, cause]).inc();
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
            .with_label_values(&[current.kind, cause])
            .observe(blocked.as_secs_f64());
        if blocked > current.blocked {
            current.cause = cause;
            current.blocked = blocked;
            CURRENT.set(Some(current));
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use std::thread::sleep;

    use super::*;

    #[test]
    fn test_slow_polls_name_their_cause() {
        let slow = |cause: &str| SLOW_POLLS.with_label_values(&["test_watch", cause]).get();
        let polls = || {
            POLL_DURATION
                .with_label_values(&["test_watch"])
                .get_sample_count()
        };
        let run = |step: fn()| futures::executor::block_on(watch("test_watch", async { step() }));

        run(|| {});
        assert_eq!((polls(), slow("other"), slow("disk")), (1, 0, 0));
        run(|| sleep(SLOW_POLL * 2));
        assert_eq!((polls(), slow("other"), slow("disk")), (2, 1, 0));
        run(|| {
            blocking("lock", || {});
            blocking("disk", || sleep(SLOW_POLL * 5));
        });
        assert_eq!((polls(), slow("other"), slow("disk")), (3, 1, 1));
        assert_eq!(slow("lock"), 0);

        // Nothing is counted on a thread of its own.
        blocking("disk", || {});
        let blocked = BLOCKED.with_label_values(&["test_watch", "disk"]);
        assert_eq!(blocked.get_sample_count(), 1);
        assert!(CURRENT.get().is_none());
    }
}
