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

//! Runs requests on goroutines, one each. Code on them waits only through this
//! module.
//!
//! A goroutine never leaves the worker it started on. A request starts on the
//! worker that runs its connection's task, and an idle worker may take it until
//! it runs. The connection itself is a task, so that whichever worker sees that
//! its socket is ready can run it.

use std::{
    cell::Cell,
    future::{Future, poll_fn},
    pin::pin,
};

use tidb_goruntime::proc;

use super::STACK_SIZE;

lazy_static::lazy_static! {
    /// Without it they are tasks, for comparisons.
    static ref WANTED: bool =
        std::env::var("CSE_SHARED_GOROUTINES").is_ok_and(|value| value == "1");
}

pub(super) fn wanted() -> bool {
    *WANTED
}

thread_local! {
    /// This thread is inside a poll of [`wait`].
    static POLLING: Cell<bool> = const { Cell::new(false) };
}

/// Waits for a future without holding the worker. Between two polls other work
/// runs on this thread, so it must find none of the future's thread locals:
/// a scope that is set for the length of a poll, as Tokio's task locals are.
/// Hence no future may wait inside a poll.
fn wait<F: Future>(future: F) -> F::Output {
    // On a task this would park the worker's thread.
    assert!(
        proc::is_goroutine(),
        "only a goroutine may wait for a future"
    );
    assert!(!POLLING.get(), "a future must not wait inside its poll");
    let mut future = pin!(future);
    proc::block_on(poll_fn(|cx| {
        POLLING.set(true);
        tikv_util::defer!(POLLING.set(false));
        future.as_mut().poll(cx)
    }))
}

/// Starts a request on the worker that calls this, or on the one with the least
/// load if another thread does.
pub(super) fn start_request(request: impl Future<Output = ()> + Send + 'static) {
    proc::go_detached(STACK_SIZE, move || wait(request)).unwrap();
}

#[cfg(test)]
mod tests {
    use std::{sync::mpsc, time::Duration};

    use tikv_util::task_timer::timeout;

    use super::*;

    const LIMIT: Duration = Duration::from_secs(10);

    #[test]
    fn test_requests_wait_on_goroutines_of_their_own() {
        super::super::configure_workers().unwrap();
        let (done, result) = mpsc::channel();
        proc::spawn_io(async move {
            start_request(async move {
                let thread = std::thread::current().id();
                // Gives up the worker while it waits.
                let nothing = std::future::pending::<()>();
                timeout(Duration::from_millis(5), nothing)
                    .await
                    .unwrap_err();
                // It waited in place: a goroutine stays on its thread.
                let stayed = std::thread::current().id() == thread;
                done.send((proc::is_goroutine(), stayed)).unwrap();
            });
        });
        assert_eq!(result.recv_timeout(LIMIT).unwrap(), (true, true));
    }

    #[test]
    fn test_tasks_must_not_wait() {
        super::super::configure_workers().unwrap();
        let (done, result) = mpsc::channel();
        proc::spawn_io(async move {
            let wait = std::panic::catch_unwind(|| wait(async {}));
            done.send(wait.is_err()).unwrap();
        });
        assert!(result.recv_timeout(LIMIT).unwrap());
    }
    #[test]
    fn test_no_wait_inside_a_poll() {
        super::super::configure_workers().unwrap();
        let (done, result) = mpsc::channel();
        proc::spawn_io(async move {
            start_request(async move {
                let inner = std::panic::catch_unwind(|| wait(async {}));
                // The next poll, and the next request on this thread, may go on.
                timeout(Duration::from_millis(5), std::future::pending::<()>())
                    .await
                    .unwrap_err();
                start_request(async move { done.send(inner.is_err()).unwrap() });
            });
        });
        assert!(result.recv_timeout(LIMIT).unwrap());
    }
}
