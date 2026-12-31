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

use std::future::Future;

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

/// Waits for a future without holding the worker.
fn wait<F: Future>(future: F) -> F::Output {
    // On a task this would park the worker's thread.
    assert!(
        proc::is_goroutine(),
        "only a goroutine may wait for a future"
    );
    proc::block_on(future)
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
        super::super::configure_workers();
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
        super::super::configure_workers();
        let (done, result) = mpsc::channel();
        proc::spawn_io(async move {
            let wait = std::panic::catch_unwind(|| wait(async {}));
            done.send(wait.is_err()).unwrap();
        });
        assert!(result.recv_timeout(LIMIT).unwrap());
    }
}
