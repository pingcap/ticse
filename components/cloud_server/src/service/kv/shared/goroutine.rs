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

//! Runs client connections and their requests on goroutines, one each. Code on
//! them waits only through this module.
//!
//! A goroutine never leaves the worker it started on. A request starts beside
//! its connection, and an idle worker may take it until it runs.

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

/// Whether the caller can start a request beside it.
pub(super) fn is_current() -> bool {
    proc::is_goroutine()
}

/// Waits for a future without holding the worker.
fn wait<F: Future>(future: F) -> F::Output {
    // On a task this would park the worker's thread.
    assert!(is_current(), "only a goroutine may wait for a future");
    proc::block_on(future)
}

/// Starts a client connection on the worker with the fewest.
pub(super) fn start_connection(connection: impl Future<Output = ()> + Send + 'static) {
    // Dropping the handle does not end the goroutine.
    proc::spawn_connection(STACK_SIZE, move || wait(connection)).unwrap();
}

/// Starts a request beside the goroutine that calls this, or on the worker with
/// the least load if a task or another thread does.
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
    fn test_requests_start_beside_their_connection() {
        let (done, result) = mpsc::channel();
        start_connection(async move {
            let connection = std::thread::current().id();
            let (to_connection, answer) = tokio::sync::oneshot::channel();
            start_request(async move {
                // Gives up the worker while it waits.
                let nothing = std::future::pending::<()>();
                timeout(Duration::from_millis(5), nothing)
                    .await
                    .unwrap_err();
                to_connection.send(is_current()).unwrap();
            });
            let on_goroutine = answer.await.unwrap();
            // It waited in place: a goroutine stays on its thread.
            let stayed = std::thread::current().id() == connection;
            done.send((is_current(), on_goroutine, stayed)).unwrap();
        });
        assert_eq!(result.recv_timeout(LIMIT).unwrap(), (true, true, true));
    }

    #[test]
    fn test_tasks_must_not_wait() {
        let (done, result) = mpsc::channel();
        proc::spawn_io(async move {
            let wait = std::panic::catch_unwind(|| wait(async {}));
            done.send(wait.is_err()).unwrap();
        });
        assert!(result.recv_timeout(LIMIT).unwrap());
    }
}
