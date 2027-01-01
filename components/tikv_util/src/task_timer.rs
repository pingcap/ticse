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

//! Timers for tasks on shared workers, which need not be Tokio's.

use std::{
    cell::Cell,
    future::Future,
    time::{Duration, Instant},
};

use futures::{compat::Future01CompatExt, future::BoxFuture};

use crate::timer::GLOBAL_TIMER_HANDLE;

/// Starts a timer of the runtime that owns the thread.
pub type StartTimer = fn(Instant) -> BoxFuture<'static, ()>;

thread_local! {
    static START_TIMER: Cell<Option<StartTimer>> = const { Cell::new(None) };
}

/// Makes tasks that are polled on this thread use another runtime's timers.
pub fn set_thread_timers(start: StartTimer) {
    START_TIMER.set(Some(start));
}

/// Waits with a timer of the runtime that first polls this, or of the process
/// on a thread without one.
pub async fn sleep_until(due: Instant) {
    if let Some(start) = START_TIMER.get() {
        start(due).await;
    } else if tokio::runtime::Handle::try_current().is_ok() {
        tokio::time::sleep_until(due.into()).await;
    } else {
        let _ = GLOBAL_TIMER_HANDLE.delay(due).compat().await;
    }
}

/// The same for code that also runs on the store's own pools, whose Tokio
/// runtimes may have no timers: there it uses the process's.
pub async fn wait_until(due: Instant) {
    if START_TIMER.get().is_some() {
        sleep_until(due).await;
    } else {
        let delay = GLOBAL_TIMER_HANDLE.delay(due).compat();
        delay.await.expect("global timer unexpectedly failed");
    }
}

/// The time given to a future has passed.
#[derive(Debug, thiserror::Error)]
#[error("deadline has elapsed")]
pub struct Elapsed;

impl From<Elapsed> for std::io::Error {
    fn from(err: Elapsed) -> Self {
        Self::new(std::io::ErrorKind::TimedOut, err)
    }
}

/// As `tokio::time::timeout`, with the timers of [`sleep_until`].
pub async fn timeout<F: Future>(limit: Duration, future: F) -> Result<F::Output, Elapsed> {
    let due = Instant::now() + limit;
    tokio::select! {
        biased;
        output = future => Ok(output),
        () = sleep_until(due) => Err(Elapsed),
    }
}

#[cfg(test)]
mod tests {
    use std::future::{pending, ready};

    use super::*;

    #[test]
    fn test_threads_use_their_timers() {
        let limit = Duration::from_millis(20);
        // A thread of its own, as the timers stay set.
        std::thread::spawn(move || {
            set_thread_timers(|due| {
                Box::pin(async move { std::thread::sleep(due - Instant::now()) })
            });
            futures::executor::block_on(async {
                let start = Instant::now();
                timeout(limit, pending::<()>()).await.unwrap_err();
                assert!(start.elapsed() >= limit);
                assert_eq!(timeout(limit, ready(7)).await.unwrap(), 7);
            });
        })
        .join()
        .unwrap();

        futures::executor::block_on(async {
            timeout(limit, pending::<()>()).await.unwrap_err();
        });

        let tokio = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        tokio.block_on(async {
            timeout(limit, pending::<()>()).await.unwrap_err();
            assert_eq!(timeout(limit, ready(7)).await.unwrap(), 7);
        });
    }
}
