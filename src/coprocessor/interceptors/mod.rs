// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

mod deadline;
mod tracker;

use std::{
    future::Future,
    panic::AssertUnwindSafe,
    pin::Pin,
    task::{Context, Poll},
};

use pin_project::pin_project;

pub use self::{deadline::check_deadline, tracker::track};
use super::{Error, Result};

/// Only TiDB DAG requests opt into recovery. The caller must discard all
/// request-local state touched by the operation if it unwinds.
pub fn catch_dag_panic<T>(is_dag: bool, operation: impl FnOnce() -> T) -> Result<T> {
    if !is_dag {
        return Ok(operation());
    }
    // Panic payloads may contain keys, values, or internal diagnostics.
    tikv_util::catch_dag_panic(AssertUnwindSafe(operation)).map_err(|_| Error::DagPanicked)
}

/// Own the entire execution so a failed handler is never polled again or
/// queried for statistics. Keep the hook scope strictly inside each poll,
/// including when the task migrates or is cancelled while pending.
pub fn catch_dag_future<T>(
    is_dag: bool,
    future: impl Future<Output = Result<T>>,
) -> impl Future<Output = Result<T>> {
    DagPanicGuard { is_dag, future }
}

// The read pool charges the entire future against the request quota. Keep a
// single copy of the execution state, including for non-DAG requests.
#[pin_project]
struct DagPanicGuard<F> {
    is_dag: bool,
    #[pin]
    future: F,
}

impl<T, F: Future<Output = Result<T>>> Future for DagPanicGuard<F> {
    type Output = Result<T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        catch_dag_panic(*this.is_dag, || this.future.poll(cx))?
    }
}

#[cfg(test)]
mod tests {
    use std::{mem::size_of_val, process::Command, thread};

    use futures::executor::block_on;

    use super::*;

    #[test]
    fn test_dag_panic_guard_keeps_one_copy_of_request_state() {
        let future = std::future::ready(Ok([0u8; 8192]));
        let size = size_of_val(&future);
        assert!(size_of_val(&catch_dag_future(true, future)) <= size + 16);
    }

    #[test]
    fn test_dag_panic_recovery_follows_only_the_polled_future() {
        const CHILD_DIR: &str = "TIKV_TEST_DAG_RECOVERY_DIR";
        const REGION: u64 = 123;
        if let Ok(dir) = std::env::var(CHILD_DIR) {
            tikv_util::set_panic_hook(false, &dir);
            let mut dag = Box::pin(catch_dag_future::<()>(true, async {
                tokio::task::yield_now().await;
                panic!("DAG resumed on another thread");
            }));
            let mut cx = Context::from_waker(std::task::Waker::noop());
            assert!(dag.as_mut().poll(&mut cx).is_pending());
            let result = thread::spawn(move || block_on(dag)).join().unwrap();
            assert!(matches!(result, Err(Error::DagPanicked)));
            let panics =
                tikv_util::metrics::CRITICAL_ERROR.with_label_values(&["coprocessor_dag_panic"]);
            assert_eq!(panics.get(), 1);

            // The original thread must still take the fatal path for other
            // work, even though the DAG returned Pending on this thread.
            tikv_util::set_current_region_thread_local(REGION);
            let _ = block_on(catch_dag_future::<()>(false, async {
                panic!("non-DAG failure");
            }));
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let output = Command::new(std::env::current_exe().unwrap())
            .arg("test_dag_panic_recovery_follows_only_the_polled_future")
            .arg("--nocapture")
            .env(CHILD_DIR, dir.path())
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        assert!(tikv_util::panic_region_file_path(dir.path(), REGION).exists());
    }
}
