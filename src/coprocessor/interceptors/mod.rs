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

/// Discard all request state affected by a panic and hide the payload.
pub fn catch_cop_panic<T>(operation: impl FnOnce() -> T) -> Result<T> {
    tikv_util::catch_cop_panic(AssertUnwindSafe(operation)).map_err(|_| Error::Panicked)
}

/// Own the execution so a failed handler is never polled again. Limit the
/// hook exception to each poll, even if the task migrates or is cancelled.
#[pin_project]
pub struct CatchCopPanic<F>(#[pin] pub F);

impl<T, F: Future<Output = Result<T>>> Future for CatchCopPanic<F> {
    type Output = Result<T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // Keep the large output out of catch_unwind's return value and
        // construct Pending directly instead of copying a whole Poll.
        let mut result = None;
        catch_cop_panic(|| {
            if let Poll::Ready(output) = self.project().0.poll(cx) {
                result = Some(output);
            }
        })?;
        result.map_or(Poll::Pending, Poll::Ready)
    }
}

#[cfg(test)]
mod tests {
    use std::{mem::size_of_val, process::Command, thread};

    use futures::executor::block_on;

    use super::*;

    #[test]
    fn test_cop_panic_guard_keeps_one_copy_of_request_state() {
        let future = std::future::ready(Ok::<_, Error>([0u8; 8192]));
        let size = size_of_val(&future);
        assert_eq!(size_of_val(&CatchCopPanic(future)), size);
    }

    #[test]
    fn test_cop_panic_recovery_follows_only_the_polled_future() {
        const CHILD_DIR: &str = "TIKV_TEST_COP_RECOVERY_DIR";
        const REGION: u64 = 123;
        if let Ok(dir) = std::env::var(CHILD_DIR) {
            tikv_util::set_panic_hook(false, &dir);
            let mut task = Box::pin(CatchCopPanic(async {
                tokio::task::yield_now().await;
                panic!("coprocessor resumed on another thread");
            }));
            let mut cx = Context::from_waker(std::task::Waker::noop());
            assert!(task.as_mut().poll(&mut cx).is_pending());
            let result: Result<()> = thread::spawn(move || block_on(task)).join().unwrap();
            assert!(matches!(result, Err(Error::Panicked)));
            let panics =
                tikv_util::metrics::CRITICAL_ERROR.with_label_values(&["coprocessor_panic"]);
            assert_eq!(panics.get(), 1);

            // Pending must have restored the fatal hook on this thread.
            tikv_util::set_current_region_thread_local(REGION);
            panic!("unrelated failure");
        }
        let dir = tempfile::tempdir().unwrap();
        let output = Command::new(std::env::current_exe().unwrap())
            .arg("test_cop_panic_recovery_follows_only_the_polled_future")
            .arg("--nocapture")
            .env(CHILD_DIR, dir.path())
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        assert!(tikv_util::panic_region_file_path(dir.path(), REGION).exists());
    }
}
