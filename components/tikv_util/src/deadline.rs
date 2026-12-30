// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::future::Future;

use fail::fail_point;
use futures::{compat::Future01CompatExt, future::FutureExt};
use kvproto::errorpb;

use super::{
    metrics::{ServerIsBusyType, new_server_is_busy},
    time::{Duration, Instant},
    timer::GLOBAL_TIMER_HANDLE,
};

#[derive(Debug, Copy, Clone)]
pub struct DeadlineError;

impl std::error::Error for DeadlineError {
    fn description(&self) -> &str {
        "deadline has elapsed"
    }
}

impl std::fmt::Display for DeadlineError {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(fmt, "deadline has elapsed")
    }
}

/// A handy structure for checking deadline.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct Deadline {
    deadline: Instant,
}

impl Deadline {
    /// Creates a new `Deadline` by the given `deadline`.
    pub fn new(deadline: Instant) -> Self {
        Self { deadline }
    }

    /// Creates a new `Deadline` that will reach after specified amount of time
    /// in future.
    pub fn from_now(after_duration: Duration) -> Self {
        let deadline = Instant::now_coarse() + after_duration;
        Self { deadline }
    }

    pub fn inner(&self) -> Instant {
        self.deadline
    }

    /// Returns error if the deadline is exceeded.
    pub fn check(&self) -> std::result::Result<Duration, DeadlineError> {
        fail_point!("deadline_check_fail", |_| Err(DeadlineError));

        let now = Instant::now_coarse();
        if self.deadline <= now {
            return Err(DeadlineError);
        }
        Ok(self.deadline - now)
    }

    // Returns the deadline instant of the std library.
    pub fn to_std_instant(&self) -> std::time::Instant {
        std::time::Instant::now() + self.deadline.duration_since(Instant::now_coarse())
    }

    #[inline]
    pub fn to_tokio_instant(&self) -> tokio::time::Instant {
        tokio::time::Instant::from_std(self.to_std_instant())
    }
}

/// Runs `future` until `deadline` without requiring a Tokio runtime.
///
/// If `future` and the deadline are both ready in the same poll, `future`
/// wins, matching [`tokio::time::timeout_at`].
pub async fn timeout_at<F>(
    deadline: Deadline,
    future: F,
) -> std::result::Result<F::Output, DeadlineError>
where
    F: Future,
{
    let future = future.fuse();
    let delay = GLOBAL_TIMER_HANDLE
        .delay(deadline.to_std_instant())
        .compat()
        .fuse();
    futures::pin_mut!(future, delay);

    futures::select_biased! {
        output = future => Ok(output),
        timer_result = delay => {
            timer_result.expect("global timer unexpectedly failed");
            Err(DeadlineError)
        },
    }
}

const DEADLINE_EXCEEDED: &str = "deadline is exceeded";

pub fn set_deadline_exceeded_busy_error(e: &mut errorpb::Error) {
    e.set_server_is_busy(new_server_is_busy(
        ServerIsBusyType::Deadline,
        DEADLINE_EXCEEDED,
    ));
}

/// Recognizes the busy response emitted by `set_deadline_exceeded_busy_error`.
pub fn is_deadline_exceeded_busy_error(e: &errorpb::Error) -> bool {
    e.has_server_is_busy() && e.get_server_is_busy().get_reason() == DEADLINE_EXCEEDED
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    use futures::{executor::block_on, future};

    use super::*;

    #[test]
    fn test_timeout_at_works_without_tokio_runtime() {
        let result = block_on(timeout_at(
            Deadline::from_now(Duration::from_millis(10)),
            future::pending::<()>(),
        ));
        assert!(result.is_err());
    }

    #[test]
    fn test_timeout_at_ready_future_wins_expired_deadline() {
        let result = block_on(timeout_at(Deadline::from_now(Duration::ZERO), async { 42 }));
        assert_eq!(result.unwrap(), 42);
    }

    #[test]
    fn test_timeout_at_drops_future_after_timeout() {
        struct DropFlag(Arc<AtomicBool>);

        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let dropped = Arc::new(AtomicBool::new(false));
        let flag = DropFlag(dropped.clone());
        let future = async move {
            let _flag = flag;
            future::pending::<()>().await;
        };

        let result = block_on(timeout_at(
            Deadline::from_now(Duration::from_millis(10)),
            future,
        ));
        assert!(result.is_err());
        assert!(dropped.load(Ordering::SeqCst));
    }
}
