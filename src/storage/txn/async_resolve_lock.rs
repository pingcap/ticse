// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Internal queue for async region-level resolve lock signals.

use std::{
    error::Error as StdError,
    fmt::{self, Display, Formatter},
    time::Duration,
};

use collections::HashMap;
use futures::{pin_mut, FutureExt};
use futures_timer::Delay;
use kvproto::kvrpcpb::Context;
use tokio::sync::mpsc;
use txn_types::TimeStamp;

use crate::storage::txn::{
    commands::{ResolveLockReadPhase, TypedCommand},
    Error, ErrorInner,
};

pub const ASYNC_RESOLVE_LOCK_CHANNEL_CAPACITY: usize = 1024;
pub const ASYNC_RESOLVE_LOCK_DISPATCH_TIMEOUT: Duration = Duration::from_millis(5000);
pub const ASYNC_RESOLVE_LOCK_TICK_INTERVAL: Duration = Duration::from_millis(500);

pub type AsyncResolveLockReceiver = mpsc::Receiver<AsyncResolveLockTask>;

#[derive(Clone)]
pub struct AsyncResolveLockScheduler {
    tx: mpsc::Sender<AsyncResolveLockTask>,
}

impl AsyncResolveLockScheduler {
    pub fn new() -> (Self, AsyncResolveLockReceiver) {
        let (tx, rx) = mpsc::channel(ASYNC_RESOLVE_LOCK_CHANNEL_CAPACITY);
        (Self { tx }, rx)
    }

    pub async fn schedule(
        &self,
        task: AsyncResolveLockTask,
    ) -> Result<(), AsyncResolveLockScheduleError> {
        let region_id = task.region_id();
        let txn_count = task.txn_count();
        let reserve = self.tx.reserve().fuse();
        let timeout = Delay::new(ASYNC_RESOLVE_LOCK_DISPATCH_TIMEOUT).fuse();
        pin_mut!(reserve, timeout);
        futures::select! {
            permit = reserve => {
                match permit {
                    Ok(permit) => {
                        permit.send(task);
                        Ok(())
                    }
                    Err(_) => {
                        warn!(
                            "async resolve lock dispatch failed because scheduler queue is closed";
                            "region_id" => region_id,
                            "txn_count" => txn_count,
                        );
                        Err(AsyncResolveLockScheduleError::Closed)
                    }
                }
            },
            _ = timeout => {
                warn!(
                    "async resolve lock dispatch timed out";
                    "region_id" => region_id,
                    "txn_count" => txn_count,
                    "timeout_ms" => ASYNC_RESOLVE_LOCK_DISPATCH_TIMEOUT.as_millis(),
                );
                Err(AsyncResolveLockScheduleError::Timeout)
            }
        }
    }
}

#[derive(Debug)]
pub struct AsyncResolveLockTask {
    ctx: Context,
    txn_status: HashMap<TimeStamp, TimeStamp>,
}

impl AsyncResolveLockTask {
    pub fn new(
        ctx: Context,
        txn_status: HashMap<TimeStamp, TimeStamp>,
    ) -> Result<Self, AsyncResolveLockScheduleError> {
        if txn_status.is_empty() {
            return Err(AsyncResolveLockScheduleError::EmptyTxnStatus);
        }

        Ok(Self { ctx, txn_status })
    }

    pub fn region_id(&self) -> u64 {
        self.ctx.get_region_id()
    }

    pub fn txn_count(&self) -> usize {
        self.txn_status.len()
    }

    pub fn into_command(self) -> TypedCommand<()> {
        ResolveLockReadPhase::new(self.txn_status, None, self.ctx)
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum AsyncResolveLockScheduleError {
    EmptyTxnStatus,
    MissingScheduler,
    SyncDispatchUnsupported,
    Closed,
    Timeout,
}

impl Display for AsyncResolveLockScheduleError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyTxnStatus => write!(f, "async resolve lock task has empty txn status"),
            Self::MissingScheduler => write!(f, "async resolve lock scheduler is not injected"),
            Self::SyncDispatchUnsupported => {
                write!(
                    f,
                    "async resolve lock scheduler does not support sync dispatch"
                )
            }
            Self::Closed => write!(f, "async resolve lock scheduler queue is closed"),
            Self::Timeout => write!(f, "async resolve lock scheduler queue dispatch timed out"),
        }
    }
}

impl StdError for AsyncResolveLockScheduleError {}

impl From<AsyncResolveLockScheduleError> for Error {
    fn from(err: AsyncResolveLockScheduleError) -> Self {
        Error::from(ErrorInner::Other(Box::new(err)))
    }
}
