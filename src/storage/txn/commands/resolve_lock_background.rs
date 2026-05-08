// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Command that accepts async region-level resolve lock signals.

use collections::HashMap;
use txn_types::{Key, TimeStamp};

use crate::storage::{
    txn::{
        async_resolve_lock::{
            AsyncResolveLockScheduleError, AsyncResolveLockScheduler, AsyncResolveLockTask,
        },
        commands::{Command, CommandExt, ReadCommand, TypedCommand},
        ProcessResult, Result,
    },
    Snapshot, Statistics,
};

command! {
    /// Dispatches an async region-level resolve lock signal to the scheduler background queue.
    ResolveLockBackground:
        cmd_ty => (),
        display => "kv::resolve_lock_background txn_status({:?}) | {:?}", (txn_status, ctx),
        content => {
            /// Maps lock_ts to commit_ts. If a transaction was rolled back, it is mapped to 0.
            txn_status: HashMap<TimeStamp, TimeStamp>,
            async_resolve_lock_scheduler: Option<AsyncResolveLockScheduler>,
        }
}

impl CommandExt for ResolveLockBackground {
    ctx!();
    tag!(resolve_lock_background);
    request_type!(KvResolveLock);
    property!(is_sys_cmd);
    property!(readonly);

    fn write_bytes(&self) -> usize {
        0
    }

    gen_lock!(empty);
}

impl ResolveLockBackground {
    pub fn set_async_resolve_lock_scheduler(&mut self, scheduler: AsyncResolveLockScheduler) {
        self.async_resolve_lock_scheduler = Some(scheduler);
    }

    pub fn dispatch(self, _scheduler: AsyncResolveLockScheduler) -> Result<()> {
        let _task = AsyncResolveLockTask::new(self.ctx, self.txn_status)?;
        Err(AsyncResolveLockScheduleError::SyncDispatchUnsupported.into())
    }

    pub async fn dispatch_async(self, scheduler: AsyncResolveLockScheduler) -> Result<()> {
        let task = AsyncResolveLockTask::new(self.ctx, self.txn_status)?;
        scheduler.schedule(task).await?;
        Ok(())
    }
}

#[maybe_async::async_trait]
impl<S: Snapshot + 'static> ReadCommand<S> for ResolveLockBackground {
    #[maybe_async]
    async fn process_read(
        self,
        _snapshot: S,
        _statistics: &mut Statistics,
    ) -> Result<ProcessResult> {
        let scheduler = self
            .async_resolve_lock_scheduler
            .clone()
            .ok_or(AsyncResolveLockScheduleError::MissingScheduler)?;
        self.dispatch(scheduler).await?;
        Ok(ProcessResult::Res)
    }
}
