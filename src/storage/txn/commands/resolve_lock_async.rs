// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

// #[PerformanceCriticalPath]
use collections::HashMap;
use txn_types::{Key, TimeStamp};

use crate::storage::{
    txn::{
        async_batch_resolve_lock::AsyncResolveLockTask,
        commands::{Command, CommandExt, ReadCommand, TypedCommand},
        ProcessResult, Result,
    },
    Snapshot, Statistics,
};

command! {
    /// Dispatch a region-level resolve lock request to the async batch worker.
    ResolveLockAsync:
        cmd_ty => (),
        display => "kv::resolve_lock_async", (),
        content => {
            /// Maps lock_ts to commit_ts. See ./resolve_lock.rs for details.
            txn_status: HashMap<TimeStamp, TimeStamp>,
        }
}

impl CommandExt for ResolveLockAsync {
    ctx!();
    tag!(resolve_lock);
    request_type!(KvResolveLock);
    property!(readonly);
    property!(is_sys_cmd);

    fn write_bytes(&self) -> usize {
        0
    }

    gen_lock!(empty);
}

#[maybe_async::async_trait]
impl<S: Snapshot + 'static> ReadCommand<S> for ResolveLockAsync {
    #[maybe_async]
    async fn process_read(
        self,
        _snapshot: S,
        _statistics: &mut Statistics,
    ) -> Result<ProcessResult> {
        Ok(ProcessResult::AsyncResolveLockTask {
            task: AsyncResolveLockTask::new(self.ctx, self.txn_status),
        })
    }
}
