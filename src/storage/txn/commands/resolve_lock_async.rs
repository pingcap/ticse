// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

// #[PerformanceCriticalPath]
use collections::HashMap;
use txn_types::{Key, TimeStamp};

use crate::storage::{
    txn::{
        async_batch_resolve_lock::AsyncResolveLockTask,
        commands::{Command, CommandExt, ReadCommand, TypedCommand},
        ErrorInner, ProcessResult, Result,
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
    tag!(resolve_lock_async);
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
        if self.txn_status.is_empty() {
            return Err(
                ErrorInner::Other(box_err!("resolve lock async txn_status is empty")).into(),
            );
        }
        Ok(ProcessResult::AsyncResolveLockTask {
            task: AsyncResolveLockTask::new(self.ctx, self.txn_status),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{Engine, TestEngineBuilder};

    #[test]
    fn test_process_read_rejects_empty_txn_status() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let mut statistics = Statistics::default();
        let command = match ResolveLockAsync::new(HashMap::default(), Default::default()).cmd {
            Command::ResolveLockAsync(command) => command,
            _ => unreachable!(),
        };

        let err = command.process_read(snapshot, &mut statistics).unwrap_err();
        assert!(format!("{:?}", err).contains("resolve lock async txn_status is empty"));
    }
}
