// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use super::*;

#[test]
fn test_terminal_result_schedules_pending_compaction() {
    let (engine, _) =
        crate::test_engine::new_test_engine_opt_with_custom_options(false, 4096, "", |opts| {
            opts.num_compactors = 1;
        });
    let (_tx, rx) = tikv_util::mpsc::unbounded();
    let mut runner = CompactRunner::new(engine.engine.clone(), rx);
    let pending = IdVer::new(1, 1);
    // Consume the pending entry without spawning a background compaction, so
    // the test observes only whether the completion path schedules the queue.
    runner.paused_seq.insert(pending, u64::MAX);

    for (task_id, error) in [
        (1, FallbackLocalCompactorDisabled),
        (2, CompactionNotRetryable("test failure".to_owned())),
    ] {
        let running = IdVer::new(40 + task_id, 7);
        runner.running.insert(
            running,
            RunningCompaction {
                task_id,
                obsolete: false,
            },
        );
        runner.pending.insert(pending);

        runner.compaction_finished(running, task_id, Some(Err(error)));

        assert!(!runner.running.contains_key(&running));
        assert!(!runner.pending.contains(&pending));
    }
}
