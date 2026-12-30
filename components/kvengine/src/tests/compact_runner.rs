// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use super::*;

#[test]
fn test_terminal_result_schedules_pending_compaction() {
    let (engine, _) =
        crate::test_engine::new_test_engine_opt_with_custom_options(false, 4096, "", |opts| {
            opts.num_compactors = 1;
            opts.for_restore = true;
        });
    let (_tx, rx) = tikv_util::mpsc::unbounded();
    let mut runner = CompactRunner::new(engine.engine.clone(), rx);
    let shard = engine.get_shard(1).unwrap();
    shard.set_active(true);
    let id_ver = shard.id_ver();
    // Consume the pending entry without spawning a background compaction, so
    // the test observes only whether the completion path schedules the queue.
    runner.paused_seq.insert(id_ver, u64::MAX);

    for (task_id, error) in [
        (1, FallbackLocalCompactorDisabled),
        (2, CompactionNotRetryable("test failure".to_owned())),
    ] {
        shard.set_compacting(true);
        runner.running.insert(
            id_ver,
            RunningCompaction {
                task_id,
                obsolete: false,
                destination: CompactionDestination::Local,
            },
        );
        runner.enqueue(id_ver);

        runner.compaction_finished(
            id_ver,
            task_id,
            CompactionOutcome::Completed {
                result: Some(Err(error)),
                columnar_gc_schema: None,
            },
        );

        assert!(!runner.running.contains_key(&id_ver));
        assert!(!runner.pending.contains_key(&id_ver));
        assert!(!shard.is_compacting());
    }
}
