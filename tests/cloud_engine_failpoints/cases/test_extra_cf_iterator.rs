// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::{Mutex, mpsc},
    thread,
    time::Duration,
};

use kvengine::{
    EXTRA_CF, TsFilterStats, UserMeta, WriteBatch, encode_extra_txn_status_key, table::InnerKey,
    test_engine::new_test_engine,
};

use crate::cases::FailpointGuard;

const AFTER_LINK_BEFORE_SIZE_UPDATE: &str = "extra_cf_after_link_before_size_update";

#[test]
fn test_pruned_extra_cf_iterator_sees_concurrent_writable_memtable_insert() {
    // Regression coverage for cloud-storage-engine#5705's pruned EXTRA_CF
    // conflict scan. An Arena skiplist publishes its node before updating the
    // size counter used by `SkipListExt::is_empty`; pause in that exact window
    // to prove the PR's Include policy cannot prune away a visible conflict.
    let (engine, _) = new_test_engine();
    let shard_id = 1;
    let raw_key = b"extra-cf-concurrent-insert";
    let start_ts = 100;
    let commit_ts = 120;

    let (reached_tx, reached_rx) = mpsc::sync_channel(1);
    let (resume_tx, resume_rx) = mpsc::sync_channel(0);
    let resume_rx = Mutex::new(resume_rx);
    let _failpoint = FailpointGuard::new().cfg_callback(AFTER_LINK_BEFORE_SIZE_UPDATE, move || {
        reached_tx.send(()).unwrap();
        // Dropping resume_tx also releases the writer if the test panics.
        let _ = resume_rx.lock().unwrap().recv();
    });

    let shard = engine.get_shard(shard_id).unwrap();
    let mut wb = WriteBatch::default();
    wb.reset(shard_id);
    wb.set_sequence(shard.get_write_sequence() + 1);
    let extra_key = encode_extra_txn_status_key(raw_key, start_ts);
    let user_meta = UserMeta::new(start_ts, commit_ts).to_array();
    wb.put(EXTRA_CF, &extra_key, &[0], 0, &user_meta, commit_ts);

    let writer_engine = engine.engine.clone();
    let writer = thread::spawn(move || writer_engine.write(&mut wb, &[]));
    reached_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("writer did not reach the EXTRA_CF publication failpoint");

    // The failpoint runs after the skiplist node is linked but before
    // user_data_size is incremented. A full iterator therefore sees the entry
    // while SkipListExt::is_empty() still reports true.
    let snap = engine.get_snap_access(shard_id).unwrap();
    let mut full_iter = snap.new_mem_table_iterator(EXTRA_CF, false);
    full_iter.seek(InnerKey::from_inner_buf(raw_key));
    let full_found = full_iter.valid() && full_iter.key().starts_with(raw_key);

    let mut stats = TsFilterStats::default();
    let mut pruned_iter = snap.build_pruned_extra_cf_iter(raw_key, start_ts, true, &mut stats);
    pruned_iter.seek(InnerKey::from_inner_buf(raw_key));
    let pruned_found = pruned_iter.valid() && pruned_iter.key().starts_with(raw_key);

    resume_tx.send(()).unwrap();
    let write_result = writer.join().unwrap();

    assert!(write_result.is_some());
    assert!(full_found, "the linked skiplist node must be visible");
    assert!(
        pruned_found,
        "the pruned iterator skipped the writable memtable based on a stale size counter"
    );
    assert_eq!(stats.candidate_memtables, 1);
    assert_eq!(stats.pruned_memtables_by_max_ts, 0);
    assert_eq!(stats.surviving_memtables, 1);
}
