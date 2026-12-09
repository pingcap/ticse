// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    sync::{Mutex, mpsc},
    thread,
    time::Duration,
};

use api_version::ApiV2;
use futures::executor::block_on;
use kvengine::{
    EXTRA_CF, LOCK_CF, SnapAccess, WRITE_CF, encode_extra_txn_status_key, table::InnerKey,
};
use kvproto::kvrpcpb::Op;
use test_cloud_server::{ServerCluster, alloc_node_id, client::TxnMutations, util::Mutation};

use super::FailpointGuard;

const AFTER_COPY_CF_FAILPOINT: &str = "online_snapshot_after_copy_mem_table_cf";

/// When the locks are resolved relative to the capture of a snapshot.
#[derive(Clone, Copy, Debug)]
enum ResolveTime {
    /// After the snapshot is taken, before the capture copies any CF.
    BeforeCapture,
    /// While the capture is paused after copying its first CF.
    AfterFirstCfCopy,
}

#[test]
fn test_online_snapshot_capture_keeps_lock_or_record_of_concurrent_resolve() {
    for resolve_time in [ResolveTime::BeforeCapture, ResolveTime::AfterFirstCfCopy] {
        check_capture_keeps_lock_or_record(resolve_time);
    }
}

fn check_capture_keeps_lock_or_record(resolve_time: ResolveTime) {
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, _| {});
    let mut client = cluster.new_client();
    let (captured_keyspace_id, primary_keyspace_id) = (42, 43);
    client.split_keyspace(captured_keyspace_id);
    client.split_keyspace(primary_keyspace_id);
    let key = |keyspace_id: u32, name: &[u8]| {
        [ApiV2::get_txn_keyspace_prefix(keyspace_id).as_slice(), name].concat()
    };
    let put = |key: &[u8]| {
        let mut mutation = Mutation::default();
        mutation.set_op(Op::Put);
        mutation.set_key(key.to_vec());
        mutation.set_value(b"value".to_vec());
        mutation
    };

    // Commit only the primary of one transaction, so its secondary stays
    // locked until it is resolved. The primary lives in another Region, so the
    // captured shard's writable WRITE_CF and EXTRA_CF are still empty when the
    // locks are resolved.
    let primary = key(primary_keyspace_id, b"primary");
    let secondary = key(captured_keyspace_id, b"a_secondary");
    let commit_start_ts = client.get_ts();
    client
        .kv_prewrite(
            primary.clone().into(),
            None,
            TxnMutations::from_normal(vec![put(&primary), put(&secondary)]),
            commit_start_ts,
        )
        .unwrap();
    let proposed_commit_ts = client.get_ts();
    let commit_ts = client
        .kv_commit(
            TxnMutations::from_normal(vec![put(&primary)]),
            commit_start_ts,
            proposed_commit_ts,
            false,
        )
        .unwrap();

    // Leave another transaction's lock to be rolled back, which writes an
    // EXTRA_CF rollback record instead of a WRITE_CF record.
    let rolled_back = key(captured_keyspace_id, b"b_rolled_back");
    let rollback_start_ts = client.get_ts();
    client
        .kv_prewrite(
            rolled_back.clone().into(),
            None,
            TxnMutations::from_normal(vec![put(&rolled_back)]),
            rollback_start_ts,
        )
        .unwrap();

    let region_id = client.get_region_id(&secondary);
    assert_ne!(region_id, client.get_region_id(&primary));
    let engine = cluster.get_kvengine(node_id);
    let snap = engine.get_snap_access(region_id).unwrap();
    let (shard_id, shard_ver) = (snap.get_id(), snap.get_version());
    let mut resolve_locks = || {
        client
            .kv_resolve_lock(
                commit_start_ts.into_inner(),
                Some(commit_ts.into_inner()),
                secondary.clone(),
                false,
                &mut Default::default(),
            )
            .unwrap();
        client
            .kv_resolve_lock(
                rollback_start_ts.into_inner(),
                None,
                rolled_back.clone(),
                false,
                &mut Default::default(),
            )
            .unwrap();
    };

    let mem_data = match resolve_time {
        ResolveTime::BeforeCapture => {
            resolve_locks();
            snap.build_full_mem_data()
        }
        ResolveTime::AfterFirstCfCopy => {
            // Pause the capture after it copies its first CF. Closing the
            // resume sender on unwinding also releases the capture if the test
            // fails.
            let (entered_tx, entered_rx) = mpsc::sync_channel(1);
            let (resume_tx, resume_rx) = mpsc::sync_channel(1);
            let resume_rx = Mutex::new(Some(resume_rx));
            let _failpoint =
                FailpointGuard::new().cfg_callback(AFTER_COPY_CF_FAILPOINT, move || {
                    let Some(resume_rx) = resume_rx.lock().unwrap().take() else {
                        return;
                    };
                    if entered_tx.send(()).is_ok() {
                        let _ = resume_rx.recv_timeout(Duration::from_secs(30));
                    }
                });
            let capture = thread::spawn(move || snap.build_full_mem_data());
            entered_rx
                .recv_timeout(Duration::from_secs(30))
                .expect("capture did not copy its first CF");
            resolve_locks();
            resume_tx.send(()).unwrap();
            capture.join().unwrap()
        }
    };

    // The captured memtable must keep either each lock or the record that
    // resolved it. Losing both would make the branch miss a committed write.
    let restored = block_on(SnapAccess::construct_memtables(
        shard_id,
        shard_ver,
        &mem_data,
        &engine.get_txn_chunk_manager(),
        None,
    ))
    .unwrap();
    assert_eq!(restored.len(), 1);
    // A missing key reads as version 0.
    let version = |cf: usize, key: &[u8]| {
        restored[0]
            .get_cf(cf)
            .get(InnerKey::from_outer_key(key), u64::MAX, &mut Vec::new())
            .unwrap()
            .version
    };
    assert!(
        version(LOCK_CF, &secondary) != 0
            || version(WRITE_CF, &secondary) == commit_ts.into_inner(),
        "{:?}: the capture lost both the lock and the commit record",
        resolve_time
    );
    let rollback_record = encode_extra_txn_status_key(&rolled_back, rollback_start_ts.into_inner());
    assert!(
        version(LOCK_CF, &rolled_back) != 0
            || version(EXTRA_CF, &rollback_record) == rollback_start_ts.into_inner(),
        "{:?}: the capture lost both the lock and the rollback record",
        resolve_time
    );
    cluster.stop();
}
