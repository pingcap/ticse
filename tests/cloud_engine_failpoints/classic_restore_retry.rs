// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    sync::{Arc, Condvar, Mutex, mpsc},
    time::Duration,
};

use futures::executor::block_on;

use crate::classic_restore_retry_util::*;

const BEFORE_APPLY: &str = "classic_restore_before_apply";
const DUPLICATE: &str = "classic_restore_duplicate_preprocessed";

struct ApplyBarrier {
    entered: mpsc::Receiver<()>,
    released: Arc<(Mutex<bool>, Condvar)>,
}

impl ApplyBarrier {
    fn new() -> Self {
        let (tx, entered) = mpsc::channel();
        let released = Arc::new((Mutex::new(false), Condvar::new()));
        let wait = released.clone();
        fail::cfg_callback(BEFORE_APPLY, move || {
            tx.send(()).unwrap();
            let (lock, ready) = &*wait;
            let mut released = lock.lock().unwrap();
            while !*released {
                released = ready.wait(released).unwrap();
            }
        })
        .unwrap();
        Self { entered, released }
    }

    fn wait(&self) {
        self.entered
            .recv_timeout(WAIT_TIMEOUT)
            .expect("original request did not reach Apply");
    }

    fn release(&self) {
        let (lock, ready) = &*self.released;
        *lock.lock().unwrap() = true;
        ready.notify_all();
    }
}

impl Drop for ApplyBarrier {
    fn drop(&mut self) {
        self.release();
        fail::remove(BEFORE_APPLY);
        fail::remove(DUPLICATE);
    }
}

fn assert_callbacks_pending(
    original: &mut grpcio::ClientUnaryReceiver<kvproto::import_sstpb::IngestResponse>,
    duplicate: &mut grpcio::ClientUnaryReceiver<kvproto::import_sstpb::IngestResponse>,
) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        assert!(
            tokio::time::timeout(
                Duration::from_millis(300),
                futures::future::select(original, duplicate),
            )
            .await
            .is_err(),
            "a restore callback completed before the original Apply"
        );
    });
}

#[test]
fn test_restore_duplicate_waits_for_original_apply() {
    let (mut cluster, nodes, mut worker) = cluster_with_worker(1);
    let (client, request) = restore_request(&cluster, b"a", 5);
    let region_id = request.get_context().get_region_id();
    let first = build_output(&cluster, &request, &[b"a"]);
    let duplicate = build_output(&cluster, &request, &[b"a"]);
    let barrier = ApplyBarrier::new();
    let (duplicate_tx, duplicate_rx) = mpsc::channel();
    fail::cfg_callback(DUPLICATE, move || duplicate_tx.send(()).unwrap()).unwrap();

    // Both requests acquire their routing snapshots before Apply is paused;
    // otherwise the second snapshot's read-index can wait on the first Apply.
    let mut original_rpc = start_restore(&client, &request);
    let first_reply = worker.next_request(&mut original_rpc);
    let mut duplicate_rpc = start_restore(&client, &request);
    let duplicate_reply = worker.next_request(&mut duplicate_rpc);
    reply_output(first_reply, &first);
    barrier.wait();
    reply_output(duplicate_reply, &duplicate);
    duplicate_rx
        .recv_timeout(WAIT_TIMEOUT)
        .expect("duplicate did not reach committed preprocess");

    // These checks happen after both requests passed committed preprocessing.
    // Neither callback may acknowledge the task while its first Apply is paused.
    assert_callbacks_pending(&mut original_rpc, &mut duplicate_rpc);
    let shard = cluster.get_kvengine(nodes[0]).get_shard(region_id).unwrap();
    assert!(
        !shard
            .get_all_sst_files()
            .contains(&first.outputs[0].file_id)
    );
    assert!(
        !shard
            .get_all_sst_files()
            .contains(&duplicate.outputs[0].file_id)
    );
    barrier.release();
    for response in [
        block_on(original_rpc).unwrap(),
        block_on(duplicate_rpc).unwrap(),
    ] {
        assert!(!response.has_error(), "{:?}", response);
    }
    assert!(
        shard
            .get_all_sst_files()
            .contains(&first.outputs[0].file_id)
    );
    assert!(
        !shard
            .get_all_sst_files()
            .contains(&duplicate.outputs[0].file_id)
    );
    assert_versions(&cluster, &nodes, region_id, &[b"a"]);
    restore_output(&mut worker, &client, &request, &duplicate);
    worker.assert_request_count(3);
    drop(shard);
    drop(barrier);
    cluster.stop();
}
