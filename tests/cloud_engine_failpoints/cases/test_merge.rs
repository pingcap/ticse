// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    mem,
    sync::atomic::{AtomicUsize, Ordering},
    thread,
    thread::JoinHandle,
    time::Duration,
};

use test_cloud_server::{client::ClusterClient, ServerCluster};
use tikv_util::{info, time::Instant};

use crate::cases::{alloc_node_id_vec, i_to_key, i_to_val};

// Test for the scenario that prepare merge & rollback merge have write conflict
// on pending merge state.
// See https://github.com/tidbcloud/cloud-storage-engine/issues/664
#[test]
fn test_merge_pending_state_conflict() {
    const TEST_DURATION: Duration = Duration::from_secs(10);
    const APPLY_DELAY: &str = "sleep(100)"; // Used for `exec_rollback_merge_fp`.

    const WAIT_MS: u64 = 500;

    let schedule_merge_error_fp = "on_schedule_merge_error";
    let on_rollback_merge_fp = "on_rollback_merge";
    let preprocess_rollback_merge_fp = "preprocess_rollback_merge";
    let on_follower_exec_rollback_merge_fp = "on_follower_exec_rollback_merge";
    let apply_finish_for_before_send_fp = "apply_finish_for_before_send";

    test_util::init_log_for_test();
    let node_ids = alloc_node_id_vec(3);
    let mut cluster = ServerCluster::new(node_ids.clone(), |_, _| {});
    cluster.wait_region_replicated(&[], 3);
    let pd_client = cluster.get_pd_client();
    pd_client.disable_default_operator();

    let mut client = cluster.new_client();
    let split_key = i_to_key(5);
    client.split(&split_key);
    cluster.wait_pd_region_count(2);

    client.put_kv(0..10, i_to_key, i_to_val);

    fail::cfg(schedule_merge_error_fp, "return").unwrap();

    let handle = spawn_merge(
        cluster.new_client(),
        i_to_key(0),
        i_to_key(10),
        TEST_DURATION,
    );

    // Delay the apply of rollback merge.
    // fail::cfg(on_rollback_merge_fp, "pause").unwrap();
    fail::cfg(on_follower_exec_rollback_merge_fp, APPLY_DELAY).unwrap();
    // fail::cfg(apply_finish_for_before_send_fp, "3*sleep(100)").unwrap();
    // fail::cfg(on_rollback_merge_fp, "1*sleep(2000)").unwrap();
    // fail::cfg(preprocess_rollback_merge_fp, "pause").unwrap();
    // client.try_merge(&i_to_key(0), &i_to_key(10));
    // client.put_kv(10..20, i_to_key, i_to_val);
    // thread::sleep(Duration::from_millis(WAIT_MS));

    // client.try_merge(&i_to_key(0), &i_to_key(10));
    // thread::sleep(Duration::from_millis(WAIT_MS));
    // thread::sleep(Duration::from_millis(WAIT_MS));

    // fail::cfg(on_rollback_merge_fp, "off").unwrap();
    // fail::cfg(exec_rollback_merge_fp, "off").unwrap();
    // fail::cfg(apply_finish_for_before_send_fp, "off").unwrap();
    // thread::sleep(Duration::from_millis(WAIT_MS));
    // fail::cfg(preprocess_rollback_merge_fp, "off").unwrap();
    // thread::sleep(Duration::from_millis(WAIT_MS));

    // fail::remove(schedule_merge_error_fp);
    // fail::remove(on_rollback_merge_fp);
    // fail::remove(preprocess_rollback_merge_fp);

    // client.merge(&i_to_key(0), &i_to_key(10));

    handle.join().unwrap();

    cluster.wait_pd_region_count(1);
    client.verify_data_with_ref_store();
    cluster.stop();
}

fn spawn_merge(
    mut client: ClusterClient,
    mut source_key: Vec<u8>,
    mut target_key: Vec<u8>,
    duration: Duration,
) -> JoinHandle<()> {
    let merge_counter = AtomicUsize::new(0);
    std::thread::spawn(move || {
        let start_time = Instant::now();
        while start_time.saturating_elapsed() < duration {
            client.try_merge(&source_key, &target_key);
            merge_counter.fetch_add(1, Ordering::SeqCst);

            // mem::swap(&mut source_key, &mut target_key);
        }
        info!(
            "merge thread exit, merge counter {}",
            merge_counter.load(Ordering::Relaxed)
        );
    })
}
