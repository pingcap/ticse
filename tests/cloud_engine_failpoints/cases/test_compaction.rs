// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2023 PingCAP, Inc.

use std::{thread, time::Duration};

use futures::executor::block_on;
use pd_client::PdClient;
use test_cloud_server::{ServerCluster, must_wait};
use tikv_util::{
    config::{ReadableDuration, ReadableSize},
    defer,
};

use super::{FailpointGuard, cfg_notify_once, i_to_key, i_to_keyspace_key, i_to_val};
use crate::cases::alloc_node_id;

#[test]
fn test_retry_failed_flush() {
    for flush_fp in [
        "kvengine_flush_normal",
        "rfstore::util::alloc_id_async_timeout",
    ] {
        let node_id = alloc_node_id();
        let mut cluster = ServerCluster::new(vec![node_id], |_, cfg| {
            cfg.rocksdb.writecf.write_buffer_size = ReadableSize::kb(16);
        });

        let mut client = cluster.new_client();
        let region_id = client.get_region_id(&[]);
        fail::cfg(flush_fp, "return").unwrap();
        client.put_kv(0..100, i_to_key, i_to_val);
        client.put_kv(100..200, i_to_key, i_to_val);
        thread::sleep(Duration::from_secs(1));
        assert_eq!(
            cluster
                .get_kvengine(node_id)
                .get_shard_stat(region_id)
                .l0_table_count,
            0
        );
        fail::remove(flush_fp);
        must_wait(
            || {
                cluster
                    .get_kvengine(node_id)
                    .get_shard_stat(region_id)
                    .l0_table_count
                    > 0
            },
            3,
            || "failed to flush memtables in time".to_string(),
        );
        cluster.stop();
    }
}

#[test]
fn test_resume_failed_compaction() {
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, cfg| {
        cfg.rocksdb.writecf.write_buffer_size = ReadableSize::kb(4);
        cfg.raft_store.peer_long_check_interval = ReadableDuration::millis(500);
    });
    let compact_fp = "kvengine_compact";
    fail::cfg(compact_fp, "return").unwrap();
    let mut client = cluster.new_client();
    let region_id = client.get_region_id(&[]);
    for i in 0..10 {
        client.put_kv(i * 100..(i + 1) * 100, i_to_key, i_to_val);
    }
    let kv = cluster.get_kvengine(node_id);
    let stats = kv.get_shard_stat(region_id);
    assert!(stats.compaction_score > 1.0);
    fail::remove(compact_fp);
    must_wait(
        || kv.get_shard_stat(region_id).compaction_score == 0.0,
        10,
        || "failed to resume compaction in time".to_string(),
    );
    cluster.stop();
}

#[rstest::rstest]
#[case::legacy(None)]
#[case::local_first(std::num::NonZeroUsize::new(1))]
fn test_reactivated_shard_resumes_after_obsolete_compaction(
    #[case] local_limit: Option<std::num::NonZeroUsize>,
) {
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], move |_, cfg| {
        cfg.kvengine.num_local_compactors = local_limit;
        cfg.rocksdb.writecf.write_buffer_size = ReadableSize::kb(4);
        // Completion must resume compaction without the periodic retry.
        cfg.raft_store.peer_long_check_interval = ReadableDuration::secs(3600);
    });

    // Accumulate flushed L0 files before allowing the first compaction to start.
    let trigger_guard = FailpointGuard::new().cfg("before_engine_trigger_compact", "return");
    let mut client = cluster.new_client();
    let region_id = client.get_region_id(&[]);
    for i in 0..10 {
        client.put_kv(i * 100..(i + 1) * 100, i_to_key, i_to_val);
    }
    cluster.flush_memtable(region_id).unwrap();
    assert!(cluster.wait_for_memtable_flushed(region_id, Duration::from_secs(10)));
    let kv = cluster.get_kvengine(node_id);
    assert!(kv.get_shard_stat(region_id).compaction_score > 1.0);

    // Hold the old task before it performs compaction, then discard its result.
    let (mut started, _start_guard) = cfg_notify_once("before_kvengine_compact");
    let _failure_guard = FailpointGuard::new().cfg("kvengine_compact", "1*return");
    kv.trigger_compact(kv.get_shard(region_id).unwrap().id_ver());
    let mut resume = None;
    must_wait(
        || {
            resume = started.try_recv().ok();
            resume.is_some()
        },
        10,
        || "first compaction did not start".to_string(),
    );

    // Queue Clear before Finish and suppress the reactivation request so
    // the obsolete completion must requeue the published priority.
    let id_ver = kv.get_shard(region_id).unwrap().id_ver();
    kv.set_shard_active(id_ver, false, None);
    kv.set_shard_active(id_ver, true, None);
    drop(trigger_guard);
    resume.unwrap().send(()).unwrap();

    must_wait(
        || kv.get_shard_stat(region_id).compaction_score == 0.0,
        10,
        || "reactivated shard did not resume after obsolete compaction".to_string(),
    );
    client.verify_data_with_ref_store();
    cluster.stop();
}

// A failed file-GC compaction must be atomic: it drops nothing on failure and
// the leader tick keeps retrying until it succeeds. `kvengine_compact` fails
// every compaction (it returns before the priority match, so file-GC is
// included too), so the tombstone-heavy file stays intact while the failpoint
// is set, then drops once it is removed.
#[test]
fn test_resume_failed_file_gc_compaction() {
    // Keep normal disk space independent of the host, including after recovery.
    let _disk_space =
        FailpointGuard::new().cfg("mock_disk_space_stats", "return(1000000000,500000000)");
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, cfg| {
        cfg.raft_store.file_gc_compaction_check_tick_interval = ReadableDuration::millis(100);
        cfg.raft_store.peer_long_check_interval = ReadableDuration::millis(500);
        cfg.kvengine.file_gc_compaction_min_interval = ReadableDuration::secs(0);
    });
    // Use a registered keyspace so the GC safe point can be set through PD
    // below, rather than injected into the engine cache directly.
    let keyspace_id =
        block_on(cluster.create_keyspace(&Default::default(), Duration::from_secs(10)));
    let pd_client = cluster.get_pd_client();

    let compact_fp = "kvengine_compact";
    fail::cfg(compact_fp, "return").unwrap();

    let mut client = cluster.new_client();
    client.split_keyspace(keyspace_id);
    let gen_key = i_to_keyspace_key(keyspace_id);
    // Put then delete within one mem-table generation, flush once: a single
    // tombstone-heavy L0 that only the file-GC tick can compact.
    client.put_kv(0..100, &gen_key, i_to_val);
    client.del_kv(0..100, &gen_key);
    let region_id = client.get_region_id(&gen_key(0));
    cluster.flush_memtable(region_id).unwrap();
    assert!(cluster.wait_for_memtable_flushed(region_id, Duration::from_secs(10)));
    let kv = cluster.get_kvengine(node_id);
    must_wait(
        || kv.get_shard_stat(region_id).l0_table_count > 0,
        10,
        || "flushed L0 table not visible".to_string(),
    );
    let tombs_before = kv.get_shard_stat(region_id).tombs;
    assert!(tombs_before > 0);

    // Advance the GC safe point past the deletes so the tick wants to compact.
    // Set it through PD instead of injecting the engine cache directly: the
    // store's periodic gc-states refresh re-fetches from PD, so a PD-backed
    // safe point survives the whole test instead of being wiped mid-run.
    let safe_point = client.get_ts();
    block_on(pd_client.advance_txn_safe_point(keyspace_id, safe_point)).unwrap();
    block_on(pd_client.advance_gc_safe_point(keyspace_id, safe_point)).unwrap();
    block_on(cluster.update_gc_states_immediately()).unwrap();

    // Every triggered compaction fails, so no data is dropped.
    thread::sleep(Duration::from_secs(2));
    assert_eq!(
        kv.get_shard_stat(region_id).tombs,
        tombs_before,
        "a failed file-GC compaction must not drop data"
    );

    // Once compaction can succeed, the tick resumes and the tombstones drop.
    fail::remove(compact_fp);
    must_wait(
        || kv.get_shard_stat(region_id).tombs == 0,
        60,
        || {
            format!(
                "file-GC did not resume after failure: tombs={}",
                kv.get_shard_stat(region_id).tombs
            )
        },
    );
    cluster.stop();
}

// While disk space is critically low the file-GC tick must bail at the
// low-space gate (a reclaim writes new SSTs before deleting inputs, worsening
// pressure), and it must resume once space recovers -- so the gate never wedges
// file-GC off permanently.
#[test]
fn test_file_gc_skipped_on_critical_low_space() {
    // Keep normal disk space independent of the host, including after recovery.
    let _disk_space =
        FailpointGuard::new().cfg("mock_disk_space_stats", "return(1000000000,500000000)");
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, cfg| {
        cfg.raft_store.file_gc_compaction_check_tick_interval = ReadableDuration::millis(100);
        cfg.kvengine.file_gc_compaction_min_interval = ReadableDuration::secs(0);
    });
    let keyspace_id =
        block_on(cluster.create_keyspace(&Default::default(), Duration::from_secs(10)));
    let pd_client = cluster.get_pd_client();

    let mut client = cluster.new_client();
    client.split_keyspace(keyspace_id);
    let gen_key = i_to_keyspace_key(keyspace_id);
    client.put_kv(0..100, &gen_key, i_to_val);
    client.del_kv(0..100, &gen_key);
    let region_id = client.get_region_id(&gen_key(0));
    cluster.flush_memtable(region_id).unwrap();
    assert!(cluster.wait_for_memtable_flushed(region_id, Duration::from_secs(10)));
    let kv = cluster.get_kvengine(node_id);
    must_wait(
        || kv.get_shard_stat(region_id).l0_table_count > 0,
        10,
        || "flushed L0 table not visible".to_string(),
    );
    let tombs_before = kv.get_shard_stat(region_id).tombs;
    assert!(tombs_before > 0);

    // Force the disk to read as critically low so the tick bails at the gate.
    let low_space_fp = "engine_is_critical_low_space";
    fail::cfg(low_space_fp, "return").unwrap();
    defer!(fail::remove(low_space_fp));
    let skip_count = || {
        kvengine::metrics::ENGINE_FILE_GC_COMPACTION_TRIGGER_SKIP_COUNTER
            .with_label_values(&["critical_low_space"])
            .get()
    };
    let skips_before = skip_count();

    // Advance the safe point so the tick would otherwise compact.
    let safe_point = client.get_ts();
    block_on(pd_client.advance_txn_safe_point(keyspace_id, safe_point)).unwrap();
    block_on(pd_client.advance_gc_safe_point(keyspace_id, safe_point)).unwrap();
    block_on(cluster.update_gc_states_immediately()).unwrap();

    // The gate fires (the skip counter climbs) and no data is dropped.
    must_wait(
        || skip_count() > skips_before,
        30,
        || "low-space gate never recorded a skip".to_string(),
    );
    thread::sleep(Duration::from_secs(2));
    assert_eq!(
        kv.get_shard_stat(region_id).tombs,
        tombs_before,
        "file-GC must not compact while disk space is critically low"
    );

    // Once space recovers, the tick resumes and reclaims the tombstones.
    fail::remove(low_space_fp);
    must_wait(
        || kv.get_shard_stat(region_id).tombs == 0,
        60,
        || {
            format!(
                "file-GC did not resume after low space cleared: tombs={}",
                kv.get_shard_stat(region_id).tombs
            )
        },
    );
    cluster.stop();
}

#[test]
fn test_leader_activation_waits_for_scheduled_destroy_range() {
    check_leader_transfer(Pending::Destroy);
}

#[test]
fn test_leader_activation_waits_for_scheduled_trim_before_major() {
    check_leader_transfer(Pending::TrimAfterMajor);
}

#[test]
fn test_leader_activation_does_not_repeat_scheduled_trim() {
    check_leader_transfer(Pending::TrimFile);
}

#[test]
fn test_leader_activation_waits_for_scheduled_truncate() {
    check_leader_transfer(Pending::Truncate);
}

#[derive(Clone, Copy, PartialEq)]
enum Pending {
    Destroy,
    TrimAfterMajor,
    TrimFile,
    Truncate,
}

fn check_leader_transfer(pending: Pending) {
    use std::sync::mpsc;

    use kvproto::raft_cmdpb::RaftCmdRequest;
    use rfstore::store::CustomBuilder;
    use test_cloud_server::{MajorCompactionTarget, alloc_node_id_vec};

    // Hold only background preparation. Raft and the per-region apply queue
    // must remain free to elect a leader and process the manual request.
    fn gate(name: &'static str, region: u64) -> (FailpointGuard, mpsc::Receiver<mpsc::Sender<()>>) {
        let (tx, rx) = mpsc::channel();
        let guard = FailpointGuard::new().cfg_callback(name, move || {
            if tikv_util::get_current_region() != region {
                return;
            }
            let (resume, wait) = mpsc::channel();
            if tx.send(resume).is_ok() {
                let _ = wait.recv_timeout(Duration::from_secs(60));
            }
        });
        (guard, rx)
    }

    let timeout = Duration::from_secs(15);
    let nodes = alloc_node_id_vec(3);
    let mut cluster = ServerCluster::new(nodes.clone(), |_, cfg| {
        cfg.kvengine.max_del_range_delay = ReadableDuration::millis(10);
        cfg.raft_store.peer_long_check_interval = ReadableDuration::secs(120);
    });
    cluster.wait_region_replicated(&[], 3);
    cluster.get_pd_client().disable_default_operator();
    let mut client = cluster.new_client();

    // Split a compacted SST at key 8. Only the source [8, 16) of the
    // attempted merge into [16, +inf) has an over-bound file.
    client.put_kv(0..16, i_to_key, i_to_val);
    let parent = client.get_region_id(&i_to_key(0));
    cluster.flush_memtable(parent).unwrap();
    assert!(cluster.wait_for_memtable_flushed(parent, timeout));
    let trim = matches!(pending, Pending::TrimAfterMajor | Pending::TrimFile);
    if trim {
        // Split L0 files are automatically compacted, so build an SST first.
        cluster.request_major_compaction(MajorCompactionTarget::Region(parent), false, timeout);
        must_wait(
            || {
                nodes.iter().all(|&node| {
                    let engine = cluster.get_kvengine(node);
                    engine.get_shard_stat(parent).l0_table_count == 0
                        && !engine
                            .get_shard(parent)
                            .unwrap()
                            .has_pending_manual_major_compaction()
                })
            },
            15,
            || "waiting for a compacted parent".to_owned(),
        );
        client.split(&i_to_key(16));
        cluster.wait_region_replicated(&i_to_key(16), 3);
        client.split(&i_to_key(8));
        cluster.wait_region_replicated(&i_to_key(8), 3);
    }
    let region = client.get_region_id(&i_to_key(8));
    let leader = cluster.leader_of_region(region).unwrap();
    let target = cluster.get_other_peer(region).unwrap();
    let kv = |store| cluster.get_kvengine(cluster.get_server_node_id(store).unwrap());
    let old = kv(leader.store_id);
    let new = kv(target.store_id);
    let shard = new.get_shard(region).unwrap();
    let id_ver = shard.id_ver();
    must_wait(
        || {
            nodes.iter().all(|&node| {
                let engine = cluster.get_kvengine(node);
                engine.get_shard(region).is_some_and(|s| {
                    s.id_ver() == id_ver
                        && (!trim || s.has_over_bound_data())
                        && s.get_initial_flushed()
                        && (trim || engine.get_shard_stat(region).l0_table_count > 0)
                })
            })
        },
        15,
        || "waiting for replicated inputs".to_owned(),
    );

    // With a major already committed, the merge check can still see the
    // shared file. Its trigger survives until the major clips that file.
    let mut prior = None;
    if pending == Pending::TrimAfterMajor {
        let (guard, prepare) = gate("rfstore_prepare_major_compaction", region);
        cluster.request_major_compaction(MajorCompactionTarget::Region(region), false, timeout);
        let held: Vec<_> = nodes
            .iter()
            .map(|_| prepare.recv_timeout(timeout).unwrap())
            .collect();
        prior = Some((guard, held));
    }
    let (_guard, prepare) = gate("rfstore_prepare_in_place", region);
    if trim {
        assert!(client.try_merge(&i_to_key(8), &i_to_key(16)));
    } else {
        let ctx = client.new_rpc_ctx(region, &i_to_key(8)).unwrap();
        let mut req = RaftCmdRequest::default();
        let mut builder = CustomBuilder::new();
        match pending {
            Pending::Destroy => {
                // An empty prefix avoids a conflict in ShardMeta before B can apply.
                let mut cs = kvengine::new_change_set(region, ctx.get_region_epoch().get_version());
                cs.set_property_key(kvengine::DEL_PREFIXES_KEY.to_owned());
                cs.set_property_value(b"xkey9".to_vec());
                cs.set_property_merge(true);
                builder.set_change_set(&cs);
            }
            Pending::TrimAfterMajor | Pending::TrimFile => unreachable!(),
            Pending::Truncate => {
                // Probe the Raft boundary explicitly. Restore applies locally.
                let cs = block_on(old.truncate_with_ts(&old.get_shard(region).unwrap(), u64::MAX))
                    .unwrap()
                    .unwrap();
                assert!(cs.has_truncate_ts());
                builder.set_change_set(&cs);
            }
        }
        req.mut_header().set_region_id(region);
        req.mut_header().set_peer(leader.clone());
        req.mut_header()
            .set_region_epoch(ctx.get_region_epoch().clone());
        req.set_custom_request(builder.build());
        let resp = cluster.send_raft_command(req).unwrap();
        assert!(!resp.get_header().has_error(), "{:?}", resp);
    }
    if trim {
        must_wait(
            || {
                nodes.iter().all(|&node| {
                    cluster
                        .get_kvengine(node)
                        .get_shard(region)
                        .unwrap()
                        .get_trim_over_bound()
                })
            },
            15,
            || "waiting for replicated trim trigger".to_owned(),
        );
    }
    if trim {
        // Replace the test PD's repeating merge operator before releasing
        // the prior job. A retry could otherwise change the shard version.
        cluster.transfer_leader(region, leader.clone());
    }
    drop(prior);
    let mut held_in_place = Vec::new();
    must_wait(
        || {
            old.refresh_shard_states(&old.get_shard(region).unwrap());
            held_in_place.extend(prepare.try_iter());
            held_in_place.len() == nodes.len()
        },
        15,
        || "in-place compaction did not reach preparation on every replica".to_owned(),
    );
    assert!(!shard.has_pending_manual_major_compaction());
    if trim {
        assert_eq!(shard.has_over_bound_data(), pending == Pending::TrimFile);
    }
    let before = shard.get_meta_sequence();

    // A manual major request is replicated through the write path. Only
    // the next leader can run it while the old one is awaiting apply.
    let (_major_guard, major) = gate("rfstore_prepare_major_compaction", region);
    let (starts, rx) = mpsc::channel();
    let start_hook = if pending == Pending::TrimFile {
        "kvengine_compact"
    } else {
        "major_compaction_after_input_determined"
    };
    let _start = FailpointGuard::new().cfg_callback(start_hook, move || {
        if tikv_util::get_current_region() == region {
            let _ = starts.send(());
        }
    });
    let request_major = || {
        cluster.request_major_compaction(MajorCompactionTarget::Region(region), false, timeout);
        must_wait(
            || shard.has_pending_manual_major_compaction(),
            15,
            || "new peer did not observe the manual request".to_owned(),
        );
    };
    if matches!(pending, Pending::Destroy | Pending::TrimAfterMajor) {
        request_major();
    }
    assert!(!shard.is_active());
    assert!(rx.try_recv().is_err());
    cluster.transfer_leader(region, target);
    must_wait(
        || shard.is_active() && !old.get_shard(region).unwrap().is_active(),
        15,
        || "waiting for leader activation".to_owned(),
    );
    // The injected truncate bypasses the old runner, so request the major
    // compaction after transfer.
    if pending == Pending::Truncate {
        request_major();
    }
    assert_eq!(shard.id_ver(), id_ver);
    assert_eq!(shard.get_meta_sequence(), before);
    new.trigger_compact(id_ver);
    assert_eq!(
        rx.recv_timeout(Duration::from_millis(500)),
        Err(mpsc::RecvTimeoutError::Timeout),
        "the new leader ran compaction before the scheduled ChangeSet applied",
    );

    // Applied alone must recheck demand after the metadata sequence is visible.
    drop(held_in_place);
    if pending == Pending::TrimFile {
        must_wait(
            || !shard.get_trim_over_bound() && !shard.has_over_bound_data(),
            15,
            || "original trim failed to apply".to_owned(),
        );
        assert!(rx.try_recv().is_err());
        cluster.stop();
        return;
    }

    rx.recv_timeout(timeout).unwrap();
    let held_major: Vec<_> = nodes
        .iter()
        .map(|_| major.recv_timeout(timeout).unwrap())
        .collect();
    assert!(shard.get_meta_sequence() > before);
    assert!(shard.is_compacting());
    assert!(shard.has_pending_manual_major_compaction());
    new.trigger_compact(id_ver);
    assert_eq!(
        rx.recv_timeout(Duration::from_millis(500)),
        Err(mpsc::RecvTimeoutError::Timeout),
        "the new leader ran another major compaction while the first awaited apply",
    );
    drop(held_major);
    must_wait(
        || !shard.has_pending_manual_major_compaction(),
        15,
        || "major compaction failed to apply".to_owned(),
    );
    cluster.stop();
}
