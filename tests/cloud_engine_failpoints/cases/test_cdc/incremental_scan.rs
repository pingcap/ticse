// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use cdc::recv_timeout;
use futures::{executor::block_on, SinkExt};
use grpcio::{ChannelBuilder, EnvBuilder, WriteFlags};
use kvproto::cdcpb::{
    ChangeDataClient, ChangeDataRequest, ChangeDataRequestRegister, EventLogType,
};
use pd_client::PdClient;
use test_cloud_server::{alloc_node_id, must_wait, ServerCluster};
use tikv::config::TikvConfig;
use tikv_util::{config::ReadableDuration, future::block_on_timeout};

use crate::cases::{cfg_notify_once, i_to_key, i_to_val, FailpointGuard};

const ENTRY_COUNT: usize = 1_000;
const ENTRIES_PER_FLUSH: usize = 100;

fn list_sst_files(config: &TikvConfig) -> Vec<PathBuf> {
    let mut dirs = Vec::with_capacity(1 + config.kvengine.extra_dirs.len());
    dirs.push(Path::new(&config.storage.data_dir).join("db"));
    dirs.extend(config.kvengine.extra_dirs.iter().map(PathBuf::from));

    let mut files = Vec::new();
    for dir in dirs {
        files.extend(
            std::fs::read_dir(&dir)
                .unwrap_or_else(|err| {
                    panic!("failed to read kvengine directory {:?}: {}", dir, err)
                })
                .filter_map(|entry| entry.ok())
                .map(|entry| entry.path())
                .filter(|path| path.extension().is_some_and(|ext| ext == "sst")),
        );
    }
    files
}

#[test]
fn test_cdc_incremental_scan_survives_local_gc_of_compaction_inputs() {
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, cfg| {
        cfg.cdc.enable = true;
        cfg.storage.check_backup_ts = false;
        cfg.raft_store.peer_long_check_interval = ReadableDuration::millis(100);
        cfg.raft_store.local_file_gc_timeout = ReadableDuration::millis(200);
        cfg.raft_store.local_file_gc_tick_interval = ReadableDuration::millis(100);
    });

    // Keep all flushed SSTs in L0 until the CDC scanner has captured its
    // snapshot. This makes every path collected below an input of the
    // compaction that is resumed later.
    let _compact_guard = FailpointGuard::new().cfg("kvengine_compact", "return");
    let mut client = cluster.new_client();
    let region_id = client.get_region_id(&i_to_key(0));
    for start in (0..ENTRY_COUNT).step_by(ENTRIES_PER_FLUSH) {
        client.put_kv(start..start + ENTRIES_PER_FLUSH, i_to_key, i_to_val);
        cluster.flush_memtable(region_id).unwrap();
        assert!(
            cluster.wait_for_memtable_flushed(region_id, Duration::from_secs(10)),
            "memtable was not flushed for entries starting at {}",
            start
        );
    }

    let kv = cluster.get_kvengine(node_id);
    must_wait(
        || kv.get_shard_stat(region_id).compaction_score > 1.0,
        10,
        || "test setup did not create enough L0 SSTs for compaction".to_owned(),
    );

    let (scan_started, _scan_guard) = cfg_notify_once("cdc_incremental_scan_start");
    let region = client.get_region_by_id(region_id);
    let server_addr = cluster.get_node_config(node_id).server.addr.clone();
    let env = Arc::new(EnvBuilder::new().cq_count(1).build());
    let channel = ChannelBuilder::new(env)
        .keepalive_time(Duration::from_secs(1))
        .keepalive_timeout(Duration::from_secs(1))
        .connect(&server_addr);
    let cdc = ChangeDataClient::new(channel);
    let (mut req_tx, mut resp_rx) = cdc.event_feed().unwrap();

    let mut req = ChangeDataRequest::default();
    req.set_region_id(region_id);
    req.set_request_id(1);
    req.set_region_epoch(region.epoch);
    req.set_checkpoint_ts(0);
    req.mut_header()
        .set_cluster_id(cluster.get_pd_client().get_cluster_id().unwrap());
    req.set_register(ChangeDataRequestRegister::new());
    block_on(req_tx.send((req, WriteFlags::default()))).unwrap();

    // The failpoint is after CloudDeltaScanner and its iterators are created,
    // but before Iterator::set_range reads the first data block.
    let resume_scan = block_on_timeout(scan_started, Duration::from_secs(10))
        .expect("CDC scanner did not reach cdc_incremental_scan_start")
        .expect("CDC scanner failpoint callback was dropped");
    let old_ssts = list_sst_files(cluster.get_node_config(node_id));
    assert!(!old_ssts.is_empty(), "test setup did not create local SSTs");

    // Replace the scanner's SSTs, then wait until local GC has both evicted
    // their FdCache entries and removed every old path.
    fail::remove("kvengine_compact");
    must_wait(
        || old_ssts.iter().all(|path| !path.exists()),
        20,
        || {
            let remaining = old_ssts
                .iter()
                .filter(|path| path.exists())
                .collect::<Vec<_>>();
            format!("local GC did not remove old compaction inputs: {remaining:?}")
        },
    );

    resume_scan.send(()).unwrap();

    // A scanner snapshot must remain readable after its SST paths retire. On
    // the buggy implementation, Iterator::set_range reaches FdCache::get here
    // and the CDC scan worker reports NotFound instead of Initialized.
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut committed = 0;
    loop {
        assert!(
            Instant::now() < deadline,
            "CDC incremental scan did not finish; received {}/{} committed entries",
            committed,
            ENTRY_COUNT
        );
        let Some(event) = recv_timeout(&mut resp_rx, Duration::from_secs(1)).unwrap() else {
            continue;
        };
        let event = event.expect("CDC event feed failed");
        for event in event.get_events() {
            assert_eq!(event.get_region_id(), region_id);
            assert_eq!(event.get_request_id(), 1);
            assert!(
                !event.has_error(),
                "CDC incremental scan returned an error: {:?}",
                event.get_error()
            );
            for row in event.get_entries().get_entries() {
                match row.get_type() {
                    EventLogType::Committed => committed += 1,
                    EventLogType::Initialized => {
                        assert_eq!(committed, ENTRY_COUNT);
                        cluster.stop();
                        return;
                    }
                    ty => panic!("unexpected incremental scan event type: {:?}", ty),
                }
            }
        }
    }
}
