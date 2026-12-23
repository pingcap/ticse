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
    path::PathBuf,
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use cdc::recv_timeout;
use futures::{SinkExt, executor::block_on};
use grpcio::{ChannelBuilder, EnvBuilder, WriteFlags};
use kvengine::table::sstable::BlockCacheType;
use kvproto::cdcpb::{
    ChangeDataClient, ChangeDataRequest, ChangeDataRequestRegister, EventLogType,
};
use pd_client::PdClient;
use security::SecurityConfig;
use test_cloud_server::{
    ServerClusterBuilder, TikvWorkerOptions, alloc_node_id,
    client::{ClusterClientOptions, MutateOptions, TxnWriteMethod},
    must_wait,
    oss::prepare_dfs,
};
use test_pd_client::PdWrapper;
use tikv_util::{config::ReadableDuration, future::block_on_timeout};

use crate::cases::{
    cfg_notify_once, i_to_keyspace_key,
    test_local_file_gc::{kvengine_txn_dirs, list_files_with_ext_in_dirs},
};

/// Local file GC must keep a transaction chunk file while the snapshot of an
/// incremental scan can still read it, even if the chunk was flushed and is
/// older than the GC timeout.
#[test]
fn test_cdc_incremental_scan_reads_txn_file_after_flush_and_gc() {
    const KEYSPACE_ID: u32 = 10;
    const ENTRY_COUNT: usize = 100;
    // The deadline of an incremental scan is two thirds of this timeout.
    const GC_TIMEOUT: Duration = Duration::from_secs(6);
    const GC_TICK: Duration = Duration::from_millis(100);

    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test");
    let pd_wrapper = PdWrapper::new_test(1, &SecurityConfig::default(), None);
    let node_id = alloc_node_id();
    let mut cluster = ServerClusterBuilder::new(vec![node_id], |_, cfg| {
        cfg.dfs = dfs_config.clone();
        cfg.cdc.enable = true;
        cfg.storage.check_backup_ts = false;
        cfg.raft_store.local_file_gc_timeout = ReadableDuration(GC_TIMEOUT);
        cfg.raft_store.local_file_gc_tick_interval = ReadableDuration(GC_TICK);
        // Read every block from its file.
        cfg.kvengine.block_cache_type = BlockCacheType::None;
    })
    .pd(pd_wrapper)
    .build();
    cluster.start_tikv_workers(vec![alloc_node_id()], TikvWorkerOptions::default());
    cluster.wait_region_replicated(&[], 1);

    let mut client = cluster.new_client_opt(ClusterClientOptions {
        txn_file_max_chunk_size: Some(1024),
        ..Default::default()
    });
    client.split_keyspace(KEYSPACE_ID);
    let gen_key = i_to_keyspace_key(KEYSPACE_ID);
    client
        .try_put_kv(
            0..ENTRY_COUNT,
            &gen_key,
            |i: usize| format!("value_{:03}", i).into_bytes().repeat(3),
            MutateOptions {
                write_method: TxnWriteMethod::FileBased,
                ..Default::default()
            },
        )
        .unwrap();
    // GC measures the age of the chunks from a moment before this one.
    let committed = Instant::now();
    let txn_dirs = kvengine_txn_dirs(cluster.get_node_config(node_id));
    let list_chunk_files = || -> Vec<PathBuf> { list_files_with_ext_in_dirs(&txn_dirs, "txn") };
    let chunk_files = list_chunk_files();
    assert!(chunk_files.len() > 1, "test setup created too few chunks");

    // Let the chunks age in the memtable, so that they pass the GC timeout
    // before the scan started below reaches its deadline.
    thread::sleep(GC_TIMEOUT - Duration::from_secs(1));

    // Hold an incremental scan that has the memtable in its snapshot, but has
    // not read the transaction file yet.
    let region = client.get_region_by_key(&gen_key(0));
    let region_id = region.id;
    let (scan_started, _scan_guard) = cfg_notify_once("cdc_incremental_scan_start");
    let env = Arc::new(EnvBuilder::new().cq_count(1).build());
    let channel =
        ChannelBuilder::new(env.clone()).connect(&cluster.get_node_config(node_id).server.addr);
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
    let resume_scan = block_on_timeout(scan_started, Duration::from_secs(10))
        .expect("CDC scanner did not reach cdc_incremental_scan_start")
        .expect("CDC scanner failpoint callback was dropped");
    assert_eq!(list_chunk_files().len(), chunk_files.len());

    // Flush the memtable, so that the shard no longer refers to the chunks, and
    // let GC run past their timeout.
    cluster.flush_memtable(region_id).unwrap();
    assert!(cluster.wait_for_memtable_flushed(region_id, Duration::from_secs(2)));
    thread::sleep((GC_TIMEOUT + GC_TICK * 10).saturating_sub(committed.elapsed()));
    let removed = chunk_files.iter().filter(|path| !path.exists()).count();

    // The scan reads the transaction file through its snapshot.
    resume_scan.send(()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut committed_rows = 0;
    let mut initialized = false;
    while !initialized {
        assert!(Instant::now() < deadline, "the scan did not finish");
        let Some(event) = recv_timeout(&mut resp_rx, Duration::from_secs(1)).unwrap() else {
            continue;
        };
        for event in event.expect("CDC event feed failed").get_events() {
            assert!(
                !event.has_error(),
                "the scan failed after GC removed {} chunk files: {:?}",
                removed,
                event.get_error()
            );
            for row in event.get_entries().get_entries() {
                match row.get_type() {
                    EventLogType::Committed => committed_rows += 1,
                    EventLogType::Initialized => initialized = true,
                    ty => panic!("unexpected row type {:?}", ty),
                }
            }
        }
    }
    assert_eq!(committed_rows, ENTRY_COUNT);
    assert_eq!(removed, 0, "GC removed chunk files in use");

    // The files are garbage once the scan has dropped its snapshot.
    must_wait(
        || chunk_files.iter().all(|path| !path.exists()),
        10,
        || format!("GC kept unused chunk files: {:?}", list_chunk_files()),
    );
    cluster.stop();
    oss.shutdown();
}
