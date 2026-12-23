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
    collections::BTreeMap,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

use cdc::recv_timeout;
use futures::{SinkExt, executor::block_on};
use grpcio::{ChannelBuilder, EnvBuilder, WriteFlags};
use kvengine::{table::sstable::BlockCacheType, txn_chunk_manager::parse_txn_chunk_id};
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

/// GC must keep a transaction chunk file while the snapshot of an incremental
/// scan can still read it, even if the memtable was flushed and the chunk is
/// older than the GC timeout.
#[test]
fn test_cdc_incremental_scan_reads_txn_file_after_flush_and_gc() {
    const KEYSPACE_ID: u32 = 10;
    const ENTRY_COUNT: usize = 100;

    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test");
    let pd_wrapper = PdWrapper::new_test(1, &SecurityConfig::default(), None);
    let node_id = alloc_node_id();
    let mut cluster = ServerClusterBuilder::new(vec![node_id], |_, cfg| {
        cfg.dfs = dfs_config.clone();
        cfg.cdc.enable = true;
        cfg.storage.check_backup_ts = false;
        // Gives the scan a deadline of 20s, far more than this test needs. The GC
        // worker does not remove the chunks before; the test runs GC itself.
        cfg.raft_store.local_file_gc_timeout = ReadableDuration::secs(30);
        cfg.raft_store.local_file_gc_tick_interval = ReadableDuration::secs(30);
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
    let gen_value = |i: usize| format!("value_{:03}", i).into_bytes().repeat(3);
    client
        .try_put_kv(
            0..ENTRY_COUNT,
            &gen_key,
            gen_value,
            MutateOptions {
                write_method: TxnWriteMethod::FileBased,
                ..Default::default()
            },
        )
        .unwrap();
    let txn_dirs = kvengine_txn_dirs(cluster.get_node_config(node_id));
    let chunk_files: Vec<(u64, PathBuf)> = list_files_with_ext_in_dirs(&txn_dirs, "txn")
        .into_iter()
        .map(|path| {
            let name = path.file_name().unwrap().to_str().unwrap();
            (parse_txn_chunk_id(name).unwrap(), path)
        })
        .collect();
    assert!(chunk_files.len() > 1, "test setup created too few chunks");

    // Hold an incremental scan that has the memtable in its snapshot. It has to
    // read the transaction file again after the hold.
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

    // Flush the memtable, so that the shard no longer refers to the chunks.
    let kv = cluster.get_kvengine(node_id);
    let shard = kv.get_shard(region_id).unwrap();
    assert_eq!(shard.get_txn_chunks().len(), chunk_files.len());
    cluster.flush_memtable(region_id).unwrap();
    must_wait(
        || shard.get_txn_chunks().is_empty(),
        10,
        || "the memtable was not flushed".to_owned(),
    );

    // Run GC as if the chunks had passed the timeout. Only the scan keeps them.
    let gc_chunks = || {
        let manager = kv.get_txn_chunk_manager();
        for (id, _) in &chunk_files {
            manager.gc_chunk_file(*id, Duration::ZERO, kv.get_engine_id());
        }
        chunk_files
            .iter()
            .filter(|(_, path)| !path.exists())
            .count()
    };
    let removed = gc_chunks();

    // The scan reads the transaction file through its snapshot.
    resume_scan.send(()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut committed_rows = BTreeMap::new();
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
                    EventLogType::Committed => {
                        committed_rows.insert(row.get_key().to_vec(), row.get_value().to_vec());
                    }
                    EventLogType::Initialized => initialized = true,
                    ty => panic!("unexpected row type {:?}", ty),
                }
            }
        }
    }
    let expected_rows: BTreeMap<_, _> = (0..ENTRY_COUNT)
        .map(|i| (gen_key(i), gen_value(i)))
        .collect();
    assert_eq!(committed_rows, expected_rows);
    assert_eq!(removed, 0, "GC removed chunk files in use");

    // The files are garbage once the scan has dropped its snapshot.
    must_wait(
        || gc_chunks() == chunk_files.len(),
        20,
        || "GC kept unused chunk files".to_owned(),
    );
    cluster.stop();
    oss.shutdown();
}
