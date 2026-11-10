// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

use std::{collections::HashMap, env, path::PathBuf, sync::Arc, time::Duration};

use futures::TryStreamExt;
use kvproto::metapb;
use pd_client::{PdClient, pd_control::PdScheduleConfig};
use rand::{Rng, prelude::SliceRandom};
use rfstore::store::raft_group_backup::policy::{BackupPolicy, RAFT_GROUP_BACKUP_INTERVAL};
use security::SecurityManager;
use test_cloud_server::tidb::{PdServerMode, PdServers};
use tikv_util::{config::ReadableDuration, store::new_peer};

use crate::{env_param, init_logger, new_security_config};

#[test]
fn test_random_keyspace_watch() {
    init_logger();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(2)
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let port = loop {
        let port = test_util::alloc_port();
        if test_util::alloc_port() == port + 1 {
            break port;
        }
    };
    let servers = PdServers::new(
        PdServerMode::Normal,
        PathBuf::from(env::var("PD_BIN").expect("env PD_BIN is not set")),
        dir.path().to_owned(),
        port,
        0,
        PdScheduleConfig::default(),
        Arc::new(SecurityManager::new(&new_security_config()).unwrap()),
    );
    tikv_util::defer!({
        servers.stop_all();
    });
    runtime.block_on(async {
        servers.start(1);
        servers.must_healthy(Duration::from_secs(30)).await;
        let pd = Arc::new(servers.get_client());
        let mut store = metapb::Store::default();
        store.set_id(1);
        store.set_address("127.0.0.1:1".to_owned());
        let mut region = metapb::Region::default();
        region.set_id(2);
        region.mut_region_epoch().set_conf_ver(1);
        region.mut_region_epoch().set_version(1);
        region.mut_peers().push(new_peer(1, 3));
        pd.bootstrap_cluster(store, region).unwrap();

        // Both the RPC stream and the parsed cache start from the current image.
        let mut stream = pd.watch_keyspaces().await.unwrap();
        let initial = stream.try_next().await.unwrap().unwrap();
        assert_eq!(
            initial.len(),
            pd.get_all_keyspaces(None, None).unwrap().len()
        );
        let keyspace = initial[0].get_id();
        let policy = BackupPolicy::new(runtime.handle(), pd.clone());
        let intervals = policy.subscribe();
        let duration = Duration::from_secs(env_param("KEYSPACE_WATCH_TEST_DURATION", 30));
        let start = std::time::Instant::now();
        let choices = [Some("1s"), Some("0s"), Some("5m"), None];
        let mut rng = rand::thread_rng();
        let mut previous = None;
        let mut updates = 0;
        let mut restarts = 0;
        while start.elapsed() < duration {
            if start.elapsed() >= Duration::from_secs((restarts + 1) * 10) {
                // The existing cache must reconnect without being reconstructed.
                servers.stop_all();
                servers.start(1);
                servers.must_healthy(Duration::from_secs(30)).await;
                stream = pd.watch_keyspaces().await.unwrap();
                let image = stream.try_next().await.unwrap().unwrap();
                let meta = image.iter().find(|meta| meta.get_id() == keyspace).unwrap();
                assert_eq!(
                    meta.config
                        .get(RAFT_GROUP_BACKUP_INTERVAL)
                        .map(String::as_str),
                    previous
                );
                restarts += 1;
            }
            let value = if updates < choices.len() {
                choices[updates]
            } else {
                loop {
                    let value = *choices.choose(&mut rng).unwrap();
                    if value != previous {
                        break value;
                    }
                }
            };
            pd.patch_keyspace_config(
                keyspace,
                HashMap::from([(
                    RAFT_GROUP_BACKUP_INTERVAL.to_owned(),
                    value.map(str::to_owned),
                )]),
                None,
            )
            .await
            .unwrap();
            let expected = value
                .map(|v| v.parse::<ReadableDuration>().unwrap().0)
                .filter(|v| !v.is_zero());
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let batch = stream.try_next().await.unwrap().unwrap();
                    if batch.iter().any(|meta| {
                        meta.get_id() == keyspace
                            && meta
                                .config
                                .get(RAFT_GROUP_BACKUP_INTERVAL)
                                .map(String::as_str)
                                == value
                    }) {
                        break;
                    }
                }
                while intervals.borrow().get(&keyspace).copied() != expected {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(policy.export_enabled(keyspace), expected.is_some());
            previous = value;
            updates += 1;
            tokio::time::sleep(Duration::from_millis(rng.gen_range(20..=100))).await;
        }
        assert!(updates >= choices.len());
        assert!(restarts > 0);
        println!("KEYSPACE WATCH SUCCEED: updates={updates}, pd_restarts={restarts}");
    });
}
