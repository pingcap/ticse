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

use std::{sync::Arc, time::Duration};

use chrono::Utc;
use cloud_worker::native_br::{test_utils::NativeBrSvcClient, v1x::TaskState};
use pd_client::PdClient;
use rand::{Rng, SeedableRng, rngs::StdRng};
use security::{RestfulClient, SecurityManager};
use test_cloud_server::{
    ServerClusterBuilder, TikvWorkerOptions, TryWaiter, alloc_node_id_vec, keyspace::make_row_key,
    oss::prepare_dfs,
};
use test_pd_client::TestPdControlServer;
use tikv_util::info;
use tokio::runtime::Runtime;

use crate::{env_param, init_logger};

#[test]
fn test_random_scheduled_online_pack_restores_each_snapshot() {
    const SOURCE: u32 = 1;
    const KEY_COUNT: usize = 32;

    init_logger();
    let seed = env_param("SCHEDULED_PACK_SEED", rand::random::<u64>());
    let mut rng = StdRng::seed_from_u64(seed);
    info!("scheduled online pack random workload"; "seed" => seed);

    // Give each scheduled snapshot its own empty restore destination.
    let runtime = Runtime::new().unwrap();
    let _enter = runtime.enter();
    let (_dir, _oss, dfs_config) = prepare_dfs("scheduled_online_pack_");
    let mut cluster = ServerClusterBuilder::new(alloc_node_id_vec(3), |_, conf| {
        conf.dfs = dfs_config.clone();
        conf.raft_store.enable_inner_key_offset = true;
    })
    .build();
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();
    for id in [SOURCE, 2, 3] {
        runtime.block_on(cluster.keyspace_manager().create_single_keyspace(
            id,
            format!("ks{id}"),
            &Default::default(),
            false,
        ));
        client.split_keyspace(id);
    }
    let key = |id, i: usize| make_row_key(id, 1, &i.to_be_bytes());
    let first_ts = client.put_kv(
        0..KEY_COUNT,
        |i| key(SOURCE, i),
        |i| i.to_be_bytes().to_vec(),
    );

    // Install one recurring schedule through the worker's HTTP API.
    let pd = cluster.get_pd_client();
    let control = TestPdControlServer::start(&runtime, pd.clone(), |name| {
        name.strip_prefix("ks").and_then(|id| id.parse().ok())
    });
    cluster.start_tikv_workers(
        alloc_node_id_vec(1),
        TikvWorkerOptions {
            packed_backup_schedule_enabled: true,
            pd_control_endpoints: Some(vec![control.endpoint().to_owned()]),
            ..Default::default()
        },
    );
    let endpoints = cluster.tikv_worker_endpoints();
    let security = Arc::new(SecurityManager::default());
    let api = NativeBrSvcClient::new(
        pd.get_cluster_id().unwrap(),
        endpoints.clone(),
        security.clone(),
    )
    .unwrap();
    let schedules = RestfulClient::new("schedule", endpoints, security).unwrap();
    let config = serde_json::json!({"keyspaces": {"ks1": {
        "start_time": Utc::now().format("%Y-%m-%dT%H:%M:00Z").to_string(),
        "interval_minutes": 1
    }}});
    runtime
        .block_on(schedules.put::<_, serde_json::Value>("api/v1/x/packed_backup_schedule", &config))
        .unwrap();

    // Overwrite and delete random ranges while the scheduler captures two slots.
    // Keep key zero as a permanent row so an empty restore always fails.
    let backups = TryWaiter::timeout(180)
        .interval_dur(Duration::from_millis(250))
        .must_wait_result(
            || {
                let start = rng.gen_range(1..KEY_COUNT);
                let range = start..rng.gen_range(start + 1..=KEY_COUNT);
                if rng.gen_bool(0.3) {
                    client.del_kv(range, |i| key(SOURCE, i));
                } else {
                    let value = rng.r#gen::<u64>().to_be_bytes();
                    client.put_kv(range, |i| key(SOURCE, i), |_| value.to_vec());
                }
                let listed = runtime
                    .block_on(api.list_packed_backups(&[SOURCE], first_ts.into_inner()))
                    .unwrap();
                if listed.data.len() >= 2 {
                    Ok(listed.data)
                } else {
                    Err(listed.data.len())
                }
            },
            || format!("expected two scheduled packs for ks1, seed {seed}, published count"),
        );
    assert!(backups[0].backup_ts < backups[1].backup_ts);

    // Check every possible row, including tombstones, at each pack's timestamp.
    for (backup, target) in backups.iter().zip([2u32, 3]) {
        assert_eq!(backup.keyspace_id, SOURCE);
        let task_id = u64::from(target);
        runtime
            .block_on(api.restore_packed_backup(
                task_id,
                &backup.path,
                &format!("ks{target}"),
                None,
            ))
            .unwrap();
        TryWaiter::timeout(60)
            .interval_dur(Duration::from_millis(250))
            .must_wait(
                || {
                    let task = runtime.block_on(api.get_task_status(task_id)).unwrap();
                    assert!(
                        !matches!(task.state(), TaskState::Error { .. }),
                        "restore failed: {:?}",
                        task.state()
                    );
                    task.state().is_done()
                },
                || format!("restore of {} timed out, seed {seed}", backup.path),
            );
        let read_ts = client.get_ts().into_inner();
        for i in 0..KEY_COUNT {
            let expected = client
                .get_key_version(&key(SOURCE, i), backup.backup_ts)
                .unwrap();
            let actual = client.get_key_version(&key(target, i), read_ts).unwrap();
            assert_eq!(
                actual, expected,
                "seed {seed}, pack {}, key {i}",
                backup.path
            );
        }
    }
}
