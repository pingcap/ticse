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
    collections::HashMap, env, io::Write as _, net::TcpListener, path::PathBuf, sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, bail};
use etcd_client::{Client as EtcdClient, GetOptions, Txn, TxnOp};
use futures::StreamExt;
use native_br::{
    backup::BackupConfig,
    pd_meta::{
        PdMetaProvider, PdMetaSnapshot, PdMetaWatchCache, backup_pd_keyspace_meta,
        get_prefix_range_end_for_test, pd_keyspace_meta_prefixes_for_test,
    },
};
use pd_client::{PdClient, pd_control::PdScheduleConfig};
use rand::{Rng, prelude::SliceRandom};
use rfenginepb::ClusterBackupMeta;
use security::{SecurityConfig, SecurityManager};
use tempfile::TempDir;
use test_cloud_server::{
    oss::prepare_dfs,
    tidb::{PD_CLIENT_UPDATE_INTERVAL, PdServerMode, PdServers},
};
use tikv_util::{config::ReadableDuration, info, time::Instant, warn};

use crate::{env_param, init_logger, new_security_config, test_id};

const PD_BIN_ENV_KEY: &str = "PD_BIN";
const PD_PORT_ENV_KEY: &str = "PD_PORT";
const TEST_DURATION_ENV_KEY: &str = "PD_META_WATCH_TEST_DURATION";
const TEST_DURATION_DEFAULT_SECS: u64 = 45;

const PD_COUNT: u16 = 1;
const PD_HEALTHY_TIMEOUT: Duration = Duration::from_secs(30);
const CACHE_READY_TIMEOUT: Duration = Duration::from_secs(30);
const CACHE_PROGRESS_TIMEOUT: Duration = Duration::from_secs(5);
const ETCD_OP_TIMEOUT: Duration = Duration::from_secs(10);
const SCAN_BATCH_LIMIT: i64 = 128;

/// Exercise raw metadata deletion and ID reuse through both backup collection
/// modes, including records that disappear entirely between two backups.
#[test]
fn test_pd_meta_backup_removes_deleted_records() {
    struct UnavailableProvider;
    impl PdMetaProvider for UnavailableProvider {
        fn snapshot(&self, _: Duration) -> native_br::backup::Result<PdMetaSnapshot> {
            Err(native_br::error::PdMetaWatchCacheError::ProgressTimeout.into())
        }
    }

    init_logger();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(2)
        .build()
        .unwrap();
    let security = new_security_config();
    let pd = PdServerGuard::new(&security).unwrap();
    let (_dfs_dir, mut oss, dfs) = prepare_dfs("pd_meta_deletions_");
    runtime.block_on(async {
        pd.start().await;
        let config = BackupConfig {
            security,
            dfs,
            pd: pd_client::Config::new(pd.servers.endpoints()),
            ..Default::default()
        };
        let pd_client = Arc::new(pd.servers.get_client()) as Arc<dyn PdClient>;
        let cluster_id = pd_client.get_cluster_id().unwrap();
        let prefixes = pd_keyspace_meta_prefixes_for_test(cluster_id);
        let mut etcd = connect_etcd(&config.pd.endpoints).await.unwrap();
        // Use a test subdirectory: these are opaque backup records, not PD API
        // requests that create tenants or start Region scheduling.
        let prefix = format!("/pd/{cluster_id}/keyspaces/backup-test/");
        let meta_key = format!("{prefix}meta/42").into_bytes();
        let old_name = format!("{prefix}names/old-tenant").into_bytes();
        let new_name = format!("{prefix}names/new-tenant").into_bytes();
        let free_bucket = format!("{prefix}free/0").into_bytes();
        etcd.txn(Txn::new().and_then(vec![
            TxnOp::put(meta_key.clone(), "old-meta", None),
            TxnOp::put(old_name.clone(), "42", None),
        ]))
        .await
        .unwrap();
        // Default size crosses a scan page. The optional scale run uses two
        // records per keyspace and larger values to check incremental reads.
        let keyspaces: usize = env::var("PD_META_BACKUP_SCALE_KEYSPACES")
            .map(|value| value.parse().unwrap())
            .unwrap_or(528);
        let value = vec![b'm'; 512];
        futures::stream::iter((0..keyspaces).step_by(64))
            .for_each_concurrent(8, |start| {
                let mut etcd = etcd.clone();
                let prefix = &prefix;
                let value = &value;
                async move {
                    let mut ops = Vec::new();
                    for id in start..(start + 64).min(keyspaces) {
                        ops.push(TxnOp::put(
                            format!("{prefix}unchanged/meta/{id:08}"),
                            value.clone(),
                            None,
                        ));
                        ops.push(TxnOp::put(
                            format!("{prefix}unchanged/names/tenant-{id:08}"),
                            "tenant-id",
                            None,
                        ));
                    }
                    etcd.txn(Txn::new().and_then(ops)).await.unwrap();
                }
            })
            .await;
        info!("PD metadata test fixture ready"; "keyspaces" => keyspaces);
        let mut backup = ClusterBackupMeta::new();
        backup.set_cluster_id(cluster_id);
        backup_pd_keyspace_meta(&config, &mut backup, None)
            .await
            .unwrap();
        let historical_backup = backup.clone();
        let unchanged_key = format!("{prefix}unchanged/meta/00000000").into_bytes();
        let unchanged_value = backup.keyspace_meta[&unchanged_key].as_ptr();

        // Reclamation deletes the old owner; the free bit is persisted instead.
        etcd.txn(Txn::new().and_then(vec![
            TxnOp::delete(meta_key.clone(), None),
            TxnOp::delete(old_name.clone(), None),
            TxnOp::put(free_bucket.clone(), "free-bit", None),
        ]))
        .await
        .unwrap();
        backup_pd_keyspace_meta(&config, &mut backup, Some(&UnavailableProvider))
            .await
            .unwrap();
        assert!(!backup.keyspace_meta.contains_key(&old_name));
        assert!(!backup.keyspace_meta.contains_key(&meta_key));
        assert!(backup.keyspace_meta.contains_key(&free_bucket));
        // Unchanged values retain their original allocation across backups.
        assert_eq!(
            backup.keyspace_meta[&unchanged_key].as_ptr(),
            unchanged_value
        );
        if env::var("PD_META_BACKUP_SCALE_KEYSPACES").is_ok() {
            // The scale run focuses on incremental transfer. The default-size
            // run below covers full resync and the long-lived cache separately.
            async fn scan_baseline(config: &BackupConfig, prefixes: &[Vec<u8>], old_revision: i64) {
                let start = std::time::Instant::now();
                let options =
                    native_br::common::generate_etcd_connect_opt(&config.security).unwrap();
                let mut etcd = EtcdClient::connect(&config.pd.endpoints, Some(options))
                    .await
                    .unwrap();
                let revision = etcd
                    .get(prefixes[0].clone(), None)
                    .await
                    .unwrap()
                    .header()
                    .unwrap()
                    .revision();
                let mut records = 0;
                for prefix in prefixes {
                    let response = etcd
                        .get(
                            prefix.clone(),
                            Some(
                                GetOptions::new()
                                    .with_range(get_prefix_range_end_for_test(prefix))
                                    .with_revision(revision)
                                    .with_min_mod_revision(old_revision + 1)
                                    .with_limit(1024),
                            ),
                        )
                        .await
                        .unwrap();
                    assert!(!response.more(), "scale fixture changes must fit one page");
                    records += response.kvs().len();
                }
                info!("PD metadata scale scan-only baseline";
                    "returned_kvs" => records, "elapsed_ms" => start.elapsed().as_millis());
            }
            for round in 0..5 {
                etcd.delete(meta_key.clone(), None).await.unwrap();
                etcd.put(meta_key.clone(), format!("new-{round}"), None)
                    .await
                    .unwrap();
                scan_baseline(&config, &prefixes, backup.meta_revision).await;
                let start = std::time::Instant::now();
                backup_pd_keyspace_meta(&config, &mut backup, None)
                    .await
                    .unwrap();
                info!("PD metadata scale incremental round";
                    "round" => round, "keyspaces" => keyspaces,
                    "elapsed_ms" => start.elapsed().as_millis());
                assert_eq!(
                    backup.keyspace_meta[&meta_key],
                    format!("new-{round}").as_bytes()
                );
                assert_eq!(
                    backup.keyspace_meta[&unchanged_key].as_ptr(),
                    unchanged_value
                );
                assert!(!backup.keyspace_meta.contains_key(&old_name));
            }
            for round in 0..3 {
                // Advance etcd without changing any backed-up metadata.
                etcd.put("/unwatched/backup-scale", format!("{round}"), None)
                    .await
                    .unwrap();
                scan_baseline(&config, &prefixes, backup.meta_revision).await;
                let start = std::time::Instant::now();
                backup_pd_keyspace_meta(&config, &mut backup, None)
                    .await
                    .unwrap();
                info!("PD metadata scale unchanged round";
                    "round" => round, "elapsed_ms" => start.elapsed().as_millis());
                assert_eq!(
                    backup.keyspace_meta[&unchanged_key].as_ptr(),
                    unchanged_value
                );
            }
            return;
        }
        let cache = start_watch_cache(&config, pd_client.clone()).unwrap();
        wait_snapshot_matches_scan(&cache, &config, &prefixes, CACHE_READY_TIMEOUT)
            .await
            .unwrap();

        // Reuse installs a new owner for the same numeric ID and removes an
        // exhausted free bucket. Neither deleted key may survive in the backup.
        etcd.txn(Txn::new().and_then(vec![
            TxnOp::put(meta_key.clone(), "new-meta", None),
            TxnOp::put(new_name.clone(), "42", None),
            TxnOp::delete(free_bucket.clone(), None),
        ]))
        .await
        .unwrap();
        backup_pd_keyspace_meta(&config, &mut backup, None)
            .await
            .unwrap();
        assert!(!backup.keyspace_meta.contains_key(&old_name));
        assert!(!backup.keyspace_meta.contains_key(&free_bucket));
        assert_eq!(backup.keyspace_meta.get(&meta_key).unwrap(), b"new-meta");
        assert!(backup.keyspace_meta.contains_key(&new_name));
        let scanned = scan_pd_meta_at_revision(&config, &prefixes, backup.meta_revision)
            .await
            .unwrap();
        assert_eq!(backup.keyspace_meta, scanned.kvs);

        let watched = wait_snapshot_matches_scan(&cache, &config, &prefixes, CACHE_READY_TIMEOUT)
            .await
            .unwrap();
        assert!(!watched.kvs.contains_key(&free_bucket));
        assert_eq!(watched.kvs.get(&meta_key).unwrap(), b"new-meta");

        // A delete followed by recreation within one interval keeps the final
        // value. Deletions after the previous scan are included as well.
        etcd.delete(meta_key.clone(), None).await.unwrap();
        etcd.put(meta_key.clone(), "recreated", None).await.unwrap();
        backup_pd_keyspace_meta(&config, &mut backup, None)
            .await
            .unwrap();
        assert_eq!(backup.keyspace_meta[&meta_key], b"recreated");
        assert_eq!(
            backup.keyspace_meta[&unchanged_key].as_ptr(),
            unchanged_value
        );

        // A failed history read must preserve both the map and its revision.
        etcd.delete(new_name.clone(), None).await.unwrap();
        let failed_revision = backup.meta_revision;
        let no_wait = BackupConfig {
            timeout: ReadableDuration::ZERO,
            ..config.clone()
        };
        assert!(
            backup_pd_keyspace_meta(&no_wait, &mut backup, None)
                .await
                .is_err()
        );
        assert_eq!(backup.meta_revision, failed_revision);
        assert!(backup.keyspace_meta.contains_key(&new_name));
        backup_pd_keyspace_meta(&config, &mut backup, None)
            .await
            .unwrap();
        assert!(!backup.keyspace_meta.contains_key(&new_name));
        assert_eq!(
            backup.keyspace_meta[&unchanged_key].as_ptr(),
            unchanged_value
        );

        // Repeated backups with no metadata changes retain the existing values.
        for _ in 0..3 {
            backup_pd_keyspace_meta(&config, &mut backup, None)
                .await
                .unwrap();
            assert_eq!(
                backup.keyspace_meta[&unchanged_key].as_ptr(),
                unchanged_value
            );
        }
        let scanned = scan_pd_meta_at_revision(&config, &prefixes, backup.meta_revision)
            .await
            .unwrap();
        assert_eq!(backup.keyspace_meta, scanned.kvs);
        drop(scanned);

        // History older than compaction cannot supply deletes. The scan path
        // rebuilds that old backup, then resumes incremental collection.
        drop(cache);
        etcd.compact(backup.meta_revision, None).await.unwrap();
        let mut compacted_backup = historical_backup.clone();
        backup_pd_keyspace_meta(&config, &mut compacted_backup, None)
            .await
            .unwrap();
        assert!(!compacted_backup.keyspace_meta.contains_key(&old_name));
        assert!(!compacted_backup.keyspace_meta.contains_key(&free_bucket));
        assert!(!compacted_backup.keyspace_meta.contains_key(&new_name));
        assert_eq!(compacted_backup.keyspace_meta[&meta_key], b"recreated");
        let retained = compacted_backup.keyspace_meta[&unchanged_key].as_ptr();
        etcd.put(meta_key.clone(), "after-compaction", None)
            .await
            .unwrap();
        backup_pd_keyspace_meta(&config, &mut compacted_backup, None)
            .await
            .unwrap();
        assert_eq!(
            compacted_backup.keyspace_meta[&unchanged_key].as_ptr(),
            retained
        );
        assert_eq!(
            compacted_backup.keyspace_meta[&meta_key],
            b"after-compaction"
        );
        drop(compacted_backup);

        let cache = start_watch_cache(&config, pd_client).unwrap();
        wait_snapshot_matches_scan(&cache, &config, &prefixes, CACHE_READY_TIMEOUT)
            .await
            .unwrap();
        let mut cached_backup = historical_backup.clone();
        backup_pd_keyspace_meta(&config, &mut cached_backup, Some(cache.as_ref()))
            .await
            .unwrap();
        let scanned = scan_pd_meta_at_revision(&config, &prefixes, cached_backup.meta_revision)
            .await
            .unwrap();
        assert_eq!(cached_backup.keyspace_meta, scanned.kvs);
        assert!(!cached_backup.keyspace_meta.contains_key(&old_name));
        assert_eq!(cached_backup.keyspace_meta[&meta_key], b"after-compaction");
        assert!(historical_backup.keyspace_meta.contains_key(&old_name));
        assert!(!historical_backup.keyspace_meta.contains_key(&new_name));
    });
    oss.shutdown();
}

#[test]
fn test_random_pd_meta_watch_cache() {
    init_logger();
    let prepare_time = Instant::now_coarse();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(2)
        .thread_name("pd-meta-watch-random")
        .build()
        .unwrap();

    let security_conf = new_security_config();
    let pd = PdServerGuard::new(&security_conf)
        .unwrap_or_else(|err| panic!("prepare pd-server failed: {:?}", err));
    let (_dfs_temp_dir, mut oss, dfs_config) = prepare_dfs("pd_meta_watch_");
    let config = BackupConfig {
        security: security_conf,
        dfs: dfs_config,
        backup_pd_meta_watch_cache_enabled: true,
        backup_pd_meta_watch_cache_progress_timeout: ReadableDuration(CACHE_PROGRESS_TIMEOUT),
        ..Default::default()
    };

    let stats = runtime.block_on(run_random_pd_meta_watch_cache(&pd, config));
    pd.stop_all();
    oss.shutdown();
    let stats = stats.unwrap_or_else(|err| panic!("random pd meta watch cache failed: {:?}", err));

    let stdout = std::io::stdout();
    writeln!(
        stdout.lock(),
        "{} TEST SUCCEED: elapsed {:?}, prepare {:?}, {:?}",
        test_id(),
        stats.elapsed,
        prepare_time.saturating_elapsed(),
        stats
    )
    .unwrap();
    stdout.lock().flush().unwrap();
}

async fn run_random_pd_meta_watch_cache(
    pd: &PdServerGuard,
    mut config: BackupConfig,
) -> Result<TestStats> {
    let test_duration = Duration::from_secs(env_param(
        TEST_DURATION_ENV_KEY,
        env_param("TEST_DURATION", TEST_DURATION_DEFAULT_SECS),
    ));
    pd.start().await;
    config.pd = pd_client::Config::new(pd.servers.endpoints());
    config.pd.update_interval = PD_CLIENT_UPDATE_INTERVAL;

    let pd_client = Arc::new(pd.servers.get_client()) as Arc<dyn PdClient>;
    let cluster_id = pd_client
        .get_cluster_id()
        .context("get cluster id from pd")?;
    let prefixes = pd_keyspace_meta_prefixes_for_test(cluster_id);
    let mut etcd = EtcdWorkloadClient::new(config.pd.endpoints.clone());
    let mut cache = start_watch_cache(&config, pd_client.clone())?;

    let mut rng = rand::thread_rng();
    let mut stats = TestStats::default();
    let start_time = Instant::now_coarse();
    let mut next_cache_restart = Duration::from_secs(rng.gen_range(5..=8));
    let mut next_pd_restart = Duration::from_secs(rng.gen_range(10..=14));

    while start_time.saturating_elapsed() < test_duration {
        let batch_size = rng.gen_range(1..=8);
        for _ in 0..batch_size {
            let force_in_scope = match stats.puts {
                0 => Some(true),
                1 => Some(false),
                _ => None,
            };
            let kv = random_kv(cluster_id, &prefixes, stats.puts, force_in_scope, &mut rng);
            etcd.put(kv.key, kv.value).await?;
            stats.puts += 1;
            if kv.in_scope {
                stats.in_scope_puts += 1;
            } else {
                stats.out_of_scope_puts += 1;
            }
        }

        let elapsed = start_time.saturating_elapsed();
        if elapsed >= next_cache_restart {
            info!("restart pd meta watch cache"; "elapsed" => ?elapsed);
            drop(cache);
            tokio::time::sleep(Duration::from_millis(rng.gen_range(50..=200))).await;
            cache = start_watch_cache(&config, pd_client.clone())?;
            stats.cache_restarts += 1;
            next_cache_restart += Duration::from_secs(rng.gen_range(5..=8));
        }
        if elapsed >= next_pd_restart {
            info!("restart pd-server"; "elapsed" => ?elapsed);
            pd.restart(&mut etcd, &mut rng).await;
            stats.pd_restarts += 1;
            next_pd_restart += Duration::from_secs(rng.gen_range(10..=14));
        }

        let snapshot =
            wait_snapshot_matches_scan(&cache, &config, &prefixes, CACHE_READY_TIMEOUT).await?;
        stats.verifications += 1;
        stats.last_revision = snapshot.revision;
        stats.last_snapshot_kvs = snapshot.kvs.len();

        tokio::time::sleep(Duration::from_millis(rng.gen_range(20..=100))).await;
    }

    if stats.cache_restarts == 0 {
        info!("force one pd meta watch cache restart");
        drop(cache);
        cache = start_watch_cache(&config, pd_client.clone())?;
        let snapshot =
            wait_snapshot_matches_scan(&cache, &config, &prefixes, CACHE_READY_TIMEOUT).await?;
        stats.cache_restarts += 1;
        stats.verifications += 1;
        stats.last_revision = snapshot.revision;
        stats.last_snapshot_kvs = snapshot.kvs.len();
    }
    if stats.pd_restarts == 0 {
        info!("force one pd-server restart");
        pd.restart(&mut etcd, &mut rng).await;
        let snapshot =
            wait_snapshot_matches_scan(&cache, &config, &prefixes, CACHE_READY_TIMEOUT).await?;
        stats.pd_restarts += 1;
        stats.verifications += 1;
        stats.last_revision = snapshot.revision;
        stats.last_snapshot_kvs = snapshot.kvs.len();
    }

    assert!(stats.in_scope_puts > 0, "no in-scope puts were generated");
    assert!(
        stats.out_of_scope_puts > 0,
        "no out-of-scope puts were generated"
    );
    drop(cache);

    stats.elapsed = start_time.saturating_elapsed();
    Ok(stats)
}

fn start_watch_cache(
    config: &BackupConfig,
    pd_client: Arc<dyn PdClient>,
) -> Result<Arc<PdMetaWatchCache>> {
    PdMetaWatchCache::start(config.clone(), pd_client).context("start PdMetaWatchCache")
}

async fn wait_snapshot_matches_scan(
    cache: &Arc<PdMetaWatchCache>,
    config: &BackupConfig,
    prefixes: &[Vec<u8>],
    timeout: Duration,
) -> Result<PdMetaSnapshot> {
    let begin = Instant::now_coarse();
    let mut last_err = None;
    while begin.saturating_elapsed() < timeout {
        match cache.snapshot(CACHE_PROGRESS_TIMEOUT) {
            Ok(snapshot) => {
                let scanned = scan_pd_meta_at_revision(config, prefixes, snapshot.revision).await?;
                if snapshot.kvs != scanned.kvs {
                    bail!(
                        "PdMetaSnapshot differs from full etcd scan at revision {}: {}",
                        snapshot.revision,
                        diff_kvs(&snapshot.kvs, &scanned.kvs)
                    );
                }
                return Ok(snapshot);
            }
            Err(err) => {
                last_err = Some(format!("{err:?}"));
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
    bail!(
        "PdMetaWatchCache did not become verifiable within {:?}, last error: {:?}",
        timeout,
        last_err
    );
}

async fn scan_pd_meta_at_revision(
    config: &BackupConfig,
    prefixes: &[Vec<u8>],
    revision: i64,
) -> Result<PdMetaSnapshot> {
    let mut client = connect_etcd(&config.pd.endpoints).await?;
    let mut kvs = HashMap::new();
    for prefix in prefixes {
        let get_option = GetOptions::new()
            .with_range(get_prefix_range_end_for_test(prefix))
            .with_revision(revision)
            .with_limit(SCAN_BATCH_LIMIT);
        let mut seek_key = prefix.clone();
        loop {
            let resp = client
                .get(seek_key.clone(), Some(get_option.clone()))
                .await
                .with_context(|| format!("scan etcd prefix {}", display_key(prefix)))?;
            let mut more = resp.more();
            for kv in resp.kvs() {
                if !kv.key().starts_with(prefix) {
                    more = false;
                    break;
                }
                kvs.insert(kv.key().to_vec(), kv.value().to_vec());
            }
            if !more {
                break;
            }
            let Some(last_key) = resp.kvs().last().map(|kv| kv.key()) else {
                break;
            };
            seek_key = last_key.to_vec();
            seek_key.push(0);
        }
    }
    Ok(PdMetaSnapshot { revision, kvs })
}

async fn connect_etcd(endpoints: &[String]) -> Result<EtcdClient> {
    EtcdClient::connect(endpoints.to_vec(), None)
        .await
        .with_context(|| format!("connect etcd through {:?}", endpoints))
}

struct EtcdWorkloadClient {
    endpoints: Vec<String>,
    client: Option<EtcdClient>,
}

impl EtcdWorkloadClient {
    fn new(endpoints: Vec<String>) -> Self {
        Self {
            endpoints,
            client: None,
        }
    }

    fn reset(&mut self) {
        self.client = None;
    }

    async fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<()> {
        let begin = Instant::now_coarse();
        let key_for_log = display_key(&key);
        loop {
            if self.client.is_none() {
                self.client = Some(connect_etcd(&self.endpoints).await?);
            }
            let put_result = self
                .client
                .as_mut()
                .unwrap()
                .put(key.clone(), value.clone(), None)
                .await;
            match put_result {
                Ok(_) => return Ok(()),
                Err(err) if begin.saturating_elapsed() < ETCD_OP_TIMEOUT => {
                    warn!("put random pd meta key failed, reconnect etcd";
                        "key" => key_for_log.as_str(),
                        "err" => ?err);
                    self.reset();
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(err) => {
                    return Err(err).with_context(|| {
                        format!("put random pd meta key {key_for_log} within {ETCD_OP_TIMEOUT:?}")
                    });
                }
            }
        }
    }
}

struct RandomKv {
    key: Vec<u8>,
    value: Vec<u8>,
    in_scope: bool,
}

fn random_kv<R: Rng + ?Sized>(
    cluster_id: u64,
    prefixes: &[Vec<u8>],
    seq: usize,
    force_in_scope: Option<bool>,
    rng: &mut R,
) -> RandomKv {
    let in_scope = force_in_scope.unwrap_or_else(|| rng.gen_bool(0.7));
    let mut key = if in_scope {
        let prefix = prefixes.choose(rng).unwrap();
        let mut key = prefix.clone();
        key.extend_from_slice(format!("random-watch-cache/{seq:08}/").as_bytes());
        key
    } else {
        let candidates = [
            format!("/pd/{cluster_id}/unwatched/random-watch-cache/{seq:08}/"),
            format!(
                "/pd/{}/keyspaces/random-watch-cache/{seq:08}/",
                cluster_id + 1
            ),
            format!("resource_groups/random-watch-cache/{seq:08}/"),
            format!("/tidb/remote/not_worker/random-watch-cache/{seq:08}/"),
        ];
        candidates.choose(rng).unwrap().as_bytes().to_vec()
    };
    key.extend_from_slice(format!("{:016x}", rng.r#gen::<u64>()).as_bytes());
    assert_eq!(
        prefixes.iter().any(|prefix| key.starts_with(prefix)),
        in_scope,
        "generated key scope mismatch: {}",
        display_key(&key)
    );

    let mut value = format!("value-{seq:08}-").into_bytes();
    let random_len = rng.gen_range(1..=64);
    for _ in 0..random_len {
        value.push(rng.r#gen());
    }

    RandomKv {
        key,
        value,
        in_scope,
    }
}

struct PdServerGuard {
    servers: PdServers,
    _temp_dir: TempDir,
}

impl PdServerGuard {
    fn new(security_conf: &SecurityConfig) -> Result<Self> {
        let pd_bin = PathBuf::from(env::var(PD_BIN_ENV_KEY).context("env PD_BIN is not set")?);
        let temp_dir = tempfile::Builder::new()
            .prefix("pd_meta_watch_")
            .tempdir()
            .context("create pd temp dir")?;
        let security_mgr = Arc::new(
            SecurityManager::new(security_conf)
                .map_err(|err| anyhow::anyhow!("create security manager: {err}"))?,
        );
        let servers = PdServers::new(
            PdServerMode::Normal,
            pd_bin,
            temp_dir.path().to_owned(),
            alloc_pd_port_base(),
            0,
            PdScheduleConfig::default(),
            security_mgr,
        );
        Ok(Self {
            servers,
            _temp_dir: temp_dir,
        })
    }

    async fn start(&self) {
        self.servers.start(PD_COUNT);
        self.servers.must_healthy(PD_HEALTHY_TIMEOUT).await;
    }

    async fn restart<R: Rng + ?Sized>(&self, etcd: &mut EtcdWorkloadClient, rng: &mut R) {
        self.servers.stop_all();
        etcd.reset();
        tokio::time::sleep(Duration::from_millis(rng.gen_range(100..=400))).await;
        self.start().await;
    }

    fn stop_all(&self) {
        self.servers.stop_all();
    }
}

impl Drop for PdServerGuard {
    fn drop(&mut self) {
        self.servers.stop_all();
    }
}

fn alloc_pd_port_base() -> u16 {
    if let Ok(port) = env::var(PD_PORT_ENV_KEY) {
        return port.parse().expect("PD_PORT must be a valid u16");
    }

    let mut rng = rand::thread_rng();
    for _ in 0..1000 {
        let port = rng.gen_range(20_000..60_000);
        if pd_ports_available(port) {
            return port;
        }
    }
    panic!("failed to allocate free PD port pair");
}

fn pd_ports_available(port: u16) -> bool {
    let Ok(client_listener) = TcpListener::bind(("127.0.0.1", port)) else {
        return false;
    };
    let Ok(peer_listener) = TcpListener::bind(("127.0.0.1", port + 1)) else {
        return false;
    };
    drop(peer_listener);
    drop(client_listener);
    true
}

fn diff_kvs(actual: &HashMap<Vec<u8>, Vec<u8>>, expected: &HashMap<Vec<u8>, Vec<u8>>) -> String {
    let mut missing = expected
        .keys()
        .filter(|key| !actual.contains_key(*key))
        .map(|key| display_key(key))
        .collect::<Vec<_>>();
    let mut extra = actual
        .keys()
        .filter(|key| !expected.contains_key(*key))
        .map(|key| display_key(key))
        .collect::<Vec<_>>();
    let mut different = actual
        .iter()
        .filter(|(key, value)| {
            expected
                .get(*key)
                .is_some_and(|expected| expected != *value)
        })
        .map(|(key, _)| display_key(key))
        .collect::<Vec<_>>();
    missing.sort();
    extra.sort();
    different.sort();
    missing.truncate(5);
    extra.truncate(5);
    different.truncate(5);
    format!(
        "actual_kvs={}, expected_kvs={}, missing={:?}, extra={:?}, different={:?}",
        actual.len(),
        expected.len(),
        missing,
        extra,
        different
    )
}

fn display_key(key: &[u8]) -> String {
    String::from_utf8_lossy(key).into_owned()
}

#[derive(Default, Debug)]
struct TestStats {
    elapsed: Duration,
    puts: usize,
    in_scope_puts: usize,
    out_of_scope_puts: usize,
    verifications: usize,
    cache_restarts: usize,
    pd_restarts: usize,
    last_revision: i64,
    last_snapshot_kvs: usize,
}
