// Copyright 2025 PingCAP, Inc.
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

use std::{future::Future, path::PathBuf, str::FromStr, sync::atomic::Ordering, time::Duration};

use test_cloud_server::{keyspace::KeyspaceManager, tidb::TidbCluster, tpc::Tpc};
use tikv_util::{config::ReadableDuration, info, time::Instant};

use crate::{Running, TPCC_COUNTER, env_param, test_tidb::tidb_pool_options};

const TPCC_WAREHOUSES: usize = 2;
const TPCC_MAX_PROCS: usize = 1;
const TPCC_THREADS: usize = 4; // Number of threads for each TPCC workload.
pub(crate) const TPCC_COMMAND_TIMEOUT_ENV_KEY: &str = "TPCC_COMMAND_TIMEOUT";
const TPCC_COMMAND_TIMEOUT_DEFAULT: Duration = Duration::from_secs(30);
const FINAL_CHECK_RETRY_LIMIT: usize = 30;
const FINAL_CHECK_RETRY_INTERVAL: Duration = Duration::from_millis(100);

pub(crate) const TPCC_TABLES: &[&str] = &[
    "customer",
    "district",
    "history",
    "item",
    "new_order",
    "order_line",
    "orders",
    "stock",
    "warehouse",
];

pub(crate) async fn prepare_tpcc(
    tc: TidbCluster,
    keyspace_manager: KeyspaceManager,
    tpc_bin: String,
    keyspace_ids: Vec<u32>,
    use_txn_file: bool,
    concurrency: usize,
) {
    let mut handles = Vec::with_capacity(concurrency);
    for tpc_idx in 0..concurrency {
        let tc = tc.clone();
        let keyspace_manager = keyspace_manager.clone();
        let tpc_bin = PathBuf::from_str(&tpc_bin).unwrap();
        let keyspace_ids = keyspace_ids.to_vec();
        let task = async move {
            let db = db_name_by_tpc_idx(tpc_idx);

            for keyspace_id in keyspace_ids {
                let keyspace_name = keyspace_manager
                    .get_keyspace_meta(keyspace_id)
                    .unwrap()
                    .name();
                let tag = format!("tpcc-{}[{}]-{}", keyspace_id, keyspace_name, tpc_idx);
                let tidb_idx = TidbCluster::get_idx_by_keyspace_name(&keyspace_name);
                let params = tc.tidb.conn_params(tidb_idx);

                let mut tpc = Tpc::new(tag.clone(), tpc_bin.clone());
                tpc.tpcc()
                    .host(&params.host)
                    .port(params.port)
                    .user(&params.user)
                    .password(&params.password)
                    .db(&db)
                    .warehouses(TPCC_WAREHOUSES)
                    .max_procs(TPCC_MAX_PROCS)
                    .command_timeout(tpcc_command_timeout());

                let conn_string = params.conn_string("test");
                let pool = tidb_pool_options().connect(&conn_string).await.unwrap();

                info!("{} prepare_tpcc", tag; "use_txn_file" => use_txn_file);

                let mut sqls = vec![format!("CREATE DATABASE IF NOT EXISTS `{}`", db)];
                if use_txn_file {
                    sqls.push("SET GLOBAL tidb_txn_mode = 'optimistic'".to_string());
                }
                for sql in sqls {
                    info!("{} executing sql", tag; "sql" => &sql);
                    crate::sql_util::query(&sql).execute(&pool).await.unwrap();
                }

                tpc.prepare(TPCC_THREADS).await.unwrap();
                tpc.check(false).await.unwrap();

                // Use txn file during preparation only. As using optimistic transaction for
                // TPC-C will meet lots of write conflicts.
                if use_txn_file {
                    let sql = "SET GLOBAL tidb_txn_mode = 'pessimistic'";
                    info!("{} executing sql", tag; "sql" => &sql);
                    crate::sql_util::query(sql).execute(&pool).await.unwrap();
                }
            }
        };
        handles.push(tokio::spawn(task));
    }

    for handle in handles {
        handle.await.unwrap();
    }
}

pub(crate) fn spawn_tpcc(
    tc: TidbCluster,
    keyspace_manager: KeyspaceManager,
    tpc_bin: &str,
    tpc_idx: usize,
    run_duration: Duration,
    running: Running,
) -> tokio::task::JoinHandle<()> {
    let tpc_bin = PathBuf::from_str(tpc_bin).unwrap();
    tokio::spawn(async move {
        let db = db_name_by_tpc_idx(tpc_idx);

        let start_time = Instant::now_coarse();
        while running.get() {
            let random_keyspace = || {
                let mut rng = rand::thread_rng();
                keyspace_manager.get_zipf_random_keyspace(&mut rng)
            };
            let keyspace_id = random_keyspace();
            let keyspace_name = keyspace_manager
                .get_keyspace_meta(keyspace_id)
                .unwrap()
                .name();
            {
                let lock = keyspace_manager.get_keyspace_lock(keyspace_id);
                let guard = lock.try_shared_lock();
                if guard.is_none() {
                    tokio::task::yield_now().await;
                    continue;
                }
                let _guard = guard.unwrap();

                let tag = format!("tpcc-{}[{}]-{}", keyspace_id, keyspace_name, tpc_idx);
                let tidb_idx = TidbCluster::get_idx_by_keyspace_name(&keyspace_name);
                let params = tc.tidb.conn_params(tidb_idx);

                let mut tpc = Tpc::new(tag, tpc_bin.clone());
                tpc.tpcc()
                    .host(&params.host)
                    .port(params.port)
                    .user(&params.user)
                    .password(&params.password)
                    .db(&db)
                    .warehouses(TPCC_WAREHOUSES)
                    .max_procs(TPCC_MAX_PROCS)
                    .command_timeout(tpcc_command_timeout());

                let txns = tpc
                    .run(TPCC_THREADS, false, true, run_duration)
                    .await
                    .unwrap();
                TPCC_COUNTER.fetch_add(txns, Ordering::Relaxed);
                tpc.check(true).await.unwrap();
            }
        }
        info!("tpcc workload exit"; "dur" => ?start_time.saturating_elapsed());
    })
}

pub(crate) async fn final_check_tpcc(
    tc: &TidbCluster,
    keyspace_manager: &KeyspaceManager,
    tpc_bin: &str,
    concurrency: usize,
) {
    let tpc_bin = PathBuf::from_str(tpc_bin).unwrap();
    let keyspace_ids = keyspace_manager.get_all_keyspaces();
    for (tpc_idx, keyspace_id) in final_check_targets(&keyspace_ids, concurrency) {
        let db = db_name_by_tpc_idx(tpc_idx);
        let keyspace_name = keyspace_manager
            .get_keyspace_meta(keyspace_id)
            .unwrap()
            .name();
        let tag = format!("tpcc-final-{}[{}]-{}", keyspace_id, keyspace_name, tpc_idx);
        let tidb_idx = TidbCluster::get_idx_by_keyspace_name(&keyspace_name);
        let params = tc.tidb.conn_params(tidb_idx);
        let mut tpc = Tpc::new(tag.clone(), tpc_bin.clone());
        tpc.tpcc()
            .host(&params.host)
            .port(params.port)
            .user(&params.user)
            .password(&params.password)
            .db(&db)
            .warehouses(TPCC_WAREHOUSES)
            .max_procs(TPCC_MAX_PROCS)
            .command_timeout(tpcc_command_timeout());

        retry_final_check(&tag, || tpc.check(false)).await;
    }
}

fn final_check_targets(
    keyspace_ids: &[u32],
    concurrency: usize,
) -> impl Iterator<Item = (usize, u32)> + '_ {
    (0..concurrency).flat_map(move |tpc_idx| {
        keyspace_ids
            .iter()
            .copied()
            .map(move |keyspace_id| (tpc_idx, keyspace_id))
    })
}

async fn retry_final_check<F, Fut>(tag: &str, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = test_cloud_server::tpc::Result<()>>,
{
    let mut retries = 0;
    loop {
        match check().await {
            Ok(()) => return,
            Err(err) if !should_retry_final_check(err.as_ref()) => {
                panic!("{} final check timed out: {:?}", tag, err);
            }
            Err(err) if retries == FINAL_CHECK_RETRY_LIMIT => {
                panic!("{} final check retry limit exceeded: {:?}", tag, err);
            }
            Err(err) => {
                retries += 1;
                info!("{} final check failed, retry", tag; "err" => ?err);
                tokio::time::sleep(FINAL_CHECK_RETRY_INTERVAL).await;
            }
        }
    }
}

fn should_retry_final_check(error: &(dyn std::error::Error + Send + Sync + 'static)) -> bool {
    error
        .downcast_ref::<std::io::Error>()
        .is_none_or(|err| err.kind() != std::io::ErrorKind::TimedOut)
}

pub(crate) fn db_name_by_tpc_idx(tpc_idx: usize) -> String {
    format!("tpcc_{tpc_idx}")
}

/// Returns the timeout of TPC-C commands (prepare/run/check).
///
/// The timeout can be overridden by the `TPCC_COMMAND_TIMEOUT` env (a readable
/// duration, e.g. "600s"); otherwise 30 seconds is used.
pub(crate) fn tpcc_command_timeout() -> Duration {
    std::env::var(TPCC_COMMAND_TIMEOUT_ENV_KEY)
        .ok()
        .map(|value| value.parse::<ReadableDuration>().unwrap().0)
        .unwrap_or(TPCC_COMMAND_TIMEOUT_DEFAULT)
}

pub(crate) fn check_tpc_binary(tpc_bin: &str) {
    let mut cmd = std::process::Command::new(tpc_bin);
    cmd.arg("version");
    let output = cmd.output().unwrap();
    assert!(
        output.status.success(),
        "tpc binary check failed: {:?}",
        output
    );

    info!("tpc binary check passed"; "output" => ?output);
}

pub(crate) fn check_tpc() {
    let tpc_txns = TPCC_COUNTER.load(Ordering::Relaxed);
    let threshold = env_param("TPCC_TXNS_THRESHOLD", 100);
    assert!(
        tpc_txns >= threshold,
        "TPC-C transactions are too few: {} (threshold: {})",
        tpc_txns,
        threshold
    );
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, atomic::AtomicUsize};

    use super::*;

    #[tokio::test]
    async fn test_final_check_timeout_stops_after_one_attempt() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let task_attempts = attempts.clone();
        let task = tokio::spawn(async move {
            retry_final_check("test", || {
                task_attempts.fetch_add(1, Ordering::Relaxed);
                std::future::ready(Err(Box::new(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "go-tpc timed out",
                ))
                    as Box<dyn std::error::Error + Send + Sync>))
            })
            .await;
        });

        assert!(task.await.unwrap_err().is_panic());
        assert_eq!(attempts.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn test_final_check_transient_error_is_retryable() {
        let transient = std::io::Error::new(std::io::ErrorKind::ConnectionReset, "reset");
        assert!(should_retry_final_check(&transient));
    }

    #[test]
    fn test_tpcc_command_timeout_default() {
        assert_eq!(TPCC_COMMAND_TIMEOUT_DEFAULT, Duration::from_secs(30));
    }
}
