// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fmt,
    ops::Deref,
    sync::atomic::{Ordering, Ordering::Relaxed},
    time::Duration,
};

use anyhow::{bail, Context};
use futures::future::join_all;
use prometheus::core::Collector as _;
use rand::prelude::*;
use sqlx::{Connection, MySql, Row};
use test_cloud_server::{keyspace::KeyspaceManager, tidb::TidbCluster};
use tikv_util::{error, info, time::Instant, warn};

use crate::{
    env_param,
    sql_util::{
        gen_padding, get_engine_hint, is_error_retryable, retry_or_panic,
        wait_tiflash_or_columnar_replicas_available, Transaction, MAX_PADDING_SIZE,
    },
    Running, JEPSEN_BANK_TXN_COUNTER, JEPSEN_BANK_TXN_RETRY_COUNTER,
};

pub(crate) const JEPSEN_BANK_WORKLOAD_CONCURRENCY: usize = 4;
const BANK_DB_NAME: &str = "jepsen-bank";
const ACCOUNTS_TABLE_NAME: &str = "accounts";
const BANK_ACCOUNTS: usize = 10;
const BANK_TXN_FILE_RATIO: f64 = 0.5;

const TIFLASH_REPLICAS_AVAILABLE_TIMEOUT: Duration = Duration::from_secs(30);

pub type Result<T> = anyhow::Result<T>;

pub(crate) async fn prepare_jepsen_bank(
    tc: TidbCluster,
    keyspace_manager: KeyspaceManager,
    keyspace_id: u32,
    tiflash_replicas: Option<usize>,
) {
    let keyspace_name = keyspace_manager
        .get_keyspace_meta(keyspace_id)
        .unwrap()
        .name();
    let tag = format!("bank-{}[{}]", keyspace_id, keyspace_name);
    let tidb_idx = TidbCluster::get_idx_by_keyspace_name(&keyspace_name);
    let params = tc.tidb.conn_params(tidb_idx);

    let conn_string = params.conn_string("test");
    let pool = sqlx::MySqlPool::connect(&conn_string).await.unwrap();

    info!("{} prepare_jepsen_bank", tag);

    let mut sqls = vec![
        format!("drop database if exists `{BANK_DB_NAME}`"),
        format!("create database `{BANK_DB_NAME}`"),
        format!(
            "create table `{BANK_DB_NAME}`.`{ACCOUNTS_TABLE_NAME}` \
            (id int not null primary key, \
            balance int not null default 0, \
            padding varbinary({MAX_PADDING_SIZE}) not null default 0x0)"
        ),
    ];
    if let Some(tiflash_replicas) = tiflash_replicas {
        sqls.push(format!(
            "alter table `{BANK_DB_NAME}`.`{ACCOUNTS_TABLE_NAME}` set tiflash replica {tiflash_replicas}"
        ));
    }
    for account_id in 0..BANK_ACCOUNTS {
        sqls.push(format!(
            "insert into `{BANK_DB_NAME}`.`{ACCOUNTS_TABLE_NAME}` (id) values ({account_id})"
        ));
    }
    for sql in sqls {
        info!("{} prepare_jepsen_bank", tag; "sql" => &sql);
        sqlx::query(&sql).execute(&pool).await.unwrap();
    }

    if tiflash_replicas.is_some() {
        wait_tiflash_or_columnar_replicas_available(
            &tag,
            &pool,
            BANK_DB_NAME,
            ACCOUNTS_TABLE_NAME,
            TIFLASH_REPLICAS_AVAILABLE_TIMEOUT,
        )
        .await;
    }
}

pub(crate) async fn run_jepsen_bank(
    tc: TidbCluster,
    keyspace_manager: KeyspaceManager,
    keyspace_id: u32,
    jepsen_use_txn_file: bool,
    optimistic_txn_only: bool,
    use_tiflash: bool,
    running: Running,
) {
    info!("run_jepsen_bank";
        "use_txn_file" => jepsen_use_txn_file,
        "optimistic_txn_only" => optimistic_txn_only,
        "use_tiflash" => use_tiflash);
    let keyspace_name = keyspace_manager
        .get_keyspace_meta(keyspace_id)
        .unwrap()
        .name();
    let tidb_idx = TidbCluster::get_idx_by_keyspace_name(&keyspace_name);
    let params = tc.tidb.conn_params(tidb_idx);
    let conn_string = params.conn_string(BANK_DB_NAME);

    let mut handles = Vec::with_capacity(JEPSEN_BANK_WORKLOAD_CONCURRENCY);
    for tid in 0..JEPSEN_BANK_WORKLOAD_CONCURRENCY {
        let conn_string = conn_string.clone();
        let running = running.clone();
        let handle = tokio::spawn(async move {
            let tag = format!("bank-{}-{}", keyspace_id, tid);

            let mut padding = [0u8; MAX_PADDING_SIZE];
            let start_time = Instant::now();
            while running.get() {
                let mut random = || {
                    let mut rng = thread_rng();
                    let from_to = (0..BANK_ACCOUNTS).choose_multiple(&mut rng, 2);
                    let amount = rng.gen_range(0..100000);
                    let padding_len = gen_padding(2, &mut rng, &mut padding);
                    let use_txn_file = if jepsen_use_txn_file {
                        rng.gen_bool(BANK_TXN_FILE_RATIO)
                    } else {
                        false
                    };
                    (from_to[0], from_to[1], amount, padding_len, use_txn_file)
                };
                let (from, to, amount, padding_len, use_txn_file) = random();
                let padding = &padding[..padding_len];

                let ok = match bank_transfer(
                    &tag,
                    &conn_string,
                    from,
                    to,
                    amount,
                    use_txn_file || optimistic_txn_only,
                    padding,
                )
                .await
                {
                    Ok(()) => true,
                    Err(err) if is_error_retryable(&err) => {
                        warn!("{} bank transfer failed, retry", tag; "err" => ?err);
                        false
                    }
                    Err(err) => panic!("{} bank transfer failed: {:?}", tag, err),
                };
                if ok {
                    JEPSEN_BANK_TXN_COUNTER.fetch_add(1, Relaxed);
                } else {
                    JEPSEN_BANK_TXN_RETRY_COUNTER.fetch_add(1, Relaxed);
                }
            }
            info!("jepsen bank workload exit"; "tag" => tag, "dur" => ?start_time.saturating_elapsed());
        });
        handles.push(handle);
    }

    let conn_string_copy = conn_string.clone();
    handles.push(tokio::spawn(async move {
        let start_time = Instant::now();
        while running.get() {
            let check = async {
                verify_bank_accounts(&conn_string_copy, false)
                    .await
                    .context("verify")?;
                if use_tiflash {
                    verify_bank_accounts(&conn_string_copy, true)
                        .await
                        .context("verify_tiflash")?;
                }
                Ok(())
            };
            retry_or_panic!(check.await);
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        info!("verify bank accounts thread exit"; "dur" => ?start_time.saturating_elapsed());
    }));

    join_all(handles).await;

    let mut conn = sqlx::MySqlConnection::connect(&conn_string).await.unwrap();
    let mut retry = 0;
    while retry <= 10 {
        retry += 1;
        let check = async {
            verify_bank_accounts(&conn_string, false)
                .await
                .context("verify")?;
            let (accounts, _) = list_bank_accounts(&mut conn, false).await.context("list")?;
            info!("accounts: {:?}", accounts);
            if use_tiflash {
                verify_bank_accounts(&conn_string, true)
                    .await
                    .context("verify_tiflash")?;
                let (tiflash_accounts, _) = list_bank_accounts(&mut conn, true)
                    .await
                    .context("list_tiflash")?;
                info!("accounts from TiFlash: {:?}", accounts);
                assert_eq!(accounts, tiflash_accounts);
            }
            Ok(())
        };
        retry_or_panic!(check.await);
        return;
    }
    let running_task_metrics = tikv::read_pool::metrics::UNIFIED_READ_POOL_RUNNING_TASKS
        .deref()
        .collect();
    let running_tasks = tikv::read_pool::RUNNING_TASKS.deref();
    info!(
        "running tasks: {:?}, metrics: {:?}",
        running_tasks, running_task_metrics
    );
    panic!("jepsen_bank: final check retry limit exceeded");
}

async fn bank_transfer(
    tag: &str,
    conn_string: &str,
    from: usize,
    to: usize,
    amount: i32,
    optimistic_txn: bool,
    padding: &[u8],
) -> Result<()> {
    let mut txn = Transaction::begin(tag, conn_string, optimistic_txn)
        .await
        .context("begin")?;
    let hex_padding = hex::encode(padding);
    let sqls = vec![
        format!(
            "update `{BANK_DB_NAME}`.`{ACCOUNTS_TABLE_NAME}` \
                        set balance = balance - {amount}, padding = 0x{hex_padding} \
                        where id = {from}",
        ),
        format!(
            "update `{BANK_DB_NAME}`.`{ACCOUNTS_TABLE_NAME}` \
                        set balance = balance + {amount}, padding = 0x{hex_padding} \
                        where id = {to}",
        ),
    ];

    for sql in &sqls {
        info!("{} bank_transfer: executing sql", tag; "sql" => sql, "start_ts" => txn.start_ts());
        sqlx::query(sql)
            .execute(txn.conn())
            .await
            .context(format!("bank_transfer: {sql}"))?;
    }
    txn.commit().await.context("bank_transfer_commit")
}

async fn verify_bank_accounts(conn_string: &str, use_tiflash: bool) -> Result<()> {
    let mut conn = sqlx::MySqlConnection::connect(conn_string)
        .await
        .context("connect")?;
    sqlx::query("begin")
        .execute(&mut conn)
        .await
        .context("verify_begin")?;
    let engine_hint = get_engine_hint(use_tiflash, ACCOUNTS_TABLE_NAME);
    // Cast sum to "signed", as sum() return Decimal which is not easy to handle.
    let sql = format!(
        "select {engine_hint} cast(sum(balance) as signed) as sum, \
         TIDB_CURRENT_TSO() as tso \
         from `{BANK_DB_NAME}`.`{ACCOUNTS_TABLE_NAME}`"
    );
    let row = sqlx::query(&sql)
        .fetch_one(&mut conn)
        .await
        .context("select sum")?;
    let sum: i32 = row.try_get("sum").unwrap_or_else(|err| {
        #[cfg(feature = "debug-trace-shard-data")]
        kvengine::debug::dump_snap_history();

        panic!("try get sum failed: {:?}, use_tiflash {}", err, use_tiflash)
    });
    let tso: i64 = row.get("tso");
    if sum != 0 {
        match list_bank_accounts(&mut conn, use_tiflash).await {
            Ok((accounts, tso_accounts)) => {
                #[cfg(feature = "debug-trace-shard-data")]
                kvengine::debug::dump_snap_history();

                panic!(
                    "sum is not zero: {} (tso:{}), accounts {:?} (tso:{}), use_tiflash {}",
                    sum, tso, accounts, tso_accounts, use_tiflash
                );
            }
            Err(err) => {
                #[cfg(feature = "debug-trace-shard-data")]
                kvengine::debug::dump_snap_history();

                panic!(
                    "sum is not zero: {} (tso:{}), list accounts err {:?}, use_tiflash {}",
                    sum, tso, err, use_tiflash
                );
            }
        }
    }
    let _ = sqlx::query("commit")
        .execute(&mut conn)
        .await
        .context("verify_commit");
    let _ = conn.close().await;
    info!("verify_bank_accounts: ok"; "tso" => tso, "use_tiflash" => use_tiflash);
    Ok(())
}

#[derive(PartialEq)]
struct Account {
    id: i32,
    balance: i32,
    padding: Vec<u8>,
}

impl fmt::Debug for Account {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Account")
            .field("id", &self.id)
            .field("balance", &self.balance)
            .field("padding", &hex::encode(&self.padding))
            .finish()
    }
}

async fn list_bank_accounts<'a, E>(
    executor: E,
    use_tiflash: bool,
) -> Result<(Vec<Account>, i64 /* tso */)>
where
    E: sqlx::Executor<'a, Database = MySql>,
{
    let engine_hint = get_engine_hint(use_tiflash, ACCOUNTS_TABLE_NAME);
    let sql = format!(
        "select {engine_hint} id, balance, padding, TIDB_CURRENT_TSO() as tso from `{BANK_DB_NAME}`.`{ACCOUNTS_TABLE_NAME}` order by id"
    );
    let mut tso: Option<i64> = None;
    let rows = sqlx::query(&sql)
        .fetch_all(executor)
        .await
        .context("select all")?;
    let rows_len = rows.len();
    let accounts = rows
        .into_iter()
        .map(|row| {
            let id: i32 = row.get("id");
            let balance: i32 = row.get("balance");
            let mut padding: Vec<u8> = row.get("padding");
            padding.truncate(16);
            let _ = tso.get_or_insert_with(|| row.get("tso"));
            Account {
                id,
                balance,
                padding,
            }
        })
        .collect::<Vec<_>>();

    if rows_len != BANK_ACCOUNTS {
        error!("list bank accounts: rows len not match";
            "rows_len" => rows_len, "accounts" => ?accounts, "use_tiflash" => use_tiflash);
        bail!(
            "rows len not match: {}, detail {:?}, use_tiflash {}",
            rows_len,
            accounts,
            use_tiflash
        );
    }

    Ok((accounts, tso.unwrap()))
}

pub(crate) fn check_jepsen() {
    let jepsen_txns = JEPSEN_BANK_TXN_COUNTER.load(Ordering::Relaxed);
    let threshold = env_param("JEPSEN_TXNS_THRESHOLD", 100);
    assert!(
        jepsen_txns >= threshold,
        "Jepsen transactions are too few: {} (threshold: {})",
        jepsen_txns,
        threshold
    );
}
