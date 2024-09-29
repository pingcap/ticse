// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{fmt, sync::atomic::Ordering::Relaxed, time::Duration};

use anyhow::Context;
use futures::future::join_all;
use rand::prelude::*;
use sqlx::{Connection, MySql, Row};
use test_cloud_server::{keyspace::KeyspaceManager, tidb::TidbCluster, KvEnginesHolder};
use tikv_util::{info, time::Instant, warn};

use crate::{
    sql_util::{gen_padding, is_error_retryable, retry_or_panic, Transaction, MAX_PADDING_SIZE},
    JEPSEN_BANK_TXN_COUNTER, JEPSEN_BANK_TXN_RETRY_COUNTER,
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
        wait_tiflash_replicas_available(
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
    kv_engines: KvEnginesHolder,
    timeout: Duration,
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
        let handle = tokio::spawn(async move {
            let tag = format!("bank-{}-{}", keyspace_id, tid);

            let mut padding = [0u8; MAX_PADDING_SIZE];
            let start_time = Instant::now();
            while start_time.saturating_elapsed() < timeout {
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
        });
        handles.push(handle);
    }

    let kv_engines_copy = kv_engines.clone();
    let conn_string_copy = conn_string.clone();
    handles.push(tokio::spawn(async move {
        let start_time = Instant::now();
        while start_time.saturating_elapsed() < timeout {
            retry_or_panic!(
                verify_bank_accounts(&conn_string_copy, false, Some(&kv_engines_copy))
                    .await
                    .context("verify_bank_accounts")
            );
            if use_tiflash {
                retry_or_panic!(
                    verify_bank_accounts(&conn_string_copy, true, None)
                        .await
                        .context("verify_bank_accounts (tiflash)")
                );
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }));

    join_all(handles).await;

    let mut conn = sqlx::MySqlConnection::connect(&conn_string).await.unwrap();
    verify_bank_accounts(&conn_string, false, Some(&kv_engines))
        .await
        .unwrap();
    let (accounts, _) = list_bank_accounts(&mut conn, false).await.unwrap();
    info!("accounts: {:?}", accounts);
    if use_tiflash {
        verify_bank_accounts(&conn_string, true, None)
            .await
            .unwrap();
        let (tiflash_accounts, _) = list_bank_accounts(&mut conn, true).await.unwrap();
        info!("accounts from TiFlash: {:?}", accounts);
        assert_eq!(accounts, tiflash_accounts);
    }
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

async fn verify_bank_accounts(
    conn_string: &str,
    use_tiflash: bool,
    kv_engines: Option<&KvEnginesHolder>,
) -> Result<()> {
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
    let sum: i32 = row.get("sum");
    let tso: i64 = row.get("tso");
    if sum != 0 {
        // sum again
        let row = sqlx::query(&sql)
            .fetch_one(&mut conn)
            .await
            .context("select sum 2")?;
        let sum2: i32 = row.get("sum");
        let tso2: i64 = row.get("tso");

        let (accounts, tso_accounts) = list_bank_accounts(&mut conn, use_tiflash).await?;

        // sum 3
        let row = sqlx::query(&sql)
            .fetch_one(&mut conn)
            .await
            .context("select sum 3")?;
        let sum3: i32 = row.get("sum");
        let tso3: i64 = row.get("tso");

        if let Some(kv_engines) = kv_engines {
            print_kv_engines(kv_engines);
        }
        kvengine::debug::print_snap_history();

        panic!(
            "sum is not zero: {} (tso:{}), accounts {:?} (tso:{}), use_tiflash {}, sum2: {} (tso:{}), sum3: {} (tso:{})",
            sum, tso, accounts, tso_accounts, use_tiflash, sum2, tso2, sum3, tso3
        );
    }
    let _ = sqlx::query("commit")
        .execute(&mut conn)
        .await
        .context("verify_commit");
    let _ = conn.close().await;
    info!("verify_bank_accounts: ok"; "tso" => tso, "use_tiflash" => use_tiflash);
    Ok(())
}

fn print_kv_engines(kv_engines: &KvEnginesHolder) {
    let kvengines = kv_engines.get_all_kv_engines();
    for kv in kvengines {
        for id_ver in kv.get_all_shard_id_vers() {
            let Some(shard) = kv.get_shard(id_ver.id) else {
                continue;
            };
            if !shard.is_active() {
                continue;
            }

            let snap = shard.new_snap_access();
            snap.print_write_cf(u64::MAX);
        }
    }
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
    assert_eq!(rows.len(), BANK_ACCOUNTS);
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
    Ok((accounts, tso.unwrap()))
}

// Hint: /*+ READ_FROM_STORAGE(TIFLASH[t1], TIKV[t2]) */
fn get_engine_hint(use_tiflash: bool, tb: &str) -> String {
    let engine = if use_tiflash { "TIFLASH" } else { "TIKV" };
    format!("/*+ READ_FROM_STORAGE({engine}[{tb}]) */")
}

async fn query_tiflash_progress<'a, E>(
    executor: E,
    db: &str,
    tb: &str,
) -> Result<(bool /* available */, f64 /* progress */)>
where
    E: sqlx::Executor<'a, Database = MySql>,
{
    let sql = format!(
        "select available, progress from information_schema.tiflash_replica where TABLE_SCHEMA='{db}' and TABLE_NAME='{tb}'"
    );
    let row = sqlx::query(&sql).fetch_one(executor).await.context(sql)?;
    let available: i32 = row.get("available");
    let progress: f64 = row.get("progress");
    Ok((available != 0, progress))
}

async fn wait_tiflash_replicas_available(
    tag: &str,
    pool: &sqlx::pool::Pool<MySql>,
    db: &str,
    tb: &str,
    timeout: Duration,
) {
    let start = Instant::now_coarse();
    while start.saturating_elapsed() < timeout {
        let (available, progress) = query_tiflash_progress(pool, db, tb).await.unwrap();
        if available {
            info!("{} TiFlash replicas available", tag; "db" => db, "tb" => tb, "progress" => progress);
            return;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let (available, progress) = query_tiflash_progress(pool, db, tb).await.unwrap();
    panic!(
        "{} TiFlash replicas not available, db {}, tb {}, available {}, progress {}",
        tag, db, tb, available, progress,
    );
}
