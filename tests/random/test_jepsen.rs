// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::atomic::Ordering::Relaxed, time::Duration};

use anyhow::{Context, Result};
use futures::future::join_all;
use rand::prelude::*;
use sqlx::{MySql, Pool, Row};
use test_cloud_server::{keyspace::KeyspaceManager, tidb::TidbCluster};
use tikv_util::{error, info, time::Instant};

use crate::{
    test_txn_file::{TXN_CHUNK_MAX_SIZE, TXN_FILE_MIN_SIZE},
    JEPSEN_BANK_TXN_COUNTER, JEPSEN_BANK_TXN_RETRY_COUNTER,
};

pub(crate) const JEPSEN_BANK_WORKLOAD_CONCURRENCY: usize = 4;
const BANK_DB_NAME: &str = "jepsen-bank";
const BANK_ACCOUNTS: usize = 10;
const BANK_TXN_FILE_RATIO: f64 = 0.5;

const MAX_PADDING_SIZE: usize = TXN_CHUNK_MAX_SIZE * 2;

// Ref: https://github.com/tidbcloud/tidb-cse/blob/release-7.1-keyspace/kv/error.go, TxnRetryableMark
const TIDB_TXN_RETRYABLE_MARK: &str = "[try again later]";
const DEADLOCK_ERR_MSG: &str = "Deadlock found";
const RETRYABLE_DB_ERR_MSGS: &[&str] =
    &[TIDB_TXN_RETRYABLE_MARK, "Write conflict", DEADLOCK_ERR_MSG];

fn is_db_error_retryable(err: &sqlx::Error) -> bool {
    match err {
        sqlx::Error::Database(db_err) => RETRYABLE_DB_ERR_MSGS
            .iter()
            .any(|msg| db_err.message().contains(msg)),
        _ => false,
    }
}

fn gen_padding(rng: &mut ThreadRng, buf: &mut [u8]) -> usize {
    static PADDING_LENS: [usize; 4] = [
        TXN_FILE_MIN_SIZE,
        TXN_CHUNK_MAX_SIZE / 2,
        TXN_CHUNK_MAX_SIZE,
        MAX_PADDING_SIZE,
    ];
    let len = PADDING_LENS.choose(rng).unwrap();
    rng.fill(&mut buf[..*len]);
    *len
}

pub(crate) async fn prepare_jepsen_bank(
    tc: TidbCluster,
    keyspace_manager: KeyspaceManager,
    keyspace_id: u32,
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
        "SET GLOBAL tidb_enable_txn_file = 'ON'".to_string(),
        format!("drop database if exists `{BANK_DB_NAME}`"),
        format!("create database `{BANK_DB_NAME}`"),
        format!(
            "create table `{BANK_DB_NAME}`.`accounts` \
            (id int not null primary key, \
            balance int not null default 0, \
            padding varbinary({MAX_PADDING_SIZE}) not null default 0x0)"
        ),
    ];
    for account_id in 0..BANK_ACCOUNTS {
        sqls.push(format!(
            "insert into `{BANK_DB_NAME}`.`accounts` (id) values ({account_id})"
        ));
    }
    for sql in sqls {
        info!("{} prepare_jepsen_bank", tag; "sql" => &sql);
        sqlx::query(&sql).execute(&pool).await.unwrap();
    }
}

pub(crate) async fn run_jepsen_bank(
    tc: TidbCluster,
    keyspace_manager: KeyspaceManager,
    keyspace_id: u32,
    timeout: Duration,
) {
    let keyspace_name = keyspace_manager
        .get_keyspace_meta(keyspace_id)
        .unwrap()
        .name();
    let tidb_idx = TidbCluster::get_idx_by_keyspace_name(&keyspace_name);
    let params = tc.tidb.conn_params(tidb_idx);
    let conn_string = params.conn_string(BANK_DB_NAME);
    let pool = sqlx::MySqlPool::connect(&conn_string).await.unwrap();

    let mut handles = Vec::with_capacity(JEPSEN_BANK_WORKLOAD_CONCURRENCY);
    for tid in 0..JEPSEN_BANK_WORKLOAD_CONCURRENCY {
        let pool = pool.clone();
        let handle = tokio::spawn(async move {
            let tag = format!("bank-{}-{}", keyspace_id, tid);

            let mut padding = [0u8; MAX_PADDING_SIZE];
            let start_time = Instant::now();
            while start_time.saturating_elapsed() < timeout {
                let mut random = || {
                    let mut rng = thread_rng();
                    let from_to = (0..BANK_ACCOUNTS).choose_multiple(&mut rng, 2);
                    let amount = rng.gen_range(0..100);
                    let padding_len = gen_padding(&mut rng, &mut padding);
                    let use_txn_file = rng.gen_bool(BANK_TXN_FILE_RATIO);
                    (from_to[0], from_to[1], amount, padding_len, use_txn_file)
                };
                let (from, to, amount, padding_len, use_txn_file) = random();
                let padding = &padding[..padding_len];

                let ok = bank_transfer(&tag, &pool, from, to, amount, use_txn_file, padding)
                    .await
                    .unwrap_or_else(|err| {
                        panic!("{} bank_transfer error: {:?}", tag, err);
                    });
                if ok {
                    JEPSEN_BANK_TXN_COUNTER.fetch_add(1, Relaxed);
                } else {
                    JEPSEN_BANK_TXN_RETRY_COUNTER.fetch_add(1, Relaxed);
                }
            }
        });
        handles.push(handle);
    }

    let pool_copy = pool.clone();
    handles.push(tokio::spawn(async move {
        let start_time = Instant::now();
        while start_time.saturating_elapsed() < timeout {
            verify_bank_accounts(&pool_copy).await.unwrap();
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }));

    join_all(handles).await;
    verify_bank_accounts(&pool).await.unwrap();
    show_bank_accounts(&pool).await.unwrap();
}

async fn bank_transfer(
    tag: &str,
    pool: &Pool<MySql>,
    from: usize,
    to: usize,
    amount: i32,
    use_txn_file: bool,
    padding: &[u8],
) -> Result<bool> {
    let txn_mode = if use_txn_file {
        "optimistic"
    } else {
        "pessimistic"
    };
    let hex_padding = hex::encode(padding);
    let sqls = vec![
        format!("begin {txn_mode}"),
        format!(
            "update `{BANK_DB_NAME}`.`accounts` \
                        set balance = balance - {amount}, padding = 0x{hex_padding} \
                        where id = {from}",
        ),
        format!(
            "update `{BANK_DB_NAME}`.`accounts` \
                        set balance = balance + {amount}, padding = 0x{hex_padding} \
                        where id = {to}",
        ),
    ];

    let mut conn = pool.acquire().await.context("acquire")?;
    for sql in &sqls {
        info!("{} bank_transfer: executing sql", tag; "sql" => sql);
        match sqlx::query(sql).execute(&mut conn).await {
            Ok(_) => {}
            Err(sqlx::Error::Database(err)) if err.message().contains(DEADLOCK_ERR_MSG) => {
                info!("{} bank_transfer: ignore deadlock, retry", tag; "sql" => sql, "err" => ?err);
                return Ok(false);
            }
            Err(err) => {
                error!("{} bank_transfer: execute failed", tag; "sql" => sql, "err" => ?err);
                return Err(err).with_context(|| format!("bank_transfer: sql: {}", sql));
            }
        }
    }
    match sqlx::query("commit").execute(&mut conn).await {
        Ok(_) => Ok(true),
        Err(err) if is_db_error_retryable(&err) => {
            info!("{} bank_transfer: commit ignore retryable error", tag; "err" => ?err);
            Ok(false)
        }
        Err(err) => {
            error!("{} bank_transfer: commit failed", tag; "err" => ?err);
            Err(err).context("bank_transfer commit")
        }
    }
}

async fn verify_bank_accounts(pool: &Pool<MySql>) -> Result<()> {
    let mut tx = pool.begin().await.context("begin")?;
    // Cast to signed, as sum() return Decimal which is verbose to handle.
    let sql =
        format!("select cast(sum(balance) as signed) as sum from `{BANK_DB_NAME}`.`accounts`");
    let rows = sqlx::query(&sql)
        .fetch_one(&mut tx)
        .await
        .context("select sum")?;
    let sum: i32 = rows.get("sum");
    if sum != 0 {
        show_bank_accounts(&mut tx).await?;
        panic!("sum is not zero: {}", sum);
    }
    Ok(())
}

async fn show_bank_accounts<'a, E>(executor: E) -> Result<()>
where
    E: sqlx::Executor<'a, Database = MySql>,
{
    let sql = format!("select id, balance, padding from `{BANK_DB_NAME}`.`accounts`");
    let rows = sqlx::query(&sql)
        .fetch_all(executor)
        .await
        .context("select all")?;
    assert_eq!(rows.len(), BANK_ACCOUNTS);
    let results = rows
        .into_iter()
        .map(|row| {
            let id: i32 = row.get("id");
            let balance: i32 = row.get("balance");
            let mut padding: Vec<u8> = row.get("padding");
            padding.truncate(16);
            (id, balance, hex::encode(padding))
        })
        .collect::<Vec<_>>();
    info!("show_bank_accounts: {:?}", results);
    Ok(())
}
