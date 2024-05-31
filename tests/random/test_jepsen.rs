// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::atomic::Ordering::Relaxed, time::Duration};

use anyhow::{Context, Result};
use futures::future::join_all;
use rand::prelude::*;
use sqlx::{MySql, Pool, Row};
// use sqlx::types::Decimal;
use test_cloud_server::{keyspace::KeyspaceManager, tidb::TidbCluster};
use tikv_util::{error, info, time::Instant};

use crate::{test_tidb::TXN_FILE_MIN_SIZE, JEPSEN_BANK_TXN_COUNTER};

pub(crate) const JEPSEN_BANK_WORKLOAD_CONCURRENCY: usize = 4;
const BANK_DB_NAME: &str = "jepsen-bank";
const BANK_ACCOUNTS: usize = 10;
const BANK_TXN_FILE_RATIO: f64 = 0.5;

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
            padding varbinary({TXN_FILE_MIN_SIZE}) not null default 0x0)"
        ),
    ];
    for account_id in 0..BANK_ACCOUNTS {
        sqls.push(format!(
            "insert into `{BANK_DB_NAME}`.`accounts` \
            (id) values ({account_id})"
        ));
    }
    for sql in sqls {
        info!("{} executing sql", tag; "sql" => &sql);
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

            let start_time = Instant::now();
            while start_time.saturating_elapsed() < timeout {
                let mut padding = [0u8; TXN_FILE_MIN_SIZE as usize];
                let mut random = || {
                    let mut rng = thread_rng();
                    let from_to = (0..BANK_ACCOUNTS).choose_multiple(&mut rng, 2);
                    let amount = rng.gen_range(0..100);
                    rng.fill(&mut padding);
                    let use_txn_file = rng.gen_bool(BANK_TXN_FILE_RATIO);
                    (from_to[0], from_to[1], amount, use_txn_file)
                };
                let (from, to, amount, use_txn_file) = random();

                // TODO: handle error
                bank_transfer(&tag, &pool, from, to, amount, use_txn_file, &padding)
                    .await
                    .unwrap();
                JEPSEN_BANK_TXN_COUNTER.fetch_add(1, Relaxed);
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
) -> Result<()> {
    let txn_mode = if use_txn_file {
        "pessimistic"
    } else {
        "optimistic"
    };
    let hex_padding = hex::encode(padding);
    let sqls = vec![
        format!("set tidb_txn_mode = '{txn_mode}'"),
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
    let mut tx = pool.begin().await.context("begin")?;
    for sql in sqls {
        info!("{} executing sql", tag; "sql" => &sql);
        sqlx::query(&sql)
            .execute(&mut tx)
            .await
            .with_context(|| format!("execute sql: {}", sql))?;
    }
    match tx.commit().await {
        Ok(_) => Ok(()),
        Err(err) if is_db_error_retryable(&err) => {
            info!("{} ignore retryable error", tag; "err" => ?err);
            Ok(())
        }
        Err(err) => {
            error!("{} commit failed", tag; "err" => ?err);
            Err(err).context("commit")
        }
    }
}

async fn verify_bank_accounts(pool: &Pool<MySql>) -> Result<()> {
    let mut tx = pool.begin().await.context("begin")?;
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
        E: sqlx::Executor<'a, Database=MySql>,
{
    let sql = format!("select * from `{BANK_DB_NAME}`.`accounts`");
    let rows = sqlx::query(&sql)
        .fetch_all(executor)
        .await
        .context("select all")?;
    assert_eq!(rows.len(), BANK_ACCOUNTS);
    for row in rows {
        let id: i32 = row.get("id");
        let balance: i32 = row.get("balance");
        let padding: Vec<u8> = row.get("padding");
        info!(
            "id: {}, balance: {}, padding: {}",
            id,
            balance,
            hex::encode(padding)
        );
    }
    Ok(())
}

const RETRYABLE_DB_ERR_MSGS: &[&str] =
    &["Write conflict", "Deadlock found when trying to get lock"];

fn is_db_error_retryable(err: &sqlx::Error) -> bool {
    match err {
        sqlx::Error::Database(db_err) => RETRYABLE_DB_ERR_MSGS
            .iter()
            .any(|msg| db_err.message().contains(msg)),
        _ => false,
    }
}
