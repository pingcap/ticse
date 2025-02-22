// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    convert::{TryInto},
    fmt,
    sync::{atomic::Ordering, Arc},
    time::Duration,
};

use anyhow::Context;
use parking_lot::Mutex;
use rand::prelude::*;
use schema::schema::StorageClass;
use sqlx::{Executor, MySqlPool, Row};
use test_cloud_server::{keyspace::KeyspaceManager, tidb::TidbCluster};
use tikv_util::info;

use crate::{
    sql_util::retry_or_panic, test_tidb::connect_tidb, Running, ALTER_TABLE_IA_COUNTER,
    ALTER_TABLE_NON_IA_COUNTER,
};

type Result<T> = anyhow::Result<T>;

#[derive(Clone)]
pub(crate) struct TableStorageClass {
    pub db: String,
    pub table: String,
    storage_class: Arc<Mutex<StorageClass>>,
}

impl TableStorageClass {
    pub fn new(db: String, table: String) -> Self {
        TableStorageClass {
            db,
            table,
            storage_class: Arc::new(Mutex::new(StorageClass::Unspecified)),
        }
    }

    pub fn storage_class(&self) -> StorageClass {
        *self.storage_class.lock()
    }

    pub fn set_storage_class(&self, storage_class: StorageClass) {
        *self.storage_class.lock() = storage_class;
    }
}

impl fmt::Debug for TableStorageClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TableStorageClass")
            .field("db", &self.db)
            .field("table", &self.table)
            .field("sc", &self.storage_class.lock())
            .finish()
    }
}

pub(crate) async fn spawn_alter_storage_class(
    tc: TidbCluster,
    keyspace_manager: KeyspaceManager,
    keyspace_id: u32,
    tables: Vec<TableStorageClass>,
    ia_table_ratio: f64,
    max_interval: Duration,
    running: Running,
) {
    let random = || {
        let mut rng = thread_rng();
        let interval = rng.gen_range(Duration::ZERO..=max_interval);
        let skip = !rng.gen_bool(ia_table_ratio);
        let table = tables.choose(&mut rng).unwrap();
        (interval, skip, table)
    };
    let pool = connect_tidb(&tc, &keyspace_manager, keyspace_id).await;
    while running.get() {
        let (interval, skip, table) = random();
        tokio::time::sleep(interval).await;
        if skip {
            continue;
        }

        let target_sc = if table.storage_class() != StorageClass::Ia {
            StorageClass::Ia
        } else {
            // Convert to non-IA.
            continue;
        };
        info!("alter storage class"; "table" => ?table, "target" => ?target_sc);
        retry_or_panic!(
            alter_storage_class(&pool, &table.db, &table.table, target_sc)
                .await
                .context("alter_sc")
        );
        table.set_storage_class(target_sc);
        if target_sc == StorageClass::Ia {
            ALTER_TABLE_IA_COUNTER.fetch_add(1, Ordering::Relaxed);
        } else {
            ALTER_TABLE_NON_IA_COUNTER.fetch_add(1, Ordering::Relaxed);
        }
    }
}

async fn alter_storage_class(
    pool: &MySqlPool,
    db: &str,
    table: &str,
    storage_class: StorageClass,
) -> Result<()> {
    let mut conn = pool.acquire().await.context("acquire")?;
    let storage_str = match storage_class {
        StorageClass::Unspecified => "",
        StorageClass::Standard => r#"{"storage_class": "STANDARD"}"#,
        StorageClass::Ia => r#"{"storage_class": "IA"}"#,
    };

    let alter_table = format!("ALTER TABLE `{db}`.`{table}` ENGINE_ATTRIBUTE = '{storage_str}'");
    conn.execute(alter_table.as_str()).await.context("alter_table")?;

    let current_storage_class = query_storage_class(&mut conn, db, table)
        .await
        .context("query_sc")?;
    assert_eq!(storage_class, current_storage_class);
    Ok(())
}

async fn query_storage_class<'a, E>(executor: E, db: &str, table: &str) -> Result<StorageClass>
where
    E: sqlx::Executor<'a, Database = sqlx::MySql>,
{
    let query = "SELECT TIDB_STORAGE_CLASS FROM INFORMATION_SCHEMA.TABLES \
                       WHERE TABLE_SCHEMA = ? and TABLE_NAME = ?";
    let row = sqlx::query(query)
        .bind(db)
        .bind(table)
        .fetch_one(executor)
        .await
        .context("select_schema")?;
    let sc: String = row.get(0);
    Ok(sc.as_str().try_into().unwrap())
}
