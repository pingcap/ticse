// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cell::RefCell,
    sync::{atomic::Ordering, Arc},
    time::Duration,
};

use anyhow::Context;
use log_wrappers::hex_encode_upper;
use rand::prelude::*;
use schema::schema::StorageClass;
use sqlx::Executor;
use test_cloud_server::{
    keyspace::{make_row_key, KeyspaceManager},
    must_wait,
    table::TableMeta,
    tidb::TidbCluster,
    ServerCluster,
};
use tikv_util::info;

use crate::{
    sql_util::retry_or_panic,
    test_tidb::{connect_tidb, query_tidb_table_schema},
    Running, ALTER_TABLE_IA_COUNTER, ALTER_TABLE_NON_IA_COUNTER, ASYNC_SHARD_COUNTER,
};

type Result<T> = anyhow::Result<T>;

pub(crate) async fn spawn_alter_storage_class(
    tc: TidbCluster,
    keyspace_manager: KeyspaceManager,
    tables: Vec<Arc<TableMeta>>,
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
    while running.get() {
        let (interval, skip, table) = random();
        tokio::time::sleep(interval).await;
        if skip {
            continue;
        }

        let target_sc = if table.storage_class() != StorageClass::Ia {
            StorageClass::Ia
        } else {
            // TODO: Convert to non-IA.
            continue;
        };
        info!("alter storage class"; "table" => ?table, "target" => ?target_sc);
        retry_or_panic!(
            alter_storage_class(&tc, &keyspace_manager, table, target_sc)
                .await
                .context("alter_sc")
        );
        if target_sc == StorageClass::Ia {
            ALTER_TABLE_IA_COUNTER.fetch_add(1, Ordering::Relaxed);
        } else {
            ALTER_TABLE_NON_IA_COUNTER.fetch_add(1, Ordering::Relaxed);
        }
    }
}

async fn alter_storage_class(
    tc: &TidbCluster,
    keyspace_manager: &KeyspaceManager,
    table: &TableMeta,
    storage_class: StorageClass,
) -> Result<()> {
    let pool = connect_tidb(tc, keyspace_manager, table.keyspace_id()).await;
    let mut conn = pool.acquire().await.context("acquire")?;
    let storage_str = match storage_class {
        StorageClass::Unspecified => "",
        StorageClass::Standard => r#"{"storage_class": "STANDARD"}"#,
        StorageClass::Ia => r#"{"storage_class": "IA"}"#,
    };

    let alter_table = format!(
        "ALTER TABLE `{}`.`{}` ENGINE_ATTRIBUTE = '{}'",
        table.db_name(),
        table.table_name(),
        storage_str
    );
    info!("alter table: {}", &alter_table);
    conn.execute(alter_table.as_str())
        .await
        .context("alter_table")?;

    let schema = query_tidb_table_schema(&mut conn, table.db_name(), table.table_name())
        .await
        .context("query_schema")?;
    assert_eq!(table.id(), schema.id);
    assert_eq!(storage_class, schema.storage_class);
    table.set_storage_class(storage_class);
    Ok(())
}

pub(crate) fn check_storage_class(
    cluster: &ServerCluster,
    tables: &[Arc<TableMeta>],
    timeout: Duration,
) {
    let mut async_shards = 0;
    for table in tables {
        let expect_sc = table.storage_class();
        let expect_sync = expect_sc.is_sync();

        let mut key = make_row_key(table.keyspace_id(), table.id(), b"");
        let end_key = make_row_key(table.keyspace_id(), table.id() + 1, b"");
        let region_id: RefCell<Option<u64>> = RefCell::new(None);
        while key < end_key {
            info!("check storage class";
                "table" => ?table,
                "expect_sc" => ?expect_sc,
                "expect_sync" => expect_sync,
                "start_key" => hex_encode_upper(&key),
                "end_key" => hex_encode_upper(&end_key),
            );
            must_wait(
                || {
                    let Some(shard) = cluster.get_active_shard_by_key(&key) else {
                        return false;
                    };
                    *region_id.borrow_mut() = Some(shard.id);

                    let snap = shard.new_snap_access();

                    let ok = expect_sc == shard.get_storage_class();
                    let check_sync = || {
                        if expect_sync {
                            snap.is_sync()
                        } else {
                            !snap.is_sync() || snap.write_cf_level_n_is_empty()
                        }
                    };
                    let ok = ok && check_sync();
                    info!("check storage class"; "table" => ?table, "snap" => ?snap.display(), "ok" => ok);
                    if ok {
                        key = snap.get_end_key().to_vec();
                        if !expect_sync {
                            async_shards += 1;
                        }
                    }
                    ok
                },
                timeout.as_secs() as usize,
                || {
                    let region_id = *region_id.borrow();
                    let snap = region_id.and_then(|region_id| {
                        cluster
                            .get_active_shard(region_id)
                            .map(|x| x.new_snap_access().display())
                    });
                    format!(
                        "check storage class failed: table: {:?}, shard: {:?}:{:?}",
                        table, region_id, snap,
                    )
                },
            );
        }
    }

    ASYNC_SHARD_COUNTER.fetch_add(async_shards, Ordering::Relaxed);
}
