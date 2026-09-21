// Copyright 2026 PingCAP, Inc.

use std::{net::TcpListener, path::PathBuf, sync::Arc, time::Duration};

use anyhow::Context;
use cloud_worker::native_br::{
    RestoreProgressResponse, RestoreState, test_utils::NativeBrSvcClient,
};
use futures::executor::block_on;
use pd_client::pd_control::PdScheduleConfig;
use security::SecurityManager;
use sqlx::{
    AssertSqlSafe, ConnectOptions, Connection, MySqlConnection, Row, mysql::MySqlConnectOptions,
};
use test_cloud_server::{
    oss::prepare_dfs,
    tidb::{PdServerMode, StartTidbOptions, TidbCluster},
};
use tidb_table_mutation::{
    Error, UpdateOptions, UpdateTarget,
    storage::{RemoteStorage, UpdateSession, UpdateStorage},
    update_columns,
};
use tikv_util::config::ReadableSize;

use crate::{
    init_logger, new_security_config,
    test_tidb::{Switches, prepare_cluster},
};

const TIMEOUT: Duration = Duration::from_secs(180);
const TABLES: &[(&str, &[&str])] = &[
    ("user", &["User"]),
    ("global_priv", &["User"]),
    ("global_grants", &["User"]),
    ("db", &["User"]),
    ("tables_priv", &["User"]),
    ("columns_priv", &["User"]),
    ("role_edges", &["FROM_USER", "TO_USER"]),
    ("default_roles", &["User"]),
    ("password_history", &["User"]),
];

#[test]
fn test_mysql_user_prefix_update_allows_login_and_write_after_tidb_restart() {
    run_test(false);
}

#[test]
fn test_online_snapshot_rewrites_mysql_users_before_success() {
    run_test(true);
}

fn run_test(online_snapshot: bool) {
    static LOGGER: std::sync::Once = std::sync::Once::new();
    LOGGER.call_once(init_logger);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let _guard = runtime.enter();
    let (_temp, _oss, dfs) = prepare_dfs("table_mutation_");
    let security = new_security_config();
    let unused_local_port = || {
        TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    let binary = |env, sibling| {
        std::env::var_os(env)
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(sibling))
    };
    let tc = TidbCluster::new(
        PdServerMode::Normal,
        binary("PD_BIN", "../../pd-cse/bin/pd-server"),
        unused_local_port(),
        PdScheduleConfig::default(),
        binary("TIDB_BIN", "../../tidb-cse/bin/tidb-server"),
        unused_local_port() - 1,
        unused_local_port() - 1,
        None,
        2,
        &security,
        false,
    );
    block_on(tc.start_pd(1, TIMEOUT));
    let mut switches = switches();
    switches.txn_check_backup_ts = online_snapshot;
    let mut cluster = prepare_cluster(&dfs, &security, 3, 2, &switches, &tc);
    let start_options = StartTidbOptions {
        gc_interval: "60s".into(),
        gc_lifetime: "1h".into(),
        ..Default::default()
    };
    let result = runtime.block_on(async {
        tc.start_tidb(1, TIMEOUT, "info", start_options.clone())
            .await;
        let keyspace = tc
            .pd
            .get_pd_control()
            .get_keyspace_by_name(&TidbCluster::keyspace_name(1))
            .await
            .unwrap();
        let br_client = NativeBrSvcClient::new(
            cluster.get_pure_pd_client().get_cluster_id().unwrap(),
            vec![cluster.tikv_worker_endpoints().pop().unwrap()],
            Arc::new(SecurityManager::new(&security).unwrap()),
        )
        .unwrap();
        let exercise = async {
            if online_snapshot {
                exercise_online_snapshot(&tc, keyspace.id, &br_client, start_options).await
            } else {
                exercise(&tc, keyspace.id, start_options).await
            }
        };
        tokio::time::timeout(TIMEOUT, exercise)
            .await
            .context("table mutation test timed out")?
    });
    tc.tidb.stop_all();
    cluster.stop();
    tc.pd.stop_all();
    result.unwrap();
}

async fn connect(tc: &TidbCluster, user: &str, password: &str) -> sqlx::Result<MySqlConnection> {
    connect_at(tc, 1, user, password).await
}

async fn connect_at(
    tc: &TidbCluster,
    idx: u16,
    user: &str,
    password: &str,
) -> sqlx::Result<MySqlConnection> {
    let mut options = MySqlConnectOptions::new()
        .host("127.0.0.1")
        .port(tc.tidb.port(idx))
        .username(user);
    if !password.is_empty() {
        options = options.password(password);
    }
    options.connect().await
}

async fn exercise(
    tc: &TidbCluster,
    keyspace_id: u32,
    start_options: StartTidbOptions,
) -> anyhow::Result<()> {
    let old_name = TidbCluster::keyspace_name(1);
    let old_prefix = format!("{old_name}.");
    let new_prefix = "renamed.";
    let writer = format!("{old_prefix}writer");
    let before = prepare_accounts(tc).await?;

    // Rewrite through the Rust client, without a SQL mutation or TiDB restart hook.
    let targets = TABLES
        .iter()
        .map(|(table, columns)| UpdateTarget {
            schema_name: "mysql".into(),
            table_name: (*table).into(),
            column_names: columns.iter().map(|column| (*column).into()).collect(),
        })
        .collect::<Vec<_>>();
    let mut store =
        RemoteStorage::connect(tc.pd.endpoints(), tikv_client::Config::default()).await?;
    let transform = |value: &str| {
        Ok(match value.strip_prefix(&old_prefix) {
            Some(suffix) => format!("{new_prefix}{suffix}"),
            None => value.to_owned(),
        })
    };
    let options = UpdateOptions {
        scan_batch_size: 2,
        ..Default::default()
    };

    // Cancellation drops the active session; this must not panic after a read.
    let mut session = store.begin(keyspace_id).await?;
    session.scan(b"m", b"n", 1).await?;
    drop(session);

    // TiDB generates this fixture's real general-ci index. Reject its U+FFFD
    // before committing any of the earlier tables in the same update plan.
    let mut admin = connect(tc, &tc.tidb.root(1), "").await?;
    sqlx::query("SET SESSION tidb_row_format_version = 2")
        .execute(&mut admin)
        .await?;
    sqlx::query("INSERT INTO mysql.db (Host, DB, User) VALUES ('%', ?, ?)")
        .bind("db\u{fffd}name")
        .bind(&writer)
        .execute(&mut admin)
        .await?;
    let failed = update_columns(&mut store, keyspace_id, &targets, transform, &options).await;
    assert!(matches!(failed, Err(Error::Unsupported(_))));
    for (name, expected) in [(&writer, 1), (&format!("{new_prefix}writer"), 0)] {
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM mysql.user WHERE User = ?")
            .bind(name)
            .fetch_one(&mut admin)
            .await?;
        assert_eq!(count, expected);
    }
    sqlx::query("ADMIN CHECK TABLE mysql.db")
        .execute(&mut admin)
        .await?;
    sqlx::query("DELETE FROM mysql.db WHERE Host = '%' AND DB = ? AND User = ?")
        .bind("db\u{fffd}name")
        .bind(&writer)
        .execute(&mut admin)
        .await?;
    admin.close().await?;

    // A failure on the last table must leave the earlier account rename unapplied.
    let mut invalid_targets = targets.clone();
    invalid_targets.last_mut().unwrap().column_names = vec!["missing_column".into()];
    let failed = update_columns(
        &mut store,
        keyspace_id,
        &invalid_targets,
        transform,
        &options,
    )
    .await;
    assert!(matches!(failed, Err(Error::NotFound(_))));

    let result = update_columns(&mut store, keyspace_id, &targets, transform, &options).await?;
    assert!(result.commit_ts.is_some());
    assert_eq!(result.tables.len(), TABLES.len());
    assert!(result.tables.iter().all(|table| table.changed_rows > 0));
    let unchanged = update_columns(&mut store, keyspace_id, &targets, transform, &options).await?;
    assert!(unchanged.commit_ts.is_none());
    assert!(unchanged.tables.iter().all(|table| table.changed_rows == 0));

    // Restart the same TiDB to reload privileges from the updated storage.
    tc.tidb.stop(1);
    tc.tidb.start(1, &tc.pd.endpoints(), "info", start_options);
    tc.tidb.must_healthy(1, TIMEOUT).await;
    verify_accounts(tc, 1, &old_prefix, new_prefix, &before).await
}

async fn exercise_online_snapshot(
    tc: &TidbCluster,
    source_id: u32,
    br_client: &NativeBrSvcClient,
    start_options: StartTidbOptions,
) -> anyhow::Result<()> {
    let before = prepare_accounts(tc).await?;
    let source_name = TidbCluster::keyspace_name(1);
    let target_name = TidbCluster::keyspace_name(2);
    let target_id = tc
        .pd
        .get_pd_control()
        .get_keyspace_by_name(&target_name)
        .await?
        .id;
    let mut admin = connect(tc, &tc.tidb.root(1), "").await?;
    let table_id: i64 = sqlx::query_scalar(
        "SELECT CAST(TIDB_TABLE_ID AS SIGNED) FROM information_schema.tables WHERE table_schema = 'mysql' AND table_name = 'user'",
    ).fetch_one(&mut admin).await?;

    // Force a collision in the last table, after mysql.user has been planned.
    sqlx::query("SET SESSION tidb_row_format_version = 2")
        .execute(&mut admin)
        .await?;
    sqlx::query("INSERT INTO mysql.password_history (Host, User, Password_timestamp, Password) VALUES ('%', ?, '2026-01-01 00:00:00.123456', 'collision')")
        .bind(format!("{target_name}.writer")).execute(&mut admin).await?;
    let original_users = read_table_kvs(tc, source_id, table_id).await?;
    let failed = restore_online_snapshot(br_client, &source_name, &target_name).await?;
    assert_eq!(failed.status, RestoreState::Error);
    assert_eq!(
        failed.progress.step, "rewrite mysql users",
        "{}",
        failed.error
    );
    assert!(failed.error.contains("DuplicateKey"), "{}", failed.error);
    assert_eq!(failed.restore_ts, 0);
    assert_eq!(
        read_table_kvs(tc, target_id, table_id).await?,
        original_users
    );

    // Retry the entire snapshot after removing the conflict from the source.
    // No target TiDB exists during either restore or the account rewrite.
    sqlx::query("DELETE FROM mysql.password_history WHERE User = ?")
        .bind(format!("{target_name}.writer"))
        .execute(&mut admin)
        .await?;
    admin.close().await?;
    let restored = restore_online_snapshot(br_client, &source_name, &target_name).await?;
    assert_eq!(restored.status, RestoreState::Succeed, "{}", restored.error);
    assert!(restored.restore_ts > 0);
    assert_eq!(
        read_table_kvs(tc, source_id, table_id).await?,
        original_users
    );
    connect(tc, &format!("{source_name}.writer"), "test-pass")
        .await?
        .close()
        .await?;

    // Starting the branch TiDB must only load the already rewritten privileges.
    tc.tidb.start(2, &tc.pd.endpoints(), "info", start_options);
    tc.tidb.must_healthy(2, TIMEOUT).await;
    verify_accounts(
        tc,
        2,
        &format!("{source_name}."),
        &format!("{target_name}."),
        &before,
    )
    .await?;
    let mut source = connect(tc, &format!("{source_name}.writer"), "test-pass").await?;
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM mutation_test.items")
        .fetch_one(&mut source)
        .await?;
    assert_eq!(count, 0, "branch writes leaked into the source");
    source.close().await?;
    Ok(())
}

async fn restore_online_snapshot(
    client: &NativeBrSvcClient,
    source: &str,
    target: &str,
) -> anyhow::Result<RestoreProgressResponse> {
    client
        .restore_keyspace_from_online_snapshot(1, source.into(), target.into(), true)
        .await?;
    loop {
        let progress = client.get_restore_progress(1, target.into()).await?;
        if matches!(progress.status, RestoreState::Succeed | RestoreState::Error) {
            return Ok(progress);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn read_table_kvs(
    tc: &TidbCluster,
    keyspace_id: u32,
    table_id: i64,
) -> anyhow::Result<Vec<(Vec<u8>, Vec<u8>)>> {
    use tidb_query_datatype::codec::table::encode_row_key_prefix;

    let mut storage =
        RemoteStorage::connect(tc.pd.endpoints(), tikv_client::Config::default()).await?;
    let mut session = storage.begin(keyspace_id).await?;
    // t + encoded table ID covers both records and indexes.
    let mut start = encode_row_key_prefix(table_id)[..9].to_vec();
    let end = encode_row_key_prefix(table_id + 1)[..9].to_vec();
    let mut rows = Vec::new();
    loop {
        let batch = session.scan(&start, &end, 128).await?;
        let Some((last_key, _)) = batch.last() else {
            break;
        };
        start = last_key.clone();
        start.push(0);
        rows.extend(batch);
    }
    session.rollback().await?;
    Ok(rows)
}

async fn prepare_accounts(tc: &TidbCluster) -> anyhow::Result<String> {
    let old_prefix = format!("{}.", TidbCluster::keyspace_name(1));
    let writer = format!("{old_prefix}writer");
    let role = format!("{old_prefix}reader");
    let mut admin = connect(tc, &tc.tidb.root(1), "").await?;
    sqlx::query("SET GLOBAL tidb_row_format_version = 2")
        .execute(&mut admin)
        .await?;
    sqlx::query("SET SESSION tidb_row_format_version = 2")
        .execute(&mut admin)
        .await?;

    // Bootstrap real SQL accounts and grants, including all nine target tables.
    for sql in [
        "CREATE DATABASE mutation_test".to_owned(),
        "CREATE TABLE mutation_test.items (id INT PRIMARY KEY, value VARCHAR(64))".to_owned(),
        format!("CREATE USER '{writer}'@'%' IDENTIFIED BY 'test-pass'"),
        format!("GRANT SELECT, INSERT, UPDATE ON mutation_test.* TO '{writer}'@'%'"),
        format!("GRANT SELECT ON mutation_test.items TO '{writer}'@'%'"),
        format!("GRANT BACKUP_ADMIN ON *.* TO '{writer}'@'%'"),
        format!("CREATE ROLE '{role}'@'%'"),
        format!("GRANT '{role}'@'%' TO '{writer}'@'%'"),
        format!("SET DEFAULT ROLE '{role}'@'%' TO '{writer}'@'%'"),
        format!(
            "INSERT INTO mysql.global_priv (Host, User, Priv) VALUES ('%', '{writer}', '{{}}') ON DUPLICATE KEY UPDATE Priv = '{{}}'"
        ),
        format!(
            "INSERT INTO mysql.columns_priv (Host, DB, User, Table_name, Column_name, Column_priv) VALUES ('%', 'mutation_test', '{writer}', 'items', 'value', 'Select')"
        ),
        format!(
            "INSERT INTO mysql.password_history (Host, User, Password_timestamp, Password) VALUES ('%', '{writer}', '2026-01-01 00:00:00.123456', 'history-one'), ('%', '{writer}', '2026-01-01 00:00:00.123457', 'history-two')"
        ),
    ] {
        // All interpolated names come from this fixed test fixture.
        sqlx::query(AssertSqlSafe(sql))
            .execute(&mut admin)
            .await
            .context("prepare account fixture")?;
    }
    // Bootstrap/internal SQL sessions can have written row v1. Change then
    // restore fixture values through this row-v2 session, before taking the
    // baseline. An identity UPDATE would be optimized away by TiDB.
    for (table, columns) in TABLES {
        for column in *columns {
            for expression in [
                format!("CONCAT(`{column}`, '~')"),
                format!("LEFT(`{column}`, CHAR_LENGTH(`{column}`) - 1)"),
            ] {
                sqlx::query(AssertSqlSafe(format!(
                    "UPDATE mysql.{table} SET `{column}` = {expression}"
                )))
                .execute(&mut admin)
                .await
                .context("prepare row-v2 fixture")?;
            }
        }
    }
    let before: String = sqlx::query_scalar(
        "SELECT authentication_string FROM mysql.user WHERE User = ? AND Host = '%'",
    )
    .bind(&writer)
    .fetch_one(&mut admin)
    .await?;
    admin.close().await?;
    connect(tc, &writer, "test-pass").await?.close().await?;

    Ok(before)
}

async fn verify_accounts(
    tc: &TidbCluster,
    idx: u16,
    old_prefix: &str,
    new_prefix: &str,
    before: &str,
) -> anyhow::Result<()> {
    let writer = format!("{old_prefix}writer");
    let new_writer = format!("{new_prefix}writer");
    let mut user = connect_at(tc, idx, &new_writer, "test-pass").await?;
    let identity: String = sqlx::query_scalar("SELECT CURRENT_USER()")
        .fetch_one(&mut user)
        .await?;
    assert_eq!(identity, format!("{new_writer}@%"));
    sqlx::query("INSERT INTO mutation_test.items VALUES (1, 'after-restart')")
        .execute(&mut user)
        .await?;
    sqlx::query("UPDATE mutation_test.items SET value = 'committed' WHERE id = 1")
        .execute(&mut user)
        .await?;
    let denied = sqlx::query("CREATE DATABASE forbidden_mutation_test")
        .execute(&mut user)
        .await;
    let denied = denied.expect_err("ordinary user unexpectedly acquired CREATE privilege");
    let denied = denied
        .as_database_error()
        .context("expected a privilege error")?
        .downcast_ref::<sqlx::mysql::MySqlDatabaseError>();
    assert_eq!(denied.number(), 1044);
    user.close().await?;
    let mut user = connect_at(tc, idx, &new_writer, "test-pass").await?;
    let value: String = sqlx::query_scalar("SELECT value FROM mutation_test.items WHERE id = 1")
        .fetch_one(&mut user)
        .await?;
    assert_eq!(value, "committed");
    user.close().await?;
    // A branch TiDB rejects the old keyspace prefix before authentication.
    let old_name_error = if idx == 1 { 1045 } else { 20003 };
    for (name, password, expected_error) in [
        (&writer, "test-pass", old_name_error),
        (&new_writer, "wrong-password", 1045),
    ] {
        let error = connect_at(tc, idx, name, password)
            .await
            .expect_err("unexpected successful authentication");
        let error = error
            .as_database_error()
            .context("expected an authentication error")?
            .downcast_ref::<sqlx::mysql::MySqlDatabaseError>();
        assert_eq!(error.number(), expected_error);
    }

    // Verify the real TiDB decoder and index checker for every modified table.
    let mut admin = connect_at(tc, idx, &format!("{new_prefix}root"), "").await?;
    let after: String = sqlx::query_scalar(
        "SELECT authentication_string FROM mysql.user WHERE User = ? AND Host = '%'",
    )
    .bind(&new_writer)
    .fetch_one(&mut admin)
    .await?;
    assert_eq!(before, after);
    for (table, columns) in TABLES {
        sqlx::query(AssertSqlSafe(format!("ADMIN CHECK TABLE mysql.{table}")))
            .execute(&mut admin)
            .await
            .with_context(|| format!("index consistency in mysql.{table}"))?;
        for column in *columns {
            let count: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
                "SELECT COUNT(*) FROM mysql.{table} WHERE `{column}` LIKE ?"
            )))
            .bind(format!("{old_prefix}%"))
            .fetch_one(&mut admin)
            .await?;
            assert_eq!(count, 0, "old account reference in mysql.{table}.{column}");
        }
    }
    let edge = sqlx::query("SELECT FROM_USER, TO_USER FROM mysql.role_edges WHERE TO_USER = ?")
        .bind(&new_writer)
        .fetch_one(&mut admin)
        .await?;
    assert_eq!(edge.get::<String, _>(0), format!("{new_prefix}reader"));
    assert_eq!(edge.get::<String, _>(1), new_writer);
    let default_role: String =
        sqlx::query_scalar("SELECT DEFAULT_ROLE_USER FROM mysql.default_roles WHERE USER = ?")
            .bind(&new_writer)
            .fetch_one(&mut admin)
            .await?;
    assert_eq!(default_role, format!("{old_prefix}reader"));
    let history = sqlx::query("SELECT DATE_FORMAT(Password_timestamp, '%Y-%m-%d %H:%i:%s.%f'), Password FROM mysql.password_history WHERE User = ? ORDER BY Password_timestamp")
        .bind(&new_writer).fetch_all(&mut admin).await?;
    assert_eq!(history.len(), 2);
    assert_eq!(history[0].get::<String, _>(0), "2026-01-01 00:00:00.123456");
    assert_eq!(history[1].get::<String, _>(0), "2026-01-01 00:00:00.123457");
    assert_eq!(history[0].get::<String, _>(1), "history-one");
    assert_eq!(history[1].get::<String, _>(1), "history-two");
    admin.close().await?;
    Ok(())
}

fn switches() -> Switches {
    Switches {
        for_serverless: true,
        remote_cop_min_block_size: 0,
        columnar_switch_on: false,
        tiflash_switch_on: false,
        tpc_switch_on: false,
        jepsen_switch_on: false,
        jepsen_use_txn_file: false,
        unique_workload_switch_on: false,
        unique_ddl_switch_on: false,
        global_use_txn_file: false,
        restart_tso_svc: false,
        async_commit_switch_on: false,
        ia_table_ratio: 0.0,
        vector_common_handle: false,
        txn_check_backup_ts: false,
        enable_tiflash_write_node: false,
        enable_value_cache: false,
        tidb_next_gen: false,
        tidb_gc_lifetime: "1h".into(),
        rfengine_target_file_size: ReadableSize::mb(8),
        enable_oss_chaos: false,
        enable_columnar_normal_workload: false,
        enable_columnar_dynamic_workload: false,
        enable_columnar_partition_workload: false,
        enable_columnar_vector_workload: false,
        enable_columnar_fulltext_workload: false,
        enable_columnar_multi_column_fulltext_workload: false,
        enable_blob: false,
        enable_tikv_cdc: false,
        enable_pd_microservices: false,
        enable_keyspace_group: false,
        rep_log_level: "info".into(),
        rep_resolve_locks_fp_ratio: 0.0,
        rep_lazy_load_shards: false,
        rep_cdc_newarch: false,
        cdc_keyspace_count: 0,
    }
}
