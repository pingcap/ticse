// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    net::SocketAddr,
    thread,
    time::{Duration, Instant},
};

use sqlx::{
    Connection, Row,
    mysql::{MySqlConnection, MySqlDatabaseError},
    types::BigDecimal,
};
use test_cloud_server::{ServerCluster, alloc_node_id_vec};

use super::{
    FailpointGuard,
    test_embedded_sql_catalog::{
        TPCC_TABLE_DDL, client_options, client_runtime, configure_catalog_failpoints,
        enable_tpcc_listener, install_active_table_group, wait_for_begin,
    },
};

const WAIT_TIMEOUT: Duration = Duration::from_secs(20);
const PAYMENT_UPDATE_DISTRICT: &str =
    "UPDATE district SET d_ytd = d_ytd + ? WHERE d_w_id = ? AND d_id = ?";
const PAYMENT_SELECT_DISTRICT: &str = "SELECT d_street_1, d_street_2, d_city, d_state, d_zip, d_name FROM district WHERE d_w_id = ? AND d_id = ?";
const PAYMENT_UPDATE_WAREHOUSE: &str = "UPDATE warehouse SET w_ytd = w_ytd + ? WHERE w_id = ?";
const PAYMENT_SELECT_WAREHOUSE: &str =
    "SELECT w_street_1, w_street_2, w_city, w_state, w_zip, w_name FROM warehouse WHERE w_id = ?";
const PAYMENT_SELECT_CUSTOMER_FOR_UPDATE: &str = "SELECT c_first, c_middle, c_last, c_street_1, c_street_2, c_city, c_state, c_zip, c_phone, c_credit, c_credit_lim, c_discount, c_balance, c_since FROM customer WHERE c_w_id = ? AND c_d_id = ? AND c_id = ? FOR UPDATE";
const PAYMENT_UPDATE_CUSTOMER: &str = "UPDATE customer SET c_balance = c_balance - ?, c_ytd_payment = c_ytd_payment + ?, c_payment_cnt = c_payment_cnt + 1 WHERE c_w_id = ? AND c_d_id = ? AND c_id = ?";
const PAYMENT_INSERT_HISTORY: &str = "INSERT INTO history (h_c_d_id, h_c_w_id, h_c_id, h_d_id, h_w_id, h_date, h_amount, h_data) VALUES (?, ?, ?, ?, ?, ?, ?, ?)";
const TPCC_CONSISTENCY_CHECK: &str = "SELECT sum(d_ytd) - max(w_ytd) diff FROM district, warehouse WHERE d_w_id = w_id AND w_id = ? group by d_w_id";

const TPCC_SEED_ROWS: [&str; 3] = [
    "INSERT INTO warehouse (w_id,w_name,w_street_1,w_street_2,w_city,w_state,w_zip,w_tax,w_ytd) VALUES (1,'w1','street1','street2','city','CA','123456789',0.1000,40.00)",
    "INSERT INTO district (d_id,d_w_id,d_name,d_street_1,d_street_2,d_city,d_state,d_zip,d_tax,d_ytd,d_next_o_id) VALUES (1,1,'d1','street1','street2','city','CA','123456789',0.1000,40.00,3001)",
    "INSERT INTO customer (c_id,c_d_id,c_w_id,c_first,c_middle,c_last,c_street_1,c_street_2,c_city,c_state,c_zip,c_phone,c_since,c_credit,c_credit_lim,c_discount,c_balance,c_ytd_payment,c_payment_cnt,c_delivery_cnt,c_data) VALUES (1,1,1,'first','OE','last','street1','street2','city','CA','123456789','1234567890123456','2026-07-25 08:00:00','GC',50000.00,0.1000,10.00,40.00,1,1,'data')",
];

async fn prepare_fixture(address: SocketAddr) {
    let mut connection = MySqlConnection::connect_with(&client_options(address, None))
        .await
        .unwrap();
    sqlx::query("CREATE DATABASE tpcc")
        .execute(&mut connection)
        .await
        .unwrap();
    sqlx::query("USE tpcc")
        .execute(&mut connection)
        .await
        .unwrap();
    for (ddl, _) in TPCC_TABLE_DDL {
        sqlx::query(ddl).execute(&mut connection).await.unwrap();
    }
    for insert in TPCC_SEED_ROWS {
        assert_eq!(
            sqlx::query(insert)
                .execute(&mut connection)
                .await
                .unwrap()
                .rows_affected(),
            1
        );
    }
    connection.close().await.unwrap();
}

async fn connect(address: SocketAddr) -> MySqlConnection {
    MySqlConnection::connect_with(&client_options(address, Some("tpcc")))
        .await
        .unwrap()
}

async fn begin(connection: &mut MySqlConnection) {
    sqlx::query("START TRANSACTION")
        .execute(connection)
        .await
        .unwrap();
}

async fn rollback(connection: &mut MySqlConnection) {
    sqlx::query("ROLLBACK").execute(connection).await.unwrap();
}

async fn execute_payment_body(connection: &mut MySqlConnection) {
    let amount = BigDecimal::from(10);
    assert_eq!(
        sqlx::query(PAYMENT_UPDATE_DISTRICT)
            .bind(amount.clone())
            .bind(1_i64)
            .bind(1_i64)
            .execute(&mut *connection)
            .await
            .unwrap()
            .rows_affected(),
        1
    );
    let district = sqlx::query(PAYMENT_SELECT_DISTRICT)
        .bind(1_i64)
        .bind(1_i64)
        .fetch_one(&mut *connection)
        .await
        .unwrap();
    assert_eq!(district.try_get::<Vec<u8>, _>(5).unwrap(), b"d1");

    assert_eq!(
        sqlx::query(PAYMENT_UPDATE_WAREHOUSE)
            .bind(amount.clone())
            .bind(1_i64)
            .execute(&mut *connection)
            .await
            .unwrap()
            .rows_affected(),
        1
    );
    let warehouse = sqlx::query(PAYMENT_SELECT_WAREHOUSE)
        .bind(1_i64)
        .fetch_one(&mut *connection)
        .await
        .unwrap();
    assert_eq!(warehouse.try_get::<Vec<u8>, _>(5).unwrap(), b"w1");

    assert_eq!(
        sqlx::query(PAYMENT_SELECT_CUSTOMER_FOR_UPDATE)
            .bind(1_i64)
            .bind(1_i64)
            .bind(1_i64)
            .fetch_all(&mut *connection)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        sqlx::query(PAYMENT_UPDATE_CUSTOMER)
            .bind(amount.clone())
            .bind(amount.clone())
            .bind(1_i64)
            .bind(1_i64)
            .bind(1_i64)
            .execute(&mut *connection)
            .await
            .unwrap()
            .rows_affected(),
        1
    );

    let history_data = format!("{:>10}    {:>10}", "w1", "d1");
    assert_eq!(history_data.len(), 24);
    assert_eq!(
        sqlx::query(PAYMENT_INSERT_HISTORY)
            .bind(1_i64)
            .bind(1_i64)
            .bind(1_i64)
            .bind(1_i64)
            .bind(1_i64)
            .bind("2026-07-28 02:00:00")
            .bind(amount)
            .bind(history_data)
            .execute(&mut *connection)
            .await
            .unwrap()
            .rows_affected(),
        1
    );
}

async fn run_payment(connection: &mut MySqlConnection) {
    begin(connection).await;
    execute_payment_body(connection).await;
    sqlx::query("COMMIT").execute(connection).await.unwrap();
}

async fn assert_consistent(address: SocketAddr) {
    let mut connection = connect(address).await;
    let difference = sqlx::query_scalar::<_, BigDecimal>(TPCC_CONSISTENCY_CHECK)
        .bind(1_i64)
        .fetch_one(&mut connection)
        .await
        .unwrap();
    assert_eq!(difference, BigDecimal::from(0));
    connection.close().await.unwrap();
}

fn assert_mysql_error(
    error: sqlx::Error,
    expected_number: u16,
    expected_sqlstate: &str,
    expected_message: &str,
) {
    let sqlx::Error::Database(error) = error else {
        panic!("expected a database error, got {:?}", error);
    };
    let error = error.downcast_ref::<MySqlDatabaseError>();
    assert_eq!(error.number(), expected_number);
    assert_eq!(error.code(), Some(expected_sqlstate));
    assert_eq!(error.message(), expected_message);
}

fn wait_for_connections_to_close(cluster: &ServerCluster, node_id: u16) {
    let deadline = Instant::now() + WAIT_TIMEOUT;
    loop {
        let evidence = cluster.get_embedded_sql_evidence(node_id).unwrap();
        if evidence.active_connections == 0 {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "embedded SQL connections did not close"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn serial_tpcc_transaction_failpoint_matrix_recovers_exactly() {
    let node_ids = alloc_node_id_vec(1);
    let node_id = node_ids[0];
    let mut cluster = ServerCluster::new(node_ids, configure_catalog_failpoints);
    cluster.wait_region_replicated(&[], 1);
    let region = install_active_table_group(&cluster);
    let region_id = region.get_id();
    cluster.restart_node(node_id, Duration::ZERO, false, move |_, config| {
        enable_tpcc_listener(config, region_id);
    });
    let local_transactions = cluster.get_local_transaction(node_id).unwrap();
    let ready = wait_for_begin(&local_transactions, region_id);
    futures::executor::block_on(ready.rollback()).unwrap();
    let address = cluster
        .get_embedded_sql_address(node_id)
        .expect("TPCC listener is ready");
    let runtime = client_runtime();
    runtime.block_on(prepare_fixture(address));
    runtime.block_on(assert_consistent(address));
    let before = cluster.get_embedded_sql_evidence(node_id).unwrap();

    // A failure before lock submission is determined. Explicit rollback must
    // leave the session reusable and the seeded row unchanged.
    runtime.block_on(async {
        let mut connection = connect(address).await;
        begin(&mut connection).await;
        let guard = FailpointGuard::new().cfg("txn_scheduler_busy", "return()");
        let error = sqlx::query(PAYMENT_UPDATE_DISTRICT)
            .bind(BigDecimal::from(10))
            .bind(1_i64)
            .bind(1_i64)
            .execute(&mut connection)
            .await
            .unwrap_err();
        assert_mysql_error(error, 1105, "HY000", "local transaction failed");
        drop(guard);
        rollback(&mut connection).await;
        connection.close().await.unwrap();
    });
    runtime.block_on(assert_consistent(address));

    // A determined strict-1PC fallback cleans every retained lock and
    // mutation. The same connection can commit the next complete Payment.
    runtime.block_on(async {
        let mut connection = connect(address).await;
        begin(&mut connection).await;
        execute_payment_body(&mut connection).await;
        let guard = FailpointGuard::new().cfg("async_commit_1pc_force_fallback", "return()");
        let error = sqlx::query("COMMIT")
            .execute(&mut connection)
            .await
            .unwrap_err();
        assert_mysql_error(error, 1105, "HY000", "local transaction failed");
        drop(guard);
        run_payment(&mut connection).await;
        connection.close().await.unwrap();
    });
    runtime.block_on(assert_consistent(address));

    // Losing the commit callback after apply is terminal for this process.
    // The client must receive 1180 and must not retry or issue cleanup.
    runtime.block_on(async {
        let mut connection = connect(address).await;
        begin(&mut connection).await;
        execute_payment_body(&mut connection).await;
        let guard = FailpointGuard::new().cfg("applied_cb_return_undetermined_err", "return()");
        let error = sqlx::query("COMMIT")
            .execute(&mut connection)
            .await
            .unwrap_err();
        assert_mysql_error(error, 1180, "HY000", "transaction outcome is undetermined");
        drop(guard);
        drop(connection);
    });
    wait_for_connections_to_close(&cluster, node_id);
    let after = cluster.get_embedded_sql_evidence(node_id).unwrap();
    assert_eq!(after.active_connections, 0);
    assert_eq!(after.commits - before.commits, 1);
    assert_eq!(after.rollbacks - before.rollbacks, 1);
    assert_eq!(after.errors - before.errors, 3);
    assert_eq!(
        after.tpcc_run_one_pc_commits - before.tpcc_run_one_pc_commits,
        1
    );
    assert_eq!(
        after.tpcc_run_two_pc_commits - before.tpcc_run_two_pc_commits,
        0
    );
    assert_eq!(
        after.tpcc_run_undetermined - before.tpcc_run_undetermined,
        1
    );
    assert!(!after.invalid);

    // Restart is the only allowed ambiguity recovery. The durable winner must
    // preserve consistency and a fresh strict-1PC Payment must still succeed.
    drop(local_transactions);
    cluster.restart_node(node_id, Duration::ZERO, false, |_, _| {});
    let restarted = cluster.get_local_transaction(node_id).unwrap();
    let ready = wait_for_begin(&restarted, region_id);
    futures::executor::block_on(ready.rollback()).unwrap();
    let restarted_address = cluster
        .get_embedded_sql_address(node_id)
        .expect("TPCC listener recovers after restart");
    runtime.block_on(assert_consistent(restarted_address));
    runtime.block_on(async {
        let mut connection = connect(restarted_address).await;
        run_payment(&mut connection).await;
        connection.close().await.unwrap();
    });
    runtime.block_on(assert_consistent(restarted_address));
    wait_for_connections_to_close(&cluster, node_id);

    let restarted_evidence = cluster.get_embedded_sql_evidence(node_id).unwrap();
    assert_eq!(restarted_evidence.active_connections, 0);
    assert_eq!(restarted_evidence.tpcc_run_one_pc_commits, 1);
    assert_eq!(restarted_evidence.tpcc_run_two_pc_commits, 0);
    assert_eq!(restarted_evidence.errors, 0);
    assert!(!restarted_evidence.invalid);
    cluster.stop();
}
