// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeMap, BTreeSet},
    convert::TryFrom,
    fmt::Write as _,
    io::Write,
    net::{SocketAddr, TcpStream},
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use kvproto::table_grouppb::{TableGroup, TableGroupIdentity, TableGroupState};
use pd_client::PdClient;
use raftstore::coprocessor::RegionInfoProvider;
use sqlx::{
    Connection, Row,
    mysql::{MySqlConnectOptions, MySqlConnection, MySqlDatabaseError, MySqlSslMode},
    types::BigDecimal,
};
use test_cloud_server::{ServerCluster, alloc_node_id_vec};
use test_pd_client::PdClientExt;
use tikv::{
    embedded_sql::{
        CatalogLifecycleState, EvidenceSnapshot as SqlEvidence,
        TpccEvidenceSnapshot as TpccEvidence,
    },
    storage::{
        local_txn::{
            CommitKind, EvidenceSnapshot as LocalEvidence, LocalTransaction, PessimisticLockIntent,
            PessimisticLockRequest, ScanRequest, TransactionMode,
        },
        table_group_codec::{
            CatalogKey, ColumnDescriptor, ColumnType, Datum, KeyOwnerKind, RowHandle,
            TableGroupKeyCodec, encode_row_handle,
        },
    },
};
use tikv_util::config::ReadableSize;
use txn_types::{Key, TimeStamp};

use super::local_txn::{
    configure_local_transactions, install_active_table_group, request, wait_for_begin,
};

const COMMITTED_KEY: &[u8] = b"gate-f2-committed";
const COMMITTED_VALUE: &[u8] = b"committed-value";
const ROLLED_BACK_KEY: &[u8] = b"gate-f2-rolled-back";
const GATE_F2_LATENCY_CLIENTS: usize = 16;
const POINT_READ_SAMPLES_PER_CLIENT: usize = 8;
const POINT_READ_P99_LIMIT: Duration = Duration::from_millis(30);
const COMMIT_P99_LIMIT: Duration = Duration::from_micros(37_700);
const TPCC_CONCURRENT_CLIENTS: usize = 16;
const TPCC_ORDER_COUNT: usize = 2_101;
const TPCC_INSERT_BATCH_ROWS: usize = 1_024;
const TPCC_GROUP_SCAN_KEYS: usize = 4_096;
const TPCC_EXPECTED_ROW_KEYS: usize = 2_109;
const TPCC_EXPECTED_INDEX_KEYS: usize = 2_104;
const TPCC_EXPECTED_CATALOG_KEYS: usize = 12;
const TPCC_EXPECTED_TOTAL_KEYS: usize = 4_225;
const TPCC_RUN_TRANSACTION_COUNT: u64 = 17;
const TPCC_RUN_STATEMENT_COUNT: u64 = 239;
const TPCC_RUN_ONE_PC_COUNT: u64 = 14;
const TPCC_RUN_READ_ONLY_COUNT: u64 = 3;
const TPCC_RUN_EXPECTED_ROW_KEYS: usize = 2_486;
const TPCC_RUN_EXPECTED_INDEX_KEYS: usize = 2_145;
const TPCC_RUN_EXPECTED_TOTAL_KEYS: usize = 4_643;
const TPCC_FAILURE_INITIAL_ROW_KEYS: usize = 2_353;
const TPCC_FAILURE_INITIAL_INDEX_KEYS: usize = 2_130;
const TPCC_FAILURE_INITIAL_TOTAL_KEYS: usize = 4_495;
const TPCC_FAILURE_PRE_RESTART_ROW_KEYS: usize = 2_366;
const TPCC_FAILURE_PRE_RESTART_INDEX_KEYS: usize = 2_143;
const TPCC_FAILURE_PRE_RESTART_TOTAL_KEYS: usize = 4_521;
const TPCC_FAILURE_FINAL_ROW_KEYS: usize = 2_367;
const TPCC_FAILURE_FINAL_INDEX_KEYS: usize = 2_145;
const TPCC_FAILURE_FINAL_TOTAL_KEYS: usize = 4_524;

const NEW_ORDER_SELECT_CUSTOMER_WAREHOUSE: &str = "SELECT c_discount, c_last, c_credit, w_tax FROM customer, warehouse WHERE w_id = ? AND c_w_id = w_id AND c_d_id = ? AND c_id = ?";
const NEW_ORDER_SELECT_DISTRICT: &str =
    "SELECT d_next_o_id, d_tax FROM district WHERE d_id = ? AND d_w_id = ? FOR UPDATE";
const NEW_ORDER_UPDATE_DISTRICT: &str =
    "UPDATE district SET d_next_o_id = ? + 1 WHERE d_id = ? AND d_w_id = ?";
const NEW_ORDER_INSERT_ORDER: &str = "INSERT INTO orders (o_id, o_d_id, o_w_id, o_c_id, o_entry_d, o_ol_cnt, o_all_local) VALUES (?, ?, ?, ?, ?, ?, ?)";
const NEW_ORDER_INSERT_NEW_ORDER: &str =
    "INSERT INTO new_order (no_o_id, no_d_id, no_w_id) VALUES (?, ?, ?)";
const NEW_ORDER_UPDATE_STOCK: &str = "UPDATE stock SET s_quantity = ?, s_ytd = s_ytd + ?, s_order_cnt = s_order_cnt + 1, s_remote_cnt = s_remote_cnt + ? WHERE s_i_id = ? AND s_w_id = ?";

const PAYMENT_UPDATE_DISTRICT: &str =
    "UPDATE district SET d_ytd = d_ytd + ? WHERE d_w_id = ? AND d_id = ?";
const PAYMENT_SELECT_DISTRICT: &str = "SELECT d_street_1, d_street_2, d_city, d_state, d_zip, d_name FROM district WHERE d_w_id = ? AND d_id = ?";
const PAYMENT_UPDATE_WAREHOUSE: &str = "UPDATE warehouse SET w_ytd = w_ytd + ? WHERE w_id = ?";
const PAYMENT_SELECT_WAREHOUSE: &str =
    "SELECT w_street_1, w_street_2, w_city, w_state, w_zip, w_name FROM warehouse WHERE w_id = ?";
const PAYMENT_SELECT_CUSTOMERS_BY_LAST_NAME: &str =
    "SELECT c_id FROM customer WHERE c_w_id = ? AND c_d_id = ? AND c_last = ? ORDER BY c_first";
const PAYMENT_SELECT_CUSTOMER_FOR_UPDATE: &str = "SELECT c_first, c_middle, c_last, c_street_1, c_street_2, c_city, c_state, c_zip, c_phone, c_credit, c_credit_lim, c_discount, c_balance, c_since FROM customer WHERE c_w_id = ? AND c_d_id = ? AND c_id = ? FOR UPDATE";
const PAYMENT_SELECT_CUSTOMER_DATA: &str =
    "SELECT c_data FROM customer WHERE c_w_id = ? AND c_d_id = ? AND c_id = ?";
const PAYMENT_UPDATE_CUSTOMER_WITH_DATA: &str = "UPDATE customer SET c_balance = c_balance - ?, c_ytd_payment = c_ytd_payment + ?, c_payment_cnt = c_payment_cnt + 1, c_data = ? WHERE c_w_id = ? AND c_d_id = ? AND c_id = ?";
const PAYMENT_UPDATE_CUSTOMER: &str = "UPDATE customer SET c_balance = c_balance - ?, c_ytd_payment = c_ytd_payment + ?, c_payment_cnt = c_payment_cnt + 1 WHERE c_w_id = ? AND c_d_id = ? AND c_id = ?";
const PAYMENT_INSERT_HISTORY: &str = "INSERT INTO history (h_c_d_id, h_c_w_id, h_c_id, h_d_id, h_w_id, h_date, h_amount, h_data) VALUES (?, ?, ?, ?, ?, ?, ?, ?)";

const ORDER_STATUS_COUNT_CUSTOMERS: &str =
    "SELECT count(c_id) namecnt FROM customer WHERE c_w_id = ? AND c_d_id = ? AND c_last = ?";
const ORDER_STATUS_SELECT_CUSTOMER_BY_LAST_NAME: &str = "SELECT c_balance, c_first, c_middle, c_id FROM customer WHERE c_w_id = ? AND c_d_id = ? AND c_last = ? ORDER BY c_first";
const ORDER_STATUS_SELECT_CUSTOMER_BY_ID: &str = "SELECT c_balance, c_first, c_middle, c_last FROM customer WHERE c_w_id = ? AND c_d_id = ? AND c_id = ?";
const ORDER_STATUS_SELECT_LATEST_ORDER: &str = "SELECT o_id, o_carrier_id, o_entry_d FROM orders WHERE o_w_id = ? AND o_d_id = ? AND o_c_id = ? ORDER BY o_id DESC LIMIT 1";
const ORDER_STATUS_SELECT_ORDER_LINES: &str = "SELECT ol_i_id, ol_supply_w_id, ol_quantity, ol_amount, ol_delivery_d FROM order_line WHERE ol_w_id = ? AND ol_d_id = ? AND ol_o_id = ?";

const DELIVERY_SELECT_NEW_ORDER: &str = "SELECT no_o_id FROM new_order WHERE no_w_id = ? AND no_d_id = ? ORDER BY no_o_id ASC LIMIT 1 FOR UPDATE";
const DELIVERY_UPDATE_CUSTOMER: &str = "UPDATE customer SET c_balance = c_balance + ?, c_delivery_cnt = c_delivery_cnt + 1 WHERE c_w_id = ? AND c_d_id = ? AND c_id = ?";

const STOCK_LEVEL_SELECT_DISTRICT: &str =
    "SELECT d_next_o_id FROM district WHERE d_w_id = ? AND d_id = ?";
const STOCK_LEVEL_COUNT_LOW_STOCK: &str = "SELECT /*+ TIDB_INLJ(order_line,stock) */ COUNT(DISTINCT (s_i_id)) stock_count FROM order_line, stock WHERE ol_w_id = ? AND ol_d_id = ? AND ol_o_id < ? AND ol_o_id >= ? - 20 AND s_w_id = ? AND s_i_id = ol_i_id AND s_quantity < ?";

const TPCC_TABLE_DDL: [(&str, usize); 9] = [
    (
        "CREATE TABLE IF NOT EXISTS warehouse (w_id INT NOT NULL,w_name VARCHAR(10),w_street_1 VARCHAR(20),w_street_2 VARCHAR(20),w_city VARCHAR(20),w_state CHAR(2),w_zip CHAR(9),w_tax DECIMAL(4, 4),w_ytd DECIMAL(12, 2),PRIMARY KEY (w_id) /*T![clustered_index] CLUSTERED */)",
        0,
    ),
    (
        "CREATE TABLE IF NOT EXISTS district (d_id INT NOT NULL,d_w_id INT NOT NULL,d_name VARCHAR(10),d_street_1 VARCHAR(20),d_street_2 VARCHAR(20),d_city VARCHAR(20),d_state CHAR(2),d_zip CHAR(9),d_tax DECIMAL(4, 4),d_ytd DECIMAL(12, 2),d_next_o_id INT,PRIMARY KEY (d_w_id, d_id) /*T![clustered_index] CLUSTERED */)",
        0,
    ),
    (
        "CREATE TABLE IF NOT EXISTS customer (c_id INT NOT NULL,c_d_id INT NOT NULL,c_w_id INT NOT NULL,c_first VARCHAR(16),c_middle CHAR(2),c_last VARCHAR(16),c_street_1 VARCHAR(20),c_street_2 VARCHAR(20),c_city VARCHAR(20),c_state CHAR(2),c_zip CHAR(9),c_phone CHAR(16),c_since DATETIME,c_credit CHAR(2),c_credit_lim DECIMAL(12, 2),c_discount DECIMAL(4, 4),c_balance DECIMAL(12, 2),c_ytd_payment DECIMAL(12, 2),c_payment_cnt INT,c_delivery_cnt INT,c_data VARCHAR(500),PRIMARY KEY (c_w_id, c_d_id, c_id) /*T![clustered_index] CLUSTERED */,INDEX idx_customer (c_w_id, c_d_id, c_last, c_first))",
        1,
    ),
    (
        "CREATE TABLE IF NOT EXISTS history (h_c_id INT NOT NULL,h_c_d_id INT NOT NULL,h_c_w_id INT NOT NULL,h_d_id INT NOT NULL,h_w_id INT NOT NULL,h_date DATETIME,h_amount DECIMAL(6, 2),h_data VARCHAR(24),INDEX idx_h_w_id (h_w_id),INDEX idx_h_c_w_id (h_c_w_id))",
        3,
    ),
    (
        "CREATE TABLE IF NOT EXISTS new_order (no_o_id INT NOT NULL,no_d_id INT NOT NULL,no_w_id INT NOT NULL,PRIMARY KEY (no_w_id, no_d_id, no_o_id) /*T![clustered_index] CLUSTERED */)",
        3,
    ),
    (
        "CREATE TABLE IF NOT EXISTS orders (o_id INT NOT NULL,o_d_id INT NOT NULL,o_w_id INT NOT NULL,o_c_id INT,o_entry_d DATETIME,o_carrier_id INT,o_ol_cnt INT,o_all_local INT,PRIMARY KEY (o_w_id, o_d_id, o_id) /*T![clustered_index] CLUSTERED */,INDEX idx_order (o_w_id, o_d_id, o_c_id, o_id))",
        4,
    ),
    (
        "CREATE TABLE IF NOT EXISTS order_line (ol_o_id INT NOT NULL,ol_d_id INT NOT NULL,ol_w_id INT NOT NULL,ol_number INT NOT NULL,ol_i_id INT NOT NULL,ol_supply_w_id INT,ol_delivery_d DATETIME,ol_quantity INT,ol_amount DECIMAL(6, 2),ol_dist_info CHAR(24),PRIMARY KEY (ol_w_id, ol_d_id, ol_o_id, ol_number) /*T![clustered_index] CLUSTERED */)",
        4,
    ),
    (
        "CREATE TABLE IF NOT EXISTS stock (s_i_id INT NOT NULL,s_w_id INT NOT NULL,s_quantity INT,s_dist_01 CHAR(24),s_dist_02 CHAR(24),s_dist_03 CHAR(24),s_dist_04 CHAR(24),s_dist_05 CHAR(24),s_dist_06 CHAR(24),s_dist_07 CHAR(24),s_dist_08 CHAR(24),s_dist_09 CHAR(24),s_dist_10 CHAR(24),s_ytd INT,s_order_cnt INT,s_remote_cnt INT,s_data VARCHAR(50),PRIMARY KEY (s_w_id, s_i_id) /*T![clustered_index] CLUSTERED */)",
        4,
    ),
    (
        "CREATE TABLE IF NOT EXISTS item (i_id INT NOT NULL,i_im_id INT,i_name VARCHAR(24),i_price DECIMAL(5, 2),i_data VARCHAR(50),PRIMARY KEY (i_id) /*T![clustered_index] CLUSTERED */)",
        4,
    ),
];

const TPCC_CHECK_SQL: [&str; 12] = [
    "SELECT sum(d_ytd) - max(w_ytd) diff FROM district, warehouse WHERE d_w_id = w_id AND w_id = ? group by d_w_id",
    "SELECT POWER((d_next_o_id -1 - mo), 2) + POWER((d_next_o_id -1 - mno), 2) diff FROM district dis, (SELECT o_d_id,max(o_id) mo FROM orders WHERE o_w_id= ? GROUP BY o_d_id) q, (select no_d_id,max(no_o_id) mno from new_order where no_w_id= ? group by no_d_id) no where d_w_id = ? and q.o_d_id=dis.d_id and no.no_d_id=dis.d_id",
    "SELECT max(no_o_id)-min(no_o_id)+1 - count(*) diff from new_order where no_w_id = ? group by no_d_id",
    "SELECT count(*) FROM (SELECT o_d_id, SUM(o_ol_cnt) sm1, MAX(cn) as cn FROM orders,(SELECT ol_d_id, COUNT(*) cn FROM order_line WHERE ol_w_id = ? GROUP BY ol_d_id) ol WHERE o_w_id = ? AND ol_d_id=o_d_id GROUP BY o_d_id) t1 WHERE sm1<>cn",
    "SELECT count(*) FROM orders LEFT JOIN new_order ON (no_w_id=o_w_id AND o_d_id=no_d_id AND o_id=no_o_id) where o_w_id = ? and ((o_carrier_id IS NULL and no_o_id IS NULL) OR (o_carrier_id IS NOT NULL and no_o_id IS NOT NULL))",
    "SELECT COUNT(*) FROM (SELECT o_ol_cnt, order_line_count FROM orders LEFT JOIN (SELECT ol_w_id, ol_d_id, ol_o_id, count(*) order_line_count FROM order_line GROUP BY ol_w_id, ol_d_id, ol_o_id ORDER by ol_w_id, ol_d_id, ol_o_id) AS order_line ON orders.o_w_id = order_line.ol_w_id AND orders.o_d_id = order_line.ol_d_id AND orders.o_id = order_line.ol_o_id WHERE orders.o_w_id = ?) AS T WHERE T.o_ol_cnt != T.order_line_count",
    "SELECT count(*) FROM orders, order_line WHERE o_id=ol_o_id AND o_d_id=ol_d_id AND ol_w_id=o_w_id AND o_w_id = ? AND ((ol_delivery_d IS NULL and o_carrier_id IS NOT NULL) or (o_carrier_id IS NULL and ol_delivery_d IS NOT NULL))",
    "SELECT count(*) cn FROM (SELECT w_id,w_ytd,SUM(h_amount) sm FROM history,warehouse WHERE h_w_id=w_id and w_id = ? GROUP BY w_id) t1 WHERE w_ytd<>sm",
    "SELECT COUNT(*) FROM (select d_id,d_w_id,sum(d_ytd) s1 from district group by d_id,d_w_id) d,(select h_d_id,h_w_id,sum(h_amount) s2 from history WHERE h_w_id = ? group by h_d_id, h_w_id) h WHERE h_d_id=d_id AND d_w_id=h_w_id and d_w_id= ? and s1<>s2",
    "SELECT count(*) FROM (SELECT c.c_id, c.c_d_id, c.c_w_id, c.c_balance c1, (SELECT sum(ol_amount) FROM orders, order_line WHERE OL_W_ID=O_W_ID AND OL_D_ID = O_D_ID AND OL_O_ID = O_ID AND OL_DELIVERY_D IS NOT NULL AND O_W_ID=? AND O_D_ID=c.C_D_ID AND O_C_ID=c.C_ID) sm, (SELECT sum(h_amount) from history WHERE H_C_W_ID=? AND H_C_D_ID=c.C_D_ID AND H_C_ID=c.C_ID) smh FROM customer c WHERE c.c_w_id = ?) t WHERE c1<>sm-smh",
    "SELECT count(*) FROM (SELECT * FROM (SELECT o_w_id, o_d_id, count(*) order_count FROM orders GROUP BY o_w_id, o_d_id) orders JOIN (SELECT no_w_id, no_d_id, count(*) new_order_count FROM new_order GROUP BY no_w_id, no_d_id) new_order ON orders.o_w_id = new_order.no_w_id AND orders.o_d_id = new_order.no_d_id) order_new_order JOIN (SELECT c_w_id, c_d_id, count(*) customer_count FROM customer GROUP BY c_w_id, c_d_id) customer ON order_new_order.no_w_id = customer.c_w_id AND order_new_order.no_d_id = customer.c_d_id WHERE c_w_id = ? AND order_count - 2100 != new_order_count",
    "SELECT count(*) FROM (SELECT c.c_id, c.c_d_id, c.c_balance c1, c_ytd_payment, (SELECT sum(ol_amount) FROM orders, order_line WHERE OL_W_ID=O_W_ID AND OL_D_ID = O_D_ID AND OL_O_ID = O_ID AND OL_DELIVERY_D IS NOT NULL AND O_W_ID=? AND O_D_ID=c.C_D_ID AND O_C_ID=c.C_ID) sm FROM customer c WHERE c.c_w_id = ?) t1 WHERE c1+c_ytd_payment <> sm",
];

#[derive(Clone, Copy)]
struct NegativeLimits {
    sql_bytes: usize,
    parameter_bytes: usize,
    key_bytes: usize,
    value_bytes: usize,
}

#[test]
fn gate_f2_direct_sqlx_client_executes_local_transactions() {
    assert_no_external_sql_processes();
    let node_ids = alloc_node_id_vec(1);
    let node_id = node_ids[0];
    let mut cluster = ServerCluster::new(node_ids, configure_local_transactions);
    cluster.wait_region_replicated(&[], 1);

    // Install the exact whole-keyspace group before enabling the restart-only
    // SQL listener so its configured Region identity is authoritative.
    let region = install_active_table_group(&cluster, 1);
    let region_id = region.get_id();
    cluster.restart_node(node_id, Duration::ZERO, false, move |_, config| {
        config.embedded_sql.enabled = true;
        config.embedded_sql.listen_address = "127.0.0.1:0".to_owned();
        config.embedded_sql.region_id = region_id;
        config.embedded_sql.allow_empty_password = true;
    });

    // Wait for the recovered Table Group mirror and capacity sample before the
    // client flow. Embedded SQL itself already prefetched the U4 lease budget.
    let local_transaction = cluster.get_local_transaction(node_id).unwrap();
    let ready = wait_for_begin(
        &local_transaction,
        request(region_id, TransactionMode::Optimistic),
    );
    futures::executor::block_on(ready.rollback()).unwrap();

    let address = cluster
        .get_embedded_sql_address(node_id)
        .expect("embedded SQL listener is ready");
    let grpc_address = cluster
        .get_node_config(node_id)
        .server
        .addr
        .parse::<SocketAddr>()
        .unwrap();
    assert!(address.ip().is_loopback());
    assert_ne!(address, grpc_address);

    let sql_before = cluster.get_embedded_sql_evidence(node_id).unwrap();
    assert_eq!(sql_before.active_connections, 0);
    let measurement = local_transaction.start_measurement().unwrap();
    let sql_runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    sql_runtime.block_on(async {
        let options = client_options(address, "root");
        let mut connection = MySqlConnection::connect_with(&options).await.unwrap();

        // Commit a prepared write in an explicit transaction, then read it
        // through a separately prepared point-get statement.
        sqlx::query("START TRANSACTION")
            .execute(&mut connection)
            .await
            .unwrap();
        sqlx::query("INSERT INTO u5_kv (k, v) VALUES (?, ?)")
            .bind(COMMITTED_KEY)
            .bind(COMMITTED_VALUE)
            .execute(&mut connection)
            .await
            .unwrap();
        sqlx::query("COMMIT")
            .execute(&mut connection)
            .await
            .unwrap();
        let committed = sqlx::query_scalar::<_, Vec<u8>>("SELECT v FROM u5_kv WHERE k = ?")
            .bind(COMMITTED_KEY)
            .fetch_one(&mut connection)
            .await
            .unwrap();
        assert_eq!(committed, COMMITTED_VALUE);

        // Rollback must discard the buffered write and leave the connection
        // usable for deterministic negative requests.
        sqlx::query("START TRANSACTION")
            .execute(&mut connection)
            .await
            .unwrap();
        sqlx::query("INSERT INTO u5_kv (k, v) VALUES (?, ?)")
            .bind(ROLLED_BACK_KEY)
            .bind(b"discarded".as_slice())
            .execute(&mut connection)
            .await
            .unwrap();
        sqlx::query("ROLLBACK")
            .execute(&mut connection)
            .await
            .unwrap();
        let rolled_back = sqlx::query_scalar::<_, Vec<u8>>("SELECT v FROM u5_kv WHERE k = ?")
            .bind(ROLLED_BACK_KEY)
            .fetch_optional(&mut connection)
            .await
            .unwrap();
        assert_eq!(rolled_back, None);

        // Reject unsupported and invalid transaction sequences, then prove the
        // same connection and committed value remain usable.
        let unsupported = sqlx::query("DELETE FROM u5_kv WHERE k = 'not-retained'")
            .execute(&mut connection)
            .await
            .unwrap_err();
        assert_database_error(unsupported, "SQL operation is unsupported");

        let invalid_sequence = sqlx::query("COMMIT")
            .execute(&mut connection)
            .await
            .unwrap_err();
        assert_database_error(
            invalid_sequence,
            "operation is invalid for the session state",
        );

        let still_committed = sqlx::query_scalar::<_, Vec<u8>>("SELECT v FROM u5_kv WHERE k = ?")
            .bind(COMMITTED_KEY)
            .fetch_one(&mut connection)
            .await
            .unwrap();
        assert_eq!(still_committed, COMMITTED_VALUE);

        // EXPLAIN must expose only the two in-process physical operators.
        let point_operator =
            sqlx::query_scalar::<_, String>("EXPLAIN SELECT v FROM u5_kv WHERE k = ?")
                .bind(COMMITTED_KEY)
                .fetch_one(&mut connection)
                .await
                .unwrap();
        assert_eq!(point_operator, "InProcessPointGet");
        let put_operator =
            sqlx::query_scalar::<_, String>("EXPLAIN INSERT INTO u5_kv (k, v) VALUES (?, ?)")
                .bind(b"explain-only-key".as_slice())
                .bind(b"explain-only-value".as_slice())
                .fetch_one(&mut connection)
                .await
                .unwrap();
        assert_eq!(put_operator, "InProcessPut");
        connection.close().await.unwrap();
    });

    // Seal exact U5 and correlated U4 evidence for the functional client flow.
    let sql_after = wait_for_completed_connections(&cluster, node_id, sql_before, 1);
    assert_sql_evidence(sql_before, sql_after);
    assert_local_evidence(local_transaction.stop_measurement(measurement).unwrap());

    // Exercise the fixed P99 budgets with exactly 16 concurrent SQL clients.
    sql_runtime.block_on(run_latency_gate(address));
    let latency_after = wait_for_completed_connections(
        &cluster,
        node_id,
        sql_after,
        GATE_F2_LATENCY_CLIENTS as u64,
    );

    // A raw malformed handshake must be classified without stopping the real
    // node listener or retaining packet content.
    run_raw_malformed_client(address);
    let malformed_after = wait_for_completed_connections(&cluster, node_id, latency_after, 1);
    assert_malformed_evidence(latency_after, malformed_after);

    // Exercise authentication and every semantic resource ceiling, then prove
    // the connection remains usable after fail-closed errors.
    let config = &cluster.get_node_config(node_id).embedded_sql;
    let negative_limits = NegativeLimits {
        sql_bytes: usize::try_from(config.max_sql_bytes.0).unwrap(),
        parameter_bytes: usize::try_from(config.max_parameter_bytes.0).unwrap(),
        key_bytes: usize::try_from(config.max_key_bytes.0).unwrap(),
        value_bytes: usize::try_from(config.max_value_bytes.0).unwrap(),
    };
    sql_runtime.block_on(run_negative_client_cases(address, negative_limits));
    let negative_after = wait_for_completed_connections(&cluster, node_id, malformed_after, 2);
    assert_negative_evidence(malformed_after, negative_after);
    // Recheck process isolation before the complete node shutdown path.
    assert_no_external_sql_processes();
    cluster.stop();
}

#[test]
fn tpcc_catalog_load_checks_and_restart_compose_on_one_region() {
    assert_no_external_sql_processes();
    let node_ids = alloc_node_id_vec(1);
    let node_id = node_ids[0];
    let mut cluster = ServerCluster::new(node_ids, configure_tpcc_local_transactions);
    cluster.wait_region_replicated(&[], 1);

    // Start with one new, empty Table Group and enable the TPCC listener only
    // after its exact whole-keyspace Region is authoritative and locally ready.
    let region = install_active_table_group(&cluster, 1);
    let region_id = region.get_id();
    cluster.restart_node(node_id, Duration::ZERO, false, move |_, config| {
        enable_tpcc_listener(config, region_id);
    });
    let local_transaction = cluster.get_local_transaction(node_id).unwrap();
    let ready = wait_for_begin(
        &local_transaction,
        request(region_id, TransactionMode::Optimistic),
    );
    futures::executor::block_on(ready.rollback()).unwrap();
    let local_identity = local_transaction.table_group_identity(region_id).unwrap();
    let identity = protobuf_identity(
        local_identity.keyspace_id(),
        local_identity.table_group_id(),
    );
    let codec = TableGroupKeyCodec::new(
        local_identity.keyspace_id(),
        local_identity.table_group_id(),
    )
    .unwrap();
    let address = cluster
        .get_embedded_sql_address(node_id)
        .expect("TPCC listener is ready after empty-catalog recovery");
    assert!(address.ip().is_loopback());
    assert_empty_tpcc_recovery(&cluster, node_id, &identity);

    let sql_runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let sql_before = cluster.get_embedded_sql_evidence(node_id).unwrap();
    sql_runtime.block_on(async {
        let unknown_database = MySqlConnection::connect_with(&tpcc_client_options(address))
            .await
            .unwrap_err();
        assert_mysql_database_error(unknown_database, 1049, "42000", "Unknown database");

        let mut connection =
            MySqlConnection::connect_with(&client_options_without_database(address))
                .await
                .unwrap();

        // The recovered empty catalog rejects TPCC selection. Database and
        // table DDL responses become visible only after durable publication.
        let unknown_database = sqlx::query("USE tpcc")
            .execute(&mut connection)
            .await
            .unwrap_err();
        assert_database_error(unknown_database, "Unknown database");
        assert_eq!(
            sqlx::query("CREATE DATABASE tpcc")
                .execute(&mut connection)
                .await
                .unwrap()
                .rows_affected(),
            0
        );
        sqlx::query("USE tpcc")
            .execute(&mut connection)
            .await
            .unwrap();
        assert_catalog_visibility(&cluster, node_id, &identity, 0, 0).await;

        for (table_index, (ddl, cumulative_indexes)) in TPCC_TABLE_DDL.iter().enumerate() {
            assert_eq!(
                sqlx::query(*ddl)
                    .execute(&mut connection)
                    .await
                    .unwrap()
                    .rows_affected(),
                0
            );
            assert_catalog_visibility(
                &cluster,
                node_id,
                &identity,
                table_index + 1,
                *cumulative_indexes,
            )
            .await;
        }

        // Load all nine exact statement families. The 2,101-order shape is
        // split into bounded batches and makes every frozen invariant zero.
        load_representative_tpcc_data(&mut connection).await;
        run_all_tpcc_checks(&mut connection).await;
        connection.close().await.unwrap();
    });
    let sql_after_load = wait_for_completed_connections(&cluster, node_id, sql_before, 2);

    // Exercise the maximum admitted TPCC check workspace with exactly 16
    // direct clients and no TiDB or TiProxy process.
    sql_runtime.block_on(run_concurrent_tpcc_check_10(address));
    let sql_after_concurrency = wait_for_completed_connections(
        &cluster,
        node_id,
        sql_after_load,
        u64::try_from(TPCC_CONCURRENT_CLIENTS).unwrap(),
    );
    assert_eq!(
        delta(
            sql_after_concurrency.accepted_connections,
            sql_after_load.accepted_connections,
        ),
        u64::try_from(TPCC_CONCURRENT_CLIENTS).unwrap()
    );
    assert_loaded_tpcc_evidence(cluster.get_embedded_sql_tpcc_evidence(node_id).unwrap());
    let authority = futures::executor::block_on(load_table_group(&cluster, &identity));
    let ownership_before_restart =
        scan_and_validate_complete_ownership(&local_transaction, region_id, codec, &authority);
    assert_eq!(
        ownership_before_restart.catalog_keys,
        TPCC_EXPECTED_CATALOG_KEYS
    );
    assert_eq!(ownership_before_restart.row_keys, TPCC_EXPECTED_ROW_KEYS);
    assert_eq!(
        ownership_before_restart.secondary_index_keys,
        TPCC_EXPECTED_INDEX_KEYS
    );
    assert_eq!(
        ownership_before_restart.catalog_keys
            + ownership_before_restart.row_keys
            + ownership_before_restart.secondary_index_keys,
        TPCC_EXPECTED_TOTAL_KEYS
    );

    // A real node restart must recover the immutable catalog before listener
    // readiness, retain all data, and reset only process-scoped evidence.
    cluster.restart_node(node_id, Duration::ZERO, false, |_, _| {});
    let recovered_runtime = cluster.get_local_transaction(node_id).unwrap();
    let ready = wait_for_begin(
        &recovered_runtime,
        request(region_id, TransactionMode::Optimistic),
    );
    futures::executor::block_on(ready.rollback()).unwrap();
    let recovered_address = cluster
        .get_embedded_sql_address(node_id)
        .expect("TPCC listener is ready after complete catalog recovery");
    let recovered_before = cluster.get_embedded_sql_tpcc_evidence(node_id).unwrap();
    assert_complete_tpcc_recovery(recovered_before);
    let recovered_sql_before = cluster.get_embedded_sql_evidence(node_id).unwrap();
    sql_runtime.block_on(async {
        let mut connection = MySqlConnection::connect_with(&tpcc_client_options(recovered_address))
            .await
            .unwrap();
        run_all_tpcc_checks(&mut connection).await;
        connection.close().await.unwrap();
    });
    wait_for_completed_connections(&cluster, node_id, recovered_sql_before, 1);

    let ownership_after_restart =
        scan_and_validate_complete_ownership(&recovered_runtime, region_id, codec, &authority);
    assert_eq!(ownership_after_restart, ownership_before_restart);
    let recovered_after = cluster.get_embedded_sql_tpcc_evidence(node_id).unwrap();
    assert_eq!(recovered_after.check_executions, [1; 12]);
    assert_eq!(recovered_after.two_pc_commits, 0);
    assert_eq!(recovered_after.internal_execution_rpcs, 0);
    assert!(!recovered_after.invalid);
    assert_eq!(
        cluster.get_pd_client().table_group_membership_call_counts(),
        (9, 9, 0)
    );

    assert_no_external_sql_processes();
    cluster.stop();
}

#[test]
fn tpcc_five_transaction_flows_compose_with_sixteen_direct_clients() {
    assert_no_external_sql_processes();
    let node_ids = alloc_node_id_vec(1);
    let node_id = node_ids[0];
    let mut cluster = ServerCluster::new(node_ids, configure_tpcc_local_transactions);
    cluster.wait_region_replicated(&[], 1);

    let region = install_active_table_group(&cluster, 1);
    let region_id = region.get_id();
    cluster.restart_node(node_id, Duration::ZERO, false, move |_, config| {
        enable_tpcc_listener(config, region_id);
    });
    let local_transaction = cluster.get_local_transaction(node_id).unwrap();
    let ready = wait_for_begin(
        &local_transaction,
        request(region_id, TransactionMode::Optimistic),
    );
    futures::executor::block_on(ready.rollback()).unwrap();
    let local_identity = local_transaction.table_group_identity(region_id).unwrap();
    let identity = protobuf_identity(
        local_identity.keyspace_id(),
        local_identity.table_group_id(),
    );
    let codec = TableGroupKeyCodec::new(
        local_identity.keyspace_id(),
        local_identity.table_group_id(),
    )
    .unwrap();
    let address = cluster
        .get_embedded_sql_address(node_id)
        .expect("TPCC listener is ready");
    let sql_runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    // Keep the sealed U6 warehouse intact for exact pre/post checks. The
    // transaction fixture uses independent warehouses 2 through 17.
    let setup_before = cluster.get_embedded_sql_evidence(node_id).unwrap();
    sql_runtime.block_on(prepare_tpcc_database(address));
    wait_for_completed_connections(&cluster, node_id, setup_before, 1);

    let sql_before = cluster.get_embedded_sql_evidence(node_id).unwrap();
    let tpcc_before = cluster.get_embedded_sql_tpcc_evidence(node_id).unwrap();
    let measurement = local_transaction.start_measurement().unwrap();
    sql_runtime.block_on(run_concurrent_tpcc_transactions(address));
    let sql_after = wait_for_completed_connections(
        &cluster,
        node_id,
        sql_before,
        u64::try_from(TPCC_CONCURRENT_CLIENTS).unwrap(),
    );
    let tpcc_after = cluster.get_embedded_sql_tpcc_evidence(node_id).unwrap();
    assert_tpcc_run_sql_evidence(sql_before, sql_after);
    assert_tpcc_run_catalog_evidence(tpcc_before, tpcc_after);
    assert_tpcc_run_local_evidence(local_transaction.stop_measurement(measurement).unwrap());

    // Reuse the committed process state through all twelve consistency plans.
    // Warehouse 1 is disjoint from the concurrent transaction fixture.
    let postcheck_before = sql_after;
    sql_runtime.block_on(async {
        let mut connection = MySqlConnection::connect_with(&tpcc_client_options(address))
            .await
            .unwrap();
        run_all_tpcc_checks(&mut connection).await;
        connection.close().await.unwrap();
    });
    let postcheck_after = wait_for_completed_connections(&cluster, node_id, postcheck_before, 1);
    assert_eq!(postcheck_after.active_connections, 0);

    let authority = futures::executor::block_on(load_table_group(&cluster, &identity));
    let ownership =
        scan_and_validate_complete_ownership(&local_transaction, region_id, codec, &authority);
    assert_eq!(ownership.catalog_keys, TPCC_EXPECTED_CATALOG_KEYS);
    assert_eq!(ownership.row_keys, TPCC_RUN_EXPECTED_ROW_KEYS);
    assert_eq!(ownership.secondary_index_keys, TPCC_RUN_EXPECTED_INDEX_KEYS);
    assert_eq!(
        ownership.catalog_keys + ownership.row_keys + ownership.secondary_index_keys,
        TPCC_RUN_EXPECTED_TOTAL_KEYS
    );
    assert_eq!(ownership.table_bundles.len(), TPCC_TABLE_DDL.len());
    assert_eq!(
        cluster.get_pd_client().table_group_membership_call_counts(),
        (9, 9, 0)
    );

    assert_no_external_sql_processes();
    cluster.stop();
}

#[test]
fn tpcc_contention_failure_and_lifecycle_cleanup_compose_on_one_region() {
    assert_no_external_sql_processes();
    let node_ids = alloc_node_id_vec(1);
    let node_id = node_ids[0];
    let mut cluster = ServerCluster::new(node_ids, configure_tpcc_local_transactions);
    cluster.wait_region_replicated(&[], 1);

    let region = install_active_table_group(&cluster, 1);
    let region_id = region.get_id();
    cluster.restart_node(node_id, Duration::ZERO, false, move |_, config| {
        enable_tpcc_listener(config, region_id);
    });
    let local_transaction = cluster.get_local_transaction(node_id).unwrap();
    let ready = wait_for_begin(
        &local_transaction,
        request(region_id, TransactionMode::Optimistic),
    );
    futures::executor::block_on(ready.rollback()).unwrap();
    let local_identity = local_transaction.table_group_identity(region_id).unwrap();
    let identity = protobuf_identity(
        local_identity.keyspace_id(),
        local_identity.table_group_id(),
    );
    let codec = TableGroupKeyCodec::new(
        local_identity.keyspace_id(),
        local_identity.table_group_id(),
    )
    .unwrap();
    let address = cluster
        .get_embedded_sql_address(node_id)
        .expect("TPCC listener is ready");
    let sql_runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let setup_before = cluster.get_embedded_sql_evidence(node_id).unwrap();
    sql_runtime.block_on(prepare_tpcc_database(address));
    wait_for_completed_connections(&cluster, node_id, setup_before, 1);

    let authority = futures::executor::block_on(load_table_group(&cluster, &identity));
    let initial =
        scan_and_validate_complete_ownership(&local_transaction, region_id, codec, &authority);
    assert_eq!(initial.catalog_keys, TPCC_EXPECTED_CATALOG_KEYS);
    assert_eq!(initial.row_keys, TPCC_FAILURE_INITIAL_ROW_KEYS);
    assert_eq!(
        initial.secondary_index_keys,
        TPCC_FAILURE_INITIAL_INDEX_KEYS
    );
    assert_eq!(
        initial.catalog_keys + initial.row_keys + initial.secondary_index_keys,
        TPCC_FAILURE_INITIAL_TOTAL_KEYS
    );

    let keys = TpccFailureKeys::new(codec, &initial.tables_by_name);
    let sql_before = cluster.get_embedded_sql_evidence(node_id).unwrap();
    let measurement = local_transaction.start_measurement().unwrap();
    sql_runtime.block_on(tikv_util::init_task_local(run_tpcc_failure_scenarios(
        address,
        &local_transaction,
        region_id,
        &keys,
    )));
    let sql_after = wait_for_completed_connections(&cluster, node_id, sql_before, 8);
    assert_tpcc_failure_sql_evidence(sql_before, sql_after);
    assert_tpcc_failure_local_evidence(local_transaction.stop_measurement(measurement).unwrap());

    let pre_restart =
        scan_and_validate_complete_ownership(&local_transaction, region_id, codec, &authority);
    assert_eq!(pre_restart.catalog_keys, TPCC_EXPECTED_CATALOG_KEYS);
    assert_eq!(pre_restart.row_keys, TPCC_FAILURE_PRE_RESTART_ROW_KEYS);
    assert_eq!(
        pre_restart.secondary_index_keys,
        TPCC_FAILURE_PRE_RESTART_INDEX_KEYS
    );
    assert_eq!(
        pre_restart.catalog_keys + pre_restart.row_keys + pre_restart.secondary_index_keys,
        TPCC_FAILURE_PRE_RESTART_TOTAL_KEYS
    );

    let active_connection = sql_runtime.block_on(begin_payment_and_lock_district(address, 8));
    let active = cluster.get_embedded_sql_evidence(node_id).unwrap();
    assert_eq!(active.active_connections, 1);
    let old_local_transaction = local_transaction.clone();
    cluster.restart_node(node_id, Duration::ZERO, false, move |_, config| {
        enable_tpcc_listener(config, region_id);
    });
    drop(active_connection);
    assert!(matches!(
        futures::executor::block_on(
            old_local_transaction.begin(request(region_id, TransactionMode::Optimistic,))
        ),
        Err(tikv::storage::local_txn::Error::ShuttingDown)
    ));

    let restarted = cluster.get_local_transaction(node_id).unwrap();
    let ready = wait_for_begin(&restarted, request(region_id, TransactionMode::Optimistic));
    futures::executor::block_on(ready.rollback()).unwrap();
    assert_complete_tpcc_recovery(cluster.get_embedded_sql_tpcc_evidence(node_id).unwrap());
    let restarted_address = cluster
        .get_embedded_sql_address(node_id)
        .expect("restarted TPCC listener is ready");
    let recovered_authority = futures::executor::block_on(load_table_group(&cluster, &identity));
    let recovered =
        scan_and_validate_complete_ownership(&restarted, region_id, codec, &recovered_authority);
    assert_eq!(recovered, pre_restart);

    let restarted_before = cluster.get_embedded_sql_evidence(node_id).unwrap();
    sql_runtime.block_on(async {
        let mut connection = MySqlConnection::connect_with(&tpcc_client_options(restarted_address))
            .await
            .unwrap();
        run_payment_transaction(&mut connection, 8, false, false).await;
        run_all_tpcc_checks(&mut connection).await;
        connection.close().await.unwrap();
    });
    let restarted_after = wait_for_completed_connections(&cluster, node_id, restarted_before, 1);
    assert_tpcc_restarted_sql_evidence(restarted_before, restarted_after);

    let final_ownership =
        scan_and_validate_complete_ownership(&restarted, region_id, codec, &recovered_authority);
    assert_eq!(final_ownership.catalog_keys, TPCC_EXPECTED_CATALOG_KEYS);
    assert_eq!(final_ownership.row_keys, TPCC_FAILURE_FINAL_ROW_KEYS);
    assert_eq!(
        final_ownership.secondary_index_keys,
        TPCC_FAILURE_FINAL_INDEX_KEYS
    );
    assert_eq!(
        final_ownership.catalog_keys
            + final_ownership.row_keys
            + final_ownership.secondary_index_keys,
        TPCC_FAILURE_FINAL_TOTAL_KEYS
    );

    assert_no_external_sql_processes();
    cluster.stop();
}

#[test]
fn tpcc_stale_locality_rejects_old_leader_before_storage_and_recovers() {
    assert_no_external_sql_processes();
    let node_ids = alloc_node_id_vec(3);
    let mut cluster = ServerCluster::new(node_ids, configure_tpcc_local_transactions);
    cluster.wait_region_replicated(&[], 3);

    // Start SQL on a follower, then make that node the leader before preparing
    // the replicated TPCC catalog and dataset.
    let region = install_active_table_group(&cluster, 3);
    let region_id = region.get_id();
    let listener_peer = cluster.get_other_peer(region_id).unwrap();
    let listener_node = cluster
        .get_server_node_id(listener_peer.get_store_id())
        .unwrap();
    cluster.stop_node(listener_node);
    let pd_client = cluster.get_pd_client();
    let startup_leader = listener_peer.clone();
    let leader_transfer = thread::spawn(move || {
        pd_client.transfer_leader(region_id, startup_leader.clone(), Vec::new());
        pd_client.region_leader_must_be(region_id, startup_leader);
    });
    cluster.start_node(listener_node, move |_, config| {
        enable_tpcc_listener(config, region_id);
    });
    leader_transfer.join().unwrap();
    assert!(cluster.wait_leader(region_id, listener_peer.clone(), Duration::from_secs(20)));
    wait_for_local_leader_roles(&cluster, region_id, None, listener_node);

    let local_transaction = cluster.get_local_transaction(listener_node).unwrap();
    futures::executor::block_on(local_transaction.prefetch_leases()).unwrap();
    let ready = wait_for_begin(
        &local_transaction,
        request(region_id, TransactionMode::Optimistic),
    );
    futures::executor::block_on(ready.rollback()).unwrap();
    let address = wait_for_embedded_sql_address(&cluster, listener_node);
    let sql_runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let setup_before = cluster.get_embedded_sql_evidence(listener_node).unwrap();
    sql_runtime.block_on(prepare_tpcc_database(address));
    wait_for_completed_connections(&cluster, listener_node, setup_before, 1);

    let local_identity = local_transaction.table_group_identity(region_id).unwrap();
    let identity = protobuf_identity(
        local_identity.keyspace_id(),
        local_identity.table_group_id(),
    );
    let codec = TableGroupKeyCodec::new(
        local_identity.keyspace_id(),
        local_identity.table_group_id(),
    )
    .unwrap();
    let authority = futures::executor::block_on(load_table_group(&cluster, &identity));
    let initial =
        scan_and_validate_complete_ownership(&local_transaction, region_id, codec, &authority);

    // Pin one SQL transaction to the listener node, transfer leadership away,
    // and require the next plan to fail before its point read reaches Storage.
    let stale_before = cluster.get_embedded_sql_evidence(listener_node).unwrap();
    let measurement = local_transaction.start_measurement().unwrap();
    let mut connection = sql_runtime.block_on(async {
        let mut connection = MySqlConnection::connect_with(&tpcc_client_options(address))
            .await
            .unwrap();
        begin_tpcc_transaction(&mut connection).await;
        connection
    });
    let new_leader = cluster.get_other_peer(region_id).unwrap();
    let new_leader_node = cluster
        .get_server_node_id(new_leader.get_store_id())
        .unwrap();
    cluster.transfer_leader(region_id, new_leader.clone());
    assert!(cluster.wait_leader(region_id, new_leader, Duration::from_secs(20)));
    wait_for_local_leader_roles(&cluster, region_id, Some(listener_node), new_leader_node);
    sql_runtime.block_on(async {
        let error = sqlx::query(PAYMENT_UPDATE_DISTRICT)
            .bind(BigDecimal::from(10))
            .bind(1_i64)
            .bind(1_i64)
            .execute(&mut connection)
            .await
            .unwrap_err();
        assert_mysql_database_error(error, 1105, "HY000", "local transaction failed");
        rollback_tpcc_transaction(&mut connection).await;
        connection.close().await.unwrap();
    });
    let stale_after = wait_for_completed_connections(&cluster, listener_node, stale_before, 1);
    assert_tpcc_stale_locality_sql_evidence(stale_before, stale_after);
    assert_tpcc_stale_locality_local_evidence(
        local_transaction.stop_measurement(measurement).unwrap(),
    );

    // Return leadership to the listener, prove it admits fresh pins again, and
    // verify the rejected stale statement changed no catalog or TPCC key.
    cluster.transfer_leader(region_id, listener_peer.clone());
    assert!(cluster.wait_leader(region_id, listener_peer, Duration::from_secs(20)));
    wait_for_local_leader_roles(&cluster, region_id, None, listener_node);
    let fresh = wait_for_begin(
        &local_transaction,
        request(region_id, TransactionMode::Optimistic),
    );
    futures::executor::block_on(fresh.rollback()).unwrap();
    let recovery_before = cluster.get_embedded_sql_evidence(listener_node).unwrap();
    sql_runtime.block_on(async {
        let mut connection = MySqlConnection::connect_with(&tpcc_client_options(address))
            .await
            .unwrap();
        run_stock_level_transaction(&mut connection).await;
        connection.close().await.unwrap();
    });
    let recovery_after =
        wait_for_completed_connections(&cluster, listener_node, recovery_before, 1);
    assert_eq!(delta(recovery_after.commits, recovery_before.commits), 1);
    assert_eq!(delta(recovery_after.errors, recovery_before.errors), 0);
    assert_eq!(recovery_after.active_connections, 0);

    let final_ownership =
        scan_and_validate_complete_ownership(&local_transaction, region_id, codec, &authority);
    assert_eq!(final_ownership, initial);
    assert_no_external_sql_processes();
    cluster.stop();
}

fn configure_tpcc_local_transactions(node_id: u16, config: &mut tikv::config::TikvConfig) {
    configure_local_transactions(node_id, config);
    config.storage.local_transaction.max_mutations = 4_096;
}

fn enable_tpcc_listener(config: &mut tikv::config::TikvConfig, region_id: u64) {
    config.embedded_sql.enabled = true;
    config.embedded_sql.listen_address = "127.0.0.1:0".to_owned();
    config.embedded_sql.region_id = region_id;
    config.embedded_sql.allow_empty_password = true;
    config.embedded_sql.max_connections = 33;
    config.embedded_sql.max_prepared_statements = 128;
    config.embedded_sql.max_sql_bytes = ReadableSize::mb(2);
    config.embedded_sql.max_parameters = 135;
    config.embedded_sql.max_parameter_bytes = ReadableSize::mb(1);
    config.embedded_sql.tpcc.enabled = true;
}

fn wait_for_embedded_sql_address(cluster: &ServerCluster, node_id: u16) -> SocketAddr {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(address) = cluster.get_embedded_sql_address(node_id) {
            return address;
        }
        assert!(
            Instant::now() < deadline,
            "embedded SQL listener did not become ready"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

fn wait_for_local_leader_roles(
    cluster: &ServerCluster,
    region_id: u64,
    follower_node: Option<u16>,
    leader_node: u16,
) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let follower_is_current = follower_node.is_none_or(|node_id| {
            cluster
                .get_region_info_accessor(node_id)
                .find_region_by_id(region_id)
                .is_some_and(|info| !info.is_leader())
        });
        let leader_is_current = cluster
            .get_region_info_accessor(leader_node)
            .find_region_by_id(region_id)
            .is_some_and(|info| info.is_leader());
        if follower_is_current && leader_is_current {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "local leader roles did not converge"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

#[derive(Clone)]
struct TpccFailureKeys {
    warehouse_10: Key,
    district_10: Key,
    district_11: Key,
    item_1: Key,
    duplicate_item: Key,
}

impl TpccFailureKeys {
    fn new(codec: TableGroupKeyCodec, tables_by_name: &BTreeMap<String, (u64, u64)>) -> Self {
        let warehouse = tables_by_name.get("warehouse").copied().unwrap();
        let district = tables_by_name.get("district").copied().unwrap();
        let item = tables_by_name.get("item").copied().unwrap();
        Self {
            warehouse_10: tpcc_clustered_row_key(codec, warehouse, &[10]),
            district_10: tpcc_clustered_row_key(codec, district, &[10, 1]),
            district_11: tpcc_clustered_row_key(codec, district, &[11, 1]),
            item_1: tpcc_clustered_row_key(codec, item, &[1]),
            duplicate_item: tpcc_clustered_row_key(codec, item, &[999]),
        }
    }
}

fn tpcc_clustered_row_key(
    codec: TableGroupKeyCodec,
    (table_id, partition_id): (u64, u64),
    values: &[i64],
) -> Key {
    let columns = values
        .iter()
        .enumerate()
        .map(|(index, _)| {
            ColumnDescriptor::new(u64::try_from(index + 1).unwrap(), ColumnType::int(), false)
                .unwrap()
        })
        .collect::<Vec<_>>();
    let handle = RowHandle::Clustered(values.iter().copied().map(Datum::Int).collect());
    let handle = encode_row_handle(&columns, &handle).unwrap();
    codec.row_key(table_id, partition_id, &handle).unwrap()
}

fn protobuf_identity(keyspace_id: u32, table_group_id: u64) -> TableGroupIdentity {
    let mut identity = TableGroupIdentity::default();
    identity.set_keyspace_id(keyspace_id);
    identity.set_table_group_id(table_group_id);
    identity
}

async fn load_table_group(cluster: &ServerCluster, identity: &TableGroupIdentity) -> TableGroup {
    cluster
        .get_pd_client()
        .get_table_group(identity.clone())
        .await
        .unwrap()
        .expect("Table Group authority exists")
}

async fn prepare_tpcc_database(address: SocketAddr) {
    let mut connection = MySqlConnection::connect_with(&client_options_without_database(address))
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
    load_representative_tpcc_data(&mut connection).await;
    load_tpcc_run_fixture(&mut connection).await;
    run_all_tpcc_checks(&mut connection).await;
    connection.close().await.unwrap();
}

fn assert_empty_tpcc_recovery(
    cluster: &ServerCluster,
    node_id: u16,
    identity: &TableGroupIdentity,
) {
    let evidence = cluster.get_embedded_sql_tpcc_evidence(node_id).unwrap();
    assert_eq!(evidence.catalog_state, CatalogLifecycleState::Ready);
    assert_eq!(evidence.catalog_recoveries, 1);
    assert_eq!(evidence.catalog_snapshot_swaps, 0);
    assert_eq!(evidence.ddl_completed, 0);
    assert_eq!(evidence.insert_statements, 0);
    assert_eq!(evidence.check_executions, [0; 12]);
    assert!(!evidence.invalid);

    let group = futures::executor::block_on(load_table_group(cluster, identity));
    assert_eq!(group.get_state(), TableGroupState::TableGroupStateActive);
    assert_eq!(group.get_metadata_version(), 2);
    assert_eq!(group.get_active_membership().get_version(), 1);
    assert!(group.get_active_membership().get_members().is_empty());
    assert_eq!(
        group.get_region_binding().get_applied_metadata_version(),
        group.get_metadata_version()
    );
}

async fn assert_catalog_visibility(
    cluster: &ServerCluster,
    node_id: u16,
    identity: &TableGroupIdentity,
    table_count: usize,
    secondary_index_count: usize,
) {
    let evidence = cluster.get_embedded_sql_tpcc_evidence(node_id).unwrap();
    let ddl_count = u64::try_from(table_count).unwrap() + 1;
    assert_eq!(evidence.catalog_state, CatalogLifecycleState::Ready);
    assert_eq!(evidence.catalog_recoveries, 1);
    assert_eq!(evidence.catalog_snapshot_swaps, ddl_count);
    assert_eq!(evidence.ddl_queued, ddl_count);
    assert_eq!(evidence.ddl_completed, ddl_count);
    assert_eq!(evidence.ddl_failed, 0);
    assert_eq!(evidence.ddl_active, 0);
    assert_eq!(evidence.ddl_waiting, 0);
    assert!(!evidence.invalid);

    let group = load_table_group(cluster, identity).await;
    let membership = group.get_active_membership();
    let table_count = u64::try_from(table_count).unwrap();
    assert_eq!(group.get_state(), TableGroupState::TableGroupStateActive);
    assert_eq!(group.get_metadata_version(), 2 + 2 * table_count);
    assert_eq!(membership.get_version(), 1 + table_count);
    assert_eq!(
        u64::try_from(membership.get_members().len()).unwrap(),
        table_count
    );
    assert_eq!(
        membership
            .get_members()
            .iter()
            .map(|member| member.get_index_ids().len())
            .sum::<usize>(),
        secondary_index_count
    );
    assert!(
        membership
            .get_members()
            .iter()
            .all(|member| member.get_table_id() != 0 && member.get_partition_id() == 0)
    );
    assert!(!group.has_prepared_membership());
    assert!(!group.has_pending_operation());
    assert_eq!(
        group.get_region_binding().get_applied_metadata_version(),
        group.get_metadata_version()
    );
    assert_eq!(
        cluster.get_pd_client().table_group_membership_call_counts(),
        (
            usize::try_from(table_count).unwrap(),
            usize::try_from(table_count).unwrap(),
            0,
        )
    );
}

async fn load_representative_tpcc_data(connection: &mut MySqlConnection) {
    const SINGLE_ROW_INSERTS: [&str; 6] = [
        "INSERT INTO item (i_id,i_im_id,i_name,i_price,i_data) VALUES (1,1,'item',1.25,'data')",
        "INSERT INTO warehouse (w_id,w_name,w_street_1,w_street_2,w_city,w_state,w_zip,w_tax,w_ytd) VALUES (1,'warehouse','street1','street2','city','CA','123456789',0.1000,40.00)",
        "INSERT INTO stock (s_i_id,s_w_id,s_quantity,s_dist_01,s_dist_02,s_dist_03,s_dist_04,s_dist_05,s_dist_06,s_dist_07,s_dist_08,s_dist_09,s_dist_10,s_ytd,s_order_cnt,s_remote_cnt,s_data) VALUES (1,1,10,'1','2','3','4','5','6','7','8','9','10',0,0,0,'data')",
        "INSERT INTO district (d_id,d_w_id,d_name,d_street_1,d_street_2,d_city,d_state,d_zip,d_tax,d_ytd,d_next_o_id) VALUES (1,1,'district','street1','street2','city','CA','123456789',0.1000,40.00,2102)",
        "INSERT INTO customer (c_id,c_d_id,c_w_id,c_first,c_middle,c_last,c_street_1,c_street_2,c_city,c_state,c_zip,c_phone,c_since,c_credit,c_credit_lim,c_discount,c_balance,c_ytd_payment,c_payment_cnt,c_delivery_cnt,c_data) VALUES (1,1,1,'first','OE','last','street1','street2','city','CA','123456789','1234567890123456','2026-07-25 08:00:00','GC',50000.00,0.1000,10.00,40.00,1,1,'data')",
        "INSERT INTO history (h_c_id,h_c_d_id,h_c_w_id,h_d_id,h_w_id,h_date,h_amount,h_data) VALUES (1,1,1,1,1,'2026-07-25 08:00:00',40.00,'history')",
    ];
    for sql in SINGLE_ROW_INSERTS {
        assert_eq!(
            sqlx::query(sql)
                .execute(&mut *connection)
                .await
                .unwrap()
                .rows_affected(),
            1
        );
    }

    for start in (1..=TPCC_ORDER_COUNT).step_by(TPCC_INSERT_BATCH_ROWS) {
        let end = (start + TPCC_INSERT_BATCH_ROWS - 1).min(TPCC_ORDER_COUNT);
        let mut sql = String::from(
            "INSERT INTO orders (o_id,o_d_id,o_w_id,o_c_id,o_entry_d,o_carrier_id,o_ol_cnt,o_all_local) VALUES ",
        );
        for order_id in start..=end {
            if order_id != start {
                sql.push(',');
            }
            let (carrier_id, line_count) = match order_id {
                1 => ("1", "1"),
                TPCC_ORDER_COUNT => ("NULL", "NULL"),
                _ => ("1", "NULL"),
            };
            write!(
                &mut sql,
                "({order_id},1,1,1,'2026-07-25 08:00:00',{carrier_id},{line_count},1)"
            )
            .unwrap();
        }
        assert_eq!(
            sqlx::query(sqlx::AssertSqlSafe(sql))
                .execute(&mut *connection)
                .await
                .unwrap()
                .rows_affected(),
            u64::try_from(end - start + 1).unwrap()
        );
    }

    for sql in [
        "INSERT INTO new_order (no_o_id,no_d_id,no_w_id) VALUES (2101,1,1)",
        "INSERT INTO order_line (ol_o_id,ol_d_id,ol_w_id,ol_number,ol_i_id,ol_supply_w_id,ol_delivery_d,ol_quantity,ol_amount,ol_dist_info) VALUES (1,1,1,1,1,1,'2026-07-25 08:00:00',5,50.00,'district')",
    ] {
        assert_eq!(
            sqlx::query(sql)
                .execute(&mut *connection)
                .await
                .unwrap()
                .rows_affected(),
            1
        );
    }
}

async fn load_tpcc_run_fixture(connection: &mut MySqlConnection) {
    let mut items = String::from("INSERT INTO item (i_id,i_im_id,i_name,i_price,i_data) VALUES ");
    for item_id in 2..=15 {
        if item_id != 2 {
            items.push(',');
        }
        write!(&mut items, "({item_id},1,'item-{item_id}',1.00,'data')").unwrap();
    }
    execute_fixture_insert(connection, items, 14).await;

    let mut warehouses = String::from(
        "INSERT INTO warehouse (w_id,w_name,w_street_1,w_street_2,w_city,w_state,w_zip,w_tax,w_ytd) VALUES ",
    );
    for warehouse_id in 2..=17 {
        if warehouse_id != 2 {
            warehouses.push(',');
        }
        write!(
            &mut warehouses,
            "({warehouse_id},'w{warehouse_id}','street1','street2','city','CA','123456789',0.0000,0.00)"
        )
        .unwrap();
    }
    execute_fixture_insert(connection, warehouses, 16).await;

    let mut districts = String::from(
        "INSERT INTO district (d_id,d_w_id,d_name,d_street_1,d_street_2,d_city,d_state,d_zip,d_tax,d_ytd,d_next_o_id) VALUES ",
    );
    for warehouse_id in 2..=17 {
        if warehouse_id != 2 {
            districts.push(',');
        }
        let next_order_id = if warehouse_id == 17 {
            5_001
        } else {
            3_000 + warehouse_id
        };
        write!(
            &mut districts,
            "(1,{warehouse_id},'d{warehouse_id}','street1','street2','city','CA','123456789',0.0000,0.00,{next_order_id})"
        )
        .unwrap();
    }
    execute_fixture_insert(connection, districts, 16).await;

    let mut customers = String::from(
        "INSERT INTO customer (c_id,c_d_id,c_w_id,c_first,c_middle,c_last,c_street_1,c_street_2,c_city,c_state,c_zip,c_phone,c_since,c_credit,c_credit_lim,c_discount,c_balance,c_ytd_payment,c_payment_cnt,c_delivery_cnt,c_data) VALUES ",
    );
    let mut customer_count = 0;
    for warehouse_id in 2..=13 {
        push_customer_fixture(
            &mut customers,
            &mut customer_count,
            warehouse_id,
            1,
            "FIRST",
            "LAST",
            "GC",
            "data",
        );
    }
    for (customer_id, first, credit) in [
        (10, "A", "GC"),
        (20, "B", "BC"),
        (30, "C", "GC"),
        (40, "D", "GC"),
    ] {
        let data = if credit == "BC" {
            "d".repeat(500)
        } else {
            "data".to_owned()
        };
        push_customer_fixture(
            &mut customers,
            &mut customer_count,
            14,
            customer_id,
            first,
            "MATCH",
            credit,
            &data,
        );
    }
    push_customer_fixture(
        &mut customers,
        &mut customer_count,
        15,
        1,
        "FIRST",
        "LAST",
        "GC",
        "data",
    );
    for (customer_id, first) in [(10, "A"), (20, "B"), (30, "C"), (40, "D")] {
        push_customer_fixture(
            &mut customers,
            &mut customer_count,
            16,
            customer_id,
            first,
            "MATCH",
            "GC",
            "data",
        );
    }
    push_customer_fixture(
        &mut customers,
        &mut customer_count,
        17,
        1,
        "FIRST",
        "LAST",
        "GC",
        "data",
    );
    assert_eq!(customer_count, 22);
    execute_fixture_insert(connection, customers, customer_count).await;

    let mut stocks = String::from(
        "INSERT INTO stock (s_i_id,s_w_id,s_quantity,s_dist_01,s_dist_02,s_dist_03,s_dist_04,s_dist_05,s_dist_06,s_dist_07,s_dist_08,s_dist_09,s_dist_10,s_ytd,s_order_cnt,s_remote_cnt,s_data) VALUES ",
    );
    let mut stock_count = 0;
    for warehouse_id in 2..=12 {
        for item_id in 1..=15 {
            push_stock_fixture(&mut stocks, &mut stock_count, warehouse_id, item_id, 100);
        }
    }
    for (item_id, quantity) in [(1, 5), (2, 15), (3, 25)] {
        push_stock_fixture(&mut stocks, &mut stock_count, 17, item_id, quantity);
    }
    assert_eq!(stock_count, 168);
    execute_fixture_insert(connection, stocks, stock_count).await;

    execute_fixture_insert(
        connection,
        "INSERT INTO orders (o_id,o_d_id,o_w_id,o_c_id,o_entry_d,o_carrier_id,o_ol_cnt,o_all_local) VALUES (100,1,15,1,'2026-07-27 10:00:00',1,0,1),(101,1,15,1,'2026-07-27 11:00:00',NULL,2,1),(200,1,16,20,'2026-07-27 12:00:00',NULL,0,1),(5000,1,17,1,'2026-07-27 13:00:00',NULL,1,1)".to_owned(),
        4,
    )
    .await;
    execute_fixture_insert(
        connection,
        "INSERT INTO new_order (no_o_id,no_d_id,no_w_id) VALUES (5000,1,17)".to_owned(),
        1,
    )
    .await;
    execute_fixture_insert(
        connection,
        "INSERT INTO order_line (ol_o_id,ol_d_id,ol_w_id,ol_number,ol_i_id,ol_supply_w_id,ol_delivery_d,ol_quantity,ol_amount,ol_dist_info) VALUES (101,1,15,1,1,15,NULL,1,1.00,'district-info'),(101,1,15,2,2,15,NULL,1,1.00,'district-info'),(5000,1,17,1,1,17,NULL,1,5.00,'district-info')".to_owned(),
        3,
    )
    .await;
}

fn push_customer_fixture(
    sql: &mut String,
    row_count: &mut usize,
    warehouse_id: i64,
    customer_id: i64,
    first_name: &str,
    last_name: &str,
    credit: &str,
    data: &str,
) {
    if *row_count != 0 {
        sql.push(',');
    }
    write!(
        sql,
        "({customer_id},1,{warehouse_id},'{first_name}','OE','{last_name}','street1','street2','city','CA','123456789','1234567890123456','2026-07-27 09:00:00','{credit}',50000.00,0.0000,100.00,0.00,0,0,'{data}')"
    )
    .unwrap();
    *row_count += 1;
}

fn push_stock_fixture(
    sql: &mut String,
    row_count: &mut usize,
    warehouse_id: i64,
    item_id: i64,
    quantity: i64,
) {
    if *row_count != 0 {
        sql.push(',');
    }
    write!(
        sql,
        "({item_id},{warehouse_id},{quantity},'district-info','2','3','4','5','6','7','8','9','10',0,0,0,'data')"
    )
    .unwrap();
    *row_count += 1;
}

async fn execute_fixture_insert(
    connection: &mut MySqlConnection,
    sql: String,
    expected_rows: usize,
) {
    assert_eq!(
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&mut *connection)
            .await
            .unwrap()
            .rows_affected(),
        u64::try_from(expected_rows).unwrap()
    );
}

async fn run_all_tpcc_checks(connection: &mut MySqlConnection) {
    let decimal = sqlx::query_scalar::<_, Option<BigDecimal>>(TPCC_CHECK_SQL[0])
        .bind(1_i64)
        .fetch_all(&mut *connection)
        .await
        .unwrap();
    assert_eq!(decimal, vec![Some(BigDecimal::from(0))]);

    let power = sqlx::query_scalar::<_, Option<f64>>(TPCC_CHECK_SQL[1])
        .bind(1_i64)
        .bind(1_i64)
        .bind(1_i64)
        .fetch_all(&mut *connection)
        .await
        .unwrap();
    assert_eq!(power, vec![Some(0.0)]);

    for (check_index, parameter_count) in [
        (2, 1),
        (3, 2),
        (4, 1),
        (5, 1),
        (6, 1),
        (7, 1),
        (8, 2),
        (9, 3),
        (10, 1),
        (11, 2),
    ] {
        assert_signed_check(connection, check_index, parameter_count).await;
    }
}

async fn assert_signed_check(
    connection: &mut MySqlConnection,
    check_index: usize,
    parameter_count: usize,
) {
    let query = sqlx::query_scalar::<_, i64>(TPCC_CHECK_SQL[check_index]);
    let result = match parameter_count {
        1 => query.bind(1_i64).fetch_all(&mut *connection).await,
        2 => {
            query
                .bind(1_i64)
                .bind(1_i64)
                .fetch_all(&mut *connection)
                .await
        }
        3 => {
            query
                .bind(1_i64)
                .bind(1_i64)
                .bind(1_i64)
                .fetch_all(&mut *connection)
                .await
        }
        _ => panic!("unsupported TPCC check parameter count"),
    }
    .unwrap();
    assert_eq!(result, vec![0], "TPCC check {}", check_index + 1);
}

async fn run_concurrent_tpcc_check_10(address: SocketAddr) {
    let barrier = Arc::new(tokio::sync::Barrier::new(TPCC_CONCURRENT_CLIENTS));
    let mut clients = tokio::task::JoinSet::new();
    for _ in 0..TPCC_CONCURRENT_CLIENTS {
        let barrier = Arc::clone(&barrier);
        clients.spawn(async move {
            let mut connection = MySqlConnection::connect_with(&tpcc_client_options(address))
                .await
                .unwrap();
            barrier.wait().await;
            assert_signed_check(&mut connection, 9, 3).await;
            connection.close().await.unwrap();
        });
    }
    let mut completed = 0;
    while let Some(result) = clients.join_next().await {
        result.unwrap();
        completed += 1;
    }
    assert_eq!(completed, TPCC_CONCURRENT_CLIENTS);
}

async fn run_concurrent_tpcc_transactions(address: SocketAddr) {
    let barrier = Arc::new(tokio::sync::Barrier::new(TPCC_CONCURRENT_CLIENTS));
    let mut clients = tokio::task::JoinSet::new();

    for line_count in 5_u8..=15 {
        let barrier = Arc::clone(&barrier);
        let warehouse_id = i64::from(line_count) - 3;
        clients.spawn(async move {
            let mut connection = MySqlConnection::connect_with(&tpcc_client_options(address))
                .await
                .unwrap();
            barrier.wait().await;
            run_new_order_transaction(&mut connection, warehouse_id, line_count).await;
            connection.close().await.unwrap();
        });
    }

    for (warehouse_id, by_last_name, bad_credit) in [(13, false, false), (14, true, true)] {
        let barrier = Arc::clone(&barrier);
        clients.spawn(async move {
            let mut connection = MySqlConnection::connect_with(&tpcc_client_options(address))
                .await
                .unwrap();
            barrier.wait().await;
            run_payment_transaction(&mut connection, warehouse_id, by_last_name, bad_credit).await;
            connection.close().await.unwrap();
        });
    }

    for (warehouse_id, by_last_name) in [(15, false), (16, true)] {
        let barrier = Arc::clone(&barrier);
        clients.spawn(async move {
            let mut connection = MySqlConnection::connect_with(&tpcc_client_options(address))
                .await
                .unwrap();
            barrier.wait().await;
            run_order_status_transaction(&mut connection, warehouse_id, by_last_name).await;
            connection.close().await.unwrap();
        });
    }

    let barrier = Arc::clone(&barrier);
    clients.spawn(async move {
        let mut connection = MySqlConnection::connect_with(&tpcc_client_options(address))
            .await
            .unwrap();
        barrier.wait().await;
        run_stock_level_transaction(&mut connection).await;
        run_delivery_transaction(&mut connection).await;
        connection.close().await.unwrap();
    });

    let mut completed = 0;
    while let Some(result) = clients.join_next().await {
        result.unwrap();
        completed += 1;
    }
    assert_eq!(completed, TPCC_CONCURRENT_CLIENTS);
}

async fn run_tpcc_failure_scenarios(
    address: SocketAddr,
    local_transaction: &tikv::storage::local_txn::LocalTransactionHandle,
    region_id: u64,
    keys: &TpccFailureKeys,
) {
    run_concurrent_payments(address).await;
    run_lost_update_check_and_explicit_rollback(address).await;
    run_invalid_item_rollback(address).await;
    run_lock_wait_timeout(address, local_transaction, region_id, keys).await;
    run_deadlock_victim_and_winner(address, local_transaction, region_id, keys).await;
    run_duplicate_insert_race(local_transaction, region_id, keys).await;
    run_disconnect_cleanup_and_refresh(address).await;
}

async fn run_concurrent_payments(address: SocketAddr) {
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let mut clients = tokio::task::JoinSet::new();
    for _ in 0..2 {
        let barrier = Arc::clone(&barrier);
        clients.spawn(async move {
            let mut connection = MySqlConnection::connect_with(&tpcc_client_options(address))
                .await
                .unwrap();
            barrier.wait().await;
            run_payment_transaction(&mut connection, 13, false, false).await;
            connection.close().await.unwrap();
        });
    }
    let mut completed = 0;
    while let Some(result) = clients.join_next().await {
        result.unwrap();
        completed += 1;
    }
    assert_eq!(completed, 2);
}

async fn run_lost_update_check_and_explicit_rollback(address: SocketAddr) {
    let mut connection = MySqlConnection::connect_with(&tpcc_client_options(address))
        .await
        .unwrap();

    begin_tpcc_transaction(&mut connection).await;
    run_payment_prefix(&mut connection, 13).await;
    let customer = sqlx::query(PAYMENT_SELECT_CUSTOMER_FOR_UPDATE)
        .bind(13_i64)
        .bind(1_i64)
        .bind(1_i64)
        .fetch_one(&mut connection)
        .await
        .unwrap();
    assert_eq!(
        customer.try_get::<BigDecimal, _>(12).unwrap(),
        BigDecimal::from(80)
    );
    rollback_tpcc_transaction(&mut connection).await;

    begin_tpcc_transaction(&mut connection).await;
    assert_eq!(
        sqlx::query(PAYMENT_UPDATE_DISTRICT)
            .bind(BigDecimal::from(10))
            .bind(14_i64)
            .bind(1_i64)
            .execute(&mut connection)
            .await
            .unwrap()
            .rows_affected(),
        1
    );
    rollback_tpcc_transaction(&mut connection).await;
    run_payment_transaction(&mut connection, 14, true, true).await;
    connection.close().await.unwrap();
}

async fn run_invalid_item_rollback(address: SocketAddr) {
    let mut connection = MySqlConnection::connect_with(&tpcc_client_options(address))
        .await
        .unwrap();
    begin_tpcc_transaction(&mut connection).await;
    assert_eq!(
        sqlx::query(NEW_ORDER_SELECT_CUSTOMER_WAREHOUSE)
            .bind(12_i64)
            .bind(1_i64)
            .bind(1_i64)
            .fetch_all(&mut connection)
            .await
            .unwrap()
            .len(),
        1
    );
    let district = sqlx::query(NEW_ORDER_SELECT_DISTRICT)
        .bind(1_i64)
        .bind(12_i64)
        .fetch_one(&mut connection)
        .await
        .unwrap();
    let order_id = district.try_get::<i64, _>(0).unwrap();
    assert_eq!(order_id, 3_012);
    assert_eq!(
        sqlx::query(NEW_ORDER_UPDATE_DISTRICT)
            .bind(order_id)
            .bind(1_i64)
            .bind(12_i64)
            .execute(&mut connection)
            .await
            .unwrap()
            .rows_affected(),
        1
    );
    assert_eq!(
        sqlx::query(NEW_ORDER_INSERT_ORDER)
            .bind(order_id)
            .bind(1_i64)
            .bind(12_i64)
            .bind(1_i64)
            .bind("2026-07-27 14:00:00")
            .bind(5_i64)
            .bind(1_i64)
            .execute(&mut connection)
            .await
            .unwrap()
            .rows_affected(),
        1
    );
    assert_eq!(
        sqlx::query(NEW_ORDER_INSERT_NEW_ORDER)
            .bind(order_id)
            .bind(1_i64)
            .bind(12_i64)
            .execute(&mut connection)
            .await
            .unwrap()
            .rows_affected(),
        1
    );
    let mut item_query =
        sqlx::query("SELECT i_price, i_name, i_data, i_id FROM item WHERE i_id IN (?,?,?,?,?)");
    for item_id in [1_i64, 2, 3, 4, -1] {
        item_query = item_query.bind(item_id);
    }
    assert_eq!(
        item_query.fetch_all(&mut connection).await.unwrap().len(),
        4
    );
    rollback_tpcc_transaction(&mut connection).await;

    run_new_order_transaction(&mut connection, 12, 5).await;
    connection.close().await.unwrap();
}

async fn run_lock_wait_timeout(
    address: SocketAddr,
    local_transaction: &tikv::storage::local_txn::LocalTransactionHandle,
    region_id: u64,
    keys: &TpccFailureKeys,
) {
    let mut owner = wait_for_begin(
        local_transaction,
        request(region_id, TransactionMode::Pessimistic),
    );
    let primary = keys.district_11.clone();
    let values = acquire_direct_locks(
        owner.as_mut(),
        std::slice::from_ref(&keys.district_11),
        primary,
        false,
        true,
    )
    .await;
    assert!(values[0].is_some());

    let mut connection = MySqlConnection::connect_with(&tpcc_client_options(address))
        .await
        .unwrap();
    begin_tpcc_transaction(&mut connection).await;
    let error = sqlx::query(PAYMENT_UPDATE_DISTRICT)
        .bind(BigDecimal::from(10))
        .bind(11_i64)
        .bind(1_i64)
        .execute(&mut connection)
        .await
        .unwrap_err();
    assert_mysql_database_error(error, 1205, "HY000", "lock wait timeout exceeded");
    rollback_tpcc_transaction(&mut connection).await;
    owner.rollback().await.unwrap();

    run_payment_transaction(&mut connection, 11, false, false).await;
    connection.close().await.unwrap();
}

async fn run_deadlock_victim_and_winner(
    address: SocketAddr,
    local_transaction: &tikv::storage::local_txn::LocalTransactionHandle,
    region_id: u64,
    keys: &TpccFailureKeys,
) {
    let mut winner = wait_for_begin(
        local_transaction,
        request(region_id, TransactionMode::Pessimistic),
    );
    let primary = keys.warehouse_10.clone();
    let warehouse_values = acquire_direct_locks(
        winner.as_mut(),
        std::slice::from_ref(&keys.warehouse_10),
        primary.clone(),
        false,
        true,
    )
    .await;
    let warehouse_value = warehouse_values[0].clone().unwrap();

    let mut connection = MySqlConnection::connect_with(&tpcc_client_options(address))
        .await
        .unwrap();
    begin_tpcc_transaction(&mut connection).await;
    assert_eq!(
        sqlx::query(PAYMENT_UPDATE_DISTRICT)
            .bind(BigDecimal::from(10))
            .bind(10_i64)
            .bind(1_i64)
            .execute(&mut connection)
            .await
            .unwrap()
            .rows_affected(),
        1
    );
    assert_eq!(
        sqlx::query(PAYMENT_SELECT_DISTRICT)
            .bind(10_i64)
            .bind(1_i64)
            .fetch_all(&mut connection)
            .await
            .unwrap()
            .len(),
        1
    );

    let district_key = keys.district_10.clone();
    let wait = tokio::spawn(tikv_util::init_task_local(async move {
        let start_ts = winner.start_ts();
        let request = direct_lock_request(&[district_key], primary, start_ts, false, true);
        let result = winner.acquire_pessimistic_locks(request).await;
        (winner, result)
    }));
    tokio::time::sleep(Duration::from_millis(100)).await;

    let error = sqlx::query(PAYMENT_UPDATE_WAREHOUSE)
        .bind(BigDecimal::from(10))
        .bind(10_i64)
        .execute(&mut connection)
        .await
        .unwrap_err();
    assert_mysql_database_error(
        error,
        1213,
        "40001",
        "deadlock found when trying to get lock",
    );
    rollback_tpcc_transaction(&mut connection).await;

    let (mut winner, district_result) = wait.await.unwrap();
    let district_value = district_result.unwrap().into_values()[0].clone().unwrap();
    winner
        .put(keys.warehouse_10.clone(), warehouse_value)
        .unwrap();
    winner
        .put(keys.district_10.clone(), district_value)
        .unwrap();
    assert_direct_one_pc(winner.commit().await.unwrap());

    run_payment_transaction(&mut connection, 10, false, false).await;
    connection.close().await.unwrap();
}

async fn run_duplicate_insert_race(
    local_transaction: &tikv::storage::local_txn::LocalTransactionHandle,
    region_id: u64,
    keys: &TpccFailureKeys,
) {
    let mut winner = wait_for_begin(
        local_transaction,
        request(region_id, TransactionMode::Pessimistic),
    );
    let value = winner.get(keys.item_1.clone()).await.unwrap().unwrap();
    acquire_direct_locks(
        winner.as_mut(),
        std::slice::from_ref(&keys.duplicate_item),
        keys.duplicate_item.clone(),
        true,
        false,
    )
    .await;

    let mut loser = wait_for_begin(
        local_transaction,
        request(region_id, TransactionMode::Pessimistic),
    );
    let loser_key = keys.duplicate_item.clone();
    let wait = tokio::spawn(tikv_util::init_task_local(async move {
        let start_ts = loser.start_ts();
        let request = direct_lock_request(
            std::slice::from_ref(&loser_key),
            loser_key.clone(),
            start_ts,
            true,
            false,
        );
        let result = loser.acquire_pessimistic_locks(request).await;
        (loser, result)
    }));
    tokio::time::sleep(Duration::from_millis(100)).await;
    winner.insert(keys.duplicate_item.clone(), value).unwrap();
    assert_direct_one_pc(winner.commit().await.unwrap());

    let (loser, result) = wait.await.unwrap();
    assert!(result.unwrap_err().is_duplicate_key());
    loser.rollback().await.unwrap();

    let mut cleanup = wait_for_begin(
        local_transaction,
        request(region_id, TransactionMode::Pessimistic),
    );
    let values = acquire_direct_locks(
        cleanup.as_mut(),
        std::slice::from_ref(&keys.duplicate_item),
        keys.duplicate_item.clone(),
        false,
        true,
    )
    .await;
    assert!(values[0].is_some());
    cleanup.delete(keys.duplicate_item.clone()).unwrap();
    assert_direct_one_pc(cleanup.commit().await.unwrap());
}

async fn run_disconnect_cleanup_and_refresh(address: SocketAddr) {
    let connection = begin_payment_and_lock_district(address, 9).await;
    connection.close().await.unwrap();

    let mut refreshed = MySqlConnection::connect_with(&tpcc_client_options(address))
        .await
        .unwrap();
    run_payment_transaction(&mut refreshed, 9, false, false).await;
    refreshed.close().await.unwrap();
}

async fn begin_payment_and_lock_district(
    address: SocketAddr,
    warehouse_id: i64,
) -> MySqlConnection {
    let mut connection = MySqlConnection::connect_with(&tpcc_client_options(address))
        .await
        .unwrap();
    begin_tpcc_transaction(&mut connection).await;
    assert_eq!(
        sqlx::query(PAYMENT_UPDATE_DISTRICT)
            .bind(BigDecimal::from(10))
            .bind(warehouse_id)
            .bind(1_i64)
            .execute(&mut connection)
            .await
            .unwrap()
            .rows_affected(),
        1
    );
    connection
}

async fn run_payment_prefix(connection: &mut MySqlConnection, warehouse_id: i64) {
    let amount = BigDecimal::from(10);
    assert_eq!(
        sqlx::query(PAYMENT_UPDATE_DISTRICT)
            .bind(amount.clone())
            .bind(warehouse_id)
            .bind(1_i64)
            .execute(&mut *connection)
            .await
            .unwrap()
            .rows_affected(),
        1
    );
    assert_eq!(
        sqlx::query(PAYMENT_SELECT_DISTRICT)
            .bind(warehouse_id)
            .bind(1_i64)
            .fetch_all(&mut *connection)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        sqlx::query(PAYMENT_UPDATE_WAREHOUSE)
            .bind(amount)
            .bind(warehouse_id)
            .execute(&mut *connection)
            .await
            .unwrap()
            .rows_affected(),
        1
    );
    assert_eq!(
        sqlx::query(PAYMENT_SELECT_WAREHOUSE)
            .bind(warehouse_id)
            .fetch_all(&mut *connection)
            .await
            .unwrap()
            .len(),
        1
    );
}

fn direct_lock_request(
    keys: &[Key],
    primary_key: Key,
    start_ts: TimeStamp,
    should_not_exist: bool,
    need_value: bool,
) -> PessimisticLockRequest {
    let intents = keys
        .iter()
        .cloned()
        .map(|key| PessimisticLockIntent::new(key, should_not_exist, need_value).unwrap())
        .collect();
    PessimisticLockRequest::with_intents(intents, primary_key, start_ts, 3_000, Some(3_000))
        .unwrap()
}

async fn acquire_direct_locks(
    transaction: &mut dyn LocalTransaction,
    keys: &[Key],
    primary_key: Key,
    should_not_exist: bool,
    need_value: bool,
) -> Vec<Option<Vec<u8>>> {
    let request = direct_lock_request(
        keys,
        primary_key,
        transaction.start_ts(),
        should_not_exist,
        need_value,
    );
    transaction
        .acquire_pessimistic_locks(request)
        .await
        .unwrap()
        .into_values()
}

fn assert_direct_one_pc(result: tikv::storage::local_txn::CommitResult) {
    assert_eq!(result.kind(), CommitKind::OnePhase);
    assert!(result.used_one_pc());
    assert!(result.applied());
    assert_eq!(result.participant_count(), 1);
}

async fn run_new_order_transaction(
    connection: &mut MySqlConnection,
    warehouse_id: i64,
    line_count: u8,
) {
    begin_tpcc_transaction(connection).await;
    let customer_warehouse = sqlx::query(NEW_ORDER_SELECT_CUSTOMER_WAREHOUSE)
        .bind(warehouse_id)
        .bind(1_i64)
        .bind(1_i64)
        .fetch_all(&mut *connection)
        .await
        .unwrap();
    assert_eq!(customer_warehouse.len(), 1);

    let district = sqlx::query(NEW_ORDER_SELECT_DISTRICT)
        .bind(1_i64)
        .bind(warehouse_id)
        .fetch_one(&mut *connection)
        .await
        .unwrap();
    let order_id = district.try_get::<i64, _>(0).unwrap();
    assert_eq!(order_id, 3_000 + warehouse_id);
    assert_eq!(
        sqlx::query(NEW_ORDER_UPDATE_DISTRICT)
            .bind(order_id)
            .bind(1_i64)
            .bind(warehouse_id)
            .execute(&mut *connection)
            .await
            .unwrap()
            .rows_affected(),
        1
    );
    assert_eq!(
        sqlx::query(NEW_ORDER_INSERT_ORDER)
            .bind(order_id)
            .bind(1_i64)
            .bind(warehouse_id)
            .bind(1_i64)
            .bind("2026-07-27 14:00:00")
            .bind(i64::from(line_count))
            .bind(1_i64)
            .execute(&mut *connection)
            .await
            .unwrap()
            .rows_affected(),
        1
    );
    assert_eq!(
        sqlx::query(NEW_ORDER_INSERT_NEW_ORDER)
            .bind(order_id)
            .bind(1_i64)
            .bind(warehouse_id)
            .execute(&mut *connection)
            .await
            .unwrap()
            .rows_affected(),
        1
    );

    let item_sql = format!(
        "SELECT i_price, i_name, i_data, i_id FROM item WHERE i_id IN ({})",
        repeat_sql_group("?", usize::from(line_count))
    );
    let mut item_query = sqlx::query(sqlx::AssertSqlSafe(item_sql));
    for item_id in 1..=i64::from(line_count) {
        item_query = item_query.bind(item_id);
    }
    assert_eq!(
        item_query.fetch_all(&mut *connection).await.unwrap().len(),
        usize::from(line_count)
    );

    let stock_sql = format!(
        "SELECT s_i_id, s_quantity, s_data, s_dist_01, s_dist_02, s_dist_03, s_dist_04, s_dist_05, s_dist_06, s_dist_07, s_dist_08, s_dist_09, s_dist_10 FROM stock WHERE (s_w_id, s_i_id) IN ({}) FOR UPDATE",
        repeat_sql_group("(?,?)", usize::from(line_count))
    );
    let mut stock_query = sqlx::query(sqlx::AssertSqlSafe(stock_sql));
    for item_id in 1..=i64::from(line_count) {
        stock_query = stock_query.bind(warehouse_id).bind(item_id);
    }
    assert_eq!(
        stock_query.fetch_all(&mut *connection).await.unwrap().len(),
        usize::from(line_count)
    );

    for item_id in 1..=i64::from(line_count) {
        assert_eq!(
            sqlx::query(NEW_ORDER_UPDATE_STOCK)
                .bind(99_i64)
                .bind(1_i64)
                .bind(0_i64)
                .bind(item_id)
                .bind(warehouse_id)
                .execute(&mut *connection)
                .await
                .unwrap()
                .rows_affected(),
            1
        );
    }

    let order_line_sql = format!(
        "INSERT INTO order_line (ol_o_id, ol_d_id, ol_w_id, ol_number, ol_i_id, ol_supply_w_id, ol_quantity, ol_amount, ol_dist_info) VALUES {}",
        repeat_sql_group("(?,?,?,?,?,?,?,?,?)", usize::from(line_count))
    );
    let mut order_line_query = sqlx::query(sqlx::AssertSqlSafe(order_line_sql));
    for line_number in 1..=i64::from(line_count) {
        let amount: BigDecimal = if line_number == 1 {
            "1.25".parse().unwrap()
        } else {
            BigDecimal::from(1)
        };
        order_line_query = order_line_query
            .bind(order_id)
            .bind(1_i64)
            .bind(warehouse_id)
            .bind(line_number)
            .bind(line_number)
            .bind(warehouse_id)
            .bind(1_i64)
            .bind(amount)
            .bind("district-info");
    }
    assert_eq!(
        order_line_query
            .execute(&mut *connection)
            .await
            .unwrap()
            .rows_affected(),
        u64::from(line_count)
    );
    commit_tpcc_transaction(connection).await;
}

async fn run_payment_transaction(
    connection: &mut MySqlConnection,
    warehouse_id: i64,
    by_last_name: bool,
    bad_credit: bool,
) {
    let amount = BigDecimal::from(10);
    begin_tpcc_transaction(connection).await;
    assert_eq!(
        sqlx::query(PAYMENT_UPDATE_DISTRICT)
            .bind(amount.clone())
            .bind(warehouse_id)
            .bind(1_i64)
            .execute(&mut *connection)
            .await
            .unwrap()
            .rows_affected(),
        1
    );
    assert_eq!(
        sqlx::query(PAYMENT_SELECT_DISTRICT)
            .bind(warehouse_id)
            .bind(1_i64)
            .fetch_all(&mut *connection)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        sqlx::query(PAYMENT_UPDATE_WAREHOUSE)
            .bind(amount.clone())
            .bind(warehouse_id)
            .execute(&mut *connection)
            .await
            .unwrap()
            .rows_affected(),
        1
    );
    assert_eq!(
        sqlx::query(PAYMENT_SELECT_WAREHOUSE)
            .bind(warehouse_id)
            .fetch_all(&mut *connection)
            .await
            .unwrap()
            .len(),
        1
    );

    let customer_id = if by_last_name {
        let ids = sqlx::query_scalar::<_, i64>(PAYMENT_SELECT_CUSTOMERS_BY_LAST_NAME)
            .bind(warehouse_id)
            .bind(1_i64)
            .bind("MATCH")
            .fetch_all(&mut *connection)
            .await
            .unwrap();
        assert_eq!(ids, vec![10, 20, 30, 40]);
        ids[ids.len().div_ceil(2) - 1]
    } else {
        1
    };
    assert_eq!(
        sqlx::query(PAYMENT_SELECT_CUSTOMER_FOR_UPDATE)
            .bind(warehouse_id)
            .bind(1_i64)
            .bind(customer_id)
            .fetch_all(&mut *connection)
            .await
            .unwrap()
            .len(),
        1
    );
    if bad_credit {
        let current_data = sqlx::query_scalar::<_, Vec<u8>>(PAYMENT_SELECT_CUSTOMER_DATA)
            .bind(warehouse_id)
            .bind(1_i64)
            .bind(customer_id)
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        assert_eq!(current_data, vec![b'd'; 500]);
        assert_eq!(
            sqlx::query(PAYMENT_UPDATE_CUSTOMER_WITH_DATA)
                .bind(amount.clone())
                .bind(amount.clone())
                .bind(vec![b'n'; 500])
                .bind(warehouse_id)
                .bind(1_i64)
                .bind(customer_id)
                .execute(&mut *connection)
                .await
                .unwrap()
                .rows_affected(),
            1
        );
    } else {
        assert_eq!(
            sqlx::query(PAYMENT_UPDATE_CUSTOMER)
                .bind(amount.clone())
                .bind(amount.clone())
                .bind(warehouse_id)
                .bind(1_i64)
                .bind(customer_id)
                .execute(&mut *connection)
                .await
                .unwrap()
                .rows_affected(),
            1
        );
    }
    let history_data = format!(
        "{:>10}    {:>10}",
        format!("w{warehouse_id}"),
        format!("d{warehouse_id}")
    );
    assert_eq!(history_data.len(), 24);
    assert_eq!(
        sqlx::query(PAYMENT_INSERT_HISTORY)
            .bind(1_i64)
            .bind(warehouse_id)
            .bind(customer_id)
            .bind(1_i64)
            .bind(warehouse_id)
            .bind("2026-07-27 15:00:00")
            .bind(amount)
            .bind(history_data)
            .execute(&mut *connection)
            .await
            .unwrap()
            .rows_affected(),
        1
    );
    commit_tpcc_transaction(connection).await;
}

async fn run_order_status_transaction(
    connection: &mut MySqlConnection,
    warehouse_id: i64,
    by_last_name: bool,
) {
    begin_tpcc_transaction(connection).await;
    let customer_id = if by_last_name {
        let count = sqlx::query_scalar::<_, i64>(ORDER_STATUS_COUNT_CUSTOMERS)
            .bind(warehouse_id)
            .bind(1_i64)
            .bind("MATCH")
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        assert_eq!(count, 4);
        let customers = sqlx::query(ORDER_STATUS_SELECT_CUSTOMER_BY_LAST_NAME)
            .bind(warehouse_id)
            .bind(1_i64)
            .bind("MATCH")
            .fetch_all(&mut *connection)
            .await
            .unwrap();
        let ids = customers
            .iter()
            .map(|row| row.try_get::<i64, _>(3).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(ids, vec![10, 20, 30, 40]);
        ids[ids.len().div_ceil(2) - 1]
    } else {
        assert_eq!(
            sqlx::query(ORDER_STATUS_SELECT_CUSTOMER_BY_ID)
                .bind(warehouse_id)
                .bind(1_i64)
                .bind(1_i64)
                .fetch_all(&mut *connection)
                .await
                .unwrap()
                .len(),
            1
        );
        1
    };
    let latest_order = sqlx::query(ORDER_STATUS_SELECT_LATEST_ORDER)
        .bind(warehouse_id)
        .bind(1_i64)
        .bind(customer_id)
        .fetch_one(&mut *connection)
        .await
        .unwrap();
    let order_id = latest_order.try_get::<i64, _>(0).unwrap();
    assert_eq!(order_id, if warehouse_id == 15 { 101 } else { 200 });
    assert_eq!(latest_order.try_get::<Option<i64>, _>(1).unwrap(), None);
    let entry_hour = if warehouse_id == 15 { 11 } else { 12 };
    assert_eq!(
        latest_order.try_get::<chrono::NaiveDateTime, _>(2).unwrap(),
        chrono::NaiveDate::from_ymd_opt(2026, 7, 27)
            .unwrap()
            .and_hms_opt(entry_hour, 0, 0)
            .unwrap()
    );
    let lines = sqlx::query(ORDER_STATUS_SELECT_ORDER_LINES)
        .bind(warehouse_id)
        .bind(1_i64)
        .bind(order_id)
        .fetch_all(&mut *connection)
        .await
        .unwrap();
    assert_eq!(lines.len(), if warehouse_id == 15 { 2 } else { 0 });
    commit_tpcc_transaction(connection).await;
}

async fn run_stock_level_transaction(connection: &mut MySqlConnection) {
    begin_tpcc_transaction(connection).await;
    let next_order_id = sqlx::query_scalar::<_, i64>(STOCK_LEVEL_SELECT_DISTRICT)
        .bind(17_i64)
        .bind(1_i64)
        .fetch_one(&mut *connection)
        .await
        .unwrap();
    assert_eq!(next_order_id, 5_001);
    let low_stock = sqlx::query_scalar::<_, i64>(STOCK_LEVEL_COUNT_LOW_STOCK)
        .bind(17_i64)
        .bind(1_i64)
        .bind(next_order_id)
        .bind(next_order_id)
        .bind(17_i64)
        .bind(10_i64)
        .fetch_one(&mut *connection)
        .await
        .unwrap();
    assert_eq!(low_stock, 1);
    commit_tpcc_transaction(connection).await;
}

async fn run_delivery_transaction(connection: &mut MySqlConnection) {
    begin_tpcc_transaction(connection).await;
    let mut order_ids = [0_i64; 10];
    for district_id in 1_i64..=10 {
        order_ids[usize::try_from(district_id - 1).unwrap()] =
            sqlx::query_scalar::<_, i64>(DELIVERY_SELECT_NEW_ORDER)
                .bind(17_i64)
                .bind(district_id)
                .fetch_optional(&mut *connection)
                .await
                .unwrap()
                .unwrap_or_default();
    }
    assert_eq!(order_ids, [5_000, 0, 0, 0, 0, 0, 0, 0, 0, 0]);

    let delete_sql = delivery_tuple_sql(
        "DELETE FROM new_order WHERE (no_w_id, no_d_id, no_o_id) IN (",
        ")",
    );
    let mut delete_query = sqlx::query(sqlx::AssertSqlSafe(delete_sql));
    for (index, order_id) in order_ids.iter().copied().enumerate() {
        delete_query = delete_query
            .bind(17_i64)
            .bind(i64::try_from(index + 1).unwrap())
            .bind(order_id);
    }
    assert_eq!(
        delete_query
            .execute(&mut *connection)
            .await
            .unwrap()
            .rows_affected(),
        1
    );

    let update_orders_sql = delivery_tuple_sql(
        "UPDATE orders SET o_carrier_id = ? WHERE (o_w_id, o_d_id, o_id) IN (",
        ")",
    );
    let mut update_orders_query = sqlx::query(sqlx::AssertSqlSafe(update_orders_sql)).bind(7_i64);
    for (index, order_id) in order_ids.iter().copied().enumerate() {
        update_orders_query = update_orders_query
            .bind(17_i64)
            .bind(i64::try_from(index + 1).unwrap())
            .bind(order_id);
    }
    assert_eq!(
        update_orders_query
            .execute(&mut *connection)
            .await
            .unwrap()
            .rows_affected(),
        1
    );

    let select_orders_sql = delivery_tuple_sql(
        "SELECT o_d_id, o_c_id FROM orders WHERE (o_w_id, o_d_id, o_id) IN (",
        ")",
    );
    let mut select_orders_query = sqlx::query(sqlx::AssertSqlSafe(select_orders_sql));
    for (index, order_id) in order_ids.iter().copied().enumerate() {
        select_orders_query = select_orders_query
            .bind(17_i64)
            .bind(i64::try_from(index + 1).unwrap())
            .bind(order_id);
    }
    let orders = select_orders_query
        .fetch_all(&mut *connection)
        .await
        .unwrap();
    assert_eq!(orders.len(), 1);
    assert_eq!(orders[0].try_get::<i64, _>(0).unwrap(), 1);
    assert_eq!(orders[0].try_get::<i64, _>(1).unwrap(), 1);

    let update_lines_sql = delivery_tuple_sql(
        "UPDATE order_line SET ol_delivery_d = ? WHERE (ol_w_id, ol_d_id, ol_o_id) IN (",
        ")",
    );
    let mut update_lines_query =
        sqlx::query(sqlx::AssertSqlSafe(update_lines_sql)).bind("2026-07-27 16:00:00");
    for (index, order_id) in order_ids.iter().copied().enumerate() {
        update_lines_query = update_lines_query
            .bind(17_i64)
            .bind(i64::try_from(index + 1).unwrap())
            .bind(order_id);
    }
    assert_eq!(
        update_lines_query
            .execute(&mut *connection)
            .await
            .unwrap()
            .rows_affected(),
        1
    );

    let sum_lines_sql = delivery_tuple_sql(
        "SELECT ol_d_id, SUM(ol_amount) FROM order_line WHERE (ol_w_id, ol_d_id, ol_o_id) IN (",
        ") GROUP BY ol_d_id",
    );
    let mut sum_lines_query = sqlx::query(sqlx::AssertSqlSafe(sum_lines_sql));
    for (index, order_id) in order_ids.iter().copied().enumerate() {
        sum_lines_query = sum_lines_query
            .bind(17_i64)
            .bind(i64::try_from(index + 1).unwrap())
            .bind(order_id);
    }
    let amounts = sum_lines_query.fetch_all(&mut *connection).await.unwrap();
    assert_eq!(amounts.len(), 1);
    assert_eq!(amounts[0].try_get::<i64, _>(0).unwrap(), 1);
    let amount = amounts[0].try_get::<BigDecimal, _>(1).unwrap();
    assert_eq!(amount, BigDecimal::from(5));
    assert_eq!(
        sqlx::query(DELIVERY_UPDATE_CUSTOMER)
            .bind(amount)
            .bind(17_i64)
            .bind(1_i64)
            .bind(1_i64)
            .execute(&mut *connection)
            .await
            .unwrap()
            .rows_affected(),
        1
    );
    commit_tpcc_transaction(connection).await;
}

async fn begin_tpcc_transaction(connection: &mut MySqlConnection) {
    sqlx::query("START TRANSACTION")
        .execute(connection)
        .await
        .unwrap();
}

async fn commit_tpcc_transaction(connection: &mut MySqlConnection) {
    sqlx::query("COMMIT").execute(connection).await.unwrap();
}

async fn rollback_tpcc_transaction(connection: &mut MySqlConnection) {
    sqlx::query("ROLLBACK").execute(connection).await.unwrap();
}

fn repeat_sql_group(group: &str, count: usize) -> String {
    std::iter::repeat_n(group, count)
        .collect::<Vec<_>>()
        .join(",")
}

fn delivery_tuple_sql(prefix: &str, suffix: &str) -> String {
    format!("{prefix}{}{suffix}", repeat_sql_group("(?,?,?)", 10))
}

fn assert_loaded_tpcc_evidence(evidence: TpccEvidence) {
    let mut expected_checks = [1; 12];
    expected_checks[9] += u64::try_from(TPCC_CONCURRENT_CLIENTS).unwrap();
    assert_eq!(evidence.catalog_state, CatalogLifecycleState::Ready);
    assert_eq!(evidence.catalog_recoveries, 1);
    assert_eq!(evidence.catalog_snapshot_swaps, 10);
    assert_eq!(evidence.ddl_queued, 10);
    assert_eq!(evidence.ddl_completed, 10);
    assert_eq!(evidence.ddl_failed, 0);
    assert_eq!(evidence.ddl_active, 0);
    assert_eq!(evidence.ddl_waiting, 0);
    assert_eq!(evidence.insert_statements, 11);
    assert_eq!(
        evidence.insert_rows,
        u64::try_from(TPCC_EXPECTED_ROW_KEYS).unwrap()
    );
    assert_eq!(evidence.insert_mutations, 4_213);
    assert_eq!(evidence.check_executions, expected_checks);
    assert_eq!(evidence.owner_decode_rejections, 0);
    assert_eq!(evidence.one_participant_commits, 11);
    assert_eq!(evidence.one_pc_commits, 11);
    assert_eq!(evidence.two_pc_commits, 0);
    assert_eq!(evidence.internal_execution_rpcs, 0);
    assert_eq!(evidence.shutdown_rejected_jobs, 0);
    assert_eq!(evidence.shutdown_drained_jobs, 0);
    assert!(!evidence.invalid);
}

fn assert_complete_tpcc_recovery(evidence: TpccEvidence) {
    assert_eq!(evidence.catalog_state, CatalogLifecycleState::Ready);
    assert_eq!(evidence.catalog_recoveries, 1);
    assert_eq!(evidence.catalog_snapshot_swaps, 1);
    assert_eq!(evidence.ddl_queued, 0);
    assert_eq!(evidence.ddl_completed, 0);
    assert_eq!(evidence.ddl_failed, 0);
    assert_eq!(evidence.insert_statements, 0);
    assert_eq!(evidence.insert_rows, 0);
    assert_eq!(evidence.insert_mutations, 0);
    assert_eq!(evidence.check_executions, [0; 12]);
    assert_eq!(evidence.one_participant_commits, 0);
    assert_eq!(evidence.one_pc_commits, 0);
    assert_eq!(evidence.two_pc_commits, 0);
    assert_eq!(evidence.internal_execution_rpcs, 0);
    assert!(!evidence.invalid);
}

fn assert_tpcc_run_sql_evidence(before: SqlEvidence, after: SqlEvidence) {
    assert_eq!(
        delta(after.accepted_connections, before.accepted_connections),
        u64::try_from(TPCC_CONCURRENT_CLIENTS).unwrap()
    );
    assert_eq!(
        delta(after.completed_connections, before.completed_connections),
        u64::try_from(TPCC_CONCURRENT_CLIENTS).unwrap()
    );
    assert_eq!(after.active_connections, 0);
    assert_eq!(
        delta(after.commits, before.commits),
        TPCC_RUN_TRANSACTION_COUNT
    );
    assert_eq!(delta(after.rollbacks, before.rollbacks), 0);
    assert_eq!(delta(after.errors, before.errors), 0);
    assert_eq!(
        delta(after.tpcc_run_statements, before.tpcc_run_statements),
        TPCC_RUN_STATEMENT_COUNT
    );
    assert_eq!(
        delta(after.tpcc_run_transactions, before.tpcc_run_transactions,),
        TPCC_RUN_TRANSACTION_COUNT
    );
    assert_eq!(
        delta(
            after.tpcc_run_read_only_commits,
            before.tpcc_run_read_only_commits,
        ),
        TPCC_RUN_READ_ONLY_COUNT
    );
    assert_eq!(
        delta(
            after.tpcc_run_one_pc_commits,
            before.tpcc_run_one_pc_commits,
        ),
        TPCC_RUN_ONE_PC_COUNT
    );
    assert_eq!(
        delta(
            after.tpcc_run_participant_total,
            before.tpcc_run_participant_total,
        ),
        TPCC_RUN_ONE_PC_COUNT
    );
    assert_eq!(
        delta(
            after.tpcc_run_apply_complete,
            before.tpcc_run_apply_complete,
        ),
        TPCC_RUN_ONE_PC_COUNT
    );
    assert_eq!(
        delta(
            after.tpcc_run_two_pc_commits,
            before.tpcc_run_two_pc_commits,
        ),
        0
    );
    assert_eq!(delta(after.tpcc_run_cleanups, before.tpcc_run_cleanups), 0);
    assert_eq!(
        delta(after.tpcc_run_rollbacks, before.tpcc_run_rollbacks),
        0
    );
    assert_eq!(
        delta(
            after.tpcc_run_lock_wait_timeouts,
            before.tpcc_run_lock_wait_timeouts,
        ),
        0
    );
    assert_eq!(
        delta(after.tpcc_run_deadlocks, before.tpcc_run_deadlocks),
        0
    );
    assert_eq!(
        delta(after.tpcc_run_disconnects, before.tpcc_run_disconnects),
        0
    );
    assert_eq!(
        delta(after.tpcc_run_undetermined, before.tpcc_run_undetermined,),
        0
    );
    assert!(!before.invalid);
    assert!(!after.invalid);
}

fn assert_tpcc_run_catalog_evidence(before: TpccEvidence, after: TpccEvidence) {
    assert_eq!(after.catalog_state, CatalogLifecycleState::Ready);
    assert_eq!(after.catalog_recoveries, before.catalog_recoveries);
    assert_eq!(after.catalog_snapshot_swaps, before.catalog_snapshot_swaps);
    assert_eq!(after.ddl_queued, before.ddl_queued);
    assert_eq!(after.ddl_completed, before.ddl_completed);
    assert_eq!(after.ddl_failed, before.ddl_failed);
    assert_eq!(after.ddl_active, 0);
    assert_eq!(after.ddl_waiting, 0);
    assert_eq!(after.insert_statements, before.insert_statements);
    assert_eq!(after.insert_rows, before.insert_rows);
    assert_eq!(after.insert_mutations, before.insert_mutations);
    assert_eq!(after.check_executions, before.check_executions);
    assert_eq!(
        delta(
            after.owner_decode_rejections,
            before.owner_decode_rejections,
        ),
        0
    );
    assert_eq!(
        delta(
            after.one_participant_commits,
            before.one_participant_commits,
        ),
        0
    );
    assert_eq!(delta(after.one_pc_commits, before.one_pc_commits), 0);
    assert_eq!(delta(after.two_pc_commits, before.two_pc_commits), 0);
    assert_eq!(
        delta(
            after.internal_execution_rpcs,
            before.internal_execution_rpcs,
        ),
        0
    );
    assert_eq!(after.shutdown_rejected_jobs, before.shutdown_rejected_jobs);
    assert_eq!(after.shutdown_drained_jobs, before.shutdown_drained_jobs);
    assert!(!before.invalid);
    assert!(!after.invalid);
}

fn assert_tpcc_run_local_evidence(evidence: LocalEvidence) {
    assert!(evidence.measurement_valid);
    assert_eq!(evidence.transactions_begun, TPCC_RUN_TRANSACTION_COUNT);
    assert_eq!(evidence.transactions_committed, TPCC_RUN_TRANSACTION_COUNT);
    assert_eq!(evidence.transactions_rolled_back, 0);
    assert_eq!(evidence.one_pc_commits, TPCC_RUN_ONE_PC_COUNT);
    assert_eq!(evidence.participant_total, TPCC_RUN_ONE_PC_COUNT);
    assert_eq!(evidence.two_pc_commits, 0);
    assert_eq!(evidence.non_raft_internal_rpcs, 0);
    assert_eq!(evidence.lease_refills, 0);
    assert_eq!(evidence.errors, 0);
}

fn assert_tpcc_failure_sql_evidence(before: SqlEvidence, after: SqlEvidence) {
    assert_eq!(
        delta(after.accepted_connections, before.accepted_connections),
        8
    );
    assert_eq!(
        delta(after.completed_connections, before.completed_connections),
        8
    );
    assert_eq!(after.active_connections, 0);
    assert_eq!(delta(after.commits, before.commits), 7);
    assert_eq!(delta(after.rollbacks, before.rollbacks), 5);
    assert_eq!(delta(after.errors, before.errors), 2);
    assert_eq!(
        delta(after.tpcc_run_transactions, before.tpcc_run_transactions),
        13
    );
    assert_eq!(
        delta(
            after.tpcc_run_read_only_commits,
            before.tpcc_run_read_only_commits,
        ),
        0
    );
    assert_eq!(
        delta(
            after.tpcc_run_one_pc_commits,
            before.tpcc_run_one_pc_commits,
        ),
        7
    );
    assert_eq!(
        delta(
            after.tpcc_run_participant_total,
            before.tpcc_run_participant_total,
        ),
        7
    );
    assert_eq!(
        delta(
            after.tpcc_run_apply_complete,
            before.tpcc_run_apply_complete,
        ),
        7
    );
    assert_eq!(
        delta(
            after.tpcc_run_two_pc_commits,
            before.tpcc_run_two_pc_commits,
        ),
        0
    );
    assert_eq!(delta(after.tpcc_run_cleanups, before.tpcc_run_cleanups), 6);
    assert_eq!(
        delta(after.tpcc_run_rollbacks, before.tpcc_run_rollbacks),
        5
    );
    assert_eq!(
        delta(
            after.tpcc_run_lock_wait_timeouts,
            before.tpcc_run_lock_wait_timeouts,
        ),
        1
    );
    assert_eq!(
        delta(after.tpcc_run_deadlocks, before.tpcc_run_deadlocks),
        1
    );
    assert_eq!(
        delta(after.tpcc_run_disconnects, before.tpcc_run_disconnects),
        1
    );
    assert_eq!(
        delta(after.tpcc_run_undetermined, before.tpcc_run_undetermined),
        0
    );
    assert!(!before.invalid);
    assert!(!after.invalid);
}

fn assert_tpcc_failure_local_evidence(evidence: LocalEvidence) {
    assert!(evidence.measurement_valid);
    assert_eq!(evidence.transactions_begun, 18);
    assert_eq!(evidence.transactions_committed, 10);
    assert_eq!(evidence.transactions_rolled_back, 8);
    assert_eq!(evidence.one_pc_commits, 10);
    assert_eq!(evidence.participant_total, 10);
    assert_eq!(evidence.two_pc_commits, 0);
    assert_eq!(evidence.non_raft_internal_rpcs, 0);
    assert_eq!(evidence.lease_refills, 0);
    assert!(evidence.errors >= 3);
}

fn assert_tpcc_stale_locality_sql_evidence(before: SqlEvidence, after: SqlEvidence) {
    assert_eq!(
        delta(after.accepted_connections, before.accepted_connections),
        1
    );
    assert_eq!(
        delta(after.completed_connections, before.completed_connections),
        1
    );
    assert_eq!(after.active_connections, 0);
    assert_eq!(delta(after.commits, before.commits), 0);
    assert_eq!(delta(after.rollbacks, before.rollbacks), 1);
    assert_eq!(delta(after.errors, before.errors), 1);
    assert_eq!(
        delta(after.tpcc_run_statements, before.tpcc_run_statements),
        1
    );
    assert_eq!(
        delta(after.tpcc_run_transactions, before.tpcc_run_transactions),
        1
    );
    assert_eq!(
        delta(
            after.tpcc_run_read_only_commits,
            before.tpcc_run_read_only_commits,
        ),
        0
    );
    assert_eq!(
        delta(
            after.tpcc_run_one_pc_commits,
            before.tpcc_run_one_pc_commits,
        ),
        0
    );
    assert_eq!(delta(after.tpcc_run_cleanups, before.tpcc_run_cleanups), 1);
    assert_eq!(
        delta(after.tpcc_run_rollbacks, before.tpcc_run_rollbacks),
        1
    );
    assert_eq!(
        delta(
            after.tpcc_run_lock_wait_timeouts,
            before.tpcc_run_lock_wait_timeouts,
        ),
        0
    );
    assert_eq!(
        delta(after.tpcc_run_deadlocks, before.tpcc_run_deadlocks),
        0
    );
    assert_eq!(
        delta(after.tpcc_run_disconnects, before.tpcc_run_disconnects),
        0
    );
    assert_eq!(
        delta(after.tpcc_run_undetermined, before.tpcc_run_undetermined),
        0
    );
    assert!(!before.invalid);
    assert!(!after.invalid);
}

fn assert_tpcc_stale_locality_local_evidence(evidence: LocalEvidence) {
    assert!(evidence.measurement_valid);
    assert_eq!(evidence.transactions_begun, 1);
    assert_eq!(evidence.transactions_committed, 0);
    assert_eq!(evidence.transactions_rolled_back, 1);
    assert_eq!(evidence.one_pc_commits, 0);
    assert_eq!(evidence.participant_total, 0);
    assert_eq!(evidence.two_pc_commits, 0);
    assert_eq!(evidence.non_raft_internal_rpcs, 0);
    assert_eq!(evidence.lease_refills, 0);
    assert_eq!(evidence.errors, 0);
}

fn assert_tpcc_restarted_sql_evidence(before: SqlEvidence, after: SqlEvidence) {
    assert_eq!(
        delta(after.accepted_connections, before.accepted_connections),
        1
    );
    assert_eq!(
        delta(after.completed_connections, before.completed_connections),
        1
    );
    assert_eq!(after.active_connections, 0);
    assert_eq!(delta(after.commits, before.commits), 1);
    assert_eq!(delta(after.rollbacks, before.rollbacks), 0);
    assert_eq!(delta(after.errors, before.errors), 0);
    assert_eq!(
        delta(after.tpcc_run_transactions, before.tpcc_run_transactions),
        1
    );
    assert_eq!(
        delta(
            after.tpcc_run_one_pc_commits,
            before.tpcc_run_one_pc_commits,
        ),
        1
    );
    assert_eq!(
        delta(
            after.tpcc_run_participant_total,
            before.tpcc_run_participant_total,
        ),
        1
    );
    assert_eq!(
        delta(
            after.tpcc_run_apply_complete,
            before.tpcc_run_apply_complete,
        ),
        1
    );
    assert_eq!(
        delta(
            after.tpcc_run_two_pc_commits,
            before.tpcc_run_two_pc_commits,
        ),
        0
    );
    assert_eq!(delta(after.tpcc_run_cleanups, before.tpcc_run_cleanups), 0);
    assert_eq!(
        delta(after.tpcc_run_undetermined, before.tpcc_run_undetermined),
        0
    );
    assert!(!before.invalid);
    assert!(!after.invalid);
}

#[derive(Debug, Eq, PartialEq)]
struct OwnershipSummary {
    catalog_keys: usize,
    row_keys: usize,
    secondary_index_keys: usize,
    table_bundles: BTreeSet<u64>,
    tables_by_name: BTreeMap<String, (u64, u64)>,
    rows_by_table: BTreeMap<u64, usize>,
    entries_by_index: BTreeMap<u64, usize>,
}

fn scan_and_validate_complete_ownership(
    runtime: &tikv::storage::local_txn::LocalTransactionHandle,
    region_id: u64,
    codec: TableGroupKeyCodec,
    authority: &TableGroup,
) -> OwnershipSummary {
    let members = authority
        .get_active_membership()
        .get_members()
        .iter()
        .map(|member| {
            (
                member.get_table_id(),
                (
                    member.get_partition_id(),
                    member
                        .get_index_ids()
                        .iter()
                        .copied()
                        .collect::<BTreeSet<_>>(),
                ),
            )
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(members.len(), 9);

    let mut transaction = wait_for_begin(runtime, request(region_id, TransactionMode::Optimistic));
    let (mut start_key, end_key) = codec.group_range().unwrap().into_bounds();
    let mut summary = OwnershipSummary {
        catalog_keys: 0,
        row_keys: 0,
        secondary_index_keys: 0,
        table_bundles: BTreeSet::new(),
        tables_by_name: BTreeMap::new(),
        rows_by_table: BTreeMap::new(),
        entries_by_index: BTreeMap::new(),
    };
    let mut root_keys = 0;
    let mut database_keys = 0;
    let mut operation_keys = 0;

    loop {
        let rows = futures::executor::block_on(transaction.scan(ScanRequest {
            start_key: start_key.clone(),
            end_key: end_key.clone(),
            limit: TPCC_GROUP_SCAN_KEYS,
            reverse: false,
        }))
        .unwrap();
        if rows.is_empty() {
            break;
        }
        let row_count = rows.len();
        let last_key = rows.last().unwrap().0.clone();
        for (raw_key, value) in rows {
            let owner = codec.decode_owner(&Key::from_raw(&raw_key)).unwrap();
            match owner.into_kind() {
                KeyOwnerKind::Catalog(CatalogKey::Root) => {
                    root_keys += 1;
                    summary.catalog_keys += 1;
                }
                KeyOwnerKind::Catalog(CatalogKey::Database { .. }) => {
                    database_keys += 1;
                    summary.catalog_keys += 1;
                }
                KeyOwnerKind::Catalog(CatalogKey::TableBundle { table_id }) => {
                    let (partition_id, _) = members.get(&table_id).unwrap();
                    let record: serde_json::Value = serde_json::from_slice(&value).unwrap();
                    assert_eq!(record["table_id"].as_u64(), Some(table_id));
                    assert_eq!(record["partition_id"].as_u64(), Some(*partition_id));
                    let name = record["name"].as_str().unwrap().to_owned();
                    assert!(summary.table_bundles.insert(table_id));
                    assert!(
                        summary
                            .tables_by_name
                            .insert(name, (table_id, *partition_id))
                            .is_none()
                    );
                    summary.catalog_keys += 1;
                }
                KeyOwnerKind::Catalog(CatalogKey::DdlOperation { .. }) => {
                    operation_keys += 1;
                    summary.catalog_keys += 1;
                }
                KeyOwnerKind::Row {
                    table_id,
                    partition_id,
                    ..
                } => {
                    let (expected_partition, _) = members.get(&table_id).unwrap();
                    assert_eq!(partition_id, *expected_partition);
                    *summary.rows_by_table.entry(table_id).or_default() += 1;
                    summary.row_keys += 1;
                }
                KeyOwnerKind::SecondaryIndex {
                    table_id,
                    partition_id,
                    index_id,
                    ..
                } => {
                    let (expected_partition, expected_indexes) = members.get(&table_id).unwrap();
                    assert_eq!(partition_id, *expected_partition);
                    assert!(expected_indexes.contains(&index_id));
                    *summary.entries_by_index.entry(index_id).or_default() += 1;
                    summary.secondary_index_keys += 1;
                }
            }
        }
        if row_count < TPCC_GROUP_SCAN_KEYS {
            break;
        }
        let mut continuation = last_key;
        continuation.push(0);
        start_key = Key::from_raw(&continuation);
    }
    assert_eq!(
        futures::executor::block_on(transaction.commit())
            .unwrap()
            .kind(),
        CommitKind::ReadOnly
    );

    assert_eq!(root_keys, 1);
    assert_eq!(database_keys, 1);
    assert_eq!(operation_keys, 1);
    assert_eq!(summary.table_bundles, members.keys().copied().collect());
    assert_eq!(summary.tables_by_name.len(), TPCC_TABLE_DDL.len());
    assert!(members.keys().all(|table_id| {
        summary
            .rows_by_table
            .get(table_id)
            .is_some_and(|count| *count > 0)
    }));
    assert!(
        members
            .values()
            .all(|(_, indexes)| indexes.iter().all(|index_id| summary
                .entries_by_index
                .get(index_id)
                .is_some_and(|count| *count > 0)))
    );
    summary
}

fn run_raw_malformed_client(address: SocketAddr) {
    let mut connection = TcpStream::connect(address).unwrap();
    connection.write_all(&[1, 0, 0, 1, 0xff]).unwrap();
}

fn assert_malformed_evidence(before: SqlEvidence, after: SqlEvidence) {
    assert_eq!(
        delta(after.accepted_connections, before.accepted_connections),
        1
    );
    assert_eq!(
        delta(after.rejected_connections, before.rejected_connections),
        0
    );
    assert_eq!(
        delta(after.completed_connections, before.completed_connections),
        1
    );
    assert_eq!(
        delta(after.prepared_statements, before.prepared_statements),
        0
    );
    assert_eq!(
        delta(after.prepared_executions, before.prepared_executions),
        0
    );
    assert_eq!(delta(after.point_reads, before.point_reads), 0);
    assert_eq!(delta(after.writes, before.writes), 0);
    assert_eq!(delta(after.commits, before.commits), 0);
    assert_eq!(delta(after.rollbacks, before.rollbacks), 0);
    assert_eq!(delta(after.errors, before.errors), 1);
    assert_eq!(after.active_connections, 0);
}

async fn run_latency_gate(address: SocketAddr) {
    let barrier = Arc::new(tokio::sync::Barrier::new(GATE_F2_LATENCY_CLIENTS));
    let mut clients = tokio::task::JoinSet::new();
    for client_id in 0..GATE_F2_LATENCY_CLIENTS {
        let barrier = Arc::clone(&barrier);
        clients.spawn(async move {
            let mut connection = MySqlConnection::connect_with(&client_options(address, "root"))
                .await
                .unwrap();
            let key = format!("gate-f2-latency-{client_id}").into_bytes();

            // Warm the connection's prepared point-read path before the
            // exactly-16-client sample interval.
            let _: Vec<u8> = sqlx::query_scalar::<_, Vec<u8>>("SELECT v FROM u5_kv WHERE k = ?")
                .bind(COMMITTED_KEY)
                .fetch_one(&mut connection)
                .await
                .unwrap();
            sqlx::query("START TRANSACTION")
                .execute(&mut connection)
                .await
                .unwrap();
            sqlx::query("INSERT INTO u5_kv (k, v) VALUES (?, ?)")
                .bind(&key)
                .bind(COMMITTED_VALUE)
                .execute(&mut connection)
                .await
                .unwrap();

            barrier.wait().await;
            let commit_started = Instant::now();
            sqlx::query("COMMIT")
                .execute(&mut connection)
                .await
                .unwrap();
            let commit = commit_started.elapsed();

            // Separate read latency from concurrent write apply, then retain
            // one read-only U4 transaction while collecting enough samples
            // for a meaningful P99 at exactly 16 clients.
            sqlx::query("START TRANSACTION")
                .execute(&mut connection)
                .await
                .unwrap();
            barrier.wait().await;
            let mut point_reads = Vec::with_capacity(POINT_READ_SAMPLES_PER_CLIENT);
            for _ in 0..POINT_READ_SAMPLES_PER_CLIENT {
                let point_read_started = Instant::now();
                let value = sqlx::query_scalar::<_, Vec<u8>>("SELECT v FROM u5_kv WHERE k = ?")
                    .bind(COMMITTED_KEY)
                    .fetch_one(&mut connection)
                    .await
                    .unwrap();
                point_reads.push(point_read_started.elapsed());
                assert_eq!(value, COMMITTED_VALUE);
            }
            sqlx::query("ROLLBACK")
                .execute(&mut connection)
                .await
                .unwrap();
            connection.close().await.unwrap();
            (point_reads, commit)
        });
    }

    let mut point_reads =
        Vec::with_capacity(GATE_F2_LATENCY_CLIENTS * POINT_READ_SAMPLES_PER_CLIENT);
    let mut commits = Vec::with_capacity(GATE_F2_LATENCY_CLIENTS);
    while let Some(result) = clients.join_next().await {
        let (mut client_point_reads, commit) = result.unwrap();
        point_reads.append(&mut client_point_reads);
        commits.push(commit);
    }
    assert_eq!(
        point_reads.len(),
        GATE_F2_LATENCY_CLIENTS * POINT_READ_SAMPLES_PER_CLIENT
    );
    assert_eq!(commits.len(), GATE_F2_LATENCY_CLIENTS);

    let point_read_p99 = percentile_99(&mut point_reads);
    let commit_p99 = percentile_99(&mut commits);
    println!(
        "Gate F2 direct SQL clients={} point-read-p99={:?} commit-p99={:?}",
        GATE_F2_LATENCY_CLIENTS, point_read_p99, commit_p99
    );
    assert!(
        point_read_p99 < POINT_READ_P99_LIMIT,
        "direct SQL point-read P99 {:?} must be below {:?}",
        point_read_p99,
        POINT_READ_P99_LIMIT
    );
    assert!(
        commit_p99 < COMMIT_P99_LIMIT,
        "direct SQL commit P99 {:?} must be below {:?}",
        commit_p99,
        COMMIT_P99_LIMIT
    );
}

fn percentile_99(samples: &mut [Duration]) -> Duration {
    samples.sort_unstable();
    let rank = samples.len().saturating_mul(99).div_ceil(100);
    samples[rank.saturating_sub(1)]
}

fn client_options(address: SocketAddr, username: &str) -> MySqlConnectOptions {
    client_options_for_database(address, username, Some("u5"))
}

fn client_options_without_database(address: SocketAddr) -> MySqlConnectOptions {
    client_options_for_database(address, "root", None)
}

fn tpcc_client_options(address: SocketAddr) -> MySqlConnectOptions {
    client_options_for_database(address, "root", Some("tpcc"))
}

fn client_options_for_database(
    address: SocketAddr,
    username: &str,
    database: Option<&str>,
) -> MySqlConnectOptions {
    let host = address.ip().to_string();
    let options = MySqlConnectOptions::new()
        .host(&host)
        .port(address.port())
        .username(username)
        .pipes_as_concat(false)
        .no_engine_substitution(false)
        .timezone(None)
        .ssl_mode(MySqlSslMode::Disabled);
    match database {
        Some(database) => options.database(database),
        None => options,
    }
}

async fn run_negative_client_cases(address: SocketAddr, limits: NegativeLimits) {
    let authentication =
        match MySqlConnection::connect_with(&client_options(address, "other")).await {
            Ok(_) => panic!("invalid credentials unexpectedly authenticated"),
            Err(error) => error,
        };
    assert_database_error(authentication, "authentication failed");

    let mut connection = MySqlConnection::connect_with(&client_options(address, "root"))
        .await
        .unwrap();
    let oversized_sql = " ".repeat(limits.sql_bytes + 1);
    let error = sqlx::query(sqlx::AssertSqlSafe(oversized_sql))
        .execute(&mut connection)
        .await
        .unwrap_err();
    assert_database_error(error, "embedded SQL resource limit exceeded");

    let oversized_key = vec![b'k'; limits.key_bytes + 1];
    let error = sqlx::query("SELECT v FROM u5_kv WHERE k = ?")
        .bind(oversized_key)
        .fetch_optional(&mut connection)
        .await
        .unwrap_err();
    assert_database_error(error, "embedded SQL resource limit exceeded");

    let oversized_value = vec![b'v'; limits.value_bytes + 1];
    let error = sqlx::query("INSERT INTO u5_kv (k, v) VALUES (?, ?)")
        .bind(b"oversized-value".as_slice())
        .bind(oversized_value)
        .execute(&mut connection)
        .await
        .unwrap_err();
    assert_database_error(error, "embedded SQL resource limit exceeded");

    let aggregate_key = vec![b'a'; limits.key_bytes];
    let aggregate_value_bytes = limits
        .parameter_bytes
        .checked_sub(aggregate_key.len())
        .unwrap()
        + 1;
    assert!(aggregate_value_bytes <= limits.value_bytes);
    let error = sqlx::query("INSERT INTO u5_kv (k, v) VALUES (?, ?)")
        .bind(aggregate_key)
        .bind(vec![b'b'; aggregate_value_bytes])
        .execute(&mut connection)
        .await
        .unwrap_err();
    assert_database_error(error, "embedded SQL resource limit exceeded");

    let committed = sqlx::query_scalar::<_, Vec<u8>>("SELECT v FROM u5_kv WHERE k = ?")
        .bind(COMMITTED_KEY)
        .fetch_one(&mut connection)
        .await
        .unwrap();
    assert_eq!(committed, COMMITTED_VALUE);
    connection.close().await.unwrap();
}

fn wait_for_completed_connections(
    cluster: &ServerCluster,
    node_id: u16,
    before: SqlEvidence,
    completed: u64,
) -> SqlEvidence {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let evidence = cluster.get_embedded_sql_evidence(node_id).unwrap();
        if evidence.completed_connections == before.completed_connections + completed
            && evidence.active_connections == 0
        {
            return evidence;
        }
        assert!(
            Instant::now() < deadline,
            "embedded SQL connection did not finish"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

fn assert_negative_evidence(before: SqlEvidence, after: SqlEvidence) {
    assert_eq!(
        delta(after.accepted_connections, before.accepted_connections),
        2
    );
    assert_eq!(
        delta(after.rejected_connections, before.rejected_connections),
        0
    );
    assert_eq!(
        delta(after.completed_connections, before.completed_connections),
        2
    );
    assert_eq!(
        delta(after.prepared_statements, before.prepared_statements),
        2
    );
    assert_eq!(
        delta(after.prepared_executions, before.prepared_executions),
        1
    );
    assert_eq!(delta(after.point_reads, before.point_reads), 1);
    assert_eq!(delta(after.writes, before.writes), 0);
    assert_eq!(delta(after.commits, before.commits), 0);
    assert_eq!(delta(after.rollbacks, before.rollbacks), 0);
    assert_eq!(delta(after.errors, before.errors), 5);
    assert_eq!(after.active_connections, 0);
}

fn assert_sql_evidence(before: SqlEvidence, after: SqlEvidence) {
    assert_eq!(
        delta(after.accepted_connections, before.accepted_connections),
        1
    );
    assert_eq!(
        delta(after.rejected_connections, before.rejected_connections),
        0
    );
    assert_eq!(
        delta(after.completed_connections, before.completed_connections),
        1
    );
    assert_eq!(
        delta(after.prepared_statements, before.prepared_statements),
        7
    );
    assert_eq!(
        delta(after.prepared_executions, before.prepared_executions),
        12
    );
    assert_eq!(delta(after.point_reads, before.point_reads), 3);
    assert_eq!(delta(after.writes, before.writes), 2);
    assert_eq!(delta(after.commits, before.commits), 1);
    assert_eq!(delta(after.rollbacks, before.rollbacks), 1);
    assert_eq!(delta(after.errors, before.errors), 2);
    assert_eq!(after.active_connections, 0);
}

fn assert_local_evidence(evidence: LocalEvidence) {
    assert!(evidence.measurement_valid);
    assert_eq!(evidence.transactions_begun, 5);
    assert_eq!(evidence.transactions_committed, 4);
    assert_eq!(evidence.transactions_rolled_back, 1);
    assert_eq!(evidence.one_pc_commits, 1);
    assert_eq!(evidence.participant_total, 1);
    assert_eq!(evidence.two_pc_commits, 0);
    assert_eq!(evidence.non_raft_internal_rpcs, 0);
    assert_eq!(evidence.lease_refills, 0);
    assert_eq!(evidence.errors, 0);
}

fn delta(after: u64, before: u64) -> u64 {
    after.checked_sub(before).expect("evidence is monotonic")
}

#[cfg(target_os = "linux")]
fn assert_no_external_sql_processes() {
    const FORBIDDEN: &[&str] = &["tidb", "tidb-server", "tiproxy"];
    for entry in std::fs::read_dir("/proc").unwrap().flatten() {
        if !entry
            .file_name()
            .to_string_lossy()
            .bytes()
            .all(|byte| byte.is_ascii_digit())
        {
            continue;
        }
        let Ok(name) = std::fs::read_to_string(entry.path().join("comm")) else {
            continue;
        };
        assert!(
            !FORBIDDEN.iter().any(|forbidden| name.trim() == *forbidden),
            "Gate F2 requires no TiDB or TiProxy process"
        );
    }
}

#[cfg(not(target_os = "linux"))]
fn assert_no_external_sql_processes() {}

fn assert_database_error(error: sqlx::Error, expected_message: &str) {
    let sqlx::Error::Database(error) = error else {
        panic!("expected a database error, got {:?}", error);
    };
    assert_eq!(error.message(), expected_message);
    assert!(!error.message().contains("not-retained"));
}

fn assert_mysql_database_error(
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
