// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::BTreeSet,
    net::SocketAddr,
    thread,
    time::{Duration, Instant},
};

use api_version::ApiV2;
use futures::executor::block_on;
use kvproto::{
    kvrpcpb::IsolationLevel,
    metapb::Region,
    table_grouppb::{
        CapacityBudget, CapacityLimitAction, CapacityState, CapacityStatus, PlacementIntent,
        SplitPolicy, SplitPolicyMode, TableGroup, TableGroupIdentity, TableGroupMembership,
        TableGroupOperation, TableGroupOperationKind, TableGroupRegionBinding, TableGroupState,
    },
};
use pd_client::PdClient;
use raftstore::coprocessor::RegionInfoProvider;
use rfstore::store::table_group::RegistryError;
use sqlx::{
    Connection,
    mysql::{MySqlConnectOptions, MySqlConnection, MySqlSslMode},
};
use test_cloud_server::{ServerCluster, alloc_node_id_vec};
use tikv::{
    config::TikvConfig,
    embedded_sql::CatalogLifecycleState,
    storage::{
        local_txn::{
            BeginRequest, CapacityFailure, CatalogTransitionRequest, CommitKind,
            Error as LocalTransactionError, LocalTransaction, LocalTransactionHandle, PinMismatch,
            ScanRequest, TransactionMode,
        },
        table_group_codec::{CatalogKey, KeyOwnerKind, TableGroupKeyCodec},
    },
};
use tikv_util::{
    codec::bytes::encode_bytes,
    config::{ReadableDuration, ReadableSize},
};
use txn_types::Key;

use super::{FailpointGuard, cfg_notify_once};

const WAIT_TIMEOUT: Duration = Duration::from_secs(20);
const KEYSPACE_ID: u32 = 48;
const TABLE_GROUP_ID: u64 = 4_848;
const CATALOG_SCAN_LIMIT: usize = 129;

pub(super) const TPCC_TABLE_DDL: [(&str, usize); 9] = [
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

#[derive(Clone, Copy)]
enum InterruptedAuthority {
    ActiveBase,
    Prepared,
    ActiveTarget,
}

pub(super) fn configure_catalog_failpoints(_: u16, config: &mut TikvConfig) {
    config.raft_store.table_group.enabled = true;
    config.raft_store.table_group.refresh_interval = ReadableDuration::millis(100);
    config.raft_store.table_group.negative_cache_ttl = ReadableDuration::millis(100);
    config.raft_store.table_group.retry_initial_backoff = ReadableDuration::millis(50);
    config.raft_store.table_group.retry_max_backoff = ReadableDuration::millis(100);
    config.raft_store.table_group.capacity_sampling_enabled = true;
    config.raft_store.table_group.capacity_sample_max_age = ReadableDuration::secs(2);
    config.raft_store.table_group.minimum_recovery_throughput = ReadableSize::mb(1);
    config.raft_store.pd_heartbeat_tick_interval = ReadableDuration::secs(1);

    config.storage.local_transaction.enabled = true;
    config.storage.local_transaction.timestamp_lease_windows = 1;
    config.storage.local_transaction.timestamp_lease_count = 32_768;
    config.storage.local_transaction.id_lease_windows = 1;
    config.storage.local_transaction.id_lease_count = 16_384;
    config.storage.local_transaction.max_mutations = 4_096;
    config.storage.local_transaction.drain_timeout = ReadableDuration::millis(200);

    // This matrix restarts one node repeatedly. Keep the tiny integration-test
    // auto-flush threshold from racing node shutdown; each restart explicitly
    // flushes and waits below.
    config.rocksdb.writecf.write_buffer_size = ReadableSize::mb(64);
}

pub(super) fn enable_tpcc_listener(config: &mut TikvConfig, region_id: u64) {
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

fn exact_keyspace_region(cluster: &ServerCluster) -> Region {
    let (raw_start, raw_end) = ApiV2::get_txn_keyspace_range(KEYSPACE_ID);
    let client = cluster.new_client();
    client.try_split_by_pd(&raw_start, 10).unwrap();
    client.try_split_by_pd(&raw_end, 10).unwrap();
    cluster.wait_region_replicated(&raw_start, 1);

    let region = cluster
        .get_pd_client()
        .get_region(&encode_bytes(&raw_start))
        .unwrap();
    assert_eq!(region.get_start_key(), encode_bytes(&raw_start));
    assert_eq!(region.get_end_key(), encode_bytes(&raw_end));
    assert_eq!(region.get_peers().len(), 1);
    region
}

fn table_group(region: &Region, metadata_version: u64, state: TableGroupState) -> TableGroup {
    let mut identity = TableGroupIdentity::default();
    identity.set_keyspace_id(KEYSPACE_ID);
    identity.set_table_group_id(TABLE_GROUP_ID);

    let mut membership = TableGroupMembership::default();
    membership.set_version(1);

    let mut binding = TableGroupRegionBinding::default();
    binding.set_region_id(region.get_id());
    binding.set_region_epoch(region.get_region_epoch().clone());
    binding.set_shard_id(region.get_id());
    binding.set_applied_metadata_version(metadata_version.saturating_sub(1));

    let mut split_policy = SplitPolicy::default();
    split_policy.set_mode(SplitPolicyMode::SplitPolicyModeForbid);

    let mut budget = CapacityBudget::default();
    budget.set_max_data_bytes(1 << 50);
    budget.set_max_write_bytes_per_second(1 << 40);
    budget.set_max_requests_per_second(1 << 30);
    budget.set_max_raft_log_bytes(1 << 50);
    budget.set_max_snapshot_bytes(1 << 50);
    budget.set_max_recovery_seconds(1 << 30);
    budget.set_limit_action(CapacityLimitAction::CapacityLimitActionReject);

    let mut capacity_status = CapacityStatus::default();
    capacity_status.set_state(CapacityState::CapacityStateHealthy);

    let mut placement = PlacementIntent::default();
    placement.set_replica_count(1);

    let mut group = TableGroup::default();
    group.set_identity(identity);
    group.set_metadata_version(metadata_version);
    group.set_status_version(metadata_version);
    group.set_state(state);
    group.set_active_membership(membership);
    group.set_region_binding(binding);
    group.set_split_policy(split_policy);
    group.set_capacity_budget(budget);
    group.set_capacity_status(capacity_status);
    group.set_placement_intent(placement);

    if state == TableGroupState::TableGroupStateCreating {
        let mut operation = TableGroupOperation::default();
        operation.set_token(b"embedded-sql-catalog-failpoints".to_vec());
        operation.set_kind(TableGroupOperationKind::TableGroupOperationKindCreate);
        operation.set_base_metadata_version(metadata_version - 1);
        operation.set_target_metadata_version(metadata_version);
        group.set_pending_operation(operation);
    }
    group
}

fn wait_for_applied_mirror(cluster: &ServerCluster, region_id: u64, metadata_version: u64) {
    let deadline = Instant::now() + WAIT_TIMEOUT;
    loop {
        let applied = cluster.get_nodes().into_iter().all(|node_id| {
            cluster
                .get_region_info_accessor(node_id)
                .find_region_by_id(region_id)
                .is_some_and(|region| {
                    region.region.has_table_group()
                        && region
                            .region
                            .get_table_group()
                            .get_applied_metadata_version()
                            == metadata_version
                })
        });
        if applied {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "Table Group mirror did not reach the expected metadata version"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

pub(super) fn install_active_table_group(cluster: &ServerCluster) -> Region {
    let region = exact_keyspace_region(cluster);
    let pd_client = cluster.get_pd_client();
    pd_client.put_table_group(table_group(
        &region,
        1,
        TableGroupState::TableGroupStateCreating,
    ));
    wait_for_applied_mirror(cluster, region.get_id(), 1);
    pd_client.put_table_group(table_group(
        &region,
        2,
        TableGroupState::TableGroupStateActive,
    ));
    wait_for_applied_mirror(cluster, region.get_id(), 2);
    region
}

fn begin_request(region_id: u64) -> BeginRequest {
    BeginRequest::new(region_id, TransactionMode::Optimistic, IsolationLevel::Si)
}

pub(super) fn wait_for_begin(
    runtime: &LocalTransactionHandle,
    region_id: u64,
) -> Box<dyn LocalTransaction> {
    let deadline = Instant::now() + WAIT_TIMEOUT;
    loop {
        match block_on(runtime.begin(begin_request(region_id))) {
            Ok(transaction) => return transaction,
            Err(
                LocalTransactionError::Registry { .. }
                | LocalTransactionError::RegionUnavailable
                | LocalTransactionError::NotLocalLeader
                | LocalTransactionError::StalePin { .. }
                | LocalTransactionError::Capacity {
                    failure: CapacityFailure::Unknown,
                },
            ) => {}
            Err(error) => panic!("local transaction begin failed permanently: {}", error),
        }
        assert!(
            Instant::now() < deadline,
            "local transaction runtime did not become ready"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

fn identity() -> TableGroupIdentity {
    let mut identity = TableGroupIdentity::default();
    identity.set_keyspace_id(KEYSPACE_ID);
    identity.set_table_group_id(TABLE_GROUP_ID);
    identity
}

pub(super) fn client_options(address: SocketAddr, database: Option<&str>) -> MySqlConnectOptions {
    let host = address.ip().to_string();
    let options = MySqlConnectOptions::new()
        .host(&host)
        .port(address.port())
        .username("root")
        .pipes_as_concat(false)
        .no_engine_substitution(false)
        .timezone(None)
        .ssl_mode(MySqlSslMode::Disabled);
    match database {
        Some(database) => options.database(database),
        None => options,
    }
}

async fn execute_sql(
    address: SocketAddr,
    database: Option<&str>,
    sql: &'static str,
) -> sqlx::Result<()> {
    let mut connection = MySqlConnection::connect_with(&client_options(address, database)).await?;
    sqlx::query(sql).execute(&mut connection).await?;
    Ok(())
}

pub(super) fn client_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn wait_for_catalog_state(cluster: &ServerCluster, node_id: u16, expected: CatalogLifecycleState) {
    let deadline = Instant::now() + WAIT_TIMEOUT;
    loop {
        if cluster
            .get_embedded_sql_tpcc_evidence(node_id)
            .is_some_and(|evidence| evidence.catalog_state == expected)
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "catalog runtime did not reach the expected lifecycle state"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

fn wait_for_completed_ddl(cluster: &ServerCluster, node_id: u16, expected: u64) {
    let deadline = Instant::now() + WAIT_TIMEOUT;
    loop {
        if cluster
            .get_embedded_sql_tpcc_evidence(node_id)
            .is_some_and(|evidence| evidence.ddl_completed == expected)
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "DDL worker did not complete the expected operation"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

fn load_authority(cluster: &ServerCluster) -> TableGroup {
    block_on(cluster.get_pd_client().get_table_group(identity()))
        .unwrap()
        .expect("Table Group authority exists")
}

fn assert_interrupted_authority(
    cluster: &ServerCluster,
    expected_tables: usize,
    boundary: InterruptedAuthority,
) {
    let authority = load_authority(cluster);
    match boundary {
        InterruptedAuthority::ActiveBase => {
            assert_eq!(
                authority.get_state(),
                TableGroupState::TableGroupStateActive
            );
            assert_eq!(
                authority.get_active_membership().get_members().len(),
                expected_tables
            );
            assert!(!authority.has_prepared_membership());
            assert!(!authority.has_pending_operation());
        }
        InterruptedAuthority::Prepared => {
            assert_eq!(
                authority.get_state(),
                TableGroupState::TableGroupStateUpdatingMembership
            );
            assert_eq!(
                authority.get_active_membership().get_members().len(),
                expected_tables
            );
            assert_eq!(
                authority.get_prepared_membership().get_members().len(),
                expected_tables + 1
            );
            assert!(authority.has_pending_operation());
        }
        InterruptedAuthority::ActiveTarget => {
            assert_eq!(
                authority.get_state(),
                TableGroupState::TableGroupStateActive
            );
            assert_eq!(
                authority.get_active_membership().get_members().len(),
                expected_tables + 1
            );
            assert!(!authority.has_prepared_membership());
            assert!(!authority.has_pending_operation());
        }
    }
}

fn assert_catalog_ownership(
    cluster: &ServerCluster,
    runtime: &LocalTransactionHandle,
    region_id: u64,
    codec: TableGroupKeyCodec,
    expected_tables: usize,
    expected_indexes: usize,
) {
    let authority = load_authority(cluster);
    assert_eq!(
        authority.get_state(),
        TableGroupState::TableGroupStateActive
    );
    assert!(!authority.has_prepared_membership());
    assert!(!authority.has_pending_operation());
    assert_eq!(
        authority
            .get_region_binding()
            .get_applied_metadata_version(),
        authority.get_metadata_version()
    );
    let membership = authority.get_active_membership();
    assert_eq!(membership.get_members().len(), expected_tables);
    assert_eq!(
        membership
            .get_members()
            .iter()
            .map(|member| member.get_index_ids().len())
            .sum::<usize>(),
        expected_indexes
    );
    let member_tables = membership
        .get_members()
        .iter()
        .map(|member| member.get_table_id())
        .collect::<BTreeSet<_>>();
    assert_eq!(member_tables.len(), expected_tables);
    assert!(
        membership
            .get_members()
            .iter()
            .all(|member| member.get_partition_id() == 0)
    );

    let mut transaction = wait_for_begin(runtime, region_id);
    let range = codec.catalog_range().unwrap();
    let rows = block_on(transaction.scan(ScanRequest {
        start_key: range.start().clone(),
        end_key: range.end().clone(),
        limit: CATALOG_SCAN_LIMIT,
        reverse: false,
    }))
    .unwrap();
    assert!(rows.len() < CATALOG_SCAN_LIMIT);

    let mut root_keys = 0;
    let mut database_keys = 0;
    let mut operation_keys = 0;
    let mut table_bundles = BTreeSet::new();
    for (raw_key, _) in rows {
        match codec
            .decode_owner(&Key::from_raw(&raw_key))
            .unwrap()
            .into_kind()
        {
            KeyOwnerKind::Catalog(CatalogKey::Root) => root_keys += 1,
            KeyOwnerKind::Catalog(CatalogKey::Database { .. }) => database_keys += 1,
            KeyOwnerKind::Catalog(CatalogKey::TableBundle { table_id }) => {
                assert!(table_bundles.insert(table_id));
            }
            KeyOwnerKind::Catalog(CatalogKey::DdlOperation { .. }) => operation_keys += 1,
            KeyOwnerKind::Row { .. } | KeyOwnerKind::SecondaryIndex { .. } => {
                panic!("catalog range returned a non-catalog owner")
            }
        }
    }
    assert_eq!(root_keys, 1);
    assert_eq!(database_keys, 1);
    assert_eq!(operation_keys, usize::from(expected_tables != 0));
    assert_eq!(table_bundles, member_tables);
    assert_eq!(
        block_on(transaction.commit()).unwrap().kind(),
        CommitKind::ReadOnly
    );
}

fn restart_and_assert(
    cluster: &mut ServerCluster,
    node_id: u16,
    region_id: u64,
    codec: TableGroupKeyCodec,
    expected_tables: usize,
    expected_indexes: usize,
) -> SocketAddr {
    cluster.flush_memtable(region_id).unwrap();
    assert!(cluster.wait_for_memtable_flushed(region_id, WAIT_TIMEOUT));
    cluster.restart_node(node_id, Duration::ZERO, false, |_, _| {});
    let runtime = cluster.get_local_transaction(node_id).unwrap();
    let ready = wait_for_begin(&runtime, region_id);
    block_on(ready.rollback()).unwrap();
    let address = cluster
        .get_embedded_sql_address(node_id)
        .expect("listener becomes ready only after successful recovery");
    let evidence = cluster.get_embedded_sql_tpcc_evidence(node_id).unwrap();
    assert_eq!(evidence.catalog_state, CatalogLifecycleState::Ready);
    assert_eq!(evidence.catalog_recoveries, 1);
    assert_eq!(evidence.catalog_snapshot_swaps, 1);
    assert_eq!(evidence.ddl_active, 0);
    assert_eq!(evidence.ddl_waiting, 0);
    assert!(!evidence.invalid);
    assert_catalog_ownership(
        cluster,
        &runtime,
        region_id,
        codec,
        expected_tables,
        expected_indexes,
    );
    address
}

fn interrupt_and_recover(
    cluster: &mut ServerCluster,
    node_id: u16,
    runtime: &tokio::runtime::Runtime,
    address: SocketAddr,
    region_id: u64,
    codec: TableGroupKeyCodec,
    ddl: &'static str,
    failpoint: &'static str,
    expected_tables_before: usize,
    expected_tables_after: usize,
    expected_indexes_after: usize,
    authority: InterruptedAuthority,
) -> SocketAddr {
    let guard = FailpointGuard::new().cfg(failpoint, "return");
    assert!(
        runtime
            .block_on(execute_sql(address, Some("tpcc"), ddl))
            .is_err()
    );
    wait_for_catalog_state(
        cluster,
        node_id,
        CatalogLifecycleState::NeedsRestartRecovery,
    );
    assert_interrupted_authority(cluster, expected_tables_before, authority);
    drop(guard);
    restart_and_assert(
        cluster,
        node_id,
        region_id,
        codec,
        expected_tables_after,
        expected_indexes_after,
    )
}

fn assert_stale_transition_proof_rejected(
    cluster: &ServerCluster,
    runtime: &LocalTransactionHandle,
    region_id: u64,
) {
    let authority = load_authority(cluster);
    assert_eq!(
        authority.get_state(),
        TableGroupState::TableGroupStateUpdatingMembership
    );
    let operation = authority.get_pending_operation();
    let mut stale_token = operation.get_token().to_vec();
    stale_token[0] ^= 0xff;
    let request = CatalogTransitionRequest::new(
        region_id,
        stale_token,
        operation.get_base_metadata_version(),
        operation.get_target_metadata_version(),
        authority.get_active_membership().get_version(),
        authority.get_prepared_membership().get_version(),
        TransactionMode::Optimistic,
    )
    .unwrap();

    let deadline = Instant::now() + WAIT_TIMEOUT;
    loop {
        match block_on(runtime.begin_catalog_transition(request.clone())) {
            Err(LocalTransactionError::StalePin {
                mismatch: PinMismatch::TransitionOperation,
            }) => return,
            Err(
                LocalTransactionError::Registry {
                    source:
                        RegistryError::NotFound { .. }
                        | RegistryError::NotReady { .. }
                        | RegistryError::CatalogTransitionCapacity { .. },
                }
                | LocalTransactionError::RegionUnavailable
                | LocalTransactionError::NotLocalLeader
                | LocalTransactionError::Capacity { .. },
            ) => {}
            Ok(transaction) => {
                drop(transaction);
                panic!("a stale catalog-transition token was admitted")
            }
            Err(error) => panic!("unexpected stale-proof result: {}", error),
        }
        assert!(
            Instant::now() < deadline,
            "stale transition proof was not evaluated against PREPARED authority"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

fn interrupt_with_stale_proof_and_recover(
    cluster: &mut ServerCluster,
    node_id: u16,
    address: SocketAddr,
    region_id: u64,
    codec: TableGroupKeyCodec,
    ddl: &'static str,
    expected_tables_before: usize,
    expected_tables_after: usize,
    expected_indexes_after: usize,
) -> SocketAddr {
    let boundary = FailpointGuard::new().cfg("embedded_sql_ddl_before_public_submit", "return");
    let (arrived, prepared_pause) = cfg_notify_once("embedded_sql_ddl_after_prepare_response");
    let client =
        thread::spawn(move || client_runtime().block_on(execute_sql(address, Some("tpcc"), ddl)));
    let release = block_on(arrived).unwrap();
    let local_transactions = cluster.get_local_transaction(node_id).unwrap();
    assert_stale_transition_proof_rejected(cluster, &local_transactions, region_id);
    release.send(()).unwrap();
    assert!(client.join().unwrap().is_err());
    drop(prepared_pause);
    drop(boundary);
    wait_for_catalog_state(
        cluster,
        node_id,
        CatalogLifecycleState::NeedsRestartRecovery,
    );
    assert_interrupted_authority(
        cluster,
        expected_tables_before,
        InterruptedAuthority::ActiveTarget,
    );
    restart_and_assert(
        cluster,
        node_id,
        region_id,
        codec,
        expected_tables_after,
        expected_indexes_after,
    )
}

fn callback_loss_and_recover(
    cluster: &mut ServerCluster,
    node_id: u16,
    runtime: &tokio::runtime::Runtime,
    address: SocketAddr,
    region_id: u64,
    codec: TableGroupKeyCodec,
    ddl: &'static str,
) -> SocketAddr {
    let guard = FailpointGuard::new().cfg("applied_cb_return_undetermined_err", "return()");
    assert!(
        runtime
            .block_on(execute_sql(address, Some("tpcc"), ddl))
            .is_err()
    );
    drop(guard);
    wait_for_catalog_state(
        cluster,
        node_id,
        CatalogLifecycleState::NeedsRestartRecovery,
    );
    assert_interrupted_authority(cluster, 0, InterruptedAuthority::Prepared);
    restart_and_assert(cluster, node_id, region_id, codec, 0, 0)
}

fn apply_timeout_and_recover(
    cluster: &mut ServerCluster,
    node_id: u16,
    address: SocketAddr,
    region_id: u64,
    codec: TableGroupKeyCodec,
    ddl: &'static str,
) -> SocketAddr {
    let (apply_arrived, apply_pause) = cfg_notify_once("rfstore_on_handle_apply");
    let (callback_arrived, callback_pause) = cfg_notify_once("raftkv_async_write_finish");
    let client =
        thread::spawn(move || client_runtime().block_on(execute_sql(address, Some("tpcc"), ddl)));
    let apply_release = block_on(apply_arrived).unwrap();
    assert!(client.join().unwrap().is_err());
    apply_release.send(()).unwrap();
    let callback_release = block_on(callback_arrived).unwrap();
    callback_release.send(()).unwrap();
    drop(callback_pause);
    drop(apply_pause);
    wait_for_catalog_state(
        cluster,
        node_id,
        CatalogLifecycleState::NeedsRestartRecovery,
    );
    assert_interrupted_authority(cluster, 0, InterruptedAuthority::Prepared);
    restart_and_assert(cluster, node_id, region_id, codec, 0, 0)
}

fn lose_response_and_recover(
    cluster: &mut ServerCluster,
    node_id: u16,
    runtime: &tokio::runtime::Runtime,
    address: SocketAddr,
    region_id: u64,
    codec: TableGroupKeyCodec,
    ddl: &'static str,
    expected_tables: usize,
    expected_indexes: usize,
) -> SocketAddr {
    let guard = FailpointGuard::new().cfg("embedded_sql_ddl_lose_response", "return");
    assert!(
        runtime
            .block_on(execute_sql(address, Some("tpcc"), ddl))
            .is_err()
    );
    drop(guard);
    wait_for_completed_ddl(cluster, node_id, 1);
    assert_interrupted_authority(
        cluster,
        expected_tables - 1,
        InterruptedAuthority::ActiveTarget,
    );
    restart_and_assert(
        cluster,
        node_id,
        region_id,
        codec,
        expected_tables,
        expected_indexes,
    )
}

fn disconnect_and_recover(
    cluster: &mut ServerCluster,
    node_id: u16,
    address: SocketAddr,
    region_id: u64,
    codec: TableGroupKeyCodec,
    ddl: &'static str,
    expected_tables: usize,
    expected_indexes: usize,
) -> SocketAddr {
    let (arrived, response_pause) = cfg_notify_once("embedded_sql_ddl_before_response_delivery");
    let (disconnect, disconnected) = tokio::sync::oneshot::channel();
    let client = thread::spawn(move || {
        client_runtime().block_on(async move {
            let mut connection =
                MySqlConnection::connect_with(&client_options(address, Some("tpcc")))
                    .await
                    .unwrap();
            tokio::select! {
                result = sqlx::query(ddl).execute(&mut connection) => Some(result),
                _ = disconnected => None,
            }
        })
    });
    let release = block_on(arrived).unwrap();
    disconnect.send(()).unwrap();
    assert!(client.join().unwrap().is_none());
    release.send(()).unwrap();
    drop(response_pause);
    wait_for_completed_ddl(cluster, node_id, 1);
    assert_interrupted_authority(
        cluster,
        expected_tables - 1,
        InterruptedAuthority::ActiveTarget,
    );
    restart_and_assert(
        cluster,
        node_id,
        region_id,
        codec,
        expected_tables,
        expected_indexes,
    )
}

#[test]
fn serial_tpcc_catalog_durable_interruption_matrix_recovers_exactly() {
    let node_ids = alloc_node_id_vec(1);
    let node_id = node_ids[0];
    let mut cluster = ServerCluster::new(node_ids, configure_catalog_failpoints);
    cluster.wait_region_replicated(&[], 1);
    let region = install_active_table_group(&cluster);
    let region_id = region.get_id();
    cluster.restart_node(node_id, Duration::ZERO, false, move |_, config| {
        enable_tpcc_listener(config, region_id);
    });
    let codec = TableGroupKeyCodec::new(KEYSPACE_ID, TABLE_GROUP_ID).unwrap();
    let runtime = client_runtime();
    let mut address = cluster
        .get_embedded_sql_address(node_id)
        .expect("empty-catalog recovery makes the listener ready");

    // Establish the base database catalog used by every table transition.
    runtime
        .block_on(execute_sql(address, None, "CREATE DATABASE tpcc"))
        .unwrap();
    let local_transactions = cluster.get_local_transaction(node_id).unwrap();
    assert_catalog_ownership(&cluster, &local_transactions, region_id, codec, 0, 0);
    drop(local_transactions);

    // Every PREPARED-side interruption must recover by exact rollback.
    for (failpoint, authority) in [
        (
            "embedded_sql_ddl_before_prepare_request",
            InterruptedAuthority::ActiveBase,
        ),
        (
            "embedded_sql_ddl_after_prepare_response",
            InterruptedAuthority::Prepared,
        ),
        (
            "embedded_sql_ddl_before_stage_submit",
            InterruptedAuthority::Prepared,
        ),
        (
            "embedded_sql_ddl_after_stage_apply",
            InterruptedAuthority::Prepared,
        ),
        (
            "embedded_sql_ddl_before_commit_request",
            InterruptedAuthority::Prepared,
        ),
    ] {
        address = interrupt_and_recover(
            &mut cluster,
            node_id,
            &runtime,
            address,
            region_id,
            codec,
            TPCC_TABLE_DDL[0].0,
            failpoint,
            0,
            0,
            0,
            authority,
        );
    }

    // Callback loss and an apply pause beyond the U4 deadline are both
    // process-terminal, then converge through the same PREPARED rollback row.
    address = callback_loss_and_recover(
        &mut cluster,
        node_id,
        &runtime,
        address,
        region_id,
        codec,
        TPCC_TABLE_DDL[0].0,
    );
    address = apply_timeout_and_recover(
        &mut cluster,
        node_id,
        address,
        region_id,
        codec,
        TPCC_TABLE_DDL[0].0,
    );

    // Once PD has committed the target membership, every remaining boundary
    // must recover forward and publish exactly one new table bundle.
    for (table_index, failpoint) in [
        (0, "embedded_sql_ddl_after_commit_response"),
        (1, "embedded_sql_ddl_before_target_ready"),
        (2, "embedded_sql_ddl_after_target_ready"),
    ] {
        let expected_tables = table_index + 1;
        address = interrupt_and_recover(
            &mut cluster,
            node_id,
            &runtime,
            address,
            region_id,
            codec,
            TPCC_TABLE_DDL[table_index].0,
            failpoint,
            table_index,
            expected_tables,
            TPCC_TABLE_DDL[table_index].1,
            InterruptedAuthority::ActiveTarget,
        );
    }

    // Pause on the real PREPARED authority, reject a token-mismatched U4 proof,
    // then continue to an ACTIVE interruption and forward recovery.
    address = interrupt_with_stale_proof_and_recover(
        &mut cluster,
        node_id,
        address,
        region_id,
        codec,
        TPCC_TABLE_DDL[3].0,
        3,
        4,
        TPCC_TABLE_DDL[3].1,
    );

    for (table_index, failpoint) in [
        (4, "embedded_sql_ddl_after_public_apply"),
        (5, "embedded_sql_ddl_before_snapshot_swap"),
        (6, "embedded_sql_ddl_after_snapshot_swap"),
    ] {
        let expected_tables = table_index + 1;
        address = interrupt_and_recover(
            &mut cluster,
            node_id,
            &runtime,
            address,
            region_id,
            codec,
            TPCC_TABLE_DDL[table_index].0,
            failpoint,
            table_index,
            expected_tables,
            TPCC_TABLE_DDL[table_index].1,
            InterruptedAuthority::ActiveTarget,
        );
    }

    // A lost worker response and a real client disconnect happen after the
    // durable transition. Both must remain idempotently PUBLIC after restart.
    address = lose_response_and_recover(
        &mut cluster,
        node_id,
        &runtime,
        address,
        region_id,
        codec,
        TPCC_TABLE_DDL[7].0,
        8,
        TPCC_TABLE_DDL[7].1,
    );
    address = disconnect_and_recover(
        &mut cluster,
        node_id,
        address,
        region_id,
        codec,
        TPCC_TABLE_DDL[8].0,
        9,
        TPCC_TABLE_DDL[8].1,
    );
    assert_ne!(address.port(), 0);
    let local_transactions = cluster.get_local_transaction(node_id).unwrap();
    assert_catalog_ownership(&cluster, &local_transactions, region_id, codec, 9, 4);
    assert_eq!(
        cluster.get_pd_client().table_group_membership_call_counts(),
        (15, 9, 6)
    );
    cluster.stop();
}
