// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use api_version::ApiV2;
use kvproto::kvrpcpb::{ApiVersion, Op};
use protobuf::Message;
use test_cloud_server::{ServerCluster, client::TxnMutations, util::Mutation};
use test_coprocessor::{DagChunkSpliter, DagSelect};
use tidb_query_datatype::{
    FieldTypeAccessor, FieldTypeTp,
    codec::{Datum, table},
    expr::EvalContext,
};
use tikv::storage::{Scanner, mvcc::CloudReader, txn::CloudStoreScanner};
use tikv_kv::SEEK_BOUND;
use txn_types::{Key, LockType, TsSet, WriteType};

use super::{
    i_to_key, i_to_val, single_key_txn_mutations,
    test_remote_coprocessor::{
        DagTest, KEYSPACE_ID, ProductTable, add_txn_prefix, encode_key_range,
    },
};
use crate::alloc_node_id;

#[test]
fn test_backward_cloud_store_scanner_returns_put_commit_ts_below_many_locks() {
    let node_id = alloc_node_id();
    let cluster = ServerCluster::new(vec![node_id], |_, _| {});
    let mut client = cluster.new_client();

    let key_number = 10;
    let raw_key = i_to_key(key_number);
    let expected_value = i_to_val(key_number);
    let keyspace_id = ApiV2::get_u32_keyspace_id_by_key(&raw_key).unwrap_or_default();
    client.split_keyspace(keyspace_id);

    // Write one visible Put, then stack enough newer committed Lock records on
    // the same key to exceed the cursor seek bound from the original bug shape.
    let put_commit_ts = client.put_kv([key_number], i_to_key, i_to_val);
    let lock_count = SEEK_BOUND as usize + 1;
    let mut lock_versions = Vec::with_capacity(lock_count);
    for _ in 0..lock_count {
        let start_ts = client.get_ts();
        let lock_txn = single_key_txn_mutations(&raw_key, &[], Op::Lock);
        client
            .kv_prewrite_with_retry(lock_txn.primary(), None, lock_txn.clone(), start_ts)
            .expect("prewrite lock transaction");
        let commit_ts = client.get_ts();
        client
            .kv_commit(lock_txn, start_ts, commit_ts, false)
            .expect("commit lock transaction");
        lock_versions.push((start_ts, commit_ts));
    }

    let read_ts = client.get_ts().into_inner();
    let region_id = client.get_region_id(&raw_key);
    let engine = cluster.get_kvengine(node_id);
    let snap = engine.get_snap_access(region_id).unwrap();

    // Cloud Engine stores committed Lock records in EXTRA_CF. Verify that the
    // full newer stack exists before asserting that the data scanner ignores it.
    let key = Key::from_raw(&raw_key);
    let mut reader = CloudReader::new(snap.clone(), true);
    for &(start_ts, commit_ts) in &lock_versions {
        assert_eq!(
            reader.get_txn_commit_record(&key, start_ts).unwrap().info(),
            Some((commit_ts, WriteType::Lock))
        );
        assert!(commit_ts > put_commit_ts);
    }

    // A backward data scan must return the visible Put and its commit timestamp,
    // not the timestamp of any newer committed Lock record.
    let mut scanner = CloudStoreScanner::new(
        snap,
        true,
        true,
        TsSet::Empty,
        read_ts,
        None,
        None,
        false,
        true,
    )
    .unwrap();
    let (actual_key, entry) = scanner.next_entry().unwrap().unwrap();
    assert_eq!(actual_key.into_raw().unwrap(), raw_key);
    assert_eq!(entry.value, expected_value);
    assert_eq!(entry.commit_ts, Some(put_commit_ts));
    assert_ne!(
        entry.commit_ts,
        Some(lock_versions.last().unwrap().1),
        "the returned commit ts must not come from the newest Lock record"
    );
    assert!(scanner.next_entry().unwrap().is_none());
}

#[test]
fn test_table_scan_commit_ts_with_committed_lock_requires_write_cf() {
    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);

    let row_mutation = |id: i64, name: &str, count: i64| {
        let key = add_txn_prefix(&table::encode_row_key(
            product.table_info().get_table_id(),
            id,
        ));
        let value = table::encode_row(
            &mut EvalContext::default(),
            vec![
                Datum::I64(id),
                Datum::Bytes(name.as_bytes().to_vec()),
                Datum::I64(count),
            ],
            &[product["id"].id, product["name"].id, product["count"].id],
        )
        .unwrap();
        let mut mutation = Mutation::default();
        mutation.set_op(Op::Put);
        mutation.set_key(key);
        mutation.set_value(value);
        mutation
    };

    let primary = row_mutation(1, "primary", 1);
    let secondary = row_mutation(2, "secondary", 2);
    let primary_key = primary.get_key().to_vec();
    let secondary_key = secondary.get_key().to_vec();
    let start_ts = dag_test.get_ts();
    let prewrite_mutations = TxnMutations::from_normal(vec![primary.clone(), secondary.clone()]);
    dag_test
        .client
        .kv_prewrite_with_retry(
            primary_key.clone().into(),
            None,
            prewrite_mutations,
            start_ts,
        )
        .expect("prewrite primary and secondary rows");

    // Commit only the primary. The transaction is now known to be committed,
    // while the target secondary Put remains in LOCK_CF.
    let commit_ts = dag_test
        .client
        .kv_commit(
            TxnMutations::from_normal(vec![primary]),
            start_ts,
            dag_test.get_ts(),
            false,
        )
        .expect("commit primary row");
    dag_test.client.must_locked_with_properties(
        &secondary_key,
        &primary_key,
        start_ts,
        LockType::Put,
    );

    let read_ts = dag_test.get_ts().into_inner();
    assert!(read_ts >= commit_ts.into_inner());

    let mut commit_ts_column = tipb::ColumnInfo::default();
    commit_ts_column.set_column_id(table::EXTRA_COMMIT_TS_COL_ID);
    commit_ts_column
        .as_mut_accessor()
        .set_tp(FieldTypeTp::LongLong);

    // Use a point range so this TableScan exercises incremental_get_entry.
    let mut select = DagSelect::from(&product);
    select.execs[0]
        .mut_tbl_scan()
        .mut_columns()
        .push(commit_ts_column);
    select.key_ranges = vec![product.get_record_range_one(2)];
    select.output_offsets = Some(vec![0, 1, 2, 3]);
    select.start_ts = Some(read_ts);
    let mut request = select.build();
    for range in request.mut_ranges().iter_mut() {
        encode_key_range(range);
    }
    assert_eq!(request.get_ranges()[0].get_start(), secondary_key);

    let region = dag_test.client.get_region_by_key(&secondary_key);
    let mut request_context = dag_test
        .client
        .new_rpc_ctx(region.id, &secondary_key)
        .unwrap();
    request_context.set_api_version(ApiVersion::V2);
    request_context.set_keyspace_id(KEYSPACE_ID);
    request_context.set_committed_locks(vec![start_ts.into_inner()]);
    let store_id = request_context.get_peer().get_store_id();
    request.set_context(request_context);

    // CloudStore does not consume ReqContext::access_locks. Requiring the
    // commit timestamp therefore treats the secondary Put as a conflict
    // instead of reading through its lock value.
    let response = dag_test
        .client
        .get_kv_client(store_id)
        .coprocessor(&request)
        .unwrap();
    assert!(
        response.has_locked(),
        "expected KeyIsLocked, got {:?}",
        response
    );
    let lock_info = response.get_locked();
    assert_eq!(lock_info.get_key(), secondary_key);
    assert_eq!(lock_info.get_primary_lock(), primary_key);
    assert_eq!(lock_info.get_lock_version(), start_ts.into_inner());

    // Apply the secondary with the transaction's original commit timestamp.
    // A fresh snapshot can now obtain both the row and its commit timestamp
    // from WRITE_CF, even though committed_locks remains populated.
    let secondary_commit_ts = dag_test
        .client
        .kv_commit(
            TxnMutations::from_normal(vec![secondary]),
            start_ts,
            commit_ts,
            false,
        )
        .expect("commit secondary row");
    assert_eq!(secondary_commit_ts, commit_ts);

    let mut cop_response = dag_test
        .client
        .get_kv_client(store_id)
        .coprocessor(&request)
        .expect("send TableScan after the Put reaches WRITE_CF");
    assert!(
        !cop_response.has_locked(),
        "TableScan should succeed after the Put reaches WRITE_CF: {:?}",
        cop_response
    );
    let mut select_response = tipb::SelectResponse::default();
    select_response
        .merge_from_bytes(&cop_response.take_data())
        .unwrap();
    assert!(!select_response.has_error(), "{:?}", select_response);
    let rows = DagChunkSpliter::new(select_response.take_chunks().into(), 4).collect::<Vec<_>>();
    assert_eq!(
        rows,
        vec![vec![
            Datum::I64(2),
            Datum::Bytes(b"secondary".to_vec()),
            Datum::I64(2),
            Datum::I64(commit_ts.into_inner() as i64),
        ]]
    );
}
