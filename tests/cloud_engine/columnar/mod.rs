// Copyright 2024 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

mod copr;
mod fts;
mod vector_index;

use std::{
    cell::Cell,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use api_version::ApiV2;
use bytes::Buf;
use codec::number::NumberEncoder;
use dashmap::DashMap;
use futures::{TryStreamExt, executor::block_on, future::ok};
use http::StatusCode;
use hyper::Body;
use kvengine::{
    ColumnarIndexStats, ColumnarStatusResp, Engine, STORAGE_CLASS_KEY, SnapAccess, WRITE_CF,
    context::{IaCtx, PrepareType, SnapCtx, new_meta_file_cache},
    dfs,
    dfs::{FileType, new_dfs_from_config},
    ia::{
        manager::IaManager,
        types::FileSegmentIdent,
        util::{IaCapacity, IaManagerOptionsBuilder},
    },
    table::{
        columnar,
        columnar::{
            ColumnarMetaCache, filter::TableScanCtx, new_int_handle_column_info,
            new_version_column_info,
        },
        fts::{FtsCache, FtsDeltaCache, FtsPreparedDocCache},
        schema_file::{Schema, SchemaBuf, build_schema_file},
        sstable::{BlockCache, BlockCacheType},
    },
};
use kvenginepb::ChangeSet;
use kvproto::{coprocessor::DelegateResponse, kvrpcpb};
use pd_client::PdClient;
use protobuf::Message;
use rand::Rng;
use schema::schema::{StorageClass, StorageClassSpec};
use test_cloud_server::{
    MajorCompactionTarget, ServerCluster,
    client::{CommitAction, MutateOptions, PrewriteExt, TxnMutations},
    keyspace::CreateKeyspaceOptions,
    must_wait,
    oss::prepare_dfs,
};
use test_pd_client::PdClientExt;
use tidb_query_datatype::{
    Collation, FieldTypeAccessor, FieldTypeFlag, FieldTypeTp,
    codec::{
        row::v2::encoder_for_test::{Column, RowEncoder},
        table::encode_row_key,
    },
    expr::EvalContext,
};
use tikv_util::{
    codec::bytes::encode_bytes,
    config::{AbsoluteOrPercentSize, ReadableDuration, ReadableSize},
    info,
    memory::MemoryLimiter,
};
use tipb::ColumnInfo;

use super::storage_class::keyspace_cache::stored_segments;
use crate::{
    alloc_node_id, destroy_range, request_dump_snapshot_on_store,
    request_dump_snapshot_on_store_with_options,
    transaction::helper::{new_lock_mutation, new_put_mutation, new_shared_lock_mutation},
};

const SEGMENT_SIZE: i64 = 64;
const FREQ_UPDATE_INTERVAL: Duration = Duration::from_secs(1);

/// Helper struct to manage background writer thread lifecycle.
/// Automatically stops the thread when dropped.
struct BackgroundWriter {
    handle: Option<std::thread::JoinHandle<()>>,
    stop: Arc<AtomicBool>,
}

impl BackgroundWriter {
    fn new<F>(task: F) -> Self
    where
        F: FnOnce(Arc<AtomicBool>) + Send + 'static,
    {
        let stop = Arc::new(AtomicBool::new(false));
        let stop_clone = stop.clone();

        let handle = std::thread::spawn(move || {
            task(stop_clone);
        });

        BackgroundWriter {
            handle: Some(handle),
            stop,
        }
    }
}

impl Drop for BackgroundWriter {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

#[test]
fn test_schema_file() {
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.kvengine
            .columnar_table_build_options
            .max_columnar_table_size = 1024;
        conf.kvengine
            .columnar_table_build_options
            .pack_max_row_count = 9;
        conf.kvengine.build_columnar = true;
    });
    let dfs = cluster.get_dfs().unwrap();
    let (keyspace_id, table_ids) = dfs
        .get_runtime()
        .block_on(create_keyspace_and_split_tables(&mut cluster));
    let schemas = build_schemas(vec![table_ids[1], table_ids[3]]);
    let schema_version = 10;
    let schema_file_data = build_schema_file(keyspace_id, schema_version, schemas, 0);
    let schema_file_id = 100;
    let opts = dfs::Options::default().with_type(FileType::Schema);
    dfs.get_runtime()
        .block_on(dfs.create(schema_file_id, schema_file_data.clone().into(), opts))
        .unwrap();
    let status_addr = cluster.status_addr(node_id);

    // A schema must not be dispatched into a different keyspace, including via
    // truncation of an oversized numeric id. Rejections must leave every shard
    // untouched before the legitimate notification below.
    dfs.get_runtime().block_on(async {
        let client = hyper::Client::new();
        // Exercise the real upload handler as well as schema notification.
        // Same-length uploads succeed and leave the cached schema unchanged.
        let conflicting = build_schema_file(
            keyspace_id + 1, schema_version,
            build_schemas(vec![table_ids[1], table_ids[3]]), 0,
        );
        assert_eq!(conflicting.len(), schema_file_data.len());
        // Preserve the checksum and magic while corrupting the format version,
        // which previously reached an assert in SchemaFile::open.
        let mut malformed = schema_file_data.clone();
        let len = malformed.len();
        malformed[len - 6..len - 4].copy_from_slice(&u16::MAX.to_le_bytes());
        for (file_id, data, expected) in [
            (schema_file_id, schema_file_data.clone(), StatusCode::OK),
            (schema_file_id, conflicting, StatusCode::OK),
            (schema_file_id + 10000, malformed, StatusCode::INTERNAL_SERVER_ERROR),
        ] {
            let req = hyper::Request::post(format!(
                "http://{status_addr}/dfs/{file_id}?file_type=schema"
            )).body(Body::from(data)).unwrap();
            assert_eq!(client.request(req).await.unwrap().status(), expected);
        }
        let engine = cluster.get_kvengine(node_id);
        // Valid protobufs with unknown types must also be rejected before
        // caching, for both ordinary columns and the handle column.
        for (offset, invalid_handle) in [(10001, false), (10002, true)] {
            let mut schema = build_columnar_schema_buf(table_ids[1]);
            let inner = Arc::make_mut(&mut schema.inner);
            let column = if invalid_handle {
                &mut inner.handle_column
            } else {
                &mut inner.columns[0]
            };
            column.set_tp(9999);
            let data = build_schema_file(keyspace_id, schema_version, vec![schema.into()], 0);
            let file_id = schema_file_id + offset;
            let req = hyper::Request::post(format!(
                "http://{status_addr}/dfs/{file_id}?file_type=schema"
            )).body(Body::from(data)).unwrap();
            assert_eq!(client.request(req).await.unwrap().status(), StatusCode::INTERNAL_SERVER_ERROR);
            engine.read_local_file(file_id, FileType::Schema, 0, None, true).unwrap_err();
        }
        assert_eq!(engine.read_local_file(schema_file_id, FileType::Schema, 0, None, false).unwrap().as_ref(), schema_file_data.as_slice());
        engine.read_local_file(schema_file_id + 10000, FileType::Schema, 0, None, true).unwrap_err();
        assert_eq!(client.get(format!("http://{status_addr}/status").parse().unwrap()).await.unwrap().status(), StatusCode::OK);
        for requested_keyspace in [
            u64::from(keyspace_id) + 1,
            u64::from(keyspace_id) + (1 << 24),
            u64::from(keyspace_id) + (1 << 32),
            (1 << 24) - 1, // Reserved unknown keyspace; its range would wrap.
            u64::MAX,
        ] {
            let req = hyper::Request::post(format!(
                "http://{status_addr}/schema_file?keyspace_id={requested_keyspace}&file_id={schema_file_id}"
            ))
            .body(Body::empty())
            .unwrap();
            let resp = client.request(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        }
    });
    let engine = cluster.get_kvengine(node_id);
    for id_ver in engine.get_all_shard_id_vers() {
        assert!(
            engine
                .get_shard(id_ver.id)
                .unwrap()
                .get_schema_file()
                .is_none()
        );
    }

    let mut client = cluster.new_client();
    let ctx = Mutex::new(EvalContext::default());
    client.put_kv(
        0..100,
        |i: usize| gen_row_key(keyspace_id, table_ids[1], i),
        |i: usize| gen_row_val(&ctx, i),
    );

    let kvengine = cluster.get_kvengine(node_id);
    let all_ids_vers = kvengine.get_all_shard_id_vers();
    assert_eq!(all_ids_vers.len(), 8);
    must_wait(
        || {
            dfs.get_runtime().block_on(send_schema_file_request(
                &status_addr,
                keyspace_id,
                schema_file_id,
            ));
            let mut shard_with_schema_file_count = 0;
            for &id_ver in &all_ids_vers {
                let shard = kvengine.get_shard(id_ver.id).unwrap();
                if shard.get_schema_file().is_some() {
                    shard_with_schema_file_count += 1;
                }
            }
            shard_with_schema_file_count == 2
        },
        10,
        || "failed to wait schema file".to_string(),
    );

    // test schema_file will be set to None if no longer overlap.
    let new_schemas = build_schemas(vec![table_ids[1]]);
    let new_schema_version = 11;
    let new_schema_file_data = build_schema_file(keyspace_id, new_schema_version, new_schemas, 0);
    let new_schema_file_id = 101;
    dfs.get_runtime()
        .block_on(dfs.create(new_schema_file_id, new_schema_file_data.into(), opts))
        .unwrap();

    must_wait(
        || {
            dfs.get_runtime().block_on(send_schema_file_request(
                &status_addr,
                keyspace_id,
                new_schema_file_id,
            ));
            let mut shard_with_schema_file_ids = vec![];
            for &id_ver in &all_ids_vers {
                let shard = kvengine.get_shard(id_ver.id).unwrap();
                if shard.get_schema_file().is_some() {
                    let schema_file_id = shard.get_schema_file().unwrap().get_file_id();
                    shard_with_schema_file_ids.push(schema_file_id);
                }
            }
            shard_with_schema_file_ids.len() == 1
                && shard_with_schema_file_ids[0] == new_schema_file_id
        },
        5,
        || "failed to wait schema file".to_string(),
    );

    // test schema file will not update if version is older.
    dfs.get_runtime().block_on(send_schema_file_request(
        &status_addr,
        keyspace_id,
        schema_file_id,
    ));
    std::thread::sleep(Duration::from_secs(1));
    must_wait(
        || {
            for &id_ver in &all_ids_vers {
                let shard = kvengine.get_shard(id_ver.id).unwrap();
                if shard.get_schema_file().is_some() {
                    let sf = shard.get_schema_file().unwrap();
                    if sf.is_tombstone() {
                        assert_eq!(sf.get_version(), new_schema_version);
                    } else {
                        assert_eq!(sf.get_file_id(), new_schema_file_id);
                    }
                    let stats = shard.get_stats();
                    if stats.schema_version != new_schema_version {
                        return false;
                    }
                }
            }
            true
        },
        3,
        || "failed to wait schema file".to_string(),
    );

    // test collect columnar status api
    must_wait(
        || {
            let columnar_status = dfs
                .get_runtime()
                .block_on(send_collect_columnar_status_request(
                    &status_addr,
                    keyspace_id,
                    table_ids[1],
                ));
            info!("columnar status: {:#?}", columnar_status);
            columnar_status.total > 0 && columnar_status.ready == columnar_status.total
        },
        5,
        || "columnar status is not ready".to_string(),
    );
}

#[test]
fn test_covert_row_to_columnar_with_ia() {
    let node_id = alloc_node_id();
    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test_covert_row_to_columnar_with_ia");

    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.kvengine
            .columnar_table_build_options
            .max_columnar_table_size = 1024;
        conf.kvengine
            .columnar_table_build_options
            .pack_max_row_count = 9;
        conf.kvengine.build_columnar = true;
        conf.kvengine.read_columnar = true;
        conf.dfs = dfs_config.clone();
        conf.kvengine.ia.segment_size = SEGMENT_SIZE;
        conf.kvengine.ia.freq_update_interval = ReadableDuration(FREQ_UPDATE_INTERVAL);
        conf.kvengine.ia.mem_cap = AbsoluteOrPercentSize::Abs(ReadableSize(1024 * 128));
        conf.kvengine.ia.disk_cap = AbsoluteOrPercentSize::Abs(ReadableSize(1024 * 1024));
    });
    let dfs = cluster.get_dfs().unwrap();
    let (keyspace_id, table_ids) = dfs
        .get_runtime()
        .block_on(create_keyspace_and_split_tables(&mut cluster));
    let table_id = table_ids[1];
    let schemas = build_schemas(vec![table_id]);
    let schema = schemas[0].clone();
    let schema_version = 10;
    let schema_file_data = build_schema_file(keyspace_id, schema_version, schemas, 0);
    let schema_file_id = 100;
    let opts = dfs::Options::default().with_type(FileType::Schema);
    dfs.get_runtime()
        .block_on(dfs.create(schema_file_id, schema_file_data.into(), opts))
        .unwrap();
    let status_addr = cluster.status_addr(node_id);

    let kvengine = cluster.get_kvengine(node_id);
    assert!(kvengine.is_ia_enabled());
    must_wait(
        || {
            dfs.get_runtime().block_on(send_schema_file_request(
                &status_addr,
                keyspace_id,
                schema_file_id,
            ));
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_schema_file().is_some() {
                        return true;
                    }
                }
            }
            false
        },
        10,
        || "failed to build schema file".to_string(),
    );
    let mut client = cluster.new_client();
    let ctx = Mutex::new(EvalContext::default());
    client.put_kv(
        0..100,
        |i: usize| gen_row_key(keyspace_id, table_id, i),
        |i: usize| gen_row_val(&ctx, i),
    );
    client.put_kv(
        100..200,
        |i: usize| gen_row_key(keyspace_id, table_id, i),
        |i: usize| gen_row_val(&ctx, i),
    );
    let mut shard_id = None;
    must_wait(
        || {
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_columnar_table_ids().contains(&table_id) {
                        shard_id = Some(id_ver.id);
                        return true;
                    }
                }
            }
            false
        },
        10,
        || {
            // dump shard info
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    info!(
                        "shard: {:?}, columnar_table_ids: {:?}",
                        id_ver,
                        shard.get_columnar_table_ids()
                    );
                }
            }
            "failed to build columnar file".to_string()
        },
    );
    let shard_id = shard_id.unwrap();
    let shard = kvengine.get_shard(shard_id).unwrap();
    let snap_access = shard.new_snap_access();
    let ts = client.get_ts().into_inner();
    let mut columnar_reader = snap_access
        .new_columnar_mvcc_reader_without_pack_clean_read(
            schema.table_id,
            &schema.columns,
            None,
            ts,
            None,
        )
        .unwrap()
        .unwrap();
    block_on(columnar_reader.set_int_handle_range(0, Some(190))).unwrap();
    let mut block = columnar::Block::new(&schema);
    let read_rows = block_on(columnar_reader.read_block(&mut block, 200)).unwrap();
    assert_eq!(read_rows, 190);
    for i in 0..read_rows {
        let handle = block.get_handle_buf().get_int_handle_value(i);
        assert_eq!(handle, i as i64);
        let columns = block.get_columns();
        assert_eq!(columns[0].get_not_null_value(i).get_i64_le(), i as i64);
        let str_val = gen_str_val(i);
        assert_eq!(columns[1].get_not_null_value(i), &str_val);
    }

    cluster.stop();
    oss.shutdown();
}

#[test]
fn test_sst_and_columnar_with_ia() {
    let node_id = alloc_node_id();
    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test_sst_and_columnar_with_ia");

    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.kvengine
            .columnar_table_build_options
            .max_columnar_table_size = 1024;
        conf.kvengine
            .columnar_table_build_options
            .pack_max_row_count = 9;
        conf.kvengine.build_columnar = true;
        conf.kvengine.read_columnar = true;
        conf.rocksdb.writecf.write_buffer_size = ReadableSize::kb(1);
        conf.rocksdb.writecf.block_size = ReadableSize(512);
        conf.rocksdb.writecf.target_file_size_base = ReadableSize::kb(2);
        conf.coprocessor.region_split_size = ReadableSize::kb(512);
        conf.coprocessor.region_bucket_size = ReadableSize::kb(64);
        conf.storage.block_cache.capacity = Some(ReadableSize::kb(16).into());
        conf.dfs = dfs_config.clone();
        conf.kvengine.ia.segment_size = SEGMENT_SIZE;
        conf.kvengine.ia.freq_update_interval = ReadableDuration(FREQ_UPDATE_INTERVAL);
        conf.kvengine.ia.mem_cap = AbsoluteOrPercentSize::Abs(ReadableSize::kb(64));
        conf.kvengine.ia.disk_cap = AbsoluteOrPercentSize::Abs(ReadableSize::kb(1024));
        conf.kvengine.block_cache_type = BlockCacheType::Quick;
    });
    let dfs = cluster.get_dfs().unwrap();
    let (keyspace_id, table_ids) = dfs
        .get_runtime()
        .block_on(create_keyspace_and_split_tables(&mut cluster));
    let table_id = table_ids[1];
    let mut schema_buf = build_columnar_schema_buf(table_id);
    let sc_spec_ia = StorageClassSpec::from(StorageClass::Ia);
    schema_buf.set_storage_class_spec(sc_spec_ia.clone());
    let schemas: Vec<Schema> = vec![schema_buf.clone().into()];
    let schema = schemas[0].clone();
    let schema_version = 10;
    let schema_file_data = build_schema_file(keyspace_id, schema_version, schemas, 0);
    let schema_file_id = 100;
    let opts = dfs::Options::default().with_type(FileType::Schema);
    dfs.get_runtime()
        .block_on(dfs.create(schema_file_id, schema_file_data.into(), opts))
        .unwrap();
    let status_addr = cluster.status_addr(node_id);

    let kvengine = cluster.get_kvengine(node_id);
    assert!(kvengine.is_ia_enabled());
    must_wait(
        || {
            dfs.get_runtime().block_on(send_schema_file_request(
                &status_addr,
                keyspace_id,
                schema_file_id,
            ));
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_schema_file().is_some()
                        && shard.storage_class_spec_equals(&sc_spec_ia)
                    {
                        return true;
                    }
                }
            }
            false
        },
        10,
        || "failed to build schema file".to_string(),
    );
    let mut client = cluster.new_client();
    let ctx = Mutex::new(EvalContext::default());
    client.put_kv(
        0..100,
        |i: usize| gen_row_key(keyspace_id, table_id, i),
        |i: usize| gen_row_val(&ctx, i),
    );
    client.put_kv(
        100..200,
        |i: usize| gen_row_key(keyspace_id, table_id, i),
        |i: usize| gen_row_val(&ctx, i),
    );
    let mut shard_id = None;
    must_wait(
        || {
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    let stats = shard.get_stats();
                    let snap_version = shard.get_persisted_snap_version();
                    let columnar_snap_version = shard.get_columnar_snap_version();
                    if stats.cfs[0].levels[0].num_tables > 0
                        && snap_version == columnar_snap_version
                    {
                        let (_, sst_ia_file_ids) = shard.get_local_sst_files();
                        assert!(!sst_ia_file_ids.is_empty());
                        shard_id = Some(id_ver.id);
                        return true;
                    }
                }
            }
            false
        },
        10,
        || {
            // dump shard info
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    let snap_version = shard.get_persisted_snap_version();
                    let columnar_snap_version = shard.get_columnar_snap_version();
                    info!(
                        "shard: {:?}, snap_version: {}, columnar_snap_version: {}",
                        id_ver, snap_version, columnar_snap_version
                    );
                }
            }
            "failed to build columnar file".to_string()
        },
    );
    client.verify_data_with_ref_store();
    let shard_id = shard_id.unwrap();
    let shard = kvengine.get_shard(shard_id).unwrap();
    let snap_access = shard.new_snap_access();
    let ts = client.get_ts().into_inner();
    let mut columnar_reader = snap_access
        .new_columnar_mvcc_reader_without_pack_clean_read(
            schema.table_id,
            &schema.columns,
            None,
            ts,
            None,
        )
        .unwrap()
        .unwrap();
    block_on(columnar_reader.set_int_handle_range(0, Some(190))).unwrap();
    let mut block = columnar::Block::new(&schema);
    let read_rows = block_on(columnar_reader.read_block(&mut block, 200)).unwrap();
    assert_eq!(read_rows, 190);
    for i in 0..read_rows {
        let handle = block.get_handle_buf().get_int_handle_value(i);
        assert_eq!(handle, i as i64);
        let columns = block.get_columns();
        assert_eq!(columns[0].get_not_null_value(i).get_i64_le(), i as i64);
        let str_val = gen_str_val(i);
        assert_eq!(columns[1].get_not_null_value(i), &str_val);
    }

    // Change IA files to Local amd remove storage class property
    let mut schema_buf_1 = schema_buf.clone();
    schema_buf_1.set_storage_class(StorageClass::Unspecified);
    let new_schemas: Vec<Schema> = vec![schema_buf_1.into()];
    let new_schema_version = 11;
    let new_schema_file_data = build_schema_file(keyspace_id, new_schema_version, new_schemas, 0);
    let new_schema_file_id = 101;
    dfs.get_runtime()
        .block_on(dfs.create(new_schema_file_id, new_schema_file_data.into(), opts))
        .unwrap();
    must_wait(
        || {
            dfs.get_runtime().block_on(send_schema_file_request(
                &status_addr,
                keyspace_id,
                new_schema_file_id,
            ));
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_schema_file().is_some()
                        && !shard.get_storage_class_spec().is_specified()
                    {
                        assert!(shard.get_property(STORAGE_CLASS_KEY).is_none());
                        let (_, sst_ia_file_ids) = shard.get_local_sst_files();
                        assert!(sst_ia_file_ids.is_empty());
                        return true;
                    }
                }
            }
            false
        },
        10,
        || "failed to reload local file and remove storage class property".to_string(),
    );
    client.verify_data_with_ref_store();

    cluster.stop();
    oss.shutdown();
}

#[test]
fn test_get_snapshot_from_leader_by_status_api() {
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    // prepare dfs
    let (_temp_dir, mut oss, dfs_config) =
        prepare_dfs("test_get_snapshot_from_leader_by_status_api");
    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.kvengine
            .columnar_table_build_options
            .max_columnar_table_size = 1024;
        conf.kvengine
            .columnar_table_build_options
            .pack_max_row_count = 9;
        conf.kvengine.build_columnar = true;
        conf.dfs = dfs_config.clone();
    });
    let dfs = cluster.get_dfs().unwrap();
    let (keyspace_id, table_ids) = dfs
        .get_runtime()
        .block_on(create_keyspace_and_split_tables(&mut cluster));
    let table_id = table_ids[1];
    let schemas = build_schemas(vec![table_id]);
    let schema_version = 10;
    let schema_file_data = build_schema_file(keyspace_id, schema_version, schemas, 0);
    let schema_file_id = 100;
    let opts = dfs::Options::default().with_type(FileType::Schema);
    dfs.get_runtime()
        .block_on(dfs.create(schema_file_id, schema_file_data.into(), opts))
        .unwrap();
    let status_addr = cluster.status_addr(node_id);

    let kvengine = cluster.get_kvengine(node_id);
    must_wait(
        || {
            dfs.get_runtime().block_on(send_schema_file_request(
                &status_addr,
                keyspace_id,
                schema_file_id,
            ));
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_schema_file().is_some() {
                        return true;
                    }
                }
            }
            false
        },
        10,
        || "failed to build schema file".to_string(),
    );
    let master_key = kvengine.get_master_key();
    let mut client = cluster.new_client();
    let eval_ctx = Mutex::new(EvalContext::default());
    client.put_kv(
        0..100,
        |i: usize| gen_row_key(keyspace_id, table_id, i),
        |i: usize| gen_row_val(&eval_ctx, i),
    );
    client.put_kv(
        100..200,
        |i: usize| gen_row_key(keyspace_id, table_id, i),
        |i: usize| gen_row_val(&eval_ctx, i),
    );
    must_wait(
        || {
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_columnar_table_ids().contains(&table_id) {
                        return true;
                    }
                }
            }
            false
        },
        10,
        || "failed to build columnar file".to_string(),
    );

    let pd_client = cluster.get_pd_client();
    let shard = pd_client
        .get_region(&encode_bytes(&gen_row_key(keyspace_id, table_id, 0)))
        .unwrap();
    let shard_ver = shard.region_epoch.as_ref().unwrap().version;

    let store_id = kvengine.get_engine_id();
    let store = pd_client.get_store(store_id).unwrap();
    let start_ts = client.get_ts().into_inner();

    // return region epoch not match in header
    let snapshot_from_remote = dfs.get_runtime().block_on(request_dump_snapshot_on_store(
        &store,
        shard.id,
        shard_ver - 1,
        start_ts,
    ));
    let mut delegate_resp = DelegateResponse::default();
    delegate_resp
        .merge_from_bytes(&snapshot_from_remote)
        .unwrap();
    assert!(delegate_resp.get_region_error().has_epoch_not_match());
    assert!(delegate_resp.get_mem_table_data().is_empty());
    assert!(delegate_resp.get_snapshot().is_empty());

    let snapshot_from_remote = dfs.get_runtime().block_on(request_dump_snapshot_on_store(
        &store, shard.id, shard_ver, start_ts,
    ));
    delegate_resp
        .merge_from_bytes(&snapshot_from_remote)
        .unwrap();
    let schema_files = Arc::new(DashMap::new());
    let snap_ctx = SnapCtx {
        dfs: dfs.clone(),
        master_key,
        block_cache: BlockCache::None,
        vector_index_cache: None,
        columnar_file_cache: None,
        fts_cache: FtsCache::disabled(),
        fts_delta_cache: FtsDeltaCache::disabled(),
        fts_prepared_doc_cache: FtsPreparedDocCache::disabled(),
        schema_files: Some(schema_files.clone()),
        txn_chunk_manager: kvengine.get_txn_chunk_manager(),
        ia_ctx: IaCtx::Disabled(kvengine.transition_limiter()),
        prepare_type: PrepareType::All,
        prepare_on_caller: false,
        read_columnar: true,
        meta_file_cache: new_meta_file_cache(1024 * 1024),
        columnar_meta_cache: ColumnarMetaCache::default(),
        encryption_key_manager: kvengine.get_encryption_key_manager(),
        strict_file_memory_quota: Arc::new(tikv_util::memory::MemoryQuota::new(usize::MAX)),
        strict_file_memory_quota_wait_timeout: std::time::Duration::from_secs(2),
    };
    let mem_limiter = MemoryLimiter::new(u64::MAX, None);
    let snap_access = dfs
        .get_runtime()
        .block_on(SnapAccess::construct_snapshot(
            "test",
            &snap_ctx,
            delegate_resp.get_mem_table_data(),
            delegate_resp.get_snapshot(),
            mem_limiter,
        ))
        .unwrap()
        .0;
    assert!(snap_access.has_schema_file());
    assert!(schema_files.contains_key(&schema_file_id));

    let mut iter = snap_access.new_iterator(WRITE_CF, false, true, Some(start_ts), false);
    iter.rewind().unwrap();
    let mut i = 0;
    while iter.valid() {
        assert_eq!(iter.key(), &gen_row_key(keyspace_id, table_id, i));
        assert_eq!(iter.val().unwrap(), &gen_row_val(&eval_ctx, i));
        iter.next().unwrap();
        i += 1;
    }
    assert_eq!(i, 200);

    let (status, snapshot_from_remote, cache_supported) =
        dfs.get_runtime()
            .block_on(request_dump_snapshot_on_store_with_options(
                &store, shard.id, shard_ver, start_ts, None,
            ));
    assert_eq!(status, StatusCode::OK);
    assert!(cache_supported);
    let mut delegate_resp = DelegateResponse::default();
    delegate_resp
        .merge_from_bytes(&snapshot_from_remote)
        .unwrap();
    assert!(!delegate_resp.has_locked());
    let mut cs = ChangeSet::default();
    cs.merge_from_bytes(delegate_resp.get_snapshot()).unwrap();
    let cached_meta_seq = Cell::new(cs.get_sequence());
    let cached_write_seq = Cell::new(delegate_resp.get_mem_table_sequence());

    let status = Cell::new(StatusCode::OK);
    let mut body = None;
    let mut cache_supported = false;
    must_wait(
        || {
            let (new_status, new_body, new_cache_supported) =
                dfs.get_runtime()
                    .block_on(request_dump_snapshot_on_store_with_options(
                        &store,
                        shard.id,
                        shard_ver,
                        start_ts,
                        Some((cached_meta_seq.get(), cached_write_seq.get())),
                    ));
            status.set(new_status);
            if new_status == StatusCode::NOT_MODIFIED {
                body = Some(new_body);
                cache_supported = new_cache_supported;
                return true;
            }
            if new_status == StatusCode::OK {
                let mut delegate_resp = DelegateResponse::default();
                delegate_resp.merge_from_bytes(&new_body).unwrap();
                let mut cs = ChangeSet::default();
                cs.merge_from_bytes(delegate_resp.get_snapshot()).unwrap();
                cached_meta_seq.set(cs.get_sequence());
                cached_write_seq.set(delegate_resp.get_mem_table_sequence());
            }
            false
        },
        10,
        || {
            format!(
                "failed to wait for snapshot cache hit, last status: {:?}",
                status.get()
            )
        },
    );
    let body = body.unwrap();
    assert!(body.is_empty());
    assert!(cache_supported);

    // write some locks
    let opts = MutateOptions {
        commit_action: CommitAction::NoCommit,
        ..Default::default()
    };
    client
        .try_put_kv(
            0..100,
            |i: usize| gen_row_key(keyspace_id, table_id, i),
            |i: usize| gen_row_val(&eval_ctx, i),
            opts,
        )
        .unwrap();
    // use old start_ts should not return error
    let snapshot_from_remote = dfs.get_runtime().block_on(request_dump_snapshot_on_store(
        &store, shard.id, shard_ver, start_ts,
    ));
    let mut delegate_resp = DelegateResponse::default();
    delegate_resp
        .merge_from_bytes(&snapshot_from_remote)
        .unwrap();
    assert!(!delegate_resp.has_locked());
    // use new start_ts should return lock error
    let snapshot_from_remote = dfs.get_runtime().block_on(request_dump_snapshot_on_store(
        &store,
        shard.id,
        shard_ver,
        client.get_ts().into_inner(),
    ));
    let mut delegate_resp = DelegateResponse::default();
    delegate_resp
        .merge_from_bytes(&snapshot_from_remote)
        .unwrap();
    assert!(delegate_resp.has_locked());

    let (status, snapshot_from_remote, cache_supported) =
        dfs.get_runtime()
            .block_on(request_dump_snapshot_on_store_with_options(
                &store,
                shard.id,
                shard_ver,
                client.get_ts().into_inner(),
                Some((cached_meta_seq.get(), cached_write_seq.get())),
            ));
    assert_eq!(status, StatusCode::OK);
    assert!(cache_supported);
    let mut delegate_resp = DelegateResponse::default();
    delegate_resp
        .merge_from_bytes(&snapshot_from_remote)
        .unwrap();
    assert!(delegate_resp.has_locked());

    cluster.stop();
    oss.shutdown();
}

#[test]
fn test_snapshot_lock_decode_error_rejects_cache_hit_and_payload() {
    let node = alloc_node_id();
    let cluster = ServerCluster::new(vec![node], |_, _| {});
    let key = crate::i_to_key_v1(1);
    cluster.wait_region_replicated(&key, 1);
    let id = cluster.new_client().get_region_id(&key);
    let engine = cluster.get_kvengine(node);
    let shard = engine.get_shard(id).unwrap();
    let mut wb = kvengine::WriteBatch::default();
    wb.reset(id);
    wb.set_sequence(shard.get_write_sequence() + 1);
    wb.put(kvengine::LOCK_CF, &key, b"!", 0, &[], 0);
    engine.write(&mut wb, &[]);

    let snap = shard.new_snap_access();
    let uri = format!(
        "http://{}/kvengine/snapshot/{id}?shard_ver={}&start_ts=300",
        cluster.status_addr(node),
        shard.ver
    );
    let cached = format!(
        "{uri}&meta_seq={}&write_seq={}",
        snap.get_meta_seq(),
        snap.get_write_sequence()
    );
    engine.get_dfs().get_runtime().block_on(async {
        let client = hyper::Client::new();
        for url in [uri, cached] {
            let response = client.get(url.parse().unwrap()).await.unwrap();
            assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        }
    });
}

#[test]
fn test_dump_snapshot_skips_shared_lock_wrapper() {
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let (_temp_dir, mut oss, dfs_config) =
        prepare_dfs("test_dump_snapshot_skips_shared_lock_wrapper");
    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.kvengine
            .columnar_table_build_options
            .max_columnar_table_size = 1024;
        conf.kvengine
            .columnar_table_build_options
            .pack_max_row_count = 9;
        conf.kvengine.build_columnar = true;
        conf.dfs = dfs_config.clone();
    });
    let dfs = cluster.get_dfs().unwrap();
    let (keyspace_id, table_ids) = dfs
        .get_runtime()
        .block_on(create_keyspace_and_split_tables(&mut cluster));

    let primary_table_id = table_ids[0];
    let locked_table_id = table_ids[1];
    let schemas = build_schemas(vec![locked_table_id]);
    let schema_version = 10;
    let schema_file_data = build_schema_file(keyspace_id, schema_version, schemas, 0);
    let schema_file_id = 100;
    let opts = dfs::Options::default().with_type(FileType::Schema);
    dfs.get_runtime()
        .block_on(dfs.create(schema_file_id, schema_file_data.into(), opts))
        .unwrap();
    let status_addr = cluster.status_addr(node_id);

    let kvengine = cluster.get_kvengine(node_id);
    must_wait(
        || {
            dfs.get_runtime().block_on(send_schema_file_request(
                &status_addr,
                keyspace_id,
                schema_file_id,
            ));
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_schema_file().is_some() {
                        return true;
                    }
                }
            }
            false
        },
        10,
        || "failed to build schema file".to_string(),
    );

    let mut client = cluster.new_client();
    let eval_ctx = Mutex::new(EvalContext::default());
    client.put_kv(
        0..100,
        |i: usize| gen_row_key(keyspace_id, locked_table_id, i),
        |i: usize| gen_row_val(&eval_ctx, i),
    );

    must_wait(
        || {
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_columnar_table_ids().contains(&locked_table_id) {
                        return true;
                    }
                }
            }
            false
        },
        10,
        || "failed to build columnar file".to_string(),
    );

    let pd_client = cluster.get_pd_client();
    let shared_key = gen_row_key(keyspace_id, locked_table_id, 10);
    let ordinary_write_key = gen_row_key(keyspace_id, locked_table_id, 20);
    let primary_key = gen_row_key(keyspace_id, primary_table_id, 10);
    // Keep the shared-lock wrapper before the ordinary write lock in lock-CF
    // order so the final dump proves it skips shared wrappers before returning
    // a write lock.
    assert!(shared_key.as_slice() < ordinary_write_key.as_slice());
    let shard = pd_client.get_region(&encode_bytes(&shared_key)).unwrap();
    let shard_ver = shard.region_epoch.as_ref().unwrap().version;
    let store_id = kvengine.get_engine_id();
    let store = pd_client.get_store(store_id).unwrap();

    let start_ts = client.get_ts();
    let for_update_ts = client.get_ts();
    // Build a two-table transaction:
    // - the primary key lives in table_ids[0], outside the dumped shard;
    // - the shared secondary key lives in table_ids[1], inside the dumped shard.
    // The primary is prewritten as a Lock mutation only to model a real
    // shared-lock transaction while keeping dump assertions focused on the
    // shared-lock wrapper in the dumped shard.
    client
        .kv_pessimistic_lock(
            primary_key.clone().into(),
            vec![primary_key.clone().into()],
            start_ts,
            3000,
            for_update_ts,
            None,
        )
        .unwrap();
    client
        .kv_shared_pessimistic_lock(
            primary_key.clone().into(),
            vec![shared_key.clone().into()],
            start_ts,
            3000,
            for_update_ts,
            None,
        )
        .unwrap();

    let snapshot_from_remote = dfs.get_runtime().block_on(request_dump_snapshot_on_store(
        &store,
        shard.id,
        shard_ver,
        client.get_ts().into_inner(),
    ));
    let mut delegate_resp = DelegateResponse::default();
    delegate_resp
        .merge_from_bytes(&snapshot_from_remote)
        .unwrap();
    assert!(
        !delegate_resp.has_locked(),
        "shared pessimistic lock wrappers must not be returned as locked errors: {:?}",
        delegate_resp
    );

    // Shared locks are read-compatible for TiFlash/columnar snapshot reads.
    // The dump snapshot path must not surface a shared-lock wrapper as
    // DelegateResponse.locked.
    let mut txn = client.begin_transaction(Some(start_ts));
    client
        .kv_prewrite_ext(
            primary_key.clone().into(),
            Some(&vec![shared_key.clone().into()]),
            TxnMutations::from_normal(vec![
                new_lock_mutation(primary_key),
                new_shared_lock_mutation(shared_key.clone()),
            ]),
            &mut txn,
            PrewriteExt {
                for_update_ts,
                ..Default::default()
            },
        )
        .unwrap();

    // Prove that the setup really produced a shared-lock wrapper before testing
    // the snapshot dump path. A write-side lock attempt conflicts with the
    // shared holder and returns the wrapper; read-compatible snapshot dumping
    // should still skip the same wrapper below.
    let conflict_start_ts = client.get_ts();
    let conflict_for_update_ts = client.get_ts();
    let (_results, key_errors) = client
        .kv_pessimistic_lock(
            shared_key.clone().into(),
            vec![shared_key.clone().into()],
            conflict_start_ts,
            3000,
            conflict_for_update_ts,
            Some(1),
        )
        .unwrap();
    assert_eq!(
        key_errors.len(),
        1,
        "expected one shared-lock conflict on {:?}, got {:?}",
        shared_key,
        key_errors
    );
    assert!(
        key_errors[0].has_locked(),
        "expected shared-lock conflict on {:?}, got {:?}",
        shared_key,
        key_errors[0]
    );
    let shared_lock = key_errors[0].get_locked();
    assert_eq!(shared_lock.get_lock_type(), kvrpcpb::Op::SharedLock);
    assert_eq!(shared_lock.get_shared_lock_infos().len(), 1);
    assert_eq!(
        shared_lock.get_shared_lock_infos()[0].get_lock_version(),
        start_ts.into_inner()
    );

    let snapshot_from_remote = dfs.get_runtime().block_on(request_dump_snapshot_on_store(
        &store,
        shard.id,
        shard_ver,
        client.get_ts().into_inner(),
    ));
    let mut delegate_resp = DelegateResponse::default();
    delegate_resp
        .merge_from_bytes(&snapshot_from_remote)
        .unwrap();
    assert!(
        !delegate_resp.has_locked(),
        "shared-lock wrappers must not be returned as locked errors: {:?}",
        delegate_resp
    );

    // Add an ordinary write lock in the same dumped table. Because it sorts
    // after shared_key, the snapshot dump must skip the earlier shared-lock
    // wrapper before returning the write lock.
    let ordinary_write_start_ts = client.get_ts();
    let ordinary_write_for_update_ts = client.get_ts();
    client
        .kv_pessimistic_lock(
            ordinary_write_key.clone().into(),
            vec![ordinary_write_key.clone().into()],
            ordinary_write_start_ts,
            3000,
            ordinary_write_for_update_ts,
            None,
        )
        .unwrap();
    let mut txn = client.begin_transaction(Some(ordinary_write_start_ts));
    client
        .kv_prewrite_ext(
            ordinary_write_key.clone().into(),
            None,
            TxnMutations::from_normal(vec![new_put_mutation(
                ordinary_write_key.clone(),
                gen_row_val(&eval_ctx, 20),
            )]),
            &mut txn,
            PrewriteExt {
                for_update_ts: ordinary_write_for_update_ts,
                ..Default::default()
            },
        )
        .unwrap();

    let snapshot_from_remote = dfs.get_runtime().block_on(request_dump_snapshot_on_store(
        &store,
        shard.id,
        shard_ver,
        client.get_ts().into_inner(),
    ));
    let mut delegate_resp = DelegateResponse::default();
    delegate_resp
        .merge_from_bytes(&snapshot_from_remote)
        .unwrap();
    assert!(
        delegate_resp.has_locked(),
        "ordinary write locks must still be returned after skipping shared-lock wrappers: {:?}",
        delegate_resp
    );
    let write_lock = delegate_resp.get_locked();
    assert_eq!(write_lock.get_key(), ordinary_write_key.as_slice());
    assert_eq!(write_lock.get_lock_type(), kvrpcpb::Op::Put);

    cluster.stop();
    oss.shutdown();
}

#[test]
fn test_columnar_rebuild_after_split_at_int_row_successor() {
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.kvengine.build_columnar = true;
        conf.kvengine.read_columnar = true;
    });
    let dfs = cluster.get_dfs().unwrap();
    let (keyspace_id, tables) = dfs
        .get_runtime()
        .block_on(create_keyspace_and_split_tables(&mut cluster));
    let table_id = tables[1];
    let key = |i| gen_row_key(keyspace_id, table_id, i);
    let mut client = cluster.new_client();
    let ctx = Mutex::new(EvalContext::default());
    client.put_kv(1..21, key, |i| gen_row_val(&ctx, i));

    // Compact first so L0 compaction cannot separate the rows before the
    // columnar rebuild tests both bounds against the same SST.
    let engine = cluster.get_kvengine(node_id);
    let parent = client.get_region_id(&key(10));
    cluster.flush_memtable(parent).unwrap();
    assert!(cluster.wait_for_memtable_flushed(parent, Duration::from_secs(10)));
    cluster.request_major_compaction(
        MajorCompactionTarget::Region(parent),
        false,
        Duration::from_secs(30),
    );
    must_wait(
        || engine.get_shard_stat(parent).is_major_compacted(),
        30,
        || format!("major compaction timed out for region {parent}"),
    );
    let parent_ssts = engine.get_shard(parent).unwrap().get_all_sst_files();
    assert_eq!(parent_ssts.len(), 1);

    // Split at TiDB's Key.Next() boundary.
    let mut split = key(10);
    split.push(0);
    client.split(&split);
    cluster.wait_keys_split(&key(10), &key(11));

    // Enable columnar after the split so each shard rebuilds its own rows.
    let schema: Schema = build_columnar_schema_buf(table_id).into();
    let schema_file_id = 100;
    let file = build_schema_file(keyspace_id, 10, vec![schema.clone()], 0);
    let opts = dfs::Options::default().with_type(FileType::Schema);
    dfs.get_runtime()
        .block_on(dfs.create(schema_file_id, file.into(), opts))
        .unwrap();
    let addr = cluster.status_addr(node_id);
    let ts = client.get_ts().into_inner();
    for first in [1, 11] {
        let region = client.get_region_id(&key(first));
        must_wait(
            || {
                dfs.get_runtime().block_on(send_schema_file_request(
                    &addr,
                    keyspace_id,
                    schema_file_id,
                ));
                engine
                    .get_shard(region)
                    .unwrap()
                    .get_columnar_table_ids()
                    .contains(&table_id)
            },
            10,
            || format!("columnar rebuild timed out for region {region}"),
        );
        let snap = engine.get_shard(region).unwrap().new_snap_access();
        assert_eq!(snap.get_all_sst_files(), parent_ssts, "region {region}");

        // Read unbounded to expose any extra rows copied from the other shard.
        let mut reader = snap
            .new_columnar_mvcc_reader_without_pack_clean_read(
                table_id,
                &schema.columns,
                None,
                ts,
                None,
            )
            .unwrap()
            .unwrap();
        block_on(reader.set_unbounded_handle_range()).unwrap();
        let block = block_on(reader.read_all());
        assert_eq!(block.length(), 10, "region {region}");
        for i in 0..block.length() {
            assert_eq!(
                block.get_handle_buf().get_int_handle_value(i),
                (first + i) as i64
            );
        }
    }
}

#[test]
fn test_region_merge_with_columnar() {
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.kvengine
            .columnar_table_build_options
            .max_columnar_table_size = 1024;
        conf.kvengine
            .columnar_table_build_options
            .pack_max_row_count = 9;
        conf.kvengine.build_columnar = true;
        conf.kvengine.read_columnar = true;
    });
    let dfs = cluster.get_dfs().unwrap();
    let (keyspace_id, table_ids) = dfs
        .get_runtime()
        .block_on(create_keyspace_and_split_tables(&mut cluster));
    let table_id = table_ids[1];
    let schemas = build_schemas(vec![table_id]);
    let schema = schemas[0].clone();
    let schema_version = 10;
    let schema_file_data = build_schema_file(keyspace_id, schema_version, schemas, 0);
    let schema_file_id = 100;
    let opts = dfs::Options::default().with_type(FileType::Schema);
    dfs.get_runtime()
        .block_on(dfs.create(schema_file_id, schema_file_data.into(), opts))
        .unwrap();
    let status_addr = cluster.status_addr(node_id);

    let kvengine = cluster.get_kvengine(node_id);
    must_wait(
        || {
            dfs.get_runtime().block_on(send_schema_file_request(
                &status_addr,
                keyspace_id,
                schema_file_id,
            ));
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_schema_file().is_some() {
                        return true;
                    }
                }
            }
            false
        },
        10,
        || "failed to build schema file".to_string(),
    );
    let mut client = cluster.new_client();
    let ctx = Mutex::new(EvalContext::default());
    let pd_client = cluster.get_pd_client();
    let regions_count = pd_client.get_regions_number();
    let split_key = gen_row_key(keyspace_id, table_id, 100);
    client.split(&split_key);
    cluster.wait_pd_region_count(regions_count + 1);

    client.put_kv(
        0..100,
        |i: usize| gen_row_key(keyspace_id, table_id, i),
        |i: usize| gen_row_val(&ctx, i),
    );
    client.put_kv(
        100..200,
        |i: usize| gen_row_key(keyspace_id, table_id, i),
        |i: usize| gen_row_val(&ctx, i),
    );
    must_wait(
        || {
            let all_id_vers = kvengine.get_all_shard_id_vers();
            let mut columnar_count = 0;
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_columnar_table_ids().contains(&table_id) {
                        columnar_count += 1;
                        if columnar_count == 2 {
                            return true;
                        }
                    }
                }
            }
            false
        },
        10,
        || {
            // dump shard info
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    info!(
                        "shard: {:?}, columnar_table_ids: {:?}",
                        id_ver,
                        shard.get_columnar_table_ids()
                    );
                }
            }
            "failed to build columnar file".to_string()
        },
    );
    client.try_merge(&gen_row_key(keyspace_id, table_id, 0), &split_key);
    cluster.wait_pd_region_count(regions_count);

    let shard_id = pd_client
        .get_region(&encode_bytes(&split_key))
        .unwrap()
        .get_id();
    let shard = kvengine.get_shard(shard_id).unwrap();
    let snap_access = shard.new_snap_access();
    let ts = client.get_ts().into_inner();
    let mut columnar_reader = snap_access
        .new_columnar_mvcc_reader_without_pack_clean_read(
            schema.table_id,
            &schema.columns,
            None,
            ts,
            None,
        )
        .unwrap()
        .unwrap();
    block_on(columnar_reader.set_int_handle_range(0, Some(190))).unwrap();
    let mut block = columnar::Block::new(&schema);
    let read_rows = block_on(columnar_reader.read_block(&mut block, 200)).unwrap();
    assert_eq!(read_rows, 190);
    for i in 0..read_rows {
        let handle = block.get_handle_buf().get_int_handle_value(i);
        assert_eq!(handle, i as i64);
        let columns = block.get_columns();
        assert_eq!(columns[0].get_not_null_value(i).get_i64_le(), i as i64);
        let str_val = gen_str_val(i);
        assert_eq!(columns[1].get_not_null_value(i), &str_val);
    }
}

#[test]
fn test_region_merge_with_unconverted_l0() {
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.kvengine
            .columnar_table_build_options
            .max_columnar_table_size = 1024;
        conf.kvengine
            .columnar_table_build_options
            .pack_max_row_count = 9;
        conf.kvengine.build_columnar = true;
        conf.kvengine.read_columnar = true;
    });
    let dfs = cluster.get_dfs().unwrap();
    let (keyspace_id, table_ids) = dfs
        .get_runtime()
        .block_on(create_keyspace_and_split_tables(&mut cluster));
    let table_id = table_ids[1];
    let schemas = build_schemas(vec![table_id]);
    let schema = schemas[0].clone();
    let schema_version = 10;
    let schema_file_data = build_schema_file(keyspace_id, schema_version, schemas, 0);
    let schema_file_id = 100;
    let opts = dfs::Options::default().with_type(FileType::Schema);
    dfs.get_runtime()
        .block_on(dfs.create(schema_file_id, schema_file_data.into(), opts))
        .unwrap();
    let status_addr = cluster.status_addr(node_id);

    let kvengine = cluster.get_kvengine(node_id);
    must_wait(
        || {
            dfs.get_runtime().block_on(send_schema_file_request(
                &status_addr,
                keyspace_id,
                schema_file_id,
            ));
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_schema_file().is_some() {
                        return true;
                    }
                }
            }
            false
        },
        10,
        || "failed to build schema file".to_string(),
    );
    let mut client = cluster.new_client();
    let ctx = Mutex::new(EvalContext::default());
    let pd_client = cluster.get_pd_client();
    let regions_count = pd_client.get_regions_number();
    let split_key = gen_row_key(keyspace_id, table_id, 500);
    client.split(&split_key);
    cluster.wait_pd_region_count(regions_count + 1);

    client.put_kv(
        400..500,
        |i: usize| gen_row_key(keyspace_id, table_id, i),
        |i: usize| gen_row_val(&ctx, i),
    );
    client.put_kv(
        500..600,
        |i: usize| gen_row_key(keyspace_id, table_id, i),
        |i: usize| gen_row_val(&ctx, i),
    );
    must_wait(
        || {
            let all_id_vers = kvengine.get_all_shard_id_vers();
            let mut columnar_count = 0;
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_columnar_table_ids().contains(&table_id) {
                        columnar_count += 1;
                        if columnar_count == 2 {
                            return true;
                        }
                    }
                }
            }
            false
        },
        10,
        || "failed to build columnar file".to_string(),
    );
    // spawn a thread to put_kv in background
    let mut new_client = cluster.new_client();
    let _bg_writer = BackgroundWriter::new(move |stop| {
        let ctx = Mutex::new(EvalContext::default());
        while !stop.load(Ordering::Relaxed) {
            new_client.put_kv(
                0..10,
                |i: usize| gen_row_key(keyspace_id, table_id, i),
                |i: usize| gen_row_val(&ctx, i),
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    });

    let merged = client.try_merge_and_wait(&gen_row_key(keyspace_id, table_id, 0), &split_key, 10);
    assert!(merged, "failed to merge region");

    client.put_kv(
        300..400,
        |i: usize| gen_row_key(keyspace_id, table_id, i),
        |i: usize| gen_row_val(&ctx, i),
    );
    client.put_kv(
        600..700,
        |i: usize| gen_row_key(keyspace_id, table_id, i),
        |i: usize| gen_row_val(&ctx, i),
    );
    cluster.wait_pd_region_count(regions_count);

    let shard_id = pd_client
        .get_region(&encode_bytes(&split_key))
        .unwrap()
        .get_id();
    let shard = kvengine.get_shard(shard_id).unwrap();
    let snap_access = shard.new_snap_access();
    let ts = client.get_ts().into_inner();
    let mut columnar_reader = snap_access
        .new_columnar_mvcc_reader_without_pack_clean_read(
            schema.table_id,
            &schema.columns,
            None,
            ts,
            None,
        )
        .unwrap()
        .unwrap();
    block_on(columnar_reader.set_int_handle_range(400, Some(600))).unwrap();
    let mut block = columnar::Block::new(&schema);
    info!("read block from columnar");
    let read_rows = block_on(columnar_reader.read_block(&mut block, 200)).unwrap();
    info!("read block from columnar done, read_rows: {}", read_rows);
    assert_eq!(read_rows, 200);
    for i in 0..200 {
        let handle = block.get_handle_buf().get_int_handle_value(i);
        assert_eq!(handle, (i + 400) as i64);
        let columns = block.get_columns();
        assert_eq!(
            columns[0].get_not_null_value(i).get_i64_le(),
            (i + 400) as i64
        );
        let str_val = gen_str_val(i + 400);
        assert_eq!(columns[1].get_not_null_value(i), &str_val);
    }
}

#[test]
fn test_region_split_by_max_columnar_tables() {
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.kvengine
            .columnar_table_build_options
            .max_columnar_table_size = 1024;
        conf.kvengine
            .columnar_table_build_options
            .pack_max_row_count = 9;
        conf.kvengine.build_columnar = true;
        conf.kvengine.read_columnar = true;
        conf.kvengine.max_del_range_delay = ReadableDuration(Duration::from_secs(1));
        conf.coprocessor.region_max_keys = Some(10000);
        conf.coprocessor.region_split_keys = Some(10000);
    });
    let dfs = cluster.get_dfs().unwrap();
    let (keyspace_id, table_ids) = dfs
        .get_runtime()
        .block_on(create_keyspace_and_split_tables(&mut cluster));
    let schemas = build_schemas(vec![table_ids[0]]);
    let schema = schemas[0].clone();
    let schema_version = 10;
    let schema_file_data = build_schema_file(keyspace_id, schema_version, schemas, 0);
    let schema_file_id = 100;
    let opts = dfs::Options::default().with_type(FileType::Schema);
    dfs.get_runtime()
        .block_on(dfs.create(schema_file_id, schema_file_data.into(), opts))
        .unwrap();
    let status_addr = cluster.status_addr(node_id);
    let kvengine = cluster.get_kvengine(node_id);
    must_wait(
        || {
            dfs.get_runtime().block_on(send_schema_file_request(
                &status_addr,
                keyspace_id,
                schema_file_id,
            ));
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_schema_file().is_some() {
                        return true;
                    }
                }
            }
            false
        },
        10,
        || "failed to build schema file".to_string(),
    );
    let table_id = schema.table_id;
    let kvengine = cluster.get_kvengine(node_id);
    let mut client = cluster.new_client();
    let ctx = Mutex::new(EvalContext::default());
    client.put_kv(
        0..5000,
        |i: usize| gen_row_key(keyspace_id, table_id, i),
        |i: usize| gen_row_val(&ctx, i),
    );
    let _shard_id = wait_columnar_built(&kvengine, table_id);
    let shards_count = kvengine.get_all_shard_stats().len();

    fail::cfg("max_columnar_tables_threshold", "return(0)").unwrap();
    // Enable estimated entries by table count which is larger than region_max_keys.
    cluster.wait_pd_region_min_count(shards_count + 1);
}

#[test]
fn test_columnar_ia_file() {
    let node_id = alloc_node_id();
    // prepare dfs
    let (temp_dir, mut oss, dfs_config) = prepare_dfs("test_columnar_ia_file");
    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.kvengine
            .columnar_table_build_options
            .max_columnar_table_size = 1024;
        conf.kvengine
            .columnar_table_build_options
            .pack_max_row_count = 9;
        conf.kvengine.build_columnar = true;
        conf.dfs = dfs_config.clone();
    });
    let dfs = cluster.get_dfs().unwrap();
    let runtime = dfs.get_runtime();
    let (keyspace_id, table_ids) = dfs
        .get_runtime()
        .block_on(create_keyspace_and_split_tables(&mut cluster));
    let table_id = table_ids[1];
    let schemas = build_schemas(vec![table_id]);
    let schema = schemas[0].clone();
    let schema_version = 10;
    let schema_file_data = build_schema_file(keyspace_id, schema_version, schemas, 0);
    let schema_file_id = 100;
    let opts = dfs::Options::default().with_type(FileType::Schema);
    runtime
        .block_on(dfs.create(schema_file_id, schema_file_data.into(), opts))
        .unwrap();
    let status_addr = cluster.status_addr(node_id);
    let kvengine = cluster.get_kvengine(node_id);
    must_wait(
        || {
            runtime.block_on(send_schema_file_request(
                &status_addr,
                keyspace_id,
                schema_file_id,
            ));
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_schema_file().is_some() {
                        return true;
                    }
                }
            }
            false
        },
        10,
        || "failed to build schema file".to_string(),
    );
    let master_key = kvengine.get_master_key();
    let mut client = cluster.new_client();
    let eval_ctx = Mutex::new(EvalContext::default());
    let rows_count = 2000 + rand::thread_rng().gen::<usize>() % 3000;
    client.put_kv(
        0..rows_count,
        |i: usize| gen_row_key(keyspace_id, table_id, i),
        |i: usize| gen_row_val(&eval_ctx, i),
    );
    must_wait(
        || {
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_columnar_table_ids().contains(&table_id) {
                        return true;
                    }
                }
            }
            false
        },
        10,
        || "failed to build columnar file".to_string(),
    );

    let pd_client = cluster.get_pd_client();
    let shard = pd_client
        .get_region(&encode_bytes(&gen_row_key(keyspace_id, table_id, 0)))
        .unwrap();

    let store_id = kvengine.get_engine_id();
    let store = pd_client.get_store(store_id).unwrap();
    let start_ts = client.get_ts().into_inner();

    let snapshot_from_remote = dfs.get_runtime().block_on(request_dump_snapshot_on_store(
        &store,
        shard.id,
        shard.region_epoch.as_ref().unwrap().version,
        start_ts,
    ));
    let mut delegate_resp = DelegateResponse::default();
    delegate_resp
        .merge_from_bytes(&snapshot_from_remote)
        .unwrap();
    let schema_files = Arc::new(DashMap::new());
    let local_path = temp_dir.path().join("ia");
    let ia_cap = IaCapacity::MemoryAndDiskCap(0.into(), vec![local_path.clone()], 1000.into());
    let options = IaManagerOptionsBuilder::default()
        .capacity(ia_cap)
        // This test only needs IA-enabled remote reads. Keep the segment target
        // closer to production defaults so memory admission can cover one
        // actual columnar segment even when boundaries are sparse.
        .segment_size(1 << 20)
        .build()
        .unwrap();
    let ia_dfs = new_dfs_from_config(dfs_config);
    let ia_mgr = IaManager::new(
        options,
        ia_dfs.clone(),
        None,
        runtime.handle().clone().into(),
    )
    .unwrap();
    let ia_ctx = IaCtx::Enabled(ia_mgr, Arc::new(vec![local_path]));
    let snap_ctx = SnapCtx {
        dfs: dfs.clone(),
        master_key,
        block_cache: BlockCache::None,
        vector_index_cache: None,
        columnar_file_cache: None,
        fts_cache: FtsCache::disabled(),
        fts_delta_cache: FtsDeltaCache::disabled(),
        fts_prepared_doc_cache: FtsPreparedDocCache::disabled(),
        schema_files: Some(schema_files.clone()),
        txn_chunk_manager: kvengine.get_txn_chunk_manager(),
        ia_ctx,
        prepare_type: PrepareType::All,
        prepare_on_caller: false,
        read_columnar: true,
        meta_file_cache: new_meta_file_cache(1024 * 1024),
        columnar_meta_cache: ColumnarMetaCache::default(),
        encryption_key_manager: kvengine.get_encryption_key_manager(),
        strict_file_memory_quota: Arc::new(tikv_util::memory::MemoryQuota::new(usize::MAX)),
        strict_file_memory_quota_wait_timeout: std::time::Duration::from_secs(2),
    };
    let mem_limiter = MemoryLimiter::new(u64::MAX, None);
    let snap_access = runtime
        .block_on(SnapAccess::construct_snapshot(
            "test",
            &snap_ctx,
            delegate_resp.get_mem_table_data(),
            delegate_resp.get_snapshot(),
            mem_limiter,
        ))
        .unwrap()
        .0;
    assert!(snap_access.has_schema_file());
    assert!(schema_files.contains_key(&schema_file_id));
    let ts = client.get_ts().into_inner();
    let mut columnar_reader = snap_access
        .new_columnar_mvcc_reader_without_pack_clean_read(
            schema.table_id,
            &schema.columns,
            None,
            ts,
            None,
        )
        .unwrap()
        .unwrap();
    block_on(columnar_reader.set_unbounded_handle_range()).unwrap();
    let mut block = columnar::Block::new(&schema);
    let read_rows = block_on(columnar_reader.read_block(&mut block, 5000)).unwrap();
    assert_eq!(read_rows, rows_count);
    for i in 0..read_rows {
        let handle = block.get_handle_buf().get_int_handle_value(i);
        assert_eq!(handle, i as i64);
        let columns = block.get_columns();
        assert_eq!(columns[0].get_not_null_value(i).get_i64_le(), i as i64);
        let str_val = gen_str_val(i);
        assert_eq!(columns[1].get_not_null_value(i), &str_val);
    }

    cluster.stop();
    oss.shutdown();
}

#[test]
fn test_keyspace_ia_columnar_segment_survives_restart() {
    let node = alloc_node_id();
    let (mut cluster, schema, keyspace) = prepare_columnar_cluster_with_ia(node, true);
    let ident = {
        let engine = cluster.get_kvengine(node);
        let mut client = cluster.new_client();
        let ctx = Mutex::new(EvalContext::default());
        client.put_kv(
            0..3000,
            |i: usize| gen_row_key(keyspace, schema.table_id, i),
            |i: usize| gen_row_val(&ctx, i),
        );
        let shard_id = wait_columnar_built(&engine, schema.table_id);
        let mut file = None;
        must_wait(
            || {
                let shard = engine.get_shard(shard_id).unwrap();
                assert_eq!(shard.keyspace_id, keyspace);
                file = shard.get_all_col_files().first().copied();
                file.is_some()
            },
            10,
            || "columnar data file missing".into(),
        );
        let ident = FileSegmentIdent::new(file.unwrap(), 0, 64);
        let IaCtx::Enabled(manager, _) = engine.ia_ctx() else {
            unreachable!()
        };
        let dfs = cluster.get_dfs().unwrap();
        must_wait(
            || {
                manager
                    .notify_data_sizes(&engine.collect_store_usage_stats(), 0, 0)
                    .unwrap();
                dfs.get_runtime()
                    .block_on(manager.get_segment_handle(
                        ident,
                        FileType::Columnar,
                        keyspace,
                        None,
                        false,
                        true,
                    ))
                    .unwrap();
                stored_segments(&cluster, node).get(&ident) == Some(&keyspace)
            },
            20,
            || "columnar segment did not reach the disk queue".into(),
        );
        ident
    };
    cluster.stop_node(node);
    cluster.start_node(node, |_, _| {});
    // Inspect the queue before another read can repopulate the segment.
    must_wait(
        || stored_segments(&cluster, node).get(&ident) == Some(&keyspace),
        20,
        || "restart lost the columnar segment or its keyspace".into(),
    );
    cluster.stop();
}

#[test]
fn test_keyspace_ia_size_counts_columnar_files_once_across_split() {
    let node_id = alloc_node_id();
    let (mut cluster, schema, keyspace_id) = prepare_columnar_cluster_with_ia(node_id, true);
    let kvengine = cluster.get_kvengine(node_id);
    let mut client = cluster.new_client();
    let eval_ctx = Mutex::new(EvalContext::default());
    client.put_kv(
        0..3000,
        |i: usize| gen_row_key(keyspace_id, schema.table_id, i),
        |i: usize| gen_row_val(&eval_ctx, i),
    );
    wait_columnar_built(&kvengine, schema.table_id);

    // Columnar files are always opened as IA files, so the keyspace IA size that
    // sizes its IA cache queue includes them even without row IA data.
    let mut size_before_split = 0;
    must_wait(
        || {
            let stats = kvengine.collect_store_usage_stats();
            // One node, so every shard is active and leader sizes cover all files.
            size_before_split = stats.leader_columnar_size;
            size_before_split > 0
                && stats.ia_data_size_by_keyspace.get(&keyspace_id) == Some(&size_before_split)
        },
        10,
        || "keyspace IA size does not include its columnar files".into(),
    );
    assert_eq!(kvengine.collect_store_usage_stats().ia.data_size, 0);

    // Split inside the table so columnar files crossing the split key are
    // shared by both children.
    client.split(&gen_row_key(keyspace_id, schema.table_id, 1500));

    // The store columnar gauge counts each shared file in every child, so once
    // it exceeds the pre-split size both children have refreshed their stats.
    let mut stats = kvengine.collect_store_usage_stats();
    must_wait(
        || {
            stats = kvengine.collect_store_usage_stats();
            stats.leader_columnar_size > size_before_split
        },
        10,
        || "split children do not share columnar files".into(),
    );
    let keyspace_ia_size = stats.ia_data_size_by_keyspace[&keyspace_id];
    assert!(keyspace_ia_size > 0);
    assert!(
        keyspace_ia_size <= size_before_split,
        "keyspace IA size {} exceeds pre-split size {}",
        keyspace_ia_size,
        size_before_split
    );
    cluster.stop();
}

// Only keyspace isolation reads the per-keyspace IA sizes and file lists, so
// stats skip them with isolation off.
#[test]
fn test_keyspace_ia_files_are_skipped_without_keyspace_queues() {
    let node_id = alloc_node_id();
    let (mut cluster, schema, keyspace_id) = prepare_columnar_cluster(node_id);
    let kvengine = cluster.get_kvengine(node_id);
    let mut client = cluster.new_client();
    let eval_ctx = Mutex::new(EvalContext::default());
    client.put_kv(
        0..3000,
        |i: usize| gen_row_key(keyspace_id, schema.table_id, i),
        |i: usize| gen_row_val(&eval_ctx, i),
    );
    wait_columnar_built(&kvengine, schema.table_id);
    let mut stats = kvengine.collect_store_usage_stats();
    must_wait(
        || {
            stats = kvengine.collect_store_usage_stats();
            stats.leader_columnar_size > 0
        },
        10,
        || "columnar size is not reported".into(),
    );
    assert!(stats.ia_data_size_by_keyspace.is_empty());
    assert!(stats.ia_files_by_keyspace.is_empty());
    cluster.stop();
}

fn prepare_columnar_cluster(node_id: u16) -> (ServerCluster, Schema, u32) {
    prepare_columnar_cluster_with_ia(node_id, false)
}

fn prepare_columnar_cluster_with_ia(
    node_id: u16,
    keyspace_isolation: bool,
) -> (ServerCluster, Schema, u32) {
    let mut cluster = ServerCluster::new(vec![node_id], move |_, conf| {
        conf.kvengine.ia.keyspace_isolation = keyspace_isolation;
        if keyspace_isolation {
            conf.kvengine.ia.mem_cap = AbsoluteOrPercentSize::Abs(ReadableSize(0));
            conf.kvengine.ia.disk_cap = AbsoluteOrPercentSize::Abs(ReadableSize::mb(64));
        }
        conf.kvengine
            .columnar_table_build_options
            .max_columnar_table_size = 1024;
        conf.kvengine
            .columnar_table_build_options
            .pack_max_row_count = 9;
        conf.kvengine.build_columnar = true;
        conf.kvengine.read_columnar = true;
        conf.kvengine.max_del_range_delay = ReadableDuration(Duration::from_secs(1));
    });
    let dfs = cluster.get_dfs().unwrap();
    let (keyspace_id, table_ids) = dfs
        .get_runtime()
        .block_on(create_keyspace_and_split_tables(&mut cluster));
    let table_id = table_ids[1];
    let schemas = build_schemas(vec![table_id]);
    let schema = schemas[0].clone();
    let schema_version = 10;
    let schema_file_data = build_schema_file(keyspace_id, schema_version, schemas, 0);
    let schema_file_id = 100;
    let opts = dfs::Options::default().with_type(FileType::Schema);
    dfs.get_runtime()
        .block_on(dfs.create(schema_file_id, schema_file_data.into(), opts))
        .unwrap();
    let status_addr = cluster.status_addr(node_id);

    let kvengine = cluster.get_kvengine(node_id);
    must_wait(
        || {
            dfs.get_runtime().block_on(send_schema_file_request(
                &status_addr,
                keyspace_id,
                schema_file_id,
            ));
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_schema_file().is_some() {
                        return true;
                    }
                }
            }
            false
        },
        10,
        || "failed to build schema file".to_string(),
    );
    (cluster, schema, keyspace_id)
}

fn wait_columnar_built(kvengine: &Engine, table_id: i64) -> u64 {
    let mut shard_id = None;
    must_wait(
        || {
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_columnar_table_ids().contains(&table_id) {
                        shard_id = Some(id_ver.id);
                        return true;
                    }
                }
            }
            false
        },
        10,
        || "failed to build columnar file".to_string(),
    );
    shard_id.unwrap()
}

#[test]
fn test_columnar_destroy_range() {
    let node_id = alloc_node_id();
    let (cluster, schema, keyspace_id) = prepare_columnar_cluster(node_id);
    let table_id = schema.table_id;
    let kvengine = cluster.get_kvengine(node_id);
    let mut client = cluster.new_client();
    let ctx = Mutex::new(EvalContext::default());
    client.put_kv(
        0..500,
        |i: usize| gen_row_key(keyspace_id, table_id, i),
        |i: usize| gen_row_val(&ctx, i),
    );
    let shard_id = wait_columnar_built(&kvengine, table_id);
    let compact_fp = "kvengine_l0_to_columnar";
    fail::cfg(compact_fp, "return").unwrap();
    tikv_util::defer!(fail::remove(compact_fp));
    client.put_kv(
        500..1000,
        |i: usize| gen_row_key(keyspace_id, table_id, i),
        |i: usize| gen_row_val(&ctx, i),
    );
    must_wait(
        || {
            let shard = kvengine.get_shard(shard_id).unwrap();
            let stats = shard.get_stats();
            stats.unconverted_l0_count > 0
        },
        10,
        || "failed to build columnar file".to_string(),
    );
    let store_id = cluster.get_stores()[0];
    let range_prefix = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    destroy_range(&mut client, store_id, &range_prefix);
    must_wait(
        || {
            let shard = kvengine.get_shard(shard_id).unwrap();
            let stats = shard.get_stats();
            stats.unconverted_l0_count == 0
        },
        10,
        || "failed to clear unconverted l0".to_string(),
    );
}

#[test]
fn test_empty_whole_keyspace_clears_stale_schema_automatic() {
    let node_id = alloc_node_id();
    let cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.raft_store.pd_heartbeat_tick_interval = ReadableDuration::secs(2);
    });
    let mut client = cluster.new_client();
    let keyspace_id = 100;
    let (start, end) = ApiV2::get_txn_keyspace_range(keyspace_id);
    client.split(&start);
    client.split(&end);
    let shard_id = client.get_region_id(&start);
    let engine = cluster.get_kvengine(node_id);
    let dfs = cluster.get_dfs().unwrap();
    let schema_file_id = 100;
    let schema_data = build_schema_file(keyspace_id, 10, build_schemas(vec![1]), 0);
    dfs.get_runtime()
        .block_on(dfs.create(
            schema_file_id,
            schema_data.into(),
            dfs::Options::default().with_type(FileType::Schema),
        ))
        .unwrap();

    // Install stale schema on an empty whole-keyspace shard without deleting data.
    must_wait(
        || engine.get_shard(shard_id).unwrap().get_initial_flushed(),
        10,
        || "whole-keyspace shard did not finish initial flush".to_string(),
    );
    dfs.get_runtime().block_on(send_schema_file_request(
        &cluster.status_addr(node_id),
        keyspace_id,
        schema_file_id,
    ));
    must_wait(
        || {
            engine
                .get_shard(shard_id)
                .unwrap()
                .get_schema_file()
                .is_some()
        },
        1,
        || "stale schema was not installed".to_string(),
    );
    must_wait(
        || {
            let shard = engine.get_shard(shard_id).unwrap();
            shard.is_empty_whole_keyspace_range() && shard.get_schema_file().is_none()
        },
        10,
        || "periodic cleanup did not clear an empty whole keyspace".to_string(),
    );
}

#[test]
fn test_l0_to_columnar_schema_refresh_on_nullable_change() {
    // Ensure this test is not affected by failpoints configured in other cases.
    fail::remove("kvengine_l0_to_columnar");
    fail::remove("max_columnar_tables_threshold");

    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.kvengine
            .columnar_table_build_options
            .max_columnar_table_size = 1024;
        conf.kvengine
            .columnar_table_build_options
            .pack_max_row_count = 9;
        conf.kvengine.build_columnar = true;
        conf.kvengine.read_columnar = true;
        conf.kvengine.max_del_range_delay = ReadableDuration(Duration::from_secs(1));
    });
    let dfs = cluster.get_dfs().unwrap();
    let (keyspace_id, table_ids) = dfs
        .get_runtime()
        .block_on(create_keyspace_and_split_tables(&mut cluster));
    let table_id = table_ids[1];
    let status_addr = cluster.status_addr(node_id);

    // 1) Install a schema file where col2 is NOT NULL.
    let schema_version = 10;
    let schema_file_id = 100;
    let schema_not_null: Schema = build_columnar_schema_buf_with_not_null_col2(table_id).into();
    let schema_file_data = build_schema_file(keyspace_id, schema_version, vec![schema_not_null], 0);
    let opts = dfs::Options::default().with_type(FileType::Schema);
    dfs.get_runtime()
        .block_on(dfs.create(schema_file_id, schema_file_data.into(), opts))
        .unwrap();

    let kvengine = cluster.get_kvengine(node_id);
    must_wait(
        || {
            dfs.get_runtime().block_on(send_schema_file_request(
                &status_addr,
                keyspace_id,
                schema_file_id,
            ));
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_schema_file().is_some() {
                        return true;
                    }
                }
            }
            false
        },
        10,
        || "failed to build schema file".to_string(),
    );

    let mut client = cluster.new_client();
    let ctx = Mutex::new(EvalContext::default());

    // 2) Write rows that match the old schema (col2 is NOT NULL), then wait until
    // columnar is enabled for this table.
    client.put_kv(
        0..500,
        |i: usize| gen_row_key(keyspace_id, table_id, i),
        |i: usize| gen_row_val(&ctx, i),
    );
    let shard_id = wait_columnar_built(&kvengine, table_id);

    // 3) Write rows that set col2 to NULL, simulating a DML that requires the new
    // schema (nullable) while the schema file in kvengine is still stale.
    client.put_kv(
        500..1000,
        |i: usize| gen_row_key(keyspace_id, table_id, i),
        |i: usize| gen_row_val_with_null(&ctx, i),
    );

    // With the stale schema file, L0-to-columnar conversion should fail with
    // SchemaOutOfDate and keep unconverted L0s around.
    must_wait(
        || {
            let shard = kvengine.get_shard(shard_id).unwrap();
            kvengine.refresh_shard_states(&shard);
            shard.get_stats().unconverted_l0_count > 0
        },
        10,
        || "failed to generate unconverted l0".to_string(),
    );
    let shard = kvengine.get_shard(shard_id).unwrap();
    for _ in 0..50 {
        kvengine.refresh_shard_states(&shard);
        std::thread::sleep(Duration::from_millis(100));
        let stats = shard.get_stats();
        assert!(
            stats.unconverted_l0_count > 0,
            "unconverted l0 unexpectedly cleared with stale schema: {:?}",
            stats
        );
    }

    // 4) Refresh schema file (col2 becomes nullable) and verify conversion can make
    //    progress.
    let new_schema_version = 11;
    let new_schema_file_id = 101;
    let schema_nullable: Schema = build_columnar_schema_buf(table_id).into();
    let schema_file_data = build_schema_file(
        keyspace_id,
        new_schema_version,
        vec![schema_nullable.clone()],
        0,
    );
    let opts = dfs::Options::default().with_type(FileType::Schema);
    dfs.get_runtime()
        .block_on(dfs.create(new_schema_file_id, schema_file_data.into(), opts))
        .unwrap();
    must_wait(
        || {
            dfs.get_runtime().block_on(send_schema_file_request(
                &status_addr,
                keyspace_id,
                new_schema_file_id,
            ));
            shard
                .get_schema_file()
                .is_some_and(|sf| sf.get_version() == new_schema_version)
        },
        10,
        || "failed to refresh schema file".to_string(),
    );

    must_wait(
        || {
            kvengine.refresh_shard_states(&shard);
            shard.get_stats().unconverted_l0_count == 0
        },
        10,
        || "failed to convert unconverted l0 after schema refresh".to_string(),
    );

    // 5) Verify NULL is preserved after conversion.
    let snap_access = shard.new_snap_access();
    let ts = client.get_ts().into_inner();
    let mut columnar_reader = snap_access
        .new_columnar_mvcc_reader_without_pack_clean_read(
            table_id,
            &schema_nullable.columns,
            None,
            ts,
            None,
        )
        .unwrap()
        .unwrap();
    block_on(columnar_reader.set_unbounded_handle_range()).unwrap();
    let mut block = columnar::Block::new(&schema_nullable);
    let read_rows = block_on(columnar_reader.read_block(&mut block, usize::MAX)).unwrap();

    let mut found_non_null = false;
    let mut found_null = false;
    for i in 0..read_rows {
        let handle = block.get_handle_buf().get_int_handle_value(i);
        let cols = block.get_columns();
        if handle == 100 {
            let str_val = gen_str_val(handle as usize);
            assert_eq!(cols[1].get_not_null_value(i), &str_val);
            found_non_null = true;
        }
        if handle == 750 {
            assert!(cols[1].is_null(i));
            found_null = true;
        }
        if found_non_null && found_null {
            break;
        }
    }
    assert!(found_non_null, "expected to find non-null row");
    assert!(found_null, "expected to find null row");
}

#[test]
fn test_l0_to_columnar_on_skipped_column_in_row() {
    // Ensure this test is not affected by failpoints configured in other cases.
    fail::remove("kvengine_l0_to_columnar");
    fail::remove("max_columnar_tables_threshold");

    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.kvengine
            .columnar_table_build_options
            .max_columnar_table_size = 1024;
        conf.kvengine
            .columnar_table_build_options
            .pack_max_row_count = 9;
        conf.kvengine.build_columnar = true;
        conf.kvengine.read_columnar = true;
        conf.kvengine.max_del_range_delay = ReadableDuration(Duration::from_secs(1));
    });
    let dfs = cluster.get_dfs().unwrap();
    let (keyspace_id, table_ids) = dfs
        .get_runtime()
        .block_on(create_keyspace_and_split_tables(&mut cluster));
    let table_id = table_ids[1];
    let status_addr = cluster.status_addr(node_id);

    // 1) Install a schema file where col2 is NOT NULL.
    let schema_version = 10;
    let schema_file_id = 100;
    let schema_not_null: Schema = build_columnar_schema_buf_with_not_null_col2(table_id).into();
    let schema_file_data = build_schema_file(keyspace_id, schema_version, vec![schema_not_null], 0);
    let opts = dfs::Options::default().with_type(FileType::Schema);
    dfs.get_runtime()
        .block_on(dfs.create(schema_file_id, schema_file_data.into(), opts))
        .unwrap();

    let kvengine = cluster.get_kvengine(node_id);
    must_wait(
        || {
            dfs.get_runtime().block_on(send_schema_file_request(
                &status_addr,
                keyspace_id,
                schema_file_id,
            ));
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard.get_schema_file().is_some() {
                        return true;
                    }
                }
            }
            false
        },
        10,
        || "failed to build schema file".to_string(),
    );

    let mut client = cluster.new_client();
    let ctx = Mutex::new(EvalContext::default());

    // 2) Write rows that match the old schema (col2 is NOT NULL), then wait until
    // columnar is enabled for this table.
    client.put_kv(
        0..500,
        |i: usize| gen_row_key(keyspace_id, table_id, i),
        |i: usize| gen_row_val(&ctx, i),
    );
    let shard_id = wait_columnar_built(&kvengine, table_id);

    // 3) Write rows that skip col2, simulating data written under an old schema
    // that does not include this column.
    client.put_kv(
        500..1000,
        |i: usize| gen_row_key(keyspace_id, table_id, i),
        |i: usize| gen_row_val_skip_col2(&ctx, i),
    );

    // With the stale schema file, L0-to-columnar conversion should fail with
    // SchemaOutOfDate and keep unconverted L0s around.
    must_wait(
        || {
            let shard = kvengine.get_shard(shard_id).unwrap();
            kvengine.refresh_shard_states(&shard);
            shard.get_stats().unconverted_l0_count > 0
        },
        10,
        || "failed to generate unconverted l0".to_string(),
    );
    let shard = kvengine.get_shard(shard_id).unwrap();
    for _ in 0..50 {
        kvengine.refresh_shard_states(&shard);
        std::thread::sleep(Duration::from_millis(100));
        let stats = shard.get_stats();
        assert!(
            stats.unconverted_l0_count > 0,
            "unconverted l0 unexpectedly cleared with stale schema: {:?}",
            stats
        );
    }

    // 4) Refresh schema file (col2 becomes nullable) and verify conversion can make
    //    progress.
    let new_schema_version = 11;
    let new_schema_file_id = 101;
    let schema_nullable: Schema = build_columnar_schema_buf(table_id).into();
    let schema_file_data = build_schema_file(
        keyspace_id,
        new_schema_version,
        vec![schema_nullable.clone()],
        0,
    );
    let opts = dfs::Options::default().with_type(FileType::Schema);
    dfs.get_runtime()
        .block_on(dfs.create(new_schema_file_id, schema_file_data.into(), opts))
        .unwrap();
    must_wait(
        || {
            dfs.get_runtime().block_on(send_schema_file_request(
                &status_addr,
                keyspace_id,
                new_schema_file_id,
            ));
            shard
                .get_schema_file()
                .is_some_and(|sf| sf.get_version() == new_schema_version)
        },
        10,
        || "failed to refresh schema file".to_string(),
    );

    must_wait(
        || {
            kvengine.refresh_shard_states(&shard);
            shard.get_stats().unconverted_l0_count == 0
        },
        10,
        || "failed to convert unconverted l0 after schema refresh".to_string(),
    );

    // 5) Verify skipped columns are read as NULL after conversion.
    let snap_access = shard.new_snap_access();
    let ts = client.get_ts().into_inner();
    let mut columnar_reader = snap_access
        .new_columnar_mvcc_reader_without_pack_clean_read(
            table_id,
            &schema_nullable.columns,
            None,
            ts,
            None,
        )
        .unwrap()
        .unwrap();
    block_on(columnar_reader.set_unbounded_handle_range()).unwrap();
    let mut block = columnar::Block::new(&schema_nullable);
    let read_rows = block_on(columnar_reader.read_block(&mut block, usize::MAX)).unwrap();

    let mut found_non_null = false;
    let mut found_null = false;
    for i in 0..read_rows {
        let handle = block.get_handle_buf().get_int_handle_value(i);
        let cols = block.get_columns();
        if handle == 100 {
            let str_val = gen_str_val(handle as usize);
            assert_eq!(cols[1].get_not_null_value(i), &str_val);
            found_non_null = true;
        }
        if handle == 750 {
            assert!(cols[1].is_null(i));
            found_null = true;
        }
        if found_non_null && found_null {
            break;
        }
    }
    assert!(found_non_null, "expected to find non-null row");
    assert!(found_null, "expected to find null row");
}

#[test]
fn test_columnar_scan_with_filter() {
    let node_id = alloc_node_id();
    let (cluster, schema, keyspace_id) = prepare_columnar_cluster(node_id);
    let table_id = schema.table_id;
    let kvengine = cluster.get_kvengine(node_id);
    let mut client = cluster.new_client();
    let ctx = Mutex::new(EvalContext::default());
    client.put_kv(
        0..1000,
        |i: usize| gen_row_key(keyspace_id, table_id, i),
        |i: usize| gen_row_val(&ctx, i),
    );
    let shard_id = wait_columnar_built(&kvengine, table_id);
    let shard = kvengine.get_shard(shard_id).unwrap();
    let snap_access = shard.new_snap_access();
    let ts = client.get_ts().into_inner();
    let expr = build_where_expr(&schema.columns, 1, 100);
    let mut table_scan = tipb::Executor::default();
    table_scan
        .mut_tbl_scan()
        .set_columns(schema.columns.clone().into());
    let scan_ctx = TableScanCtx::new(table_scan, vec![expr]);
    let mut columnar_reader = snap_access
        .new_columnar_mvcc_reader_without_pack_clean_read(
            schema.table_id,
            &schema.columns,
            Some(&scan_ctx),
            ts,
            None,
        )
        .unwrap()
        .unwrap();
    block_on(columnar_reader.set_unbounded_handle_range()).unwrap();
    let mut block = columnar::Block::new(&schema);
    let read_rows = block_on(columnar_reader.read_block(&mut block, usize::MAX)).unwrap();
    (100..110).contains(&read_rows);
    for i in 0..read_rows {
        let handle = block.get_handle_buf().get_int_handle_value(i);
        assert_eq!(handle, i as i64);
        let columns = block.get_columns();
        assert_eq!(columns[0].get_not_null_value(i).get_i64_le(), i as i64);
        let str_val = gen_str_val(i);
        assert_eq!(columns[1].get_not_null_value(i), &str_val);
    }
}

#[test]
fn test_columnar_scan_with_commit_ts_filter() {
    let node_id = alloc_node_id();
    let (cluster, schema, keyspace_id) = prepare_columnar_cluster(node_id);
    let kvengine = cluster.get_kvengine(node_id);
    let mut client = cluster.new_client();
    let before_insert_ts = client.get_ts().into_inner();
    let ctx = Mutex::new(EvalContext::default());
    client.put_kv(
        0..1000,
        |i| gen_row_key(keyspace_id, schema.table_id, i),
        |i| gen_row_val(&ctx, i),
    );
    let shard_id = wait_columnar_built(&kvengine, schema.table_id);
    let shard = kvengine.get_shard(shard_id).unwrap();
    let read_ts = client.get_ts().into_inner();

    // Small inputs remain in L0/L1 until compaction is explicitly requested.
    let query = format!("major_compact=true&columnar=true&region_id={}", shard_id);
    let dfs = cluster.get_dfs().unwrap();
    for store in cluster.get_pd_client().get_all_stores(true).unwrap() {
        dfs.get_runtime()
            .block_on(test_cloud_server::util::request_major_compact_on_store(
                &store, &query, false,
            ));
    }

    // Filter on the hidden version column while projecting regular columns.
    let version_columns = vec![schema.version_column.clone()];
    let expr = build_where_expr(
        &version_columns,
        schema.version_column.get_column_id(),
        before_insert_ts as i64,
    );
    let mut table_scan = tipb::Executor::default();
    table_scan
        .mut_tbl_scan()
        .set_columns(version_columns.into());
    let scan_ctx = TableScanCtx::new(table_scan, vec![expr]);

    // Wait for all written data to reach indexed L2 files, then verify that
    // commit_ts pruning skips every pack without feeding rows into MVCC.
    must_wait(
        || {
            let snap = shard.new_snap_access();
            let mut reader = snap
                .new_columnar_mvcc_reader_without_pack_clean_read(
                    schema.table_id,
                    &schema.columns,
                    Some(&scan_ctx),
                    read_ts,
                    None,
                )
                .unwrap()
                .unwrap();
            block_on(reader.set_unbounded_handle_range()).unwrap();
            let mut block = columnar::Block::new(&schema);
            let rows = block_on(reader.read_block(&mut block, usize::MAX)).unwrap();
            let stats = reader.runtime_stats();
            rows == 0
                && stats.rough_check_total_packs > 0
                && stats.rough_check_skipped_packs == stats.rough_check_total_packs
                && stats.mvcc_input_rows == 0
        },
        10,
        || "commit_ts filter did not skip all L2 packs".to_string(),
    );

    // An unfiltered scan of the same table still sees all committed rows.
    let snap = shard.new_snap_access();
    let mut reader = snap
        .new_columnar_mvcc_reader_without_pack_clean_read(
            schema.table_id,
            &schema.columns,
            None,
            read_ts,
            None,
        )
        .unwrap()
        .unwrap();
    block_on(reader.set_unbounded_handle_range()).unwrap();
    let mut block = columnar::Block::new(&schema);
    assert_eq!(
        block_on(reader.read_block(&mut block, usize::MAX)).unwrap(),
        1000
    );

    // Signed negative bounds must not prune unsigned commit timestamps.
    let version_columns = vec![schema.version_column.clone()];
    let mut expr = build_where_expr(&version_columns, schema.version_column.get_column_id(), -1);
    expr.set_sig(tipb::ScalarFuncSig::GtInt);
    let mut table_scan = tipb::Executor::default();
    table_scan
        .mut_tbl_scan()
        .set_columns(version_columns.into());
    let scan_ctx = TableScanCtx::new(table_scan, vec![expr]);
    let mut reader = snap
        .new_columnar_mvcc_reader_without_pack_clean_read(
            schema.table_id,
            &schema.columns,
            Some(&scan_ctx),
            read_ts,
            None,
        )
        .unwrap()
        .unwrap();
    block_on(reader.set_unbounded_handle_range()).unwrap();
    block.reset();
    assert_eq!(
        block_on(reader.read_block(&mut block, usize::MAX)).unwrap(),
        1000
    );
    let stats = reader.runtime_stats();
    assert!(stats.rough_check_total_packs > 0);
    assert_eq!(stats.rough_check_skipped_packs, 0);
}

fn build_where_expr(cols: &[ColumnInfo], col_id: i64, val: i64) -> tipb::Expr {
    let mut col = tipb::Expr::default();
    col.set_tp(tipb::ExprType::ColumnRef);
    let count_offset = test_coprocessor::offset_for_column(cols, col_id);
    col.mut_val().write_i64(count_offset).unwrap();
    col.mut_field_type()
        .as_mut_accessor()
        .set_tp(FieldTypeTp::LongLong);

    let mut value = tipb::Expr::default();
    value.set_tp(tipb::ExprType::Int64);
    let mut buf = Vec::with_capacity(8);
    buf.write_i64(val).unwrap();
    value.set_val(buf);
    value
        .mut_field_type()
        .as_mut_accessor()
        .set_tp(FieldTypeTp::LongLong);

    let mut cond = tipb::Expr::default();
    cond.set_tp(tipb::ExprType::ScalarFunc);
    cond.set_sig(tipb::ScalarFuncSig::LtInt);
    cond.mut_field_type()
        .as_mut_accessor()
        .set_tp(FieldTypeTp::LongLong);
    cond.mut_children().push(col);
    cond.mut_children().push(value);
    cond
}

pub(crate) fn gen_row_key(keyspace_id: u32, table_id: i64, i: usize) -> Vec<u8> {
    let mut key = ApiV2::get_txn_keyspace_prefix(keyspace_id);
    let table_key = encode_row_key(table_id, i as i64);
    key.extend_from_slice(&table_key);
    key
}

pub(crate) fn gen_row_val(ctx: &Mutex<EvalContext>, i: usize) -> Vec<u8> {
    let mut row_val = vec![];
    let str_val = gen_str_val(i);
    let cols = vec![
        Column::new(1, Some(i as i64)),
        Column::new(2, Some(str_val)),
    ];
    let mut guard = ctx.lock().unwrap();
    row_val.write_row(&mut guard, cols).unwrap();
    row_val
}

pub(crate) fn gen_row_val_with_null(ctx: &Mutex<EvalContext>, i: usize) -> Vec<u8> {
    let mut row_val = vec![];
    let cols = vec![
        Column::new(1, Some(i as i64)),
        Column::new(2, None::<Vec<u8>>),
    ];
    let mut guard = ctx.lock().unwrap();
    row_val.write_row(&mut guard, cols).unwrap();
    row_val
}

pub(crate) fn gen_row_val_skip_col2(ctx: &Mutex<EvalContext>, i: usize) -> Vec<u8> {
    let mut row_val = vec![];
    let cols = vec![Column::new(1, Some(i as i64))];
    let mut guard = ctx.lock().unwrap();
    row_val.write_row(&mut guard, cols).unwrap();
    row_val
}

pub(crate) fn gen_str_val(i: usize) -> Vec<u8> {
    let repeat = 1 + i % 16;
    format!("abc_{}", i).repeat(repeat).into_bytes()
}

fn build_schemas(table_ids: Vec<i64>) -> Vec<Schema> {
    let mut schemas = vec![];
    for &columnar_table_id in &table_ids {
        let schema = build_columnar_schema_buf(columnar_table_id).into();
        schemas.push(schema);
    }
    schemas
}

fn build_columnar_schema_buf(table_id: i64) -> SchemaBuf {
    let mut c1 = ColumnInfo::new();
    c1.set_column_id(1);
    c1.set_tp(FieldTypeTp::LongLong.to_u8().unwrap() as i32);
    let mut c2 = ColumnInfo::new();
    c2.set_column_id(2);
    c2.set_tp(FieldTypeTp::VarChar.to_u8().unwrap() as i32);
    c2.set_column_len(255);
    c2.set_collation(Collation::Utf8Mb4Bin as i32);
    SchemaBuf::new(
        table_id,
        new_int_handle_column_info(),
        new_version_column_info(),
        vec![c1, c2],
        vec![],
        0,
        vec![],
        vec![],
        StorageClassSpec::default(),
        None,
    )
}

fn build_columnar_schema_buf_with_not_null_col2(table_id: i64) -> SchemaBuf {
    let mut c1 = ColumnInfo::new();
    c1.set_column_id(1);
    c1.set_tp(FieldTypeTp::LongLong.to_u8().unwrap() as i32);
    let mut c2 = ColumnInfo::new();
    c2.set_column_id(2);
    c2.set_tp(FieldTypeTp::VarChar.to_u8().unwrap() as i32);
    c2.set_column_len(255);
    c2.set_collation(Collation::Utf8Mb4Bin as i32);
    c2.set_flag(FieldTypeFlag::NOT_NULL.bits() as i32);
    SchemaBuf::new(
        table_id,
        new_int_handle_column_info(),
        new_version_column_info(),
        vec![c1, c2],
        vec![],
        0,
        vec![],
        vec![],
        StorageClassSpec::default(),
        None,
    )
}

async fn send_schema_file_request(status_addr: &str, keyspace_id: u32, schema_file_id: u64) {
    let request = hyper::http::Request::builder()
        .method(http::method::Method::POST)
        .uri(format!(
            "http://{}/schema_file?keyspace_id={}&file_id={}",
            status_addr, keyspace_id, schema_file_id
        ))
        .body(Body::empty())
        .unwrap();
    let http_client = hyper::client::Client::new();
    let resp = http_client.request(request).await.unwrap();
    assert!(resp.status().is_success());
}

async fn send_collect_columnar_status_request(
    status_addr: &str,
    keyspace_id: u32,
    table_id: i64,
) -> ColumnarStatusResp {
    let request = hyper::http::Request::builder()
        .method(http::method::Method::GET)
        .uri(format!(
            "http://{}/kvengine/columnar_status?keyspace_id={}&table_id={}",
            status_addr, keyspace_id, table_id
        ))
        .body(Body::empty())
        .unwrap();
    let http_client = hyper::client::Client::new();
    let resp = http_client.request(request).await.unwrap();
    assert!(resp.status().is_success());
    let mut body = vec![];
    resp.into_body()
        .try_for_each(|bytes| {
            body.extend(bytes);
            ok(())
        })
        .await
        .unwrap();
    let columnar_status: ColumnarStatusResp = serde_json::from_slice(&body).unwrap();
    columnar_status
}

async fn send_collect_columnar_index_stats_request(
    status_addr: &str,
    keyspace_id: u32,
) -> Vec<ColumnarIndexStats> {
    let request = hyper::http::Request::builder()
        .method(http::method::Method::GET)
        .uri(format!(
            "http://{}/kvengine/columnar_index_stats?keyspace_id={}",
            status_addr, keyspace_id,
        ))
        .body(Body::empty())
        .unwrap();
    let http_client = hyper::client::Client::new();
    let resp = http_client.request(request).await.unwrap();
    assert!(resp.status().is_success());
    let mut body = vec![];
    resp.into_body()
        .try_for_each(|bytes| {
            body.extend(bytes);
            ok(())
        })
        .await
        .unwrap();
    let columnar_index_stats: Vec<ColumnarIndexStats> = serde_json::from_slice(&body).unwrap();
    columnar_index_stats
}

async fn create_keyspace_and_split_tables(
    cluster: &mut ServerCluster,
) -> (u32 /* keyspace_id */, Vec<i64> /* table_ids */) {
    let keyspace_id = cluster
        .create_keyspace(
            &CreateKeyspaceOptions {
                table_count: 4,
                ..Default::default()
            },
            Duration::from_secs(10),
        )
        .await;
    let table_ids = cluster
        .keyspace_manager()
        .get_keyspace_meta(keyspace_id)
        .unwrap()
        .get_all_available_tables();
    (keyspace_id, table_ids)
}
