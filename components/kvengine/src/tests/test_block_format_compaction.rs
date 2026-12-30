// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Compaction compatibility tests across SST block and TiDB row formats.

use std::{
    convert::Infallible,
    net::TcpListener,
    sync::{
        Arc, Mutex,
        atomic::Ordering,
        mpsc::{self, Receiver, Sender, TryRecvError},
    },
    thread::{self, JoinHandle},
    time::Duration,
};

use bytes::Bytes;
use cloud_encryption::EncryptionState;
use hyper::{
    Body, Response, Server,
    service::{make_service_fn, service_fn},
};
use tidb_query_datatype::{
    codec::{
        data_type::ScalarValue,
        datum::Datum,
        row::v2::encoder_for_test::{Column, RowEncoder},
        table::encode_row as encode_row_v1_value,
    },
    expr::EvalContext,
};

use crate::{
    EXTRA_CF, LOCK_CF, Shard, ShardMeta, WRITE_CF,
    compaction::{
        CompactionPriority, INCOMPATIBLE_COMPACTOR_ERROR_CODE, MAX_SUPPORTED_COMPACTOR_PROTOCOL,
    },
    flush::FlushTask,
    shard::{ShardCf, ShardCfBuilder, ShardDataBuilder},
    table::{
        self, ChecksumType, SnapVersion,
        file::InMemFile,
        memtable::{CfTable, WriteBatch as MemTableWriteBatch},
        sstable::{BlockCache, BlockFormat, L0Table, SsTable, builder::FormatBuilder},
    },
    test_engine::{new_test_engine_opt, new_test_engine_opt_with_custom_options},
    tests::{DEF_BLOCK_SIZE, TABLE_KEY_PREFIX, TestEngine},
};

struct RejectingRemoteCompactor {
    url: String,
    requests: Receiver<Vec<u8>>,
    reject_tx: Option<Sender<()>>,
    shutdown_tx: Option<tokio::sync::oneshot::Sender<()>>,
    handle: Option<JoinHandle<()>>,
}

impl RejectingRemoteCompactor {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (request_tx, requests) = mpsc::channel();
        let (reject_tx, reject_rx) = mpsc::channel();
        let reject_rx = Arc::new(Mutex::new(reject_rx));
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        let handle = thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let make_service = make_service_fn(move |_| {
                    let request_tx = request_tx.clone();
                    let reject_rx = reject_rx.clone();
                    async move {
                        Ok::<_, Infallible>(service_fn(move |request| {
                            let request_tx = request_tx.clone();
                            let reject_rx = reject_rx.clone();
                            async move {
                                let body =
                                    hyper::body::to_bytes(request.into_body()).await.unwrap();
                                request_tx.send(body.to_vec()).unwrap();
                                {
                                    let reject_rx = reject_rx.lock().unwrap();
                                    reject_rx.recv().unwrap();
                                }
                                Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(INCOMPATIBLE_COMPACTOR_ERROR_CODE)
                                        .body(Body::from("incompatible test worker"))
                                        .unwrap(),
                                )
                            }
                        }))
                    }
                });
                let server = Server::from_tcp(listener)
                    .unwrap()
                    .serve(make_service)
                    .with_graceful_shutdown(async move {
                        let _ = shutdown_rx.await;
                    });
                let _ = server.await;
            });
        });
        Self {
            url: format!("http://{addr}/compact"),
            requests,
            reject_tx: Some(reject_tx),
            shutdown_tx: Some(shutdown_tx),
            handle: Some(handle),
        }
    }

    fn take_request(&self) -> serde_json::Value {
        let body = self
            .requests
            .recv_timeout(Duration::from_secs(5))
            .expect("remote compaction request");
        serde_json::from_slice(&body).unwrap()
    }

    fn assert_no_more_requests(&self) {
        assert!(matches!(self.requests.try_recv(), Err(TryRecvError::Empty)));
    }

    fn reject(&mut self) {
        self.reject_tx
            .take()
            .expect("remote rejection already released")
            .send(())
            .unwrap();
    }
}

impl Drop for RejectingRemoteCompactor {
    fn drop(&mut self) {
        if let Some(reject_tx) = self.reject_tx.take() {
            let _ = reject_tx.send(());
        }
        if let Some(shutdown_tx) = self.shutdown_tx.take() {
            let _ = shutdown_tx.send(());
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn encode_row_v2(value: &[u8]) -> Vec<u8> {
    let mut row = Vec::new();
    row.write_row(
        &mut EvalContext::default(),
        vec![Column::new(1, ScalarValue::Bytes(Some(value.to_vec())))],
    )
    .unwrap();
    row
}

fn encode_row_v1(value: &[u8]) -> Vec<u8> {
    encode_row_v1_value(
        &mut EvalContext::default(),
        vec![Datum::Bytes(value.to_vec())],
        &[1],
    )
    .unwrap()
}

fn build_row_sst(
    engine: &TestEngine,
    id: u64,
    version: u64,
    block_format: BlockFormat,
    encode_row: fn(&[u8]) -> Vec<u8>,
) -> SsTable {
    let options = &engine.opts.table_builder_options;
    let mut builder = FormatBuilder::new(
        block_format,
        id,
        options.block_size,
        options.compression_tps[0],
        options.compression_lvl,
        ChecksumType::Crc32,
        None,
    );
    for index in 0..100 {
        let key = engine.key_builder.i_to_inner_key(index);
        let inner_key = key.as_ref();
        let row = encode_row(&inner_key);
        let value = table::Value::new_with_meta_version(0, version, 0, &row);
        builder.add(inner_key, &value, None).unwrap();
    }
    let mut data = Vec::new();
    builder.finish(0, &mut data).unwrap();
    let data = Bytes::from(data);
    engine
        .fs
        .get_runtime()
        .block_on(
            engine
                .fs
                .create(id, data.clone(), crate::dfs::Options::default()),
        )
        .unwrap();
    SsTable::new(
        Arc::new(InMemFile::new(id, data)),
        BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap()
}

fn install_l1_l2_layout(engine: &TestEngine, l1: SsTable, l2: SsTable) -> Arc<Shard> {
    let shard = engine.get_shard(1).unwrap();
    let mut write_cf_builder = ShardCfBuilder::new(WRITE_CF);
    write_cf_builder.add_table(l1, 1);
    write_cf_builder.add_table(l2, 2);

    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_cfs([
        write_cf_builder.build(),
        ShardCf::new(LOCK_CF),
        ShardCf::new(EXTRA_CF),
    ]);
    builder.set_persisted_version(SnapVersion::new(100, 100));
    shard.set_data(builder.build());
    shard.refresh_estimated_size_and_entries();
    shard.initial_flushed.store(true, Ordering::Release);
    shard
}

fn compact_with_rejecting_remote(
    allow_fallback_local: bool,
) -> (crate::Result<Vec<BlockFormat>>, serde_json::Value) {
    let mut remote = RejectingRemoteCompactor::start();
    let remote_url = remote.url.clone();
    let (engine, _) = new_test_engine_opt_with_custom_options(
        true,
        DEF_BLOCK_SIZE,
        TABLE_KEY_PREFIX,
        move |options| {
            options.compaction_request_version = MAX_SUPPORTED_COMPACTOR_PROTOCOL;
            options.remote_compactor_addr = remote_url;
            options.allow_fallback_local = allow_fallback_local;
        },
    );
    engine.opts.set_block_format(BlockFormat::SplitColumnsBlock);

    let upper = build_row_sst(
        &engine,
        434,
        50,
        BlockFormat::SplitColumnsBlock,
        encode_row_v2,
    );
    let lower = build_row_sst(&engine, 435, 40, BlockFormat::BlockV1, encode_row_v1);
    let shard = install_l1_l2_layout(&engine, upper, lower);
    {
        let mut priority = shard.compaction_priority.write().unwrap();
        *priority = Some(CompactionPriority::L1Plus {
            cf: WRITE_CF as isize,
            level: 1,
            score: 2.0,
            file_gc: false,
        });
    }

    let compact_engine = engine.engine.clone();
    let compact_handle = thread::spawn(move || {
        compact_engine
            .fs
            .get_runtime()
            .block_on(compact_engine.compact(shard))
            .expect("compaction picked")
    });
    let request = remote.take_request();

    // Change the online option while the remote request is in flight. The
    // fallback must keep using the format captured in that request.
    engine.opts.set_block_format(BlockFormat::BlockV1);
    remote.reject();
    let result = compact_handle.join().unwrap();
    remote.assert_no_more_requests();
    let formats = result.and_then(|changes| {
        let creates = changes.get_compaction().get_table_creates();
        let mut formats = Vec::with_capacity(creates.len());
        for create in creates {
            let data = engine.fs.get_runtime().block_on(
                engine
                    .fs
                    .read_file(create.get_id(), crate::dfs::Options::default()),
            )?;
            let table = SsTable::new(
                Arc::new(InMemFile::new(create.get_id(), data)),
                BlockCache::None,
                EncryptionState::Disabled,
            )?;
            formats.push(table.data_block_format());
        }
        Ok(formats)
    });
    (formats, request)
}

fn assert_split_v4_request(request: &serde_json::Value) {
    assert_eq!(
        request["compactor-version"],
        serde_json::json!(MAX_SUPPORTED_COMPACTOR_PROTOCOL)
    );
    assert_eq!(request["block-format"], "split-columns-block");
}

#[test]
fn test_normal_flush_writes_split_columns_block() {
    ::test_util::init_log_for_test();
    let (engine, applier_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    engine.opts.set_block_format(BlockFormat::SplitColumnsBlock);

    let key = engine.key_builder.i_to_outer_key(1);
    let row = encode_row_v2(b"value");
    let mut batch = crate::WriteBatch::new(1);
    batch.put(WRITE_CF, &key, &row, 0, &[], 1);
    batch.set_switch_mem_table();
    super::write_data(batch, &applier_tx);

    assert!(
        super::try_wait(
            || {
                engine
                    .get_shard(1)
                    .unwrap()
                    .get_data()
                    .l0_tbls
                    .iter()
                    .filter_map(|table| table.get_cf(WRITE_CF).as_ref())
                    .any(|table| table.data_block_format() == BlockFormat::SplitColumnsBlock)
            },
            5,
        ),
        "normal flush did not install a SplitColumnsBlock L0 table"
    );
}

#[test]
fn test_normal_flush_task_keeps_captured_block_format() {
    ::test_util::init_log_for_test();
    let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    let shard = engine.get_shard(1).unwrap();
    let memtable = CfTable::new();
    let key = engine.key_builder.i_to_inner_key(1);
    let row = encode_row_v2(b"value");
    let mut batch = MemTableWriteBatch::new();
    batch.put(key.as_ref(), 0, &[], 1, &row);
    memtable
        .get_cf(WRITE_CF)
        .put_batch(&mut batch, None, WRITE_CF);
    memtable.set_snap_version(SnapVersion::from(2));
    memtable.seal();

    engine.opts.set_block_format(BlockFormat::SplitColumnsBlock);
    let task = FlushTask::new_normal(&shard, memtable, engine.opts.block_format());

    // An online update after task creation must not change this flush output.
    engine.opts.set_block_format(BlockFormat::BlockV1);
    let changes = engine
        .fs
        .get_runtime()
        .block_on(engine.flush_normal(task))
        .unwrap();
    let creates = changes.get_flush().get_l0_creates();
    assert_eq!(creates.len(), 1);

    let create = &creates[0];
    let data = engine
        .fs
        .get_runtime()
        .block_on(
            engine
                .fs
                .read_file(create.get_id(), crate::dfs::Options::default()),
        )
        .unwrap();
    let l0 = L0Table::new(
        Arc::new(InMemFile::new(create.get_id(), data)),
        BlockCache::None,
        false,
        EncryptionState::Disabled,
    )
    .unwrap()
    .expect("normal flush L0 table");
    assert_eq!(
        l0.get_cf(WRITE_CF)
            .as_ref()
            .expect("WRITE_CF table")
            .data_block_format(),
        BlockFormat::SplitColumnsBlock
    );
}

#[test]
fn test_legacy_ingest_uses_block_format_snapshot() {
    ::test_util::init_log_for_test();
    let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    let shard = engine.get_shard(1).unwrap();
    let memtable = CfTable::new();
    let key = engine.key_builder.i_to_inner_key(1);
    let row = encode_row_v2(b"value");
    let mut batch = MemTableWriteBatch::new();
    batch.put(key.as_ref(), 0, &[], 1, &row);
    memtable
        .get_cf(WRITE_CF)
        .put_batch(&mut batch, None, WRITE_CF);

    for (ingest_id, selected_format, current_format) in [
        (
            b"split".to_vec(),
            BlockFormat::SplitColumnsBlock,
            BlockFormat::BlockV1,
        ),
        (
            b"block-v1".to_vec(),
            BlockFormat::BlockV1,
            BlockFormat::SplitColumnsBlock,
        ),
    ] {
        // Simulate an online config change after the ingest job was created.
        engine.opts.set_block_format(selected_format);
        let block_format = engine.opts.block_format();
        engine.opts.set_block_format(current_format);
        let mut iter = memtable.get_cf(WRITE_CF).new_iterator(false);
        let changes = engine
            .build_ingest_files(
                shard.id,
                shard.ver,
                &mut *iter,
                ingest_id,
                ShardMeta::default(),
                block_format,
            )
            .unwrap();
        let creates = changes.get_ingest_files().get_table_creates();
        assert_eq!(creates.len(), 1);
        let id = creates[0].get_id();
        let data = engine
            .fs
            .get_runtime()
            .block_on(engine.fs.read_file(id, crate::dfs::Options::default()))
            .unwrap();
        let table = SsTable::new(
            Arc::new(InMemFile::new(id, data)),
            BlockCache::None,
            EncryptionState::Disabled,
        )
        .unwrap();
        assert_eq!(table.data_block_format(), selected_format);
    }
}

#[test]
fn test_l1_plus_compaction_preserves_mixed_row_v1_and_row_v2() {
    ::test_util::init_log_for_test();
    let (engine, _) = new_test_engine_opt_with_custom_options(
        true,
        DEF_BLOCK_SIZE,
        TABLE_KEY_PREFIX,
        |options| options.compaction_request_version = MAX_SUPPORTED_COMPACTOR_PROTOCOL,
    );
    engine.opts.set_block_format(BlockFormat::SplitColumnsBlock);

    // Overlapping L1 and L2 inputs force the production L1+ rewrite path. The
    // newer L1 is a Split SST containing RowV2, while the older L2 is a legacy
    // BlockV1 SST containing RowV1.
    let upper = build_row_sst(
        &engine,
        432,
        50,
        BlockFormat::SplitColumnsBlock,
        encode_row_v2,
    );
    let lower = build_row_sst(&engine, 433, 40, BlockFormat::BlockV1, encode_row_v1);
    assert_eq!(upper.data_block_format(), BlockFormat::SplitColumnsBlock);
    assert_eq!(lower.data_block_format(), BlockFormat::BlockV1);
    let key = engine.key_builder.i_to_inner_key(1);
    let inner_key = key.as_ref();
    let expected_latest = encode_row_v2(&inner_key);
    let expected_old = encode_row_v1(&inner_key);
    let key_hash = farmhash::fingerprint64(&inner_key);
    for (input, expected_version, encode_row) in [
        (&upper, 50, encode_row_v2 as fn(&[u8]) -> Vec<u8>),
        (&lower, 40, encode_row_v1 as fn(&[u8]) -> Vec<u8>),
    ] {
        let mut iter = input.new_iterator(false, false);
        for index in 0..3 {
            let source_key = engine.key_builder.i_to_inner_key(index);
            let source_inner_key = source_key.as_ref();
            let source_value = encode_row(&source_inner_key);
            iter.seek(source_inner_key).unwrap();
            assert!(iter.valid());
            assert_eq!(iter.key(), source_inner_key);
            assert_eq!(iter.value().version, expected_version);
            assert_eq!(
                iter.value().get_value(),
                source_value,
                "source key index {index}"
            );
        }

        let mut owner = Vec::new();
        let value = input
            .get(inner_key, u64::MAX, key_hash, &mut owner, 1)
            .unwrap();
        assert_eq!(value.version, expected_version);
        assert_eq!(value.get_value(), encode_row(&inner_key));
    }

    let shard = install_l1_l2_layout(&engine, upper, lower);
    {
        let mut priority = shard.compaction_priority.write().unwrap();
        *priority = Some(CompactionPriority::L1Plus {
            cf: WRITE_CF as isize,
            level: 1,
            score: 2.0,
            file_gc: false,
        });
    }

    let changes = engine
        .fs
        .get_runtime()
        .block_on(engine.compact(shard))
        .expect("compaction picked")
        .expect("compaction succeeded");
    let creates = changes.get_compaction().get_table_creates();
    assert!(!creates.is_empty());

    let mut latest_matches = 0;
    let mut old_matches = 0;
    for create in creates {
        let data = engine
            .fs
            .get_runtime()
            .block_on(
                engine
                    .fs
                    .read_file(create.get_id(), crate::dfs::Options::default()),
            )
            .unwrap();
        let table = SsTable::new(
            Arc::new(InMemFile::new(create.get_id(), data)),
            BlockCache::None,
            EncryptionState::Disabled,
        )
        .unwrap();
        assert_eq!(table.data_block_format(), BlockFormat::SplitColumnsBlock);

        let mut latest_owner = Vec::new();
        let latest = table
            .get(
                inner_key,
                u64::MAX,
                key_hash,
                &mut latest_owner,
                create.get_level() as usize,
            )
            .unwrap();
        if !latest.is_empty() {
            latest_matches += 1;
            assert_eq!(latest.version, 50);
            assert_eq!(latest.get_value(), expected_latest);
        }

        let mut old_owner = Vec::new();
        let old = table
            .get(
                inner_key,
                45,
                key_hash,
                &mut old_owner,
                create.get_level() as usize,
            )
            .unwrap();
        if !old.is_empty() {
            old_matches += 1;
            assert_eq!(old.version, 40);
            assert_eq!(old.get_value(), expected_old);
        }
    }
    assert_eq!(latest_matches, 1);
    assert_eq!(old_matches, 1);
}

#[test]
fn test_incompatible_remote_compactor_falls_back_with_request_snapshot() {
    ::test_util::init_log_for_test();
    let (formats, request) = compact_with_rejecting_remote(true);
    let formats = formats.expect("501 should fall back to local compaction");
    assert!(!formats.is_empty());
    assert!(
        formats
            .iter()
            .all(|format| *format == BlockFormat::SplitColumnsBlock)
    );
    assert_split_v4_request(&request);
}

#[test]
fn test_incompatible_remote_compactor_without_fallback_fails_once() {
    ::test_util::init_log_for_test();
    let (result, request) = compact_with_rejecting_remote(false);
    assert!(matches!(
        result,
        Err(crate::Error::FallbackLocalCompactorDisabled)
    ));
    assert_split_v4_request(&request);
}
