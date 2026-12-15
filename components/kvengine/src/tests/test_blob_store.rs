// Copyright 2026 PingCAP, Inc.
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

//! Engine-level tests for blob separation: which compactions build blob tables,
//! how their outputs are shaped, and how blob tables are reclaimed.

use std::{
    sync::{Arc, atomic::Ordering},
    time::{Duration, SystemTime},
};

use bytes::Bytes;
use cloud_encryption::EncryptionState;
use futures::executor::block_on;
use kvenginepb as pb;
use schema::schema::{StorageClass, StorageClassSpec, StorageClassTransitRule};
use tikv_util::{
    config::{AbsoluteOrPercentSize, ReadableSize},
    mpsc,
};
use txn_types::TimeStamp;

use crate::{
    EXTRA_CF, FileMeta, LOCK_CF, STORAGE_CLASS_KEY, Shard, ShardMeta, ShardRange, WRITE_CF,
    WriteBatch,
    compaction::CompactionPriority,
    context::IaCtx,
    dfs::{self, FileType},
    ia::ia_file::IaFile,
    prepare::{FilePrepareType, PrepareOpts},
    shard::{ShardCf, ShardCfBuilder, ShardDataBuilder},
    table::{
        self, BoundedDataSet, ChecksumType, DataBound, Error as TableError, InnerKey,
        Iterator as _, LZ4_COMPRESSION, NO_COMPRESSION, SnapVersion, Value,
        blobtable::{
            BlobRef,
            blobtable::BlobTable,
            builder::{BLOB_ENTRY_META_SIZE, BLOB_TABLE_FOOTER_SIZE, BlobTableBuilder},
        },
        file::InMemFile,
        sstable::{BlockCache, L0Builder, L0Table, SsTable},
    },
    test_engine::{ApplyTask, TestEngine, new_test_engine_opt, new_test_engine_with_blob},
    tests::{DEF_BLOCK_SIZE, switch_mem_table, try_wait, write_data},
};

const VALUE_LEN: usize = 512;
const VERSION: u64 = 100;
const WRITE_CF_ONLY: bool = true;
const WITH_LOCK_CF: bool = false;

/// A compressible value of `VALUE_LEN` bytes, unique per key. Bind it to a
/// local before building a `Value` from it, which only keeps a pointer.
fn large_value(i: usize) -> Vec<u8> {
    format!("{:08}", i).repeat(VALUE_LEN / 8).into_bytes()
}

fn new_blob_engine(customize: impl FnOnce(&mut crate::Options)) -> TestEngine {
    ::test_util::init_log_for_test();
    let (engine, _) = new_test_engine_with_blob(|opts| {
        opts.blob_table_build_options.target_blob_table_size = 1024;
        customize(opts);
    });
    engine
}

fn alloc_id(engine: &TestEngine) -> u64 {
    engine.id_allocator.alloc_id(1).unwrap()[0]
}

fn persist(engine: &TestEngine, id: u64, data: Bytes, file_type: FileType) {
    let fs = engine.fs.as_ref();
    fs.get_runtime()
        .block_on(fs.create(id, data, dfs::Options::default().with_type(file_type)))
        .unwrap();
}

/// Builds an L0 table holding large WRITE_CF values at `version` for keys in
/// `[begin, end)`. A `write_cf_only` table uses the split-L0 format that flush
/// produces for WRITE_CF and that qualifies for the metadata-only move-down;
/// otherwise the table also holds a LOCK_CF entry.
fn build_l0(
    engine: &TestEngine,
    begin: usize,
    end: usize,
    version: u64,
    write_cf_only: bool,
) -> L0Table {
    let id = alloc_id(engine);
    let data = if write_cf_only {
        let mut builder = table::sstable::builder::Builder::new(
            id,
            DEF_BLOCK_SIZE,
            NO_COMPRESSION,
            0,
            ChecksumType::Crc32,
            None,
        );
        builder.set_snap_version(version.into());
        for i in begin..end {
            let key = engine.key_builder.i_to_inner_key(i);
            let value = large_value(i);
            let val = Value::new_with_meta_version(0, version, 0, &value);
            builder.add(key.as_ref(), &val, None).unwrap();
        }
        let mut buf = vec![];
        builder.finish(0, &mut buf).unwrap();
        Bytes::from(buf)
    } else {
        let mut builder = L0Builder::new(
            id,
            DEF_BLOCK_SIZE,
            version.into(),
            ChecksumType::Crc32,
            None,
        );
        for i in begin..end {
            let key = engine.key_builder.i_to_inner_key(i);
            let value = large_value(i);
            let val = Value::new_with_meta_version(0, version, 0, &value);
            builder.add(WRITE_CF, key.as_ref(), &val, None).unwrap();
        }
        let key = engine.key_builder.i_to_inner_key(begin);
        let val = Value::new_with_meta_version(0, version, 0, b"lock");
        builder.add(LOCK_CF, key.as_ref(), &val, None).unwrap();
        builder.finish().unwrap().1
    };
    persist(engine, id, data.clone(), FileType::Sst);
    let l0 = L0Table::new(
        Arc::new(InMemFile::new(id, data)),
        BlockCache::None,
        false,
        EncryptionState::Disabled,
    )
    .unwrap()
    .unwrap();
    assert_eq!(l0.is_write_cf_only(), write_cf_only);
    l0
}

/// Builds a WRITE_CF-only L0 table as a split flush does, recording the
/// `blob_eligible_inline_size` property. Keys in `[begin, end)` that are
/// multiples of `large_every` hold large values, and the others hold values
/// below the blob threshold.
fn build_mixed_l0(engine: &TestEngine, begin: usize, end: usize, large_every: usize) -> L0Table {
    let id = alloc_id(engine);
    let mut builder = table::sstable::builder::Builder::new(
        id,
        DEF_BLOCK_SIZE,
        NO_COMPRESSION,
        0,
        ChecksumType::Crc32,
        None,
    );
    builder.set_snap_version(VERSION.into());
    builder.set_min_blob_size(engine.opts.blob_table_build_options.min_blob_size);
    for i in begin..end {
        let key = engine.key_builder.i_to_inner_key(i);
        let value = if i % large_every == 0 {
            large_value(i)
        } else {
            b"tiny".to_vec()
        };
        let val = Value::new_with_meta_version(0, VERSION, 0, &value);
        builder.add(key.as_ref(), &val, None).unwrap();
    }
    let mut buf = vec![];
    builder.finish(0, &mut buf).unwrap();
    let data = Bytes::from(buf);
    persist(engine, id, data.clone(), FileType::Sst);
    L0Table::new(
        Arc::new(InMemFile::new(id, data)),
        BlockCache::None,
        false,
        EncryptionState::Disabled,
    )
    .unwrap()
    .unwrap()
}

/// Builds an L1+ SST holding large inline values at `version` for keys in
/// `[begin, end)`.
fn build_sst(
    engine: &TestEngine,
    begin: usize,
    end: usize,
    version: u64,
    compression_type: u8,
) -> SsTable {
    let id = alloc_id(engine);
    let mut builder = table::sstable::builder::Builder::new(
        id,
        DEF_BLOCK_SIZE,
        compression_type,
        0,
        ChecksumType::Crc32,
        None,
    );
    for i in begin..end {
        let key = engine.key_builder.i_to_inner_key(i);
        let value = large_value(i);
        let val = Value::new_with_meta_version(0, version, 0, &value);
        builder.add(key.as_ref(), &val, None).unwrap();
    }
    let mut buf = vec![];
    builder.finish(0, &mut buf).unwrap();
    let data = Bytes::from(buf);
    persist(engine, id, data.clone(), FileType::Sst);
    SsTable::new(
        Arc::new(InMemFile::new(id, data)),
        BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap()
}

/// Builds an L1+ SST whose values for keys in `[begin, end)` reference an
/// uncompressed, checksummed blob table. Returns the SST, the blob table, and
/// the blob table file content, which is persisted to DFS only when
/// `persist_blob` is set.
fn build_blob_layout(
    engine: &TestEngine,
    begin: usize,
    end: usize,
    persist_blob: bool,
) -> (SsTable, BlobTable, Bytes) {
    let sst_id = alloc_id(engine);
    let blob_id = alloc_id(engine);
    let mut sst_builder = table::sstable::builder::Builder::new(
        sst_id,
        DEF_BLOCK_SIZE,
        NO_COMPRESSION,
        0,
        ChecksumType::Crc32,
        None,
    );
    let mut blob_builder = BlobTableBuilder::new_with_checksum_type(
        blob_id,
        NO_COMPRESSION,
        0,
        0,
        1024,
        None,
        ChecksumType::Crc32,
    );
    for i in begin..end {
        let key = engine.key_builder.i_to_inner_key(i);
        let blob_ref = blob_builder
            .add_blob(key.as_ref(), VERSION, &large_value(i), None)
            .unwrap();
        let mut val = Value::new_with_meta_version(0, VERSION, 0, &[]);
        val.set_blob_ref();
        sst_builder.add(key.as_ref(), &val, Some(blob_ref)).unwrap();
    }
    let mut sst_buf = vec![];
    sst_builder.finish(0, &mut sst_buf).unwrap();
    let sst_data = Bytes::from(sst_buf);
    persist(engine, sst_id, sst_data.clone(), FileType::Sst);
    let blob_data = blob_builder.finish();
    if persist_blob {
        persist(engine, blob_id, blob_data.clone(), FileType::Blob);
    }
    let sst = SsTable::new(
        Arc::new(InMemFile::new(sst_id, sst_data)),
        BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap();
    let blob_table = BlobTable::new(Arc::new(InMemFile::new(blob_id, blob_data.clone()))).unwrap();
    (sst, blob_table, blob_data)
}

/// Builds an L1+ SST whose values for keys in `[begin, end)` are BlobRefs of
/// `VALUE_LEN` stored bytes each. No blob table backs them, so only compactions
/// that pass the refs through may read the SST.
fn build_blob_ref_sst(engine: &TestEngine, begin: usize, end: usize) -> SsTable {
    let id = alloc_id(engine);
    let mut builder = table::sstable::builder::Builder::new(
        id,
        DEF_BLOCK_SIZE,
        NO_COMPRESSION,
        0,
        ChecksumType::Crc32,
        None,
    );
    for i in begin..end {
        let key = engine.key_builder.i_to_inner_key(i);
        let blob_ref = BlobRef::new(u64::MAX, 0, VALUE_LEN as u32, VALUE_LEN as u32);
        let mut val = Value::new_with_meta_version(0, VERSION, 0, &[]);
        val.set_blob_ref();
        builder.add(key.as_ref(), &val, Some(blob_ref)).unwrap();
    }
    let mut buf = vec![];
    builder.finish(0, &mut buf).unwrap();
    let data = Bytes::from(buf);
    persist(engine, id, data.clone(), FileType::Sst);
    SsTable::new(
        Arc::new(InMemFile::new(id, data)),
        BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap()
}

/// Installs the given files as shard 1's persisted data.
fn install_layout(
    engine: &TestEngine,
    l0_tables: Vec<L0Table>,
    write_cf: Vec<(usize, SsTable)>,
    blob_tables: Vec<BlobTable>,
) -> Arc<Shard> {
    let shard = engine.get_shard(1).unwrap();
    let mut write_cf_builder = ShardCfBuilder::new(WRITE_CF);
    for (level, sst) in write_cf {
        write_cf_builder.add_table(sst, level);
    }
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_l0_tbls(l0_tables);
    builder.set_cfs([
        write_cf_builder.build(),
        ShardCf::new(LOCK_CF),
        ShardCf::new(EXTRA_CF),
    ]);
    builder.set_blob_tbls(
        blob_tables
            .into_iter()
            .map(|t| (t.id(), t))
            .collect::<std::collections::HashMap<_, _>>()
            .into(),
    );
    builder.set_persisted_version(SnapVersion::new(VERSION, VERSION));
    shard.set_data(builder.build());
    shard.refresh_estimated_size_and_entries();
    shard.initial_flushed.store(true, Ordering::Release);
    shard
}

fn run_compaction(
    engine: &TestEngine,
    shard: &Arc<Shard>,
    priority: CompactionPriority,
) -> pb::ChangeSet {
    *shard.compaction_priority.write().unwrap() = Some(priority);
    let runtime = engine.fs.as_ref().get_runtime();
    runtime
        .block_on(engine.compact(
            shard.clone(),
            &crate::compaction::CompactionDestination::Legacy,
        ))
        .unwrap()
        .unwrap()
}

fn apply_change_set(apply_tx: &mpsc::Sender<ApplyTask>, cs: pb::ChangeSet) {
    let (tx, rx) = mpsc::bounded(1);
    apply_tx.send(ApplyTask::new_cs(cs, tx)).unwrap();
    rx.recv().unwrap().unwrap();
}

fn load_sst(engine: &TestEngine, id: u64) -> SsTable {
    let fs = engine.fs.as_ref();
    let data = fs
        .get_runtime()
        .block_on(fs.read_file(id, dfs::Options::default()))
        .unwrap();
    SsTable::new(
        Arc::new(InMemFile::new(id, data)),
        BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap()
}

fn l0_priority() -> CompactionPriority {
    CompactionPriority::L0 {
        score: 2.0,
        size_triggered: false,
        file_candidate: None,
    }
}

fn major_priority() -> CompactionPriority {
    CompactionPriority::Major {
        score: 2.0,
        is_manual: false,
    }
}

#[test]
fn test_mapped_blob_refs_survive_snapshot_reload_and_major_compaction() {
    for ia in [false, true] {
        let engine = new_blob_engine(|opts| {
            opts.ia.mem_cap = AbsoluteOrPercentSize::Abs(ReadableSize::kb(64));
            opts.ia.disk_cap = AbsoluteOrPercentSize::Abs(ReadableSize::mb(1));
            // Mapped inputs use the existing compactor protocol.
            opts.compaction_request_version = 3;
        });
        let (sst, original_blob, blob_data) = build_blob_layout(&engine, 0, 75, false);
        let reference_id = original_blob.id();
        let physical_id = alloc_id(&engine);
        persist(&engine, physical_id, blob_data.clone(), FileType::Blob);
        let blob = BlobTable::new(Arc::new(InMemFile::new(physical_id, blob_data))).unwrap();
        let shard = install_layout(&engine, vec![], vec![(1, sst)], vec![blob]);
        let mut tables = shard.get_data().blob_tbl_map.as_ref().clone();
        tables.id_map.insert(reference_id, physical_id);
        let mut builder = ShardDataBuilder::new(shard.get_data());
        builder.set_blob_tbls(tables);
        shard.set_data(builder.build());

        // Reload from persisted metadata with only the renamed blob available.
        let mut meta = new_shard_meta(&shard);
        meta.ver += 1;
        meta.seq = shard.get_meta_sequence() + 1;
        let cs = meta.to_change_set();
        assert_eq!(cs.get_snapshot().blob_id_map[&reference_id], physical_id);
        let prepared = engine
            .prepare_change_set(
                cs,
                PrepareOpts {
                    prepare_type: if ia {
                        FilePrepareType::Ia
                    } else {
                        FilePrepareType::default()
                    },
                    ..Default::default()
                },
            )
            .unwrap();
        engine.ingest(prepared, true).unwrap();
        let shard = engine.get_shard(1).unwrap();
        assert_eq!(shard.get_all_blob_files(), vec![physical_id]);
        assert_values_readable_async(&engine, &shard);
        if !ia {
            assert_values_readable(&engine, &shard, 0..75);
        }
        let snap = shard.new_snap_access();
        let ranges = [(
            shard.range.outer_start.clone(),
            shard.range.outer_end.clone(),
        )];
        for data in [
            snap.marshal(&ranges, true, false).1,
            snap.marshal_online_snapshot(1),
        ] {
            let remote: pb::ChangeSet = protobuf::parse_from_bytes(&data).unwrap();
            assert_eq!(
                remote.get_snapshot().blob_id_map[&reference_id],
                physical_id
            );
        }
        let mut iter = snap.new_iterator(WRITE_CF, false, false, None, false);
        block_on(iter.seek_async(&engine.key_builder.i_to_outer_key(0))).unwrap();
        for i in 0..75 {
            assert!(iter.valid());
            assert_eq!(iter.val().unwrap(), large_value(i));
            block_on(iter.next_async()).unwrap();
        }
        assert!(!iter.valid());

        // Ordinary compaction carries references through; major rewrites them.
        let mut cs = run_compaction(
            &engine,
            &shard,
            CompactionPriority::L1Plus {
                cf: WRITE_CF as isize,
                score: 2.0,
                level: 1,
                file_gc: false,
            },
        );
        cs.sequence = shard.get_meta_sequence() + 1;
        meta.apply_change_set(&cs);
        let prepared = engine
            .prepare_change_set(cs, PrepareOpts::default())
            .unwrap();
        engine.apply_change_set(&prepared).unwrap();
        assert_eq!(
            shard.get_data().blob_tbl_map.id_map[&reference_id],
            physical_id
        );
        assert_values_readable_async(&engine, &shard);
        let mut cs = run_compaction(&engine, &shard, major_priority());
        cs.sequence = shard.get_meta_sequence() + 1;
        meta.apply_change_set(&cs);
        let prepared = engine
            .prepare_change_set(cs, PrepareOpts::default())
            .unwrap();
        engine.apply_change_set(&prepared).unwrap();
        assert!(meta.blob_id_map.is_empty());
        assert!(shard.get_data().blob_tbl_map.id_map.is_empty());
        assert_values_readable(&engine, &shard, 0..75);
    }
}

#[test]
fn test_mapped_blob_refs_survive_split_and_reject_conflicting_merge() {
    let engine = new_blob_engine(|_| {});
    let (sst, old_blob, data) = build_blob_layout(&engine, 0, 75, false);
    let reference_id = old_blob.id();
    let physical_id = alloc_id(&engine);
    let blob = BlobTable::new(Arc::new(InMemFile::new(physical_id, data.clone()))).unwrap();
    let shard = install_layout(&engine, vec![], vec![(1, sst)], vec![blob]);
    shard.set_active(false);
    let mut tables = shard.get_data().blob_tbl_map.as_ref().clone();
    tables.id_map.insert(reference_id, physical_id);
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_blob_tbls(tables);
    shard.set_data(builder.build());

    // Both children share the physical blob and its original reference ID.
    let meta = new_shard_meta(&shard);
    let mut split = pb::Split::new();
    split.keys.push(engine.key_builder.i_to_outer_key(40));
    for id in [2, 1] {
        let mut props = pb::Properties::new();
        props.shard_id = id;
        split.new_shards.push(props);
    }
    let mut child_metas = meta.apply_split(&split, 10, 1);
    let source_meta = child_metas.remove(0);
    let mut target_meta = child_metas.remove(0);
    assert_eq!(source_meta.blob_id_map, meta.blob_id_map);
    assert_eq!(target_meta.blob_id_map, meta.blob_id_map);
    target_meta.commit_merge(&source_meta, 11);
    assert_eq!(target_meta.blob_id_map, meta.blob_id_map);

    let mut cs = pb::ChangeSet::new();
    cs.shard_id = shard.id;
    cs.shard_ver = shard.ver;
    cs.sequence = 10;
    cs.set_split(split);
    engine.split(cs, 1, &[]).unwrap();
    let source = engine.get_shard(2).unwrap();
    let target = engine.get_shard(1).unwrap();
    assert_values_readable(&engine, &source, 0..40);
    assert_values_readable(&engine, &target, 40..75);
    source.initial_flushed.store(true, Ordering::Release);
    target.initial_flushed.store(true, Ordering::Release);
    engine
        .check_merge(source.id, source.ver, target.id, target.ver)
        .unwrap();

    // Another copy of the same source reference cannot silently replace it.
    let conflicting_id = alloc_id(&engine);
    let blob = BlobTable::new(Arc::new(InMemFile::new(conflicting_id, data))).unwrap();
    let mut tables = source.get_data().blob_tbl_map.as_ref().clone();
    tables.files = std::collections::HashMap::from([(conflicting_id, blob)]);
    tables.id_map.insert(reference_id, conflicting_id);
    let mut builder = ShardDataBuilder::new(source.get_data());
    builder.set_blob_tbls(tables);
    source.set_data(builder.build());
    engine
        .check_merge(source.id, source.ver, target.id, target.ver)
        .unwrap_err();
}

fn assert_values_readable(engine: &TestEngine, shard: &Shard, keys: impl Iterator<Item = usize>) {
    let snap = shard.new_snap_access();
    for i in keys {
        let key = engine.key_builder.i_to_outer_key(i);
        let item = snap.get(WRITE_CF, &key, u64::MAX).unwrap();
        assert!(item.is_valid(), "key {} not found", i);
        assert_eq!(item.get_value(), large_value(i), "key {}", i);
    }
}

#[test]
fn test_l0_compaction_writes_checksummed_blob_tables() {
    let engine = new_blob_engine(|_| {});
    let shard = install_layout(
        &engine,
        vec![build_l0(&engine, 0, 50, VERSION, WITH_LOCK_CF)],
        vec![],
        vec![],
    );

    let cs = run_compaction(&engine, &shard, l0_priority());

    // Pick a blob written by the compaction and flip one byte of its payload.
    let comp = cs.get_compaction();
    assert!(!comp.get_blob_tables().is_empty(), "no blob table built");
    let sst_create = comp
        .get_table_creates()
        .iter()
        .find(|t| t.get_cf() == WRITE_CF as i32)
        .unwrap();
    let mut iter = load_sst(&engine, sst_create.get_id()).new_iterator(false, false);
    iter.rewind().unwrap();
    let blob_ref = iter.value().get_blob_ref();
    let fs = engine.fs.as_ref();
    let blob_opts = dfs::Options::default().with_type(FileType::Blob);
    let mut blob_data = fs
        .get_runtime()
        .block_on(fs.read_file(blob_ref.fid, blob_opts))
        .unwrap()
        .to_vec();
    blob_data[blob_ref.offset as usize + BLOB_ENTRY_META_SIZE] ^= 0xFF;
    let corrupted =
        BlobTable::new(Arc::new(InMemFile::new(blob_ref.fid, blob_data.into()))).unwrap();

    let result = corrupted.get_by_ref(&blob_ref, &mut vec![], None);

    assert!(
        matches!(result, Err(TableError::InvalidChecksum(_))),
        "corruption not detected: {:?}",
        result
    );
}

#[test]
fn test_compaction_bounds_blob_bytes_referenced_by_each_sst() {
    let engine = new_blob_engine(|opts| {
        opts.blob_table_build_options.compression_type = NO_COMPRESSION;
    });
    let max_table_size = engine.opts.table_builder_options.max_table_size as u64;
    let shard = install_layout(
        &engine,
        vec![build_l0(&engine, 0, 200, VERSION, WITH_LOCK_CF)],
        vec![],
        vec![],
    );

    let cs = run_compaction(&engine, &shard, l0_priority());

    // Split keys and buckets come from SST boundaries, so an SST must not stand
    // for much more logical data than `max_table_size`.
    let write_creates = cs
        .get_compaction()
        .get_table_creates()
        .iter()
        .filter(|t| t.get_cf() == WRITE_CF as i32)
        .collect::<Vec<_>>();
    assert!(!cs.get_compaction().get_blob_tables().is_empty());
    for create in write_creates {
        let sst = load_sst(&engine, create.get_id());
        assert!(
            sst.total_blob_size() <= max_table_size + VALUE_LEN as u64,
            "SST {} references {} blob bytes, max table size {}",
            create.get_id(),
            sst.total_blob_size(),
            max_table_size
        );
    }
}

#[test]
fn test_compaction_rotates_blob_tables_between_versions_of_a_key() {
    ::test_util::init_log_for_test();
    let max_blob_table_size = 1024;
    let (engine, apply_tx) = new_test_engine_with_blob(|opts| {
        opts.blob_table_build_options.target_blob_table_size = 1024;
        opts.blob_table_build_options.compression_type = NO_COMPRESSION;
        opts.blob_table_build_options.max_blob_table_size = max_blob_table_size;
    });
    // One key retains 40 large versions, twenty times the blob table size.
    let sst_id = alloc_id(&engine);
    let mut builder = table::sstable::builder::Builder::new(
        sst_id,
        DEF_BLOCK_SIZE,
        NO_COMPRESSION,
        0,
        ChecksumType::Crc32,
        None,
    );
    let key = engine.key_builder.i_to_inner_key(0);
    let versions = (VERSION..VERSION + 40).rev().collect::<Vec<_>>();
    let values = versions
        .iter()
        .map(|&v| large_value(v as usize))
        .collect::<Vec<_>>();
    for (&version, value) in versions.iter().zip(&values) {
        let val = Value::new_with_meta_version(0, version, 0, value);
        builder.add(key.as_ref(), &val, None).unwrap();
    }
    let mut buf = vec![];
    builder.finish(0, &mut buf).unwrap();
    let data = Bytes::from(buf);
    persist(&engine, sst_id, data.clone(), FileType::Sst);
    let sst = SsTable::new(
        Arc::new(InMemFile::new(sst_id, data)),
        BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap();
    let shard = install_layout(&engine, vec![], vec![(3, sst)], vec![]);

    let cs = run_compaction(&engine, &shard, major_priority());

    // The versions spread over bounded blob tables instead of one that grows
    // with the key's history.
    let blob_creates = cs.get_major_compaction().get_new_blob_tables();
    assert!(blob_creates.len() > 1, "{:?}", blob_creates);
    for blob_create in blob_creates {
        assert!(
            (blob_create.meta_offset as usize) < 2 * max_blob_table_size,
            "{:?}",
            blob_create
        );
    }
    apply_change_set(&apply_tx, cs);
    let snap = shard.new_snap_access();
    let outer_key = engine.key_builder.i_to_outer_key(0);
    for (&version, value) in versions.iter().zip(&values) {
        let item = snap.get(WRITE_CF, &outer_key, version).unwrap();
        assert!(item.is_valid(), "version {} not found", version);
        assert_eq!(item.get_value(), value.as_slice(), "version {}", version);
    }
}

#[test]
fn test_major_compaction_reads_local_blob_files() {
    let engine = new_blob_engine(|_| {});
    // The blob table exists only as a local file: local compaction must use it
    // instead of downloading every blob table from DFS.
    let (sst, blob_table, blob_data) = build_blob_layout(&engine, 0, 100, false);
    std::fs::write(engine.local_blob_file_path(blob_table.id()), &blob_data).unwrap();
    let blob_id = blob_table.id();
    let shard = install_layout(&engine, vec![], vec![(3, sst)], vec![blob_table]);

    let cs = run_compaction(&engine, &shard, major_priority());

    assert_eq!(cs.get_major_compaction().get_old_blob_tables(), &[blob_id]);
}

#[test]
fn test_l0_with_large_values_is_compacted_instead_of_moved_down() {
    let engine = new_blob_engine(|_| {});
    // A WRITE_CF-only L0 without L1 overlap qualifies for the metadata-only
    // move-down, which would leave its large values inline.
    let shard = install_layout(
        &engine,
        vec![build_l0(&engine, 0, 50, VERSION, WRITE_CF_ONLY)],
        vec![],
        vec![],
    );

    let cs = run_compaction(&engine, &shard, l0_priority());

    assert!(
        !cs.get_compaction().get_blob_tables().is_empty(),
        "large values were not separated: {:?}",
        cs.get_compaction()
    );
}

#[test]
fn test_l0_with_mixed_value_sizes_separates_large_values() {
    let engine = new_blob_engine(|_| {});
    // Every 30th value is large. Estimating from the KV size nets the small
    // values against the large ones and finds nothing to separate, so the L0
    // would be moved down with its large values inline.
    let l0 = build_mixed_l0(&engine, 0, 600, 30);
    let write_cf = l0.get_cf(WRITE_CF).as_ref().unwrap();
    let min_blob_size = engine.opts.blob_table_build_options.min_blob_size as u64;
    assert_eq!(
        write_cf
            .kv_size
            .saturating_sub(write_cf.entries as u64 * min_blob_size),
        0
    );
    assert_eq!(
        write_cf.blob_eligible_inline_size,
        Some(20 * VALUE_LEN as u64)
    );
    let shard = install_layout(&engine, vec![l0], vec![], vec![]);

    let cs = run_compaction(&engine, &shard, l0_priority());

    let comp = cs.get_compaction();
    assert!(
        !comp.get_blob_tables().is_empty(),
        "large values were not separated: {:?}",
        comp
    );
    // The output SSTs record the property too, so later compactions of them
    // keep an exact estimate. All their large values are separated.
    for create in comp.get_table_creates() {
        if create.get_cf() == WRITE_CF as i32 {
            let sst = load_sst(&engine, create.get_id());
            assert_eq!(sst.blob_eligible_inline_size, Some(0));
        }
    }
}

#[test]
fn test_flush_records_blob_eligible_inline_size() {
    // A small flush builds one multi-CF L0, and a flush above the split size
    // splits WRITE_CF into several L0s. Both record the property.
    for num_large_values in [4, 40] {
        ::test_util::init_log_for_test();
        let (engine, apply_tx) = new_test_engine_with_blob(|_| {});
        let shard = engine.get_shard(1).unwrap();
        // Write large values interleaved with small values below the
        // threshold, then flush them.
        let mut wb = WriteBatch::new(1);
        for i in 0..num_large_values {
            let key = engine.key_builder.i_to_outer_key(2 * i);
            wb.put(WRITE_CF, &key, &large_value(i), 0, &[], VERSION);
            let key = engine.key_builder.i_to_outer_key(2 * i + 1);
            wb.put(WRITE_CF, &key, b"tiny", 0, &[], VERSION);
        }
        write_data(wb, &apply_tx);
        switch_mem_table(&apply_tx);

        let flushed = try_wait(|| !shard.get_data().l0_tbls.is_empty(), 10);
        assert!(flushed, "memtable was not flushed");
        // Too few L0s to score a compaction, so they stay in place.
        let l0_tables = shard.get_data().l0_tbls.clone();
        let split = l0_tables.iter().all(|l0| l0.is_write_cf_only());
        assert_eq!(split, num_large_values > 4, "unexpected L0 layout");
        let recorded = l0_tables
            .iter()
            .map(|l0| {
                l0.get_cf(WRITE_CF)
                    .as_ref()
                    .and_then(|t| t.blob_eligible_inline_size)
                    .expect("flushed WRITE_CF table without the property")
            })
            .sum::<u64>();
        assert_eq!(recorded, (num_large_values * VALUE_LEN) as u64);
    }
}

#[test]
fn test_truncate_ts_records_blob_eligible_inline_size() {
    let engine = new_blob_engine(|_| {});
    // An L1 table built without the property holds two versions of each key,
    // and truncating keeps only the older ones.
    let id = alloc_id(&engine);
    let mut builder = table::sstable::builder::Builder::new(
        id,
        DEF_BLOCK_SIZE,
        NO_COMPRESSION,
        0,
        ChecksumType::Crc32,
        None,
    );
    for i in 0..20 {
        let key = engine.key_builder.i_to_inner_key(i);
        for version in [VERSION + 1, VERSION] {
            let value = large_value(i);
            let val = Value::new_with_meta_version(0, version, 0, &value);
            builder.add(key.as_ref(), &val, None).unwrap();
        }
    }
    let mut buf = vec![];
    builder.finish(0, &mut buf).unwrap();
    let data = Bytes::from(buf);
    persist(&engine, id, data.clone(), FileType::Sst);
    let sst = SsTable::new(
        Arc::new(InMemFile::new(id, data)),
        BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap();
    assert_eq!(sst.blob_eligible_inline_size, None);
    let shard = install_layout(&engine, vec![], vec![(1, sst)], vec![]);
    shard.pending_ops.write().unwrap().truncate_ts = Some(VERSION);

    let cs = run_compaction(&engine, &shard, CompactionPriority::TruncateTs);

    let creates = cs.get_truncate_ts().get_table_creates();
    assert_eq!(creates.len(), 1);
    let rewritten = load_sst(&engine, creates[0].get_id());
    assert_eq!(
        rewritten.blob_eligible_inline_size,
        Some(20 * VALUE_LEN as u64)
    );
}

#[test]
fn test_l0_compaction_estimates_blob_size_from_uncompressed_values() {
    let engine = new_blob_engine(|opts| {
        opts.blob_table_build_options.target_blob_table_size = 16 * 1024;
    });
    // The compressed L1 table is far smaller than its values, but all of them
    // exceed the blob threshold.
    let l1 = build_sst(&engine, 0, 100, VERSION, LZ4_COMPRESSION);
    let l0 = build_l0(&engine, 10, 12, VERSION + 1, WITH_LOCK_CF);
    let shard = install_layout(&engine, vec![l0], vec![(1, l1)], vec![]);

    let cs = run_compaction(&engine, &shard, l0_priority());

    assert!(
        !cs.get_compaction().get_blob_tables().is_empty(),
        "large values were not separated: {:?}",
        cs.get_compaction()
    );
}

#[test]
fn test_l1_plus_compaction_separates_large_values() {
    ::test_util::init_log_for_test();
    let (engine, apply_tx) = new_test_engine_with_blob(|opts| {
        opts.blob_table_build_options.target_blob_table_size = 1024;
    });
    let upper = build_sst(&engine, 0, 50, VERSION + 1, LZ4_COMPRESSION);
    let lower = build_sst(&engine, 25, 75, VERSION, LZ4_COMPRESSION);
    let shard = install_layout(&engine, vec![], vec![(1, upper), (2, lower)], vec![]);

    let cs = run_compaction(
        &engine,
        &shard,
        CompactionPriority::L1Plus {
            cf: WRITE_CF as isize,
            score: 2.0,
            level: 1,
            file_gc: false,
        },
    );
    assert!(
        !cs.get_compaction().get_blob_tables().is_empty(),
        "large values were not separated: {:?}",
        cs.get_compaction()
    );

    // The new blob tables must be installed with the SSTs referencing them.
    apply_change_set(&apply_tx, cs);
    assert_values_readable(&engine, &shard, 0..75);
}

#[test]
fn test_compaction_counts_new_and_passed_through_blob_bytes() {
    let engine = new_blob_engine(|opts| {
        opts.blob_table_build_options.compression_type = NO_COMPRESSION;
    });
    // The L1 table references an existing blob table, which an L1+ compaction
    // passes through, while the inline large values of the L2 table are
    // separated into a new blob table.
    let (upper, blob_table, _) = build_blob_layout(&engine, 0, 50, true);
    let lower = build_sst(&engine, 25, 75, VERSION - 1, NO_COMPRESSION);
    let shard = install_layout(
        &engine,
        vec![],
        vec![(1, upper), (2, lower)],
        vec![blob_table],
    );

    let cs = run_compaction(
        &engine,
        &shard,
        CompactionPriority::L1Plus {
            cf: WRITE_CF as isize,
            score: 2.0,
            level: 1,
            file_gc: false,
        },
    );

    let comp = cs.get_compaction();
    assert!(
        !comp.get_blob_tables().is_empty(),
        "large values were not separated: {:?}",
        comp
    );
    let total_blob_size = comp
        .get_table_creates()
        .iter()
        .map(|create| load_sst(&engine, create.get_id()).total_blob_size())
        .sum::<u64>();
    // Both the 50 existing references and the 50 separated values count,
    // including old versions of the overlapping keys.
    assert_eq!(total_blob_size, 100 * VALUE_LEN as u64);
}

/// Builds a blob engine whose shard 1 has storage class `sc_spec`, with IA
/// enabled.
fn new_blob_ia_engine(sc_spec: &StorageClassSpec) -> (TestEngine, Arc<Shard>) {
    let engine = new_blob_engine(|opts| {
        opts.ia.mem_cap = AbsoluteOrPercentSize::Abs(ReadableSize::kb(64));
        opts.ia.disk_cap = AbsoluteOrPercentSize::Abs(ReadableSize::mb(1));
    });
    assert!(engine.is_ia_enabled());
    let shard = engine.get_shard(1).unwrap();
    shard.set_property(STORAGE_CLASS_KEY, &sc_spec.marshal());
    (engine, shard)
}

/// Separates the large values of an L1 table written at `version` with an L1+
/// compaction, and applies it the way a shard of `prepare_type` loads files.
/// The keys `0..75` then read `large_value`.
fn separate_and_apply(
    engine: &TestEngine,
    shard: &Arc<Shard>,
    version: u64,
    prepare_type: FilePrepareType,
) {
    let upper = build_sst(engine, 0, 50, version, NO_COMPRESSION);
    let lower = build_sst(engine, 25, 75, version - 1, NO_COMPRESSION);
    install_layout(engine, vec![], vec![(1, upper), (2, lower)], vec![]);
    let mut cs = run_compaction(
        engine,
        shard,
        CompactionPriority::L1Plus {
            cf: WRITE_CF as isize,
            score: 2.0,
            level: 1,
            file_gc: false,
        },
    );
    assert!(!cs.get_compaction().get_blob_tables().is_empty());
    // Sequence it as the test applier does, which always prepares locally.
    cs.set_sequence(shard.get_meta_sequence() + 1);
    engine.meta_committed(&cs, false);
    let opts = PrepareOpts {
        prepare_type,
        ..Default::default()
    };
    let prepared = engine.prepare_change_set(cs, opts).unwrap();
    engine.apply_change_set(&prepared).unwrap();
}

/// Reads keys `0..75` through the async path, which a snapshot of IA files
/// takes.
fn assert_values_readable_async(engine: &TestEngine, shard: &Shard) {
    let snap = shard.new_snap_access();
    for i in 0..75 {
        let key = engine.key_builder.i_to_outer_key(i);
        let item = block_on(snap.get_async(WRITE_CF, &key, u64::MAX)).unwrap();
        assert!(item.is_valid(), "key {} not found", i);
        assert_eq!(item.get_value(), large_value(i), "key {}", i);
    }
}

#[test]
fn test_ia_shard_loads_blob_tables_as_ia() {
    let (engine, shard) = new_blob_ia_engine(&StorageClass::Ia.into());

    separate_and_apply(&engine, &shard, VERSION, FilePrepareType::Ia);

    // Blob tables hold most of the bytes, so an IA shard must not download
    // them to local disk.
    let blob_ids = shard.get_all_blob_files();
    assert!(!blob_ids.is_empty());
    assert_eq!(shard.get_local_blob_files(), (vec![], blob_ids));
    let stats = shard.get_stats();
    let sst_size: u64 = stats.cfs[WRITE_CF]
        .levels
        .iter()
        .map(|level| level.data_size)
        .sum();
    let expected_ia_size = sst_size + stats.total_blob_size;
    assert!(stats.total_blob_size > 0);
    assert_eq!(stats.ia.data_size, expected_ia_size);
    assert_eq!(stats.ia.kv_size, stats.kv_size);
    shard.refresh_estimated_size_and_entries();
    assert_eq!(
        engine.collect_store_usage_stats().ia.data_size,
        expected_ia_size
    );
    assert_values_readable_async(&engine, &shard);
}

#[test]
fn test_ia_blob_usage_counts_only_overlapping_files() {
    let (engine, shard) = new_blob_ia_engine(&StorageClass::Ia.into());
    let (_, blob, data) = build_blob_layout(&engine, 10, 30, false);
    let (_, local_blob, _) = build_blob_layout(&engine, 40, 60, false);
    let IaCtx::Enabled(mgr, _) = engine.ia_ctx() else {
        unreachable!();
    };
    let fm = FileMeta::from_blob_table(&blob.to_blob_create());
    let meta = BlobTable::get_meta_data(&data).unwrap();
    let ia_file = IaFile::open(
        blob.id(),
        &fm,
        Arc::new(InMemFile::new(blob.id(), meta)),
        mgr.clone(),
        true,
    )
    .unwrap();
    let ia_blob = BlobTable::new(Arc::new(ia_file)).unwrap();
    let size = ia_blob.size();
    assert!(ia_blob.is_storage_class_ia());
    assert!(!local_blob.is_storage_class_ia());

    // Model split children sharing the same files. Count full files, half of
    // crossing files, and no bytes for disjoint or Standard files.
    for (begin, end, expected) in [
        (0, 90, size),
        (10, 30, size),
        (20, 30, size / 2),
        (0, 20, size / 2),
        (0, 10, 0),
        (30, 40, 0),
        (40, 60, 0),
    ] {
        let range = ShardRange::new(
            &engine.key_builder.i_to_outer_key(begin),
            &engine.key_builder.i_to_outer_key(end),
        );
        let child = Shard::new(
            engine.get_engine_id(),
            &shard.properties.to_pb(1),
            shard.ver + 1,
            range,
            api_version::api_v2::KEYSPACE_PREFIX_LEN,
            engine.opts.clone(),
            &engine.master_key,
            engine.get_encryption_key_manager(),
        );
        let mut builder = ShardDataBuilder::new(child.get_data());
        builder.set_blob_tbls(
            [ia_blob.clone(), local_blob.clone()]
                .iter()
                .map(|table| (table.id(), table.clone()))
                .collect::<std::collections::HashMap<_, _>>()
                .into(),
        );
        child.set_data(builder.build());
        child.refresh_estimated_size_and_entries();
        assert_eq!(
            child.store_usage_stats.read().unwrap().ia.data_size,
            expected
        );
        let stats = child.get_stats();
        assert_eq!(stats.ia.data_size, expected);
        assert_eq!(stats.ia.kv_size, 0);
        assert_eq!(child.get_estimated_size(), 0);
        let cached = child.store_usage_stats.read().unwrap();
        assert_eq!(
            cached.engine_metrics.blob_tables_count,
            stats.blob_table_count
        );
        assert_eq!(cached.engine_metrics.total_blob_size, stats.total_blob_size);
        assert_eq!(
            cached.engine_metrics.partial_blob_count,
            stats.shared_blob_tables
        );
    }
}

#[test]
fn test_ia_blob_prefetch_skips_nonoverlapping_key_ranges() {
    let (engine, shard) = new_blob_ia_engine(&StorageClass::Ia.into());
    separate_and_apply(&engine, &shard, VERSION, FilePrepareType::Ia);

    for blob_table in shard.get_data().blob_tbl_map.files.values() {
        assert!(!blob_table.is_sync());
        // Ending at the first key excludes it; a range past the last key must
        // not select the final block merely because the index seek reaches EOF.
        let before = DataBound::new(
            InnerKey::from_inner_buf(b""),
            blob_table.smallest_key(),
            false,
        );
        let after = DataBound::new(
            InnerKey::from_inner_buf(b"\xff"),
            InnerKey::from_inner_buf(b"\xff\xff"),
            false,
        );
        for bound in [before, after] {
            assert_eq!(blob_table.get_remote_segments(bound).unwrap(), (vec![], 0));
        }
        let (segments, total) = blob_table
            .get_remote_segments(blob_table.data_bound())
            .unwrap();
        assert!(!segments.is_empty());
        assert_eq!(segments.len(), total);
    }
}

#[test]
fn test_auto_ia_blob_tables_transit_to_ia() {
    let spec = StorageClassSpec {
        default_tier: StorageClass::Unspecified,
        transit_rules: vec![StorageClassTransitRule {
            tier: StorageClass::Ia,
            transit_after: Duration::from_secs(1),
        }],
    };
    let (engine, shard) = new_blob_ia_engine(&spec);

    // Recent values keep the blob tables local at first.
    let now = TimeStamp::now().into_inner();
    separate_and_apply(&engine, &shard, now, FilePrepareType::AutoIa(spec));
    let blob_tables = shard
        .get_data()
        .blob_tbl_map
        .files
        .values()
        .cloned()
        .collect::<Vec<_>>();
    assert!(!blob_tables.is_empty());
    for blob_table in &blob_tables {
        assert!(blob_table.try_get_auto_ia_file().is_some());
        assert!(!blob_table.is_storage_class_ia());
        assert!(blob_table.max_ts() >= now - 1);
    }
    shard.refresh_estimated_size_and_entries();
    assert_eq!(shard.get_stats().ia.data_size, 0);
    assert_eq!(engine.collect_store_usage_stats().ia.data_size, 0);

    // Once their values age past `transit_after`, they move to IA with the
    // SSTs.
    let transited = try_wait(
        || {
            shard.try_transit_storage_class();
            blob_tables.iter().all(|t| t.is_storage_class_ia())
        },
        10,
    );
    assert!(transited, "blob tables did not transit to IA");
    shard.refresh_estimated_size_and_entries();
    let stats = shard.get_stats();
    let blob_size: u64 = blob_tables.iter().map(|table| table.size()).sum();
    let sst_size: u64 = shard.get_data().cfs[WRITE_CF]
        .levels
        .iter()
        .flat_map(|level| level.tables.iter())
        .filter(|table| table.is_storage_class_ia())
        .map(|table| table.size())
        .sum();
    assert_eq!(stats.ia.data_size, sst_size + blob_size);
    assert_eq!(
        engine.collect_store_usage_stats().ia.data_size,
        stats.ia.data_size
    );
    assert_values_readable_async(&engine, &shard);
}

/// Builds the meta of `shard` from its current files, as the raft store keeps
/// it.
fn new_shard_meta(shard: &Shard) -> ShardMeta {
    let data = shard.get_data();
    let mut snap = pb::Snapshot::new();
    snap.set_outer_start(shard.range.outer_start.to_vec());
    snap.set_outer_end(shard.range.outer_end.to_vec());
    snap.inner_key_off = data.inner_key_off as u32;
    snap.set_properties(shard.properties.to_pb(shard.id));
    data.for_each_level(|cf, lh| {
        for tbl in lh.tables.iter() {
            snap.mut_table_creates()
                .push(tbl.to_table_create(cf, lh.level));
        }
        false
    });
    snap.blob_id_map = data.blob_tbl_map.id_map.clone();
    for blob_table in data.blob_tbl_map.files.values() {
        snap.mut_blob_creates().push(blob_table.to_blob_create());
    }
    let mut cs = pb::ChangeSet::new();
    cs.set_shard_id(shard.id);
    cs.set_shard_ver(shard.ver);
    cs.set_snapshot(snap);
    ShardMeta::new(1, &cs)
}

#[test]
fn test_storage_class_change_reloads_blob_tables() {
    let (engine, shard) = new_blob_ia_engine(&StorageClassSpec::default());
    separate_and_apply(&engine, &shard, VERSION, FilePrepareType::default());
    let blob_ids = shard.get_all_blob_files();
    assert!(!blob_ids.is_empty());
    assert_eq!(shard.get_local_blob_files(), (blob_ids.clone(), vec![]));
    let old_snap = shard.new_snap_access();

    // Change the storage class to IA. Like the raft store, reload the files
    // that the shard meta collects for the change.
    let ia_spec: StorageClassSpec = StorageClass::Ia.into();
    let mut cs = pb::ChangeSet::new();
    cs.set_shard_id(shard.id);
    cs.set_shard_ver(shard.ver);
    cs.set_sequence(shard.get_meta_sequence() + 1);
    cs.set_property_key(STORAGE_CLASS_KEY.to_string());
    cs.set_property_value(ia_spec.marshal());
    let reload_snap = new_shard_meta(&shard).collect_files_for_storage_class(&cs);
    let opts = PrepareOpts {
        prepare_type: FilePrepareType::Ia,
        reload_snap,
        ..Default::default()
    };
    let prepared = engine.prepare_change_set(cs, opts).unwrap();
    engine.apply_change_set(&prepared).unwrap();

    // The existing blob tables move to IA with the SSTs.
    assert_eq!(shard.get_storage_class_spec(), ia_spec);
    assert_eq!(shard.get_local_blob_files(), (vec![], blob_ids));
    let data = shard.get_data();
    for level in &data.cfs[WRITE_CF].levels {
        for sst in level.tables.iter() {
            assert!(!sst.is_sync(), "SST {} was not reloaded as IA", sst.id());
        }
    }
    assert_values_readable_async(&engine, &shard);
    // A reader holding the pre-transition file view can still read it.
    for i in 0..75 {
        let key = engine.key_builder.i_to_outer_key(i);
        let item = old_snap.get(WRITE_CF, &key, u64::MAX).unwrap();
        assert!(item.is_valid(), "key {} not found in old snapshot", i);
        assert_eq!(item.get_value(), large_value(i), "key {}", i);
    }
}

#[test]
fn test_disabled_blob_keyspace_inlines_blob_values() {
    ::test_util::init_log_for_test();
    // Blob storage is not enabled for any keyspace of this engine.
    let (engine, _apply_tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, "");
    let (sst, blob_table, _) = build_blob_layout(&engine, 0, 100, true);
    let shard = install_layout(&engine, vec![], vec![(3, sst)], vec![blob_table]);

    engine.refresh_shard_states(&shard);

    let inlined = try_wait(|| shard.get_data().blob_tbl_map.files.is_empty(), 10);
    assert!(inlined, "blob tables were not reclaimed");
    assert_values_readable(&engine, &shard, 0..100);
}

#[test]
fn test_major_compaction_refreshes_deleted_blob_file_mtime() {
    ::test_util::init_log_for_test();
    let (engine, apply_tx) = new_test_engine_with_blob(|opts| {
        opts.blob_table_build_options.target_blob_table_size = 1024;
    });
    let (sst, blob_table, blob_data) = build_blob_layout(&engine, 0, 100, true);
    let blob_path = engine.local_blob_file_path(blob_table.id());
    std::fs::write(&blob_path, &blob_data).unwrap();
    let old_mtime = filetime::FileTime::from_unix_time(1_000_000, 0);
    filetime::set_file_mtime(&blob_path, old_mtime).unwrap();
    let shard = install_layout(&engine, vec![], vec![(3, sst)], vec![blob_table]);

    let cs = run_compaction(&engine, &shard, major_priority());
    apply_change_set(&apply_tx, cs);

    // A refreshed mtime lets old snapshots keep reading the deleted blob file
    // before local file GC removes it.
    let mtime = std::fs::metadata(&blob_path).unwrap().modified().unwrap();
    let hour_ago = SystemTime::now() - Duration::from_secs(3600);
    assert!(
        mtime > hour_ago,
        "blob file mtime not refreshed: {:?}",
        mtime
    );
}

#[test]
fn test_blob_refs_readable_after_l0_compaction() {
    ::test_util::init_log_for_test();
    let (engine, apply_tx) = new_test_engine_with_blob(|opts| {
        opts.blob_table_build_options.target_blob_table_size = 1024;
    });
    let shard = install_layout(
        &engine,
        vec![build_l0(&engine, 0, 50, VERSION, WITH_LOCK_CF)],
        vec![],
        vec![],
    );

    let cs = run_compaction(&engine, &shard, l0_priority());
    assert!(!cs.get_compaction().get_blob_tables().is_empty());
    apply_change_set(&apply_tx, cs);

    assert!(!shard.get_data().blob_tbl_map.files.is_empty());
    assert_values_readable(&engine, &shard, 0..50);
}

#[test]
fn test_l0_compaction_skips_non_overlapping_l1_tables_of_blob_refs() {
    let engine = new_blob_engine(|_| {});
    // More L1 tables than `MAX_SKIP_L1_TABLES`. Each is physically tiny but
    // references more blob bytes than half of `max_table_size`, so none of them
    // is a small table that needs merging.
    let l1 = (0..20)
        .map(|i| (1, build_blob_ref_sst(&engine, i * 20, i * 20 + 20)))
        .collect::<Vec<_>>();
    let l0 = build_l0(&engine, 400, 410, VERSION + 1, WITH_LOCK_CF);
    let shard = install_layout(&engine, vec![l0], l1, vec![]);

    let cs = run_compaction(&engine, &shard, l0_priority());

    assert!(
        cs.get_compaction().get_bottom_deletes().is_empty(),
        "non-overlapping L1 tables were rewritten: {:?}",
        cs.get_compaction().get_bottom_deletes()
    );
}

#[test]
fn test_l0_compaction_merges_many_small_l1_tables() {
    let engine = new_blob_engine(|_| {});
    // More small L1 tables than `MAX_SKIP_L1_TABLES` are merged even if they
    // do not overlap the L0 table.
    let l1 = (0..20)
        .map(|i| (1, build_sst(&engine, i, i + 1, VERSION, NO_COMPRESSION)))
        .collect::<Vec<_>>();
    let l0 = build_l0(&engine, 400, 410, VERSION + 1, WITH_LOCK_CF);
    let shard = install_layout(&engine, vec![l0], l1, vec![]);

    let cs = run_compaction(&engine, &shard, l0_priority());

    assert_eq!(cs.get_compaction().get_bottom_deletes().len(), 20);
}

#[test]
fn test_major_compaction_reads_dfs_when_local_blob_file_is_corrupted() {
    let engine = new_blob_engine(|_| {});
    let (sst, blob_table, blob_data) = build_blob_layout(&engine, 0, 100, true);
    // Break the index offset in the footer of the local copy only.
    let mut local_data = blob_data.to_vec();
    let footer_off = local_data.len() - BLOB_TABLE_FOOTER_SIZE;
    local_data[footer_off + 4..footer_off + 8].copy_from_slice(&u32::MAX.to_le_bytes());
    std::fs::write(engine.local_blob_file_path(blob_table.id()), &local_data).unwrap();
    let shard = install_layout(&engine, vec![], vec![(3, sst)], vec![blob_table]);

    let cs = run_compaction(&engine, &shard, major_priority());

    assert!(!cs.get_major_compaction().get_new_blob_tables().is_empty());
}

#[test]
fn test_major_compaction_retries_from_dfs_after_local_blob_checksum_failure() {
    let engine = new_blob_engine(|_| {});
    let (sst, blob_table, blob_data) = build_blob_layout(&engine, 0, 100, true);
    // Corrupt one blob record of the local copy only.
    let mut local_data = blob_data.to_vec();
    local_data[BLOB_ENTRY_META_SIZE] ^= 0xFF;
    let local_path = engine.local_blob_file_path(blob_table.id());
    std::fs::write(&local_path, &local_data).unwrap();
    let shard = install_layout(&engine, vec![], vec![(3, sst)], vec![blob_table]);

    // The first attempt reads the local copy and detects the corruption.
    *shard.compaction_priority.write().unwrap() = Some(major_priority());
    let runtime = engine.fs.as_ref().get_runtime();
    let first = runtime
        .block_on(engine.compact(
            shard.clone(),
            &crate::compaction::CompactionDestination::Legacy,
        ))
        .unwrap();
    assert!(
        matches!(
            first,
            Err(crate::Error::TableError(TableError::InvalidChecksum(_)))
        ),
        "unexpected first result: {:?}",
        first
    );

    // The retry reads the intact DFS copy.
    assert!(!local_path.exists(), "corrupted local blob file was kept");
    let cs = run_compaction(&engine, &shard, major_priority());
    assert!(!cs.get_major_compaction().get_new_blob_tables().is_empty());
}
