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

use cloud_encryption::{EncryptionKey, EncryptionState, MasterKey};
use tempfile::TempDir;

use super::*;
use crate::{
    shard::{ShardCfBuilder, ShardDataBuilder},
    table::{
        ChecksumType, InnerKey, LZ4_COMPRESSION, NO_COMPRESSION, Value, ZSTD_COMPRESSION,
        file::LocalFile, sstable::Builder,
    },
    test_engine::{TestEngine, new_test_engine},
};

fn replay(engine: &Engine, manifest: CacheWarmupManifest) -> table::Result<WarmupReport> {
    let state = engine.startup_cache_warmup.get_or_init(StartupWarmup::new);
    *state.report.lock() = WarmupReport::default();
    engine.replay_cache_warmup(manifest)
}

fn table_file(dir: &TempDir, compression: u8, key: Option<EncryptionKey>) -> std::path::PathBuf {
    write_table_file(
        dir,
        Builder::new(700, 256, compression, 1, ChecksumType::Crc32, key),
        64,
    )
}

fn write_table_file(dir: &TempDir, mut builder: Builder, keys: usize) -> std::path::PathBuf {
    let value = Value::new_with_meta_version(0, 1, 0, &[42; 64]);
    for n in 0..keys {
        let key = format!("key{n:08}");
        builder
            .add(InnerKey::from_inner_buf(key.as_bytes()), &value, None)
            .unwrap();
    }
    let mut bytes = Vec::new();
    builder.finish(0, &mut bytes).unwrap();
    let path = dir.path().join("700.sst");
    fs::write(&path, bytes).unwrap();
    path
}

fn open_engine(path: &std::path::Path, state: EncryptionState) -> (TestEngine, SsTable) {
    let (engine, _) = new_test_engine();
    engine.set_engine_id(42);
    let table = SsTable::new(
        Arc::new(LocalFile::open(700, path.to_owned()).unwrap()),
        engine.cache.clone(),
        state,
    )
    .unwrap();
    install_table(&engine, table.clone(), 1);
    (engine, table)
}

fn install_table(engine: &Engine, table: SsTable, level: usize) {
    let shard = engine.get_shard(1).unwrap();
    let data = shard.get_data();
    let mut cfs = data.cfs.clone();
    let mut cf = ShardCfBuilder::new(WRITE_CF);
    cf.add_table(table, level);
    cfs[WRITE_CF] = cf.build();
    let mut data = ShardDataBuilder::new(data);
    data.set_cfs(cfs);
    shard.set_data(data.build());
}

fn populate(table: &SsTable) {
    let index = table.load_index(true);
    for pos in 0..index.num_blocks() {
        table
            .load_block(&index, pos, &mut Vec::new(), &mut Vec::new(), true)
            .unwrap();
    }
}

#[test]
fn test_transfer_admission_at_ninety_percent() {
    let mut report = WarmupReport {
        planned_weight: Some(1000),
        warmed_weight: 899,
        ..Default::default()
    };
    assert!(!report.mostly_warmed());
    report.warmed_weight += 1;
    assert!(report.mostly_warmed());
}

#[test]
fn test_capture_replays_local_blocks_after_engine_recreation() {
    let master = MasterKey::new(&[7; 32]);
    for compression in [NO_COMPRESSION, LZ4_COMPRESSION, ZSTD_COMPRESSION] {
        for key in [
            None,
            Some(master.generate_encryption_key()),
            Some(master.generate_encryption_key_v2().with_key_id(7).unwrap()),
            Some(master.generate_encryption_key_gcm().with_key_id(8).unwrap()),
        ] {
            let dir = TempDir::new().unwrap();
            let path = table_file(&dir, compression, key.clone());
            let state = key.map_or(EncryptionState::Disabled, EncryptionState::Ready);
            let (engine, table) = open_engine(&path, state.clone());
            populate(&table);
            let mut manifest = engine.capture_cache_warmup();
            assert!(manifest.capture.selected_blocks > 1);
            // Data-only v1 hints also gain filter dependencies during replay.
            manifest.version = 1;
            drop((table, engine));

            // Reopen the same immutable file with a fresh engine and empty cache.
            let (engine, table) = open_engine(&path, state);
            assert!(table.warmup_cached_index().is_none());
            install_table(&engine, table.clone(), 2);
            let quick = replay(&engine, manifest.clone()).unwrap();
            assert_eq!(quick.failed_blocks, 0);
            assert!(quick.mostly_warmed());
            assert_eq!(quick.completed_filters, 1);
            let filter_key = table.filter_cache_key();
            assert!(engine.cache.peek_warmup(&filter_key).is_some());
            assert!(
                engine
                    .cache
                    .peek_warmup(&manifest.tables[0].records[0].key)
                    .is_some()
            );

            // Fully cached replay must not open or stat the backing file.
            populate(&table);
            let hidden = path.with_extension("hidden");
            fs::rename(&path, &hidden).unwrap();
            let cached = replay(&engine, manifest).unwrap();
            fs::rename(&hidden, &path).unwrap();
            assert_eq!(cached.read_operations, 0);
            assert_eq!(cached.failed_blocks, 0);
            assert!(cached.mostly_warmed());
        }
    }
}

#[test]
fn test_capture_remapped_sst_across_shard_split_and_removal() {
    let dir = TempDir::new().unwrap();
    // Restore can copy file 42 unchanged under physical file ID 700.
    let path = write_table_file(
        &dir,
        Builder::new(42, 256, NO_COMPRESSION, 1, ChecksumType::Crc32, None),
        64,
    );
    let (engine, table) = open_engine(&path, EncryptionState::Disabled);
    populate(&table);
    let mut cs = kvenginepb::ChangeSet::new();
    cs.set_shard_id(1);
    cs.set_shard_ver(1);
    cs.set_sequence(10);
    let split = cs.mut_split();
    split.mut_keys().push(b"key00000032".to_vec());
    for id in [1, 2] {
        split.mut_new_shards().push(kvenginepb::Properties {
            shard_id: id,
            ..Default::default()
        });
    }
    engine.split(cs, 1, &[]).unwrap();

    // Both shards reference the same physical SST. Removing the selected
    // owner leaves the other shard available to the next capture.
    let manifest = engine.capture_cache_warmup();
    assert_eq!(manifest.tables.len(), 1);
    let group = &manifest.tables[0];
    assert_eq!(group.source.file, 700);
    assert_eq!(group.records[0].key, BlockCacheKey::new(42, 0));
    assert_eq!(group.records.len(), table.load_index(false).num_blocks());
    assert_eq!(manifest.capture.unmatched_source_bytes, 0);
    let weight = manifest.capture.selected_cache_bytes;
    assert!(engine.remove_shard(group.source.shard));
    let manifest = engine.capture_cache_warmup();
    assert_eq!(manifest.capture.selected_cache_bytes, weight);
    assert!(engine.remove_shard(manifest.tables[0].source.shard));
    let manifest = engine.capture_cache_warmup();
    assert!(manifest.tables.is_empty());
    assert_eq!(manifest.capture.unmatched_source_bytes, weight);
}

#[test]
fn test_filter_only_warmup_restores_residency_and_rejects_corruption() {
    use std::os::unix::fs::FileExt;

    use xorf::Filter;

    let dir = TempDir::new().unwrap();
    let path = table_file(&dir, NO_COMPRESSION, None);
    let (engine, table) = open_engine(&path, EncryptionState::Disabled);
    let key = table.filter_cache_key();
    let offset = table.filter_offset();
    table.get_filter();
    assert!(table.warmup_cached_index().is_none());
    let manifest = engine.capture_cache_warmup();
    assert_eq!(manifest.capture.selected_filters, 1);
    assert_eq!(manifest.capture.selected_blocks, 0);
    assert_eq!(manifest.tables[0].records.len(), 1);
    drop((table, engine));

    // A filter-only table needs neither index IO nor data-block IO.
    let (engine, table) = open_engine(&path, EncryptionState::Disabled);
    let report = replay(&engine, manifest).unwrap();
    assert_eq!(report.read_operations, 1);
    assert_eq!(report.completed_filters, 1);
    assert_eq!(report.completed_blocks, 0);
    assert!(engine.cache_warmup_ready());
    assert!(table.warmup_cached_index().is_none());
    let Some(CacheItem::Filter(filter)) = engine.cache.peek_warmup(&key) else {
        panic!("filter was not restored");
    };
    assert!(filter.contains(&farmhash::fingerprint64(b"key00000000")));
    drop(filter);
    populate(&table);
    let manifest = engine.capture_cache_warmup();
    let records = manifest.tables[0].records.len();
    assert!(manifest.capture.selected_blocks > 0);
    drop((table, engine));

    // A failed filter also prevents its data blocks from counting as ready.
    let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    file.write_at(&[255; 4], offset as u64).unwrap();
    let (engine, _) = open_engine(&path, EncryptionState::Disabled);
    let report = replay(&engine, manifest).unwrap();
    assert_eq!(report.failed_blocks, records as u64);
    assert_eq!(report.completed_blocks, 0);
    assert_eq!(report.warmed_weight, 0);
    assert!(!engine.cache_warmup_ready());
    assert!(path.exists());
}

#[test]
fn test_warmup_restores_data_when_filter_and_index_cannot_be_cached() {
    let dir = TempDir::new().unwrap();
    let path = write_table_file(
        &dir,
        Builder::new(700, 2048, NO_COMPRESSION, 1, ChecksumType::Crc32, None),
        200_000,
    );

    // Capture both data and a filter that fit the original cache.
    let (engine, table) = open_engine(&path, EncryptionState::Disabled);
    engine.cache.set_capacity(32 << 20).unwrap();
    let index = table.load_index(true);
    table
        .load_block(&index, 0, &mut Vec::new(), &mut Vec::new(), true)
        .unwrap();
    let filter_key = table.filter_cache_key();
    let filter_weight =
        BlockCache::warmup_payload_weight(CacheItem::Filter(table.get_filter()).size());
    let manifest = engine.capture_cache_warmup();
    assert_eq!(manifest.capture.selected_filters, 1);
    assert!(manifest.capture.selected_blocks > 0);
    drop((table, engine));

    // A smaller cache rejects both metadata entries but still holds data blocks.
    let (engine, table) = open_engine(&path, EncryptionState::Disabled);
    engine.cache.set_capacity(2 << 20).unwrap();
    // The old flat manifest still decodes after downsizing. A missing stats
    // field is valid for hints written before source coverage was recorded.
    let mut disk = serde_json::to_value(manifest).unwrap();
    disk["capture"]
        .as_object_mut()
        .unwrap()
        .remove("unmatched_source_bytes");
    let manifest: CacheWarmupManifest = serde_json::from_value(disk).unwrap();
    assert!(filter_weight > engine.cache.warmup_limits().1);
    let expected = manifest.capture.selected_cache_bytes - filter_weight;
    let report = replay(&engine, manifest).unwrap();
    assert!(engine.cache.peek_warmup(&filter_key).is_none());
    assert!(table.warmup_cached_index().is_none());
    assert_eq!(report.failed_blocks, 0);
    assert_eq!(report.completed_filters, 0);
    assert!(report.completed_blocks > 0);
    assert_eq!(report.planned_weight, Some(expected));
    assert!(engine.cache_warmup_ready());

    // A second shutdown still captures the replayed blocks when even the
    // backing index is unreadable. The open file descriptor sees the truncation.
    fs::File::create(&path).unwrap();
    let captured = engine.capture_cache_warmup();
    assert!(captured.capture.selected_blocks > 0);
    assert_eq!(
        captured.capture.selected_cache_bytes,
        engine.cache.weighted_size()
    );
    assert!(table.warmup_cached_index().is_none());
}

#[test]
fn test_pending_cmek_replays_only_with_a_cached_key() {
    use cloud_encryption::{
        EncryptionKeyManager, build_test_encryption_meta,
        current_data_key_from_encryption_meta_bytes, encryption_state_from_meta_bytes,
    };
    use protobuf::Message;

    let (meta, key) = futures::executor::block_on(build_test_encryption_meta(42));
    let bytes = meta.write_to_bytes().unwrap();
    let manager = Arc::new(EncryptionKeyManager::new());
    let pending = encryption_state_from_meta_bytes(manager.clone(), &bytes, Some(42));
    let dir = TempDir::new().unwrap();
    let path = table_file(&dir, NO_COMPRESSION, Some(key.clone()));
    let (old, table) = open_engine(&path, EncryptionState::Ready(key));
    populate(&table);
    let hint = old.capture_cache_warmup();
    let (engine, _) = open_engine(&path, pending);
    let cold = replay(&engine, hint.clone()).unwrap();
    assert_eq!((cold.read_operations, cold.planned_weight), (0, Some(0)));
    assert!(engine.cache_warmup_ready());

    current_data_key_from_encryption_meta_bytes(manager, &bytes, Some(42)).unwrap();
    let expected = hint.capture.selected_cache_bytes;
    let warm = replay(&engine, hint).unwrap();
    assert!(warm.completed_blocks > 0);
    assert_eq!(warm.planned_weight, Some(expected));
    assert!(warm.mostly_warmed());
}

#[test]
fn test_replay_rejects_stale_identity_and_wrong_block_lengths() {
    let dir = TempDir::new().unwrap();
    let path = table_file(&dir, ZSTD_COMPRESSION, None);
    let (engine, table) = open_engine(&path, EncryptionState::Disabled);
    table.load_index(true);
    assert!(engine.capture_cache_warmup().tables.is_empty());
    populate(&table);
    let manifest = engine.capture_cache_warmup();
    let mut stale = manifest.clone();
    stale.engine += 1;
    replay(&engine, stale).unwrap_err();
    let mut stale = manifest.clone();
    stale.tables[0].source.incarnation += 1;
    let report = replay(&engine, stale).unwrap();
    assert_eq!(report.read_bytes, 0);
    assert_eq!(report.planned_weight, Some(0));
    // An unchanged file may move during replay; later validations use its new slot.
    let mut source = manifest.tables[0].source.clone();
    install_table(&engine, table.clone(), 2);
    assert_eq!(source.resolve(&engine).unwrap().id(), table.id());
    assert_eq!((source.level, source.table_slot), (1, 0));
    let mut malformed = manifest;
    for record in &mut malformed.tables[0].records {
        record.decoded_len += 1;
    }
    let report = replay(&engine, malformed).unwrap();
    assert_eq!(report.completed_blocks, 0);
    assert!(report.failed_blocks > 0);
    assert!(!engine.cache_warmup_ready());
}

#[test]
fn test_corrupt_warmup_data_and_index_leave_local_file_intact() {
    use std::os::unix::fs::FileExt;

    use byteorder::{ByteOrder, LittleEndian};
    let dir = TempDir::new().unwrap();
    let path = table_file(&dir, LZ4_COMPRESSION, None);
    let (engine, table) = open_engine(&path, EncryptionState::Disabled);
    populate(&table);
    let manifest = engine.capture_cache_warmup();
    let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    let index = table.load_index(false);
    let (_, offset, _) = table
        .warmup_block_location(&index, manifest.tables[0].records[0].position.unwrap())
        .unwrap();
    file.write_at(&[255; 4], offset as u64).unwrap();
    // Reopen with an empty cache so replay reads the damaged file.
    drop((table, engine));
    let (engine, table) = open_engine(&path, EncryptionState::Disabled);
    let report = replay(&engine, manifest).unwrap();
    assert!(report.failed_blocks > 0);
    assert!(path.exists());

    // Even a checksum-valid index must have valid physical block addresses.
    let mut raw = table
        .file()
        .read(
            table.index_offset() as u64,
            table.current_index_size() as usize,
        )
        .unwrap()
        .to_vec();
    let first_current_offset = 12 + index.num_blocks() * 4 + 12;
    LittleEndian::write_u32(&mut raw[first_current_offset..], u32::MAX);
    let checksum = ChecksumType::Crc32.checksum(&raw[4..]);
    LittleEndian::write_u32(&mut raw[..4], checksum);
    assert!(matches!(
        table.warmup_decode_index(raw.into()),
        Err(table::Error::InvalidFileSize)
    ));
    assert!(path.exists());
}
