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
    let state = engine.startup_cache_warmup.get_or_init(|| StartupWarmup {
        started: Instant::now(),
        timeout: STARTUP_TIMEOUT,
        report: Arc::new(Mutex::new(WarmupReport::default())),
        manifest_lock: Mutex::new(()),
    });
    *state.report.lock() = WarmupReport {
        worker_running: true,
        ..Default::default()
    };
    engine.replay_cache_warmup(manifest)
}

fn table_file(dir: &TempDir, compression: u8, key: Option<EncryptionKey>) -> std::path::PathBuf {
    write_table_file(
        dir,
        Builder::new(700, 256, compression, 1, ChecksumType::Crc32, key),
        64,
        &[42; 64],
    )
}

fn write_table_file(
    dir: &TempDir,
    mut builder: Builder,
    keys: usize,
    payload: &[u8],
) -> std::path::PathBuf {
    for n in 0..keys {
        let key = format!("key{n:08}");
        let value = Value::new_with_meta_version(0, 1, 0, payload);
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
    let shard = engine.get_shard(1).unwrap();
    let data = shard.get_data();
    let mut cfs = data.cfs.clone();
    let mut cf = ShardCfBuilder::new(WRITE_CF);
    cf.add_table(table.clone(), 1);
    cfs[WRITE_CF] = cf.build();
    let mut data = ShardDataBuilder::new(data);
    data.set_cfs(cfs);
    shard.set_data(data.build());
    (engine, table)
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
fn test_warmup_concurrency_defaults_and_override() {
    for (cores, expected) in [(0.5, 1), (8.0, 1), (8.5, 2), (16.0, 2), (64.0, 4)] {
        assert_eq!(warmup_concurrency(0, cores), expected);
    }
    let config: crate::config::Config =
        serde_json::from_str(r#"{"cache-warmup-concurrency":6}"#).unwrap();
    assert_eq!(warmup_concurrency(config.cache_warmup_concurrency, 8.0), 6);
}

#[test]
fn test_startup_warmup_requires_majority_or_deadline() {
    let report = Arc::new(Mutex::new(WarmupReport {
        worker_running: true,
        planned_weight: 1000,
        warmed_weight: 899,
        ..Default::default()
    }));
    let mut state = StartupWarmup {
        started: Instant::now(),
        timeout: STARTUP_TIMEOUT,
        report: report.clone(),
        manifest_lock: Mutex::new(()),
    };
    assert!(!state.ready());
    report.lock().warmed_weight = 900;
    assert!(state.ready()); // A remaining blocked read does not hold admission.
    report.lock().warmed_weight = 0;
    report.lock().worker_running = false;
    assert!(!state.ready()); // Failed work must not turn completion into early admission.
    report.lock().planned_weight = 0;
    assert!(state.ready()); // No usable hint needs no warmup.
    report.lock().planned_weight = 1000;
    state.started -= STARTUP_TIMEOUT;
    assert!(state.ready()); // Deadline is independent of worker completion.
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
            drop(table);
            drop(engine);

            // Reopen the same immutable file with a fresh engine and empty cache.
            let (engine, table) = open_engine(&path, state);
            assert!(table.warmup_cached_index().is_none());
            let quick = replay(&engine, manifest.clone()).unwrap();
            assert_eq!(quick.failed_blocks, 0);
            assert!(quick.mostly_warmed());
            assert_eq!(quick.completed_filters, 1);
            let (filter_key, ..) = table.warmup_filter_location();
            assert!(matches!(
                engine.cache.peek_warmup(&filter_key),
                Some(CacheItem::Filter(_))
            ));
            assert!(!quick.worker_running);
            let resident_weight: u64 = manifest
                .tables
                .iter()
                .flat_map(|task| &task.records)
                .filter(|record| engine.cache.peek_warmup(&record.key).is_some())
                .map(|record| BlockCache::warmup_payload_weight(record.decoded_len))
                .sum();
            assert!(resident_weight >= quick.planned_weight - quick.planned_weight / 10);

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
        &[42; 64],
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
    let (key, offset, length) = table.warmup_filter_location();
    let raw = table.file().read(offset as u64, length).unwrap();
    let item = table.warmup_decode_filter(raw).unwrap();
    engine.cache.publish_warmup(key, item);
    assert!(table.warmup_cached_index().is_none());
    let manifest = engine.capture_cache_warmup();
    assert_eq!(manifest.capture.selected_filters, 1);
    assert_eq!(manifest.capture.selected_blocks, 0);
    assert_eq!(manifest.tables[0].records.len(), 1);
    drop(table);
    drop(engine);

    // A filter-only table needs neither index IO nor data-block IO.
    let (engine, table) = open_engine(&path, EncryptionState::Disabled);
    let restored = serde_json::from_slice(&serde_json::to_vec(&manifest).unwrap()).unwrap();
    let report = replay(&engine, restored).unwrap();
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
    drop(table);
    drop(engine);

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
        &[42; 64],
    );

    // Capture both data and a filter that fit the original cache.
    let (engine, table) = open_engine(&path, EncryptionState::Disabled);
    engine.cache.set_capacity(32 << 20).unwrap();
    populate(&table);
    let (filter_key, offset, length) = table.warmup_filter_location();
    let item = table
        .warmup_decode_filter(table.file().read(offset as u64, length).unwrap())
        .unwrap();
    let filter_weight = BlockCache::warmup_payload_weight(item.size());
    engine.cache.publish_warmup(filter_key, item);
    let manifest = engine.capture_cache_warmup();
    assert_eq!(manifest.capture.selected_filters, 1);
    assert!(manifest.capture.selected_blocks > 0);
    drop(table);
    drop(engine);

    // A smaller cache rejects both metadata entries but still holds data blocks.
    let (engine, table) = open_engine(&path, EncryptionState::Disabled);
    engine.cache.set_capacity(2 << 20).unwrap();
    let report = replay(&engine, manifest).unwrap();
    assert!(engine.cache.peek_warmup(&filter_key).is_none());
    assert!(table.warmup_cached_index().is_none());
    assert_eq!(report.failed_blocks, 0);
    assert_eq!(report.completed_filters, 0);
    assert!(report.completed_blocks > 0);
    assert_eq!(report.warmed_weight, report.planned_weight - filter_weight);
    // The rejected filter remains missing from progress, not counted as warm.
    assert!(!engine.cache_warmup_ready());

    // A second shutdown still captures the replayed blocks when even the
    // backing index is unreadable. The open file descriptor sees the truncation.
    fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(0)
        .unwrap();
    let captured = engine.capture_cache_warmup();
    assert!(captured.capture.selected_blocks > 0);
    assert_eq!(
        captured.capture.selected_cache_bytes,
        engine.cache.weighted_size()
    );
    assert!(table.warmup_cached_index().is_none());
}

#[test]
fn test_pending_key_warmup_skips_reads_and_startup_weight() {
    let dir = TempDir::new().unwrap();
    let key = MasterKey::new(&[7; 32])
        .generate_encryption_key_v2()
        .with_key_id(7)
        .unwrap();
    let path = table_file(&dir, NO_COMPRESSION, Some(key.clone()));
    let (engine, table) = open_engine(&path, EncryptionState::Ready(key));
    populate(&table);
    let manifest = engine.capture_cache_warmup();
    drop(table);
    drop(engine);

    // CMEK recovery opens tables Pending; warmup must not try to resolve keys.
    let pending = EncryptionState::Pending {
        keyspace_id: 42,
        data_key_id: 7,
        encryption_meta: Arc::new(kvenginepb::EncryptionMeta::default()),
        key_manager: Arc::new(cloud_encryption::EncryptionKeyManager::new()),
    };
    let (engine, _) = open_engine(&path, pending);
    let report = replay(&engine, manifest).unwrap();
    assert_eq!(report.read_operations, 0);
    assert_eq!(report.planned_weight, 0);
    assert!(engine.cache_warmup_ready());
}

#[test]
fn test_replay_rejects_stale_identity_and_wrong_block_lengths() {
    let dir = TempDir::new().unwrap();
    let path = table_file(&dir, ZSTD_COMPRESSION, None);
    let (engine, table) = open_engine(&path, EncryptionState::Disabled);
    assert!(engine.capture_cache_warmup().tables.is_empty());
    table.load_index(true);
    assert!(engine.capture_cache_warmup().tables.is_empty());
    populate(&table);
    let manifest = engine.capture_cache_warmup();
    let mut stale = manifest.clone();
    stale.engine += 1;
    replay(&engine, stale).unwrap_err();
    let mut stale = manifest.clone();
    for task in &mut stale.tables {
        task.source.incarnation += 1;
    }
    let report = replay(&engine, stale).unwrap();
    assert_eq!(report.read_bytes, 0);
    assert_eq!(report.planned_weight, 0);
    // Cached bytes must not turn a stale source into successful publication.
    let record = &manifest.tables[0].records[0];
    let mut source = manifest.tables[0].source.clone();
    source.incarnation += 1;
    let runner = Replay {
        engine: engine.engine.clone(),
        started: Instant::now(),
        timeout: STARTUP_TIMEOUT,
        report: engine.startup_cache_warmup.get().unwrap().report.clone(),
        pending: Mutex::new(VecDeque::new()),
    };
    assert!(!runner.publish(
        &source,
        record.key,
        engine.cache.peek_warmup(&record.key).unwrap()
    ));
    assert_eq!(runner.report.lock().stale_blocks, 1);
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
fn test_manifest_preserves_records_across_downsized_restart() {
    let dir = TempDir::new().unwrap();
    let blocks = 1024;
    let path = write_table_file(
        &dir,
        Builder::new(700, 1, NO_COMPRESSION, 1, ChecksumType::Crc32, None),
        blocks,
        &[42; 16],
    );
    let (engine, table) = open_engine(&path, EncryptionState::Disabled);
    engine.cache.set_capacity(1 << 20).unwrap();
    populate(&table);
    let manifest = engine.capture_cache_warmup();
    assert_eq!(manifest.capture.selected_blocks, blocks);
    assert_eq!(manifest.tables.len(), 1);
    assert_eq!(manifest.tables[0].records.len(), blocks);

    // The flat disk format still loads, grouping sources without dropping records.
    let mut encoded = serde_json::to_value(&manifest).unwrap();
    assert_eq!(encoded["records"].as_array().unwrap().len(), blocks);
    assert_eq!(encoded["records"][0]["source"]["file"], 700);
    // Read a capture written before unresolved source weights were reported.
    encoded["capture"]
        .as_object_mut()
        .unwrap()
        .remove("unmatched_source_bytes");
    encoded["capture"]["truncated"] = true.into(); // Ignored field from older hints.
    let mut other = encoded["records"][0].clone();
    other["source"]["file"] = 701.into();
    encoded["records"].as_array_mut().unwrap().push(other);
    let mut loaded: CacheWarmupManifest = serde_json::from_value(encoded).unwrap();
    assert_eq!(loaded.tables.len(), 2);
    assert_eq!(loaded.tables[0].records.len(), blocks);
    assert_eq!(loaded.tables.pop_back().unwrap().source.file, 701);

    let expected_weight = manifest.capture.selected_cache_bytes;
    let (restored, _) = open_engine(&path, EncryptionState::Disabled);
    restored.cache.set_capacity(512 << 10).unwrap();
    let manifest_path = restored.opts.local_dirs[0].join(MANIFEST_FILE);
    serde_json::to_writer(
        BufWriter::new(fs::File::create(&manifest_path).unwrap()),
        &loaded,
    )
    .unwrap();
    drop(table);
    drop(engine);
    restored.start_cache_warmup();
    let state = restored.startup_cache_warmup.get().unwrap();
    while state.report.lock().worker_running {
        assert!(state.started.elapsed() < Duration::from_secs(30));
        thread::sleep(Duration::from_millis(10));
    }
    let report = state.report.lock();
    assert_eq!(report.failed_blocks, 0);
    assert_eq!(report.planned_weight, expected_weight);
    assert!(report.completed_blocks >= (blocks * 9 / 10) as u64);
    assert!(report.mostly_warmed());
    drop(report);

    // A delayed startup loader must leave the shutdown snapshot untouched.
    restored.shutting_down.store(true, Ordering::Release);
    restored.save_cache_warmup().unwrap();
    restored.restore_cache_warmup().unwrap();
    assert!(restored.opts.local_dirs[0].join(MANIFEST_FILE).exists());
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
    drop(table);
    drop(engine);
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
    assert!(table.warmup_decode_index(raw.into()).is_err());
    assert!(path.exists());
}

#[test]
fn test_warmup_pins_local_backing_across_auto_ia_transition() {
    use crate::{
        ia::{ia_auto_file::IaAutoFile, ia_file::IaFile, util::IaManagerOptionsBuilder},
        table::file::InMemFile,
    };
    let dir = TempDir::new().unwrap();
    let path = table_file(&dir, NO_COMPRESSION, None);
    let (engine, table) = open_engine(&path, EncryptionState::Disabled);
    let local = table.file().clone();
    let manager = engine.new_ia_manager(IaManagerOptionsBuilder::default().build().unwrap());
    let offset = u64::from(table.footer().meta_offset());
    let meta = local
        .read(offset, (local.size() - offset) as usize)
        .unwrap();
    let meta = Arc::new(InMemFile::new(table.id(), meta));
    let ia = IaFile::open_for_sst(table.id(), meta, manager, None, false).unwrap();
    let auto = Arc::new(IaAutoFile::new(
        ia,
        Some(local.clone()),
        0,
        Default::default(),
    ));
    let table = SsTable::new(
        auto.clone(),
        engine.cache.clone(),
        EncryptionState::Disabled,
    )
    .unwrap();
    let pinned = table.warmup_local_file().unwrap();
    auto.transit_to_ia();
    assert!(table.warmup_local_file().is_none());
    // The read remains local after the wrapper has lost its local backing.
    assert_eq!(pinned.read(0, 16).unwrap(), local.read(0, 16).unwrap());
}
