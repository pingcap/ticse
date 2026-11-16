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
    });
    *state.report.lock() = WarmupReport {
        worker_running: true,
        ..Default::default()
    };
    engine.replay_cache_warmup(manifest)
}

fn table_file(dir: &TempDir, compression: u8, key: Option<EncryptionKey>) -> std::path::PathBuf {
    let mut builder = Builder::new(700, 256, compression, 1, ChecksumType::Crc32, key);
    for n in 0..64 {
        let key = format!("key{n:04}");
        let value = Value::new_with_meta_version(0, 1, 0, &[42; 64]);
        builder
            .add(InnerKey::from_inner_buf(key.as_bytes()), &value, None)
            .unwrap();
    }
    let mut bytes = Vec::new();
    builder.finish(0, &mut bytes).unwrap();
    let path = dir.path().join("700.sst");
    std::fs::write(&path, bytes).unwrap();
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
fn test_warmup_workers_share_memory() {
    use std::sync::mpsc;

    let (engine, _) = new_test_engine();
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("read-buffer");
    std::fs::write(&path, vec![0; 1 << 20]).unwrap();
    let file = LocalFile::open(701, path).unwrap();
    let replay = Replay {
        engine: engine.clone(),
        started: Instant::now(),
        timeout: Duration::from_secs(5),
        report: Arc::new(Mutex::new(WarmupReport::default())),
        memory: MemoryLimiter::new(130 << 20, None),
        records: Vec::new(),
        next: Mutex::new(0),
    };
    let held = replay.memory.acquire(130 << 20).unwrap();
    let mut releases = Vec::new();
    let (tx, rx) = mpsc::channel();
    thread::scope(|scope| {
        for _ in 0..2 {
            let tx = tx.clone();
            let replay = &replay;
            let (release_tx, release_rx) = mpsc::channel();
            releases.push(release_tx);
            let file = &file;
            scope.spawn(move || {
                // A single allocation may exceed the former 64 MiB cap.
                let _memory = replay.reserve_memory(65 << 20).unwrap();
                tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(2)).unwrap();
                replay.read(file, 0, 1 << 20).unwrap();
            });
        }
        assert!(rx.recv_timeout(Duration::from_millis(20)).is_err());
        drop(held);
        for _ in 0..2 {
            rx.recv_timeout(Duration::from_secs(1)).unwrap();
        }
        assert_eq!(replay.memory.used(), 130 << 20);
        for release in releases {
            release.send(()).unwrap();
        }
    });
    assert_eq!(replay.memory.used(), 0);
    assert_eq!(replay.report.lock().read_operations, 2);
    assert_eq!(replay.report.lock().read_bytes, 2 << 20);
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
            assert_eq!(quick.inserted_items, quick.completed_blocks + 2);
            let (filter_key, ..) = table.warmup_filter_location();
            assert!(matches!(
                engine.cache.peek_warmup(&filter_key),
                Some(CacheItem::Filter(_))
            ));
            assert!(!quick.worker_running);
            let resident_weight: u64 = manifest
                .records
                .iter()
                .filter(|record| engine.cache.peek_warmup(&record.key).is_some())
                .map(|record| BlockCache::warmup_payload_weight(record.decoded_len))
                .sum();
            assert!(resident_weight >= quick.planned_weight - quick.planned_weight / 10);

            // Foreground reads can populate the cache before warmup reaches it.
            populate(&table);
            let cached = replay(&engine, manifest).unwrap();
            assert_eq!(cached.read_operations, 0);
            assert_eq!(cached.failed_blocks, 0);
            assert!(cached.mostly_warmed());
        }
    }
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
    assert!(engine.cache.publish_warmup(key, item));
    assert!(table.warmup_cached_index().is_none());
    let manifest = engine.capture_cache_warmup();
    assert_eq!(manifest.capture.selected_filters, 1);
    assert_eq!(manifest.capture.selected_blocks, 0);
    assert_eq!(manifest.records.len(), 1);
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
    assert!(filter.contains(&farmhash::fingerprint64(b"key0000")));
    drop(filter);
    populate(&table);
    let manifest = engine.capture_cache_warmup();
    let records = manifest.records.len();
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
    let path = dir.path().join("700.sst");
    let mut builder = Builder::new(700, 2048, NO_COMPRESSION, 1, ChecksumType::Crc32, None);
    for n in 0..200_000 {
        let key = format!("key{n:08}");
        builder
            .add(
                InnerKey::from_inner_buf(key.as_bytes()),
                &Value::new_with_meta_version(0, 1, 0, &[42; 64]),
                None,
            )
            .unwrap();
    }
    let mut bytes = Vec::new();
    builder.finish(0, &mut bytes).unwrap();
    std::fs::write(&path, bytes).unwrap();

    // Capture both data and a filter that fit the original cache.
    let (engine, table) = open_engine(&path, EncryptionState::Disabled);
    engine.cache.set_capacity(32 << 20).unwrap();
    populate(&table);
    let (filter_key, offset, length) = table.warmup_filter_location();
    let item = table
        .warmup_decode_filter(table.file().read(offset as u64, length).unwrap())
        .unwrap();
    let filter_weight = BlockCache::warmup_weight(&filter_key, &item);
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
    assert_eq!(report.inserted_items, 0);
    assert!(engine.cache_warmup_ready());
}

#[test]
fn test_replay_rejects_stale_identity_and_wrong_block_lengths() {
    let dir = TempDir::new().unwrap();
    let path = table_file(&dir, ZSTD_COMPRESSION, None);
    let (engine, table) = open_engine(&path, EncryptionState::Disabled);
    assert!(engine.capture_cache_warmup().records.is_empty());
    table.load_index(true);
    assert!(engine.capture_cache_warmup().records.is_empty());
    populate(&table);
    let manifest = engine.capture_cache_warmup();
    let mut stale = manifest.clone();
    stale.engine += 1;
    replay(&engine, stale).unwrap_err();
    let mut stale = manifest.clone();
    for record in &mut stale.records {
        record.source.incarnation += 1;
    }
    let report = replay(&engine, stale).unwrap();
    assert_eq!(report.read_bytes, 0);
    assert_eq!(report.planned_weight, 0);
    let mut malformed = manifest;
    for record in &mut malformed.records {
        record.decoded_len += 1;
    }
    let report = replay(&engine, malformed).unwrap();
    assert_eq!(report.completed_blocks, 0);
    assert!(report.failed_blocks > 0);
    assert!(!engine.cache_warmup_ready());
}

#[test]
fn test_capture_and_restore_large_manifest_without_truncation() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("700.sst");
    let blocks = 400_000;
    let mut builder = Builder::new(700, 1, NO_COMPRESSION, 1, ChecksumType::Crc32, None);
    for n in 0..blocks {
        let key = format!("key{n:08}");
        builder
            .add(
                InnerKey::from_inner_buf(key.as_bytes()),
                &Value::new_with_meta_version(0, 1, 0, &[42; 16]),
                None,
            )
            .unwrap();
    }
    let mut bytes = Vec::new();
    builder.finish(0, &mut bytes).unwrap();
    fs::write(&path, bytes).unwrap();
    drop(builder);

    let (engine, table) = open_engine(&path, EncryptionState::Disabled);
    // Keep the large index resident alongside many tiny blocks.
    engine.cache.set_capacity(128 << 30).unwrap();
    populate(&table);
    engine.start_cache_warmup();
    let state = engine.startup_cache_warmup.get().unwrap();
    while state.report.lock().worker_running {
        assert!(state.started.elapsed() < Duration::from_secs(30));
        thread::sleep(Duration::from_millis(10));
    }
    engine.save_cache_warmup().unwrap();
    let manifest_path = engine.opts.local_dirs[0].join(MANIFEST_FILE);
    assert!(fs::metadata(&manifest_path).unwrap().len() > 64 << 20);
    let manifest: CacheWarmupManifest =
        serde_json::from_reader(BufReader::new(fs::File::open(&manifest_path).unwrap())).unwrap();
    assert_eq!(manifest.capture.selected_blocks, blocks);
    assert_eq!(manifest.records.len(), blocks);
    drop(manifest);

    let (restored, _) = open_engine(&path, EncryptionState::Disabled);
    restored.cache.set_capacity(128 << 30).unwrap();
    fs::rename(
        manifest_path,
        restored.opts.local_dirs[0].join(MANIFEST_FILE),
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
    assert!(report.completed_blocks >= (blocks * 9 / 10) as u64);
    assert!(report.mostly_warmed());
}

#[test]
fn test_startup_warmup_restores_over_256_mib_before_admission() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("700.sst");
    let mut builder = Builder::new(700, 1 << 20, NO_COMPRESSION, 1, ChecksumType::Crc32, None);
    let payload = vec![42; 64 << 10];
    for n in 0..5120 {
        let key = format!("key{n:06}");
        builder
            .add(
                InnerKey::from_inner_buf(key.as_bytes()),
                &Value::new_with_meta_version(0, 1, 0, &payload),
                None,
            )
            .unwrap();
    }
    let mut bytes = Vec::new();
    builder.finish(0, &mut bytes).unwrap();
    std::fs::write(&path, &bytes).unwrap();
    drop(bytes);
    drop(builder);
    let (engine, table) = open_engine(&path, EncryptionState::Disabled);
    engine.cache.set_capacity(2 << 30).unwrap();
    populate(&table);
    let manifest = engine.capture_cache_warmup();
    assert!(manifest.capture.selected_cache_bytes > 300 << 20);
    drop(table);
    drop(engine);

    // Exercise the real startup path with a cold cache and a persisted hint.
    let (engine, _) = open_engine(&path, EncryptionState::Disabled);
    engine.cache.set_capacity(2 << 30).unwrap();
    std::fs::write(
        engine.opts.local_dirs[0].join(MANIFEST_FILE),
        serde_json::to_vec(&manifest).unwrap(),
    )
    .unwrap();
    engine.start_cache_warmup();
    let state = engine.startup_cache_warmup.get().unwrap();
    while state.report.lock().worker_running {
        assert!(state.started.elapsed() < Duration::from_secs(30));
        thread::sleep(Duration::from_millis(10));
    }
    let report = state.report.lock();
    assert!(report.read_bytes > 256 << 20);
    assert!(report.warmed_weight > 256 << 20);
    assert!(report.mostly_warmed());
    drop(report);
    assert!(engine.cache_warmup_ready());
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
        .warmup_block_location(&index, manifest.records[0].position.unwrap())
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
        dfs::FileType,
        ia::{ia_auto_file::IaAutoFile, ia_file::IaFile, util::IaManagerOptionsBuilder},
    };
    let dir = TempDir::new().unwrap();
    let path = table_file(&dir, NO_COMPRESSION, None);
    let (engine, table) = open_engine(&path, EncryptionState::Disabled);
    let local = table.file().clone();
    let manager = engine.new_ia_manager(IaManagerOptionsBuilder::default().build().unwrap());
    let ia = IaFile {
        id: 700,
        size: local.size(),
        ftype: FileType::Sst,
        table_meta_off: 0,
        segment_offsets: vec![0, local.size()],
        table_meta_file: local.clone(),
        mgr: manager,
        from_ia_region: false,
    };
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
