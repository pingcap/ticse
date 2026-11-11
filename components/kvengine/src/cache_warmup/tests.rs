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

fn limits() -> CaptureLimits {
    CaptureLimits {
        shards: 2,
        tables: 16,
        index_entries: 1024,
        manifest_bytes: 64 << 10,
        timeout: Duration::from_secs(1),
    }
}

fn budget() -> WarmupBudget {
    WarmupBudget {
        read_bytes: 4 << 20,
        read_operations: 1024,
        memory_bytes: 8 << 20,
        cache_bytes: 4 << 20,
        bytes_per_second: 128 << 20,
        timeout: Duration::from_secs(2),
    }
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
fn test_startup_warmup_admits_majority_completion_and_deadline() {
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
    assert!(state.ready()); // Exhausted/failed work does not wait out the timer.
    report.lock().worker_running = true;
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
            let manifest = engine.capture_cache_warmup(&[1], &limits()).unwrap();
            assert!(manifest.capture.selected_blocks > 1);
            drop(table);
            drop(engine);

            // Reopen the same immutable file with a fresh engine and empty cache.
            let (engine, table) = open_engine(&path, state);
            assert!(table.warmup_cached_index().is_none());
            let quick = engine
                .replay_cache_warmup(manifest.clone(), WarmupMode::QuickCache, budget())
                .unwrap();
            assert_eq!(quick.failed_blocks, 0);
            assert_eq!(quick.completed_blocks as usize, manifest.records.len());
            assert_eq!(quick.inserted_items, quick.completed_blocks + 1);
            assert!(!quick.worker_running);
            for record in &manifest.records {
                assert!(engine.cache.peek_warmup(&record.key).is_some());
            }
        }
    }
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
    let manifest = engine.capture_cache_warmup(&[1], &limits()).unwrap();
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
    engine
        .startup_cache_warmup
        .set(StartupWarmup {
            started: Instant::now(),
            timeout: STARTUP_TIMEOUT,
            report: Arc::new(Mutex::new(WarmupReport {
                worker_running: true,
                ..Default::default()
            })),
        })
        .ok()
        .unwrap();
    for startup in [false, true] {
        let report = engine
            .replay_cache_warmup_inner(manifest.clone(), WarmupMode::QuickCache, budget(), startup)
            .unwrap();
        assert_eq!(report.read_operations, 0);
        assert_eq!(report.read_bytes, 0);
        assert_eq!(report.planned_weight, 0);
        assert_eq!(report.inserted_items, 0);
        assert!(!report.worker_running);
    }
    assert!(engine.cache_warmup_ready());

    // OS-only replay does not decode data and still works without a ready key.
    let report = engine
        .replay_cache_warmup(manifest.clone(), WarmupMode::OsOnly, budget())
        .unwrap();
    assert_eq!(report.read_bytes, manifest.capture.selected_read_bytes);
    assert_eq!(report.completed_blocks as usize, manifest.records.len());
}

#[test]
fn test_capture_limits_include_misses_and_records() {
    let dir = TempDir::new().unwrap();
    let path = table_file(&dir, NO_COMPRESSION, None);
    let (engine, table) = open_engine(&path, EncryptionState::Disabled);
    let mut limit = limits();
    let empty = engine.capture_cache_warmup(&[1], &limit).unwrap();
    assert_eq!(empty.capture.indexes, 0);
    table.load_index(true);
    limit.index_entries = 2;
    let empty = engine.capture_cache_warmup(&[1], &limit).unwrap();
    assert_eq!(empty.capture.index_entries, 2);
    assert!(empty.capture.limit_reached);
    assert!(empty.records.is_empty());
    populate(&table);
    limit = limits();
    limit.manifest_bytes = CAPTURE_BYTES_PER_RECORD;
    let one = engine.capture_cache_warmup(&[1], &limit).unwrap();
    assert_eq!(one.records.len(), 1);
    assert!(one.capture.limit_reached);
    let (_, _, length) = table
        .warmup_block_location(&table.load_index(false), 0)
        .unwrap();
    assert_eq!(
        one.capture.selected_read_bytes,
        table.current_index_size() + length as u64
    );
}

#[test]
fn test_replay_rejects_stale_identity_and_bounds_allocations() {
    let dir = TempDir::new().unwrap();
    let path = table_file(&dir, ZSTD_COMPRESSION, None);
    let (engine, table) = open_engine(&path, EncryptionState::Disabled);
    populate(&table);
    let manifest = engine.capture_cache_warmup(&[1], &limits()).unwrap();
    let replay = |plan, budget| engine.replay_cache_warmup(plan, WarmupMode::QuickCache, budget);
    let mut stale = manifest.clone();
    stale.engine += 1;
    replay(stale, budget()).unwrap_err();
    let mut stale = manifest.clone();
    for record in &mut stale.records {
        record.source.incarnation += 1;
    }
    let report = replay(stale, budget()).unwrap();
    assert_eq!(report.read_bytes, 0);
    assert_eq!(report.stale_blocks as usize, manifest.records.len());
    let mut malformed = manifest.clone();
    for record in &mut malformed.records {
        record.decoded_len = usize::MAX;
    }
    let report = replay(malformed, budget()).unwrap();
    assert!(report.budget_exhausted);
    assert_eq!(report.completed_blocks, 0);
    let mut small = budget();
    small.read_bytes = table.current_index_size() - 1;
    let report = replay(manifest.clone(), small).unwrap();
    assert_eq!(report.read_bytes, 0);
    assert!(report.budget_exhausted);
    let mut slow = budget();
    slow.bytes_per_second = 1;
    slow.timeout = Duration::from_millis(20);
    let started = Instant::now();
    let report = replay(manifest, slow).unwrap();
    assert!(report.timed_out);
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(report.inserted_items, 0);
}

#[test]
fn test_corrupt_warmup_data_and_index_leave_local_file_intact() {
    use std::os::unix::fs::FileExt;

    use byteorder::{ByteOrder, LittleEndian};
    let dir = TempDir::new().unwrap();
    let path = table_file(&dir, LZ4_COMPRESSION, None);
    let (engine, table) = open_engine(&path, EncryptionState::Disabled);
    populate(&table);
    let manifest = engine.capture_cache_warmup(&[1], &limits()).unwrap();
    let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    let index = table.load_index(false);
    let (_, offset, _) = table
        .warmup_block_location(&index, manifest.records[0].position)
        .unwrap();
    file.write_at(&[255; 4], offset as u64).unwrap();
    let report = engine
        .replay_cache_warmup(manifest, WarmupMode::QuickCache, budget())
        .unwrap();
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
