// Copyright 2025 PingCAP, Inc.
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

use std::{collections::HashMap, sync::Arc, thread, time::Duration};

use bytes::Bytes;
use tikv_util::time::Instant;
use txn_types::{ClusterGcStates, GcState, Lock, TimeStamp};

use crate::{
    EXTRA_CF, LOCK_CF, WRITE_CF, WriteBatch, dfs,
    shard::{ShardCf, ShardCfBuilder, ShardDataBuilder},
    table,
    table::{
        BIT_DELETE, ChecksumType, SnapVersion,
        file::InMemFile,
        sstable::{BlockCache, SsTable},
    },
    tests::{DEF_BLOCK_SIZE, TABLE_KEY_PREFIX, TestEngine, new_table, new_test_engine_opt},
};

fn install_write_cf_table(engine: &TestEngine, table: SsTable, level: usize) {
    let shard = engine.get_shard(1).unwrap();
    let mut write_cf_builder = ShardCfBuilder::new(WRITE_CF);
    write_cf_builder.add_table(table, level);

    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_cfs([
        write_cf_builder.build(),
        ShardCf::new(LOCK_CF),
        ShardCf::new(EXTRA_CF),
    ]);
    builder.set_persisted_version(SnapVersion::new(100, 100));
    shard.set_data(builder.build());
    shard.refresh_estimated_size_and_entries();
}

fn new_old_version_table(
    engine: &TestEngine,
    id: u64,
    begin: usize,
    end: usize,
    versions: &[u64],
) -> SsTable {
    assert!(versions.len() >= 2);
    let block_size = engine.opts.table_builder_options.block_size;
    let comp_tp = engine.opts.table_builder_options.compression_tps[0];
    let comp_lvl = engine.opts.table_builder_options.compression_lvl;

    let mut builder = table::sstable::builder::Builder::new(
        id,
        block_size,
        comp_tp,
        comp_lvl,
        ChecksumType::Crc32,
        None,
    );
    for i in begin..end {
        let key = engine.key_builder.i_to_inner_key(i);
        for version in versions {
            let value = format!("value-{i}-{version}");
            let val = table::Value::new_with_meta_version(0, *version, 0, value.as_bytes());
            builder.add(key.as_ref(), &val, None).unwrap();
        }
    }
    let mut data_buf = Vec::new();
    builder.finish(0, &mut data_buf).unwrap();
    let data = Bytes::from(data_buf);
    let opts = dfs::Options::default();
    let fs = engine.fs.as_ref();
    let data1 = data.clone();
    let runtime = fs.get_runtime();
    runtime.block_on(fs.create(id, data1, opts)).unwrap();
    let file = InMemFile::new(id, data);
    SsTable::new(
        Arc::new(file),
        BlockCache::None,
        cloud_encryption::EncryptionState::Disabled,
    )
    .unwrap()
}

#[test]
fn test_compaction_old_data_triggers_when_thresholds_pass() {
    ::test_util::init_log_for_test();
    let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    use online_config::{ConfigChange, ConfigManager, ConfigValue};
    use tikv_util::config::VersionTrack;

    let mut manager = crate::config_manager::KvEngineConfigManager::new(
        Arc::new(VersionTrack::new(crate::KvEngineConfig::default())),
        engine.ia_ctx().clone(),
        engine.opts.clone(),
    );
    let change = ConfigChange::from([
        ("compaction_old_data_ratio".into(), ConfigValue::F64(0.0001)),
        ("compaction_old_data_size".into(), ConfigValue::Size(1)),
    ]);
    assert!(manager.precheck_reload(&change).unwrap().is_empty());
    manager.dispatch(change).unwrap();
    let table = new_old_version_table(&engine, 101, 0, 100, &[100, 90, 80]);
    let table_old_data_size = table.old_data_size();
    assert!(table_old_data_size > 0);

    install_write_cf_table(&engine, table, 2);
    let shard = engine.get_shard(1).unwrap();
    let stats = shard.get_stats();

    assert_eq!(stats.old_data_size, table_old_data_size);
    assert!(shard.check_need_gc_compaction(100, false));
}

#[test]
fn test_compaction_old_data_does_not_trigger_before_safe_ts() {
    ::test_util::init_log_for_test();
    let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    engine.opts.set_compaction_old_data_ratio(0.0001);
    engine.opts.set_compaction_old_data_size(1);
    let table = new_old_version_table(&engine, 102, 0, 100, &[100, 90, 80]);

    install_write_cf_table(&engine, table, 2);
    let shard = engine.get_shard(1).unwrap();

    assert!(!shard.check_need_gc_compaction(99, false));
}

#[test]
fn test_compaction_old_data_does_not_trigger_below_size_threshold() {
    ::test_util::init_log_for_test();
    let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    engine.opts.set_compaction_old_data_ratio(0.0001);
    engine.opts.set_compaction_old_data_size(u64::MAX);
    let table = new_old_version_table(&engine, 103, 0, 100, &[100, 90, 80]);

    install_write_cf_table(&engine, table, 2);
    let shard = engine.get_shard(1).unwrap();

    assert!(!shard.check_need_gc_compaction(100, false));
}

#[test]
fn test_compaction_old_data_does_not_trigger_below_ratio_threshold() {
    ::test_util::init_log_for_test();
    let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    engine.opts.set_compaction_old_data_ratio(1.0);
    engine.opts.set_compaction_old_data_size(1);
    let table = new_old_version_table(&engine, 104, 0, 100, &[100, 90, 80]);

    install_write_cf_table(&engine, table, 2);
    let shard = engine.get_shard(1).unwrap();

    assert!(!shard.check_need_gc_compaction(100, false));
}

#[test]
fn test_compaction_old_data_keeps_tombstone_trigger_effective() {
    ::test_util::init_log_for_test();
    let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    engine.opts.set_compaction_old_data_ratio(1.0);
    engine.opts.set_compaction_old_data_size(1);
    let mut saved_vals = Vec::new();
    let table = new_table(&engine, 105, 0, 10001, 100, true, &mut saved_vals);

    install_write_cf_table(&engine, table, 2);
    let shard = engine.get_shard(1).unwrap();

    assert!(shard.check_need_gc_compaction(100, false));
}

#[test]
fn test_gc_lock_extra_cf() {
    ::test_util::init_log_for_test();
    let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    let shard = engine.get_shard(1).unwrap();

    let physical_now = TimeStamp::physical_now();
    let gc_safepoint = TimeStamp::compose(physical_now - 50000, 0);
    let lock_ts = TimeStamp::compose(physical_now - 80000, 0);
    let extra_ts = TimeStamp::compose(physical_now - 60000, 0);

    let mut lock_cf_builder = ShardCfBuilder::new(1);
    lock_cf_builder.add_table(
        new_lock_cf_table(&engine, 11, 0, 100, lock_ts.into_inner(), false),
        2,
    );

    let mut saved_vals = Vec::new();
    let mut extra_cf_builder = ShardCfBuilder::new(2);
    extra_cf_builder.add_table(
        new_table(
            &engine,
            12,
            0,
            100,
            extra_ts.into_inner(),
            false,
            &mut saved_vals,
        ),
        1,
    );

    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_cfs([
        ShardCf::new(0),
        lock_cf_builder.build(),
        extra_cf_builder.build(),
    ]);
    builder.set_persisted_version(SnapVersion::new(100, 100));
    shard.set_data(builder.build());
    let mut wb = WriteBatch::new(1);
    wb.put(LOCK_CF, b"t_abc", b"t_def", 0, &[], 0);
    engine.write(&mut wb, &[]);
    shard.refresh_estimated_size_and_entries();

    // before update gc safe point, the lock and extra should be kept.
    let gc_safe_point = engine
        .get_gc_safe_point(shard.range.keyspace_id)
        .into_inner();
    assert!(!shard.check_need_gc_compaction(gc_safe_point, true));

    // update gc safe point, the lock file should be in pending gc state, the extra
    // cf should be removed.
    let now = Instant::now();
    let mut cluster_gc_states = ClusterGcStates::new(HashMap::default(), now);
    cluster_gc_states.keyspace_gc_states.insert(
        shard.range.keyspace_id,
        GcState::new(
            shard.range.keyspace_id,
            true,
            gc_safepoint,
            gc_safepoint,
            vec![],
            now,
        ),
    );
    engine.update_cluster_gc_states_cache(cluster_gc_states);
    let gc_safe_point = engine
        .get_gc_safe_point(shard.range.keyspace_id)
        .into_inner();
    let stats = shard.get_stats();
    assert_eq!(stats.cfs[EXTRA_CF].levels[0].entries, 100);
    assert_eq!(stats.cfs[LOCK_CF].levels[1].entries, 100);
    assert!(shard.check_need_gc_compaction(gc_safe_point, true));
    engine.trigger_compact(shard.id_ver());
    thread::sleep(Duration::from_secs(1));
    let stats = shard.get_stats();
    // extra cf is removed
    assert_eq!(stats.cfs[EXTRA_CF].levels[0].entries, 0);
    // lock cf is kept.
    assert_eq!(stats.cfs[LOCK_CF].levels[1].entries, 100);

    // check again, lock cf doesn't trigger gc.
    assert!(shard.check_need_gc_compaction(gc_safe_point, true));
    engine.trigger_compact(shard.id_ver());
    thread::sleep(Duration::from_secs(1));
    let stats = shard.get_stats();
    // lock cf is kept.
    assert_eq!(stats.cfs[LOCK_CF].levels[1].entries, 100);

    // update the persisted version, then the lock cf can be gc.
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_persisted_version(SnapVersion::new(100, 103));
    shard.set_data(builder.build());
    shard.refresh_estimated_size_and_entries();
    assert!(shard.check_need_gc_compaction(gc_safe_point, true));
    engine.trigger_compact(shard.id_ver());
    thread::sleep(Duration::from_secs(1));
    let stats = shard.get_stats();
    // lock cf is removed.
    assert_eq!(stats.cfs[LOCK_CF].levels[1].entries, 0);
}

fn new_lock_cf_table(
    engine: &TestEngine,
    id: u64,
    begin: usize,
    end: usize,
    version: u64,
    del: bool,
) -> SsTable {
    let block_size = engine.opts.table_builder_options.block_size;
    let comp_tp = engine.opts.table_builder_options.compression_tps[0];
    let comp_lvl = engine.opts.table_builder_options.compression_lvl;

    let mut builder = table::sstable::builder::Builder::new(
        id,
        block_size,
        comp_tp,
        comp_lvl,
        ChecksumType::Crc32,
        None,
    );
    builder.set_is_lock_cf();
    for i in begin..end {
        let key = engine.key_builder.i_to_inner_key(i);
        let val = if del {
            table::Value::new_with_meta_version(BIT_DELETE, version, 0, &[])
        } else {
            let lock = Lock::new(
                txn_types::LockType::Put,
                key.to_vec(),
                version.into(),
                3,
                Some(key.to_vec()),
                version.into(),
                100,
                (version + 1).into(),
            );
            let value = lock.to_bytes();
            table::Value::new_with_meta_version(0, version, 0, &value)
        };
        builder.add(key.as_ref(), &val, None).unwrap();
    }
    let mut data_buf = Vec::new();
    builder.finish(0, &mut data_buf).unwrap();
    let data = Bytes::from(data_buf);
    let opts = dfs::Options::default();
    let fs = engine.fs.as_ref();
    let data1 = data.clone();
    let runtime = fs.get_runtime();
    runtime.block_on(fs.create(id, data1, opts)).unwrap();
    let file = InMemFile::new(id, data);
    SsTable::new(
        Arc::new(file),
        BlockCache::None,
        cloud_encryption::EncryptionState::Disabled,
    )
    .unwrap()
}
