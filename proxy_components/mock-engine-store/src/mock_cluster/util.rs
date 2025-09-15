// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
use std::{sync::Arc, thread, time::Duration};

use encryption::DataKeyManager;
use engine_traits::{Engines, IterOptions, Iterable, Iterator, Peekable, CF_WRITE};
use file_system::IoRateLimiter;
use keys::next_key;
use raftstore::store::RaftRouter;
use tempfile::TempDir;
use tikv_util::{debug, escape, info, keybuilder::KeyBuilder};
use txn_types::{Key, WriteRef};

use crate::{cluster_ext::ClusterExt, Cluster, Config, Simulator, TiFlashEngine};

pub fn create_tiflash_test_engine_with_cluster_ctx<T: Simulator<TiFlashEngine>>(
    cluster: &mut Cluster<T>,
    router: Option<RaftRouter<TiFlashEngine, engine_rocks::RocksEngine>>,
) -> (
    Engines<TiFlashEngine, engine_rocks::RocksEngine>,
    Option<Arc<DataKeyManager>>,
    TempDir,
) {
    let (engines, key_manager, dir) = create_tiflash_test_engine(
        router.clone(),
        cluster.io_rate_limiter.clone(),
        &cluster.cfg,
    );

    // Set up FFI.
    ClusterExt::create_ffi_helper_set(cluster, engines, &key_manager, &router);
    let ffi_helper_set = cluster.cluster_ext.ffi_helper_lst.last_mut().unwrap();
    let engines = ffi_helper_set
        .engine_store_server
        .engines
        .as_ref()
        .unwrap()
        .clone();

    (engines, key_manager, dir)
}

pub fn create_tiflash_test_engine(
    // ref init_tiflash_engines and create_test_engine
    // TODO: pass it in for all cases.
    _router: Option<RaftRouter<TiFlashEngine, engine_rocks::RocksEngine>>,
    limiter: Option<Arc<IoRateLimiter>>,
    cfg: &Config,
) -> (
    Engines<TiFlashEngine, engine_rocks::RocksEngine>,
    Option<Arc<DataKeyManager>>,
    TempDir,
) {
    let dir = test_util::temp_dir("test_cluster", cfg.prefer_mem);
    let key_manager = encryption_export::data_key_manager_from_config(
        &cfg.security.encryption,
        dir.path().to_str().unwrap(),
    )
    .unwrap()
    .map(Arc::new);

    let env = engine_rocks::get_env(key_manager.clone(), limiter).unwrap();

    let kv_path = dir.path().join(tikv::config::DEFAULT_ROCKSDB_SUB_DIR);
    let kv_path_str = kv_path.to_str().unwrap();

    let kv_db_opt = cfg.rocksdb.build_opt();

    let cache = cfg.storage.block_cache.build_shared_cache();
    let raft_cfs_opt = cfg.raftdb.build_cf_opts(&cache);

    let kv_cfs_opt = cfg
        .rocksdb
        .build_cf_opts(&cache, None, cfg.storage.api_version());

    let engine = engine_rocks::util::new_engine_opt(kv_path_str, kv_db_opt, kv_cfs_opt).unwrap();
    let engine = TiFlashEngine::from_rocks(engine);

    let raft_path = dir.path().join("raft");
    let raft_path_str = raft_path.to_str().unwrap();

    let raft_db_opt = cfg.raftdb.build_opt();

    let raft_engine =
        engine_rocks::util::new_engine_opt(raft_path_str, raft_db_opt, raft_cfs_opt).unwrap();

    // FFI is not usable for now.
    let engines = Engines::new(engine, raft_engine);

    (engines, key_manager, dir)
}

pub fn must_get(engine: &engine_rocks::RocksEngine, cf: &str, key: &[u8], value: Option<&[u8]>) {
    for _ in 1..300 {
        let res = engine.get_value_cf(cf, &keys::data_key(key)).unwrap();
        if let (Some(value), Some(res)) = (value, res.as_ref()) {
            assert_eq!(value, &res[..]);
            return;
        }
        if value.is_none() && res.is_none() {
            return;
        }
        thread::sleep(Duration::from_millis(20));
    }
    debug!("last try to get {}", log_wrappers::hex_encode_upper(key));
    let res = engine.get_value_cf(cf, &keys::data_key(key)).unwrap();
    if value.is_none() && res.is_none()
        || value.is_some() && res.is_some() && value.unwrap() == &*res.unwrap()
    {
        return;
    }
    panic!(
        "can't get value {:?} for key {}",
        value.map(escape),
        log_wrappers::hex_encode_upper(key)
    )
}

fn range_kvs(
    engine: &engine_rocks::RocksEngine,
    cf: &str,
    start_key: &[u8],
    end_key: &[u8],
) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut kvs = Vec::new();
    let mut iter = engine.iterator_opt(cf, IterOptions::default()).unwrap();
    iter.seek(start_key).unwrap();
    while iter.valid().unwrap() {
        if iter.key() >= end_key {
            break;
        }
        kvs.push((iter.key().to_vec(), iter.value().to_vec()));
        iter.next().unwrap();
    }
    kvs
}
pub fn must_get_txn_key(
    engine: &engine_rocks::RocksEngine,
    cf: &str,
    raw_key: &[u8],
    value: Option<&[u8]>,
) {
    let key = Key::from_raw(raw_key);
    let next_key = Key::from_raw(&next_key(raw_key));
    for _ in 1..300 {
        let kvs = range_kvs(
            engine,
            cf,
            &keys::data_key(key.as_encoded()),
            &keys::data_key(next_key.as_encoded()),
        );
        let res = kvs
            .iter()
            .take_while(|(k, _)| k.len() > 9 && &k[1..k.len() - 8] == key.as_encoded().as_slice())
            .last()
            .map(|(_, v)| {
                let write = WriteRef::parse(v).unwrap();
                write.short_value.unwrap()
            });
        if let (Some(value), Some(res)) = (value, res.as_ref()) {
            if value == &res[..] {
                return;
            }
        }
        if value.is_none() && res.is_none() {
            return;
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!(
        "can't get value {:?} for key {}",
        value.map(escape),
        log_wrappers::hex_encode_upper(raw_key)
    )
}

pub fn must_get_equal(engine: &engine_rocks::RocksEngine, key: &[u8], value: &[u8]) {
    must_get_txn_key(engine, CF_WRITE, key, Some(value));
}

pub fn must_get_none(engine: &engine_rocks::RocksEngine, key: &[u8]) {
    must_get_txn_key(engine, CF_WRITE, key, None);
}

pub fn must_get_cf_equal(engine: &engine_rocks::RocksEngine, cf: &str, key: &[u8], value: &[u8]) {
    must_get_txn_key(engine, cf, key, Some(value));
}

pub fn must_get_cf_none(engine: &engine_rocks::RocksEngine, cf: &str, key: &[u8]) {
    must_get_txn_key(engine, cf, key, None);
}
