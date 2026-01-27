// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
#![allow(clippy::type_complexity)]
use std::{
    path::PathBuf,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicU8, Ordering},
    },
};

use cloud_encryption::{EncryptionKey, MasterKey};
use encryption::DataKeyManager;
use kvengine::{
    ia::util::IaConfig,
    table::{
        columnar::ColumnarFileCacheConfig,
        fts::{FtsCacheConfig, FtsDeltaCacheConfig},
        vector_index::VectorIndexConfig,
    },
    txn_chunk_manager::TxnChunkManager,
};
use pd_client::{PdClient, RpcClient};
use tikv_util::{config::AbsoluteOrPercentSize, lru::LruCache};

use super::{
    CloudHelper,
    interfaces_ffi::{ConstRawVoidPtr, RaftProxyStatus, RaftStoreProxyPtr},
    raftstore_proxy_helper_impls::*,
    read_index_helper,
};

pub type Eng = Box<dyn RaftStoreProxyEngineTrait + Sync + Send>;

pub struct RaftStoreProxy {
    status: AtomicU8,
    key_manager: Option<Arc<DataKeyManager>>,
    read_index_client: Option<Box<dyn read_index_helper::ReadIndex>>,
    raftstore_proxy_engine: RwLock<Option<Eng>>,
    pub cloud_helper: CloudHelper,
    pub master_key: Option<MasterKey>,
    proxy_config_str: String,
    pub pd_client: Option<Arc<RpcClient>>,
    keyspace_encryption_cache: Arc<Mutex<LruCache<u32, bool>>>,
}

impl RaftStoreProxy {
    pub fn new(
        status: AtomicU8,
        key_manager: Option<Arc<DataKeyManager>>,
        read_index_client: Option<Box<dyn read_index_helper::ReadIndex>>,
        raftstore_proxy_engine: Option<Eng>,
        dfs: Arc<dyn kvengine::dfs::Dfs>,
        master_key: Option<MasterKey>,
        proxy_config_str: String,
        pd_client: Option<Arc<RpcClient>>,
        txn_chunk_mgr: TxnChunkManager,
        data_dir: &PathBuf,
        ia: &IaConfig,
        vector_index: VectorIndexConfig,
        columnar_file_cache: ColumnarFileCacheConfig,
        fts_cache: FtsCacheConfig,
        fts_delta_cache: FtsDeltaCacheConfig,
        block_cache_size: AbsoluteOrPercentSize,
    ) -> Self {
        RaftStoreProxy {
            status,
            key_manager,
            read_index_client,
            raftstore_proxy_engine: RwLock::new(raftstore_proxy_engine),
            cloud_helper: CloudHelper::new(
                dfs,
                txn_chunk_mgr,
                pd_client.clone().map(|c| c as Arc<dyn pd_client::PdClient>),
                data_dir,
                ia,
                vector_index,
                columnar_file_cache,
                fts_cache,
                fts_delta_cache,
                block_cache_size,
            ),
            master_key,
            proxy_config_str,
            pd_client,
            keyspace_encryption_cache: Arc::new(Mutex::new(LruCache::with_capacity(128 * 1024))),
        }
    }
}

impl RaftStoreProxy {
    pub fn set_kv_engine(&mut self, kv_engine: Option<Eng>) {
        let mut lock = self.raftstore_proxy_engine.write().unwrap();
        *lock = kv_engine;
    }

    // Only for test
    pub fn kv_engine(&self) -> &RwLock<Option<Eng>> {
        &self.raftstore_proxy_engine
    }

    pub fn get_value_cf(
        &self,
        cf: &str,
        key: &[u8],
        cb: &mut dyn FnMut(Result<Option<&[u8]>, String>),
    ) {
        let kv_engine_lock = self.raftstore_proxy_engine.read().unwrap();
        let kv_engine = kv_engine_lock.as_ref();
        if kv_engine.is_none() {
            cb(Err("KV engine is not initialized".to_string()));
            return;
        }
        kv_engine.unwrap().get_value_cf(cf, key, cb)
    }

    // TODO may be we can later move ProxyConfig to proxy_ffi.
    pub fn get_proxy_config_str(&self) -> &String {
        &self.proxy_config_str
    }
}

pub trait RaftStoreProxyEngineTrait {
    fn get_value_cf(&self, cf: &str, key: &[u8], cb: &mut dyn FnMut(Result<Option<&[u8]>, String>));
    fn get_encryption_key(&self, region_id: u64) -> Option<EncryptionKey>;
    // Only for tests
    fn engine_store_server_helper(&self) -> isize;
    // Only for tests
    fn set_engine_store_server_helper(&mut self, _: isize);
}

impl RaftStoreProxyFFI for RaftStoreProxy {
    fn maybe_read_index_client(&self) -> &Option<Box<dyn read_index_helper::ReadIndex>> {
        &self.read_index_client
    }

    fn set_read_index_client(&mut self, v: Option<Box<dyn read_index_helper::ReadIndex>>) {
        self.read_index_client = v;
    }

    fn status(&self) -> &AtomicU8 {
        &self.status
    }

    fn maybe_key_manager(&self) -> &Option<Arc<DataKeyManager>> {
        &self.key_manager
    }

    fn get_keyspace_encryption(&self, keyspace_id: u32) -> bool {
        let mut cache = self.keyspace_encryption_cache.lock().unwrap();
        if let Some(v) = cache.get(&keyspace_id) {
            return *v;
        }
        let v = self
            .pd_client
            .as_ref()
            .unwrap()
            .get_keyspace_encryption(keyspace_id)
            .map_or(false, |x| x.enabled);
        cache.insert(keyspace_id, v);
        v
    }

    fn maybe_master_key(&self) -> &Option<MasterKey> {
        &self.master_key
    }

    fn set_status(&mut self, s: RaftProxyStatus) {
        self.status.store(s as u8, Ordering::SeqCst);
    }
}

impl RaftStoreProxyPtr {
    pub unsafe fn as_ref(&self) -> &RaftStoreProxy {
        &*(self.inner as *const RaftStoreProxy)
    }
    pub fn is_null(&self) -> bool {
        self.inner.is_null()
    }
}

impl From<&RaftStoreProxy> for RaftStoreProxyPtr {
    fn from(ptr: &RaftStoreProxy) -> Self {
        Self {
            inner: ptr as *const _ as ConstRawVoidPtr,
        }
    }
}
