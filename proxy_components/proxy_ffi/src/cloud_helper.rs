// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    any::Any,
    convert::TryInto,
    path::PathBuf,
    sync::{Arc, RwLock},
    time::Duration,
};

use api_version::{ApiV2, KeyMode, KvFormat};
use byteorder::{ByteOrder, LittleEndian};
use bytes::Bytes;
use cloud_encryption::MasterKey;
use dashmap::{mapref::entry::Entry, DashMap};
use engine_traits::CF_RAFT;
use hyper::{Body, Request};
use kvengine::{
    context::{IaCtx, SnapCtx},
    dfs::{self, Dfs, S3Fs},
    ia::{manager::IaManager, util::IaConfig},
    table::{
        columnar::{
            filter::TableScanCtx, Block, ColumnarFilterReader, ColumnarMvccReader, Schema,
            SchemaBuf, SchemaFile, GLOBAL_COMMON_HANDLE_END, HANDLE_COL_ID,
        },
        is_deleted,
        sstable::BlockCache,
    },
    txn_chunk_manager::TxnChunkManager,
    IdVer, Shard, SnapAccess, GLOBAL_SHARD_END_KEY,
};
use kvproto::{
    coprocessor::DelegateResponse,
    metapb::{Peer, Store},
    raft_serverpb::RegionLocalState,
};
use pd_client::PdClient;
use protobuf::{Message, RepeatedField};
use security::SecurityManager;
use thiserror::Error;
use tidb_query_common::util::convert_to_prefix_next;
use tidb_query_datatype::{
    codec::table::{decode_common_handle, decode_int_handle, encode_row_key_prefix},
    FieldTypeFlag,
};
use tikv_util::{
    codec::{
        bytes::{encode_bytes, BytesEncoder},
        number::NumberEncoder,
    },
    error, info,
    time::Instant,
};
use tipb::ColumnInfo;
use txn_types::{Key, WriteType};

use crate::{
    interfaces_ffi::{BaseBuffView, EngineIteratorSeekType},
    RaftStoreProxyEngineTrait,
};

const CF_WRITE_IDX: usize = 0;
const CF_LOCK_IDX: usize = 1;

#[derive(Debug, Error)]
pub enum Error {
    #[error("pd client error {0}")]
    PdClientError(#[from] pd_client::Error),
    #[error("region error {0:?}")]
    RegionError(kvproto::errorpb::Error),
    #[error("key is locked {0:?}")]
    KeyIsLocked(kvproto::kvrpcpb::LockInfo),
    #[error("{0}")]
    Other(String),
}

impl From<String> for Error {
    fn from(error: String) -> Self {
        Error::Other(error)
    }
}

impl From<&str> for Error {
    fn from(error: &str) -> Self {
        Error::Other(error.to_string())
    }
}

impl From<hyper::Error> for Error {
    fn from(error: hyper::Error) -> Self {
        Error::Other(error.to_string())
    }
}

impl From<kvengine::Error> for Error {
    fn from(error: kvengine::Error) -> Self {
        Error::Other(error.to_string())
    }
}

#[derive(Clone)]
pub struct PdClientWithCache {
    pd_client: Arc<dyn PdClient>,
    store_cache: Arc<DashMap<u64, Store>>, // store_id -> Store
    region_cache: Arc<DashMap<u64, Peer>>, // region_id -> Peer
}

impl PdClientWithCache {
    pub fn new(pd_client: Arc<dyn PdClient>) -> PdClientWithCache {
        PdClientWithCache {
            pd_client,
            store_cache: Arc::new(DashMap::new()),
            region_cache: Arc::new(DashMap::new()),
        }
    }

    // Get the leader store by region id.
    pub async fn get_leader_store_by_region_id(&self, region_id: u64) -> Result<Store, Error> {
        let peer = match self.region_cache.entry(region_id) {
            Entry::Occupied(entry) => entry.get().clone(),
            Entry::Vacant(entry) => {
                let (_, peer) = self
                    .pd_client
                    .get_region_leader_by_id(region_id)
                    .await?
                    .ok_or_else(|| {
                        let mut error = kvproto::errorpb::Error::default();
                        error.mut_region_not_found().set_region_id(region_id);
                        Error::RegionError(error)
                    })?;
                entry.insert(peer.clone());
                peer
            }
        };
        let store_id = peer.get_store_id();
        let store = match self.store_cache.entry(store_id) {
            Entry::Occupied(entry) => entry.get().clone(),
            Entry::Vacant(entry) => {
                let store = self.pd_client.get_store(store_id)?;
                entry.insert(store.clone());
                store
            }
        };
        Ok(store)
    }

    pub fn evict_region_cache(&self, region_id: u64) {
        self.region_cache.remove(&region_id);
    }

    pub fn get_security_mgr(&self) -> Arc<SecurityManager> {
        self.pd_client.get_security_mgr()
    }
}

#[derive(Clone)]
pub struct CloudHelper {
    dfs: Arc<dyn Dfs>,
    shard_map: Arc<DashMap<(IdVer, u64), Arc<Shard>>>,
    txn_chunk_mgr: TxnChunkManager,
    pd_client: Option<Arc<PdClientWithCache>>,
    // snapshot_cache:
    schema_files: Arc<DashMap<u64, SchemaFile>>,
    runtime: Arc<tokio::runtime::Runtime>,
    ia_ctx: IaCtx,
}

impl CloudHelper {
    pub fn new(
        dfs: Arc<dyn Dfs>,
        txn_chunk_mgr: TxnChunkManager,
        pd_client: Option<Arc<dyn PdClient>>,
        data_dir: &PathBuf,
        ia: &IaConfig,
    ) -> Self {
        let runtime = Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .thread_name("cloud_helper")
                .worker_threads(4)
                .enable_all()
                .build()
                .unwrap(),
        );
        let local_path = Arc::new(data_dir.join("ia"));
        let ia_mgr = runtime.block_on(build_ia_mgr(
            dfs.clone(),
            runtime.clone(),
            local_path.clone(),
            ia,
        ));
        let ia_ctx = IaCtx::Enabled(ia_mgr, local_path);
        Self {
            dfs: dfs.clone(),
            shard_map: Arc::new(DashMap::new()),
            txn_chunk_mgr,
            pd_client: pd_client.map(|c| Arc::new(PdClientWithCache::new(c))),
            schema_files: Arc::new(DashMap::new()),
            runtime,
            ia_ctx,
        }
    }
}

impl CloudHelper {
    pub fn make_sst_reader(
        &self,
        cs_pb: kvenginepb::ChangeSet,
        kv_engine: &RwLock<Option<Box<dyn RaftStoreProxyEngineTrait + Sync + Send>>>,
        master_key: Option<MasterKey>,
    ) -> CloudSstReader {
        let shard = Self::get_shard(&self, cs_pb, kv_engine, master_key);
        CloudSstReader::new(shard, CF_WRITE_IDX, Arc::new(self.clone()))
    }

    pub fn make_lock_sst_reader(
        &self,
        cs_pb: kvenginepb::ChangeSet,
        kv_engine: &RwLock<Option<Box<dyn RaftStoreProxyEngineTrait + Sync + Send>>>,
        master_key: Option<MasterKey>,
    ) -> CloudSstReader {
        let shard = Self::get_shard(&self, cs_pb, kv_engine, master_key);
        CloudSstReader::new(shard, CF_LOCK_IDX, Arc::new(self.clone()))
    }

    fn get_shard(
        &self,
        cs_pb: kvenginepb::ChangeSet,
        kv_engine: &RwLock<Option<Box<dyn RaftStoreProxyEngineTrait + Sync + Send>>>,
        master_key: Option<MasterKey>,
    ) -> Arc<Shard> {
        let id_ver = IdVer::from_change_set(&cs_pb);
        let meta_seq = cs_pb.sequence;
        let cs_pb = Self::transform_cs(cs_pb, kv_engine);

        let entry = self.shard_map.entry((id_ver, meta_seq)).or_insert_with(|| {
            let snap_ctx = SnapCtx {
                dfs: self.dfs.clone(),
                master_key: master_key.clone().unwrap(),
                block_cache: BlockCache::None,
                schema_files: Some(self.schema_files.clone()),
                txn_chunk_manager: self.txn_chunk_mgr.clone(),
                ia_ctx: IaCtx::Disabled,
                for_columnar: false,
            };
            let shard = self
                .runtime
                .block_on(Shard::from_change_set(
                    format!("{:?}", id_ver).as_str(),
                    &snap_ctx,
                    cs_pb,
                    vec![],
                    false,
                ))
                .unwrap();
            let arc_shard = Arc::new(shard);
            arc_shard
        });
        entry.clone()
    }

    pub fn on_drop_reader(&self, id_ver: IdVer, seq: u64) {
        // All other references of readers are dropped, remove it from map.
        if let dashmap::mapref::entry::Entry::Occupied(entry) = self.shard_map.entry((id_ver, seq))
        {
            if Arc::strong_count(entry.get()) == 1 {
                info!("on_drop_reader, remove shard {:?} from map", id_ver);
                entry.remove();
            }
        }
    }

    fn transform_cs(
        cs_pb: kvenginepb::ChangeSet,
        kv_engine: &RwLock<Option<Box<dyn RaftStoreProxyEngineTrait + Sync + Send>>>,
    ) -> kvenginepb::ChangeSet {
        if cs_pb.has_ingest_files() {
            let ingest_files = cs_pb.get_ingest_files();
            let mut cs = kvenginepb::ChangeSet::default();
            cs.set_shard_id(cs_pb.get_shard_id());
            cs.set_shard_ver(cs_pb.get_shard_ver());
            let mut snap = kvenginepb::Snapshot::default();

            let region_id = cs.get_shard_id();
            let guard = kv_engine.read().unwrap();
            let engine = guard.as_ref().unwrap();
            let region_state_key = keys::region_state_key(region_id);
            let mut state = RegionLocalState::default();
            engine.get_value_cf(CF_RAFT, &region_state_key, &mut |value: Result<
                Option<&[u8]>,
                String,
            >| {
                match value {
                    Ok(Some(s)) => {
                        state.merge_from_bytes(s).unwrap();
                    }
                    e => panic!("failed to get regions state of {:?}: {:?}", region_id, e),
                }
            });
            let enc_outer_start = state.get_region().get_start_key().to_vec();
            let enc_outer_end = state.get_region().get_end_key().to_vec();
            let outer_start = Key::from_encoded_slice(&enc_outer_start).to_raw().unwrap();
            let outer_end = Key::from_encoded_slice(&enc_outer_end).to_raw().unwrap();
            let keyspace_id = if ApiV2::parse_key_mode(&outer_start) == KeyMode::Txn {
                ApiV2::get_u32_keyspace_id(ApiV2::get_keyspace_id(&outer_start))
            } else {
                0
            };
            let mut inner_key_off = 0;
            let keyspace_inner_key = keys::keyspace_inner_key_off_key(keyspace_id);
            engine.get_value_cf(CF_RAFT, &keyspace_inner_key, &mut |value: Result<
                Option<&[u8]>,
                String,
            >| {
                match value {
                    Ok(Some(v)) => {
                        inner_key_off = u32::from_be_bytes(v[0..4].try_into().unwrap()) as usize
                    }
                    Ok(None) => inner_key_off = 0,
                    e => panic!(
                        "failed to get regions inner_key_off of {:?}: {:?}",
                        region_id, e
                    ),
                }
            });

            snap.set_outer_start(outer_start);
            snap.set_outer_end(outer_end);
            snap.set_inner_key_off(inner_key_off as u32);
            snap.set_l0_creates(ingest_files.get_l0_creates().into());
            snap.set_table_creates(ingest_files.get_table_creates().into());
            snap.set_properties(ingest_files.get_properties().clone());
            cs.set_snapshot(snap);
            info!(
                "transform ingest_files to snapshot";
                "keyspace_id" => keyspace_id,
                "region_id" => region_id,
                "cs" => ?cs
            );
            cs
        } else {
            assert!(cs_pb.has_snapshot());
            let mut cs = cs_pb.clone();
            let mut snap = cs.take_snapshot();
            let table_creates = snap.take_table_creates();
            snap.set_table_creates(table_creates);
            cs.set_snapshot(snap);
            cs
        }
    }

    pub fn make_columnar_reader(
        &self,
        shard_id: u64,
        shard_ver: u64,
        table_id: i64,
        start_ts: u64,
        columns: &[ColumnInfo],
        table_scan: tipb::Executor,
        filter_conditions: RepeatedField<tipb::Expr>,
        master_key: Option<MasterKey>,
    ) -> Result<CloudColumnarReader, Error> {
        let runtime = self.runtime.clone();
        let dfs = self.dfs.clone();
        let pd_client = self.pd_client.as_ref().unwrap().clone();
        let schema_files = self.schema_files.clone();
        let txn_mgr = self.txn_chunk_mgr.clone();
        let master_key_clone = master_key.clone();
        let ia_ctx = self.ia_ctx.clone();
        info!(
            "make_columnar_reader, table_scan: {:?}, filter_conditions: {:?}",
            table_scan, filter_conditions
        );
        let scan_ctx = TableScanCtx::new(table_scan, filter_conditions);
        let (tx, rx) = tikv_util::mpsc::bounded(1);
        let start = Instant::now_coarse();
        self.runtime.spawn_blocking(move || {
            let snap = runtime.block_on(request_snapshot_from_leader(
                pd_client,
                dfs,
                ia_ctx,
                schema_files,
                txn_mgr,
                shard_id,
                shard_ver,
                start_ts,
                Duration::from_secs(10),
                &master_key_clone.unwrap(),
            ));
            tx.send(snap).unwrap();
        });
        match rx.recv() {
            Ok(Ok(snap)) => {
                match CloudColumnarReader::new(snap, table_id, columns, &scan_ctx, start_ts) {
                    Ok(reader) => {
                        info!("make columnar reader"; "shard_id" => shard_id, "shard_ver" => shard_ver, "table_id" => table_id, "cost" => start.saturating_elapsed_secs());
                        Ok(reader)
                    }
                    Err(err) => {
                        error!("failed to make columnar reader"; "err" => ?err);
                        Err(err)
                    }
                }
            }
            Ok(Err(e)) => Err(e),
            Err(e) => {
                error!("failed to recv"; "err" => e.to_string());
                Err(Error::Other(e.to_string()))
            }
        }
    }
}

async fn build_ia_mgr(
    dfs: Arc<dyn dfs::Dfs>,
    runtime: Arc<tokio::runtime::Runtime>,
    data_dir: Arc<PathBuf>,
    ia: &IaConfig,
) -> IaManager {
    let options = ia.to_manager_options(data_dir.to_path_buf()).unwrap();
    let any: Arc<dyn Any + Send + Sync> = unsafe { std::mem::transmute(dfs) };
    let s3fs: Arc<S3Fs> = Arc::downcast(any).unwrap();
    let handle = runtime.handle().clone();
    let mgr = IaManager::new(options, (*s3fs).clone(), handle)
        .await
        .unwrap();
    mgr
}

async fn request_snapshot_from_leader(
    pd_client: Arc<PdClientWithCache>,
    dfs: Arc<dyn dfs::Dfs>,
    ia_ctx: IaCtx,
    schema_files: Arc<DashMap<u64, SchemaFile>>,
    txn_chunk_manager: TxnChunkManager,
    shard_id: u64,
    shard_ver: u64,
    start_ts: u64,
    timeout: Duration,
    master_key: &MasterKey,
) -> Result<SnapAccess, Error> {
    let start_time = Instant::now_coarse();
    let mut last_err = None;
    let mut leader_changed = true;
    let tag = format!("{}:{}", shard_id, shard_ver);
    let mut store = None;
    info!("{} request_snapshot_from_leader", tag);
    while start_time.saturating_elapsed() < timeout {
        if leader_changed {
            let store_res = pd_client.get_leader_store_by_region_id(shard_id).await;
            match store_res {
                Ok(s) => store = Some(s),
                Err(Error::RegionError(err)) if err.has_region_not_found() => {
                    error!("{} get leader store failed, region not found", tag);
                    pd_client.evict_region_cache(shard_id);
                    return Err(Error::RegionError(err));
                }
                Err(e) => {
                    error!(
                        "{} get leader store failed, other error {:?}, will retry",
                        tag, e
                    );
                    last_err = Some(e);
                    pd_client.evict_region_cache(shard_id);
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            }
        }

        let security_mgr = pd_client.get_security_mgr();
        let uri = security_mgr
        .build_uri(format! {"{}/kvengine/snapshot/{}?start_ts={}&shard_ver={}", store.as_ref().unwrap().status_address, shard_id, start_ts, shard_ver}).unwrap();
        let req = Request::get(uri.clone()).body(Body::empty()).unwrap();
        match send_req_to_store(req, security_mgr.clone()).await {
            Ok(resp) => {
                let mut delegate_resp = DelegateResponse::default();
                delegate_resp.merge_from_bytes(&resp).unwrap();
                if delegate_resp.get_region_error().has_not_leader() {
                    error!("{} request_snapshot_from_leader failed, not leader", tag);
                    pd_client.evict_region_cache(shard_id);
                    leader_changed = true;
                    last_err = Some(Error::RegionError(delegate_resp.take_region_error()));
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
                if delegate_resp.get_region_error().has_epoch_not_match() {
                    // Return epoch not match error to TiDB to retry.
                    error!(
                        "{} request_snapshot_from_leader failed, epoch not match, {:?}",
                        tag,
                        delegate_resp.get_region_error()
                    );
                    return Err(Error::RegionError(delegate_resp.take_region_error()));
                }
                if delegate_resp.has_locked() {
                    error!("{} request_snapshot_from_leader failed, has locked", tag);
                    let lock_info = delegate_resp.take_locked();
                    return Err(Error::KeyIsLocked(lock_info));
                }

                let snap_ctx = SnapCtx {
                    dfs: dfs.clone(),
                    master_key: master_key.clone(),
                    block_cache: BlockCache::None,
                    schema_files: Some(schema_files),
                    txn_chunk_manager,
                    ia_ctx,
                    for_columnar: true,
                };
                return Ok(SnapAccess::construct_snapshot(
                    tag.as_str(),
                    &snap_ctx,
                    delegate_resp.get_mem_table_data(),
                    delegate_resp.get_snapshot(),
                )
                .await?);
            }
            Err(err) => {
                error!(
                    "{} request_snapshot_from_leader failed, other error: {:?}, will retry",
                    tag, err
                );
                last_err = Some(err);
                // region maybe merged and destroyed, set leader_changed and get region from pd.
                leader_changed = true;
                pd_client.evict_region_cache(shard_id);
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
    error!("get snapshot failed"; "shard_id" => shard_id, "shard_ver" => shard_ver, "tag" => &tag, "err" => ?last_err);
    Err(last_err.unwrap())
}

async fn send_req_to_store(
    req: Request<Body>,
    security_mgr: Arc<SecurityManager>,
) -> Result<Bytes, Error> {
    let client = security_mgr.http_client(hyper::Client::builder()).unwrap();
    let uri = req.uri().clone();
    let resp = client.request(req).await?;
    if !resp.status().is_success() {
        let status = resp.status();
        let body = hyper::body::to_bytes(resp.into_body()).await.unwrap();
        return Err(Error::Other(format!("{:?} {:?}: {:?}", uri, status, body)));
    }
    match hyper::body::to_bytes(resp.into_body()).await {
        Ok(body) => Ok(body),
        Err(e) => Err(Error::Other(format!("{:?}", e))),
    }
}

pub struct CloudSstReader {
    // Use Option to allow drop shard in drop.
    shard: Option<Arc<Shard>>,
    iter: kvengine::read::Iterator,
    key_buf: Vec<u8>,
    val_buf: Vec<u8>,
    cf: usize,
    helper: Arc<CloudHelper>,
}

impl CloudSstReader {
    pub fn new(shard: Arc<Shard>, cf: usize, helper: Arc<CloudHelper>) -> Self {
        let all_versions = cf == 0;
        let snap_access = SnapAccess::new(&shard);
        let iter = snap_access.new_iterator(cf, false, all_versions, None, false);
        let outer_start = snap_access.get_start_key();
        let outer_end = snap_access.get_end_key();

        info!(
            "create new sst reader, cf: {} start: {:?} end: {:?}",
            cf, outer_start, outer_end
        );
        let mut reader = Self {
            shard: Some(shard),
            iter,
            key_buf: vec![],
            val_buf: vec![],
            cf,
            helper,
        };
        reader.iter.seek(&outer_start);
        reader.sync_iter();
        reader
    }

    pub fn ffi_remained(&self) -> u8 {
        (!self.key_buf.is_empty()) as u8
    }

    pub fn ffi_key(&self) -> BaseBuffView {
        self.key_buf.as_slice().into()
    }

    pub fn ffi_val(&self) -> BaseBuffView {
        self.val_buf.as_slice().into()
    }

    pub fn ffi_get_split_keys(&self, count: u64) -> Vec<Vec<u8>> {
        let mut split_keys = self
            .shard
            .as_ref()
            .unwrap()
            .get_evenly_split_keys(count as usize)
            .unwrap_or_default()
            .into_iter()
            .map(|k| encode_bytes(&k))
            .collect::<Vec<Vec<u8>>>();
        split_keys.sort_unstable();
        split_keys
    }

    pub fn ffi_approx_size(&self, cf: usize) -> u64 {
        let total = self.shard.as_ref().unwrap().get_cf_total_size(cf);
        total
    }

    fn sync_write_cf_iter(&mut self) {
        self.key_buf.truncate(0);
        while self.iter.valid() {
            assert!(
                !is_deleted(self.iter.meta()),
                "key: {:?}, meta: {:?}",
                self.iter.key(),
                self.iter.meta()
            );

            self.key_buf.encode_bytes(self.iter.key(), false).unwrap();
            let short_value = self.iter.val().to_vec();
            let user_meta = UserMeta::from_slice(self.iter.user_meta());
            self.key_buf.encode_u64_desc(user_meta.commit_ts).unwrap();
            let write_type = if short_value.len() > 0 {
                WriteType::Put
            } else {
                WriteType::Delete
            };
            let write =
                txn_types::Write::new(write_type, user_meta.start_ts.into(), Some(short_value));
            self.val_buf.truncate(0);
            self.val_buf = write.as_ref().to_bytes();
            return;
        }
    }

    fn sync_lock_cf_iter(&mut self) {
        self.key_buf.truncate(0);
        while self.iter.valid() {
            assert!(
                !is_deleted(self.iter.meta()),
                "key: {:?}, meta: {:?}",
                self.iter.key(),
                self.iter.meta()
            );

            self.key_buf.encode_bytes(self.iter.key(), false).unwrap();
            self.val_buf.truncate(0);
            self.val_buf.extend_from_slice(self.iter.val());
            return;
        }
    }

    fn sync_iter(&mut self) {
        if self.cf == 0 {
            self.sync_write_cf_iter();
        } else if self.cf == 1 {
            self.sync_lock_cf_iter();
        } else {
            panic!("invalid cf: {}", self.cf);
        }
    }

    pub fn ffi_next(&mut self) {
        self.iter.next();
        self.sync_iter();
    }

    // ffi_seek only used for TiFlash transform data in concurrency.
    // NOTE: key is in encoded format.
    pub fn ffi_seek(&mut self, seek_type: EngineIteratorSeekType, key: &[u8]) {
        match seek_type {
            EngineIteratorSeekType::First => {
                self.iter.rewind();
            }
            EngineIteratorSeekType::Last => {
                self.iter.seek(GLOBAL_SHARD_END_KEY);
            }
            EngineIteratorSeekType::Key => {
                if key.len() == 0 {
                    self.iter.rewind();
                    self.sync_iter();
                    return;
                }
                self.iter
                    .seek(&Key::from_encoded_slice(key).into_raw().unwrap());
            }
        }
        self.sync_iter();
        return;
    }
}

impl Drop for CloudSstReader {
    fn drop(&mut self) {
        let id_ver = self.shard.as_ref().unwrap().id_ver();
        let seq = self.shard.as_ref().unwrap().get_meta_sequence();
        // We cannot move self.shard out of self. Assign a empty shard to release the
        // real one.
        self.shard = None;
        self.helper.on_drop_reader(id_ver, seq);
    }
}

pub struct CloudColumnarReader {
    reader: Box<ColumnarMvccReader>,
    block: Block,
    schema: Schema,
    read_block_cost: f64,
    real_read_block_cost: f64,
    serialize_cost: f64,
}

impl CloudColumnarReader {
    pub fn new(
        snap_access: SnapAccess,
        table_id: i64,
        columns: &[ColumnInfo],
        scan_ctx: &TableScanCtx,
        start_ts: u64,
    ) -> Result<Self, crate::Error> {
        let mvcc_reader = snap_access
            .new_columnar_mvcc_reader(table_id, columns, Some(scan_ctx), start_ts)
            .ok_or(crate::Error::Other("no columnar available".to_string()))?;
        let is_common_handle = mvcc_reader.get_schema().is_common_handle();
        let schema_file = snap_access.get_schema_file().unwrap();
        let table_schema = schema_file.get_table(table_id).unwrap();
        let mut schema_buf = SchemaBuf {
            table_id,
            handle_column: table_schema.handle_column.clone(),
            version_column: table_schema.version_column.clone(),
            columns: columns.to_vec(),
            pk_col_ids: table_schema.pk_col_ids.clone(),
            vector_indexes: table_schema.vector_indexes.clone(),
            properties: table_schema.properties.clone(),
        };
        schema_buf
            .columns
            .retain(|c| !c.get_pk_handle() && c.get_column_id() != HANDLE_COL_ID as i64);
        let schema = Schema::new(schema_buf);
        let block = Block::new(&schema);

        let mut reader = Self {
            reader: Box::new(mvcc_reader),
            block,
            schema: schema.clone(),
            read_block_cost: 0.0,
            real_read_block_cost: 0.0,
            serialize_cost: 0.0,
        };
        let row_key_prefix = encode_row_key_prefix(table_id);
        let mut row_key_prefix_next = row_key_prefix.clone();
        convert_to_prefix_next(&mut row_key_prefix_next);
        let start_key = snap_access.get_start_key();
        let end_key = snap_access.get_end_key();
        let bound_start = if let Some(keyspace_prefix) = ApiV2::get_keyspace_prefix(start_key) {
            &start_key[keyspace_prefix.len()..]
        } else {
            start_key
        };
        let bound_end = if let Some(keyspace_prefix) = ApiV2::get_keyspace_prefix(end_key) {
            if end_key == keyspace_prefix {
                GLOBAL_SHARD_END_KEY
            } else {
                &end_key[keyspace_prefix.len()..]
            }
        } else {
            end_key
        };

        info!("new cloud columnar reader with schema: {:?}", schema);
        if is_common_handle {
            let start_handle = if &*bound_start > row_key_prefix.as_slice() {
                decode_common_handle(bound_start.as_ref()).unwrap_or(&[])
            } else {
                &[]
            };
            let end_handle = if &*bound_end < row_key_prefix_next.as_slice() {
                decode_common_handle(bound_end.as_ref()).unwrap_or(GLOBAL_COMMON_HANDLE_END)
            } else {
                GLOBAL_COMMON_HANDLE_END
            };
            futures::executor::block_on(reader.reader.set_handle_range(start_handle, end_handle))
                .unwrap();
        } else {
            let start_handle = if &*bound_start > row_key_prefix.as_slice() {
                decode_int_handle(bound_start.as_ref()).unwrap_or(i64::MIN)
            } else {
                i64::MIN
            };
            let end_handle = if &*bound_end < row_key_prefix_next.as_slice() {
                decode_int_handle(bound_end.as_ref())
                    .map(|h| Some(h))
                    .unwrap_or(None)
            } else {
                None
            };
            futures::executor::block_on(
                reader.reader.set_int_handle_range(start_handle, end_handle),
            )
            .unwrap();
        }
        Ok(reader)
    }

    pub fn ffi_read_block(&mut self, read_limit: usize) -> kvengine::table::Result<usize> {
        self.block.reset();
        let start = Instant::now_coarse();
        let ret = futures::executor::block_on(self.read_block_with_stats(read_limit));
        self.read_block_cost += start.saturating_elapsed_secs();
        ret
    }

    pub async fn read_block_with_stats(
        &mut self,
        read_limit: usize,
    ) -> kvengine::table::Result<usize> {
        let start = tokio::time::Instant::now();
        let ret = self.reader.read_block(&mut self.block, read_limit).await;
        self.real_read_block_cost += start.elapsed().as_secs_f64();
        ret
    }

    pub fn ffi_read_handle(&mut self) -> Vec<u8> {
        let start = Instant::now_coarse();
        let mut data = vec![];
        let col_id = self.block.get_handle_buf().col_id();
        let col_info = self.schema.find_column_by_id(col_id as i64).unwrap();
        self.block.get_handle_buf().serialize_for_tiflash(
            &mut data,
            col_info.get_tp() as i32,
            Self::is_unsigned(&col_info),
            col_info.get_column_len() as u8,
        );
        self.serialize_cost += start.saturating_elapsed_secs();
        data
    }

    pub fn ffi_read_version(&mut self) -> Vec<u8> {
        let start = Instant::now_coarse();
        let mut data = vec![];
        let col_id = self.block.get_version_buf().col_id();
        let col_info = self.schema.find_column_by_id(col_id as i64).unwrap();
        self.block.get_version_buf().serialize_for_tiflash(
            &mut data,
            col_info.get_tp() as i32,
            Self::is_unsigned(&col_info),
            col_info.get_column_len() as u8,
        );
        self.serialize_cost += start.saturating_elapsed_secs();
        data
    }

    fn is_unsigned(col_info: &ColumnInfo) -> bool {
        match FieldTypeFlag::from_bits(col_info.get_flag() as u32) {
            Some(flag) => flag.contains(FieldTypeFlag::UNSIGNED),
            None => false,
        }
    }

    pub fn ffi_read_column(&mut self, col_id: i64) -> Vec<u8> {
        let start = Instant::now_coarse();
        let mut data = vec![];
        let col_info = self.schema.find_column_by_id(col_id).unwrap();
        if col_info.get_pk_handle() {
            self.block.get_handle_buf().serialize_for_tiflash(
                &mut data,
                col_info.get_tp() as i32,
                Self::is_unsigned(&col_info),
                col_info.get_column_len() as u8,
            );
        } else {
            self.block.get_column(col_id).serialize_for_tiflash(
                &mut data,
                col_info.get_tp() as i32,
                Self::is_unsigned(&col_info),
                col_info.get_column_len() as u8,
            );
        }
        self.serialize_cost += start.saturating_elapsed_secs();
        data
    }
}

impl Drop for CloudColumnarReader {
    fn drop(&mut self) {
        info!(
            "CloudColumnarReader dropped, table_id: {} read_block_cost: {:.3}s, real_read_block_cost: {:.3}s, serialize_cost: {:.3}s",
            self.schema.table_id,
            self.read_block_cost,
            self.real_read_block_cost,
            self.serialize_cost
        );
    }
}

pub const USER_META_FORMAT_V1: u8 = 1;

#[derive(Clone, Copy)]
pub struct UserMeta {
    pub start_ts: u64,
    pub commit_ts: u64,
}

impl UserMeta {
    pub fn from_slice(buf: &[u8]) -> Self {
        assert_eq!(buf[0], USER_META_FORMAT_V1);
        Self {
            start_ts: LittleEndian::read_u64(&buf[1..]),
            commit_ts: LittleEndian::read_u64(&buf[9..]),
        }
    }
}
