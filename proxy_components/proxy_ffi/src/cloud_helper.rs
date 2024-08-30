// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    convert::TryInto,
    sync::{Arc, RwLock},
    time::Duration,
};

use api_version::{ApiV2, KeyMode, KvFormat};
use byteorder::{ByteOrder, LittleEndian};
use cloud_encryption::MasterKey;
use dashmap::DashMap;
use engine_traits::CF_RAFT;
use hyper::Body;
use kvengine::{
    decode_snapshot_from_bytes,
    dfs::Dfs,
    table::{
        columnar::{Block, ColumnarMergeReader, ColumnarReader, Schema},
        is_deleted,
    },
    txn_chunk_manager::TxnChunkManager,
    IdVer, Shard, SnapAccess, GLOBAL_SHARD_END_KEY,
};
use kvproto::raft_serverpb::RegionLocalState;
use pd_client::{PdClient, RpcClient};
use protobuf::Message;
use security::SecurityManager;
use tikv_util::{
    codec::{
        bytes::{encode_bytes, BytesEncoder},
        number::NumberEncoder,
    },
    error, info,
};
use tipb::ColumnInfo;
use txn_types::{Key, WriteType};

use crate::{
    interfaces_ffi::{BaseBuffView, EngineIteratorSeekType},
    RaftStoreProxyEngineTrait,
};

const CF_WRITE_IDX: usize = 0;
const CF_LOCK_IDX: usize = 1;

#[derive(Clone)]
pub struct CloudHelper {
    dfs: Arc<dyn Dfs>,
    shard_map: Arc<DashMap<(IdVer, u64), Arc<Shard>>>,
    txn_chunk_mgr: TxnChunkManager,
    pd_client: Option<Arc<dyn PdClient>>,
    // snapshot_cache:
}

impl CloudHelper {
    pub fn new(
        dfs: Arc<dyn Dfs>,
        txn_chunk_mgr: TxnChunkManager,
        pd_client: Option<Arc<RpcClient>>,
    ) -> Self {
        Self {
            dfs: dfs.clone(),
            shard_map: Arc::new(DashMap::new()),
            txn_chunk_mgr,
            pd_client,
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
        let runtime = self.dfs.get_runtime();

        let entry = self.shard_map.entry((id_ver, meta_seq)).or_insert_with(|| {
            let shard = runtime.block_on(Shard::from_change_set(
                format!("{:?}", id_ver),
                self.dfs.clone(),
                cs_pb,
                vec![],
                false,
                &master_key.unwrap(),
                None,
                self.txn_chunk_mgr.clone(),
            ));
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
        master_key: Option<MasterKey>,
    ) -> Option<CloudColumnarReader> {
        let runtime = self.dfs.get_runtime();
        let resp = runtime.block_on(
            self.pd_client
                .as_ref()
                .unwrap()
                .get_region_leader_by_id(shard_id),
        );
        if let Ok(Some((_, leader))) = resp {
            let store_id = leader.get_store_id();
            if let Ok(store) = self.pd_client.as_ref().unwrap().get_store(store_id) {
                let status_address = store.get_status_address();
                let security_mgr = self.pd_client.as_ref().unwrap().get_security_mgr();
                let snap = runtime.block_on(request_snapshot_from_leader(
                    security_mgr,
                    self.dfs.clone(),
                    self.txn_chunk_mgr.clone(),
                    status_address,
                    shard_id,
                    shard_ver,
                    start_ts,
                    Duration::from_secs(10),
                    &maser_key.unwrap(),
                ));
                if let Some(snap) = snap {
                    return Some(CloudColumnarReader::new(snap, table_id, columns));
                }
            } else {
                return None;
            }
        } else {
            error!("get region failed"; "err" => ?resp);
            return None;
        }
        None
    }
}

async fn request_snapshot_from_leader(
    security_mgr: Arc<SecurityManager>,
    dfs: Arc<dyn dfs::Dfs>,
    txn_chunk_manager: TxnChunkManager,
    addr: &str,
    shard_id: u64,
    shard_ver: u64,
    start_ts: u64,
    timeout: Duration,
    master_key: &MasterKey,
) -> Option<SnapAccess> {
    let uri = security_mgr
        .build_uri(format! {"{}/kvengine/snapshot/{}?start_ts={}&shard_ver={}", addr, shard_id, start_ts, shard_ver});
    let req = || Request::get(uri.clone()).body(vec![]).unwrap();
    let start_time = Instant::now_coarse();
    let mut last_err = None;
    let tag = format!("{}:{}", shard_id, shard_ver);
    while start_time.saturating_elapsed() < timeout {
        let req = req();
        match send_req_to_store(req, security_mgr.clone()).await {
            Ok(resp) => {
                let (mem_data, snap_data) = decode_snapshot_from_bytes(&resp).unwrap();
                Some(SnapAccess::construct_snapshot(
                    tag,
                    dfs,
                    mem_data,
                    snap_data,
                    master_key,
                    None,
                    txn_chunk_manager,
                ))
            }
            Err(err) => {
                last_err = Some(err);
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
    None
}

async fn send_req_to_store(
    req: Request<Body>,
    security_mgr: Arc<SecurityManager>,
) -> Result<Bytes> {
    let client = security_mgr.http_client(hyper::Client::builder())?;
    let uri = req.uri().clone();
    let resp = client.request(req).await?;
    if !resp.status().is_success() {
        let status = resp.status();
        let body = hyper::body::to_bytes(resp.into_body()).await.unwrap();
        return Err(format!("{:?} {:?}: {:?}", uri, status, body));
    }
    match hyper::body::to_bytes(resp.into_body()).await {
        Ok(body) => Ok(body),
        Err(e) => Err(format!("{:?}: {:?}" uri, e)),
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
    reader: ColumnarMergeReader,
    block: Block,
    schema: Schema,
}

impl CloudColumnarReader {
    pub fn new(snap_access: SnapAccess, table_id: i64, columns: &[ColumnInfo]) -> Self {
        let merge_reader = snap_access
            .new_columnar_merge_reader(table_id, columns)
            .unwrap();
        let is_common_handle = merge_reader.schema().is_common_handle();
        let schema_file = snap_access.get_schema_file().unwrap();
        let mut table_schema = schema_file.get_table(table_id).unwrap();
        let mut schema_buf = SchemaBuf {
            table_id,
            handle_column: table_schema.handle_column.clone(),
            version_column: table_schema.version_column.clone(),
            txn_id_column: None,
            columns: columns.to_vec(),
            pk_col_ids: table_schema.pk_col_ids.clone(),
        };
        schema_buf
            .columns
            .retain(|c| !c.get_pk_handle() && c.get_column_id() != HANDLE_COL_ID as i64);
        let schema = Schema::new(schema_buf);
        let block = Block::new(&schema);

        let mut reader = Self {
            reader: merge_reader,
            block,
            schema: schema.clone(),
        };
        if is_common_handle {
            reader.reader.seek(&vec![]).unwrap();
        } else {
            reader.reader.seek(&i64::MIN.to_le_bytes()).unwrap();
        }
        reader
    }

    pub fn ffi_read_block(&mut self, read_limit: usize) -> kvengine::table::Result<usize> {
        self.reader.read(&mut self.block, read_limit)
    }

    pub fn ffi_read_handle(&mut self) -> Vec<u8> {
        let mut data = vec![];
        let col_id = self.block.get_handle_buf().col_id();
        let col_info = self.schema.find_column_by_id(col_id as i64).unwrap();
        self.block
            .get_handle_buf()
            .serialize_for_tiflash(&mut data, col_info.get_tp() as i32);
        data
    }

    pub fn ffi_read_version(&mut self) -> Vec<u8> {
        let mut data = vec![];
        let col_id = self.block.get_version_buf().col_id();
        let col_info = self.schema.find_column_by_id(col_id as i64).unwrap();
        self.block
            .get_version_buf()
            .serialize_for_tiflash(&mut data, col_info.get_tp() as i32);
        data
    }

    pub fn ffi_read_column(&mut self, col_id: i64) -> Vec<u8> {
        let mut data = vec![];
        let col_info = self.schema.find_column_by_id(col_id).unwrap();
        self.block
            .get_column(col_id)
            .serialize_for_tiflash(&mut data, col_info.get_tp() as i32);
        data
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
