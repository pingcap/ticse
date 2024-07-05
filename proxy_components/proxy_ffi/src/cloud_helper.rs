// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    convert::TryInto,
    sync::{Arc, RwLock},
};

use api_version::{ApiV2, KeyMode, KvFormat};
use byteorder::{ByteOrder, LittleEndian};
use cloud_encryption::MasterKey;
use dashmap::DashMap;
use engine_traits::CF_RAFT;
use kvengine::{
    dfs::Dfs, table::is_deleted, txn_chunk_manager::TxnChunkManager, IdVer, Shard, SnapAccess,
    GLOBAL_SHARD_END_KEY,
};
use kvproto::raft_serverpb::RegionLocalState;
use protobuf::Message;
use tikv_util::{
    codec::{
        bytes::{encode_bytes, BytesEncoder},
        number::NumberEncoder,
    },
    info,
};
use txn_types::{Key, WriteType};

use crate::{
    interfaces_ffi::{BaseBuffView, EngineIteratorSeekType},
    RaftStoreProxyEngineTrait,
};

const CF_WRITE_IDX: usize = 0;
const CF_LOCK_IDX: usize = 1;

const TXN_CHUNK_MANAGER_POOL_SIZE: usize = 8;
#[derive(Clone)]
pub struct CloudHelper {
    dfs: Arc<dyn Dfs>,
    shard_map: Arc<DashMap<(IdVer, u64), Arc<Shard>>>,
    txn_chunk_mgr: TxnChunkManager,
}

impl CloudHelper {
    pub fn new(dfs: Arc<dyn Dfs>) -> Self {
        Self {
            dfs: dfs.clone(),
            shard_map: Arc::new(DashMap::new()),
            txn_chunk_mgr: TxnChunkManager::new_in_mem(dfs, TXN_CHUNK_MANAGER_POOL_SIZE),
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
                self.dfs.clone(),
                cs_pb,
                None,
                false,
                &master_key.unwrap(),
                None,
                Some(self.txn_chunk_mgr.clone()),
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
