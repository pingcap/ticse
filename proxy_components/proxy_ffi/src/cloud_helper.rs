// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    convert::TryInto,
    sync::{atomic::AtomicUsize, Arc, RwLock},
};

use byteorder::{ByteOrder, LittleEndian};
use cloud_encryption::MasterKey;
use dashmap::DashMap;
use engine_traits::CF_RAFT;
use kvengine::{dfs::Dfs, table::is_deleted, IdVer, SnapAccess};
use kvproto::raft_serverpb::RegionLocalState;
use protobuf::Message;
use tikv_util::{
    codec::{bytes::BytesEncoder, number::NumberEncoder},
    info,
};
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
    snap_access_map: Arc<DashMap<(IdVer, usize /* cf */), SnapAccess>>,
    reader_counter_map: Arc<DashMap<(IdVer, usize /* cf */), AtomicUsize>>,
}

impl CloudHelper {
    pub fn new(dfs: Arc<dyn Dfs>) -> Self {
        Self {
            dfs,
            snap_access_map: Arc::new(DashMap::new()),
            reader_counter_map: Arc::new(DashMap::new()),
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
        let id_ver = IdVer::from_change_set(&cs_pb);
        self.reader_counter_map
            .entry((id_ver, CF_WRITE_IDX))
            .or_insert(AtomicUsize::new(0))
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        let snap_access =
            Self::get_or_create_snap_access(&self, cs_pb, kv_engine, master_key, CF_WRITE_IDX);
        CloudSstReader::new(snap_access, CF_WRITE_IDX, Arc::new(self.clone()))
    }

    pub fn make_lock_sst_reader(
        &self,
        cs_pb: kvenginepb::ChangeSet,
        kv_engine: &RwLock<Option<Box<dyn RaftStoreProxyEngineTrait + Sync + Send>>>,
        master_key: Option<MasterKey>,
    ) -> CloudSstReader {
        let id_ver = IdVer::from_change_set(&cs_pb);
        self.reader_counter_map
            .entry((id_ver, CF_LOCK_IDX))
            .or_insert(AtomicUsize::new(0))
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        let snap_access =
            Self::get_or_create_snap_access(&self, cs_pb, kv_engine, master_key, CF_LOCK_IDX);
        CloudSstReader::new(snap_access, CF_LOCK_IDX, Arc::new(self.clone()))
    }

    fn get_or_create_snap_access(
        &self,
        cs_pb: kvenginepb::ChangeSet,
        kv_engine: &RwLock<Option<Box<dyn RaftStoreProxyEngineTrait + Sync + Send>>>,
        master_key: Option<MasterKey>,
        cf: usize,
    ) -> SnapAccess {
        let id_ver = IdVer::from_change_set(&cs_pb);
        let cs_pb = Self::transform_cs(cs_pb, kv_engine, cf);
        let runtime = self.dfs.get_runtime();
        if let Some(snap) = self.snap_access_map.get(&(id_ver, cf)) {
            return snap.clone();
        }
        let snap_access = runtime.block_on(SnapAccess::from_change_set(
            self.dfs.clone(),
            cs_pb.clone(),
            false,
            &master_key.unwrap(),
        ));
        self.snap_access_map
            .insert((id_ver, cf), snap_access.clone());
        snap_access
    }

    pub fn decr_reader_count(&self, id_ver: IdVer, cf: usize) {
        if let Some(count) = self.reader_counter_map.get(&(id_ver, cf)) {
            let prev_count = count.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
            // NOTE: The count reference must be dropped before the following remove
            // operation, or it will cause deadlock.
            drop(count);
            if prev_count == 1 {
                self.reader_counter_map.remove(&(id_ver, cf));
                self.snap_access_map.remove(&(id_ver, cf));
            }
        }
    }

    fn transform_cs(
        cs_pb: kvenginepb::ChangeSet,
        kv_engine: &RwLock<Option<Box<dyn RaftStoreProxyEngineTrait + Sync + Send>>>,
        cf: usize,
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
            let region_inner_key = keys::region_inner_key_off_key(region_id);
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
            let mut inner_key_off = 0;
            engine.get_value_cf(CF_RAFT, &region_inner_key, &mut |value: Result<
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

            let outer_start = Key::from_encoded_slice(&enc_outer_start).to_raw().unwrap();
            let outer_end = Key::from_encoded_slice(&enc_outer_end).to_raw().unwrap();
            snap.set_outer_start(outer_start);
            snap.set_outer_end(outer_end);
            snap.set_inner_key_off(inner_key_off as u32);
            snap.set_l0_creates(ingest_files.get_l0_creates().into());

            // Filter tables in cf, avoid useless table downloads
            snap.set_table_creates(
                ingest_files
                    .get_table_creates()
                    .iter()
                    .filter(|tc| tc.get_cf() == cf as i32)
                    .cloned()
                    .collect(),
            );

            // Blob only used in write cf
            if cf == CF_WRITE_IDX {
                snap.set_blob_creates(ingest_files.get_blob_creates().into());
            }

            snap.set_properties(ingest_files.get_properties().clone());
            cs.set_snapshot(snap);
            cs
        } else {
            assert!(cs_pb.has_snapshot());

            let mut cs = cs_pb.clone();
            let mut snap = cs.take_snapshot();
            let table_creates = snap.take_table_creates();

            // Filter tables in cf, avoid useless table downloads
            snap.set_table_creates(
                table_creates
                    .iter()
                    .filter(|tc| tc.get_cf() == cf as i32)
                    .cloned()
                    .collect(),
            );

            // Blob only used in write cf, remove from snapshot if cf is lock
            if cf == CF_LOCK_IDX {
                _ = snap.take_blob_creates();
            }
            cs.set_snapshot(snap);
            cs
        }
    }
}

pub struct CloudSstReader {
    snap_access: SnapAccess,
    iter: kvengine::read::Iterator,
    key_buf: Vec<u8>,
    val_buf: Vec<u8>,
    cf: usize,
    helper: Arc<CloudHelper>,
}

impl CloudSstReader {
    pub fn new(snap_access: SnapAccess, cf: usize, helper: Arc<CloudHelper>) -> Self {
        let all_versions = cf == 0;
        let iter = snap_access.new_iterator(cf, false, all_versions, None, false);
        let outer_start = snap_access.get_start_key();
        let outer_end = snap_access.get_end_key();

        info!(
            "create new sst reader, cf: {} start: {:?} end: {:?}",
            cf, outer_start, outer_end
        );
        let mut reader = Self {
            snap_access: snap_access.clone(),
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
        let key_count = count - 1;
        // The boundary keys are sorted in ascending order.
        // NOTE: the keys are in encoded format.
        let all_boundary_keys = self.snap_access.get_boundary_enc_keys();
        // If there has not enough boundary keys, TiFlash will handle data transform
        // sequentially. So just return empty.
        if all_boundary_keys.len() < key_count as usize {
            return vec![];
        }

        let step = (all_boundary_keys.len() - 1) as f64 / key_count as f64;
        let mut selected_idx = vec![];
        for i in 0..key_count {
            let mut idx = ((i + 1) as f64 * step).round() as usize;
            // Check if the idx is over bound.
            if idx >= all_boundary_keys.len() {
                idx = all_boundary_keys.len() - 1;
            }
            selected_idx.push(idx);
        }
        let split_keys = selected_idx
            .iter()
            .map(|idx| all_boundary_keys[*idx].clone())
            .collect::<Vec<_>>();
        split_keys
    }

    pub fn ffi_approx_size(&self, cf: usize) -> u64 {
        let total = self.snap_access.get_cf_total_size(cf);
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
                let last = self.snap_access.get_end_key();
                self.iter.seek(last);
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
        let id_ver = self.snap_access.get_tag().id_ver;
        self.helper.decr_reader_count(id_ver, self.cf);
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
