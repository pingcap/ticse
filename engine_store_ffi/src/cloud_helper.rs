// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    convert::TryInto,
    sync::{Arc, RwLock},
};

use byteorder::{ByteOrder, LittleEndian};
use engine_tiflash::RocksEngine;
use engine_traits::{Peekable, CF_RAFT};
use kvengine::{
    dfs::Dfs,
    read::SnapAccess,
    table::{is_deleted, sstable::InMemFile},
    ChangeSet, FileMeta,
};
use kvproto::raft_serverpb::RegionLocalState;
use tikv_util::{
    codec::{bytes::BytesEncoder, number::NumberEncoder},
    error, info,
};
use txn_types::{Key, WriteType};

#[derive(Clone)]
pub struct CloudHelper {
    dfs: Arc<dyn Dfs>,
}

impl CloudHelper {
    pub fn new(dfs: Arc<dyn Dfs>) -> Self {
        Self { dfs }
    }
}

impl CloudHelper {
    pub fn make_sst_reader(
        &self,
        cs_pb: kvenginepb::ChangeSet,
        kv_engine: &RwLock<Option<RocksEngine>>,
    ) -> CloudSstReader {
        let cs_pb = Self::transform_ingest_files_cs(cs_pb, kv_engine);
        let runtime = self.dfs.get_runtime();
        let snap_access =
            runtime.block_on(SnapAccess::from_change_set(self.dfs.clone(), cs_pb, false));
        CloudSstReader::new(&snap_access, 0)
    }

    pub fn make_lock_sst_reader(
        &self,
        cs_pb: kvenginepb::ChangeSet,
        kv_engine: &RwLock<Option<RocksEngine>>,
    ) -> CloudSstReader {
        let cs_pb = Self::transform_ingest_files_cs(cs_pb, kv_engine);
        let runtime = self.dfs.get_runtime();
        let snap_access =
            runtime.block_on(SnapAccess::from_change_set(self.dfs.clone(), cs_pb, false));
        CloudSstReader::new(&snap_access, 1)
    }

    pub fn transform_ingest_files_cs(
        cs_pb: kvenginepb::ChangeSet,
        kv_engine: &RwLock<Option<RocksEngine>>,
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
            let state: RegionLocalState = match engine.get_msg_cf(CF_RAFT, &region_state_key) {
                Ok(Some(s)) => s,
                e => panic!("failed to get regions state of {:?}: {:?}", region_id, e),
            };
            let enc_outer_start = state.get_region().get_start_key().to_vec();
            let enc_outer_end = state.get_region().get_end_key().to_vec();
            let inner_key_off = match engine.get_value_cf(CF_RAFT, &region_inner_key) {
                Ok(Some(v)) => u32::from_be_bytes(v[0..4].try_into().unwrap()) as usize,
                Ok(None) => 0,
                e => panic!(
                    "failed to get regions inner_key_off of {:?}: {:?}",
                    region_id, e
                ),
            };

            let outter_start = Key::from_encoded_slice(&enc_outer_start).to_raw().unwrap();
            let outter_end = Key::from_encoded_slice(&enc_outer_end).to_raw().unwrap();
            snap.set_outer_start(outter_start);
            snap.set_outer_end(outter_end);
            snap.set_inner_key_off(inner_key_off as u32);
            snap.set_l0_creates(ingest_files.get_l0_creates().into());
            snap.set_table_creates(ingest_files.get_table_creates().into());
            snap.set_blob_creates(ingest_files.get_blob_creates().into());
            snap.set_properties(ingest_files.get_properties().clone());
            // TODO: max_ts?
            cs.set_snapshot(snap);
            cs
        } else {
            cs_pb
        }
    }
}

pub struct CloudSstReader {
    iter: kvengine::read::Iterator,
    key_buf: Vec<u8>,
    val_buf: Vec<u8>,
    cf: usize,
}

impl CloudSstReader {
    pub fn new(snap_access: &SnapAccess, cf: usize) -> Self {
        let all_versions = cf == 0;
        let iter = snap_access.new_iterator(cf, false, all_versions, None, false);
        let outer_start = snap_access.get_start_key();
        let outer_end = snap_access.get_end_key();

        info!(
            "new sst reader cf: {} start: {:?} end: {:?}",
            cf, outer_start, outer_end
        );
        let mut reader = Self {
            iter,
            key_buf: vec![],
            val_buf: vec![],
            cf,
        };
        reader.iter.seek(&outer_start);
        reader.sync_iter();
        reader
    }

    pub fn ffi_remained(&self) -> u8 {
        (!self.key_buf.is_empty()) as u8
    }

    pub fn ffi_key(&self) -> crate::BaseBuffView {
        self.key_buf.as_slice().into()
    }

    pub fn ffi_val(&self) -> crate::BaseBuffView {
        self.val_buf.as_slice().into()
    }

    fn sync_write_cf_iter(&mut self) {
        self.key_buf.truncate(0);
        while self.iter.valid() {
            if is_deleted(self.iter.meta()) {
                self.iter.next();
                continue;
            }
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
            if is_deleted(self.iter.meta()) {
                self.iter.next();
                continue;
            }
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
