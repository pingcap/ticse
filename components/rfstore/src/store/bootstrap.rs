// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::atomic::{AtomicU32, Ordering};

use api_version::{
    api_v2::{DEFAULT_KEYSPACE_ID, SYSTEM_KEYSPACE_ID},
    ApiV2,
};
use bytes::{Buf, BufMut};
use kvproto::{
    metapb,
    raft_serverpb::{PeerState, RegionLocalState, StoreIdent},
};
use protobuf::{Message, RepeatedField};
use rfengine::{
    raft_state_key, region_state_key, KV_ENGINE_META_KEY, PREPARE_BOOTSTRAP_KEY, STORE_IDENT_KEY,
};
use tikv_util::{box_err, codec::bytes::encode_bytes, store::new_peer};

use super::peer_storage::{write_initial_raft_state, INIT_EPOCH_CONF_VER, INIT_EPOCH_VER};
use crate::{
    store::{
        raw_end_key, raw_start_key, write_peer_state, Engines, EMPTY_KEY, RAFT_INIT_LOG_INDEX,
        RAFT_INIT_LOG_TERM, TERM_KEY,
    },
    Result,
};

#[cfg(not(any(test, feature = "testexport")))]
/// The keyspace id for bootstrapping.
///
/// Use `SYSTEM` keyspace by default.
static BOOTSTRAP_KEYSPACE_ID: AtomicU32 = AtomicU32::new(SYSTEM_KEYSPACE_ID);
#[cfg(any(test, feature = "testexport"))]
/// For testing, use `DEFAULT` keyspace by default.`
static BOOTSTRAP_KEYSPACE_ID: AtomicU32 = AtomicU32::new(DEFAULT_KEYSPACE_ID);

#[cfg(any(test, feature = "testexport"))]
pub fn reset_bootstrap_keyspace_id(keyspace_id: u32) {
    BOOTSTRAP_KEYSPACE_ID.store(keyspace_id, Ordering::Release);
}

pub fn get_bootstrap_keyspace_id() -> u32 {
    BOOTSTRAP_KEYSPACE_ID.load(Ordering::Acquire)
}

pub fn initial_region(store_id: u64, region_id: u64, peer_id: u64) -> metapb::Region {
    let mut region = metapb::Region::default();
    region.set_id(region_id);
    match get_bootstrap_keyspace_id() {
        DEFAULT_KEYSPACE_ID => {
            region.set_start_key(EMPTY_KEY.to_vec());
            region.set_end_key(EMPTY_KEY.to_vec());
        }
        id => {
            assert_eq!(id, SYSTEM_KEYSPACE_ID);
            // Initialize the first region with the `SYSTEM` keyspace.
            //
            // Note: This change from initializing with the `DEFAULT` keyspace to the
            // `SYSTEM` keyspace aligns with the global design for inner keyspace usage
            // in the next-generation architecture. The `SYSTEM` keyspace is reserved
            // for system/internal metadata and ensures consistency with the intended
            // separation of user and system data.
            let (start_key, end_key) = ApiV2::get_system_keyspace_range();
            region.set_start_key(encode_bytes(&start_key));
            region.set_end_key(encode_bytes(&end_key));
        }
    }
    region.mut_region_epoch().set_version(INIT_EPOCH_VER);
    region.mut_region_epoch().set_conf_ver(INIT_EPOCH_CONF_VER);
    region.mut_peers().push(new_peer(store_id, peer_id));
    region
}

// Bootstrap the store, the DB for this store must be empty and has no data.
//
// FIXME: ER typaram should just be impl KvEngine, but RaftEngine doesn't
// support the `is_range_empty` query yet.
pub fn bootstrap_store(engines: &Engines, cluster_id: u64, store_id: u64) -> Result<()> {
    if engines.kv.size() > 1 {
        return Err(box_err!("kv store is not empty and has already had data."));
    }
    if !engines.raft.is_empty() {
        return Err(box_err!(
            "raft store is not empty and has already had data."
        ));
    }
    let mut ident = StoreIdent::default();

    ident.set_cluster_id(cluster_id);
    ident.set_store_id(store_id);
    let bin = ident.write_to_bytes().unwrap();
    let mut wb = rfengine::WriteBatch::new();
    wb.set_state(0, 0, STORE_IDENT_KEY, bin.as_slice());
    engines.raft.write(wb)?;
    Ok(())
}

pub fn load_store_ident(engines: &Engines) -> Option<StoreIdent> {
    match engines.raft.get_state(0, STORE_IDENT_KEY) {
        None => None,
        Some(bin) => {
            let mut ident = StoreIdent::default();
            ident.merge_from_bytes(&bin).unwrap();
            Some(ident)
        }
    }
}

/// The first phase of bootstrap cluster
///
/// Write the first region meta and prepare state.
pub fn prepare_bootstrap_cluster(
    engines: &Engines,
    region: &metapb::Region,
    peer_id: u64,
) -> Result<()> {
    let mut state = RegionLocalState::default();
    state.set_region(region.clone());
    let mut raft_wb = rfengine::WriteBatch::new();
    let val = state.write_to_bytes().unwrap();
    raft_wb.set_state(0, 0, PREPARE_BOOTSTRAP_KEY, val.as_slice());
    write_peer_state(&mut raft_wb, peer_id, region, PeerState::Normal, None);
    let region_version = region.get_region_epoch().get_version();
    write_initial_raft_state(&mut raft_wb, peer_id, region.get_id(), region_version);
    let change_set = initial_change_set(region, region_version);
    let cs_bin = change_set.write_to_bytes().unwrap();
    raft_wb.set_state(peer_id, region.get_id(), KV_ENGINE_META_KEY, &cs_bin);
    engines.raft.write(raft_wb)?;
    engines.kv.ingest(change_set, true)?;
    Ok(())
}

pub fn initial_change_set(region: &metapb::Region, shard_ver: u64) -> kvengine::ChangeSet {
    let mut change_set = kvenginepb::ChangeSet::default();
    change_set.set_shard_id(region.get_id());
    change_set.set_shard_ver(shard_ver);
    change_set.set_sequence(RAFT_INIT_LOG_INDEX);
    let mut snap = kvenginepb::Snapshot::default();
    match get_bootstrap_keyspace_id() {
        DEFAULT_KEYSPACE_ID => {
            snap.set_outer_end(kvengine::GLOBAL_SHARD_END_KEY.to_vec());
        }
        id => {
            assert_eq!(id, SYSTEM_KEYSPACE_ID);

            snap.set_outer_start(raw_start_key(region));
            snap.set_outer_end(raw_end_key(region));
        }
    }
    snap.set_data_sequence(RAFT_INIT_LOG_INDEX);
    let props = new_initial_properties(region.get_id());
    snap.set_properties(props);
    change_set.set_snapshot(snap);
    kvengine::ChangeSet::new(change_set)
}

fn new_initial_properties(shard_id: u64) -> kvenginepb::Properties {
    let mut props = kvenginepb::Properties::default();
    props.set_shard_id(shard_id);
    props.set_keys(RepeatedField::from_slice(&[TERM_KEY.to_string()]));
    let mut val = Vec::with_capacity(8);
    val.put_u64_le(RAFT_INIT_LOG_TERM);
    props.set_values(RepeatedField::from_slice(&[val]));
    props
}

// Clear first region meta and prepare key.
pub fn clear_prepare_bootstrap_cluster(engines: &Engines, region: &metapb::Region) -> Result<()> {
    let region_id = region.get_id();
    let region_ver = region.get_region_epoch().get_version();
    let peer_id = region.get_peers().first().unwrap().id;
    let mut wb = rfengine::WriteBatch::new();
    wb.set_state(0, 0, PREPARE_BOOTSTRAP_KEY, &[]);
    let state_key = region_state_key(region_ver);
    wb.set_state(peer_id, region_id, state_key.chunk(), &[]);
    let raft_state_key = raft_state_key(region_ver);
    wb.set_state(peer_id, region_id, raft_state_key.chunk(), &[]);
    wb.set_state(peer_id, region_id, KV_ENGINE_META_KEY, &[]);
    engines.raft.write(wb)?;
    engines.kv.remove_shard(region_id);
    Ok(())
}

pub fn clear_prepare_bootstrap_state(engines: &Engines) -> Result<()> {
    let mut wb = rfengine::WriteBatch::new();
    wb.set_state(0, 0, PREPARE_BOOTSTRAP_KEY, &[]);
    engines.raft.write(wb)?;
    Ok(())
}
