// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashSet, path::PathBuf, str::FromStr, thread};

use api_version::{api_v2::KEYSPACE_PREFIX_LEN, ApiV2, KeyMode, KvFormat};
use bytes::{Buf, BufMut, BytesMut};
use clap::Args;
use http::{Request, Uri};
use hyper::Body;
use kvengine::ShardStats;
use kvproto::{
    metapb,
    metapb::PeerRole,
    raft_serverpb::{PeerState, RegionLocalState, StoreIdent},
};
use native_br::common::load_rf_engine_meta;
use protobuf::Message;
use rfengine::{
    raft_state_key, region_state_key, RfEngine, WriteBatch, KV_ENGINE_META_KEY,
    RAFT_TRUNCATED_STATE_KEY, REGION_META_KEY_BYTE, STORE_IDENT_KEY,
};
use rfstore::store::{state::RaftState, RAFT_INIT_LOG_INDEX, RAFT_INIT_LOG_TERM, TERM_KEY};
use tikv_util::{
    codec::{bytes::decode_bytes, number::NumberEncoder},
    error, info,
    time::Duration,
    warn,
};

#[derive(Args)]
pub struct UnsafeRecoverArgs {
    /// The path of the raft engine.
    #[clap(long)]
    pub path: PathBuf,

    /// Filter the region id to operate.
    #[clap(long)]
    pub region: Option<u64>,

    /// Filter the keyspace id regions to operate.
    #[clap(long)]
    pub keyspace: Option<u32>,

    /// Filter the table id regions to operate.
    #[clap(long)]
    pub table: Option<u64>,

    /// Destroy the target regions on the store.
    #[clap(long)]
    pub destroy: bool,

    /// create empty regions on the store.
    #[clap(long)]
    pub create_empty: Option<String>,

    /// Clear the target regions on the store.
    #[clap(long)]
    pub clear: bool,

    /// Set inner_key_off to kv engine meta, try scan other keyspace regions
    /// if set to `None`.
    #[clap(long)]
    pub enable_inner_key: Option<bool>,

    /// Check the region not loaded by server using status api, we can skip
    /// the check process if server is unavailable.
    #[clap(long)]
    pub skip_check: bool,

    /// Update the regions by removing the peers on the stores.
    /// Multiple stores are separated by ",".
    #[clap(long)]
    pub remove_stores: Option<String>,

    /// Commit the change.
    #[clap(long)]
    pub commit: bool,

    /// Operate on all regions.
    #[clap(long)]
    pub all: bool,
}

pub(crate) fn execute_unsafe_recover(args: UnsafeRecoverArgs) {
    let cfg = rfengine::RfEngineConfig::default();
    let rf = rfengine::RfEngine::open(&args.path, &cfg).unwrap();
    if let Some(create_empty) = args.create_empty {
        create_empty_regions(&rf, create_empty, args.commit);
        return;
    }
    let target_regions = if let Some(region_id) = args.region {
        let region_to_peers = rf.get_region_peer_map();
        let &peer_id = region_to_peers.get(&region_id).unwrap();
        let v = rf
            .get_state(peer_id, KV_ENGINE_META_KEY)
            .expect("region not found");
        let mut cs = kvenginepb::ChangeSet::new();
        cs.merge_from_bytes(&v).unwrap();
        let snap = cs.get_snapshot();
        let start = snap.get_outer_start();
        let keyspace_id = if ApiV2::parse_key_mode(start) == KeyMode::Txn {
            Some(ApiV2::get_u32_keyspace_id(ApiV2::get_keyspace_id(start)))
        } else {
            None
        };
        let inner_key_off = snap.get_inner_key_off();
        vec![(peer_id, region_id, cs.shard_ver, keyspace_id, inner_key_off)]
    } else if let Some(keyspace_id) = args.keyspace {
        let mut prefix = ApiV2::get_txn_keyspace_prefix(keyspace_id);
        if let Some(table_id) = args.table {
            prefix.put_u8(b't');
            prefix.encode_i64(table_id as i64).unwrap();
        }
        collect_prefix_regions(&rf, &prefix)
    } else if let Some(table_id) = args.table {
        let mut prefix = vec![b't'];
        prefix.encode_i64(table_id as i64).unwrap();
        collect_prefix_regions(&rf, &prefix)
    } else if args.all {
        collect_prefix_regions(&rf, &[])
    } else {
        panic!("no filter specified");
    };
    let mut wb = WriteBatch::new();
    if let Some(failed_stores_str) = args.remove_stores {
        let failed_stores: HashSet<u64> = parse_stores(&failed_stores_str);
        for (peer_id, region_id, region_version, ..) in target_regions {
            let region_state_key = region_state_key(region_version);
            let mut region_local_state = load_region_state(&rf, peer_id, &region_state_key);
            let region = region_local_state.mut_region();
            let old_region = region.clone();
            region.mut_region_epoch().conf_ver += 1;
            let mut new_peers = region.get_peers().to_vec();
            new_peers.retain(|peer| !failed_stores.contains(&peer.store_id));
            region.set_peers(new_peers.into());
            let region_state_val = region_local_state.write_to_bytes().unwrap();
            wb.set_state(peer_id, region_id, &region_state_key, &region_state_val);
            info!(
                "update region from {:?} to {:?}",
                old_region,
                region_local_state.get_region(),
            );
        }
    } else if args.destroy {
        for (peer_id, region_id, region_version, ..) in target_regions {
            rf.iterate_peer_states(peer_id, false, |k, _| {
                wb.set_state(peer_id, region_id, k, &[]);
            });
            let region_state_key = region_state_key(region_version);
            let mut region_local_state = load_region_state(&rf, peer_id, &region_state_key);
            region_local_state.state = PeerState::Tombstone;
            let region_state_val = region_local_state.write_to_bytes().unwrap();
            wb.set_state(peer_id, region_id, &region_state_key, &region_state_val);
            wb.truncate_raft_log(peer_id, region_id, u64::MAX);
            info!("destroy region {:?}", region_local_state);
        }
    } else if args.clear {
        if target_regions.is_empty() {
            info!("target regions is empty, skip clear");
            return;
        }
        let inner_key_off = match get_inner_key_off(args.enable_inner_key, &target_regions) {
            Ok(inner_key_off) => inner_key_off,
            Err(e) => {
                error!("get inner key off failed: {}", e);
                return;
            }
        };

        if !args.skip_check {
            match check_target_regions_exists(&target_regions) {
                Ok(true) => {
                    error!(
                        "target regions loaded by server, please confirm or add --skip-check to skip check"
                    );
                    return;
                }
                Ok(false) => {}
                Err(e) => {
                    error!(
                        "check_target_regions_exists failed {}, please confirm or add --skip-check to skip check",
                        e
                    );
                    return;
                }
            }
        }

        for (peer_id, region_id, region_version, ..) in target_regions {
            let raft_state_key = raft_state_key(region_version);
            let old_raft_state = load_raft_state(&rf, peer_id, &raft_state_key);
            let raft_state_last_index = old_raft_state.get_last_index();
            let raft_log_last_index = rf.get_last_index(peer_id).unwrap_or(RAFT_INIT_LOG_INDEX);
            let last_index = std::cmp::max(raft_state_last_index, raft_log_last_index);
            info!(
                "region: {} peer: {} truncate raft log to {}",
                region_id, peer_id, last_index
            );
            wb.truncate_raft_log(peer_id, region_id, last_index);

            let raft_log_term = rf
                .get_term(peer_id, last_index)
                .unwrap_or(RAFT_INIT_LOG_TERM);
            let old_kv_engine_meta = rf
                .get_state(peer_id, KV_ENGINE_META_KEY)
                .expect("region not found");
            let mut old_cs = kvenginepb::ChangeSet::new();
            old_cs.merge_from_bytes(&old_kv_engine_meta).unwrap();
            let snap = old_cs.get_snapshot();
            let mut properties = kvengine::Properties::new();
            properties = properties.apply_pb(snap.get_properties());
            let meta_term = properties.get(TERM_KEY).unwrap().get_u64_le();
            let term = std::cmp::max(raft_log_term, meta_term);

            let cs = write_engine_meta(
                &rf,
                &mut wb,
                peer_id,
                region_id,
                region_version,
                last_index,
                term,
                inner_key_off,
            );
            info!(
                "region: {} peer: {} reset kv engine meta {:?} -> {:?}",
                region_id, peer_id, old_cs, cs
            );

            write_truncated_state(&mut wb, peer_id, region_id, last_index, term);
            info!(
                "region: {} peer: {} reset truncated state to truncated_index: {} truncated_term: {}",
                region_id, peer_id, last_index, term
            );

            let raft_state = write_raft_state(
                &mut wb,
                peer_id,
                region_id,
                raft_state_key.chunk(),
                last_index,
                term,
            );
            info!(
                "region: {} peer: {} reset raft state {:?} -> {:?}",
                region_id, peer_id, old_raft_state, raft_state
            );
        }
    } else {
        for (peer_id, _, region_version, ..) in target_regions {
            let region_state_key = region_state_key(region_version);
            let region_local_state = load_region_state(&rf, peer_id, &region_state_key);
            info!("region: {:?}", region_local_state.get_region());
        }
    }
    if args.commit {
        info!("commit changes");
        rf.write(wb).unwrap();
        info!("done")
    }
}

fn get_inner_key_off(
    enable_inner_key: Option<bool>,
    target_regions: &[(u64, u64, u64, Option<u32>, u32)],
) -> Result<u32, String> {
    match enable_inner_key {
        Some(enable_inner_key) => {
            if enable_inner_key {
                Ok(KEYSPACE_PREFIX_LEN as u32)
            } else {
                Ok(0)
            }
        }
        None => {
            let mut first_inner_key_off = None;
            for (_, _, _, keyspace_id, inner_key_off) in target_regions {
                if keyspace_id.is_none() {
                    return Err(
                        "get_inner_key_off is not supportted in non-txn key mode".to_string()
                    );
                }
                let keyspace_id = keyspace_id.unwrap();
                if first_inner_key_off.is_none() {
                    first_inner_key_off = Some(inner_key_off);
                } else {
                    assert_eq!(
                        first_inner_key_off.unwrap(),
                        inner_key_off,
                        "keyspace {} has inconsistent inner key offset",
                        keyspace_id
                    );
                }
            }
            if let Some(inner_key_off) = first_inner_key_off {
                Ok(inner_key_off.to_owned())
            } else {
                Err("target regions is empty".to_string())
            }
        }
    }
}

fn check_target_regions_exists(
    target_regions: &[(u64, u64, u64, Option<u32>, u32)],
) -> Result<bool, String> {
    let http_client = hyper::client::Client::new();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build runtime");

    let local = tokio::task::LocalSet::new();
    for (_, region_id, ..) in target_regions {
        let mut retry = 0;
        loop {
            if retry > 10 {
                return Err(format!(
                    "check_target_regions_exists failed, shard_id: {}",
                    region_id
                ));
            }
            if retry > 0 {
                thread::sleep(Duration::from_secs(1));
            }
            retry += 1;

            let uri =
                Uri::from_str(&format!("http://127.0.0.1:20180/kvengine/{}", region_id)).unwrap();
            let req = Request::get(uri).body(Body::from("")).unwrap();
            match local.block_on(&rt, http_client.request(req)) {
                Ok(resp) => {
                    if resp.status().is_success() {
                        let body = local
                            .block_on(&rt, hyper::body::to_bytes(resp.into_body()))
                            .unwrap();
                        let shard_stats: ShardStats = serde_json::from_slice(&body).unwrap();
                        if shard_stats.id != 0 {
                            warn!("shard_id {} in loaded by server", region_id);
                            return Ok(true);
                        } else {
                            break;
                        }
                    } else {
                        continue;
                    }
                }
                Err(e) => {
                    error!(
                        "check_target_regions_exists failed, shard_id: {}, error: {:?}",
                        region_id, e
                    );
                    continue;
                }
            }
        }
    }
    Ok(false)
}

fn collect_prefix_regions(rf: &RfEngine, prefix: &[u8]) -> Vec<(u64, u64, u64, Option<u32>, u32)> {
    let region_peers = rf.get_region_peer_map();
    let mut prefix_peers = vec![];
    for (region_id, peer_id) in region_peers {
        if region_id == 0 {
            continue;
        }
        let engine_meta = load_rf_engine_meta(rf, peer_id).expect("engine meta not found");
        let snap = engine_meta.get_snapshot();
        let start = snap.get_outer_start();
        let keyspace_id = if ApiV2::parse_key_mode(start) == KeyMode::Txn {
            Some(ApiV2::get_u32_keyspace_id(ApiV2::get_keyspace_id(start)))
        } else {
            None
        };
        let inner_key_off = snap.get_inner_key_off();
        if start.starts_with(prefix) {
            prefix_peers.push((
                peer_id,
                region_id,
                engine_meta.shard_ver,
                keyspace_id,
                inner_key_off,
            ));
        }
    }
    prefix_peers
}

fn parse_stores(stores_str: &str) -> HashSet<u64> {
    stores_str
        .split(',')
        .map(|x| u64::from_str(x).unwrap())
        .collect()
}

fn load_region_state(rf: &RfEngine, peer_id: u64, key: &[u8]) -> RegionLocalState {
    let region_state_val = rf.get_state(peer_id, key).expect("region state not found");
    let mut region_local_state = RegionLocalState::new();
    region_local_state
        .merge_from_bytes(&region_state_val)
        .unwrap();
    region_local_state
}

fn load_raft_state(rf: &RfEngine, peer_id: u64, key: &[u8]) -> RaftState {
    let raft_state_val = rf.get_state(peer_id, key).expect("raft state not found");
    let mut raft_state = RaftState::default();
    raft_state.unmarshal(&raft_state_val);
    raft_state
}

fn load_store_ident(rf: &RfEngine) -> StoreIdent {
    let data = rf.get_state(0, STORE_IDENT_KEY).unwrap_or_default();
    let mut store_ident = StoreIdent::new();
    store_ident.merge_from_bytes(data.chunk()).unwrap();
    store_ident
}

fn write_engine_meta(
    rf: &RfEngine,
    wb: &mut WriteBatch,
    peer_id: u64,
    region_id: u64,
    ver: u64,
    index: u64,
    term: u64,
    inner_key_off: u32,
) -> kvenginepb::ChangeSet {
    let region_state_key = region_state_key(ver);
    let region_local_state = load_region_state(rf, peer_id, &region_state_key);
    let start_key = hex::encode(region_local_state.get_region().get_start_key());
    let end_key = hex::encode(region_local_state.get_region().get_end_key());
    let store_ident = load_store_ident(rf);
    let store_id = store_ident.store_id;
    let empty_region = EmptyRegion {
        region_id,
        store_id,
        peer_id,
        start_key,
        end_key,
        epoch_ver: ver,
        epoch_conf_ver: 0,
        inner_key_off,
    };
    let cs = empty_region.to_engine_meta_with_idx_term(index, term);
    let cs_val = cs.write_to_bytes().unwrap();
    wb.set_state(peer_id, region_id, KV_ENGINE_META_KEY, &cs_val);
    cs
}
fn write_truncated_state(wb: &mut WriteBatch, peer_id: u64, region_id: u64, index: u64, term: u64) {
    let mut ts_val = BytesMut::with_capacity(16);
    ts_val.put_u64_le(term);
    ts_val.put_u64_le(index);
    let ts = ts_val.freeze();
    wb.set_state(peer_id, region_id, RAFT_TRUNCATED_STATE_KEY, ts.chunk());
}

fn write_raft_state(
    wb: &mut WriteBatch,
    peer_id: u64,
    region_id: u64,
    key: &[u8],
    index: u64,
    term: u64,
) -> RaftState {
    let mut rs_val = BytesMut::with_capacity(40);
    rs_val.put_u64_le(term);
    rs_val.put_u64_le(0);
    rs_val.put_u64_le(index);
    rs_val.put_u64_le(index);
    rs_val.put_u64_le(index);
    let rs = rs_val.freeze();
    wb.set_state(peer_id, region_id, key, rs.chunk());
    let mut raft_state = RaftState::default();
    raft_state.unmarshal(rs.chunk());
    raft_state
}

fn create_empty_regions(rf: &RfEngine, empty_region_file: String, commit: bool) {
    let mut store_ident = StoreIdent::new();
    let data = rf.get_state(0, STORE_IDENT_KEY).unwrap_or_default();
    store_ident.merge_from_bytes(data.chunk()).unwrap();
    let region_map = rf.get_region_peer_map();
    let mut wb = WriteBatch::new();
    let data = std::fs::read(empty_region_file.as_str()).unwrap();
    let empty_regions: Vec<EmptyRegion> = serde_json::from_slice(&data).unwrap();
    for empty_region in &empty_regions {
        let peer_id = empty_region.peer_id;
        let region_id = empty_region.region_id;
        if rf
            .get_last_state_with_prefix(peer_id, &[REGION_META_KEY_BYTE])
            .is_some()
        {
            panic!("peer conflict peer_id: {}", peer_id);
        }
        if let Some(&old_peer_id) = region_map.get(&region_id) {
            panic!("region conflict {}, on peer {}", region_id, old_peer_id);
        }
        // reference rfstore::RaftState::marshal
        let raft_state_key = raft_state_key(empty_region.epoch_ver);
        let mut raft_state_val = BytesMut::with_capacity(40);
        raft_state_val.put_u64_le(RAFT_INIT_LOG_TERM);
        raft_state_val.put_u64_le(0);
        raft_state_val.put_u64_le(RAFT_INIT_LOG_INDEX);
        raft_state_val.put_u64_le(RAFT_INIT_LOG_INDEX);
        raft_state_val.put_u64_le(RAFT_INIT_LOG_INDEX);
        wb.set_state(
            peer_id,
            region_id,
            raft_state_key.chunk(),
            raft_state_val.chunk(),
        );
        let region_state_key = region_state_key(empty_region.epoch_ver);
        let region = empty_region.to_region(store_ident.store_id);
        info!("create region {:?}", &region);
        let mut region_local_state = RegionLocalState::new();
        region_local_state.set_region(region);
        let region_state_val = region_local_state.write_to_bytes().unwrap();
        wb.set_state(
            peer_id,
            region_id,
            region_state_key.chunk(),
            &region_state_val,
        );
        let engine_meta = empty_region.to_engine_meta();
        info!("create engine meta {:?}", &engine_meta);
        let engine_meta_data = engine_meta.write_to_bytes().unwrap();
        wb.set_state(peer_id, region_id, KV_ENGINE_META_KEY, &engine_meta_data);
    }
    if commit {
        rf.write(wb).unwrap();
    }
}

#[derive(Default, Debug, Serialize, Deserialize)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
struct EmptyRegion {
    pub region_id: u64,
    pub store_id: u64,
    pub peer_id: u64,
    pub start_key: String,
    pub end_key: String,
    pub epoch_ver: u64,
    pub epoch_conf_ver: u64,
    pub inner_key_off: u32,
}

impl EmptyRegion {
    fn to_region(&self, store_id: u64) -> metapb::Region {
        let mut region = metapb::Region::new();
        region.set_id(self.region_id);
        let epoch = region.mut_region_epoch();
        epoch.set_version(self.epoch_ver);
        epoch.set_conf_ver(self.epoch_conf_ver);
        region.set_start_key(Self::encoded_key(self.start_key.as_bytes()));
        region.set_end_key(Self::encoded_key(self.end_key.as_bytes()));
        let mut peer = metapb::Peer::new();
        peer.set_id(self.peer_id);
        peer.set_store_id(store_id);
        peer.set_role(PeerRole::Voter);
        region.mut_peers().push(peer);
        region
    }

    fn to_engine_meta(&self) -> kvenginepb::ChangeSet {
        let mut cs = kvenginepb::ChangeSet::new();
        cs.set_shard_id(self.region_id);
        cs.set_shard_ver(self.epoch_ver);
        cs.set_sequence(RAFT_INIT_LOG_INDEX);
        let snap = cs.mut_snapshot();
        snap.set_outer_start(Self::raw_key(self.start_key.as_bytes()));
        snap.set_outer_end(Self::raw_key(self.end_key.as_bytes()));
        snap.set_inner_key_off(self.inner_key_off);
        snap.set_data_sequence(RAFT_INIT_LOG_INDEX);
        let props = snap.mut_properties();
        props.set_shard_id(self.region_id);
        props.mut_keys().push(TERM_KEY.to_string());
        props
            .mut_values()
            .push(RAFT_INIT_LOG_TERM.to_le_bytes().to_vec());
        cs
    }

    fn to_engine_meta_with_idx_term(&self, index: u64, term: u64) -> kvenginepb::ChangeSet {
        let mut cs = kvenginepb::ChangeSet::new();
        cs.set_shard_id(self.region_id);
        cs.set_shard_ver(self.epoch_ver);
        cs.set_sequence(index);
        let snap = cs.mut_snapshot();
        snap.set_outer_start(Self::raw_key(self.start_key.as_bytes()));
        snap.set_outer_end(Self::raw_key(self.end_key.as_bytes()));
        snap.set_inner_key_off(self.inner_key_off);
        snap.set_data_sequence(index);
        let props = snap.mut_properties();
        props.set_shard_id(self.region_id);
        props.mut_keys().push(TERM_KEY.to_string());
        props.mut_values().push(term.to_le_bytes().to_vec());
        cs
    }

    fn encoded_key(str_key: &[u8]) -> Vec<u8> {
        hex::decode(str_key).unwrap()
    }

    fn raw_key(str_key: &[u8]) -> Vec<u8> {
        let encoded_key = Self::encoded_key(str_key);
        let mut slice = encoded_key.as_slice();
        decode_bytes(&mut slice, false).unwrap()
    }
}
