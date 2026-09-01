// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use bytes::Buf;
use kvproto::raft_serverpb::PeerState;
use protobuf::Message;
use raftstore::{RegionInfoAccessor, coprocessor::RegionInfoProvider};
use rfenginepb::RegionExportState;
use tikv_util::{box_err, future::paired_future_callback};

use crate::{
    RaftRouter, RaftStoreRouter, Result,
    store::{
        StoreMsg,
        peer_storage::{RAFT_LOG_EXPORT_STATE_KEY, load_last_peer_state},
        state::RaftState,
        worker::export_state_is_valid,
    },
};

/// Flushes committed-log export and returns the durable positions on this
/// store.
pub async fn collect_committed_log_export_states(
    raft: &rfengine::RfEngine,
    router: RaftRouter,
    region_info_accessor: RegionInfoAccessor,
) -> Result<Vec<RegionExportState>> {
    let (callback, future) = paired_future_callback();
    router.send_store_msg(StoreMsg::FlushRaftLogExport { callback });
    match future.await {
        Ok(result) => result?,
        Err(err) => {
            let err: Box<dyn std::error::Error + Send + Sync> =
                box_err!("failed to wait for raft log export flush: {}", err);
            return Err(err.into());
        }
    }
    get_region_export_states(raft, &region_info_accessor)
}

fn get_region_export_states(
    raft: &rfengine::RfEngine,
    region_info_accessor: &RegionInfoAccessor,
) -> Result<Vec<RegionExportState>> {
    let mut states = Vec::new();
    for (region_id, peer_id) in raft.get_region_peer_map() {
        let Some(region_info) = region_info_accessor.find_region_by_id(region_id) else {
            continue;
        };
        if !region_info.is_leader()
            || region_info
                .leader_peer()
                .is_none_or(|peer| peer.id != peer_id)
        {
            continue;
        }
        let Some(region_state) = load_last_peer_state(raft, peer_id) else {
            continue;
        };
        if region_state.state != PeerState::Normal {
            continue;
        }
        let region = region_state.get_region();
        if region.id != region_id || !region.peers.iter().any(|peer| peer.id == peer_id) {
            continue;
        }
        let Some(data) = raft.get_state(peer_id, RAFT_LOG_EXPORT_STATE_KEY) else {
            continue;
        };
        let mut state = RegionExportState::new();
        state.merge_from_bytes(&data)?;
        if !export_state_is_valid(
            &state,
            region,
            raft.get_truncated_index(peer_id).unwrap_or_default(),
        ) {
            continue;
        }
        let version = region.get_region_epoch().get_version();
        let Some(data) = raft.get_state(peer_id, &rfengine::raft_state_key(version)) else {
            continue;
        };
        let mut raft_state = RaftState::default();
        raft_state.unmarshal(data.chunk());
        if state.exported_index < raft_state.get_commit() {
            continue;
        }
        states.push(state);
    }
    states.sort_unstable_by_key(|state| state.region_id);
    Ok(states)
}
