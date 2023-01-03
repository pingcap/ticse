// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use kvproto::{
    metapb,
    raft_cmdpb::{AdminCmdType, AdminRequest, RaftCmdRequest},
};
use raft::eraftpb::ConfChangeType;
use rfstore::{store::Callback, RaftRouter, RaftStoreRouter};

pub(crate) fn new_change_peer_request(
    change_type: ConfChangeType,
    peer: metapb::Peer,
) -> AdminRequest {
    let mut req = AdminRequest::default();
    req.set_cmd_type(AdminCmdType::ChangePeer);
    req.mut_change_peer().set_change_type(change_type);
    req.mut_change_peer().set_peer(peer);
    req
}

pub(crate) fn new_admin_command(
    region_id: u64,
    epoch: metapb::RegionEpoch,
    peer: metapb::Peer,
    request: AdminRequest,
) -> RaftCmdRequest {
    let mut req = RaftCmdRequest::default();
    req.mut_header().set_region_id(region_id);
    req.mut_header().set_region_epoch(epoch);
    req.mut_header().set_peer(peer);
    req.set_admin_request(request);
    req
}

pub(crate) fn send_admin_request(
    router: &RaftRouter,
    region_id: u64,
    epoch: metapb::RegionEpoch,
    peer: metapb::Peer,
    request: AdminRequest,
    callback: Callback,
) {
    let req = new_admin_command(region_id, epoch, peer, request);
    router.send_command(req, callback);
}
