// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::BTreeMap;

use cloud_encryption::MasterKey;
use futures::{FutureExt, future::BoxFuture};
use kvengine::{Shard, SnapAccess};
use kvproto::{metapb::Region, raft_cmdpb::CmdType};

use crate::{
    RaftRouterReceiver,
    store::{
        PeerMsg, ReadResponse, RegionSnapshot,
        raft_log_backup::exporting::{BackupResults, Handler},
    },
};

/// Owns the coordinator's Region identities and message endpoints; tests
/// choose delivery order.
pub struct RequestHarness {
    pub handler: Handler,
    pub regions: BTreeMap<u64, Region>,
    pub peers: RaftRouterReceiver,
}

impl RequestHarness {
    /// Starts a request for the supplied Regions at their current epochs.
    pub fn request(&self, ids: &[u64], force: bool) -> PendingRequest {
        PendingRequest(
            self.handler
                .collect_region_states(
                    ids.iter()
                        .map(|&region_id| self.regions[&region_id].clone())
                        .collect(),
                    force,
                )
                .boxed(),
        )
    }

    /// Completes the next read with a snapshot at the supplied Raft index.
    pub fn complete_read(&self, applied_index: u64) {
        let (_, message) = self.peers.try_recv().unwrap();
        let PeerMsg::RaftCommand(command) = *message else {
            panic!("expected snapshot read")
        };
        assert_eq!(command.request.requests[0].cmd_type, CmdType::Snap);
        let header = command.request.get_header();
        let mut properties = kvenginepb::Properties::default();
        properties.set_shard_id(header.region_id);
        let shard = Shard::new(
            header.get_peer().store_id,
            &properties,
            header.get_region_epoch().version,
            Default::default(),
            0,
            Default::default(),
            &MasterKey::new(&[1; 32]),
            Default::default(),
        );
        shard.update_write_sequence_on_recover(applied_index);
        let snap = SnapAccess::new(&shard).unwrap();
        command.callback.invoke_read(ReadResponse {
            response: Default::default(),
            snapshot: Some(RegionSnapshot::from_snapshot(snap, None)),
            txn_extra_op: Default::default(),
        });
    }
}

/// Owns the coordinator future while a case controls snapshot reads and
/// publication.
pub struct PendingRequest(BoxFuture<'static, BackupResults>);

impl PendingRequest {
    /// Advances the real coordinator and requires it to wait for another event.
    pub fn expect_pending(&mut self) {
        assert!(self.0.as_mut().now_or_never().is_none());
    }

    /// Requires completion after the case has delivered the final event.
    pub fn finish(self) -> BackupResults {
        self.0
            .now_or_never()
            .expect("backup still waiting for an event")
    }
}
