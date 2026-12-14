// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::collections::BTreeMap;

use futures::{FutureExt, future::BoxFuture};
use kvproto::{
    metapb::Region,
    raft_cmdpb::{CmdType, RaftCmdResponse},
};

use crate::{
    RaftRouterReceiver, Result,
    store::{
        Callback, PeerMsg, cmd_resp,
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

    /// Takes the next snapshot read without advancing the coordinator.
    pub fn snapshot_read(&self) -> SnapshotRead {
        let (_, message) = self.peers.try_recv().unwrap();
        let PeerMsg::RaftCommand(command) = *message else {
            panic!("expected snapshot read")
        };
        assert_eq!(command.request.requests[0].cmd_type, CmdType::Snap);
        SnapshotRead {
            callback: command.callback,
        }
    }
}

/// A captured request whose response delivery is controlled by the case.
pub struct SnapshotRead {
    callback: Callback,
}

impl SnapshotRead {
    /// Delivers the read result and releases the waiting coordinator.
    pub fn complete(self, result: Result<()>) {
        let response = match result {
            Ok(()) => RaftCmdResponse::default(),
            Err(error) => cmd_resp::new_error(error),
        };
        self.callback.invoke_with_response(response);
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
