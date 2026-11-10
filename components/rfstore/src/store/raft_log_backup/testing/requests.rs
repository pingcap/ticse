// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{collections::BTreeMap, sync::Arc};

use futures::{FutureExt, channel::oneshot, future::LocalBoxFuture};
use kvproto::{
    metapb::Region,
    raft_cmdpb::{CmdType, RaftCmdResponse},
};

use crate::{
    RaftRouter, RaftRouterReceiver, Result,
    store::{
        Callback, PeerMsg, StoreMsg, cmd_resp,
        raft_log_backup::exporting::{BackupResults, collect_raft_log_backup_region_states},
    },
};

/// Owns the coordinator's Region identities and message endpoints; tests
/// choose delivery order.
pub struct RequestHarness {
    pub store_id: u64,
    pub regions: BTreeMap<u64, Region>,
    pub router: RaftRouter,
    pub peers: RaftRouterReceiver,
    pub store: tikv_util::mpsc::Receiver<StoreMsg>,
}

impl RequestHarness {
    /// Starts a request for the supplied Regions at their current epochs.
    pub fn request(&self, ids: &[u64], force: bool) -> PendingRequest<'_> {
        PendingRequest(
            collect_raft_log_backup_region_states(
                self.router.clone(),
                self.store_id,
                ids.iter()
                    .map(|&region_id| self.regions[&region_id].clone())
                    .collect(),
                force,
            )
            .boxed_local(),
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

    /// Takes the queued Store publication request.
    pub fn flush(&self) -> Flush {
        let StoreMsg::FlushRaftLogBackup {
            regions,
            force_generate_initial_snapshot,
            completion,
        } = self.store.try_recv().unwrap()
        else {
            panic!("expected publication")
        };
        Flush {
            regions,
            force: force_generate_initial_snapshot,
            completion,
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

/// A captured Store publication awaiting uploaded archive states.
pub struct Flush {
    pub regions: Vec<u64>,
    pub force: bool,
    completion: oneshot::Sender<Arc<crate::store::raft_log_backup::exporting::FlushResults>>,
}

impl Flush {
    /// Delivers uploaded states and releases the waiting coordinator.
    pub fn complete(self, results: crate::store::raft_log_backup::exporting::FlushResults) {
        self.completion.send(Arc::new(results)).unwrap();
    }
}

/// Owns the coordinator future while a case controls snapshot reads and
/// publication.
pub struct PendingRequest<'a>(LocalBoxFuture<'a, BackupResults>);

impl PendingRequest<'_> {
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
