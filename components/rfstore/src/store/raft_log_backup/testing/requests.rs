// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{collections::BTreeMap, sync::Arc};

use futures::{FutureExt, channel::oneshot, future::LocalBoxFuture};
use kvproto::metapb::Region;

use crate::{
    RaftRouter, RaftRouterReceiver, Result,
    store::{
        CasualMessage, PeerMsg, StoreMsg,
        raft_log_backup::exporting::{BackupRegion, BackupResults, collect_region_states},
    },
};

/// Owns the coordinator's Region identities and message endpoints; tests
/// choose delivery order.
pub struct RequestHarness {
    pub regions: BTreeMap<u64, Region>,
    pub router: RaftRouter,
    pub peers: RaftRouterReceiver,
    pub store: tikv_util::mpsc::Receiver<StoreMsg>,
}

impl RequestHarness {
    /// Starts a request for the supplied Regions at their current epochs.
    pub fn request(&self, ids: &[u64], force: bool) -> PendingRequest<'_> {
        PendingRequest(
            collect_region_states(
                self.router.clone(),
                ids.iter()
                    .map(|&region_id| BackupRegion::from_region(&self.regions[&region_id]))
                    .collect(),
                force,
            )
            .boxed_local(),
        )
    }

    /// Takes the next queued preparation without advancing the coordinator.
    pub fn preparation(&self) -> Preparation {
        let (_, message) = self.peers.try_recv().unwrap();
        let PeerMsg::CasualMessage(CasualMessage::PrepareRaftLogBackup { preparation, .. }) =
            *message
        else {
            panic!("expected preparation")
        };
        Preparation { reply: preparation }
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
pub struct Preparation {
    reply: oneshot::Sender<Result<()>>,
}

impl Preparation {
    /// Delivers the preparation result and releases the waiting coordinator.
    pub fn complete(self, result: Result<()>) {
        self.reply.send(result).unwrap();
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

/// Owns the coordinator future while a case controls preparation and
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
