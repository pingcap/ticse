// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{collections::BTreeMap, sync::Arc};

use futures::{FutureExt, channel::oneshot, future::LocalBoxFuture};
use kvproto::metapb::Region;

use crate::{
    RaftRouter, RaftRouterReceiver, Result,
    store::{
        CasualMessage, PeerMsg, StoreMsg,
        raft_group_backup::exporting::{
            BackupRegion, BackupResults, BackupTarget, collect_export_states,
        },
    },
};

/// Owns the real coordinator's WAL and message endpoints; tests choose delivery
/// order.
pub struct RequestHarness {
    pub regions: BTreeMap<u64, (Region, u64)>,
    pub raft: rfengine::RfEngine,
    pub router: RaftRouter,
    pub peers: RaftRouterReceiver,
    pub store: tikv_util::mpsc::Receiver<StoreMsg>,
    pub _dir: tempfile::TempDir,
}

impl RequestHarness {
    /// Starts a request for the supplied Regions at their current epochs.
    pub fn request(&self, ids: &[u64], force: bool) -> PendingRequest<'_> {
        PendingRequest(
            collect_export_states(
                &self.raft,
                self.router.clone(),
                ids.iter()
                    .map(|&region_id| BackupRegion::from_region(&self.regions[&region_id].0))
                    .collect(),
                force,
            )
            .boxed_local(),
        )
    }

    /// Takes the next queued preparation without advancing the coordinator.
    pub fn preparation(&self) -> Preparation {
        let (region, message) = self.peers.try_recv().unwrap();
        let PeerMsg::CasualMessage(CasualMessage::PrepareRaftGroupBackup {
            preparation,
            force_generate_initial_snapshot,
            ..
        }) = *message
        else {
            panic!("expected preparation")
        };
        Preparation {
            region,
            force: force_generate_initial_snapshot,
            reply: preparation,
            metadata: self.regions[&region].0.clone(),
            peer_id: self.regions[&region].1,
        }
    }

    /// Persists the progress a completed publication makes visible to callers.
    pub fn progress(&self, region: u64, state: rfenginepb::RegionExportState) {
        let (metadata, peer_id) = &self.regions[&region];
        let mut metadata = metadata.clone();
        metadata.mut_region_epoch().version = state.epoch_version;
        let mut wb = rfengine::WriteBatch::new();
        crate::store::raft_group_backup::exporting::write_export_state(
            &mut wb, *peer_id, &metadata, &state,
        );
        self.raft.write(wb).unwrap();
    }

    /// Takes the queued Store publication request.
    pub fn flush(&self) -> Flush {
        let StoreMsg::FlushRaftGroupBackup {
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

impl Drop for RequestHarness {
    fn drop(&mut self) {
        self.raft.stop_worker(true);
    }
}

/// A captured request whose response delivery is controlled by the case.
pub struct Preparation {
    metadata: Region,
    peer_id: u64,
    pub region: u64,
    pub force: bool,
    reply: oneshot::Sender<Result<BackupTarget>>,
}

impl Preparation {
    /// Delivers the successful result and releases the waiting coordinator.
    pub fn complete(self, index: u64, snapshot_index: u64) {
        self.reply
            .send(Ok(BackupTarget {
                region: self.metadata,
                peer_id: self.peer_id,
                index,
                snapshot_index,
            }))
            .unwrap();
    }
}

/// A captured Store publication awaiting durable progress.
pub struct Flush {
    pub regions: Vec<u64>,
    pub force: bool,
    completion: oneshot::Sender<Arc<crate::store::raft_group_backup::exporting::FlushResults>>,
}

impl Flush {
    /// Delivers the successful result and releases the waiting coordinator.
    pub fn complete(self) {
        self.completion
            .send(Arc::new(
                self.regions.into_iter().map(|id| (id, Ok(()))).collect(),
            ))
            .unwrap();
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
