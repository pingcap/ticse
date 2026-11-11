// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use futures::channel::oneshot;
use rfenginepb::RegionExportState;

use crate::{
    Result,
    store::{
        PeerFsm, RaftContext,
        raft_group_backup::exporting::{BackupRegion, BackupTarget},
    },
};

/// Compares state independently of dependency serialization order.
pub fn assert_state(mut actual: RegionExportState, mut expected: RegionExportState) {
    for state in [&mut actual, &mut expected] {
        state
            .dependency_objects
            .sort_by_key(|dep| (dep.file_type, dep.file_id));
    }
    assert_eq!(actual, expected);
}

/// Reads a reply after its Raft batch has become visible.
pub fn receive_preparation(
    mut reply: oneshot::Receiver<Result<BackupTarget>>,
) -> Result<BackupTarget> {
    reply
        .try_recv()
        .unwrap()
        .expect("batch must send preparation synchronously")
}

/// An enabled export Peer backed by the repository's normal peer harness.
pub struct ExportPeer {
    pub peer: PeerFsm,
    pub ctx: RaftContext,
    pub _dir: tempfile::TempDir,
    pub _group: ThreadGroupGuard,
}

impl ExportPeer {
    /// Requests a backup boundary from the fixture Peer.
    pub fn prepare(
        &mut self,
        requested: BackupRegion,
        force: bool,
    ) -> oneshot::Receiver<Result<BackupTarget>> {
        let (sender, receiver) = oneshot::channel();
        let mut region = self.peer.peer.get_preprocessed_region().clone();
        region.mut_region_epoch().version = requested.epoch_version;
        let target = BackupTarget {
            region,
            peer_id: self.peer.peer_id(),
            index: self.peer.peer.get_store().commit_index(),
            snapshot_index: if force {
                self.peer
                    .peer
                    .get_store()
                    .shard_meta
                    .as_ref()
                    .unwrap()
                    .data_sequence
            } else {
                0
            },
        };
        self.peer
            .export
            .prepare_backup(&self.peer.peer, &mut self.ctx, target, sender);
        receiver
    }

    /// Runs publication preparation at the current preprocessing boundary.
    pub fn prepare_publication(&mut self) {
        self.peer
            .export
            .prepare_publication(&mut self.peer.peer, &mut self.ctx);
    }

    /// Makes the current Raft batch durable before releasing its replies.
    pub fn persist_batch(&mut self) {
        if !self.ctx.persist.is_empty() {
            self.ctx
                .global
                .engines
                .raft
                .write(std::mem::take(self.ctx.persist.unclassified_writes()))
                .unwrap();
        }
        self.ctx.export_batch.notify();
    }
}

// Keep the current group installed until Peer/context teardown has finished.
pub struct ThreadGroupGuard(Option<tikv_util::thread_group::GroupProperties>);

impl ThreadGroupGuard {
    /// Keeps the supplied thread group installed for the lifetime of its
    /// resources.
    pub fn enter(properties: tikv_util::thread_group::GroupProperties) -> Self {
        let guard = Self(tikv_util::thread_group::current_properties());
        tikv_util::thread_group::set_properties(Some(properties));
        guard
    }
}

impl Drop for ThreadGroupGuard {
    fn drop(&mut self) {
        tikv_util::thread_group::mark_shutdown();
        tikv_util::thread_group::set_properties(self.0.take());
    }
}

/// A complete keyspace range used by export-enabled Peer fixtures.
pub fn export_region(store_id: u64, region_id: u64, peer_id: u64) -> kvproto::metapb::Region {
    let mut region = crate::store::initial_region(store_id, region_id, peer_id);
    let (start, end) = api_version::ApiV2::get_keyspace_range_by_id(1);
    region.start_key = txn_types::Key::from_raw(&start).into_encoded();
    region.end_key = txn_types::Key::from_raw(&end).into_encoded();
    region
}
