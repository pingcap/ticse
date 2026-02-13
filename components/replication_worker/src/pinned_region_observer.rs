// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! A `CoprocessorHost` observer that notifies the replication worker when a
//! region's metadata changes.
//!
//! This is used to keep pinned region shards up-to-date without expensive
//! full scans.

use api_version::ApiV2;
use raft::StateRole;
use raftstore::coprocessor::{
    Coprocessor, ObserverContext, RegionChangeEvent, RegionChangeObserver,
};
use tikv_util::{error, mpsc::Sender};

use crate::{CdcMsg, RegionChangeKind};

#[derive(Clone)]
pub(crate) struct PinnedRegionObserver {
    sender: Sender<CdcMsg>,
}

impl PinnedRegionObserver {
    pub(crate) fn new(sender: Sender<CdcMsg>) -> Self {
        Self { sender }
    }
}

impl Coprocessor for PinnedRegionObserver {}

impl RegionChangeObserver for PinnedRegionObserver {
    fn on_region_changed(
        &self,
        context: &mut ObserverContext<'_>,
        event: RegionChangeEvent,
        _role: StateRole,
    ) {
        let kind = match event {
            RegionChangeEvent::Create => RegionChangeKind::Create,
            RegionChangeEvent::Update(_) => RegionChangeKind::Update,
            RegionChangeEvent::Destroy => RegionChangeKind::Destroy,
            RegionChangeEvent::UpdateBuckets(_) | RegionChangeEvent::UpdateLeader(_) => return,
        };

        let region = context.region();
        let region_id = region.get_id();
        let keyspace_id =
            ApiV2::get_u32_keyspace_id_by_key(region.get_start_key()).unwrap_or_default();

        let (start_key, end_key) = match kind {
            RegionChangeKind::Destroy => (vec![], vec![]),
            RegionChangeKind::Create | RegionChangeKind::Update => (
                region.get_start_key().to_vec(),
                region.get_end_key().to_vec(),
            ),
        };

        if let Err(err) = self.sender.send(CdcMsg::RegionChanged {
            region_id,
            keyspace_id,
            start_key,
            end_key,
            kind,
        }) {
            // Should happen only on stop.
            error!(
                "PinnedRegionObserver: send region changed failed";
                "region" => region_id,
                "keyspace" => keyspace_id,
                "kind" => ?kind,
                "err" => ?err
            );
        }
    }
}
