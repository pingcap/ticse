// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use kvengine::dfs::FileType;
use kvproto::metapb::Region;
use rfenginepb::{InitialSnapshot, RegionExport};

/// A Region's snapshot and optional committed-log tail, independent of wire
/// layout.
pub struct RegionBackup(RegionExport);

impl RegionBackup {
    /// Captures a Region baseline before selecting its replay tail.
    pub fn new(region: &Region, snapshot: InitialSnapshot) -> Self {
        let mut export = RegionExport::default();
        export.region_id = region.id;
        export.epoch_version = region.get_region_epoch().version;
        export.start_key = region.start_key.clone();
        export.end_key = region.end_key.clone();
        export.mut_state().exported_index = snapshot.index;
        export.mut_state().set_initial_snapshot(snapshot);
        Self(export)
    }

    /// Includes committed entries after the snapshot through `target`.
    pub fn replay_to(mut self, target: u64) -> Self {
        self.0.mut_state().exported_index = target;
        self
    }

    /// Adds typed physical dependencies with their last-use indexes.
    pub fn dependencies(mut self, files: &[(FileType, u64, u64)]) -> Self {
        self.0.mut_state().dependency_objects = files
            .iter()
            .map(|&(kind, id, index)| rfenginepb::FileDependency {
                file_type: kind as u32,
                file_id: id,
                index,
                ..Default::default()
            })
            .collect();
        self
    }

    /// Selects an archived snapshot by its segment ordinal.
    pub fn in_segment(mut self, id: u64, ordinal: u64) -> Self {
        self.0
            .mut_state()
            .mut_initial_snapshot()
            .set_in_segment(rfenginepb::SegmentPosition {
                id,
                index: ordinal,
                ..Default::default()
            });
        self
    }
}

impl From<RegionBackup> for RegionExport {
    fn from(region: RegionBackup) -> Self {
        region.0
    }
}
