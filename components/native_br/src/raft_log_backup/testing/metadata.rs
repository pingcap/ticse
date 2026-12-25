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

use kvengine::dfs::FileType;
use kvproto::metapb::Region;
use rfenginepb::{InitialSnapshot, RegionMeta};

/// A Region's snapshot and optional committed-log tail, independent of wire
/// layout.
pub struct RegionBackup(RegionMeta);

impl RegionBackup {
    /// Captures a Region initial snapshot before selecting its replay tail.
    pub fn new(region: &Region, snapshot: InitialSnapshot) -> Self {
        let mut region_meta = RegionMeta::default();
        region_meta.region_id = region.id;
        region_meta.epoch_version = region.get_region_epoch().version;
        region_meta.start_key = region.start_key.clone().into();
        region_meta.end_key = region.end_key.clone().into();
        let state = region_meta.mut_state();
        state.exported_index = snapshot.index;
        state.nop_after_index = snapshot.index;
        state.set_initial_snapshot(snapshot);
        Self(region_meta)
    }

    /// Includes committed entries after the snapshot through `target`.
    pub fn replay_to(mut self, target: u64) -> Self {
        let state = self.0.mut_state();
        state.exported_index = target;
        state.nop_after_index = target;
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
            .set_in_segment(rfenginepb::SnapshotPosition {
                segment_meta_id: id,
                index: ordinal,
                ..Default::default()
            });
        self
    }
}

impl From<RegionBackup> for RegionMeta {
    fn from(region: RegionBackup) -> Self {
        region.0
    }
}
