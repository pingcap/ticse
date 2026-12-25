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

//! Raft-log backup manifests and their Region identities.

use std::{
    collections::{BTreeMap, HashMap},
    ops::RangeInclusive,
    path::Path,
};

use engine_traits::GetObjectOptions;
use futures::{StreamExt, TryStreamExt, stream};
use kvengine::dfs::{Dfs, EnumerateOptions, FileType};
use rfenginepb::{
    RaftLogBackupMeta, RaftLogBackupRegionState, RaftLogSegmentBlockRef,
    RaftLogSegmentBlockRefEntryType as BlockEntryType, RegionMeta,
};
use rfstore::store::raft_log_backup::format::SegmentMeta;
use tikv_util::warn;

use super::{
    BACKUP_DIR, archive_read_error, keyspace_region_range,
    source::{BlockRef, ContinuousLogBlocks, RegionSource},
};
use crate::error::{Error, RaftLogBackupError::InvalidArchive, Result};

/// Restore inputs with one inline snapshot and verified log coverage per
/// Region.
pub(crate) struct ResolvedBackupMeta {
    pub cluster_id: u64,
    pub backup_ts: u64,
    pub(super) sources: Vec<RegionSource>,
}

impl ResolvedBackupMeta {
    /// Loads only the selected keyspace's snapshots and block descriptors.
    pub async fn load(
        dfs: &dyn Dfs,
        backup_name: &str,
        keyspace_id: u32,
        concurrency: usize,
    ) -> Result<Self> {
        let mut meta = Self::read(dfs, backup_name).await?;
        let (start, end) = keyspace_region_range(keyspace_id);
        let mut regions = meta.regions.into_vec();
        regions.retain(|region| {
            // An empty end key represents an unbounded range.
            let within_end =
                end.is_empty() || (!region.end_key.is_empty() && region.end_key <= end);
            region.start_key >= start && within_end
        });
        if regions.is_empty() {
            return Err(Error::BackupEmptyForKeyspace(keyspace_id));
        }
        meta.regions = regions.into();
        Self::resolve(dfs, meta, concurrency).await
    }

    async fn read(dfs: &dyn Dfs, backup_name: &str) -> Result<RaftLogBackupMeta> {
        let key = Path::new(&dfs.get_prefix())
            .join(BACKUP_DIR)
            .join(backup_name.trim_matches('/'))
            .display()
            .to_string();
        let data = dfs
            .get_object(key.clone(), key, GetObjectOptions::default())
            .await?;
        protobuf::parse_from_bytes(&data)
            .map_err(|err| archive_read_error("manifest".to_owned(), Box::new(err)))
    }

    /// Resolves each referenced segment once, without downloading log payloads.
    pub async fn resolve(
        dfs: &dyn Dfs,
        meta: RaftLogBackupMeta,
        concurrency: usize,
    ) -> Result<Self> {
        let mut plan = ResolutionPlan::new(meta.regions.into_vec())?;
        let ids = plan
            .segment_ids(dfs, meta.segment_meta_id_upper_bound)
            .await?;
        let mut segments = stream::iter(ids)
            .map(|id| async move {
                SegmentMeta::read(dfs, id)
                    .await
                    .map_err(|source| archive_read_error(format!("segment {id}"), source))
            })
            .buffered(concurrency.max(1));
        while let Some(segment) = segments.try_next().await? {
            plan.apply_segment(segment)?;
        }
        Ok(Self {
            cluster_id: meta.cluster_id,
            backup_ts: meta.backup_ts,
            sources: plan.finish()?,
        })
    }
}

/// Reads the raw manifest for callers that only need its published metadata.
pub fn load_backup_meta(dfs: &dyn Dfs, backup_name: &str) -> Result<RaftLogBackupMeta> {
    dfs.get_runtime()
        .block_on(ResolvedBackupMeta::read(dfs, backup_name))
}

/// Groups snapshot references by segment and log blocks by Region ID.
struct ResolutionPlan {
    regions: HashMap<u64, RegionMeta>,
    pending_snapshots: BTreeMap<u64, Vec<u64>>,
    block_refs: HashMap<u64, Vec<BlockRef>>,
}

impl ResolutionPlan {
    fn new(regions: Vec<RegionMeta>) -> Result<Self> {
        let mut by_id = HashMap::with_capacity(regions.len());
        let mut pending_snapshots = BTreeMap::<u64, Vec<u64>>::new();
        for region in regions {
            let id = region.region_id;
            let state = region.get_state();
            Self::validate_state(id, state)?;
            if let Some(segment) = Self::snapshot_segment(state) {
                pending_snapshots.entry(segment).or_default().push(id);
            }
            if by_id.insert(id, region).is_some() {
                return Err(InvalidArchive(format!("duplicate Region {id}")).into());
            }
        }
        Ok(Self {
            regions: by_id,
            pending_snapshots,
            block_refs: HashMap::new(),
        })
    }

    /// The snapshot and replay target are independently bounded by the export.
    fn validate_state(id: u64, state: &RaftLogBackupRegionState) -> Result<()> {
        let snapshot = state.get_initial_snapshot();
        if snapshot.data.is_none() {
            return Err(InvalidArchive(format!(
                "Region {id} has no initial snapshot data or reference"
            ))
            .into());
        }
        let exported = state.exported_index;
        if snapshot.index > exported {
            return Err(InvalidArchive(format!(
                "Region {id} snapshot index {} exceeds exported index {exported}",
                snapshot.index
            ))
            .into());
        }
        let target = state.replay_index();
        if target > exported {
            return Err(InvalidArchive(format!(
                "Region {id} replay target {target} exceeds exported index {exported}"
            ))
            .into());
        }
        Ok(())
    }

    fn snapshot_segment(state: &RaftLogBackupRegionState) -> Option<u64> {
        let snapshot = state.get_initial_snapshot();
        snapshot
            .has_in_segment()
            .then(|| snapshot.get_in_segment().segment_meta_id)
    }

    fn replay_range(state: &RaftLogBackupRegionState) -> Option<RangeInclusive<u64>> {
        let index = state.get_initial_snapshot().index;
        let target = state.replay_index();
        (index < target).then(|| index + 1..=target)
    }

    async fn segment_ids(&self, dfs: &dyn Dfs, upper_bound: u64) -> Result<Vec<u64>> {
        let tails = self
            .regions
            .values()
            .map(RegionMeta::get_state)
            .filter(|state| Self::replay_range(state).is_some());
        // Snapshot-only restores need no listing. An inline snapshot with
        // a tail has no lower bound, so it takes precedence over references.
        let Some(min_id) = tails.map(Self::snapshot_segment).min() else {
            return Ok(self.pending_snapshots.keys().copied().collect());
        };

        let mut ids = Vec::new();
        if let Some(first) = min_id {
            // The listing includes first and all later snapshots.
            ids.extend(self.pending_snapshots.range(..first).map(|(&id, _)| id));
        } else {
            warn!(
                "scanning raft-log segment metadata from the beginning for an inline snapshot with a tail"
            );
        }
        let mut listing = dfs.enumerate(FileType::RaftLogSegmentMeta, EnumerateOptions { min_id });
        while let Some(id) = listing.try_next().await? {
            // DFS yields ascending IDs. Older manifests have no upper bound.
            if upper_bound != 0 && id >= upper_bound {
                break;
            }
            ids.push(id);
        }
        Ok(ids)
    }

    fn apply_segment(&mut self, segment: SegmentMeta) -> Result<()> {
        let id = segment.segment_meta_id;
        if let Some(region_ids) = self.pending_snapshots.remove(&id) {
            for region_id in region_ids {
                let state = self.regions.get_mut(&region_id).unwrap().mut_state();
                let snapshot = segment
                    .resolve_snapshot(state.get_initial_snapshot())
                    .map_err(|source| {
                        archive_read_error(format!("initial snapshot in segment {id}"), source)
                    })?;
                state.set_initial_snapshot(snapshot.clone());
            }
        }
        for file in segment.metadata.segment_refs.into_vec() {
            for descriptor in file.block_refs.into_vec() {
                let Some(range) = self.block_range(&descriptor) else {
                    continue;
                };
                let region_id = descriptor.region_id;
                let block_ref =
                    BlockRef::new(file.segment_id, file.compression_type, descriptor, range)?;
                self.block_refs
                    .entry(region_id)
                    .or_default()
                    .push(block_ref);
            }
        }
        Ok(())
    }

    fn block_range(&self, descriptor: &RaftLogSegmentBlockRef) -> Option<RangeInclusive<u64>> {
        let state = self.regions.get(&descriptor.region_id)?.get_state();
        // DFS lists IDs in ascending order and buffered reads preserve it.
        // Each snapshot is resolved before processing blocks in its own segment.
        if state.get_initial_snapshot().has_in_segment() {
            return None;
        }
        let range = Self::replay_range(state)?;
        let start = (*range.start()).max(descriptor.first_index);
        let end = (*range.end()).min(descriptor.last_index);
        (start <= end).then_some(start..=end)
    }

    fn finish(mut self) -> Result<Vec<RegionSource>> {
        if !self.pending_snapshots.is_empty() {
            return Err(InvalidArchive(format!(
                "missing snapshot segments: {:?}",
                self.pending_snapshots.keys()
            ))
            .into());
        }
        let mut sources = Vec::with_capacity(self.regions.len());
        for (id, region) in self.regions {
            let logs = if let Some(range) = Self::replay_range(region.get_state()) {
                let logs = ContinuousLogBlocks::of(
                    self.block_refs.remove(&id).unwrap_or_default(),
                    [BlockEntryType::Preprocess, BlockEntryType::Ordinary].into(),
                )?;
                logs.ensure_contains(*range.start(), *range.end())?;
                logs
            } else {
                ContinuousLogBlocks::default()
            };
            sources.push(RegionSource::new(region, logs));
        }
        // Preserve deterministic admission order for concurrent replay.
        sources.sort_unstable_by_key(|source| source.region_id);
        Ok(sources)
    }
}
