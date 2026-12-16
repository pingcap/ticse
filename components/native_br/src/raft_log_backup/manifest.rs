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
};

use futures::{StreamExt, TryStreamExt, stream};
use kvengine::dfs::Dfs;
use rfenginepb::{
    InitialSnapshot, RaftLogBackupMeta, RaftLogBackupRegionState,
    RaftLogSegmentBlockRefEntryType as BlockEntryType, RegionMeta,
};
use rfstore::store::raft_log_backup::format::SegmentMeta;
use tikv_util::{info, warn};

use super::{
    BackupMetaRef, EnumerateBackupMetasOptions, archive_read_error, keyspace_region_range,
    source::{BackupStorageExt, BlockRef, ContinuousLogBlocks, RegionSource},
};
use crate::{
    common::DfsObject,
    error::{Error, RaftLogBackupError::InvalidArchive, Result},
};

/// Restore inputs with one resolved snapshot and verified log coverage per
/// Region.
pub(crate) struct ResolvedBackupMeta {
    pub cluster_id: u64,
    pub safe_ts: u64,
    pub backup_ts: u64,
    pub(super) sources: Vec<RegionSource>,
}

impl ResolvedBackupMeta {
    /// Returns whether the manifest retains the requested MVCC timestamp.
    pub fn can_restore_to(&self, truncate_ts: u64) -> bool {
        (self.safe_ts..=self.backup_ts).contains(&truncate_ts)
    }

    /// Loads only the selected keyspace's snapshots and block descriptors.
    pub async fn load(dfs: &dyn Dfs, backup: &BackupMetaRef, concurrency: usize) -> Result<Self> {
        let keyspace_id = backup.keyspace_id;
        let mut meta = dfs.read_backup_meta(backup).await?;
        let (start, end) = keyspace_region_range(keyspace_id);
        let mut regions = meta.regions.into_vec();
        regions.retain(|region| {
            // An empty end key represents an unbounded range.
            let within_end = end.is_empty()
                || (!region.end_key.is_empty()
                    && region.get_end_key() <= end.as_encoded().as_slice());
            region.get_start_key() >= start.as_encoded().as_slice() && within_end
        });
        if regions.is_empty() {
            return Err(Error::BackupEmptyForKeyspace(keyspace_id));
        }
        meta.regions = regions.into();
        Self::resolve(dfs, meta, concurrency).await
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
            safe_ts: meta.safe_ts,
            backup_ts: meta.backup_ts,
            sources: plan.finish()?,
        })
    }
}

/// Returns the earliest manifest covering the requested timestamp and its
/// inclusive lower bound (`safe_ts`).
pub async fn find_backup_for_pitr(
    dfs: &dyn Dfs,
    keyspace_id: u32,
    timestamp: u64,
) -> Result<Option<(DfsObject<BackupMetaRef>, u64)>> {
    let manifests = dfs.enumerate_backup_metas(EnumerateBackupMetasOptions::Keyspace {
        keyspace_id,
        min_ts: timestamp,
    });
    futures::pin_mut!(manifests);
    while let Some(manifest) = manifests.try_next().await? {
        let meta = match dfs.read_backup_meta(&manifest.value).await {
            // Retention can delete a manifest between listing and reading it.
            Err(Error::DfsError(kvengine::dfs::Error::NoSuchKey(_))) => {
                warn!("raft-log backup manifest disappeared during point-in-time selection";
                    "keyspace_id" => keyspace_id, "backup_ts" => manifest.value.backup_ts);
                continue;
            }
            result => result?,
        };
        if (meta.safe_ts..=meta.backup_ts).contains(&timestamp) {
            info!("selected raft-log backup manifest for point-in-time restore";
                "keyspace_id" => keyspace_id, "backup_ts" => manifest.value.backup_ts,
                "truncate_ts" => timestamp, "safe_ts" => meta.safe_ts);
            return Ok(Some((manifest, meta.safe_ts)));
        }
    }
    Ok(None)
}

/// Only Regions whose snapshot has been read can collect log blocks.
struct ResolutionPlan {
    pending_snapshots: BTreeMap<u64, Vec<RegionMeta>>,
    loaded: HashMap<u64, LoadedRegion>,
}

struct LoadedRegion {
    meta: RegionMeta,
    snapshot: InitialSnapshot,
    blocks: Vec<BlockRef>,
}

impl ResolutionPlan {
    fn new(regions: Vec<RegionMeta>) -> Result<Self> {
        let mut pending_snapshots = BTreeMap::<u64, Vec<RegionMeta>>::new();
        let loaded = HashMap::with_capacity(regions.len());
        for region in regions {
            let state = region.get_state();
            Self::validate_state(region.region_id, state)?;
            let id = state.get_initial_snapshot().segment_meta_id;
            pending_snapshots.entry(id).or_default().push(region);
        }
        Ok(Self {
            pending_snapshots,
            loaded,
        })
    }

    /// The snapshot and replay target are independently bounded by the export.
    fn validate_state(id: u64, state: &RaftLogBackupRegionState) -> Result<()> {
        let snapshot = state.get_initial_snapshot();
        if snapshot.segment_meta_id == 0 {
            return Err(
                InvalidArchive(format!("Region {id} has no initial snapshot reference")).into(),
            );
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

    fn replay_range(state: &RaftLogBackupRegionState) -> Option<RangeInclusive<u64>> {
        let index = state.get_initial_snapshot().index;
        let target = state.replay_index();
        (index < target).then(|| index + 1..=target)
    }

    async fn segment_ids(&self, dfs: &dyn Dfs, upper_bound: u64) -> Result<Vec<u64>> {
        // Check the bound even for snapshot-only restores, which bypass listing.
        if let Some((&last, _)) = self.pending_snapshots.range(upper_bound..).next() {
            return Err(InvalidArchive(format!(
                "snapshot segment {last} is outside manifest upper bound {upper_bound}"
            ))
            .into());
        }
        // Snapshot-only Regions need just their referenced segments. Each
        // replay tail starts in the segment carrying its initial snapshot.
        let first_tail = self.pending_snapshots.iter().find(|(_, regions)| {
            regions
                .iter()
                .any(|region| Self::replay_range(region.get_state()).is_some())
        });
        let Some((&first, _)) = first_tail else {
            return Ok(self.pending_snapshots.keys().copied().collect());
        };
        let mut ids: Vec<_> = self
            .pending_snapshots
            .range(..first)
            .map(|(&id, _)| id)
            .collect();
        let listing = dfs.enumerate_segment_metas(first);
        futures::pin_mut!(listing);
        while let Some(id) = listing.try_next().await? {
            if id >= upper_bound {
                break;
            }
            ids.push(id);
        }
        Ok(ids)
    }

    fn apply_segment(&mut self, segment: SegmentMeta) -> Result<()> {
        let id = segment.segment_meta_id;
        if let Some(regions) = self.pending_snapshots.remove(&id) {
            for meta in regions {
                let reference = meta.get_state().get_initial_snapshot();
                let snapshot = segment
                    .resolve_snapshot(reference)
                    .map_err(|source| {
                        archive_read_error(format!("initial snapshot in segment {id}"), source)
                    })?
                    .clone();
                let region_id = meta.region_id;
                let loaded = LoadedRegion {
                    meta,
                    snapshot,
                    blocks: Vec::new(),
                };
                if self.loaded.insert(region_id, loaded).is_some() {
                    return Err(InvalidArchive(format!("duplicate Region {region_id}")).into());
                }
            }
        }
        // Segments arrive in ID order, so blocks before a Region's snapshot
        // belong to an older publication.
        for file in segment.metadata.segment_refs.into_vec() {
            for descriptor in file.block_refs.into_vec() {
                let Some(region) = self.loaded.get_mut(&descriptor.region_id) else {
                    continue;
                };
                let Some(range) = Self::replay_range(region.meta.get_state()) else {
                    continue;
                };
                let start = (*range.start()).max(descriptor.first_index);
                let end = (*range.end()).min(descriptor.last_index);
                if start <= end {
                    region.blocks.push(BlockRef::new(
                        file.segment_id,
                        file.compression_type,
                        descriptor,
                        start..=end,
                    )?);
                }
            }
        }
        Ok(())
    }

    fn finish(self) -> Result<Vec<RegionSource>> {
        if !self.pending_snapshots.is_empty() {
            return Err(InvalidArchive(format!(
                "missing snapshot segments: {:?}",
                self.pending_snapshots.keys()
            ))
            .into());
        }
        let mut sources = Vec::with_capacity(self.loaded.len());
        for LoadedRegion {
            meta,
            snapshot,
            blocks,
        } in self.loaded.into_values()
        {
            let logs = if let Some(range) = Self::replay_range(meta.get_state()) {
                let logs = ContinuousLogBlocks::of(
                    blocks,
                    [BlockEntryType::Preprocess, BlockEntryType::Ordinary].into(),
                )?;
                logs.ensure_contains(*range.start(), *range.end())?;
                logs
            } else {
                ContinuousLogBlocks::default()
            };
            sources.push(RegionSource::new(meta, snapshot, logs));
        }
        // Preserve deterministic admission order for concurrent replay.
        sources.sort_unstable_by_key(|source| source.region_id);
        Ok(sources)
    }
}
