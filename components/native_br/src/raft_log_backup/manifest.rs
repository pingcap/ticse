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
use kvengine::dfs::Dfs;
use protobuf::Message;
use rfenginepb::{
    InitialSnapshot, RaftLogBackupMeta, RaftLogBackupRegionState,
    RaftLogSegmentBlockRefEntryType as BlockEntryType, RegionMeta,
};
use rfstore::store::raft_log_backup::format::SegmentMeta;
use tikv_util::{info, warn};

use super::{
    BACKUP_DIR, archive_read_error, keyspace_region_range,
    source::{BackupStorageExt, BlockRef, ContinuousLogBlocks, RegionSource},
};
use crate::error::{
    Error,
    RaftLogBackupError::{self, InvalidArchive},
    Result,
};

fn keyspace_dir(keyspace_id: u32) -> String {
    format!("k{keyspace_id:016X}")
}

/// Names a manifest by keyspace and full backup timestamp in uppercase hex.
pub(crate) fn backup_name(backup_ts: u64, keyspace_id: u32) -> String {
    format!("{}/{backup_ts:016X}.meta", keyspace_dir(keyspace_id))
}

/// Returns the manifest object path shared by publication and loading.
pub(super) fn backup_file_full_path(prefix: &str, name: &str) -> String {
    Path::new(prefix)
        .join(BACKUP_DIR)
        .join(name.trim_matches('/'))
        .into_os_string()
        .into_string()
        .unwrap()
}

/// Builds a self-contained manifest from the complete Region coverage returned
/// by the backup client.
pub(crate) fn build_backup_meta(
    regions: Vec<RegionMeta>,
    cluster_id: u64,
    backup_ts: u64,
    safe_ts: u64,
) -> Result<RaftLogBackupMeta> {
    if safe_ts > backup_ts {
        return Err(Error::TsError(safe_ts, backup_ts));
    }
    let mut meta = RaftLogBackupMeta::new();
    meta.cluster_id = cluster_id;
    meta.backup_ts = backup_ts;
    meta.safe_ts = safe_ts;
    meta.set_regions(regions.into());
    Ok(meta)
}

/// Restore inputs with one resolved snapshot and verified log coverage per
/// Region.
pub(crate) struct ResolvedBackupMeta {
    pub cluster_id: u64,
    pub truncate_ts: u64,
    pub(super) sources: Vec<RegionSource>,
}

impl ResolvedBackupMeta {
    /// Loads only the selected keyspace's snapshots and block descriptors.
    pub async fn load(
        dfs: &dyn Dfs,
        backup_name: &str,
        keyspace_id: u32,
        truncate_ts: Option<u64>,
        concurrency: usize,
    ) -> Result<Self> {
        let key = backup_file_full_path(&dfs.get_prefix(), backup_name);
        let mut meta = read_backup_meta(dfs, &key).await?;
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
        Self::resolve(dfs, meta, truncate_ts, concurrency).await
    }

    /// Resolves each referenced segment once, without downloading log payloads.
    pub async fn resolve(
        dfs: &dyn Dfs,
        meta: RaftLogBackupMeta,
        truncate_ts: Option<u64>,
        concurrency: usize,
    ) -> Result<Self> {
        let truncate_ts = truncate_ts.unwrap_or(meta.backup_ts);
        if !(meta.safe_ts..=meta.backup_ts).contains(&truncate_ts) {
            return Err(Error::PitrTsError(
                truncate_ts,
                meta.safe_ts,
                meta.backup_ts,
            ));
        }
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
            truncate_ts,
            sources: plan.finish()?,
        })
    }
}

/// Reads the raw manifest for callers that only need its published metadata.
pub fn load_backup_meta(dfs: &dyn Dfs, backup_name: &str) -> Result<RaftLogBackupMeta> {
    let key = backup_file_full_path(&dfs.get_prefix(), backup_name);
    dfs.get_runtime().block_on(read_backup_meta(dfs, &key))
}

/// A Raft-log backup selected by a point-in-time lookup.
pub struct BackupManifestInfo {
    /// Name relative to the Raft-log backup directory, as accepted by restore.
    pub name: String,
    /// Last modification time reported by the object store.
    pub last_modified: String,
    /// Inclusive upper bound of the retained history.
    pub backup_ts: u64,
    /// Inclusive lower bound of the retained history.
    pub safe_ts: u64,
}

/// Finds the earliest published manifest that retains the requested timestamp.
pub async fn find_backup_for_pitr(
    dfs: &dyn Dfs,
    keyspace_id: u32,
    timestamp: u64,
) -> Result<Option<BackupManifestInfo>> {
    let keyspace_dir = keyspace_dir(keyspace_id);
    let prefix = format!("{BACKUP_DIR}/{keyspace_dir}/");
    let object_prefix = format!(
        "{}/",
        backup_file_full_path(&dfs.get_prefix(), &keyspace_dir)
    );
    // Leaving off the suffix includes a manifest at the exact target timestamp.
    let objects = dfs.stream_objects_after(prefix, format!("{timestamp:016X}"));
    futures::pin_mut!(objects);
    while let Some(object) = objects.try_next().await? {
        let Some(file_name) = object.key.strip_prefix(&object_prefix) else {
            continue;
        };
        if file_name.contains('/') || !file_name.ends_with(".meta") {
            continue;
        }
        let meta = match read_backup_meta(dfs, &object.key).await {
            // Retention can delete a manifest between listing and reading it.
            Err(Error::DfsError(kvengine::dfs::Error::NoSuchKey(_))) => {
                warn!("raft-log backup manifest disappeared during point-in-time selection";
                    "keyspace_id" => keyspace_id, "path" => &object.key);
                continue;
            }
            result => result?,
        };
        if (meta.safe_ts..=meta.backup_ts).contains(&timestamp) {
            info!("selected raft-log backup manifest for point-in-time restore";
                "keyspace_id" => keyspace_id, "path" => &object.key,
                "truncate_ts" => timestamp, "safe_ts" => meta.safe_ts, "backup_ts" => meta.backup_ts);
            return Ok(Some(BackupManifestInfo {
                name: format!("{keyspace_dir}/{file_name}"),
                last_modified: object.last_modified,
                backup_ts: meta.backup_ts,
                safe_ts: meta.safe_ts,
            }));
        }
    }
    Ok(None)
}

async fn read_backup_meta(dfs: &dyn Dfs, key: &str) -> Result<RaftLogBackupMeta> {
    let data = dfs
        .get_object(key.to_owned(), key.to_owned(), GetObjectOptions::default())
        .await?;
    decode_backup_meta(&data)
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

/// Decodes the manifest shared by restore and storage inventory.
pub(super) fn decode_backup_meta(data: &[u8]) -> Result<RaftLogBackupMeta> {
    let mut meta = RaftLogBackupMeta::new();
    meta.merge_from_bytes(data)
        .map_err(|source| RaftLogBackupError::Decode {
            context: "manifest".to_owned(),
            source: Box::new(source),
        })?;
    Ok(meta)
}
