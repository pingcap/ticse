// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Raft-log backup manifests and their Region identities.

use std::collections::HashSet;

use bytes::Bytes;
use engine_traits::GetObjectOptions;
use kvengine::dfs::Dfs;
use kvproto::metapb;
use protobuf::Message;
use rfenginepb::{RaftLogBackupMeta, RegionMeta};
use slog_global::{info, warn};

use super::BACKUP_DIR;
use crate::{
    backup::{IncrementalBackupFile, backup_file_full_path_in},
    error::{Error, RaftLogBackupError, Result},
    metrics::NATIVE_BR_BACKUP_MISSING_COMMIT_RECORD,
    region_scan::keyspace_region_range,
};

/// Names a manifest by UTC second and keyspace, using 16 uppercase hex digits.
pub(crate) fn backup_name(backup_ts: u64, keyspace_id: u32) -> String {
    let backup_file = IncrementalBackupFile::from_backup_ts(backup_ts);
    let name = backup_file.name().strip_suffix(".meta").unwrap();
    format!("{name}_{keyspace_id:016X}.meta")
}

fn backup_file_full_path(prefix: String, name: String) -> String {
    backup_file_full_path_in(prefix, BACKUP_DIR, name, None)
}

/// Matches the archived identity and range against current Region metadata.
pub(super) fn region_meta_matches_region(
    region_meta: &RegionMeta,
    region: &metapb::Region,
) -> bool {
    region_meta.region_id == region.get_id()
        && region_meta.epoch_version == region.get_region_epoch().get_version()
        && region_meta.start_key == region.get_start_key()
        && region_meta.end_key == region.get_end_key()
}

fn select_region_tree(
    mut candidates: Vec<RegionMeta>,
    keyspace_start: &[u8],
    keyspace_end: &[u8],
) -> Option<Vec<RegionMeta>> {
    candidates.retain(|candidate| {
        candidate.start_key.as_ref() >= keyspace_start
            && candidate.end_key.as_ref() <= keyspace_end
            && candidate.start_key < candidate.end_key
    });
    candidates.sort_by(|left, right| {
        left.start_key
            .cmp(&right.start_key)
            .then_with(|| right.epoch_version.cmp(&left.epoch_version))
            .then_with(|| {
                right
                    .get_state()
                    .exported_index
                    .cmp(&left.get_state().exported_index)
            })
            .then_with(|| {
                right
                    .get_state()
                    .get_initial_snapshot()
                    .index
                    .cmp(&left.get_state().get_initial_snapshot().index)
            })
            .then_with(|| left.region_id.cmp(&right.region_id))
    });

    let mut path = Vec::<RegionMeta>::new();
    let mut used_regions = HashSet::new();
    for candidate in candidates {
        // The first candidate at an uncovered start key has the newest epoch.
        // Do not fall back to an older topology if that choice leaves a gap.
        let expected_start = path
            .last()
            .map_or(keyspace_start, |selected| selected.end_key.as_ref());
        match candidate.start_key.as_ref().cmp(expected_start) {
            std::cmp::Ordering::Less => continue,
            std::cmp::Ordering::Greater => return None,
            std::cmp::Ordering::Equal => {}
        }
        if !used_regions.insert(candidate.region_id) {
            return None;
        }
        let complete = candidate.end_key.as_ref() == keyspace_end;
        path.push(candidate);
        if complete {
            return Some(path);
        }
    }
    None
}

/// Builds a self-contained raft-log backup meta from the durable
/// candidates returned by store backup RPCs.
///
/// The selected regions form one exact, gap-free path across the keyspace. A
/// transiently incomplete split or merge therefore fails the build and can be
/// retried without publishing partial metadata.
pub(crate) fn build_backup_meta(
    candidates: Vec<RegionMeta>,
    cluster_id: u64,
    backup_ts: u64,
    safe_ts: u64,
    keyspace_id: u32,
) -> Result<RaftLogBackupMeta> {
    if safe_ts > backup_ts {
        return Err(Error::TsError(safe_ts, backup_ts));
    }
    let (keyspace_start, keyspace_end) = keyspace_region_range(keyspace_id);
    let selected =
        select_region_tree(candidates, &keyspace_start, &keyspace_end).ok_or_else(|| {
            RaftLogBackupError::IncompleteBackup(format!(
                "candidates do not completely cover keyspace {keyspace_id}"
            ))
        })?;

    let mut meta = RaftLogBackupMeta::new();
    meta.cluster_id = cluster_id;
    meta.backup_ts = backup_ts;
    meta.safe_ts = safe_ts;
    for region_meta in selected {
        meta.regions.push(region_meta);
    }
    Ok(meta)
}

/// Builds and publishes one self-contained raft-log backup meta.
pub(crate) async fn publish_backup_meta(
    dfs: &dyn Dfs,
    cluster_id: u64,
    backup_ts: u64,
    safe_ts: u64,
    candidates: Vec<RegionMeta>,
    keyspace_id: u32,
) -> Result<String> {
    let meta = build_backup_meta(candidates, cluster_id, backup_ts, safe_ts, keyspace_id)?;
    let first_region = &meta.regions[0];
    let first_state = first_region.get_state();
    let mut min_exported_index = first_state.exported_index;
    let mut max_exported_index = first_state.exported_index;
    for region in meta.regions.iter().skip(1) {
        let state = region.get_state();
        min_exported_index = min_exported_index.min(state.exported_index);
        max_exported_index = max_exported_index.max(state.exported_index);
    }
    let key = backup_file_full_path(dfs.get_prefix(), backup_name(backup_ts, keyspace_id));
    let data = Bytes::from(meta.write_to_bytes().unwrap());
    let manifest_size = data.len();
    dfs.put_object(key.clone(), data, key.clone()).await?;
    let regions_with_missing_commit_record = meta
        .regions
        .iter()
        .filter_map(|region| region.has_missing_commit_record.then_some(region.region_id))
        .collect::<Vec<_>>();
    if !regions_with_missing_commit_record.is_empty() {
        NATIVE_BR_BACKUP_MISSING_COMMIT_RECORD.inc();
        warn!("raft-log backup: has missing commit record";
            "backup" => &key, "regions" => ?regions_with_missing_commit_record);
    }
    info!("published raft-log backup meta";
        "path" => &key,
        "keyspace_id" => keyspace_id,
        "backup_ts" => backup_ts,
        "safe_ts" => safe_ts,
        "selected_region_count" => meta.regions.len(),
        "min_exported_index" => min_exported_index,
        "max_exported_index" => max_exported_index,
        "manifest_size" => manifest_size);
    Ok(key)
}

/// Loads one self-contained raft-log backup meta.
pub fn load_backup_meta(dfs: &dyn Dfs, backup_name: &str) -> Result<RaftLogBackupMeta> {
    let key = backup_file_full_path(dfs.get_prefix(), backup_name.to_owned());
    let data = dfs.get_runtime().block_on(dfs.get_object(
        key.clone(),
        key,
        GetObjectOptions::default(),
    ))?;
    decode_backup_meta(&data)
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

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case::complete_new_topology(b"f", Some(vec![3, 4]))]
    #[case::missing_new_region(b"g", None)]
    fn test_select_newest_region_tree(
        #[case] second_start: &[u8],
        #[case] expected: Option<Vec<u64>>,
    ) {
        // A split during request fanout can leave a new Region's reply missing.
        // Its newer siblings must prevent fallback to the older complete topology.
        let selected = select_region_tree(
            vec![
                candidate(1, b"a"..b"m", 10, 100),
                candidate(2, b"m"..b"z", 10, 100),
                candidate(3, b"a"..b"f", 20, 20),
                candidate(4, second_start..b"z", 20, 20),
            ],
            b"a",
            b"z",
        );
        assert_eq!(
            selected.map(|regions| regions
                .into_iter()
                .map(|region| region.region_id)
                .collect::<Vec<_>>()),
            expected
        );
    }

    fn candidate(id: u64, range: std::ops::Range<&[u8]>, epoch: u64, index: u64) -> RegionMeta {
        RegionMeta {
            region_id: id,
            epoch_version: epoch,
            start_key: Bytes::copy_from_slice(range.start),
            end_key: Bytes::copy_from_slice(range.end),
            state: Some(rfenginepb::RaftLogBackupRegionState {
                exported_index: index,
                ..Default::default()
            })
            .into(),
            ..Default::default()
        }
    }
}
