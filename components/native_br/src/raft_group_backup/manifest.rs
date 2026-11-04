// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Raft-group backup manifests and their Region identities.

use std::collections::HashSet;

use bytes::Bytes;
use engine_traits::GetObjectOptions;
use kvengine::dfs::Dfs;
use kvproto::metapb;
use protobuf::Message;
use rfenginepb::{RaftGroupBackupMeta, RegionExport};
use slog_global::info;

use super::BACKUP_DIR;
use crate::{
    backup::{IncrementalBackupFile, backup_file_full_path_in},
    error::{Error, RaftGroupBackupError, Result},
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
pub(super) fn region_export_matches_region(export: &RegionExport, region: &metapb::Region) -> bool {
    export.region_id == region.get_id()
        && export.epoch_version == region.get_region_epoch().get_version()
        && export.start_key == region.get_start_key()
        && export.end_key == region.get_end_key()
}

fn select_region_tree(
    mut candidates: Vec<RegionExport>,
    keyspace_start: &[u8],
    keyspace_end: &[u8],
) -> Option<Vec<RegionExport>> {
    candidates.retain(|candidate| {
        candidate.start_key.as_slice() >= keyspace_start
            && candidate.end_key.as_slice() <= keyspace_end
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

    let mut path = Vec::<RegionExport>::new();
    let mut used_regions = HashSet::new();
    for candidate in candidates {
        // The first candidate at an uncovered start key has the newest epoch.
        // Do not fall back to an older topology if that choice leaves a gap.
        let expected_start = path
            .last()
            .map_or(keyspace_start, |selected| selected.end_key.as_slice());
        match candidate.start_key.as_slice().cmp(expected_start) {
            std::cmp::Ordering::Less => continue,
            std::cmp::Ordering::Greater => return None,
            std::cmp::Ordering::Equal => {}
        }
        if !used_regions.insert(candidate.region_id) {
            return None;
        }
        let complete = candidate.end_key.as_slice() == keyspace_end;
        path.push(candidate);
        if complete {
            return Some(path);
        }
    }
    None
}

/// Builds a self-contained raft-group backup meta from the durable
/// candidates returned by store backup RPCs.
///
/// The selected regions form one exact, gap-free path across the keyspace. A
/// transiently incomplete split or merge therefore fails the build and can be
/// retried without publishing partial metadata.
pub(crate) fn build_backup_meta(
    candidates: Vec<RegionExport>,
    cluster_id: u64,
    backup_ts: u64,
    safe_ts: u64,
    keyspace_id: u32,
) -> Result<RaftGroupBackupMeta> {
    if safe_ts > backup_ts {
        return Err(Error::TsError(safe_ts, backup_ts));
    }
    let (keyspace_start, keyspace_end) = keyspace_region_range(keyspace_id);
    let selected =
        select_region_tree(candidates, &keyspace_start, &keyspace_end).ok_or_else(|| {
            RaftGroupBackupError::IncompleteBackup(format!(
                "candidates do not completely cover keyspace {keyspace_id}"
            ))
        })?;

    let mut meta = RaftGroupBackupMeta::new();
    meta.cluster_id = cluster_id;
    meta.backup_ts = backup_ts;
    meta.safe_ts = safe_ts;
    for export in selected {
        meta.regions.push(export);
    }
    Ok(meta)
}

/// Builds and publishes one self-contained raft-group backup meta.
pub(crate) async fn publish_backup_meta(
    dfs: &dyn Dfs,
    cluster_id: u64,
    backup_ts: u64,
    safe_ts: u64,
    candidates: Vec<RegionExport>,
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
    info!("published raft-group backup meta";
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

/// Loads one self-contained raft-group backup meta.
pub fn load_backup_meta(dfs: &dyn Dfs, backup_name: &str) -> Result<RaftGroupBackupMeta> {
    let key = backup_file_full_path(dfs.get_prefix(), backup_name.to_owned());
    let data = dfs.get_runtime().block_on(dfs.get_object(
        key.clone(),
        key,
        GetObjectOptions::default(),
    ))?;
    decode_backup_meta(&data)
}

/// Decodes the manifest shared by restore and storage inventory.
pub(super) fn decode_backup_meta(data: &[u8]) -> Result<RaftGroupBackupMeta> {
    let mut meta = RaftGroupBackupMeta::new();
    meta.merge_from_bytes(data)
        .map_err(|source| RaftGroupBackupError::Decode {
            context: "manifest".to_owned(),
            source: Box::new(source),
        })?;
    Ok(meta)
}

#[cfg(test)]
mod tests {
    use rfenginepb::RegionExportState;

    use super::*;

    #[test]
    fn test_manifest_preserves_safe_ts_and_rejects_expired_backup() {
        let (start, end) = keyspace_region_range(42);
        let regions = vec![candidate(1, start, end, 1, 100)];
        let meta = build_backup_meta(regions.clone(), 7, 200, 100, 42).unwrap();
        let decoded = decode_backup_meta(&meta.write_to_bytes().unwrap()).unwrap();
        assert_eq!(decoded.safe_ts, 100);
        assert_eq!(decoded.backup_ts, 200);
        assert!(matches!(
            build_backup_meta(regions, 7, 200, 201, 42),
            Err(Error::TsError(201, 200)),
        ));
    }

    #[test]
    fn test_backup_names_separate_keyspaces_at_same_timestamp() {
        for (keyspace_id, expected) in [
            (0, "19700101/000000_0000000000000000.meta"),
            (1, "19700101/000000_0000000000000001.meta"),
            (0xABCD, "19700101/000000_000000000000ABCD.meta"),
            (u32::MAX, "19700101/000000_00000000FFFFFFFF.meta"),
        ] {
            assert_eq!(backup_name(0, keyspace_id), expected);
        }
    }

    fn candidate(
        region_id: u64,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        epoch_version: u64,
        exported_index: u64,
    ) -> RegionExport {
        let mut state = RegionExportState::new();
        state.exported_index = exported_index;
        let mut initial_snapshot = rfenginepb::InitialSnapshot::new();
        initial_snapshot.index = exported_index;
        state.set_initial_snapshot(initial_snapshot);
        let mut export = RegionExport::new();
        export.region_id = region_id;
        export.epoch_version = epoch_version;
        export.start_key = start_key;
        export.end_key = end_key;
        export.set_state(state);
        export
    }

    #[test]
    fn test_select_newest_complete_region_tree_with_overlaps() {
        let start = b"a".to_vec();
        let end = b"z".to_vec();
        let selected = select_region_tree(
            vec![
                candidate(1, start.clone(), b"m".to_vec(), 10, 100),
                candidate(2, b"m".to_vec(), end.clone(), 10, 100),
                candidate(3, start.clone(), b"f".to_vec(), 20, 20),
                candidate(4, b"f".to_vec(), end.clone(), 20, 20),
            ],
            &start,
            &end,
        )
        .unwrap();
        assert_eq!(
            selected
                .iter()
                .map(|export| export.region_id)
                .collect::<Vec<_>>(),
            vec![3, 4]
        );
    }

    #[test]
    fn test_reject_incomplete_newer_region_tree_without_fallback() {
        let start = b"a".to_vec();
        let end = b"z".to_vec();
        assert!(
            select_region_tree(
                vec![
                    candidate(1, start.clone(), b"m".to_vec(), 10, 100),
                    candidate(2, b"m".to_vec(), end.clone(), 10, 100),
                    candidate(3, start.clone(), b"f".to_vec(), 20, 20),
                    candidate(4, b"g".to_vec(), end.clone(), 20, 20),
                ],
                &start,
                &end,
            )
            .is_none()
        );
    }

    #[test]
    fn test_reject_incomplete_region_tree() {
        assert!(
            select_region_tree(
                vec![
                    candidate(1, b"a".to_vec(), b"m".to_vec(), 10, 10),
                    candidate(2, b"n".to_vec(), b"z".to_vec(), 10, 10),
                ],
                b"a",
                b"z",
            )
            .is_none()
        );
    }
}
