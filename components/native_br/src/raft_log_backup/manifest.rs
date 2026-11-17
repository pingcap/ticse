// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Raft-log backup manifests and their Region identities.

use std::path::Path;

use engine_traits::GetObjectOptions;
use kvengine::dfs::Dfs;
use kvproto::metapb;
use protobuf::Message;
use rfenginepb::{RaftLogBackupMeta, RegionMeta};

use super::BACKUP_DIR;
use crate::error::{Error, RaftLogBackupError, Result};

/// Names a manifest by keyspace and full backup timestamp in uppercase hex.
pub(crate) fn backup_name(backup_ts: u64, keyspace_id: u32) -> String {
    format!("k{keyspace_id:016X}/{backup_ts:016X}.meta")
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

/// Loads one self-contained raft-log backup meta.
pub fn load_backup_meta(dfs: &dyn Dfs, backup_name: &str) -> Result<RaftLogBackupMeta> {
    let key = backup_file_full_path(&dfs.get_prefix(), backup_name);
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
