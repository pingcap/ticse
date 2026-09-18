// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Immutable backup references used by the standalone DFS garbage collector.

use std::{
    collections::{HashMap, HashSet},
    num::NonZeroUsize,
    sync::Arc,
};

use engine_traits::{GetObjectOptions, ListObjectContent};
use futures::{StreamExt, stream};
use kvengine::dfs::{Dfs, FileType};
use kvenginepb::{ChangeSet, PackedBackup};
use protobuf::Message;
use rfenginepb::CommittedLogBackupMeta;
use rfstore::store::peer_storage::decode_snap_data;

use crate::error::{Error, Result};

const LIST_PAGE_SIZE: u32 = 1_000;

/// An SST reference preserves its storage location, including copied backups
/// whose file IDs coincide with files in the source cluster.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct RetainedSstObject {
    pub bucket: String,
    pub key: String,
}

#[derive(Clone)]
struct CachedManifest {
    etag: String,
    last_modified: String,
    size: u64,
    roots: Arc<HashSet<RetainedSstObject>>,
}

impl CachedManifest {
    fn matches(&self, object: &ListObjectContent) -> bool {
        !object.etag.is_empty()
            && self.etag == object.etag
            && self.last_modified == object.last_modified
            && self.size == object.size
    }
}

/// Collects every existing committed-log and packed-backup manifest. Expiration
/// belongs to the backup owner; this collector never infers expiration from
/// age. Parsed roots are reused only when a nonempty ETag and listing metadata
/// match.
#[derive(Default)]
pub struct RetainedRootCollector {
    namespace: Option<(String, String, u64)>,
    manifests: HashMap<String, CachedManifest>,
}

impl RetainedRootCollector {
    /// Returns a complete set of retained SST object locations, or an error
    /// that must prevent deletion for this namespace. Legacy lightweight
    /// manifests currently prevent collection because their roots require
    /// WAL replay.
    pub async fn collect(
        &mut self,
        dfs: &dyn Dfs,
        cluster_id: u64,
        concurrency: NonZeroUsize,
    ) -> Result<HashSet<RetainedSstObject>> {
        let namespace = (dfs.get_storage_name(), dfs.get_prefix(), cluster_id);
        if namespace.0.is_empty() || cluster_id == 0 {
            return Err(invalid(
                "backup root collection needs a bucket and cluster ID",
            ));
        }
        reject_lightweight_backups(dfs).await?;
        let cached = (self.namespace.as_ref() == Some(&namespace)).then_some(&self.manifests);
        let mut manifests = HashMap::new();
        let mut roots = HashSet::new();
        for (prefix, committed_log) in [("committed_log_backup/", true), ("packed_backup/", false)]
        {
            let mut start_after = String::new();
            loop {
                let (objects, has_more, next_start_after) = dfs
                    .list(&start_after, Some(prefix), Some(LIST_PAGE_SIZE))
                    .await?;
                check_page_progress(&start_after, has_more, next_start_after.as_deref())?;
                let mut reads =
                    stream::iter(objects.into_iter().filter(|o| o.key.ends_with(".meta")))
                        .map(|object| async move {
                            if let Some(hit) = cached.and_then(|cache| cache.get(&object.key)) {
                                if hit.matches(&object) {
                                    return Ok((object.key, hit.clone()));
                                }
                            }
                            let data = dfs
                                .get_object(
                                    object.key.clone(),
                                    object.key.clone(),
                                    GetObjectOptions::default(),
                                )
                                .await?;
                            let parsed = if committed_log {
                                committed_log_roots(dfs, cluster_id, &data)
                            } else {
                                packed_backup_roots(dfs, cluster_id, &data)
                            }
                            .map_err(|err| invalid(format!("{}: {err}", object.key)))?;
                            Ok::<_, Error>((
                                object.key,
                                CachedManifest {
                                    etag: object.etag,
                                    last_modified: object.last_modified,
                                    size: object.size,
                                    roots: Arc::new(parsed),
                                },
                            ))
                        })
                        .buffer_unordered(concurrency.get());
                while let Some(result) = reads.next().await {
                    let (key, manifest) = result?;
                    roots.extend(manifest.roots.iter().cloned());
                    manifests.insert(key, manifest);
                }
                let Some(next) = next_start_after else { break };
                start_after = next;
            }
        }
        // A failed scan never publishes partial cache contents. Removed manifests
        // disappear only after the complete replacement listing succeeds.
        self.namespace = Some(namespace);
        self.manifests = manifests;
        Ok(roots)
    }
}

fn invalid(message: impl Into<String>) -> Error {
    Error::BackupError(format!("DFS GC retained roots: {}", message.into()))
}

fn check_page_progress(previous: &str, has_more: bool, next: Option<&str>) -> Result<()> {
    if (has_more && next.is_none()) || next.is_some_and(|next| next <= previous) {
        return Err(invalid("incomplete or non-advancing backup listing"));
    }
    Ok(())
}

async fn reject_lightweight_backups(dfs: &dyn Dfs) -> Result<()> {
    let mut start_after = String::new();
    loop {
        let (objects, has_more, next) = dfs
            .list(&start_after, Some("backup/"), Some(LIST_PAGE_SIZE))
            .await?;
        if let Some(object) = objects.iter().find(|object| object.key.ends_with(".meta")) {
            return Err(invalid(format!(
                "retained lightweight backup {} requires WAL-based root collection",
                object.key
            )));
        }
        check_page_progress(&start_after, has_more, next.as_deref())?;
        let Some(next) = next else { return Ok(()) };
        start_after = next;
    }
}

fn known_fields(message: &impl Message) -> Result<()> {
    if message.get_unknown_fields().iter().next().is_some() {
        return Err(invalid("unsupported backup metadata fields"));
    }
    Ok(())
}

fn snapshot_sst_ids(change_set: &ChangeSet) -> Result<HashSet<u64>> {
    known_fields(change_set)?;
    if !change_set.has_snapshot() {
        return Err(invalid("backup shard has no full snapshot"));
    }
    let snapshot = change_set.get_snapshot();
    known_fields(snapshot)?;
    let mut ids = snapshot
        .l0_creates
        .iter()
        .map(|file| file.id)
        .chain(snapshot.table_creates.iter().map(|file| file.id))
        .collect::<HashSet<_>>();
    if ids.contains(&0) {
        return Err(invalid("snapshot contains a zero SST file ID"));
    }
    if let Some(parent) = change_set.parent.as_ref() {
        ids.extend(snapshot_sst_ids(parent)?);
    }
    Ok(ids)
}

// decode_snap_data assumes valid length framing and can panic on corrupt input.
// Check the two frames before reusing its protobuf decoding.
fn validate_snapshot_frames(mut data: &[u8]) -> Result<()> {
    for _ in 0..2 {
        let size = data
            .get(..4)
            .ok_or_else(|| invalid("truncated baseline frame"))?;
        let size = u32::from_le_bytes(size.try_into().unwrap()) as usize;
        data = data
            .get(4..)
            .and_then(|data| data.get(size..))
            .ok_or_else(|| invalid("truncated baseline payload"))?;
    }
    if !data.is_empty() {
        return Err(invalid("trailing baseline payload"));
    }
    Ok(())
}

fn local_sst(dfs: &dyn Dfs, id: u64) -> RetainedSstObject {
    RetainedSstObject {
        bucket: dfs.get_storage_name(),
        key: dfs.file_key(id, FileType::Sst),
    }
}

fn committed_log_roots(
    dfs: &dyn Dfs,
    cluster_id: u64,
    data: &[u8],
) -> Result<HashSet<RetainedSstObject>> {
    let meta: CommittedLogBackupMeta = protobuf::parse_from_bytes(data)
        .map_err(|err| invalid(format!("invalid committed-log manifest: {err}")))?;
    known_fields(&meta)?;
    if meta.cluster_id != cluster_id || meta.backup_ts == 0 || meta.regions.is_empty() {
        return Err(invalid(
            "invalid committed-log manifest identity or empty Region inventory",
        ));
    }
    let mut roots = HashSet::new();
    for export in &meta.regions {
        known_fields(export)?;
        let state = export.get_state();
        known_fields(state)?;
        let baseline = state.get_baseline();
        known_fields(baseline)?;
        if !state.has_baseline() || baseline.index == 0 || baseline.index > state.exported_index {
            return Err(invalid("missing or invalid committed-log baseline"));
        }
        validate_snapshot_frames(&baseline.snapshot_data)?;
        let (region, mut change_set) = decode_snap_data(&baseline.snapshot_data)
            .map_err(|err| invalid(format!("invalid baseline snapshot: {err}")))?;
        if export.region_id != region.id
            || export.epoch_version != region.get_region_epoch().version
            || export.start_key != region.start_key
            || export.end_key != region.end_key
            || change_set.shard_id != region.id
            || change_set.get_snapshot().data_sequence != baseline.index
        {
            return Err(invalid("baseline does not match its manifest Region"));
        }
        // Committed-log restore uses the initial-flushed, self-contained
        // baseline and drops lineage parents before loading its KVEngine.
        change_set.clear_parent();
        roots.extend(
            snapshot_sst_ids(&change_set)?
                .into_iter()
                .map(|id| local_sst(dfs, id)),
        );
        for dependency in &state.dependency_objects {
            known_fields(dependency)?;
            let file_type = checked_file_type(dependency.file_type)?;
            if dependency.file_id == 0 {
                return Err(invalid("zero committed-log dependency file ID"));
            }
            if file_type == FileType::Sst {
                roots.insert(local_sst(dfs, dependency.file_id));
            }
        }
    }
    Ok(roots)
}

fn checked_file_type(value: u32) -> Result<FileType> {
    u8::try_from(value)
        .ok()
        .and_then(FileType::from_u8)
        .ok_or_else(|| invalid(format!("unsupported file type {value}")))
}

fn packed_backup_roots(
    dfs: &dyn Dfs,
    cluster_id: u64,
    data: &[u8],
) -> Result<HashSet<RetainedSstObject>> {
    let meta: PackedBackup = protobuf::parse_from_bytes(data)
        .map_err(|err| invalid(format!("invalid packed manifest: {err}")))?;
    known_fields(&meta)?;
    if meta.cluster_id == 0 || meta.backup_ts == 0 || meta.shards.is_empty() {
        return Err(invalid(
            "invalid packed manifest identity or empty shard inventory",
        ));
    }
    let mut expected = HashSet::new();
    for shard in &meta.shards {
        expected.extend(snapshot_sst_ids(shard)?);
    }
    if meta.unpacked {
        if meta.cluster_id != cluster_id || !meta.content_file_refs.is_empty() {
            return Err(invalid("unpacked backup does not identify this cluster"));
        }
        return Ok(expected.into_iter().map(|id| local_sst(dfs, id)).collect());
    }
    if meta.content_bucket.is_empty() {
        return Err(invalid("packed backup has no content bucket"));
    }
    let mut roots = HashSet::new();
    for file in &meta.content_file_refs {
        known_fields(file)?;
        let file_type = checked_file_type(file.file_type)?;
        if file.file_id == 0 || file.file_abs_path.is_empty() {
            return Err(invalid("packed backup has an invalid file reference"));
        }
        if file_type == FileType::Sst {
            expected.remove(&file.file_id);
            roots.insert(RetainedSstObject {
                bucket: meta.content_bucket.clone(),
                key: file.file_abs_path.clone(),
            });
        }
    }
    if !expected.is_empty() {
        return Err(invalid("packed backup is missing SST object locations"));
    }
    Ok(roots)
}

#[cfg(test)]
mod tests {
    use kvengine::dfs::InMemFs;
    use kvenginepb::{FileRef, L0Create, Snapshot, TableCreate};
    use kvproto::metapb::Region;
    use rfenginepb::{FileDependency, RaftLogBaseline, RegionExport, RegionExportState};
    use rfstore::store::peer_storage::encode_snap_data;

    use super::*;

    fn snapshot() -> ChangeSet {
        let mut snapshot = Snapshot::new();
        snapshot.data_sequence = 5;
        let mut l0 = L0Create::new();
        l0.id = 11;
        snapshot.l0_creates.push(l0);
        let mut table = TableCreate::new();
        table.id = 12;
        snapshot.table_creates.push(table);
        let mut change_set = ChangeSet::new();
        change_set.shard_id = 1;
        change_set.shard_ver = 2;
        change_set.set_snapshot(snapshot);
        change_set
    }

    fn committed_manifest() -> CommittedLogBackupMeta {
        let mut region = Region::new();
        region.id = 1;
        region.mut_region_epoch().version = 2;
        region.start_key = b"a".to_vec();
        region.end_key = b"z".to_vec();
        let mut baseline = RaftLogBaseline::new();
        baseline.index = 5;
        baseline.snapshot_data = encode_snap_data(&region, &snapshot()).to_vec();
        let mut state = RegionExportState::new();
        state.exported_index = 6;
        state.set_baseline(baseline);
        let mut dependency = FileDependency::new();
        dependency.file_type = FileType::Sst as u32;
        dependency.file_id = 13;
        state.dependency_objects.push(dependency);
        let mut export = RegionExport::new();
        export.region_id = region.id;
        export.epoch_version = region.get_region_epoch().version;
        export.start_key = region.start_key;
        export.end_key = region.end_key;
        export.set_state(state);
        let mut meta = CommittedLogBackupMeta::new();
        meta.cluster_id = 7;
        meta.backup_ts = 100;
        meta.regions.push(export);
        meta
    }

    #[test]
    fn test_committed_roots_include_baseline_and_ingest_ssts() {
        let dfs = InMemFs::default();
        let meta = committed_manifest();
        assert_eq!(
            committed_log_roots(&dfs, 7, &meta.write_to_bytes().unwrap()).unwrap(),
            [11, 12, 13]
                .into_iter()
                .map(|id| local_sst(&dfs, id))
                .collect()
        );
    }

    #[test]
    fn test_committed_roots_reject_corrupt_and_mismatched_baselines() {
        let dfs = InMemFs::default();
        let mut meta = committed_manifest();
        committed_log_roots(&dfs, 8, &meta.write_to_bytes().unwrap()).unwrap_err();
        meta.regions[0].epoch_version += 1;
        committed_log_roots(&dfs, 7, &meta.write_to_bytes().unwrap()).unwrap_err();
        meta.regions[0].epoch_version -= 1;
        meta.regions[0].mut_state().mut_baseline().index += 1;
        committed_log_roots(&dfs, 7, &meta.write_to_bytes().unwrap()).unwrap_err();
        meta.regions[0].mut_state().mut_baseline().index -= 1;
        meta.regions[0].mut_state().dependency_objects[0].file_type = 256;
        committed_log_roots(&dfs, 7, &meta.write_to_bytes().unwrap()).unwrap_err();
        meta.regions[0].mut_state().dependency_objects[0].file_type = FileType::Sst as u32;
        meta.regions[0].mut_state().mut_baseline().snapshot_data = vec![0xff; 4];
        committed_log_roots(&dfs, 7, &meta.write_to_bytes().unwrap()).unwrap_err();
        committed_log_roots(&dfs, 7, &[]).unwrap_err();
    }

    fn packed_manifest() -> PackedBackup {
        let mut meta = PackedBackup::new();
        meta.cluster_id = 8;
        meta.backup_ts = 100;
        meta.content_bucket = "source-bucket".to_owned();
        meta.shards.push(snapshot());
        for id in [11, 12] {
            let mut file = FileRef::new();
            file.file_id = id;
            file.file_type = FileType::Sst as u32;
            file.file_abs_path = format!("source-prefix/new_tables/{id}.sst");
            meta.content_file_refs.push(file);
        }
        meta
    }

    #[test]
    fn test_packed_roots_preserve_foreign_bucket_and_overlay_keys() {
        let dfs = InMemFs::default();
        let meta = packed_manifest();
        assert_eq!(
            packed_backup_roots(&dfs, 7, &meta.write_to_bytes().unwrap()).unwrap(),
            [11, 12]
                .into_iter()
                .map(|id| RetainedSstObject {
                    bucket: "source-bucket".to_owned(),
                    key: format!("source-prefix/new_tables/{id}.sst"),
                })
                .collect()
        );
    }

    #[test]
    fn test_packed_roots_reject_missing_locations_and_resolve_unpacked_files() {
        let dfs = InMemFs::default();
        let mut meta = packed_manifest();
        meta.content_file_refs.pop();
        packed_backup_roots(&dfs, 7, &meta.write_to_bytes().unwrap()).unwrap_err();
        meta.content_file_refs.clear();
        meta.unpacked = true;
        packed_backup_roots(&dfs, 7, &meta.write_to_bytes().unwrap()).unwrap_err();
        meta.cluster_id = 7;
        assert_eq!(
            packed_backup_roots(&dfs, 7, &meta.write_to_bytes().unwrap()).unwrap(),
            [11, 12].into_iter().map(|id| local_sst(&dfs, id)).collect()
        );
    }

    #[test]
    fn test_unpacked_roots_include_snapshot_parent_ssts() {
        let dfs = InMemFs::default();
        let mut meta = packed_manifest();
        meta.cluster_id = 7;
        meta.unpacked = true;
        meta.content_file_refs.clear();
        let mut parent = snapshot();
        parent.mut_snapshot().mut_l0_creates()[0].id = 14;
        meta.shards[0].set_parent(parent);
        assert_eq!(
            packed_backup_roots(&dfs, 7, &meta.write_to_bytes().unwrap()).unwrap(),
            [11, 12, 14]
                .into_iter()
                .map(|id| local_sst(&dfs, id))
                .collect()
        );
    }

    #[test]
    fn test_manifest_cache_requires_matching_nonempty_etag() {
        let mut object = ListObjectContent {
            etag: "first".to_owned(),
            size: 100,
            ..Default::default()
        };
        let cached = CachedManifest {
            etag: object.etag.clone(),
            last_modified: object.last_modified.clone(),
            size: object.size,
            roots: Arc::new(HashSet::new()),
        };
        assert!(cached.matches(&object));
        object.etag = "second".to_owned();
        assert!(!cached.matches(&object));
        object.etag.clear();
        assert!(!cached.matches(&object));
        check_page_progress("previous", true, None).unwrap_err();
        check_page_progress("previous", true, Some("previous")).unwrap_err();
    }
}
