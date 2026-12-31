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

//! Immutable backup references used by DFS GC.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    num::NonZeroUsize,
    sync::Arc,
};

use engine_traits::{GetObjectOptions, ListObjectContent};
use futures::{StreamExt, stream};
use kvengine::dfs::{Dfs, FileType};
use kvenginepb::PackedBackup;
use protobuf::Message;
use rfenginepb::{InitialSnapshotRef, RaftLogBackupMeta};
use rfstore::store::{
    DfsGcSnapshot, collect_dfs_gc_export_files, dfs_gc_change_set_sst_ids, dfs_gc_snapshot_sst_ids,
    raft_log_backup::format::SegmentMeta,
};

use crate::error::{Error, Result};

const LIST_PAGE_SIZE: u32 = 1_000;
const RAFT_LOG_PREFIX: &str = "raft_log_backup/";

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
    roots: Arc<ManifestRoots>,
}

#[derive(Debug, Default)]
struct ManifestRoots {
    objects: HashSet<RetainedSstObject>,
    snapshots: Vec<DfsGcSnapshot>,
}

impl CachedManifest {
    async fn load(
        dfs: &dyn Dfs,
        cluster_id: u64,
        prefix: &str,
        object: ListObjectContent,
        cached: Option<&HashMap<String, Self>>,
    ) -> Result<(String, Self)> {
        if let Some(hit) = cached
            .and_then(|cache| cache.get(&object.key))
            .filter(|hit| hit.matches(&object))
        {
            return Ok((object.key, hit.clone()));
        }
        let data = dfs
            .get_object(
                object.key.clone(),
                object.key.clone(),
                GetObjectOptions::default(),
            )
            .await?;
        let roots = if prefix == RAFT_LOG_PREFIX {
            raft_log_roots(dfs, cluster_id, &object.key, &data)
        } else {
            packed_backup_roots(dfs, cluster_id, &data).map(|objects| ManifestRoots {
                objects,
                snapshots: Vec::new(),
            })
        }
        .map_err(|err| invalid(format!("{}: {err}", object.key)))?;
        Ok((
            object.key,
            Self {
                etag: object.etag,
                last_modified: object.last_modified,
                size: object.size,
                roots: Arc::new(roots),
            },
        ))
    }

    fn matches(&self, object: &ListObjectContent) -> bool {
        !object.etag.is_empty()
            && self.etag == object.etag
            && self.last_modified == object.last_modified
            && self.size == object.size
    }
}

/// Collects every retained packed and Raft-log manifest. Expiration belongs to
/// the backup owner; this collector never infers expiration from age. Parsed
/// roots are reused only when a nonempty ETag and listing metadata match.
#[derive(Default)]
pub struct RetainedRootCollector {
    namespace: Option<(String, String, u64)>,
    manifests: HashMap<String, CachedManifest>,
}

impl RetainedRootCollector {
    /// Returns a complete set of retained SST object locations, or an error
    /// that must prevent deletion for this namespace.
    ///
    /// Lightweight backups (`backup/*.meta`) are not roots: their SST
    /// references require WAL replay, which this collector does not perform.
    /// DFS GC runs alongside them and may move an SST that only an old
    /// restore point still needs.
    pub async fn collect(
        &mut self,
        dfs: &dyn Dfs,
        cluster_id: u64,
        concurrency: NonZeroUsize,
        mut snapshots: HashSet<DfsGcSnapshot>,
    ) -> Result<HashSet<RetainedSstObject>> {
        let namespace = (dfs.get_storage_name(), dfs.get_prefix(), cluster_id);
        if namespace.0.is_empty() || cluster_id == 0 {
            return Err(invalid(
                "backup root collection needs a bucket and cluster ID",
            ));
        }
        let cached = (self.namespace.as_ref() == Some(&namespace)).then_some(&self.manifests);
        let mut manifests = HashMap::new();
        let mut roots = HashSet::new();
        for prefix in ["packed_backup/", RAFT_LOG_PREFIX] {
            let mut start_after = String::new();
            loop {
                let (objects, has_more, next_start_after) = dfs
                    .list(&start_after, Some(prefix), Some(LIST_PAGE_SIZE))
                    .await?;
                check_page_progress(&start_after, has_more, next_start_after.as_deref())?;
                let mut reads = stream::iter(objects.into_iter().filter(|o| {
                    // Restore accepts arbitrary Raft-log backup names. Only
                    // packed backup manifests require the .meta suffix.
                    if prefix == RAFT_LOG_PREFIX {
                        !o.key.ends_with('/')
                    } else {
                        o.key.ends_with(".meta")
                    }
                }))
                .map(|object| CachedManifest::load(dfs, cluster_id, prefix, object, cached))
                .buffer_unordered(concurrency.get());
                while let Some(result) = reads.next().await {
                    let (key, manifest) = result?;
                    roots.extend(manifest.roots.objects.iter().cloned());
                    snapshots.extend(manifest.roots.snapshots.iter().copied());
                    manifests.insert(key, manifest);
                }
                let Some(next) = next_start_after else { break };
                start_after = next;
            }
        }
        resolve_snapshots(dfs, snapshots, concurrency, &mut roots).await?;
        // A failed scan never publishes partial cache contents. Removed manifests
        // disappear only after the complete replacement listing succeeds.
        self.namespace = Some(namespace);
        self.manifests = manifests;
        Ok(roots)
    }

    /// Number of manifests read by the last successful collection.
    pub fn manifest_count(&self) -> usize {
        self.manifests.len()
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

fn known_fields(message: &impl Message) -> Result<()> {
    if message.get_unknown_fields().iter().next().is_some() {
        return Err(invalid("unsupported backup metadata fields"));
    }
    Ok(())
}

fn local_sst(dfs: &dyn Dfs, id: u64) -> RetainedSstObject {
    RetainedSstObject {
        bucket: dfs.get_storage_name(),
        key: dfs.file_key(id, FileType::Sst),
    }
}

fn checked_file_type(value: u32) -> Result<FileType> {
    u8::try_from(value)
        .ok()
        .and_then(FileType::from_u8)
        .ok_or_else(|| invalid(format!("unsupported file type {value}")))
}

// The manifest names immutable initial snapshots and the files used by
// archived entries. A dependency's index records its last use, so filtering
// by the replay target could drop a file also used by an earlier entry.
fn raft_log_roots(dfs: &dyn Dfs, cluster_id: u64, key: &str, data: &[u8]) -> Result<ManifestRoots> {
    let meta: RaftLogBackupMeta = protobuf::parse_from_bytes(data)
        .map_err(|err| invalid(format!("invalid Raft-log manifest: {err}")))?;
    known_fields(&meta)?;
    if meta.version != RaftLogBackupMeta::VERSION
        || meta.cluster_id != cluster_id
        || meta.regions.is_empty()
    {
        return Err(invalid(
            "invalid Raft-log manifest version, cluster or empty Region inventory",
        ));
    }
    // For scheduled backups the file name also identifies the backup TSO.
    if key.ends_with(".meta") && !key.ends_with(&format!("/{:016X}.meta", meta.backup_ts)) {
        return Err(invalid("Raft-log manifest timestamp mismatch"));
    }
    let mut files = BTreeSet::new();
    let mut snapshots = Vec::new();
    for region in &meta.regions {
        known_fields(region)?;
        if region.get_state().get_initial_snapshot().segment_meta_id
            >= meta.segment_meta_id_upper_bound
        {
            return Err(invalid("snapshot segment outside manifest upper bound"));
        }
        collect_dfs_gc_export_files(
            region.region_id,
            region.get_state(),
            &mut files,
            &mut snapshots,
        )
        .map_err(|err| invalid(err.to_string()))?;
    }
    Ok(ManifestRoots {
        objects: files.into_iter().map(|id| local_sst(dfs, id)).collect(),
        snapshots,
    })
}

/// Store replicas and successive backups often point at the same snapshot.
/// Read each referenced segment once per round, including segments referenced
/// only by active exports whose first manifest has yet to be published.
async fn resolve_snapshots(
    dfs: &dyn Dfs,
    snapshots: HashSet<DfsGcSnapshot>,
    concurrency: NonZeroUsize,
    roots: &mut HashSet<RetainedSstObject>,
) -> Result<()> {
    let mut by_segment = HashMap::<_, Vec<_>>::new();
    for snapshot in snapshots {
        by_segment
            .entry(snapshot.segment_meta_id)
            .or_default()
            .push(snapshot);
    }
    let mut reads = stream::iter(by_segment)
        .map(|(id, refs)| async move { (id, refs, SegmentMeta::read(dfs, id).await) })
        .buffer_unordered(concurrency.get());
    while let Some((id, refs, segment)) = reads.next().await {
        let segment = segment.map_err(|err| invalid(format!("segment {id}: {err}")))?;
        for reference in refs {
            let snapshot = InitialSnapshotRef {
                index: reference.index,
                segment_meta_id: id,
                ordinal: reference.ordinal,
                ..Default::default()
            };
            let selected = segment
                .resolve_snapshot(&snapshot)
                .map_err(|err| invalid(format!("segment {id}: {err}")))?;
            let ids = dfs_gc_snapshot_sst_ids(reference.region_id, selected).map_err(|err| {
                invalid(format!(
                    "segment {id}, Region {}: {err}",
                    reference.region_id
                ))
            })?;
            roots.extend(ids.into_iter().map(|id| local_sst(dfs, id)));
        }
    }
    Ok(())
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
        expected.extend(dfs_gc_change_set_sst_ids(shard).map_err(|err| invalid(err.to_string()))?);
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
    use kvenginepb::{ChangeSet, FileRef, L0Create, Snapshot, TableCreate};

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
    fn test_raft_log_manifest_checks_identity_and_rejects_unknown_dependencies() {
        let dfs = InMemFs::default();
        let key = "cluster/raft_log_backup/k0000000000000001/0000000000000064.meta";
        let parse = |meta: &RaftLogBackupMeta| {
            raft_log_roots(&dfs, 7, key, &meta.write_to_bytes().unwrap())
        };
        let mut meta = RaftLogBackupMeta::new();
        meta.version = RaftLogBackupMeta::VERSION;
        meta.segment_meta_id_upper_bound = 11;
        meta.cluster_id = 7;
        meta.backup_ts = 100;
        let mut region = rfenginepb::RegionMeta::new();
        region.region_id = 1;
        let state = region.mut_state();
        state.exported_index = 5;
        state.nop_after_index = 5;
        state.mut_initial_snapshot().index = 5;
        state.mut_initial_snapshot().segment_meta_id = 1;
        meta.regions.push(region);
        assert_eq!(parse(&meta).unwrap().snapshots.len(), 1);
        meta.version += 1;
        parse(&meta).unwrap_err();
        meta.version = RaftLogBackupMeta::VERSION;
        meta.segment_meta_id_upper_bound = 1;
        parse(&meta).unwrap_err();
        meta.segment_meta_id_upper_bound = 11;
        meta.cluster_id = 8;
        parse(&meta).unwrap_err();
        meta.cluster_id = 7;
        meta.backup_ts = 101;
        parse(&meta).unwrap_err();
        meta.backup_ts = 100;
        meta.regions[0]
            .mut_state()
            .dependency_objects
            .push(rfenginepb::FileDependency {
                file_id: 11,
                file_type: 256 + FileType::Sst as u32,
                ..Default::default()
            });
        parse(&meta).unwrap_err();
        meta.regions[0].mut_state().dependency_objects.clear();
        meta.mut_unknown_fields().add_varint(7, 1);
        parse(&meta).unwrap_err();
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
            roots: Arc::new(ManifestRoots::default()),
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
