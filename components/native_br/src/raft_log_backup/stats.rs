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

#[cfg(test)]
pub(super) mod tests {
    use std::{
        ops::{Deref, DerefMut, RangeInclusive},
        path::PathBuf,
    };

    use kvengine::{
        FileMeta, ShardMeta, ShardRange,
        dfs::{FileType, new_dfs_from_config},
    };
    use kvenginepb::L0Create;
    use kvproto::metapb::Region;
    use rfenginepb::{
        InitialSnapshot, RaftLogBackupMeta, RaftLogSegmentBlockRef,
        RaftLogSegmentBlockRefEntryType as BlockEntryType, RaftLogSegmentRef, RegionMeta,
    };
    use rfstore::store::raft_log_backup::{exporting::new_initial_snapshot, format::SegmentMeta};
    use tempfile::TempDir;
    use test_cloud_server::oss::{ObjectStorageService, prepare_dfs};

    use crate::raft_log_backup::testing::archive::Archive as Publications;

    /// Builds segment metadata from (file ID, Region ID, log interval) tuples.
    pub fn segment(id: u64, files: &[(u64, u64, RangeInclusive<u64>)]) -> SegmentMeta {
        let mut segment = rfenginepb::RaftLogSegmentMeta::default();
        segment.cluster_id = 7;
        for (file_id, region_id, range) in files {
            segment.segment_refs.push(RaftLogSegmentRef {
                segment_id: *file_id,
                block_refs: vec![RaftLogSegmentBlockRef {
                    region_id: *region_id,
                    entry_type: BlockEntryType::Preprocess,
                    first_index: *range.start(),
                    last_index: *range.end(),
                    ..Default::default()
                }]
                .into(),
                ..Default::default()
            });
        }
        SegmentMeta::decode(id, &SegmentMeta::encode(segment).unwrap()).unwrap()
    }

    /// Wraps Region exports in a manifest for the fixture cluster.
    pub fn backup(regions: impl IntoIterator<Item = impl Into<RegionMeta>>) -> RaftLogBackupMeta {
        RaftLogBackupMeta {
            cluster_id: 7,
            regions: regions.into_iter().map(Into::into).collect(),
            ..Default::default()
        }
    }

    /// Encodes an SST snapshot with explicit Region, epoch and log identities.
    pub fn initial_snapshot(
        region_id: u64,
        epoch_version: u64,
        index: u64,
        sst_ids: &[u64],
    ) -> InitialSnapshot {
        let mut region = Region::default();
        region.id = region_id;
        region.mut_region_epoch().version = epoch_version;
        region.start_key = b"a".to_vec();
        region.end_key = b"z".to_vec();

        let mut shard_meta = ShardMeta::default();
        shard_meta.id = region_id;
        shard_meta.ver = epoch_version;
        shard_meta.range = ShardRange::new(b"a", b"z");
        shard_meta.data_sequence = index;
        for id in sst_ids {
            let mut l0 = L0Create::new();
            l0.id = *id;
            shard_meta.add_file(*id, FileMeta::from_l0_table(&l0));
        }

        new_initial_snapshot(&region, &shard_meta)
    }

    /// The SST baseline used by reference and discovery scenarios.
    pub fn region_backup(
        region_id: u64,
        index: u64,
        ssts: &[u64],
    ) -> crate::raft_log_backup::testing::metadata::RegionBackup {
        let region = Region {
            id: region_id,
            start_key: b"a".to_vec(),
            end_key: b"z".to_vec(),
            region_epoch: Some(kvproto::metapb::RegionEpoch {
                version: 2,
                ..Default::default()
            })
            .into(),
            ..Default::default()
        };
        crate::raft_log_backup::testing::metadata::RegionBackup::new(
            &region,
            initial_snapshot(region_id, 2, index, ssts),
        )
    }

    pub struct Archive {
        publications: Publications,
        pub object_root: PathBuf,
        oss: ObjectStorageService,
        _path: TempDir,
    }

    impl Archive {
        pub fn new() -> Self {
            let (path, oss, config) = prepare_dfs("raft-group-archive");
            let object_root = path.path().join("oss").join(&config.s3_bucket);
            Self {
                publications: Publications::new(new_dfs_from_config(config)),
                object_root,
                oss,
                _path: path,
            }
        }
        pub fn read_bytes(&self, kind: FileType, id: u64) -> u64 {
            self.oss
                .read_bytes_stats_for_path(&self.dfs.file_key(id, kind)) as u64
        }
    }
    impl Deref for Archive {
        type Target = Publications;
        fn deref(&self) -> &Publications {
            &self.publications
        }
    }
    impl DerefMut for Archive {
        fn deref_mut(&mut self) -> &mut Publications {
            &mut self.publications
        }
    }
}
