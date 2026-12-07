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

use api_version::{ApiV2, api_v2::KEYSPACE_PREFIX_LEN};
use kvengine::{GLOBAL_SHARD_END_KEY, ShardMeta};
use kvenginepb::ChangeSet;
use kvproto::metapb::Region;
use slog_global::info;
use txn_types::Key;

/// Describes a range boundary without exposing user keys. The end is exclusive,
/// so an end at the next keyspace's prefix does not include that keyspace.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum KeyspaceBound {
    Unbounded,
    Prefix(u32),
    Within(u32),
    NonV2,
    Unknown,
}

impl KeyspaceBound {
    fn from_raw(key: &[u8]) -> Self {
        if key.is_empty() || key == GLOBAL_SHARD_END_KEY {
            return Self::Unbounded;
        }
        match ApiV2::get_u32_keyspace_id_by_key(key) {
            Some(id) if key.len() == KEYSPACE_PREFIX_LEN => Self::Prefix(id),
            Some(id) => Self::Within(id),
            None => Self::NonV2,
        }
    }

    fn from_encoded(key: &[u8]) -> Self {
        if key.is_empty() {
            return Self::Unbounded;
        }
        Key::from_encoded_slice(key)
            .into_raw()
            .map_or(Self::Unknown, |raw| Self::from_raw(&raw))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct KeyspaceRange {
    start: KeyspaceBound,
    end: KeyspaceBound,
}

/// A Region at the time of the operation, or the historical version saved in
/// its dependent's metadata. It is independent of the IO queue's attribution.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct RegionTrace {
    pub(super) id: u64,
    version: Option<u64>,
    keyspace_range: KeyspaceRange,
}

impl RegionTrace {
    pub(super) fn from_region(region: &Region) -> Self {
        if region.get_region_epoch().get_version() == 0 {
            return Self::with_version(region.id, 0);
        }
        Self {
            id: region.id,
            version: Some(region.get_region_epoch().get_version()),
            keyspace_range: KeyspaceRange {
                start: KeyspaceBound::from_encoded(region.get_start_key()),
                end: KeyspaceBound::from_encoded(region.get_end_key()),
            },
        }
    }

    fn from_bounds(id: u64, version: u64, start: &[u8], end: &[u8]) -> Self {
        Self {
            id,
            version: Some(version),
            keyspace_range: KeyspaceRange {
                start: KeyspaceBound::from_raw(start),
                end: KeyspaceBound::from_raw(end),
            },
        }
    }

    pub(super) fn from_meta(meta: &ShardMeta) -> Self {
        Self::from_bounds(
            meta.id,
            meta.ver,
            &meta.range.outer_start,
            &meta.range.outer_end,
        )
    }

    fn from_change_set(cs: &ChangeSet) -> Self {
        if !cs.has_snapshot() {
            return Self {
                version: Some(cs.shard_ver),
                ..Self::unknown(cs.shard_id)
            };
        }
        let snap = cs.get_snapshot();
        Self::from_bounds(
            cs.shard_id,
            cs.shard_ver,
            snap.get_outer_start(),
            snap.get_outer_end(),
        )
    }

    pub(super) fn with_version(id: u64, version: u64) -> Self {
        Self {
            version: Some(version),
            ..Self::unknown(id)
        }
    }

    pub(super) fn unknown(id: u64) -> Self {
        Self {
            id,
            version: None,
            keyspace_range: KeyspaceRange {
                start: KeyspaceBound::Unknown,
                end: KeyspaceBound::Unknown,
            },
        }
    }
}

/// Carries only the provenance available when the dependency is observed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct RecoveryDependency {
    pub(super) parent: RegionTrace,
    pub(super) dependent: RegionTrace,
}

impl RecoveryDependency {
    pub(super) fn from_meta(meta: &ShardMeta, dependent_id: u64) -> Option<Self> {
        let parent = RegionTrace::from_meta(meta.parent.as_ref()?);
        // Keep the caller's dependency key if the metadata cannot describe it.
        let dependent = if meta.id == dependent_id {
            RegionTrace::from_meta(meta)
        } else {
            RegionTrace::unknown(dependent_id)
        };
        Some(Self { parent, dependent })
    }

    pub(super) fn from_change_set(cs: &ChangeSet) -> Option<Self> {
        cs.has_parent().then(|| Self {
            parent: RegionTrace::from_change_set(cs.get_parent()),
            dependent: RegionTrace::from_change_set(cs),
        })
    }

    pub(super) fn split_dependency(self) -> rfengine::SplitDependency {
        rfengine::SplitDependency {
            parent_id: self.parent.id,
            dependent_id: self.dependent.id,
            parent_version: self
                .parent
                .version
                .expect("a split dependency requires its parent version"),
        }
    }

    pub(super) fn log(self, store_id: u64, phase: &str, cause: &str) {
        info!("raft recovery dependency";
            "store_id" => store_id,
            "phase" => phase,
            "cause" => cause,
            "parent_region_id" => self.parent.id,
            "parent_region_version" => ?self.parent.version,
            "parent_keyspace_range" => ?self.parent.keyspace_range,
            "dependent_region_id" => self.dependent.id,
            "dependent_region_version" => ?self.dependent.version,
            "dependent_keyspace_range" => ?self.dependent.keyspace_range,
        );
    }
}

/// In-memory post-persist work. It accompanies the existing ordering barrier.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct DependencyRelease {
    pub(super) edge: RecoveryDependency,
    pub(super) cause: &'static str,
}

impl DependencyRelease {
    pub(super) fn new(edge: RecoveryDependency, cause: &'static str) -> Self {
        Self { edge, cause }
    }

    #[cfg(test)]
    pub(super) fn test_release(parent_id: u64, dependent_id: u64) -> Self {
        Self::new(
            RecoveryDependency {
                parent: RegionTrace::from_bounds(parent_id, 7, b"x\0\0\x2a", b"x\0\0\x2c"),
                dependent: RegionTrace::from_bounds(dependent_id, 8, b"x\0\0\x2b", b"x\0\0\x2c"),
            },
            "initial_flush",
        )
    }
}

pub(super) fn log_merge(
    store_id: u64,
    raft_index: u64,
    cause: &str,
    source: RegionTrace,
    target: RegionTrace,
    result: &ShardMeta,
) {
    info!("raft region merge preprocessed";
        "store_id" => store_id,
        "raft_index" => raft_index,
        "cause" => cause,
        "source" => ?source,
        "target" => ?target,
        "result" => ?RegionTrace::from_meta(result),
        "recovery_parent" => ?result.parent.as_deref().map(RegionTrace::from_meta),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snapshot(id: u64, version: u64, start: &[u8], end: &[u8]) -> ChangeSet {
        let mut cs = ChangeSet::new();
        cs.set_shard_id(id);
        cs.set_shard_ver(version);
        let snapshot = cs.mut_snapshot();
        snapshot.set_outer_start(start.to_vec());
        snapshot.set_outer_end(end.to_vec());
        cs
    }

    #[test]
    fn test_dependency_trace_keeps_historical_range_and_exclusive_boundary() {
        let start = ApiV2::get_txn_keyspace_prefix(42);
        let split = ApiV2::get_txn_keyspace_prefix(43);
        let end = ApiV2::get_txn_keyspace_prefix(44);
        let mut cs = snapshot(11, 8, &start, &split);
        cs.set_parent(snapshot(10, 7, &start, &end));
        let child = ShardMeta::new(1, &cs);
        let expected = RecoveryDependency {
            parent: RegionTrace {
                id: 10,
                version: Some(7),
                keyspace_range: KeyspaceRange {
                    start: KeyspaceBound::Prefix(42),
                    end: KeyspaceBound::Prefix(44),
                },
            },
            dependent: RegionTrace {
                id: 11,
                version: Some(8),
                keyspace_range: KeyspaceRange {
                    start: KeyspaceBound::Prefix(42),
                    end: KeyspaceBound::Prefix(43),
                },
            },
        };
        assert_eq!(RecoveryDependency::from_meta(&child, 11), Some(expected));
        assert_eq!(
            RecoveryDependency::from_meta(&child, 12).unwrap().dependent,
            RegionTrace::unknown(12)
        );
        assert_eq!(
            RecoveryDependency::from_change_set(&child.to_change_set()),
            Some(expected)
        );

        let mut region = Region {
            id: child.id,
            ..Default::default()
        };
        region.mut_region_epoch().version = child.ver;
        region.set_start_key(Key::from_raw(&start).into_encoded());
        region.set_end_key(Key::from_raw(&split).into_encoded());
        assert_eq!(RegionTrace::from_region(&region), expected.dependent);
        region.set_end_key(Key::from_raw(b"x\0\0\x2brow").into_encoded());
        assert_eq!(
            RegionTrace::from_region(&region).keyspace_range.end,
            KeyspaceBound::Within(43)
        );
    }

    #[test]
    fn test_keyspace_range_distinguishes_default_non_v2_and_unknown_bounds() {
        assert_eq!(KeyspaceBound::from_raw(&[]), KeyspaceBound::Unbounded);
        assert_eq!(
            KeyspaceBound::from_raw(GLOBAL_SHARD_END_KEY),
            KeyspaceBound::Unbounded
        );
        assert_eq!(
            KeyspaceBound::from_raw(&ApiV2::get_txn_keyspace_prefix(0)),
            KeyspaceBound::Prefix(0)
        );
        assert_eq!(KeyspaceBound::from_raw(b"t000row"), KeyspaceBound::NonV2);
        assert_eq!(KeyspaceBound::from_encoded(b"bad"), KeyspaceBound::Unknown);
    }
}
