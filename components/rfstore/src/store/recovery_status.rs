// Copyright 2026 PingCAP, Inc.

use bytes::{Buf, BufMut};
use kvengine::{ShardMeta, set_shard_property};
use kvproto::metapb::Region;

use super::peer::PeerStat;

// A ShardMeta-owned property. Flush generation must not copy it from a live
// Shard: only the Full leader attaches its explicitly sampled size below.
const REGION_SIZE_PROPERTY: &str = "_region_recovery_size_v1";
const REGION_SIZE_BYTES: usize = 8 * 8;

/// A Full peer's last sampled size, replicated with an engine ChangeSet. This
/// is scheduling metadata, never a data checkpoint or an apply/GC watermark.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RegionSize {
    pub approximate_size: u64,
    pub approximate_keys: u64,
    pub approximate_kv_size: u64,
    pub approximate_ia_kv_size: u64,
    pub approximate_columnar_size: u64,
    pub approximate_columnar_kv_size: u64,
}

impl RegionSize {
    pub fn sampled(region: &Region, stats: &PeerStat) -> Option<Self> {
        if stats.size_region_version != Some(region.get_region_epoch().get_version()) {
            return None;
        }
        Some(Self {
            approximate_size: stats.approximate_size,
            approximate_keys: stats.approximate_keys,
            approximate_kv_size: stats.approximate_kv_size,
            approximate_ia_kv_size: stats.approximate_ia_kv_size,
            approximate_columnar_size: stats.approximate_columnar_size,
            approximate_columnar_kv_size: stats.approximate_columnar_kv_size,
        })
    }

    /// Decode only a checkpoint for this exact range incarnation. Split, merge
    /// and restore may inherit properties, but their old size is not the size
    /// of the new Region. A conf change alone does not change the key range.
    pub fn historical(region: &Region, meta: &ShardMeta) -> Option<Self> {
        let value = meta.get_property(REGION_SIZE_PROPERTY)?;
        let mut bytes = value.as_ref();
        if bytes.len() != REGION_SIZE_BYTES
            || bytes.get_u64_le() != region.get_id()
            || bytes.get_u64_le() != region.get_region_epoch().get_version()
        {
            return None;
        }
        Some(Self {
            approximate_size: bytes.get_u64_le(),
            approximate_keys: bytes.get_u64_le(),
            approximate_kv_size: bytes.get_u64_le(),
            approximate_ia_kv_size: bytes.get_u64_le(),
            approximate_columnar_size: bytes.get_u64_le(),
            approximate_columnar_kv_size: bytes.get_u64_le(),
        })
    }

    /// Piggyback on existing property-bearing ChangeSets; a failed proposal
    /// never updates ShardMeta. Other ChangeSets leave the last sample intact.
    pub fn attach(&self, region: &Region, change: &mut kvenginepb::ChangeSet) {
        if change.shard_id != region.get_id()
            || change.shard_ver != region.get_region_epoch().get_version()
        {
            return;
        }
        let properties = if change.has_flush() {
            change.mut_flush().mut_properties()
        } else if change.has_initial_flush() {
            change.mut_initial_flush().mut_properties()
        } else if change.has_ingest_files() {
            change.mut_ingest_files().mut_properties()
        } else {
            return;
        };
        let mut bytes = Vec::with_capacity(REGION_SIZE_BYTES);
        for value in [
            region.get_id(),
            region.get_region_epoch().get_version(),
            self.approximate_size,
            self.approximate_keys,
            self.approximate_kv_size,
            self.approximate_ia_kv_size,
            self.approximate_columnar_size,
            self.approximate_columnar_kv_size,
        ] {
            bytes.put_u64_le(value);
        }
        set_shard_property(REGION_SIZE_PROPERTY, properties, bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{initial_change_set, initial_region};

    #[test]
    fn test_recovery_size_survives_metadata_snapshot_but_not_range_change() {
        let region = initial_region(1, 1, 1);
        let mut metadata = ShardMeta::new(1, &initial_change_set(1, 1).change_set);
        let sample = RegionSize {
            approximate_size: 37,
            approximate_keys: 9,
            approximate_kv_size: 31,
            approximate_ia_kv_size: 7,
            approximate_columnar_size: 13,
            approximate_columnar_kv_size: 17,
        };
        for kind in ["flush", "initial_flush", "ingest"] {
            let mut change = kvengine::new_change_set(1, 1);
            change.set_sequence(6);
            match kind {
                "flush" => {
                    change.mut_flush().set_version(5);
                }
                "initial_flush" => {
                    change.set_initial_flush(metadata.to_change_set().take_snapshot());
                }
                "ingest" => {
                    change.mut_ingest_files();
                }
                _ => unreachable!(),
            }
            sample.attach(&region, &mut change);
            metadata.apply_change_set(&change);
            let reopened = ShardMeta::new(1, &metadata.to_change_set());
            assert_eq!(
                RegionSize::historical(&region, &reopened),
                Some(sample.clone())
            );
            let mut changed = region.clone();
            changed.mut_region_epoch().conf_ver += 1;
            assert_eq!(
                RegionSize::historical(&changed, &reopened),
                Some(sample.clone())
            );
            changed.mut_region_epoch().version += 1;
            assert_eq!(RegionSize::historical(&changed, &reopened), None);
            changed = region.clone();
            changed.set_id(2);
            assert_eq!(RegionSize::historical(&changed, &reopened), None);
        }
        metadata.set_property(REGION_SIZE_PROPERTY, &[0; 3]);
        assert_eq!(RegionSize::historical(&region, &metadata), None);
    }

    #[test]
    fn test_recovery_size_does_not_annotate_stale_or_unrelated_changes() {
        let region = initial_region(1, 1, 1);
        let sample = RegionSize {
            approximate_size: 13,
            ..Default::default()
        };
        for (id, version) in [(2, 1), (1, 2)] {
            let mut change = kvengine::new_change_set(id, version);
            change.mut_flush().set_version(6);
            sample.attach(&region, &mut change);
            assert!(change.get_flush().get_properties().get_keys().is_empty());
        }
        let mut unrelated = kvengine::new_change_set(1, 1);
        unrelated.mut_compaction();
        let original = unrelated.clone();
        sample.attach(&region, &mut unrelated);
        assert_eq!(unrelated, original);
    }

    #[test]
    fn test_recovery_size_requires_an_explicit_sample() {
        let region = initial_region(1, 1, 1);
        let mut stats = PeerStat::default();
        assert_eq!(RegionSize::sampled(&region, &stats), None);
        stats.size_region_version = Some(1);
        stats.approximate_size = 1; // A measured empty Region uses PD's existing convention.
        assert_eq!(
            RegionSize::sampled(&region, &stats)
                .unwrap()
                .approximate_size,
            1
        );
        stats.size_region_version = Some(2);
        assert_eq!(RegionSize::sampled(&region, &stats), None);
    }
}
