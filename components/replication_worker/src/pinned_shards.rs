// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Helpers for selecting pinned region shards in lazy shard loading mode.
//!
//! This module also provides a `RegionChangeObserver` implementation used to
//! keep pinned shards up-to-date without expensive full scans.
//!
//! Currently, only TiDB meta shards are pinned.

use api_version::{ApiV2, api_v2::TIDB_META_KEY_PREFIX};
use raft::StateRole;
use raftstore::coprocessor::{
    Coprocessor, ObserverContext, RegionChangeEvent, RegionChangeObserver,
};
use tikv_util::{codec::bytes::encode_bytes, error, mpsc::Sender};

use crate::{CdcMsg, RegionChangeKind};
pub(crate) fn tidb_meta_key_range_raw(keyspace_id: u32) -> (Vec<u8>, Vec<u8>) {
    let prefix = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    let mut start = Vec::with_capacity(prefix.len() + 1);
    start.extend_from_slice(&prefix);
    start.push(TIDB_META_KEY_PREFIX);

    let mut end = Vec::with_capacity(prefix.len() + 1);
    end.extend_from_slice(&prefix);
    end.push(TIDB_META_KEY_PREFIX + 1);

    (start, end)
}

pub(crate) fn tidb_meta_key_range_encoded(keyspace_id: u32) -> (Vec<u8>, Vec<u8>) {
    let (start_raw, end_raw) = tidb_meta_key_range_raw(keyspace_id);
    (encode_bytes(&start_raw), encode_bytes(&end_raw))
}

/// Returns whether the two half-open ranges `[a_start, a_end)` and
/// `[b_start, b_end)` intersect.
///
/// An empty end key represents an infinite upper bound.
pub(crate) fn ranges_intersect(a_start: &[u8], a_end: &[u8], b_start: &[u8], b_end: &[u8]) -> bool {
    if (!a_end.is_empty() && a_end <= a_start) || (!b_end.is_empty() && b_end <= b_start) {
        return false;
    }

    let a_start_lt_b_end = b_end.is_empty() || a_start < b_end;
    let b_start_lt_a_end = a_end.is_empty() || b_start < a_end;
    a_start_lt_b_end && b_start_lt_a_end
}

#[derive(Clone)]
pub(crate) struct PinnedRegionObserver {
    sender: Sender<CdcMsg>,
}

impl PinnedRegionObserver {
    pub(crate) fn new(sender: Sender<CdcMsg>) -> Self {
        Self { sender }
    }
}

impl Coprocessor for PinnedRegionObserver {}

impl RegionChangeObserver for PinnedRegionObserver {
    fn on_region_changed(
        &self,
        context: &mut ObserverContext<'_>,
        event: RegionChangeEvent,
        _role: StateRole,
    ) {
        let kind = match event {
            RegionChangeEvent::Create => RegionChangeKind::Create,
            RegionChangeEvent::Update(_) => RegionChangeKind::Update,
            RegionChangeEvent::Destroy => RegionChangeKind::Destroy,
            RegionChangeEvent::UpdateBuckets(_) | RegionChangeEvent::UpdateLeader(_) => return,
        };

        let region = context.region();
        let region_id = region.get_id();
        let keyspace_id =
            ApiV2::get_u32_keyspace_id_by_key(region.get_start_key()).unwrap_or_default();

        let (start_key, end_key) = match kind {
            RegionChangeKind::Destroy => (vec![], vec![]),
            RegionChangeKind::Create | RegionChangeKind::Update => (
                region.get_start_key().to_vec(),
                region.get_end_key().to_vec(),
            ),
        };

        if let Err(err) = self.sender.send(CdcMsg::RegionChanged {
            region_id,
            keyspace_id,
            start_key,
            end_key,
            kind,
        }) {
            // Should happen only on stop.
            error!(
                "PinnedRegionObserver: send region changed failed";
                "region" => region_id,
                "keyspace" => keyspace_id,
                "kind" => ?kind,
                "err" => ?err
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_tidb_meta_key_range_raw_default_keyspace() {
        let (start, end) = tidb_meta_key_range_raw(0);
        assert_eq!(start, b"m");
        assert_eq!(end, b"n");
    }

    #[test]
    fn test_tidb_meta_key_range_encoded_default_keyspace() {
        let (start, end) = tidb_meta_key_range_encoded(0);
        assert_eq!(start, encode_bytes(b"m"));
        assert_eq!(end, encode_bytes(b"n"));
    }

    #[test]
    fn test_ranges_intersect_basic() {
        assert!(ranges_intersect(b"a", b"b", b"a", b"b"));
        assert!(ranges_intersect(b"a", b"c", b"b", b"d"));
        assert!(!ranges_intersect(b"a", b"b", b"b", b"c"));
        assert!(!ranges_intersect(b"b", b"c", b"a", b"b"));
    }

    #[test]
    fn test_ranges_intersect_infinite_end() {
        assert!(ranges_intersect(b"b", b"", b"a", b"c"));
        assert!(ranges_intersect(b"b", b"", b"b", b"c"));
        assert!(ranges_intersect(b"b", b"", b"c", b"d"));
        assert!(!ranges_intersect(b"b", b"c", b"c", b""));
    }
}
