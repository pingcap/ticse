// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2025 PingCAP, Inc.

#![allow(elided_lifetimes_in_paths)]
#![allow(renamed_and_removed_lints)]
#![allow(static_mut_refs)]

pub mod changeset;
pub use changeset::*;

pub mod fts;

pub fn get_any_snap_from_changeset(cs: &ChangeSet) -> Option<&Snapshot> {
    if cs.has_snapshot() {
        Some(cs.get_snapshot())
    } else if cs.has_initial_flush() {
        Some(cs.get_initial_flush())
    } else if cs.has_restore_shard() {
        Some(cs.get_restore_shard())
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use protobuf::Message;

    use super::Snapshot;

    #[test]
    fn test_snapshot_blob_mapping_and_merge_intent_wire_fields() {
        // Existing cloud-engine snapshots encode blob_id_map at field 19.
        let blob_snapshot = [0x9a, 0x01, 0x04, 0x08, 0x07, 0x10, 0x46];
        let mut snapshot: Snapshot = protobuf::parse_from_bytes(&blob_snapshot).unwrap();
        assert_eq!(snapshot.blob_id_map.get(&7), Some(&70));
        assert!(!snapshot.full_range_merge);

        snapshot.full_range_merge = true;
        let bytes = snapshot.write_to_bytes().unwrap();
        // The merge intent uses the independent bool field 20.
        let mut expected = blob_snapshot.to_vec();
        expected.extend_from_slice(&[0xa0, 0x01, 0x01]);
        assert_eq!(bytes, expected);
        let recovered: Snapshot = protobuf::parse_from_bytes(&bytes).unwrap();
        assert_eq!(recovered, snapshot);
    }
}
