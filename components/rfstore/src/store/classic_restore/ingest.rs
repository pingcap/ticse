// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use kvengine::{WRITE_CF, WRITE_CF_BOTTOM_LEVEL, new_change_set};
use kvenginepb::{ChangeSet, TableCreate};

use super::worker_protocol::PrepareTaskResult;

/// Converts a validated Worker result into a regular-file ingest ChangeSet.
///
/// The caller must validate the result through the shared Worker protocol and
/// preserve the request's Region version through the existing leader, version,
/// and range checks in the ingest path.
/// `restore_task_id` is the original BR batch identity, validated by the caller
/// as empty (old clients) or 32 bytes. Committed preprocessing consumes this
/// identity for deduplication. This function only moves metadata; it performs
/// no IO or validation and does not propose the ChangeSet. The existing
/// `on_ingest_files` path replaces the bottom-level placeholders using the live
/// shard metadata. Empty results return `None`: there are no files to ingest
/// and no task identity to record.
pub fn build_ingest_change_set(
    region_id: u64,
    region_version: u64,
    restore_task_id: Vec<u8>,
    result: PrepareTaskResult,
) -> Option<ChangeSet> {
    if result.outputs.is_empty() {
        return None;
    }
    let mut change_set = new_change_set(region_id, region_version);
    let ingest_files = change_set.mut_ingest_files();
    ingest_files.set_max_ts(result.max_ts);
    ingest_files.set_restore_task_id(restore_task_id);
    ingest_files.set_table_creates(
        result
            .outputs
            .into_iter()
            .map(|output| {
                let mut table = TableCreate::default();
                table.set_id(output.file_id);
                table.set_smallest(output.smallest);
                table.set_biggest(output.biggest);
                table.set_meta_offset(output.meta_offset);
                table.set_cf(WRITE_CF as i32);
                table.set_level(WRITE_CF_BOTTOM_LEVEL);
                table
            })
            .collect(),
    );
    Some(change_set)
}

#[cfg(test)]
mod tests {
    use protobuf::Message;

    use super::*;
    use crate::store::classic_restore::worker_protocol::decode_prepare_task_result;

    fn decode_and_build(json: &[u8]) -> ChangeSet {
        let result = decode_prepare_task_result(json).unwrap();
        let change_set = build_ingest_change_set(42, 7, vec![42; 32], result).unwrap();
        // The ingest operation and its descriptors must survive the Raft
        // protobuf boundary.
        let mut decoded = ChangeSet::default();
        decoded
            .merge_from_bytes(&change_set.write_to_bytes().unwrap())
            .unwrap();
        decoded
    }

    fn assert_only_ingest(change_set: &ChangeSet) {
        assert_eq!(change_set.get_shard_id(), 42);
        assert_eq!(change_set.get_shard_ver(), 7);
        assert!(change_set.has_ingest_files());
        let ingest = change_set.get_ingest_files();
        assert_eq!(ingest.get_restore_task_id(), &[42; 32]);
        assert!(!ingest.has_properties());
        assert!(ingest.get_l0_creates().is_empty());
        assert!(ingest.get_blob_creates().is_empty());

        let mut remaining = change_set.clone();
        remaining.clear_ingest_files();
        assert_eq!(remaining, new_change_set(42, 7));
    }

    #[test]
    fn test_single_output_preserves_metadata_and_large_integers() {
        let change_set = decode_and_build(
            br#"{"outputs":[{"file_id":18446744073709551615,"smallest":"AH+A", "biggest":"AP+A",
            "meta_offset":4294967295}],"max_ts":18446744073709551614}"#,
        );
        assert_only_ingest(&change_set);
        let ingest = change_set.get_ingest_files();
        assert_eq!(ingest.get_max_ts(), u64::MAX - 1);
        assert_eq!(ingest.get_table_creates().len(), 1);
        let table = &ingest.get_table_creates()[0];
        assert_eq!(table.get_id(), u64::MAX);
        assert_eq!(table.get_smallest(), &[0, 127, 128]);
        assert_eq!(table.get_biggest(), &[0, 255, 128]);
        assert_eq!(table.get_meta_offset(), u32::MAX);
        assert_eq!(table.get_cf(), WRITE_CF as i32);
        assert_eq!(table.get_level(), WRITE_CF_BOTTOM_LEVEL);
    }

    #[test]
    fn test_multiple_outputs_preserve_range_order_and_aggregate_max_ts() {
        let change_set = decode_and_build(
            br#"{"outputs":[
            {"file_id":900,"smallest":"YQ==","biggest":"Yg==","meta_offset":4096},
            {"file_id":100,"smallest":"ZA==","biggest":"Zg==","meta_offset":8192}],
            "max_ts":9876543210}"#,
        );
        assert_only_ingest(&change_set);
        let ingest = change_set.get_ingest_files();
        assert_eq!(ingest.get_max_ts(), 9_876_543_210);
        let tables = ingest.get_table_creates();
        assert_eq!(tables.len(), 2);
        for (table, (id, smallest, biggest, offset)) in tables
            .iter()
            .zip([(900, b"a", b"b", 4096), (100, b"d", b"f", 8192)])
        {
            assert_eq!(table.get_id(), id);
            assert_eq!(table.get_smallest(), smallest);
            assert_eq!(table.get_biggest(), biggest);
            assert_eq!(table.get_meta_offset(), offset);
            assert_eq!(table.get_cf(), WRITE_CF as i32);
            assert_eq!(table.get_level(), WRITE_CF_BOTTOM_LEVEL);
        }
    }

    #[test]
    fn test_empty_output_does_not_build_change_set() {
        for task_id in [Vec::new(), vec![42; 32]] {
            let result = decode_prepare_task_result(br#"{"outputs":[],"max_ts":0}"#).unwrap();
            assert!(build_ingest_change_set(42, 7, task_id, result).is_none());
        }
    }

    #[test]
    fn test_old_client_without_task_id_retains_regular_ingest() {
        let result = decode_prepare_task_result(
            br#"{"outputs":[{"file_id":100,"smallest":"YQ==","biggest":"Yg==","meta_offset":4096}],"max_ts":20}"#,
        )
        .unwrap();
        let change_set = build_ingest_change_set(42, 7, Vec::new(), result).unwrap();
        assert!(change_set.has_ingest_files());
        assert!(
            change_set
                .get_ingest_files()
                .get_restore_task_id()
                .is_empty()
        );
        assert!(!change_set.get_ingest_files().has_properties());
    }
}
