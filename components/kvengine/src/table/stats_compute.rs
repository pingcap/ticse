// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

//! Post-processing stats computation for finished SST buffers.
//!
//! Decouples stats collection (block min/max, FM sketches, counters, Bernoulli
//! samples) from the compaction/flush hot path. After `builder.finish()`
//! produces the SST as `Vec<u8>`, we open it as an `SsTable` via `InMemFile`,
//! iterate with `TableIterator`, and compute all stats. The same function works
//! for both new SSTs and future retroactive stats on pre-upgrade SSTs.

use std::{ops::Deref, sync::Arc};

use byteorder::{ByteOrder, LittleEndian};
use bytes::Bytes;
use cloud_encryption::EncryptionKey;

use crate::{
    NUM_CFS, WRITE_CF, next,
    table::{
        file::InMemFile,
        memtable::skl_ext::SkipListExt,
        sstable::{BlockCache, SsTable},
        stats_file::StatsFileBuilder,
        table::Iterator,
    },
};

/// Target number of sample keys per shard. Matches TiDB's default of
/// `DefRowsForSampleRate = 110,000` rows for histogram construction.
const TARGET_SAMPLES_PER_SHARD: u64 = 110_000;

/// Compute the Bernoulli sample denominator from the shard's estimated entry
/// count. For shards smaller than the target, denominator=1 (sample
/// everything).
fn sample_denominator_for_shard(estimated_shard_entries: u64) -> u64 {
    if estimated_shard_entries > TARGET_SAMPLES_PER_SHARD {
        estimated_shard_entries / TARGET_SAMPLES_PER_SHARD
    } else {
        1
    }
}

/// Compute a companion stats file from a finished SST buffer.
///
/// The SST data must be a complete, standalone SST (not a multi-CF L0).
/// Returns serialized stats file bytes ready for upload.
pub fn compute_stats_for_sst(
    sst_data: Bytes,
    sst_id: u64,
    encryption_key: Option<EncryptionKey>,
    estimated_shard_entries: u64,
) -> Vec<u8> {
    let file = InMemFile::new(sst_id, sst_data);
    let sst = SsTable::new(Arc::new(file), BlockCache::None, encryption_key)
        .expect("failed to open in-memory SST for stats computation");
    compute_stats_for_table(&sst, estimated_shard_entries)
}

/// Compute a companion stats file from an opened SsTable.
///
/// This is the core function: iterates all entries, collects block stats,
/// FM sketches, counters, and samples.
pub fn compute_stats_for_table(sst: &SsTable, estimated_shard_entries: u64) -> Vec<u8> {
    let denominator = sample_denominator_for_shard(estimated_shard_entries);
    let mut stats_builder = StatsFileBuilder::new(denominator);
    let mut it = sst.new_iterator(false, false);
    let mut prev_b_pos: i32 = 0;

    it.rewind();
    while it.valid() {
        let cur_b_pos = it.block_position();
        if cur_b_pos > prev_b_pos {
            stats_builder.finish_block();
            prev_b_pos = cur_b_pos;
        }

        let val = it.value();
        let commit_ts = {
            let um = val.user_meta();
            if um.len() == crate::USER_META_SIZE {
                crate::UserMeta::from_slice(um).commit_ts
            } else {
                0
            }
        };
        let is_deleted = val.is_deleted();
        stats_builder.observe_entry(it.key().deref(), val.get_value(), commit_ts, is_deleted);

        next!(it);
    }
    stats_builder.finish_block();
    stats_builder.finish()
}

/// Compute a companion stats file from a memtable's WRITE_CF SkipListExt.
///
/// Same pattern as `compute_stats_for_table()` but without block position
/// tracking (memtables have no blocks). All entries are treated as a single
/// logical block.
pub fn compute_stats_for_memtable(skl: &SkipListExt, estimated_shard_entries: u64) -> Vec<u8> {
    let denominator = sample_denominator_for_shard(estimated_shard_entries);
    let mut stats_builder = StatsFileBuilder::new(denominator);
    let mut it = skl.new_iterator(false);
    it.rewind();
    while it.valid() {
        let val = it.value();
        let commit_ts = {
            let um = val.user_meta();
            if um.len() == crate::USER_META_SIZE {
                crate::UserMeta::from_slice(um).commit_ts
            } else {
                0
            }
        };
        let is_deleted = val.is_deleted();
        stats_builder.observe_entry(it.key().deref(), val.get_value(), commit_ts, is_deleted);
        it.next();
    }
    stats_builder.finish_block();
    stats_builder.finish()
}

/// L0 footer size: snap_version(8) + num_cfs(4) + magic(4) = 16 bytes.
const L0_FOOTER_SIZE: usize = 16;

/// Compute stats for the WRITE_CF within a multi-CF L0 table.
///
/// Parses the CF offsets from the L0 footer to locate the WRITE_CF region,
/// then computes stats over that region.
pub fn compute_stats_for_l0(
    l0_data: Bytes,
    l0_id: u64,
    encryption_key: Option<EncryptionKey>,
    estimated_shard_entries: u64,
) -> Vec<u8> {
    let data_len = l0_data.len();
    // CF offsets are stored just before the L0 footer: NUM_CFS × u32.
    let cf_offs_off = data_len - L0_FOOTER_SIZE - 4 * NUM_CFS;
    let mut cf_offs = [0u32; NUM_CFS];
    for i in 0..NUM_CFS {
        cf_offs[i] = LittleEndian::read_u32(&l0_data[cf_offs_off + i * 4..]);
    }
    let start = cf_offs[WRITE_CF] as u64;
    let end = if WRITE_CF + 1 < NUM_CFS {
        cf_offs[WRITE_CF + 1] as u64
    } else {
        cf_offs_off as u64
    };
    if start == end {
        // WRITE_CF is empty — return empty stats.
        let denominator = sample_denominator_for_shard(estimated_shard_entries);
        return StatsFileBuilder::new(denominator).finish();
    }
    let file = InMemFile::new(l0_id, l0_data);
    let sst = SsTable::new_l0_cf(Arc::new(file), start, end, BlockCache::None, encryption_key)
        .expect("failed to open L0 CF for stats computation");
    compute_stats_for_table(&sst, estimated_shard_entries)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::table::{sstable::test_util::*, stats_file::StatsFile};

    #[test]
    fn test_compute_stats_for_sst() {
        let kvs = generate_key_values("key", 100);
        let sst = build_test_table_with_kvs(&kvs);
        let stats_data = compute_stats_for_table(&sst, 100);
        let stats_file = StatsFile::open(&stats_data).unwrap();
        // Should have at least one block of stats.
        assert!(stats_file.block_count() > 0);
        // Non-table-encoded keys won't produce counter/sketch data,
        // but samples should exist (1% rate -> expect ~1 out of 100).
        assert!(stats_file.counters().table_counters.is_empty());
    }

    #[test]
    fn test_compute_stats_for_sst_from_bytes() {
        let sst_fid = TEST_ID_ALLOC.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
        let mut builder = new_table_builder_for_test(sst_fid);
        let kvs = generate_key_values("sst_bytes", 50);
        for (k, v) in &kvs {
            let value_buf = crate::table::Value::encode_buf(0, &[0], 0, v.as_bytes());
            let value = &mut crate::table::Value::decode(value_buf.as_slice());
            builder
                .add(
                    crate::table::InnerKey::from_inner_buf(k.as_bytes()),
                    value,
                    None,
                )
                .unwrap();
        }
        let mut buf = Vec::with_capacity(builder.estimated_size());
        builder.finish(0, &mut buf);
        let sst_bytes = Bytes::from(buf);

        let stats_data = compute_stats_for_sst(sst_bytes, sst_fid, None, 50);
        let stats_file = StatsFile::open(&stats_data).unwrap();
        assert!(stats_file.block_count() > 0);
    }
}
