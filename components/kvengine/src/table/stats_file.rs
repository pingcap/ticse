// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

//! Companion `.stats` files alongside SSTs.
//!
//! Stats file format:
//! ```text
//! [Block Stats Section]
//! [Samples Section]
//! [Counters Section]
//! [Section Index: 3 × (offset: u32, length: u32) = 24 bytes]
//! [Footer: 12 bytes]
//! ```

use std::collections::HashMap;

use bytes::{Buf, BufMut};
use codec::number::NumberCodec;
use tidb_query_datatype::codec::table::{self, ID_LEN, PREFIX_LEN, TABLE_PREFIX, TABLE_PREFIX_LEN};

use crate::table::{ChecksumType, NO_COMPRESSION};

pub const STATS_FILE_MAGIC: u32 = 0x53544154; // "STAT"
pub const STATS_FILE_FORMAT_VER: u16 = 1;
pub const SECTION_INDEX_SIZE: usize = 24; // 3 sections × 8 bytes each
pub const FOOTER_SIZE: usize = 12;

// ---------------------------------------------------------------------------
// Footer
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct StatsFileFooter {
    pub checksum: u32,
    pub checksum_type: u8,
    pub compression_type: u8,
    pub format_version: u16,
    pub magic: u32,
}

impl StatsFileFooter {
    pub fn new(checksum: u32) -> Self {
        StatsFileFooter {
            checksum,
            checksum_type: ChecksumType::Crc32.value(),
            compression_type: NO_COMPRESSION,
            format_version: STATS_FILE_FORMAT_VER,
            magic: STATS_FILE_MAGIC,
        }
    }

    pub fn parse(mut buf: &[u8]) -> Self {
        StatsFileFooter {
            checksum: buf.get_u32_le(),
            checksum_type: buf.get_u8(),
            compression_type: buf.get_u8(),
            format_version: buf.get_u16_le(),
            magic: buf.get_u32_le(),
        }
    }

    pub fn write_to(&self, data: &mut Vec<u8>) {
        data.put_u32_le(self.checksum);
        data.put_u8(self.checksum_type);
        data.put_u8(self.compression_type);
        data.put_u16_le(self.format_version);
        data.put_u32_le(self.magic);
    }

    pub const fn footer_size() -> usize {
        std::mem::size_of::<Self>()
    }
}

// ---------------------------------------------------------------------------
// Section Index
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
struct SectionIndex {
    block_stats_offset: u32,
    block_stats_length: u32,
    samples_offset: u32,
    samples_length: u32,
    counters_offset: u32,
    counters_length: u32,
}

impl SectionIndex {
    fn parse(mut buf: &[u8]) -> Self {
        SectionIndex {
            block_stats_offset: buf.get_u32_le(),
            block_stats_length: buf.get_u32_le(),
            samples_offset: buf.get_u32_le(),
            samples_length: buf.get_u32_le(),
            counters_offset: buf.get_u32_le(),
            counters_length: buf.get_u32_le(),
        }
    }

    fn write_to(&self, data: &mut Vec<u8>) {
        data.put_u32_le(self.block_stats_offset);
        data.put_u32_le(self.block_stats_length);
        data.put_u32_le(self.samples_offset);
        data.put_u32_le(self.samples_length);
        data.put_u32_le(self.counters_offset);
        data.put_u32_le(self.counters_length);
    }
}

// ---------------------------------------------------------------------------
// Sample Collector
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct SampleEntry {
    pub key: Vec<u8>,
    pub random_value: u64,
    pub commit_ts: u64,
}

pub struct SampleCollector {
    sample_denominator: u64,
    samples: Vec<SampleEntry>,
}

impl SampleCollector {
    pub fn new(sample_denominator: u64) -> Self {
        SampleCollector {
            sample_denominator,
            samples: Vec::new(),
        }
    }

    pub fn observe_entry(&mut self, key: &[u8], commit_ts: u64) {
        let random_value = farmhash::fingerprint64(key);
        if self.sample_denominator > 0 && random_value % self.sample_denominator == 0 {
            self.samples.push(SampleEntry {
                key: key.to_vec(),
                random_value,
                commit_ts,
            });
        }
    }

    pub fn samples(&self) -> &[SampleEntry] {
        &self.samples
    }

    pub fn serialize(&self) -> Vec<u8> {
        // Format: [count: u32] [sample_denominator: u64]
        //         repeated: [key_len: u32] [key: bytes] [random_value: u64] [commit_ts: u64]
        let mut buf = Vec::new();
        buf.put_u32_le(self.samples.len() as u32);
        buf.put_u64_le(self.sample_denominator);
        for entry in &self.samples {
            buf.put_u32_le(entry.key.len() as u32);
            buf.extend_from_slice(&entry.key);
            buf.put_u64_le(entry.random_value);
            buf.put_u64_le(entry.commit_ts);
        }
        buf
    }

    pub fn deserialize(mut data: &[u8]) -> Result<Self, String> {
        if data.len() < 12 {
            return Err("sample section too short".to_string());
        }
        let count = data.get_u32_le() as usize;
        let sample_denominator = data.get_u64_le();
        let mut samples = Vec::with_capacity(count);
        for _ in 0..count {
            if data.len() < 4 {
                return Err("truncated sample entry".to_string());
            }
            let key_len = data.get_u32_le() as usize;
            if data.len() < key_len + 16 {
                return Err("truncated sample entry data".to_string());
            }
            let key = data[..key_len].to_vec();
            data.advance(key_len);
            let random_value = data.get_u64_le();
            let commit_ts = data.get_u64_le();
            samples.push(SampleEntry {
                key,
                random_value,
                commit_ts,
            });
        }
        Ok(SampleCollector {
            sample_denominator,
            samples,
        })
    }
}

// ---------------------------------------------------------------------------
// Counter Collector
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default)]
pub struct ColumnCounter {
    pub row_count: u64,
    pub null_count: u64,
    pub total_size: u64,
}

#[derive(Clone, Debug, Default)]
pub struct IndexCounter {
    pub row_count: u64,
}

#[derive(Clone, Debug, Default)]
pub struct TableCounter {
    pub row_count: u64,
}

#[derive(Clone, Debug, Default)]
pub struct CounterCollector {
    /// Keyed by table_id for overall table row counts.
    pub table_counters: HashMap<i64, TableCounter>,
    /// Keyed by (table_id, index_id) for index entry counts.
    pub index_counters: HashMap<(i64, i64), IndexCounter>,
}

impl CounterCollector {
    pub fn new() -> Self {
        CounterCollector::default()
    }

    pub fn observe_entry(&mut self, key: &[u8]) {
        // Key must start with TABLE_PREFIX "t" and have at least TABLE_PREFIX_LEN + ID_LEN + SEP_LEN bytes.
        if key.len() < PREFIX_LEN {
            return;
        }
        if &key[..TABLE_PREFIX_LEN] != TABLE_PREFIX {
            return;
        }
        let table_id = NumberCodec::decode_i64(&key[TABLE_PREFIX_LEN..]);

        // Check the separator to classify the key.
        let sep = &key[TABLE_PREFIX_LEN + ID_LEN..PREFIX_LEN];
        if sep == table::RECORD_PREFIX_SEP {
            // Table record key.
            self.table_counters
                .entry(table_id)
                .or_default()
                .row_count += 1;
        } else if sep == table::INDEX_PREFIX_SEP {
            // Index key — extract index_id.
            if key.len() >= PREFIX_LEN + ID_LEN {
                let index_id = NumberCodec::decode_i64(&key[PREFIX_LEN..]);
                self.index_counters
                    .entry((table_id, index_id))
                    .or_default()
                    .row_count += 1;
            }
        }
    }

    pub fn serialize(&self) -> Vec<u8> {
        // Format:
        // [table_counter_count: u32]
        //   repeated: [table_id: i64] [row_count: u64]
        // [index_counter_count: u32]
        //   repeated: [table_id: i64] [index_id: i64] [row_count: u64]
        let mut buf = Vec::new();

        buf.put_u32_le(self.table_counters.len() as u32);
        for (&table_id, counter) in &self.table_counters {
            buf.put_i64_le(table_id);
            buf.put_u64_le(counter.row_count);
        }

        buf.put_u32_le(self.index_counters.len() as u32);
        for (&(table_id, index_id), counter) in &self.index_counters {
            buf.put_i64_le(table_id);
            buf.put_i64_le(index_id);
            buf.put_u64_le(counter.row_count);
        }

        buf
    }

    pub fn deserialize(mut data: &[u8]) -> Result<Self, String> {
        if data.len() < 4 {
            return Err("counter section too short".to_string());
        }
        let table_count = data.get_u32_le() as usize;
        let mut table_counters = HashMap::with_capacity(table_count);
        for _ in 0..table_count {
            if data.len() < 16 {
                return Err("truncated table counter".to_string());
            }
            let table_id = data.get_i64_le();
            let row_count = data.get_u64_le();
            table_counters.insert(table_id, TableCounter { row_count });
        }

        if data.len() < 4 {
            return Err("truncated index counter header".to_string());
        }
        let index_count = data.get_u32_le() as usize;
        let mut index_counters = HashMap::with_capacity(index_count);
        for _ in 0..index_count {
            if data.len() < 24 {
                return Err("truncated index counter".to_string());
            }
            let table_id = data.get_i64_le();
            let index_id = data.get_i64_le();
            let row_count = data.get_u64_le();
            index_counters.insert((table_id, index_id), IndexCounter { row_count });
        }

        Ok(CounterCollector {
            table_counters,
            index_counters,
        })
    }
}

// ---------------------------------------------------------------------------
// Block Stats Collector (stub — deferred to follow-up)
// ---------------------------------------------------------------------------

pub struct BlockStatsCollector {
    block_count: u32,
}

impl BlockStatsCollector {
    pub fn new() -> Self {
        BlockStatsCollector { block_count: 0 }
    }

    pub fn observe_entry(&mut self, _key: &[u8]) {
        // Stub — actual per-block min/max deferred.
    }

    pub fn finish_block(&mut self) {
        self.block_count += 1;
    }

    pub fn serialize(&self) -> Vec<u8> {
        // Just write block_count for now.
        let mut buf = Vec::with_capacity(4);
        buf.put_u32_le(self.block_count);
        buf
    }

    pub fn deserialize(mut data: &[u8]) -> Result<Self, String> {
        if data.len() < 4 {
            return Err("block stats section too short".to_string());
        }
        let block_count = data.get_u32_le();
        Ok(BlockStatsCollector { block_count })
    }

    pub fn block_count(&self) -> u32 {
        self.block_count
    }
}

// ---------------------------------------------------------------------------
// Stats File Builder
// ---------------------------------------------------------------------------

pub struct StatsFileBuilder {
    block_stats: BlockStatsCollector,
    samples: SampleCollector,
    counters: CounterCollector,
}

impl StatsFileBuilder {
    pub fn new(sample_denominator: u64) -> Self {
        StatsFileBuilder {
            block_stats: BlockStatsCollector::new(),
            samples: SampleCollector::new(sample_denominator),
            counters: CounterCollector::new(),
        }
    }

    pub fn observe_entry(&mut self, key: &[u8], commit_ts: u64) {
        self.samples.observe_entry(key, commit_ts);
        self.counters.observe_entry(key);
        self.block_stats.observe_entry(key);
    }

    pub fn finish_block(&mut self) {
        self.block_stats.finish_block();
    }

    pub fn finish(&self) -> Vec<u8> {
        let block_stats_data = self.block_stats.serialize();
        let samples_data = self.samples.serialize();
        let counters_data = self.counters.serialize();

        let mut buf = Vec::new();

        // Write sections.
        let block_stats_offset = buf.len() as u32;
        buf.extend_from_slice(&block_stats_data);
        let samples_offset = buf.len() as u32;
        buf.extend_from_slice(&samples_data);
        let counters_offset = buf.len() as u32;
        buf.extend_from_slice(&counters_data);

        // Write section index.
        let section_index = SectionIndex {
            block_stats_offset,
            block_stats_length: block_stats_data.len() as u32,
            samples_offset,
            samples_length: samples_data.len() as u32,
            counters_offset,
            counters_length: counters_data.len() as u32,
        };
        section_index.write_to(&mut buf);

        // Write footer.
        let checksum = crc32fast::hash(&buf);
        let footer = StatsFileFooter::new(checksum);
        footer.write_to(&mut buf);

        buf
    }
}

// ---------------------------------------------------------------------------
// Stats File Reader
// ---------------------------------------------------------------------------

pub struct StatsFile {
    samples: SampleCollector,
    counters: CounterCollector,
    block_stats: BlockStatsCollector,
}

impl StatsFile {
    pub fn open(data: &[u8]) -> Result<Self, String> {
        let min_size = SECTION_INDEX_SIZE + FOOTER_SIZE;
        if data.len() < min_size {
            return Err(format!(
                "stats file too small: {} bytes, need at least {}",
                data.len(),
                min_size
            ));
        }

        // Read footer (last FOOTER_SIZE bytes).
        let footer_start = data.len() - FOOTER_SIZE;
        let footer = StatsFileFooter::parse(&data[footer_start..]);
        if footer.magic != STATS_FILE_MAGIC {
            return Err(format!(
                "bad stats file magic: 0x{:08x}, expected 0x{:08x}",
                footer.magic, STATS_FILE_MAGIC
            ));
        }

        // Verify checksum over everything before footer.
        let computed = crc32fast::hash(&data[..footer_start]);
        if computed != footer.checksum {
            return Err(format!(
                "stats file checksum mismatch: computed 0x{:08x}, stored 0x{:08x}",
                computed, footer.checksum
            ));
        }

        // Read section index (SECTION_INDEX_SIZE bytes before footer).
        let idx_start = footer_start - SECTION_INDEX_SIZE;
        let section_index = SectionIndex::parse(&data[idx_start..footer_start]);

        // Parse each section.
        let bs_start = section_index.block_stats_offset as usize;
        let bs_end = bs_start + section_index.block_stats_length as usize;
        let block_stats = BlockStatsCollector::deserialize(&data[bs_start..bs_end])?;

        let s_start = section_index.samples_offset as usize;
        let s_end = s_start + section_index.samples_length as usize;
        let samples = SampleCollector::deserialize(&data[s_start..s_end])?;

        let c_start = section_index.counters_offset as usize;
        let c_end = c_start + section_index.counters_length as usize;
        let counters = CounterCollector::deserialize(&data[c_start..c_end])?;

        Ok(StatsFile {
            samples,
            counters,
            block_stats,
        })
    }

    pub fn samples(&self) -> &[SampleEntry] {
        self.samples.samples()
    }

    pub fn counters(&self) -> &CounterCollector {
        &self.counters
    }

    pub fn block_count(&self) -> u32 {
        self.block_stats.block_count()
    }
}

#[cfg(test)]
mod tests {
    use tidb_query_datatype::codec::table as table_codec;

    use super::*;

    fn make_record_key(table_id: i64, handle: i64) -> Vec<u8> {
        table_codec::encode_row_key(table_id, handle)
    }

    fn make_index_key(table_id: i64, index_id: i64) -> Vec<u8> {
        table_codec::encode_index_seek_key(table_id, index_id, &[])
    }

    #[test]
    fn test_footer_round_trip() {
        let footer = StatsFileFooter::new(0xDEADBEEF);
        let mut buf = Vec::new();
        footer.write_to(&mut buf);
        assert_eq!(buf.len(), StatsFileFooter::footer_size());

        let parsed = StatsFileFooter::parse(&buf);
        assert_eq!(parsed.checksum, 0xDEADBEEF);
        assert_eq!(parsed.magic, STATS_FILE_MAGIC);
        assert_eq!(parsed.format_version, STATS_FILE_FORMAT_VER);
    }

    #[test]
    fn test_section_index_round_trip() {
        let idx = SectionIndex {
            block_stats_offset: 0,
            block_stats_length: 10,
            samples_offset: 10,
            samples_length: 20,
            counters_offset: 30,
            counters_length: 40,
        };
        let mut buf = Vec::new();
        idx.write_to(&mut buf);
        assert_eq!(buf.len(), SECTION_INDEX_SIZE);

        let parsed = SectionIndex::parse(&buf);
        assert_eq!(parsed.block_stats_offset, 0);
        assert_eq!(parsed.block_stats_length, 10);
        assert_eq!(parsed.samples_offset, 10);
        assert_eq!(parsed.samples_length, 20);
        assert_eq!(parsed.counters_offset, 30);
        assert_eq!(parsed.counters_length, 40);
    }

    #[test]
    fn test_sample_collector() {
        let mut collector = SampleCollector::new(1); // 100% sampling
        for i in 0..100u64 {
            let key = make_record_key(1, i as i64);
            collector.observe_entry(&key, i * 10);
        }
        assert_eq!(collector.samples().len(), 100);

        // Verify determinism: same key always produces same decision.
        let key = make_record_key(1, 42);
        let hash1 = farmhash::fingerprint64(&key);
        let hash2 = farmhash::fingerprint64(&key);
        assert_eq!(hash1, hash2);
    }

    #[test]
    fn test_sample_collector_bernoulli() {
        let mut collector = SampleCollector::new(100); // ~1% sampling
        for i in 0..10_000u64 {
            let key = make_record_key(1, i as i64);
            collector.observe_entry(&key, i);
        }
        // With 10,000 entries and 1% rate, expect ~100 samples.
        // Allow wide tolerance for hash distribution.
        let count = collector.samples().len();
        assert!(
            count > 30 && count < 300,
            "expected ~100 samples, got {}",
            count
        );
    }

    #[test]
    fn test_sample_collector_round_trip() {
        let mut collector = SampleCollector::new(1);
        let key = make_record_key(1, 42);
        collector.observe_entry(&key, 100);

        let data = collector.serialize();
        let parsed = SampleCollector::deserialize(&data).unwrap();
        assert_eq!(parsed.samples().len(), 1);
        assert_eq!(parsed.samples()[0].key, key);
        assert_eq!(parsed.samples()[0].commit_ts, 100);
    }

    #[test]
    fn test_counter_collector_records() {
        let mut collector = CounterCollector::new();
        for i in 0..50 {
            let key = make_record_key(1, i);
            collector.observe_entry(&key);
        }
        for i in 0..30 {
            let key = make_record_key(2, i);
            collector.observe_entry(&key);
        }

        assert_eq!(collector.table_counters[&1].row_count, 50);
        assert_eq!(collector.table_counters[&2].row_count, 30);
        assert!(collector.index_counters.is_empty());
    }

    #[test]
    fn test_counter_collector_indexes() {
        let mut collector = CounterCollector::new();
        for i in 0..20 {
            let mut key = make_index_key(1, 5);
            // Append some index value bytes to simulate real index keys.
            key.extend_from_slice(&(i as u64).to_be_bytes());
            collector.observe_entry(&key);
        }

        assert_eq!(collector.index_counters[&(1, 5)].row_count, 20);
        assert!(collector.table_counters.is_empty());
    }

    #[test]
    fn test_counter_collector_round_trip() {
        let mut collector = CounterCollector::new();
        for i in 0..10 {
            collector.observe_entry(&make_record_key(1, i));
        }
        for i in 0..5 {
            let mut key = make_index_key(1, 2);
            key.extend_from_slice(&(i as u64).to_be_bytes());
            collector.observe_entry(&key);
        }

        let data = collector.serialize();
        let parsed = CounterCollector::deserialize(&data).unwrap();
        assert_eq!(parsed.table_counters[&1].row_count, 10);
        assert_eq!(parsed.index_counters[&(1, 2)].row_count, 5);
    }

    #[test]
    fn test_stats_file_round_trip() {
        let mut builder = StatsFileBuilder::new(1);

        // Feed some record entries.
        for i in 0..100 {
            let key = make_record_key(1, i);
            builder.observe_entry(&key, (i * 10) as u64);
        }

        // Feed some index entries.
        for i in 0..50 {
            let mut key = make_index_key(1, 3);
            key.extend_from_slice(&(i as u64).to_be_bytes());
            builder.observe_entry(&key, (i * 5) as u64);
        }

        builder.finish_block();

        let data = builder.finish();
        let file = StatsFile::open(&data).unwrap();

        // Verify samples (100% rate, so all 150 entries sampled).
        assert_eq!(file.samples().len(), 150);

        // Verify counters.
        assert_eq!(file.counters().table_counters[&1].row_count, 100);
        assert_eq!(file.counters().index_counters[&(1, 3)].row_count, 50);

        // Verify block stats stub.
        assert_eq!(file.block_count(), 1);
    }

    #[test]
    fn test_empty_stats_file() {
        let builder = StatsFileBuilder::new(100);
        let data = builder.finish();
        let file = StatsFile::open(&data).unwrap();
        assert_eq!(file.samples().len(), 0);
        assert!(file.counters().table_counters.is_empty());
        assert!(file.counters().index_counters.is_empty());
        assert_eq!(file.block_count(), 0);
    }

    #[test]
    fn test_bad_magic() {
        let builder = StatsFileBuilder::new(100);
        let mut data = builder.finish();
        // Corrupt magic (last 4 bytes of footer).
        let len = data.len();
        data[len - 1] = 0xFF;
        assert!(StatsFile::open(&data).is_err());
    }

    #[test]
    fn test_bad_checksum() {
        let builder = StatsFileBuilder::new(100);
        let mut data = builder.finish();
        // Corrupt a data byte (before footer).
        if data.len() > FOOTER_SIZE + 1 {
            data[0] ^= 0xFF;
        }
        assert!(StatsFile::open(&data).is_err());
    }
}
