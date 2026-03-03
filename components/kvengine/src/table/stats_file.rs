// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

//! Companion `.stats` files alongside SSTs.
//!
//! Stats file format:
//! ```text
//! [Block Stats Section]
//! [Samples Section]
//! [Counters Section]
//! [FM Sketches Section]
//! [Column Stats Section]
//! [Deleted FM Sketches Section]
//! [Section Index: 6 × (offset: u32, length: u32) = 48 bytes]
//! [Footer: 12 bytes]
//! ```

use std::{cmp::Ordering, collections::HashMap};

use bytes::{Buf, BufMut};
use codec::number::NumberCodec;
use collections::HashSet;
use mur3::murmurhash3_x64_128;
use tidb_query_datatype::codec::{
    row::v2::{CODEC_VERSION, RowSlice},
    table::{self, ID_LEN, PREFIX_LEN, RECORD_PREFIX_SEP, TABLE_PREFIX, TABLE_PREFIX_LEN},
};
use xorf::{BinaryFuse8, Filter};

use crate::table::{ChecksumType, NO_COMPRESSION};

pub const STATS_FILE_MAGIC: u32 = 0x53544154; // "STAT"
pub const STATS_FILE_FORMAT_VER: u16 = 0;
pub const SECTION_INDEX_SIZE: usize = 48; // 6 sections × 8 bytes each
pub const FOOTER_SIZE: usize = 12;
pub const FM_SKETCH_DEFAULT_MAX_SIZE: usize = 1024;

/// Block stats version marker: first byte 0xFF signals a versioned format.
const BLOCK_STATS_VERSION_MARKER: u8 = 0xFF;
/// Block stats format version 0.
const BLOCK_STATS_FORMAT_VERSION: u8 = 0x00;

/// Sentinel column ID for the PK integer handle in FM sketches and column
/// stats.  Real TiDB column IDs start at 1, so 0 is unused.
pub const HANDLE_COL_ID_SENTINEL: i64 = 0;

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
    fm_sketches_offset: u32,
    fm_sketches_length: u32,
    column_stats_offset: u32,
    column_stats_length: u32,
    deleted_fm_sketches_offset: u32,
    deleted_fm_sketches_length: u32,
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
            fm_sketches_offset: buf.get_u32_le(),
            fm_sketches_length: buf.get_u32_le(),
            column_stats_offset: buf.get_u32_le(),
            column_stats_length: buf.get_u32_le(),
            deleted_fm_sketches_offset: buf.get_u32_le(),
            deleted_fm_sketches_length: buf.get_u32_le(),
        }
    }

    fn write_to(&self, data: &mut Vec<u8>) {
        data.put_u32_le(self.block_stats_offset);
        data.put_u32_le(self.block_stats_length);
        data.put_u32_le(self.samples_offset);
        data.put_u32_le(self.samples_length);
        data.put_u32_le(self.counters_offset);
        data.put_u32_le(self.counters_length);
        data.put_u32_le(self.fm_sketches_offset);
        data.put_u32_le(self.fm_sketches_length);
        data.put_u32_le(self.column_stats_offset);
        data.put_u32_le(self.column_stats_length);
        data.put_u32_le(self.deleted_fm_sketches_offset);
        data.put_u32_le(self.deleted_fm_sketches_length);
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

    pub fn sample_denominator(&self) -> u64 {
        self.sample_denominator
    }

    pub fn samples(&self) -> &[SampleEntry] {
        &self.samples
    }

    pub fn serialize(&self) -> Vec<u8> {
        // Format: [count: u32] [sample_denominator: u64]
        //         repeated: [key_len: u32] [key: bytes] [random_value: u64] [commit_ts:
        // u64]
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
        // Key must start with TABLE_PREFIX "t" and have at least TABLE_PREFIX_LEN +
        // ID_LEN + SEP_LEN bytes.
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
            self.table_counters.entry(table_id).or_default().row_count += 1;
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
// Block Stats Collector
// ---------------------------------------------------------------------------

/// Per-column min/max for one block.
#[derive(Clone, Debug, Default)]
pub struct ColumnMinMax {
    pub col_id: i64,
    pub min: Vec<u8>,
    pub max: Vec<u8>,
    pub has_null: bool,
    pub bloom_data: Vec<u8>,
}

/// Stats for a single completed block.
#[derive(Clone, Debug, Default)]
pub struct BlockStats {
    pub columns: Vec<ColumnMinMax>,
}

/// Extract all (col_id, value_bytes) pairs from a v2-encoded row value.
/// Returns an empty vec for non-v2 rows or on parse errors.
fn extract_columns(value_bytes: &[u8]) -> Vec<(i64, Vec<u8>)> {
    if value_bytes.is_empty() || value_bytes[0] != CODEC_VERSION {
        return vec![];
    }
    let row = match RowSlice::from_bytes(value_bytes) {
        Ok(r) => r,
        Err(_) => return vec![],
    };
    let max_col = row.max_col_id();
    let mut result = Vec::new();
    for col_id in 1..=max_col as i64 {
        if let Ok(Some(bytes)) = row.get(col_id) {
            result.push((col_id, bytes.to_vec()));
        }
    }
    result
}

/// Returns true if the key is a table record key (has `_r` prefix).
fn is_record_key(key: &[u8]) -> bool {
    if key.len() < PREFIX_LEN {
        return false;
    }
    if &key[..TABLE_PREFIX_LEN] != TABLE_PREFIX {
        return false;
    }
    let sep = &key[TABLE_PREFIX_LEN + ID_LEN..PREFIX_LEN];
    sep == RECORD_PREFIX_SEP
}

/// Extract the table_id (big-endian i64) from a table-encoded key.
/// The caller must ensure `key.len() >= PREFIX_LEN`.
fn extract_table_id(key: &[u8]) -> i64 {
    NumberCodec::decode_i64(&key[TABLE_PREFIX_LEN..TABLE_PREFIX_LEN + ID_LEN])
}

/// Decode variable-length v2 bytes as u64 for min/max comparison at
/// collection time (where the column type is unknown).
///
/// This gives correct numeric ordering for:
/// - All unsigned integer columns
/// - Signed columns with all-positive or all-negative values (same width)
/// - All temporal types encoded via encode_u64 (DateTime, Timestamp, Date)
///
/// For signed columns with mixed positive/negative values, the ordering may
/// be wrong (negatives appear as large positives). The filter side detects
/// this via a min > max sanity check and falls back to Unknown (no skip).
fn decode_v2_as_u64(bytes: &[u8]) -> Option<u64> {
    match bytes.len() {
        1 => Some(bytes[0] as u64),
        2 => Some(u16::from_le_bytes([bytes[0], bytes[1]]) as u64),
        4 => Some(u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as u64),
        8 => Some(u64::from_le_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ])),
        _ => None,
    }
}

/// Compare two v2-encoded column values by decoding as unsigned integers.
/// Falls back to byte comparison if decoding fails (e.g. non-integer types).
fn cmp_v2_as_unsigned(a: &[u8], b: &[u8]) -> Ordering {
    match (decode_v2_as_u64(a), decode_v2_as_u64(b)) {
        (Some(va), Some(vb)) => va.cmp(&vb),
        _ => a.cmp(b),
    }
}

/// Compute up to 3 bloom filter hashes for a v2-encoded column value.
///
/// At collection time the column type is unknown, so we produce hashes for all
/// possible interpretations (signed int, unsigned int, raw bytes). At query
/// time only the matching hash is checked. Duplicates are elided.
fn bloom_hashes_for_v2_value(col_bytes: &[u8]) -> Vec<u64> {
    let mut hashes = Vec::new();
    // Hash #1: signed interpretation (for signed int queries)
    if let Some(sv) = decode_v2_signed(col_bytes) {
        hashes.push(farmhash::fingerprint64(&(sv as u64).to_le_bytes()));
    }
    // Hash #2: unsigned interpretation (for unsigned int queries)
    if let Some(uv) = decode_v2_unsigned(col_bytes) {
        let h = farmhash::fingerprint64(&uv.to_le_bytes());
        if !hashes.contains(&h) {
            hashes.push(h);
        }
    }
    // Hash #3: raw bytes (for float, double, string queries)
    let raw_h = farmhash::fingerprint64(col_bytes);
    if !hashes.contains(&raw_h) {
        hashes.push(raw_h);
    }
    hashes
}

/// SST-level per-column bloom filter data.
#[derive(Clone, Debug, Default)]
pub struct SstColumnBloom {
    pub col_id: i64,
    pub bloom_data: Vec<u8>,
}

pub struct BlockStatsCollector {
    /// Min/max accumulators for the current (in-progress) block, keyed by
    /// column_id.
    current_block: HashMap<i64, ColumnMinMax>,
    /// Number of record-key rows observed in the current block.
    current_block_row_count: u32,
    /// Per-column count of non-null values in the current block.
    current_block_non_null_counts: HashMap<i64, u32>,
    /// Per-column bloom filter hashes for the current block.
    current_block_col_hashes: HashMap<i64, Vec<u64>>,
    /// Completed blocks.
    completed_blocks: Vec<BlockStats>,
    /// SST-level per-column bloom hashes accumulated across all blocks.
    sst_col_hashes: HashMap<i64, Vec<u64>>,
    /// SST-level per-column bloom filters (built at serialize time).
    sst_blooms: Vec<SstColumnBloom>,
}

impl BlockStatsCollector {
    pub fn new() -> Self {
        BlockStatsCollector {
            current_block: HashMap::new(),
            current_block_row_count: 0,
            current_block_non_null_counts: HashMap::new(),
            current_block_col_hashes: HashMap::new(),
            completed_blocks: Vec::new(),
            sst_col_hashes: HashMap::new(),
            sst_blooms: Vec::new(),
        }
    }

    pub fn observe_entry(&mut self, key: &[u8], value_bytes: &[u8]) {
        if !is_record_key(key) {
            return;
        }
        self.current_block_row_count += 1;
        let columns = extract_columns(value_bytes);
        for &(col_id, _) in &columns {
            *self
                .current_block_non_null_counts
                .entry(col_id)
                .or_insert(0) += 1;
        }
        for (col_id, col_bytes) in columns {
            // Collect bloom hashes for this column value.
            let hashes = bloom_hashes_for_v2_value(&col_bytes);
            self.current_block_col_hashes
                .entry(col_id)
                .or_default()
                .extend_from_slice(&hashes);

            let entry = self
                .current_block
                .entry(col_id)
                .or_insert_with(|| ColumnMinMax {
                    col_id,
                    min: col_bytes.clone(),
                    max: col_bytes.clone(),
                    ..Default::default()
                });
            if cmp_v2_as_unsigned(&col_bytes, &entry.min) == Ordering::Less {
                entry.min = col_bytes.clone();
            }
            if cmp_v2_as_unsigned(&col_bytes, &entry.max) == Ordering::Greater {
                entry.max = col_bytes;
            }
        }
    }

    pub fn finish_block(&mut self) {
        // Accumulate SST-level hashes before clearing per-block hashes.
        for (col_id, hashes) in &self.current_block_col_hashes {
            self.sst_col_hashes
                .entry(*col_id)
                .or_default()
                .extend_from_slice(hashes);
        }

        let row_count = self.current_block_row_count;
        let non_null_counts = &self.current_block_non_null_counts;
        let col_hashes = &mut self.current_block_col_hashes;
        let mut columns: Vec<ColumnMinMax> = self
            .current_block
            .drain()
            .map(|(col_id, mut cmm)| {
                let non_null = non_null_counts.get(&col_id).copied().unwrap_or(0);
                cmm.has_null = non_null < row_count;
                // Build bloom filter for this column in this block.
                // Skip if min == max (single distinct value — min/max handles it).
                if cmm.min != cmm.max {
                    if let Some(hashes) = col_hashes.get_mut(&col_id) {
                        hashes.sort_unstable();
                        hashes.dedup();
                        if let Ok(filter) = BinaryFuse8::try_from(hashes.as_slice()) {
                            cmm.bloom_data = filter.to_vec();
                        }
                    }
                }
                cmm
            })
            .collect();
        columns.sort_by_key(|c| c.col_id);
        self.completed_blocks.push(BlockStats { columns });
        self.current_block_row_count = 0;
        self.current_block_non_null_counts.clear();
        self.current_block_col_hashes.clear();
    }

    pub fn block_count(&self) -> u32 {
        self.completed_blocks.len() as u32
    }

    pub fn completed_blocks(&self) -> &[BlockStats] {
        &self.completed_blocks
    }

    /// Serialization format:
    /// ```text
    /// [0xFF: u8] [version: u8]
    /// [block_count: u32]
    /// For each block:
    ///   [column_count: u32]
    ///   For each column:
    ///     [col_id: i64]
    ///     [flags: u8]       // bit 0 = has_null
    ///     [min_len: u32] [min: bytes]
    ///     [max_len: u32] [max: bytes]
    ///     [bloom_len: u32] [bloom: bytes]   // 0 = no bloom
    /// [sst_bloom_col_count: u32]
    /// For each SST-level bloom:
    ///   [col_id: i64]
    ///   [bloom_len: u32] [bloom: bytes]     // 0 = no bloom for this column
    /// ```
    pub fn serialize(&mut self) -> Vec<u8> {
        // Build SST-level bloom filters from accumulated hashes.
        self.sst_blooms.clear();
        let mut col_ids: Vec<i64> = self.sst_col_hashes.keys().copied().collect();
        col_ids.sort_unstable();
        for col_id in col_ids {
            if let Some(hashes) = self.sst_col_hashes.get_mut(&col_id) {
                hashes.sort_unstable();
                hashes.dedup();
                let bloom_data = if let Ok(filter) = BinaryFuse8::try_from(hashes.as_slice()) {
                    filter.to_vec()
                } else {
                    Vec::new()
                };
                self.sst_blooms.push(SstColumnBloom { col_id, bloom_data });
            }
        }

        let mut buf = Vec::new();
        buf.put_u8(BLOCK_STATS_VERSION_MARKER);
        buf.put_u8(BLOCK_STATS_FORMAT_VERSION);
        buf.put_u32_le(self.completed_blocks.len() as u32);
        for block in &self.completed_blocks {
            buf.put_u32_le(block.columns.len() as u32);
            for col in &block.columns {
                buf.put_i64_le(col.col_id);
                let flags: u8 = if col.has_null { 1 } else { 0 };
                buf.put_u8(flags);
                buf.put_u32_le(col.min.len() as u32);
                buf.extend_from_slice(&col.min);
                buf.put_u32_le(col.max.len() as u32);
                buf.extend_from_slice(&col.max);
                buf.put_u32_le(col.bloom_data.len() as u32);
                buf.extend_from_slice(&col.bloom_data);
            }
        }

        // Append SST-level bloom filters.
        buf.put_u32_le(self.sst_blooms.len() as u32);
        for bloom in &self.sst_blooms {
            buf.put_i64_le(bloom.col_id);
            buf.put_u32_le(bloom.bloom_data.len() as u32);
            buf.extend_from_slice(&bloom.bloom_data);
        }

        buf
    }

    pub fn deserialize(mut data: &[u8]) -> Result<Self, String> {
        if data.len() < 6 {
            return Err("block stats section too short".to_string());
        }
        let marker = data.get_u8();
        if marker != BLOCK_STATS_VERSION_MARKER {
            return Err(format!(
                "invalid block stats marker: expected 0xFF, got 0x{:02X}",
                marker
            ));
        }
        let version = data.get_u8();
        if version != BLOCK_STATS_FORMAT_VERSION {
            return Err(format!("unsupported block stats version {}", version));
        }

        let block_count = data.get_u32_le() as usize;
        let mut completed_blocks = Vec::with_capacity(block_count);
        for _ in 0..block_count {
            if data.len() < 4 {
                return Err("truncated block stats".to_string());
            }
            let col_count = data.get_u32_le() as usize;
            let mut columns = Vec::with_capacity(col_count);
            for _ in 0..col_count {
                if data.len() < 8 {
                    return Err("truncated column min/max".to_string());
                }
                let col_id = data.get_i64_le();

                if data.is_empty() {
                    return Err("truncated flags byte".to_string());
                }
                let flags = data.get_u8();
                let has_null = (flags & 1) != 0;

                if data.len() < 4 {
                    return Err("truncated min_len".to_string());
                }
                let min_len = data.get_u32_le() as usize;
                if data.len() < min_len {
                    return Err("truncated min bytes".to_string());
                }
                let min = data[..min_len].to_vec();
                data.advance(min_len);

                if data.len() < 4 {
                    return Err("truncated max_len".to_string());
                }
                let max_len = data.get_u32_le() as usize;
                if data.len() < max_len {
                    return Err("truncated max bytes".to_string());
                }
                let max = data[..max_len].to_vec();
                data.advance(max_len);

                if data.len() < 4 {
                    return Err("truncated bloom_len".to_string());
                }
                let bloom_len = data.get_u32_le() as usize;
                let bloom_data = if bloom_len > 0 {
                    if data.len() < bloom_len {
                        return Err("truncated bloom bytes".to_string());
                    }
                    let b = data[..bloom_len].to_vec();
                    data.advance(bloom_len);
                    b
                } else {
                    Vec::new()
                };

                columns.push(ColumnMinMax {
                    col_id,
                    min,
                    max,
                    has_null,
                    bloom_data,
                });
            }
            completed_blocks.push(BlockStats { columns });
        }

        // Read SST-level bloom filters (appended after all per-block data).
        let mut sst_blooms = Vec::new();
        if data.len() >= 4 {
            let sst_bloom_col_count = data.get_u32_le() as usize;
            for _ in 0..sst_bloom_col_count {
                if data.len() < 12 {
                    return Err("truncated SST bloom entry".to_string());
                }
                let col_id = data.get_i64_le();
                let bloom_len = data.get_u32_le() as usize;
                let bloom_data = if bloom_len > 0 {
                    if data.len() < bloom_len {
                        return Err("truncated SST bloom bytes".to_string());
                    }
                    let b = data[..bloom_len].to_vec();
                    data.advance(bloom_len);
                    b
                } else {
                    Vec::new()
                };
                sst_blooms.push(SstColumnBloom { col_id, bloom_data });
            }
        }

        Ok(BlockStatsCollector {
            current_block: HashMap::new(),
            current_block_row_count: 0,
            current_block_non_null_counts: HashMap::new(),
            current_block_col_hashes: HashMap::new(),
            completed_blocks,
            sst_col_hashes: HashMap::new(),
            sst_blooms,
        })
    }

    pub fn sst_blooms(&self) -> &[SstColumnBloom] {
        &self.sst_blooms
    }
}

// ---------------------------------------------------------------------------
// FM Sketch
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct FmSketch {
    mask: u64,
    max_size: usize,
    hash_set: HashSet<u64>,
}

impl FmSketch {
    pub fn new(max_size: usize) -> Self {
        FmSketch {
            mask: 0,
            max_size,
            hash_set: HashSet::with_capacity_and_hasher(max_size + 1, Default::default()),
        }
    }

    pub fn insert(&mut self, bytes: &[u8]) {
        let hash = murmurhash3_x64_128(bytes, 0).0;
        self.insert_hash_value(hash);
    }

    fn insert_hash_value(&mut self, hash_val: u64) {
        if (hash_val & self.mask) != 0 {
            return;
        }
        self.hash_set.insert(hash_val);
        if self.hash_set.len() > self.max_size {
            let mask = (self.mask << 1) | 1;
            self.hash_set.retain(|&x| x & mask == 0);
            self.mask = mask;
        }
    }

    pub fn ndv(&self) -> u64 {
        (self.mask + 1) * (self.hash_set.len() as u64)
    }

    pub fn merge(&mut self, other: &FmSketch) {
        if other.mask > self.mask {
            self.hash_set.retain(|&x| x & other.mask == 0);
            self.mask = other.mask;
        }
        for &hash in &other.hash_set {
            if (hash & self.mask) == 0 {
                self.hash_set.insert(hash);
            }
        }
        while self.hash_set.len() > self.max_size {
            let mask = (self.mask << 1) | 1;
            self.hash_set.retain(|&x| x & mask == 0);
            self.mask = mask;
        }
    }

    pub fn into_tipb_proto(self) -> tipb::FmSketch {
        let mut proto = tipb::FmSketch::default();
        proto.set_mask(self.mask);
        proto.set_hashset(self.hash_set.into_iter().collect());
        proto
    }

    pub fn mask(&self) -> u64 {
        self.mask
    }

    pub fn hash_set(&self) -> &HashSet<u64> {
        &self.hash_set
    }

    pub fn serialize(&self) -> Vec<u8> {
        // Format: [mask: u64] [max_size: u32] [hash_count: u32] repeated: [hash_value:
        // u64]
        let mut buf = Vec::new();
        buf.put_u64_le(self.mask);
        buf.put_u32_le(self.max_size as u32);
        buf.put_u32_le(self.hash_set.len() as u32);
        for &hash in &self.hash_set {
            buf.put_u64_le(hash);
        }
        buf
    }

    pub fn deserialize(mut data: &[u8]) -> Result<Self, String> {
        if data.len() < 16 {
            return Err("fm sketch data too short".to_string());
        }
        let mask = data.get_u64_le();
        let max_size = data.get_u32_le() as usize;
        let hash_count = data.get_u32_le() as usize;
        if data.len() < hash_count * 8 {
            return Err("truncated fm sketch hash values".to_string());
        }
        let mut hash_set =
            HashSet::with_capacity_and_hasher(hash_count.max(max_size + 1), Default::default());
        for _ in 0..hash_count {
            hash_set.insert(data.get_u64_le());
        }
        Ok(FmSketch {
            mask,
            max_size,
            hash_set,
        })
    }
}

// ---------------------------------------------------------------------------
// FM Sketch Collector
// ---------------------------------------------------------------------------

pub struct FmSketchCollector {
    max_size: usize,
    sketches: HashMap<(i64, i64), FmSketch>,
}

impl FmSketchCollector {
    pub fn new(max_size: usize) -> Self {
        FmSketchCollector {
            max_size,
            sketches: HashMap::new(),
        }
    }

    pub fn observe_entry(&mut self, key: &[u8], value_bytes: &[u8]) {
        if !is_record_key(key) {
            return;
        }
        let table_id = extract_table_id(key);
        let max_size = self.max_size;
        // Hash integer handle from record key for PK NDV estimation.
        if key.len() >= PREFIX_LEN + 8 {
            let handle_bytes = &key[PREFIX_LEN..PREFIX_LEN + 8];
            self.sketches
                .entry((table_id, HANDLE_COL_ID_SENTINEL))
                .or_insert_with(|| FmSketch::new(max_size))
                .insert(handle_bytes);
        }
        // Hash columns from v2 row value.
        let columns = extract_columns(value_bytes);
        for (col_id, col_bytes) in columns {
            self.sketches
                .entry((table_id, col_id))
                .or_insert_with(|| FmSketch::new(max_size))
                .insert(&col_bytes);
        }
    }

    pub fn sketches(&self) -> &HashMap<(i64, i64), FmSketch> {
        &self.sketches
    }

    pub fn serialize(&self) -> Vec<u8> {
        // Format: [entry_count: u32]
        // For each entry (sorted by (table_id, col_id)):
        //   [table_id: i64] [col_id: i64]
        //   [mask: u64] [max_size: u32] [hash_count: u32] repeated: [hash_value: u64]
        let mut buf = Vec::new();
        let mut sorted: Vec<_> = self.sketches.iter().collect();
        sorted.sort_by_key(|(&key, _)| key);
        buf.put_u32_le(sorted.len() as u32);
        for (&(table_id, col_id), sketch) in &sorted {
            buf.put_i64_le(table_id);
            buf.put_i64_le(col_id);
            buf.extend_from_slice(&sketch.serialize());
        }
        buf
    }

    pub fn deserialize(mut data: &[u8]) -> Result<Self, String> {
        if data.len() < 4 {
            return Err("fm sketch collector section too short".to_string());
        }
        let entry_count = data.get_u32_le() as usize;
        let mut sketches = HashMap::with_capacity(entry_count);
        let mut max_size = FM_SKETCH_DEFAULT_MAX_SIZE;
        for _ in 0..entry_count {
            if data.len() < 16 {
                return Err("truncated fm sketch collector key".to_string());
            }
            let table_id = data.get_i64_le();
            let col_id = data.get_i64_le();
            let sketch = FmSketch::deserialize(data)?;
            let consumed = 16 + sketch.hash_set().len() * 8; // mask(8) + max_size(4) + hash_count(4) + hashes
            data.advance(consumed);
            max_size = sketch.max_size;
            sketches.insert((table_id, col_id), sketch);
        }
        Ok(FmSketchCollector { max_size, sketches })
    }
}

// ---------------------------------------------------------------------------
// Column Stats Collector
// ---------------------------------------------------------------------------

/// Per-column null count, non-null count, and total value size.
#[derive(Clone, Debug, Default)]
pub struct ColumnStats {
    pub null_count: u64,
    pub non_null_count: u64,
    pub total_size: u64,
}

/// Tracks per-column null counts, non-null counts, and total value sizes
/// across record rows, keyed by `(table_id, col_id)`.
///
/// TiDB's v2 row encoder omits columns entirely when `value == NULL` and the
/// column's default is also NULL. These "implicit NULLs" cannot be detected
/// from the row bytes alone, so the handler computes:
///   `null_count = table_row_count - non_null_count`
pub struct ColumnStatsCollector {
    stats: HashMap<(i64, i64), ColumnStats>,
}

/// Column stats section format version marker. When the first byte of the
/// section is 0xFF, a versioned format follows.
const COLUMN_STATS_VERSION_MARKER: u8 = 0xFF;
/// Current version of the column stats section format.
const COLUMN_STATS_FORMAT_V1: u8 = 0x01;

impl ColumnStatsCollector {
    pub fn new() -> Self {
        ColumnStatsCollector {
            stats: HashMap::new(),
        }
    }

    pub fn observe_entry(&mut self, key: &[u8], value_bytes: &[u8]) {
        if !is_record_key(key) {
            return;
        }
        let table_id = extract_table_id(key);

        // Track PK handle stats: every record key has a non-null integer handle.
        if key.len() >= PREFIX_LEN + 8 {
            let entry = self
                .stats
                .entry((table_id, HANDLE_COL_ID_SENTINEL))
                .or_default();
            entry.non_null_count += 1;
            entry.total_size += 8;
        }

        // Track column stats from v2 row value.
        if value_bytes.is_empty() || value_bytes[0] != CODEC_VERSION {
            return;
        }
        let row = match RowSlice::from_bytes(value_bytes) {
            Ok(r) => r,
            Err(_) => return,
        };
        let max_col = row.max_col_id();
        for col_id in 1..=max_col as i64 {
            match row.get(col_id) {
                Ok(Some(bytes)) => {
                    let entry = self.stats.entry((table_id, col_id)).or_default();
                    entry.non_null_count += 1;
                    entry.total_size += bytes.len() as u64;
                }
                Ok(None) => {
                    if row.search_in_null_ids(col_id) {
                        self.stats.entry((table_id, col_id)).or_default().null_count += 1;
                    }
                }
                Err(_) => {}
            }
        }
    }

    pub fn stats(&self) -> &HashMap<(i64, i64), ColumnStats> {
        &self.stats
    }

    pub fn serialize(&self) -> Vec<u8> {
        // V1 format:
        //   [0xFF: u8] [0x01: u8] [entry_count: u32]
        //   For each entry (sorted by (table_id, col_id)):
        //     [table_id: i64] [col_id: i64] [non_null_count: u64]
        //     [null_count: u64] [total_size: u64]
        let mut buf = Vec::new();
        buf.put_u8(COLUMN_STATS_VERSION_MARKER);
        buf.put_u8(COLUMN_STATS_FORMAT_V1);
        let mut sorted: Vec<_> = self.stats.iter().collect();
        sorted.sort_by_key(|(&key, _)| key);
        buf.put_u32_le(sorted.len() as u32);
        for (&(table_id, col_id), cs) in &sorted {
            buf.put_i64_le(table_id);
            buf.put_i64_le(col_id);
            buf.put_u64_le(cs.non_null_count);
            buf.put_u64_le(cs.null_count);
            buf.put_u64_le(cs.total_size);
        }
        buf
    }

    pub fn deserialize(data: &[u8]) -> Result<Self, String> {
        if data.is_empty() {
            return Ok(ColumnStatsCollector {
                stats: HashMap::new(),
            });
        }
        // Detect format: V1 starts with 0xFF marker, V0 starts with column_count u32.
        if data[0] == COLUMN_STATS_VERSION_MARKER {
            Self::deserialize_v1(data)
        } else {
            Self::deserialize_v0(data)
        }
    }

    /// Deserialize V0 format (legacy): keyed by col_id only, no non_null_count.
    fn deserialize_v0(mut data: &[u8]) -> Result<Self, String> {
        if data.len() < 4 {
            return Err("column stats v0 section too short".to_string());
        }
        let col_count = data.get_u32_le() as usize;
        let mut stats = HashMap::with_capacity(col_count);
        for _ in 0..col_count {
            if data.len() < 24 {
                return Err("truncated column stats v0 entry".to_string());
            }
            let col_id = data.get_i64_le();
            let null_count = data.get_u64_le();
            let total_size = data.get_u64_le();
            // V0 files don't have table_id or non_null_count. Use table_id=0
            // as a sentinel meaning "unknown table".
            stats.insert(
                (0_i64, col_id),
                ColumnStats {
                    null_count,
                    non_null_count: 0,
                    total_size,
                },
            );
        }
        Ok(ColumnStatsCollector { stats })
    }

    /// Deserialize V1 format: keyed by (table_id, col_id), with non_null_count.
    fn deserialize_v1(mut data: &[u8]) -> Result<Self, String> {
        if data.len() < 6 {
            return Err("column stats v1 section too short".to_string());
        }
        let marker = data.get_u8();
        let version = data.get_u8();
        debug_assert_eq!(marker, COLUMN_STATS_VERSION_MARKER);
        if version != COLUMN_STATS_FORMAT_V1 {
            return Err(format!("unsupported column stats version: {}", version));
        }
        let entry_count = data.get_u32_le() as usize;
        let mut stats = HashMap::with_capacity(entry_count);
        for _ in 0..entry_count {
            if data.len() < 40 {
                return Err("truncated column stats v1 entry".to_string());
            }
            let table_id = data.get_i64_le();
            let col_id = data.get_i64_le();
            let non_null_count = data.get_u64_le();
            let null_count = data.get_u64_le();
            let total_size = data.get_u64_le();
            stats.insert(
                (table_id, col_id),
                ColumnStats {
                    null_count,
                    non_null_count,
                    total_size,
                },
            );
        }
        Ok(ColumnStatsCollector { stats })
    }
}

// ---------------------------------------------------------------------------
// Stats File Builder
// ---------------------------------------------------------------------------

pub struct StatsFileBuilder {
    block_stats: BlockStatsCollector,
    samples: SampleCollector,
    counters: CounterCollector,
    fm_sketches: FmSketchCollector,
    column_stats: ColumnStatsCollector,
    deleted_fm_sketches: FmSketchCollector,
}

impl StatsFileBuilder {
    pub fn new(sample_denominator: u64) -> Self {
        StatsFileBuilder {
            block_stats: BlockStatsCollector::new(),
            samples: SampleCollector::new(sample_denominator),
            counters: CounterCollector::new(),
            fm_sketches: FmSketchCollector::new(FM_SKETCH_DEFAULT_MAX_SIZE),
            column_stats: ColumnStatsCollector::new(),
            deleted_fm_sketches: FmSketchCollector::new(FM_SKETCH_DEFAULT_MAX_SIZE),
        }
    }

    pub fn observe_entry(
        &mut self,
        key: &[u8],
        value_bytes: &[u8],
        commit_ts: u64,
        is_deleted: bool,
    ) {
        if is_deleted || value_bytes.is_empty() {
            // kvengine BIT_DELETE tombstones (set during compaction/GC) OR
            // fresh TiDB DELETE commit records (empty value, BIT_DELETE not yet set).
            self.deleted_fm_sketches.observe_entry(key, value_bytes);
            return;
        }
        self.samples.observe_entry(key, commit_ts);
        self.counters.observe_entry(key);
        self.block_stats.observe_entry(key, value_bytes);
        self.fm_sketches.observe_entry(key, value_bytes);
        self.column_stats.observe_entry(key, value_bytes);
    }

    pub fn finish_block(&mut self) {
        self.block_stats.finish_block();
    }

    pub fn finish(&mut self) -> Vec<u8> {
        let block_stats_data = self.block_stats.serialize();
        let samples_data = self.samples.serialize();
        let counters_data = self.counters.serialize();
        let fm_sketches_data = self.fm_sketches.serialize();
        let column_stats_data = self.column_stats.serialize();
        let deleted_fm_sketches_data = self.deleted_fm_sketches.serialize();

        let mut buf = Vec::new();

        // Write sections.
        let block_stats_offset = buf.len() as u32;
        buf.extend_from_slice(&block_stats_data);
        let samples_offset = buf.len() as u32;
        buf.extend_from_slice(&samples_data);
        let counters_offset = buf.len() as u32;
        buf.extend_from_slice(&counters_data);
        let fm_sketches_offset = buf.len() as u32;
        buf.extend_from_slice(&fm_sketches_data);
        let column_stats_offset = buf.len() as u32;
        buf.extend_from_slice(&column_stats_data);
        let deleted_fm_sketches_offset = buf.len() as u32;
        buf.extend_from_slice(&deleted_fm_sketches_data);

        // Write section index.
        let section_index = SectionIndex {
            block_stats_offset,
            block_stats_length: block_stats_data.len() as u32,
            samples_offset,
            samples_length: samples_data.len() as u32,
            counters_offset,
            counters_length: counters_data.len() as u32,
            fm_sketches_offset,
            fm_sketches_length: fm_sketches_data.len() as u32,
            column_stats_offset,
            column_stats_length: column_stats_data.len() as u32,
            deleted_fm_sketches_offset,
            deleted_fm_sketches_length: deleted_fm_sketches_data.len() as u32,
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
    fm_sketches: FmSketchCollector,
    column_stats: ColumnStatsCollector,
    deleted_fm_sketches: FmSketchCollector,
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

        // Read section index (6 sections × 8 bytes = 48 bytes).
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

        let f_start = section_index.fm_sketches_offset as usize;
        let f_end = f_start + section_index.fm_sketches_length as usize;
        let fm_sketches = FmSketchCollector::deserialize(&data[f_start..f_end])?;

        let cs_start = section_index.column_stats_offset as usize;
        let cs_end = cs_start + section_index.column_stats_length as usize;
        let column_stats = ColumnStatsCollector::deserialize(&data[cs_start..cs_end])?;

        let df_start = section_index.deleted_fm_sketches_offset as usize;
        let df_end = df_start + section_index.deleted_fm_sketches_length as usize;
        let deleted_fm_sketches = FmSketchCollector::deserialize(&data[df_start..df_end])?;

        Ok(StatsFile {
            samples,
            counters,
            block_stats,
            fm_sketches,
            column_stats,
            deleted_fm_sketches,
        })
    }

    pub fn samples(&self) -> &[SampleEntry] {
        self.samples.samples()
    }

    pub fn sample_denominator(&self) -> u64 {
        self.samples.sample_denominator()
    }

    pub fn counters(&self) -> &CounterCollector {
        &self.counters
    }

    pub fn block_count(&self) -> u32 {
        self.block_stats.block_count()
    }

    pub fn block_stats(&self) -> &[BlockStats] {
        self.block_stats.completed_blocks()
    }

    pub fn fm_sketches(&self) -> &HashMap<(i64, i64), FmSketch> {
        self.fm_sketches.sketches()
    }

    pub fn column_stats(&self) -> &HashMap<(i64, i64), ColumnStats> {
        self.column_stats.stats()
    }

    pub fn deleted_fm_sketches(&self) -> &HashMap<(i64, i64), FmSketch> {
        self.deleted_fm_sketches.sketches()
    }

    pub fn sst_blooms(&self) -> &[SstColumnBloom] {
        self.block_stats.sst_blooms()
    }
}

// ---------------------------------------------------------------------------
// Row Block Filter — predicate pushdown for SST row storage
// ---------------------------------------------------------------------------

use std::convert::{TryFrom, TryInto};

use tidb_query_datatype::{FieldTypeAccessor, FieldTypeTp};
use tipb::ColumnInfo;

use crate::table::columnar::filter::{FilterOpResult, FilterOperator, FilterType};

/// Decode a variable-length v2 datum (little-endian signed integer).
fn decode_v2_signed(bytes: &[u8]) -> Option<i64> {
    match bytes.len() {
        1 => Some(bytes[0] as i8 as i64),
        2 => Some(i16::from_le_bytes(bytes[..2].try_into().ok()?) as i64),
        4 => Some(i32::from_le_bytes(bytes[..4].try_into().ok()?) as i64),
        8 => Some(i64::from_le_bytes(bytes[..8].try_into().ok()?)),
        _ => None,
    }
}

/// Decode a variable-length v2 datum (little-endian unsigned integer).
fn decode_v2_unsigned(bytes: &[u8]) -> Option<u64> {
    match bytes.len() {
        1 => Some(bytes[0] as u64),
        2 => Some(u16::from_le_bytes(bytes[..2].try_into().ok()?) as u64),
        4 => Some(u32::from_le_bytes(bytes[..4].try_into().ok()?) as u64),
        8 => Some(u64::from_le_bytes(bytes[..8].try_into().ok()?)),
        _ => None,
    }
}

/// Decode v2 float bytes: 4-byte LE → f32→f64, 8-byte LE → f64.
fn decode_v2_as_f64(bytes: &[u8]) -> Option<f64> {
    match bytes.len() {
        4 => Some(f32::from_le_bytes(bytes[..4].try_into().ok()?) as f64),
        8 => Some(f64::from_le_bytes(bytes[..8].try_into().ok()?)),
        _ => None,
    }
}

/// Decode a filter literal (always 8-byte LE) as i64.
fn decode_literal_signed(bytes: &[u8]) -> Option<i64> {
    if bytes.len() == 8 {
        Some(i64::from_le_bytes(bytes[..8].try_into().ok()?))
    } else {
        None
    }
}

/// Decode a filter literal (always 8-byte LE) as u64.
fn decode_literal_unsigned(bytes: &[u8]) -> Option<u64> {
    if bytes.len() == 8 {
        Some(u64::from_le_bytes(bytes[..8].try_into().ok()?))
    } else {
        None
    }
}

/// Returns true if the column type is supported for row block filtering.
fn is_row_filter_support_type(tp: FieldTypeTp) -> bool {
    matches!(
        tp,
        FieldTypeTp::Tiny
            | FieldTypeTp::Short
            | FieldTypeTp::Long
            | FieldTypeTp::LongLong
            | FieldTypeTp::Int24
            | FieldTypeTp::Year
            | FieldTypeTp::NewDate
            | FieldTypeTp::Date
            | FieldTypeTp::Duration
            | FieldTypeTp::DateTime
            | FieldTypeTp::Timestamp
            | FieldTypeTp::Float
            | FieldTypeTp::Double
    )
}

fn is_unsigned_col(col_info: &ColumnInfo) -> bool {
    use tidb_query_datatype::FieldTypeFlag;
    FieldTypeFlag::from_bits_truncate(col_info.get_flag() as u32).contains(FieldTypeFlag::UNSIGNED)
}

/// Returns true if the column uses a binary-compatible collation where
/// raw byte ordering matches the semantic ordering.
fn is_binary_collation(col_info: &ColumnInfo) -> bool {
    use tidb_query_datatype::Collation;
    match Collation::from_i32(col_info.get_collation()) {
        Ok(c) => matches!(
            c,
            Collation::Binary
                | Collation::Utf8Mb4Bin
                | Collation::Utf8Mb4BinNoPadding
                | Collation::Latin1Bin
                | Collation::GbkBin
                | Collation::Utf8Mb40900Bin
                | Collation::Gb18030Bin
        ),
        Err(_) => false,
    }
}

/// Returns true if the field type is a string/blob type.
fn is_string_type(tp: FieldTypeTp) -> bool {
    matches!(
        tp,
        FieldTypeTp::VarChar
            | FieldTypeTp::VarString
            | FieldTypeTp::String
            | FieldTypeTp::Blob
            | FieldTypeTp::TinyBlob
            | FieldTypeTp::MediumBlob
            | FieldTypeTp::LongBlob
    )
}

/// Compare a v2-encoded value against an 8-byte filter literal.
/// Returns None if decoding fails or the type is unsupported.
fn cmp_v2_with_literal(
    v2_bytes: &[u8],
    literal: &[u8],
    tp: FieldTypeTp,
    is_unsigned: bool,
) -> Option<Ordering> {
    match tp {
        FieldTypeTp::Tiny
        | FieldTypeTp::Short
        | FieldTypeTp::Long
        | FieldTypeTp::LongLong
        | FieldTypeTp::Int24 => {
            if is_unsigned {
                let v = decode_v2_unsigned(v2_bytes)?;
                let lit = decode_literal_unsigned(literal)?;
                Some(v.cmp(&lit))
            } else {
                let v = decode_v2_signed(v2_bytes)?;
                let lit = decode_literal_signed(literal)?;
                Some(v.cmp(&lit))
            }
        }
        FieldTypeTp::Year | FieldTypeTp::Duration => {
            let v = decode_v2_signed(v2_bytes)?;
            let lit = decode_literal_signed(literal)?;
            Some(v.cmp(&lit))
        }
        FieldTypeTp::Timestamp
        | FieldTypeTp::DateTime
        | FieldTypeTp::Date
        | FieldTypeTp::NewDate => {
            let v = decode_v2_unsigned(v2_bytes)?;
            let lit = decode_literal_unsigned(literal)?;
            Some(v.cmp(&lit))
        }
        FieldTypeTp::Float | FieldTypeTp::Double => {
            let v = decode_v2_as_f64(v2_bytes)?;
            let lit = f64::from_le_bytes(literal.try_into().ok()?);
            v.partial_cmp(&lit)
        }
        FieldTypeTp::VarChar
        | FieldTypeTp::VarString
        | FieldTypeTp::String
        | FieldTypeTp::Blob
        | FieldTypeTp::TinyBlob
        | FieldTypeTp::MediumBlob
        | FieldTypeTp::LongBlob => Some(v2_bytes.cmp(literal)),
        _ => None,
    }
}

/// Find column min/max in a BlockStats for a given column ID.
fn find_col_min_max<'a>(block: &'a BlockStats, col_id: i64) -> Option<(&'a [u8], &'a [u8])> {
    for col in &block.columns {
        if col.col_id == col_id {
            return Some((&col.min, &col.max));
        }
    }
    None
}

/// Look up `has_null` for a column in a block.
/// Returns `None` if the column is not present (= all values are NULL in this
/// block).
fn find_col_has_null(block: &BlockStats, col_id: i64) -> Option<bool> {
    for col in &block.columns {
        if col.col_id == col_id {
            return Some(col.has_null);
        }
    }
    None // column not in block → all null
}

/// Find bloom_data for a column in a BlockStats.
fn find_col_bloom<'a>(block: &'a BlockStats, col_id: i64) -> Option<&'a [u8]> {
    for col in &block.columns {
        if col.col_id == col_id {
            if col.bloom_data.is_empty() {
                return None;
            }
            return Some(&col.bloom_data);
        }
    }
    None
}

/// Compute the bloom query hash for a filter literal, matching the
/// collection-time hash for the given column type.
fn bloom_query_hash(literal: &[u8], tp: FieldTypeTp, is_str: bool) -> u64 {
    if is_str {
        // Raw bytes → matches collection hash #3
        farmhash::fingerprint64(literal)
    } else if matches!(tp, FieldTypeTp::Float) {
        // Convert f64 literal to f32 bytes → matches collection hash #3 (raw 4-byte v2)
        if literal.len() >= 8 {
            let f64_val = f64::from_le_bytes(literal[..8].try_into().unwrap());
            farmhash::fingerprint64(&(f64_val as f32).to_le_bytes())
        } else {
            farmhash::fingerprint64(literal)
        }
    } else if matches!(tp, FieldTypeTp::Double) {
        // f64 literal = raw 8-byte v2 → matches collection hash #3
        farmhash::fingerprint64(literal)
    } else {
        // Integer/temporal: 8-byte LE literal → matches collection hash #1 or #2
        farmhash::fingerprint64(literal)
    }
}

/// Check whether a bloom filter indicates a value is NOT present.
/// Returns true if the value is definitely absent (should skip).
fn bloom_check_absent(bloom_data: &[u8], hash: u64) -> bool {
    match BinaryFuse8::try_from_slice(bloom_data) {
        Ok(filter) => !filter.contains(&hash),
        Err(_) => false, // can't parse → don't skip
    }
}

/// Find SST-level bloom data for a column.
fn find_sst_bloom<'a>(sst_blooms: &'a [SstColumnBloom], col_id: i64) -> Option<&'a [u8]> {
    for bloom in sst_blooms {
        if bloom.col_id == col_id {
            if bloom.bloom_data.is_empty() {
                return None;
            }
            return Some(&bloom.bloom_data);
        }
    }
    None
}

/// Pre-computed per-block filter results for row storage predicate pushdown.
pub struct RowBlockFilter {
    block_results: Vec<FilterOpResult>,
}

impl RowBlockFilter {
    /// Create a filter that evaluates the given filter operator against block
    /// stats. `columns` provides type info for decoding v2 datum bytes.
    /// `sst_blooms` provides SST-level per-column bloom filters; if the
    /// SST-level bloom indicates the entire SST can be skipped, all blocks
    /// are marked `None`.
    pub fn new(
        block_stats: &[BlockStats],
        sst_blooms: &[SstColumnBloom],
        filter_op: &FilterOperator,
        columns: &[ColumnInfo],
    ) -> Self {
        // Check SST-level bloom first for early short-circuit.
        if !sst_blooms.is_empty() {
            let sst_result = Self::eval_sst_bloom(sst_blooms, filter_op, columns);
            if sst_result == FilterOpResult::None {
                let block_results = (0..block_stats.len())
                    .map(|_| FilterOpResult::None)
                    .collect();
                return RowBlockFilter { block_results };
            }
        }

        let block_results: Vec<FilterOpResult> = block_stats
            .iter()
            .map(|bs| Self::eval_filter(bs, filter_op, columns))
            .collect();
        RowBlockFilter { block_results }
    }

    /// Evaluate SST-level bloom filters against the filter tree.
    /// Returns `None` if the entire SST can be skipped, `Unknown` otherwise.
    /// Never returns `Some` — that's left to per-block evaluation.
    fn eval_sst_bloom(
        sst_blooms: &[SstColumnBloom],
        filter_op: &FilterOperator,
        columns: &[ColumnInfo],
    ) -> FilterOpResult {
        match filter_op.op {
            FilterType::And => {
                filter_op
                    .children
                    .iter()
                    .fold(FilterOpResult::Unknown, |acc, child| {
                        // None & anything = None (short-circuit)
                        if acc == FilterOpResult::None {
                            return FilterOpResult::None;
                        }
                        let child_result = Self::eval_sst_bloom(sst_blooms, child, columns);
                        if child_result == FilterOpResult::None {
                            FilterOpResult::None
                        } else {
                            acc // stays Unknown
                        }
                    })
            }
            FilterType::Or => filter_op
                .children
                .iter()
                .fold(FilterOpResult::None, |acc, child| {
                    // Unknown | anything = Unknown
                    if acc == FilterOpResult::Unknown {
                        return FilterOpResult::Unknown;
                    }
                    let child_result = Self::eval_sst_bloom(sst_blooms, child, columns);
                    if child_result == FilterOpResult::Unknown {
                        FilterOpResult::Unknown
                    } else {
                        acc // stays None
                    }
                }),
            FilterType::Not => {
                // NOT(None) would mean "definitely has rows", but we can't
                // assert that from a bloom — return Unknown.
                // NOT(Unknown) = Unknown.
                FilterOpResult::Unknown
            }
            FilterType::Equal => Self::eval_sst_bloom_equal(sst_blooms, filter_op, columns),
            FilterType::In => Self::eval_sst_bloom_in(sst_blooms, filter_op, columns),
            _ => FilterOpResult::Unknown,
        }
    }

    /// SST-level bloom check for Equal: if bloom says value is absent → None.
    fn eval_sst_bloom_equal(
        sst_blooms: &[SstColumnBloom],
        filter_op: &FilterOperator,
        columns: &[ColumnInfo],
    ) -> FilterOpResult {
        let compare = match &filter_op.compare {
            Some(c) => c,
            None => return FilterOpResult::Unknown,
        };
        if compare.values.is_empty() {
            return FilterOpResult::Unknown;
        }
        let col_info = match columns.iter().find(|c| c.get_column_id() == compare.col_id) {
            Some(ci) => ci,
            None => return FilterOpResult::Unknown,
        };
        let tp = col_info.tp();
        let is_str = is_string_type(tp);
        if !is_row_filter_support_type(tp) && !(is_str && is_binary_collation(col_info)) {
            return FilterOpResult::Unknown;
        }
        let bloom_data = match find_sst_bloom(sst_blooms, compare.col_id) {
            Some(bd) => bd,
            None => return FilterOpResult::Unknown,
        };
        let h = bloom_query_hash(&compare.values[0], tp, is_str);
        if bloom_check_absent(bloom_data, h) {
            FilterOpResult::None
        } else {
            FilterOpResult::Unknown
        }
    }

    /// SST-level bloom check for In: if ALL values are absent → None.
    fn eval_sst_bloom_in(
        sst_blooms: &[SstColumnBloom],
        filter_op: &FilterOperator,
        columns: &[ColumnInfo],
    ) -> FilterOpResult {
        let compare = match &filter_op.compare {
            Some(c) => c,
            None => return FilterOpResult::Unknown,
        };
        if compare.values.is_empty() {
            return FilterOpResult::Unknown;
        }
        let col_info = match columns.iter().find(|c| c.get_column_id() == compare.col_id) {
            Some(ci) => ci,
            None => return FilterOpResult::Unknown,
        };
        let tp = col_info.tp();
        let is_str = is_string_type(tp);
        if !is_row_filter_support_type(tp) && !(is_str && is_binary_collation(col_info)) {
            return FilterOpResult::Unknown;
        }
        let bloom_data = match find_sst_bloom(sst_blooms, compare.col_id) {
            Some(bd) => bd,
            None => return FilterOpResult::Unknown,
        };
        // If ANY value might be present, we can't skip.
        for val in &compare.values {
            let h = bloom_query_hash(val, tp, is_str);
            if !bloom_check_absent(bloom_data, h) {
                return FilterOpResult::Unknown;
            }
        }
        FilterOpResult::None
    }

    /// Returns true if the block at `block_idx` should be skipped.
    pub fn should_skip_block(&self, block_idx: usize) -> bool {
        block_idx < self.block_results.len()
            && self.block_results[block_idx] == FilterOpResult::None
    }

    fn eval_filter(
        block: &BlockStats,
        filter_op: &FilterOperator,
        columns: &[ColumnInfo],
    ) -> FilterOpResult {
        match filter_op.op {
            FilterType::And => filter_op
                .children
                .iter()
                .fold(FilterOpResult::Some, |acc, child| {
                    acc & Self::eval_filter(block, child, columns)
                }),
            FilterType::Or => filter_op
                .children
                .iter()
                .fold(FilterOpResult::None, |acc, child| {
                    acc | Self::eval_filter(block, child, columns)
                }),
            FilterType::Not => {
                if filter_op.children.len() == 1 {
                    !Self::eval_filter(block, &filter_op.children[0], columns)
                } else {
                    FilterOpResult::Unknown
                }
            }
            FilterType::Equal
            | FilterType::NotEqual
            | FilterType::Less
            | FilterType::LessEqual
            | FilterType::Greater
            | FilterType::GreaterEqual
            | FilterType::In
            | FilterType::NotIn => Self::eval_comparison(block, filter_op, columns),
            FilterType::IsNull => Self::eval_is_null(block, filter_op),
            _ => FilterOpResult::Unknown,
        }
    }

    fn eval_is_null(block: &BlockStats, filter_op: &FilterOperator) -> FilterOpResult {
        let compare = match &filter_op.compare {
            Some(c) => c,
            None => return FilterOpResult::Unknown,
        };
        match find_col_has_null(block, compare.col_id) {
            None => FilterOpResult::Some,          // all null → IS NULL always true
            Some(true) => FilterOpResult::Unknown, // mixed → can't determine
            Some(false) => FilterOpResult::None,   // no nulls → IS NULL false → skip
        }
    }

    fn eval_comparison(
        block: &BlockStats,
        filter_op: &FilterOperator,
        columns: &[ColumnInfo],
    ) -> FilterOpResult {
        let compare = match &filter_op.compare {
            Some(c) => c,
            None => return FilterOpResult::Unknown,
        };

        // Find the column info from the scan context columns.
        let col_info = columns.iter().find(|c| c.get_column_id() == compare.col_id);
        let col_info = match col_info {
            Some(ci) => ci,
            None => return FilterOpResult::Unknown,
        };

        let tp = col_info.tp();
        let is_str = is_string_type(tp);
        if !is_row_filter_support_type(tp) && !(is_str && is_binary_collation(col_info)) {
            return FilterOpResult::Unknown;
        }

        let is_unsigned = is_unsigned_col(col_info);

        // Find the min/max for this column in this block.
        let (min, max) = match find_col_min_max(block, compare.col_id) {
            Some(mm) => mm,
            None => {
                // Column not in block stats → all values are NULL.
                // SQL comparisons with NULL return NULL/false → skip block.
                return FilterOpResult::None;
            }
        };

        // Sanity check: min/max were collected using unsigned decode (without
        // knowing the column type). For signed columns with mixed positive/negative
        // values, the unsigned ordering may not match the signed numeric ordering,
        // causing decoded min > decoded max. In that case, fall back to Unknown.
        let min_max_valid = if matches!(tp, FieldTypeTp::Float | FieldTypeTp::Double) {
            match (decode_v2_as_f64(min), decode_v2_as_f64(max)) {
                (Some(mn), Some(mx)) => !mn.is_nan() && !mx.is_nan() && mn <= mx,
                _ => false,
            }
        } else if is_str {
            min <= max
        } else if is_unsigned {
            match (decode_v2_unsigned(min), decode_v2_unsigned(max)) {
                (Some(mn), Some(mx)) => mn <= mx,
                _ => false,
            }
        } else {
            match (decode_v2_signed(min), decode_v2_signed(max)) {
                (Some(mn), Some(mx)) => mn <= mx,
                _ => false,
            }
        };
        if !min_max_valid {
            return FilterOpResult::Unknown;
        }

        let result = match filter_op.op {
            FilterType::Equal => {
                if compare.values.is_empty() {
                    return FilterOpResult::Unknown;
                }
                // value >= min && value <= max
                let val = &compare.values[0];
                let cmp_min = cmp_v2_with_literal(min, val, tp, is_unsigned);
                let cmp_max = cmp_v2_with_literal(max, val, tp, is_unsigned);
                let in_range = match (cmp_min, cmp_max) {
                    (Some(cm), Some(cx)) => {
                        // val >= min (i.e. min <= val) AND val <= max (i.e. max >= val)
                        cm <= Ordering::Equal && cx >= Ordering::Equal
                    }
                    _ => return FilterOpResult::Unknown,
                };
                if !in_range {
                    false
                } else if is_row_filter_support_type(tp)
                    || (is_str && is_binary_collation(col_info))
                {
                    // Refine with bloom filter: if bloom says value is absent, skip.
                    if let Some(bloom_data) = find_col_bloom(block, compare.col_id) {
                        let h = bloom_query_hash(val, tp, is_str);
                        !bloom_check_absent(bloom_data, h)
                    } else {
                        true
                    }
                } else {
                    true
                }
            }
            FilterType::NotEqual => {
                if compare.values.is_empty() {
                    return FilterOpResult::Unknown;
                }
                let val = &compare.values[0];
                let cmp_min = cmp_v2_with_literal(min, val, tp, is_unsigned);
                let cmp_max = cmp_v2_with_literal(max, val, tp, is_unsigned);
                match (cmp_min, cmp_max) {
                    (Some(cm), Some(cx)) => {
                        // Can prune only if min == max == val (entire block is that value)
                        !(cm == Ordering::Equal && cx == Ordering::Equal)
                    }
                    _ => return FilterOpResult::Unknown,
                }
            }
            FilterType::Less => {
                // Looking for rows where col < value.
                // Block has rows if min < value.
                if compare.values.is_empty() {
                    return FilterOpResult::Unknown;
                }
                let val = &compare.values[0];
                match cmp_v2_with_literal(min, val, tp, is_unsigned) {
                    Some(cmp) => cmp == Ordering::Less,
                    None => return FilterOpResult::Unknown,
                }
            }
            FilterType::LessEqual => {
                // Looking for rows where col <= value.
                // Block has rows if min <= value.
                if compare.values.is_empty() {
                    return FilterOpResult::Unknown;
                }
                let val = &compare.values[0];
                match cmp_v2_with_literal(min, val, tp, is_unsigned) {
                    Some(cmp) => cmp <= Ordering::Equal,
                    None => return FilterOpResult::Unknown,
                }
            }
            FilterType::Greater => {
                // Looking for rows where col > value.
                // Block has rows if max > value.
                if compare.values.is_empty() {
                    return FilterOpResult::Unknown;
                }
                let val = &compare.values[0];
                match cmp_v2_with_literal(max, val, tp, is_unsigned) {
                    Some(cmp) => cmp == Ordering::Greater,
                    None => return FilterOpResult::Unknown,
                }
            }
            FilterType::GreaterEqual => {
                // Looking for rows where col >= value.
                // Block has rows if max >= value.
                if compare.values.is_empty() {
                    return FilterOpResult::Unknown;
                }
                let val = &compare.values[0];
                match cmp_v2_with_literal(max, val, tp, is_unsigned) {
                    Some(cmp) => cmp >= Ordering::Equal,
                    None => return FilterOpResult::Unknown,
                }
            }
            FilterType::In => {
                // Collect values that pass min/max range check.
                let mut in_range_vals = Vec::new();
                for val in &compare.values {
                    let cmp_min = cmp_v2_with_literal(min, val, tp, is_unsigned);
                    let cmp_max = cmp_v2_with_literal(max, val, tp, is_unsigned);
                    match (cmp_min, cmp_max) {
                        (Some(cm), Some(cx)) => {
                            if cm <= Ordering::Equal && cx >= Ordering::Equal {
                                in_range_vals.push(val);
                            }
                        }
                        _ => return FilterOpResult::Unknown,
                    }
                }
                if in_range_vals.is_empty() {
                    false
                } else if is_row_filter_support_type(tp)
                    || (is_str && is_binary_collation(col_info))
                {
                    // Refine with bloom: if ALL in-range values are absent → skip.
                    if let Some(bloom_data) = find_col_bloom(block, compare.col_id) {
                        in_range_vals.iter().any(|val| {
                            let h = bloom_query_hash(val, tp, is_str);
                            !bloom_check_absent(bloom_data, h)
                        })
                    } else {
                        true
                    }
                } else {
                    true
                }
            }
            FilterType::NotIn => {
                // Can only prune if min == max and that value is in the list.
                if min == max {
                    // All rows have same value. Check if it's in the list.
                    let mut in_list = false;
                    for val in &compare.values {
                        if let Some(Ordering::Equal) =
                            cmp_v2_with_literal(min, val, tp, is_unsigned)
                        {
                            in_list = true;
                            break;
                        }
                    }
                    !in_list
                } else {
                    true // Can't prune; block might have non-list values.
                }
            }
            _ => return FilterOpResult::Unknown,
        };

        if result {
            FilterOpResult::Some
        } else {
            FilterOpResult::None
        }
    }
}

#[cfg(test)]
mod tests {
    use tidb_query_datatype::{
        codec::{
            row::v2::encoder_for_test::{Column, RowEncoder},
            table as table_codec,
        },
        expr::EvalContext,
    };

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
            fm_sketches_offset: 70,
            fm_sketches_length: 50,
            column_stats_offset: 120,
            column_stats_length: 60,
            deleted_fm_sketches_offset: 180,
            deleted_fm_sketches_length: 70,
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
        assert_eq!(parsed.fm_sketches_offset, 70);
        assert_eq!(parsed.fm_sketches_length, 50);
        assert_eq!(parsed.column_stats_offset, 120);
        assert_eq!(parsed.column_stats_length, 60);
        assert_eq!(parsed.deleted_fm_sketches_offset, 180);
        assert_eq!(parsed.deleted_fm_sketches_length, 70);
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
        assert_eq!(parsed.sample_denominator(), 1);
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
        let dummy_value = make_v2_row(vec![(1, 0)]);

        // Feed some record entries.
        for i in 0..100 {
            let key = make_record_key(1, i);
            builder.observe_entry(&key, &dummy_value, (i * 10) as u64, false);
        }

        // Feed some index entries.
        for i in 0..50 {
            let mut key = make_index_key(1, 3);
            key.extend_from_slice(&(i as u64).to_be_bytes());
            builder.observe_entry(&key, &dummy_value, (i * 5) as u64, false);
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
        let mut builder = StatsFileBuilder::new(100);
        let data = builder.finish();
        let file = StatsFile::open(&data).unwrap();
        assert_eq!(file.samples().len(), 0);
        assert!(file.counters().table_counters.is_empty());
        assert!(file.counters().index_counters.is_empty());
        assert_eq!(file.block_count(), 0);
    }

    #[test]
    fn test_bad_magic() {
        let mut builder = StatsFileBuilder::new(100);
        let mut data = builder.finish();
        // Corrupt magic (last 4 bytes of footer).
        let len = data.len();
        data[len - 1] = 0xFF;
        assert!(StatsFile::open(&data).is_err());
    }

    #[test]
    fn test_bad_checksum() {
        let mut builder = StatsFileBuilder::new(100);
        let mut data = builder.finish();
        // Corrupt a data byte (before footer).
        if data.len() > FOOTER_SIZE + 1 {
            data[0] ^= 0xFF;
        }
        assert!(StatsFile::open(&data).is_err());
    }

    /// Helper: encode a v2 row with the given integer columns.
    fn make_v2_row(cols: Vec<(i64, i64)>) -> Vec<u8> {
        let columns: Vec<Column> = cols
            .into_iter()
            .map(|(id, val)| Column::new(id, val))
            .collect();
        let mut buf = vec![];
        buf.write_row(&mut EvalContext::default(), columns).unwrap();
        buf
    }

    #[test]
    fn test_extract_columns_v2() {
        let row = make_v2_row(vec![(1, 10), (3, 30), (5, 50)]);
        let cols = extract_columns(&row);
        assert_eq!(cols.len(), 3);
        // Column IDs should be 1, 3, 5.
        let ids: Vec<i64> = cols.iter().map(|(id, _)| *id).collect();
        assert_eq!(ids, vec![1, 3, 5]);
        // Each column should have non-empty bytes.
        for (_, bytes) in &cols {
            assert!(!bytes.is_empty());
        }
    }

    #[test]
    fn test_extract_columns_non_v2() {
        // Empty value.
        assert!(extract_columns(&[]).is_empty());
        // Non-v2 value (first byte != 128).
        assert!(extract_columns(&[0, 1, 2, 3]).is_empty());
    }

    #[test]
    fn test_block_stats_single_block() {
        let mut collector = BlockStatsCollector::new();
        let key = make_record_key(1, 1);

        // Row 1: col1=10, col2=50
        let row1 = make_v2_row(vec![(1, 10), (2, 50)]);
        collector.observe_entry(&key, &row1);

        // Row 2: col1=5, col2=100
        let row2 = make_v2_row(vec![(1, 5), (2, 100)]);
        collector.observe_entry(&key, &row2);

        // Row 3: col1=20, col2=30
        let row3 = make_v2_row(vec![(1, 20), (2, 30)]);
        collector.observe_entry(&key, &row3);

        collector.finish_block();
        assert_eq!(collector.block_count(), 1);

        let blocks = collector.completed_blocks();
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0].columns.len(), 2);

        // Columns should be sorted by col_id.
        assert_eq!(blocks[0].columns[0].col_id, 1);
        assert_eq!(blocks[0].columns[1].col_id, 2);

        // For col 1: min should be bytes of value 5, max should be bytes of value 20.
        // The actual bytes are v2-encoded integers, so we verify via byte ordering.
        let col1 = &blocks[0].columns[0];
        assert!(col1.min <= col1.max);

        let col2 = &blocks[0].columns[1];
        assert!(col2.min <= col2.max);
    }

    #[test]
    fn test_block_stats_multiple_blocks() {
        let mut collector = BlockStatsCollector::new();
        let key = make_record_key(1, 1);

        // Block 1: values 10, 20
        let row1 = make_v2_row(vec![(1, 10)]);
        collector.observe_entry(&key, &row1);
        let row2 = make_v2_row(vec![(1, 20)]);
        collector.observe_entry(&key, &row2);
        collector.finish_block();

        // Block 2: values 100, 200
        let row3 = make_v2_row(vec![(1, 100)]);
        collector.observe_entry(&key, &row3);
        let row4 = make_v2_row(vec![(1, 200)]);
        collector.observe_entry(&key, &row4);
        collector.finish_block();

        assert_eq!(collector.block_count(), 2);

        let blocks = collector.completed_blocks();
        // Each block should have independent min/max.
        assert_eq!(blocks[0].columns.len(), 1);
        assert_eq!(blocks[1].columns.len(), 1);
        // Block 1 max < Block 2 min (byte comparison of small v2 integers).
        assert!(blocks[0].columns[0].max < blocks[1].columns[0].min);
    }

    #[test]
    fn test_block_stats_round_trip() {
        let mut collector = BlockStatsCollector::new();
        let key = make_record_key(1, 1);

        let row = make_v2_row(vec![(1, 42), (3, 99)]);
        collector.observe_entry(&key, &row);
        collector.finish_block();

        let data = collector.serialize();
        let parsed = BlockStatsCollector::deserialize(&data).unwrap();
        assert_eq!(parsed.block_count(), 1);
        let blocks = parsed.completed_blocks();
        assert_eq!(blocks[0].columns.len(), 2);
        assert_eq!(blocks[0].columns[0].col_id, 1);
        assert_eq!(blocks[0].columns[1].col_id, 3);
        // Min == max since only one entry.
        assert_eq!(blocks[0].columns[0].min, blocks[0].columns[0].max);
        assert_eq!(blocks[0].columns[1].min, blocks[0].columns[1].max);
    }

    #[test]
    fn test_block_stats_non_record_keys_ignored() {
        let mut collector = BlockStatsCollector::new();

        // Index key should be ignored.
        let index_key = make_index_key(1, 5);
        let row = make_v2_row(vec![(1, 42)]);
        collector.observe_entry(&index_key, &row);
        collector.finish_block();

        let blocks = collector.completed_blocks();
        assert_eq!(blocks.len(), 1);
        // No columns collected since key was an index key.
        assert!(blocks[0].columns.is_empty());
    }

    #[test]
    fn test_stats_file_with_block_stats() {
        let mut builder = StatsFileBuilder::new(1);
        let key = make_record_key(1, 1);

        // Feed entries with v2 row values.
        let row1 = make_v2_row(vec![(1, 10), (2, 50)]);
        builder.observe_entry(&key, &row1, 100, false);
        let row2 = make_v2_row(vec![(1, 20), (2, 30)]);
        builder.observe_entry(&key, &row2, 200, false);
        builder.finish_block();

        let data = builder.finish();
        let file = StatsFile::open(&data).unwrap();

        assert_eq!(file.block_count(), 1);
        let blocks = file.block_stats();
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0].columns.len(), 2);
        assert_eq!(blocks[0].columns[0].col_id, 1);
        assert_eq!(blocks[0].columns[1].col_id, 2);
    }

    #[test]
    fn test_stats_file_with_sample_values() {
        let mut builder = StatsFileBuilder::new(1); // 100% sampling

        // Feed entries with v2 row values.
        let key1 = make_record_key(1, 1);
        let row1 = make_v2_row(vec![(1, 10), (2, 50)]);
        builder.observe_entry(&key1, &row1, 100, false);

        let key2 = make_record_key(1, 2);
        let row2 = make_v2_row(vec![(1, 20), (2, 30)]);
        builder.observe_entry(&key2, &row2, 200, false);

        builder.finish_block();
        let data = builder.finish();
        let file = StatsFile::open(&data).unwrap();

        // Samples store keys only (no value_bytes).
        assert_eq!(file.samples().len(), 2);
        assert_eq!(file.samples()[0].key, key1);
        assert_eq!(file.samples()[0].commit_ts, 100);
        assert_eq!(file.samples()[1].key, key2);
        assert_eq!(file.samples()[1].commit_ts, 200);
        assert_eq!(file.sample_denominator(), 1);
    }

    // -----------------------------------------------------------------------
    // RowBlockFilter tests
    // -----------------------------------------------------------------------

    use tidb_query_datatype::{FieldTypeFlag, FieldTypeTp};

    use crate::table::columnar::filter::{CompareOperator, FilterOperator, FilterType};

    fn make_column_info(col_id: i64, tp: FieldTypeTp, unsigned: bool) -> tipb::ColumnInfo {
        let mut ci = tipb::ColumnInfo::default();
        ci.set_column_id(col_id);
        ci.set_tp(tp as i32);
        if unsigned {
            ci.set_flag(FieldTypeFlag::UNSIGNED.bits() as u32 as i32);
        }
        ci
    }

    /// Build BlockStats from known (col_id, min, max) triples with i64 values
    /// stored as variable-length v2 LE bytes.
    fn make_block_stats_signed(cols: &[(i64, i64, i64)]) -> BlockStats {
        let mut columns = Vec::new();
        for &(col_id, min_val, max_val) in cols {
            // v2 encoding: use smallest byte width that fits.
            let min = encode_v2_signed(min_val);
            let max = encode_v2_signed(max_val);
            columns.push(ColumnMinMax {
                col_id,
                min,
                max,
                ..Default::default()
            });
        }
        BlockStats { columns }
    }

    fn encode_v2_signed(val: i64) -> Vec<u8> {
        if val >= i8::MIN as i64 && val <= i8::MAX as i64 {
            vec![val as i8 as u8]
        } else if val >= i16::MIN as i64 && val <= i16::MAX as i64 {
            (val as i16).to_le_bytes().to_vec()
        } else if val >= i32::MIN as i64 && val <= i32::MAX as i64 {
            (val as i32).to_le_bytes().to_vec()
        } else {
            val.to_le_bytes().to_vec()
        }
    }

    fn encode_v2_unsigned(val: u64) -> Vec<u8> {
        if val <= u8::MAX as u64 {
            vec![val as u8]
        } else if val <= u16::MAX as u64 {
            (val as u16).to_le_bytes().to_vec()
        } else if val <= u32::MAX as u64 {
            (val as u32).to_le_bytes().to_vec()
        } else {
            val.to_le_bytes().to_vec()
        }
    }

    fn make_literal_signed(val: i64) -> Vec<u8> {
        val.to_le_bytes().to_vec()
    }

    fn make_literal_unsigned(val: u64) -> Vec<u8> {
        val.to_le_bytes().to_vec()
    }

    // -- Decode tests --

    #[test]
    fn test_decode_v2_signed() {
        // 1-byte
        assert_eq!(super::decode_v2_signed(&[42]), Some(42));
        assert_eq!(super::decode_v2_signed(&[0xFE]), Some(-2));
        // 2-byte
        assert_eq!(super::decode_v2_signed(&300i16.to_le_bytes()), Some(300));
        assert_eq!(
            super::decode_v2_signed(&(-300i16).to_le_bytes()),
            Some(-300)
        );
        // 4-byte
        assert_eq!(
            super::decode_v2_signed(&100_000i32.to_le_bytes()),
            Some(100_000)
        );
        // 8-byte
        assert_eq!(
            super::decode_v2_signed(&i64::MAX.to_le_bytes()),
            Some(i64::MAX)
        );
        // Invalid size
        assert_eq!(super::decode_v2_signed(&[1, 2, 3]), None);
    }

    #[test]
    fn test_decode_v2_unsigned() {
        assert_eq!(super::decode_v2_unsigned(&[200]), Some(200));
        assert_eq!(
            super::decode_v2_unsigned(&60000u16.to_le_bytes()),
            Some(60000)
        );
        assert_eq!(
            super::decode_v2_unsigned(&100_000u32.to_le_bytes()),
            Some(100_000)
        );
        assert_eq!(
            super::decode_v2_unsigned(&u64::MAX.to_le_bytes()),
            Some(u64::MAX)
        );
        assert_eq!(super::decode_v2_unsigned(&[1, 2, 3]), None);
    }

    // -- Filter comparison tests --

    #[test]
    fn test_row_block_filter_equal() {
        // Block 0: col1 min=10, max=20
        let blocks = vec![make_block_stats_signed(&[(1, 10, 20)])];
        let columns = vec![make_column_info(1, FieldTypeTp::LongLong, false)];

        // Equal 15: within range → should NOT skip
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_signed(15)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(!rbf.should_skip_block(0));

        // Equal 5: below range → should skip
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_signed(5)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(rbf.should_skip_block(0));

        // Equal 25: above range → should skip
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_signed(25)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(rbf.should_skip_block(0));

        // Equal 10: on min boundary → should NOT skip
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_signed(10)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(!rbf.should_skip_block(0));
    }

    #[test]
    fn test_row_block_filter_range() {
        // Block: col1 min=100, max=200
        let blocks = vec![make_block_stats_signed(&[(1, 100, 200)])];
        let columns = vec![make_column_info(1, FieldTypeTp::LongLong, false)];

        // Less (col < 50): need min < 50 → 100 < 50 is false → skip
        let filter = FilterOperator::new_compare(
            FilterType::Less,
            CompareOperator::new(1, vec![make_literal_signed(50)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(rbf.should_skip_block(0));

        // Less (col < 150): need min < 150 → 100 < 150 is true → keep
        let filter = FilterOperator::new_compare(
            FilterType::Less,
            CompareOperator::new(1, vec![make_literal_signed(150)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(!rbf.should_skip_block(0));

        // Greater (col > 250): need max > 250 → 200 > 250 is false → skip
        let filter = FilterOperator::new_compare(
            FilterType::Greater,
            CompareOperator::new(1, vec![make_literal_signed(250)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(rbf.should_skip_block(0));

        // Greater (col > 150): need max > 150 → 200 > 150 is true → keep
        let filter = FilterOperator::new_compare(
            FilterType::Greater,
            CompareOperator::new(1, vec![make_literal_signed(150)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(!rbf.should_skip_block(0));

        // LessEqual (col <= 100): need min <= 100 → true → keep
        let filter = FilterOperator::new_compare(
            FilterType::LessEqual,
            CompareOperator::new(1, vec![make_literal_signed(100)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(!rbf.should_skip_block(0));

        // GreaterEqual (col >= 200): need max >= 200 → true → keep
        let filter = FilterOperator::new_compare(
            FilterType::GreaterEqual,
            CompareOperator::new(1, vec![make_literal_signed(200)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(!rbf.should_skip_block(0));

        // GreaterEqual (col >= 201): need max >= 201 → 200 >= 201 is false → skip
        let filter = FilterOperator::new_compare(
            FilterType::GreaterEqual,
            CompareOperator::new(1, vec![make_literal_signed(201)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(rbf.should_skip_block(0));
    }

    #[test]
    fn test_row_block_filter_and_or() {
        // Block: col1 min=10, max=20
        let blocks = vec![make_block_stats_signed(&[(1, 10, 20)])];
        let columns = vec![make_column_info(1, FieldTypeTp::LongLong, false)];

        // AND(col1 > 5, col1 < 15) → both should pass → keep
        let child1 = FilterOperator::new_compare(
            FilterType::Greater,
            CompareOperator::new(1, vec![make_literal_signed(5)]),
        );
        let child2 = FilterOperator::new_compare(
            FilterType::Less,
            CompareOperator::new(1, vec![make_literal_signed(15)]),
        );
        let and_filter = FilterOperator::new(FilterType::And, vec![child1, child2]);
        let rbf = super::RowBlockFilter::new(&blocks, &[], &and_filter, &columns);
        assert!(!rbf.should_skip_block(0));

        // AND(col1 > 25, col1 < 30) → first child fails → skip
        let child1 = FilterOperator::new_compare(
            FilterType::Greater,
            CompareOperator::new(1, vec![make_literal_signed(25)]),
        );
        let child2 = FilterOperator::new_compare(
            FilterType::Less,
            CompareOperator::new(1, vec![make_literal_signed(30)]),
        );
        let and_filter = FilterOperator::new(FilterType::And, vec![child1, child2]);
        let rbf = super::RowBlockFilter::new(&blocks, &[], &and_filter, &columns);
        assert!(rbf.should_skip_block(0));

        // OR(col1 = 5, col1 = 15) → second child passes → keep
        let child1 = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_signed(5)]),
        );
        let child2 = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_signed(15)]),
        );
        let or_filter = FilterOperator::new(FilterType::Or, vec![child1, child2]);
        let rbf = super::RowBlockFilter::new(&blocks, &[], &or_filter, &columns);
        assert!(!rbf.should_skip_block(0));

        // OR(col1 = 5, col1 = 25) → both fail → skip
        let child1 = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_signed(5)]),
        );
        let child2 = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_signed(25)]),
        );
        let or_filter = FilterOperator::new(FilterType::Or, vec![child1, child2]);
        let rbf = super::RowBlockFilter::new(&blocks, &[], &or_filter, &columns);
        assert!(rbf.should_skip_block(0));
    }

    #[test]
    fn test_row_block_filter_no_column() {
        // Block has col1 stats, but filter queries col2.
        // col2 absent = all NULL → comparisons skip (NULL op X = NULL = false).
        let blocks = vec![make_block_stats_signed(&[(1, 10, 20)])];
        let columns = vec![make_column_info(2, FieldTypeTp::LongLong, false)];

        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(2, vec![make_literal_signed(15)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        // col2 is not in block stats → all null → None → skip
        assert!(rbf.should_skip_block(0));
    }

    #[test]
    fn test_row_block_filter_unsupported_type() {
        // Decimal type is unsupported → Unknown (no skip)
        let blocks = vec![make_block_stats_signed(&[(1, 10, 20)])];
        let columns = vec![make_column_info(1, FieldTypeTp::NewDecimal, false)];

        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_signed(15)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(!rbf.should_skip_block(0));
    }

    #[test]
    fn test_row_block_filter_unsigned() {
        // Unsigned column with min=100, max=200
        let blocks = vec![BlockStats {
            columns: vec![ColumnMinMax {
                col_id: 1,
                min: encode_v2_unsigned(100),
                max: encode_v2_unsigned(200),
                ..Default::default()
            }],
        }];
        let columns = vec![make_column_info(1, FieldTypeTp::LongLong, true)];

        // Equal 150 → within range → keep
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_unsigned(150)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(!rbf.should_skip_block(0));

        // Equal 50 → below range → skip
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_unsigned(50)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(rbf.should_skip_block(0));
    }

    #[test]
    fn test_row_block_filter_multiple_blocks() {
        // Block 0: col1=[10, 20], Block 1: col1=[100, 200]
        let blocks = vec![
            make_block_stats_signed(&[(1, 10, 20)]),
            make_block_stats_signed(&[(1, 100, 200)]),
        ];
        let columns = vec![make_column_info(1, FieldTypeTp::LongLong, false)];

        // Equal 15 → block0 keep, block1 skip
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_signed(15)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(!rbf.should_skip_block(0));
        assert!(rbf.should_skip_block(1));

        // Equal 150 → block0 skip, block1 keep
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_signed(150)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(rbf.should_skip_block(0));
        assert!(!rbf.should_skip_block(1));
    }

    #[test]
    fn test_row_block_filter_in_not_in() {
        // Block: col1=[10, 20]
        let blocks = vec![make_block_stats_signed(&[(1, 10, 20)])];
        let columns = vec![make_column_info(1, FieldTypeTp::LongLong, false)];

        // IN(5, 15) → 15 is in [10, 20] → keep
        let filter = FilterOperator::new_compare(
            FilterType::In,
            CompareOperator::new(1, vec![make_literal_signed(5), make_literal_signed(15)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(!rbf.should_skip_block(0));

        // IN(5, 8) → neither is in [10, 20] → skip
        let filter = FilterOperator::new_compare(
            FilterType::In,
            CompareOperator::new(1, vec![make_literal_signed(5), make_literal_signed(8)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(rbf.should_skip_block(0));
    }

    #[test]
    fn test_row_block_filter_out_of_range_block_idx() {
        let blocks = vec![make_block_stats_signed(&[(1, 10, 20)])];
        let columns = vec![make_column_info(1, FieldTypeTp::LongLong, false)];

        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_signed(5)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        // Out of range block index → should NOT skip (safe fallback)
        assert!(!rbf.should_skip_block(999));
    }

    #[test]
    fn test_row_block_filter_empty_filter() {
        // Default (unsupported) filter → Unknown → don't skip
        let blocks = vec![make_block_stats_signed(&[(1, 10, 20)])];
        let columns = vec![make_column_info(1, FieldTypeTp::LongLong, false)];

        let filter = FilterOperator::default();
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(!rbf.should_skip_block(0));
    }

    // -----------------------------------------------------------------------
    // Float/Double block filter tests
    // -----------------------------------------------------------------------

    fn make_column_info_with_collation(
        col_id: i64,
        tp: FieldTypeTp,
        unsigned: bool,
        collation_id: i32,
    ) -> tipb::ColumnInfo {
        let mut ci = make_column_info(col_id, tp, unsigned);
        ci.set_collation(collation_id);
        ci
    }

    fn make_block_stats_float(cols: &[(i64, f64, f64)]) -> BlockStats {
        let columns = cols
            .iter()
            .map(|&(col_id, min_val, max_val)| ColumnMinMax {
                col_id,
                min: min_val.to_le_bytes().to_vec(),
                max: max_val.to_le_bytes().to_vec(),
                ..Default::default()
            })
            .collect();
        BlockStats { columns }
    }

    fn make_literal_f64(val: f64) -> Vec<u8> {
        val.to_le_bytes().to_vec()
    }

    fn make_block_stats_bytes(cols: &[(i64, &[u8], &[u8])]) -> BlockStats {
        let columns = cols
            .iter()
            .map(|&(col_id, min_val, max_val)| ColumnMinMax {
                col_id,
                min: min_val.to_vec(),
                max: max_val.to_vec(),
                ..Default::default()
            })
            .collect();
        BlockStats { columns }
    }

    #[test]
    fn test_row_block_filter_float() {
        // Block: col1 min=1.5, max=3.5 (Double)
        let blocks = vec![make_block_stats_float(&[(1, 1.5, 3.5)])];
        let columns = vec![make_column_info(1, FieldTypeTp::Double, false)];

        // Equal 2.0: within range → keep
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_f64(2.0)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(!rbf.should_skip_block(0));

        // Equal 0.5: below range → skip
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_f64(0.5)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(rbf.should_skip_block(0));

        // Equal 5.0: above range → skip
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_f64(5.0)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(rbf.should_skip_block(0));

        // Less (col < 1.0): need min < 1.0 → 1.5 < 1.0 false → skip
        let filter = FilterOperator::new_compare(
            FilterType::Less,
            CompareOperator::new(1, vec![make_literal_f64(1.0)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(rbf.should_skip_block(0));

        // Greater (col > 2.0): need max > 2.0 → 3.5 > 2.0 true → keep
        let filter = FilterOperator::new_compare(
            FilterType::Greater,
            CompareOperator::new(1, vec![make_literal_f64(2.0)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(!rbf.should_skip_block(0));

        // Float type (4-byte block stats)
        let blocks_f32 = vec![BlockStats {
            columns: vec![ColumnMinMax {
                col_id: 1,
                min: (1.5f32).to_le_bytes().to_vec(),
                max: (3.5f32).to_le_bytes().to_vec(),
                ..Default::default()
            }],
        }];
        let columns_f32 = vec![make_column_info(1, FieldTypeTp::Float, false)];
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_f64(2.0)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks_f32, &[], &filter, &columns_f32);
        assert!(!rbf.should_skip_block(0));
    }

    #[test]
    fn test_row_block_filter_float_mixed_sign() {
        // Block stats were collected with unsigned byte ordering, so for floats
        // with mixed signs the decoded min > max → should return Unknown (no skip).
        // Negative floats have a different bit pattern that unsigned ordering gets
        // wrong.
        let blocks = vec![make_block_stats_float(&[(1, -2.0, 3.0)])];
        let columns = vec![make_column_info(1, FieldTypeTp::Double, false)];

        // The unsigned byte comparator would place the negative float "above"
        // the positive float, so decoded min > max. Validation catches this.
        // However, -2.0 < 3.0 is actually valid in f64 ordering, so this block
        // will pass validation if the stats happened to be collected correctly.
        // The real issue is when unsigned byte comparison reorders them:
        // f64 -2.0 bytes > f64 3.0 bytes in unsigned ordering, so the collector
        // would have stored min=3.0, max=-2.0 → decoded min(3.0) > max(-2.0) → Unknown.
        let blocks_wrong = vec![make_block_stats_float(&[(1, 3.0, -2.0)])];
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_f64(1.0)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks_wrong, &[], &filter, &columns);
        // min(3.0) > max(-2.0) → validation fails → Unknown → don't skip
        assert!(!rbf.should_skip_block(0));

        // Correct ordering block (-2.0, 3.0) should work fine
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_f64(1.0)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(!rbf.should_skip_block(0));
    }

    // -----------------------------------------------------------------------
    // Binary-collation string block filter tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_row_block_filter_binary_string() {
        use tidb_query_datatype::Collation;

        // Block: col1 min=b"apple", max=b"mango"
        let blocks = vec![make_block_stats_bytes(&[(1, b"apple", b"mango")])];
        let columns = vec![make_column_info_with_collation(
            1,
            FieldTypeTp::VarChar,
            false,
            Collation::Utf8Mb4Bin as i32,
        )];

        // Equal "cherry": within byte range → keep
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![b"cherry".to_vec()]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(!rbf.should_skip_block(0));

        // Equal "aaa": below min → skip
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![b"aaa".to_vec()]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(rbf.should_skip_block(0));

        // Equal "zzz": above max → skip
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![b"zzz".to_vec()]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(rbf.should_skip_block(0));

        // Less (col < "aaa"): need min < "aaa" → "apple" < "aaa" false → skip
        let filter = FilterOperator::new_compare(
            FilterType::Less,
            CompareOperator::new(1, vec![b"aaa".to_vec()]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(rbf.should_skip_block(0));

        // Greater (col > "banana"): need max > "banana" → "mango" > "banana" true →
        // keep
        let filter = FilterOperator::new_compare(
            FilterType::Greater,
            CompareOperator::new(1, vec![b"banana".to_vec()]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(!rbf.should_skip_block(0));

        // Also works with Blob type + Binary collation
        let blocks_blob = vec![make_block_stats_bytes(&[(2, b"\x00\x01", b"\x00\xff")])];
        let columns_blob = vec![make_column_info_with_collation(
            2,
            FieldTypeTp::Blob,
            false,
            Collation::Binary as i32,
        )];
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(2, vec![b"\x00\x80".to_vec()]),
        );
        let rbf = super::RowBlockFilter::new(&blocks_blob, &[], &filter, &columns_blob);
        assert!(!rbf.should_skip_block(0));
    }

    #[test]
    fn test_row_block_filter_string_non_binary_collation() {
        use tidb_query_datatype::Collation;

        // Non-binary collation (case-insensitive) → byte ordering doesn't match
        // semantic ordering → should return Unknown (no skip).
        let blocks = vec![make_block_stats_bytes(&[(1, b"apple", b"mango")])];
        let columns = vec![make_column_info_with_collation(
            1,
            FieldTypeTp::VarChar,
            false,
            Collation::Utf8Mb4GeneralCi as i32,
        )];

        // Even though "cherry" is in byte range, non-binary collation → Unknown
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![b"cherry".to_vec()]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(!rbf.should_skip_block(0));

        // Below range with non-binary collation → still Unknown (no skip)
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![b"aaa".to_vec()]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(!rbf.should_skip_block(0)); // Unknown, not skip
    }

    // -----------------------------------------------------------------------
    // FmSketch tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_fm_sketch_basic() {
        let mut sketch = FmSketch::new(1024);
        let n = 10_000;
        for i in 0..n {
            sketch.insert(format!("value_{}", i).as_bytes());
        }
        let ndv = sketch.ndv();
        // Allow 30% tolerance for probabilistic estimate.
        assert!(
            ndv > (n as u64 * 7 / 10) && ndv < (n as u64 * 13 / 10),
            "ndv {} not within 30% of {}",
            ndv,
            n
        );
    }

    #[test]
    fn test_fm_sketch_merge() {
        // Build two sketches from disjoint value sets.
        let mut sketch_a = FmSketch::new(1024);
        let mut sketch_b = FmSketch::new(1024);
        for i in 0..5_000 {
            sketch_a.insert(format!("a_{}", i).as_bytes());
        }
        for i in 0..5_000 {
            sketch_b.insert(format!("b_{}", i).as_bytes());
        }
        sketch_a.merge(&sketch_b);
        let ndv = sketch_a.ndv();
        // Expect ~10,000 distinct values.
        assert!(
            ndv > 7_000 && ndv < 13_000,
            "merged ndv {} not near 10000",
            ndv
        );
    }

    #[test]
    fn test_fm_sketch_merge_overlapping() {
        // Build two sketches with overlapping values.
        let mut sketch_a = FmSketch::new(1024);
        let mut sketch_b = FmSketch::new(1024);
        for i in 0..5_000 {
            sketch_a.insert(format!("val_{}", i).as_bytes());
        }
        // Overlap: 0..3000 shared, 5000..7000 unique to B.
        for i in 0..3_000 {
            sketch_b.insert(format!("val_{}", i).as_bytes());
        }
        for i in 5_000..7_000 {
            sketch_b.insert(format!("val_{}", i).as_bytes());
        }
        // Total distinct = 7000 (0..5000 + 5000..7000).
        sketch_a.merge(&sketch_b);
        let ndv = sketch_a.ndv();
        assert!(
            ndv > 4_900 && ndv < 9_100,
            "merged overlapping ndv {} not near 7000",
            ndv
        );
    }

    #[test]
    fn test_fm_sketch_serialization() {
        let mut sketch = FmSketch::new(256);
        for i in 0..1_000 {
            sketch.insert(format!("key_{}", i).as_bytes());
        }
        let data = sketch.serialize();
        let restored = FmSketch::deserialize(&data).unwrap();
        assert_eq!(restored.mask(), sketch.mask());
        assert_eq!(restored.hash_set().len(), sketch.hash_set().len());
        assert_eq!(restored.ndv(), sketch.ndv());
        // Verify hash sets contain the same values.
        for hash in sketch.hash_set() {
            assert!(restored.hash_set().contains(hash));
        }
    }

    #[test]
    fn test_fm_sketch_collector() {
        let mut collector = FmSketchCollector::new(1024);
        let n = 500;
        for i in 0..n {
            let key = make_record_key(1, i);
            let row = make_v2_row(vec![(1, i), (2, i % 10)]);
            collector.observe_entry(&key, &row);
        }
        let sketches = collector.sketches();
        // Should have sketches for col 1 and col 2 under table_id=1.
        assert!(sketches.contains_key(&(1, 1)));
        assert!(sketches.contains_key(&(1, 2)));
        // Col 1 has 500 distinct values.
        let ndv1 = sketches[&(1, 1)].ndv();
        assert!(ndv1 > 350 && ndv1 < 650, "col1 ndv {} not near 500", ndv1);
        // Col 2 has 10 distinct values.
        let ndv2 = sketches[&(1, 2)].ndv();
        assert!(ndv2 >= 8 && ndv2 <= 15, "col2 ndv {} not near 10", ndv2);
    }

    #[test]
    fn test_fm_sketch_collector_pk_handle() {
        let mut collector = FmSketchCollector::new(1024);
        let n = 500;
        for i in 0..n {
            let key = make_record_key(1, i);
            let row = make_v2_row(vec![(1, i)]);
            collector.observe_entry(&key, &row);
        }
        let sketches = collector.sketches();
        // Should have a sketch for the PK handle sentinel under table_id=1.
        assert!(
            sketches.contains_key(&(1, HANDLE_COL_ID_SENTINEL)),
            "missing PK handle sketch"
        );
        let handle_ndv = sketches[&(1, HANDLE_COL_ID_SENTINEL)].ndv();
        assert!(
            handle_ndv > 350 && handle_ndv < 650,
            "handle ndv {} not near 500",
            handle_ndv
        );
    }

    #[test]
    fn test_fm_sketch_collector_multi_table_isolation() {
        let mut collector = FmSketchCollector::new(1024);
        // Table 10: 200 rows with handles 0..200.
        for i in 0..200i64 {
            let key = make_record_key(10, i);
            let row = make_v2_row(vec![(1, i)]);
            collector.observe_entry(&key, &row);
        }
        // Table 20: 50 rows with handles 0..50.
        for i in 0..50i64 {
            let key = make_record_key(20, i);
            let row = make_v2_row(vec![(1, i)]);
            collector.observe_entry(&key, &row);
        }
        let sketches = collector.sketches();
        // Handle NDV for each table should be isolated.
        let ndv10 = sketches[&(10, HANDLE_COL_ID_SENTINEL)].ndv();
        let ndv20 = sketches[&(20, HANDLE_COL_ID_SENTINEL)].ndv();
        assert!(
            ndv10 > 140 && ndv10 < 260,
            "table 10 handle ndv {} not near 200",
            ndv10
        );
        assert!(
            ndv20 > 35 && ndv20 < 70,
            "table 20 handle ndv {} not near 50",
            ndv20
        );
        // Column sketches should also be isolated.
        let col_ndv10 = sketches[&(10, 1)].ndv();
        let col_ndv20 = sketches[&(20, 1)].ndv();
        assert!(
            col_ndv10 > 140 && col_ndv10 < 260,
            "table 10 col1 ndv {} not near 200",
            col_ndv10
        );
        assert!(
            col_ndv20 > 35 && col_ndv20 < 70,
            "table 20 col1 ndv {} not near 50",
            col_ndv20
        );
    }

    #[test]
    fn test_column_stats_collector_pk_handle() {
        let mut collector = ColumnStatsCollector::new();
        // 3 rows for table_id=5.
        for i in 1..=3 {
            let key = make_record_key(5, i);
            let row = make_v2_row(vec![(1, i)]);
            collector.observe_entry(&key, &row);
        }
        let stats = collector.stats();
        // PK handle should be tracked under (table_id=5, sentinel=0).
        let pk = stats
            .get(&(5, HANDLE_COL_ID_SENTINEL))
            .expect("missing PK handle stats");
        assert_eq!(pk.non_null_count, 3);
        assert_eq!(pk.null_count, 0);
        assert_eq!(pk.total_size, 24); // 3 × 8 bytes
    }

    #[test]
    fn test_stats_file_v2_round_trip() {
        let mut builder = StatsFileBuilder::new(1);
        let n = 200;
        for i in 0..n {
            let key = make_record_key(1, i);
            let row = make_v2_row(vec![(1, i), (3, i % 5)]);
            builder.observe_entry(&key, &row, (i * 10) as u64, false);
        }
        builder.finish_block();

        let data = builder.finish();
        let file = StatsFile::open(&data).unwrap();

        // Verify existing sections still work.
        assert_eq!(file.samples().len(), n as usize);
        assert_eq!(file.counters().table_counters[&1].row_count, n as u64);
        assert_eq!(file.block_count(), 1);

        // Verify fm_sketches (keyed by (table_id, col_id), table_id=1).
        let sketches = file.fm_sketches();
        assert!(sketches.contains_key(&(1, 1)));
        assert!(sketches.contains_key(&(1, 3)));
        let ndv1 = sketches[&(1, 1)].ndv();
        assert!(ndv1 > 140 && ndv1 < 260, "col1 ndv {} not near 200", ndv1);
        let ndv3 = sketches[&(1, 3)].ndv();
        assert!(ndv3 >= 4 && ndv3 <= 8, "col3 ndv {} not near 5", ndv3);
    }

    #[test]
    fn test_fm_sketch_into_tipb_proto() {
        let mut sketch = FmSketch::new(1024);
        for i in 0..100u64 {
            sketch.insert(&i.to_le_bytes());
        }
        let mask = sketch.mask();
        let hash_count = sketch.hash_set().len();
        let proto = sketch.into_tipb_proto();
        assert_eq!(proto.get_mask(), mask);
        assert_eq!(proto.get_hashset().len(), hash_count);
        assert!(proto.get_hashset().len() > 0);
    }

    // -----------------------------------------------------------------------
    // ColumnStatsCollector tests
    // -----------------------------------------------------------------------

    /// Helper: encode a v2 row with some columns set to null.
    /// `non_nulls` are (col_id, value) pairs, `null_col_ids` are columns set to
    /// NULL.
    fn make_v2_row_with_nulls(non_nulls: Vec<(i64, i64)>, null_col_ids: Vec<i64>) -> Vec<u8> {
        let mut columns: Vec<Column> = non_nulls
            .into_iter()
            .map(|(id, val)| Column::new(id, val))
            .collect();
        for col_id in null_col_ids {
            columns.push(Column::new(col_id, Option::<i64>::None));
        }
        let mut buf = vec![];
        buf.write_row(&mut EvalContext::default(), columns).unwrap();
        buf
    }

    #[test]
    fn test_column_stats_collector_basic() {
        let mut collector = ColumnStatsCollector::new();
        let key = make_record_key(1, 1); // table_id=1

        // Row with col1=10, col2=20 (both non-null).
        let row = make_v2_row(vec![(1, 10), (2, 20)]);
        collector.observe_entry(&key, &row);

        let stats = collector.stats();
        // Both columns should have non_null_count=1, null_count=0, total_size > 0.
        assert!(stats.contains_key(&(1, 1)));
        assert!(stats.contains_key(&(1, 2)));
        assert_eq!(stats[&(1, 1)].null_count, 0);
        assert_eq!(stats[&(1, 1)].non_null_count, 1);
        assert_eq!(stats[&(1, 2)].null_count, 0);
        assert_eq!(stats[&(1, 2)].non_null_count, 1);
        assert!(stats[&(1, 1)].total_size > 0);
        assert!(stats[&(1, 2)].total_size > 0);
    }

    #[test]
    fn test_column_stats_collector_nulls() {
        let mut collector = ColumnStatsCollector::new();
        let key = make_record_key(1, 1); // table_id=1

        // Row 1: col1=10, col2=NULL (explicit null in null_ids)
        let row1 = make_v2_row_with_nulls(vec![(1, 10)], vec![2]);
        collector.observe_entry(&key, &row1);

        // Row 2: col1=NULL, col2=20
        let row2 = make_v2_row_with_nulls(vec![(2, 20)], vec![1]);
        collector.observe_entry(&key, &row2);

        // Row 3: col1=NULL, col2=NULL
        let row3 = make_v2_row_with_nulls(vec![], vec![1, 2]);
        collector.observe_entry(&key, &row3);

        let stats = collector.stats();
        // col1: 1 non-null (row1) + 2 explicit nulls (row2, row3).
        assert_eq!(stats[&(1, 1)].non_null_count, 1);
        assert_eq!(stats[&(1, 1)].null_count, 2);
        assert!(stats[&(1, 1)].total_size > 0); // from row1
        // col2: 1 non-null (row2) + 2 explicit nulls (row1, row3).
        assert_eq!(stats[&(1, 2)].non_null_count, 1);
        assert_eq!(stats[&(1, 2)].null_count, 2);
        assert!(stats[&(1, 2)].total_size > 0); // from row2
    }

    /// Test implicit NULLs: TiDB omits columns from both non_null_ids and
    /// null_ids when value == NULL and column default is NULL. The column
    /// doesn't appear in the row at all. We detect this at the handler level
    /// via: null_count = total_rows - non_null_count.
    #[test]
    fn test_column_stats_collector_implicit_nulls() {
        let mut collector = ColumnStatsCollector::new();
        let key = make_record_key(1, 1); // table_id=1

        // 10 rows: col1 always present, col2 present in 7, absent in 3.
        // "absent" means col2 isn't encoded at all (simulating TiDB's behavior).
        for i in 0..10 {
            let row = if i < 7 {
                make_v2_row(vec![(1, i), (2, i * 10)])
            } else {
                // Only col1 — col2 is implicitly NULL (omitted entirely).
                make_v2_row(vec![(1, i)])
            };
            collector.observe_entry(&key, &row);
        }

        let stats = collector.stats();
        assert_eq!(stats[&(1, 1)].non_null_count, 10);
        assert_eq!(stats[&(1, 2)].non_null_count, 7);
        // null_count stays 0 because null_ids is empty for omitted columns.
        assert_eq!(stats[&(1, 2)].null_count, 0);
        // At handler level: null_count = 10 (total_rows) - 7 (non_null) = 3.
    }

    #[test]
    fn test_column_stats_collector_multi_table() {
        let mut collector = ColumnStatsCollector::new();
        let key_t1 = make_record_key(1, 1); // table_id=1
        let key_t2 = make_record_key(2, 1); // table_id=2

        let row1 = make_v2_row(vec![(1, 10), (2, 20)]);
        collector.observe_entry(&key_t1, &row1);

        let row2 = make_v2_row(vec![(1, 30), (2, 40)]);
        collector.observe_entry(&key_t2, &row2);

        let stats = collector.stats();
        // Table 1 and table 2 have separate entries.
        assert_eq!(stats[&(1, 1)].non_null_count, 1);
        assert_eq!(stats[&(2, 1)].non_null_count, 1);
        assert_eq!(stats[&(1, 2)].non_null_count, 1);
        assert_eq!(stats[&(2, 2)].non_null_count, 1);
    }

    #[test]
    fn test_column_stats_collector_ignores_index_keys() {
        let mut collector = ColumnStatsCollector::new();
        let index_key = make_index_key(1, 5);
        let row = make_v2_row(vec![(1, 42)]);
        collector.observe_entry(&index_key, &row);
        assert!(collector.stats().is_empty());
    }

    #[test]
    fn test_column_stats_round_trip() {
        let mut collector = ColumnStatsCollector::new();
        let key = make_record_key(1, 1); // table_id=1

        let row1 = make_v2_row_with_nulls(vec![(1, 10)], vec![2]);
        collector.observe_entry(&key, &row1);
        let row2 = make_v2_row(vec![(1, 20), (2, 30)]);
        collector.observe_entry(&key, &row2);

        let data = collector.serialize();
        let parsed = ColumnStatsCollector::deserialize(&data).unwrap();
        let stats = parsed.stats();

        let k1 = (1_i64, 1_i64);
        let k2 = (1_i64, 2_i64);
        assert_eq!(stats[&k1].null_count, collector.stats()[&k1].null_count);
        assert_eq!(
            stats[&k1].non_null_count,
            collector.stats()[&k1].non_null_count
        );
        assert_eq!(stats[&k1].total_size, collector.stats()[&k1].total_size);
        assert_eq!(stats[&k2].null_count, collector.stats()[&k2].null_count);
        assert_eq!(
            stats[&k2].non_null_count,
            collector.stats()[&k2].non_null_count
        );
        assert_eq!(stats[&k2].total_size, collector.stats()[&k2].total_size);
    }

    #[test]
    fn test_column_stats_v0_backward_compat() {
        // Simulate a V0-format column stats section (legacy, keyed by col_id only).
        let mut buf = Vec::new();
        buf.put_u32_le(2); // 2 entries
        buf.put_i64_le(1); // col_id=1
        buf.put_u64_le(5); // null_count=5
        buf.put_u64_le(100); // total_size=100
        buf.put_i64_le(2); // col_id=2
        buf.put_u64_le(0); // null_count=0
        buf.put_u64_le(200); // total_size=200

        let parsed = ColumnStatsCollector::deserialize(&buf).unwrap();
        let stats = parsed.stats();
        // V0 uses table_id=0 as sentinel.
        assert_eq!(stats[&(0, 1)].null_count, 5);
        assert_eq!(stats[&(0, 1)].non_null_count, 0); // not tracked in v0
        assert_eq!(stats[&(0, 1)].total_size, 100);
        assert_eq!(stats[&(0, 2)].null_count, 0);
        assert_eq!(stats[&(0, 2)].total_size, 200);
    }

    #[test]
    fn test_stats_file_column_stats_round_trip() {
        let mut builder = StatsFileBuilder::new(1);
        let key = make_record_key(1, 1); // table_id=1

        // Row 1: col1=10, col2=NULL
        let row1 = make_v2_row_with_nulls(vec![(1, 10)], vec![2]);
        builder.observe_entry(&key, &row1, 100, false);
        // Row 2: col1=NULL, col2=20
        let row2 = make_v2_row_with_nulls(vec![(2, 20)], vec![1]);
        builder.observe_entry(&key, &row2, 200, false);
        // Row 3: col1=30, col2=40
        let row3 = make_v2_row(vec![(1, 30), (2, 40)]);
        builder.observe_entry(&key, &row3, 300, false);

        builder.finish_block();
        let data = builder.finish();
        let file = StatsFile::open(&data).unwrap();

        let cs = file.column_stats();
        // col1: 1 explicit null (row2), 2 non-null (row1, row3).
        assert_eq!(cs[&(1, 1)].null_count, 1);
        assert_eq!(cs[&(1, 1)].non_null_count, 2);
        assert!(cs[&(1, 1)].total_size > 0);
        // col2: 1 explicit null (row1), 2 non-null (row2, row3).
        assert_eq!(cs[&(1, 2)].null_count, 1);
        assert_eq!(cs[&(1, 2)].non_null_count, 2);
        assert!(cs[&(1, 2)].total_size > 0);
    }

    #[test]
    fn test_stats_builder_empty_value_is_delete() {
        let mut builder = StatsFileBuilder::new(1); // 100% sampling

        let key_del = make_record_key(1, 100); // TiDB DELETE: empty value, not BIT_DELETE
        let key_put = make_record_key(1, 200); // TiDB PUT: non-empty v2 row value
        let key_tomb = make_record_key(1, 300); // kvengine tombstone: BIT_DELETE set

        let v2_row = make_v2_row(vec![(1, 42)]);

        // Observe: TiDB DELETE (empty value, is_deleted=false).
        builder.observe_entry(&key_del, &[], 10, false);
        // Observe: TiDB PUT (non-empty value, is_deleted=false).
        builder.observe_entry(&key_put, &v2_row, 11, false);
        // Observe: kvengine tombstone (empty value, is_deleted=true).
        builder.observe_entry(&key_tomb, &[], 12, true);

        // The PUT (handle=200) should be the only entry counted.
        assert_eq!(
            builder.counters.table_counters.get(&1).map(|c| c.row_count),
            Some(1),
            "only the PUT should be counted in table_counters"
        );

        // Both the empty-value DELETE (handle=100) and the tombstone (handle=300)
        // should appear in deleted_fm_sketches.
        assert!(
            !builder.deleted_fm_sketches.sketches().is_empty(),
            "deleted_fm_sketches should have entries for DELETE and tombstone"
        );

        // The PUT (handle=200) should appear in fm_sketches.
        assert!(
            !builder.fm_sketches.sketches().is_empty(),
            "fm_sketches should have entries for the PUT"
        );
    }

    // -----------------------------------------------------------------------
    // Block stats has_null tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_block_stats_has_null() {
        let mut collector = BlockStatsCollector::new();
        let key = make_record_key(1, 1);

        // Row 1: col1=10, col2=20 (col3 absent = NULL)
        let row1 = make_v2_row(vec![(1, 10), (2, 20)]);
        collector.observe_entry(&key, &row1);

        // Row 2: col1=30 (col2 absent = NULL, col3 absent = NULL)
        let row2 = make_v2_row(vec![(1, 30)]);
        collector.observe_entry(&key, &row2);

        // Row 3: col1=50, col2=60 (col3 absent = NULL)
        let row3 = make_v2_row(vec![(1, 50), (2, 60)]);
        collector.observe_entry(&key, &row3);

        collector.finish_block();
        let blocks = collector.completed_blocks();
        assert_eq!(blocks.len(), 1);

        let block = &blocks[0];
        // col1 appears in all 3 rows → has_null=false
        let col1 = block.columns.iter().find(|c| c.col_id == 1).unwrap();
        assert!(
            !col1.has_null,
            "col1 present in all rows, should not have null"
        );

        // col2 appears in 2 of 3 rows → has_null=true
        let col2 = block.columns.iter().find(|c| c.col_id == 2).unwrap();
        assert!(col2.has_null, "col2 missing in row2, should have null");

        // col3 never appears → not in block stats at all
        assert!(
            block.columns.iter().find(|c| c.col_id == 3).is_none(),
            "col3 never present, should not appear in block stats"
        );
    }

    #[test]
    fn test_block_stats_serialization_round_trip() {
        let mut collector = BlockStatsCollector::new();
        let key = make_record_key(1, 1);

        // Row 1: col1=10, col2=20
        let row1 = make_v2_row(vec![(1, 10), (2, 20)]);
        collector.observe_entry(&key, &row1);

        // Row 2: col1=30 (col2 absent = NULL)
        let row2 = make_v2_row(vec![(1, 30)]);
        collector.observe_entry(&key, &row2);

        collector.finish_block();

        let data = collector.serialize();
        let parsed = BlockStatsCollector::deserialize(&data).unwrap();
        assert_eq!(parsed.block_count(), 1);

        let block = &parsed.completed_blocks()[0];
        let col1 = block.columns.iter().find(|c| c.col_id == 1).unwrap();
        assert!(
            !col1.has_null,
            "col1 has_null should survive round-trip as false"
        );

        let col2 = block.columns.iter().find(|c| c.col_id == 2).unwrap();
        assert!(
            col2.has_null,
            "col2 has_null should survive round-trip as true"
        );
    }

    #[test]
    fn test_row_block_filter_is_null() {
        // Block with: col1 has no nulls, col2 has nulls.
        let blocks = vec![BlockStats {
            columns: vec![
                ColumnMinMax {
                    col_id: 1,
                    min: encode_v2_signed(10),
                    max: encode_v2_signed(20),
                    has_null: false,
                    bloom_data: Vec::new(),
                },
                ColumnMinMax {
                    col_id: 2,
                    min: encode_v2_signed(100),
                    max: encode_v2_signed(200),
                    has_null: true,
                    bloom_data: Vec::new(),
                },
            ],
        }];
        let columns = vec![
            make_column_info(1, FieldTypeTp::LongLong, false),
            make_column_info(2, FieldTypeTp::LongLong, false),
        ];

        // IS NULL on col1 (no nulls) → None (skip)
        let filter =
            FilterOperator::new_compare(FilterType::IsNull, CompareOperator::new(1, vec![]));
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(
            rbf.should_skip_block(0),
            "IS NULL on no-null col should skip"
        );

        // IS NULL on col2 (has nulls) → Unknown (can't skip)
        let filter =
            FilterOperator::new_compare(FilterType::IsNull, CompareOperator::new(2, vec![]));
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(
            !rbf.should_skip_block(0),
            "IS NULL on has-null col should not skip"
        );

        // IS NULL on col3 (not in block = all null) → Some (keep)
        let filter =
            FilterOperator::new_compare(FilterType::IsNull, CompareOperator::new(3, vec![]));
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(
            !rbf.should_skip_block(0),
            "IS NULL on all-null col should keep"
        );

        // IS NOT NULL on col1 (no nulls) → Not(None) = Some (keep)
        let is_null =
            FilterOperator::new_compare(FilterType::IsNull, CompareOperator::new(1, vec![]));
        let filter = FilterOperator::new(FilterType::Not, vec![is_null]);
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(
            !rbf.should_skip_block(0),
            "IS NOT NULL on no-null col should keep"
        );

        // IS NOT NULL on col3 (all null) → Not(Some) = None (skip)
        let is_null =
            FilterOperator::new_compare(FilterType::IsNull, CompareOperator::new(3, vec![]));
        let filter = FilterOperator::new(FilterType::Not, vec![is_null]);
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(
            rbf.should_skip_block(0),
            "IS NOT NULL on all-null col should skip"
        );
    }

    #[test]
    fn test_row_block_filter_null_comparison_skip() {
        // Block where col1 has data, but col2 is absent (all null).
        let blocks = vec![BlockStats {
            columns: vec![ColumnMinMax {
                col_id: 1,
                min: encode_v2_signed(10),
                max: encode_v2_signed(20),
                ..Default::default()
            }],
        }];
        let columns = vec![
            make_column_info(1, FieldTypeTp::LongLong, false),
            make_column_info(2, FieldTypeTp::LongLong, false),
        ];

        // Equal on col2 (all null) → None (skip)
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(2, vec![make_literal_signed(15)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(
            rbf.should_skip_block(0),
            "Equal on all-null col should skip"
        );

        // Less on col2 (all null) → None (skip)
        let filter = FilterOperator::new_compare(
            FilterType::Less,
            CompareOperator::new(2, vec![make_literal_signed(100)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(rbf.should_skip_block(0), "Less on all-null col should skip");

        // Greater on col2 (all null) → None (skip)
        let filter = FilterOperator::new_compare(
            FilterType::Greater,
            CompareOperator::new(2, vec![make_literal_signed(0)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(
            rbf.should_skip_block(0),
            "Greater on all-null col should skip"
        );
    }

    // -----------------------------------------------------------------------
    // Bloom filter tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_bloom_hashes_for_v2_value() {
        // Signed positive value: i64 42 stored as 1-byte v2
        let v2_bytes = encode_v2_signed(42);
        let hashes = super::bloom_hashes_for_v2_value(&v2_bytes);
        assert!(!hashes.is_empty(), "should produce at least one hash");

        // The signed interpretation hash should match what a query would compute:
        // query literal = (42i64 as u64).to_le_bytes() = 42u64.to_le_bytes()
        let query_hash = farmhash::fingerprint64(&42u64.to_le_bytes());
        assert!(
            hashes.contains(&query_hash),
            "signed interpretation hash should match 8-byte LE query literal"
        );

        // Unsigned interpretation for positive value should also match
        let unsigned_query_hash = farmhash::fingerprint64(&42u64.to_le_bytes());
        assert!(
            hashes.contains(&unsigned_query_hash),
            "unsigned interpretation should match for positive value"
        );

        // Negative value: signed interpretation differs from unsigned
        let v2_neg = encode_v2_signed(-5);
        let neg_hashes = super::bloom_hashes_for_v2_value(&v2_neg);
        let signed_query = farmhash::fingerprint64(&(-5i64 as u64).to_le_bytes());
        assert!(
            neg_hashes.contains(&signed_query),
            "negative value signed hash should match query"
        );

        // String (raw bytes) test
        let str_bytes = b"hello";
        let str_hashes = super::bloom_hashes_for_v2_value(str_bytes);
        let raw_hash = farmhash::fingerprint64(str_bytes);
        assert!(
            str_hashes.contains(&raw_hash),
            "raw bytes hash should be present for strings"
        );
    }

    #[test]
    fn test_block_stats_bloom_collection() {
        let mut collector = BlockStatsCollector::new();
        let key = make_record_key(1, 1);

        // Feed 3 distinct values for col1
        let row1 = make_v2_row(vec![(1, 10), (2, 42)]);
        collector.observe_entry(&key, &row1);
        let row2 = make_v2_row(vec![(1, 500), (2, 42)]);
        collector.observe_entry(&key, &row2);
        let row3 = make_v2_row(vec![(1, 1000), (2, 42)]);
        collector.observe_entry(&key, &row3);

        collector.finish_block();
        let blocks = collector.completed_blocks();
        assert_eq!(blocks.len(), 1);

        // col1 has 3 distinct values (min != max) → should have bloom_data
        let col1 = blocks[0].columns.iter().find(|c| c.col_id == 1).unwrap();
        assert!(
            !col1.bloom_data.is_empty(),
            "col1 with multiple distinct values should have bloom"
        );

        // col2 has only one distinct value (min == max == 42) → bloom_data should be
        // empty
        let col2 = blocks[0].columns.iter().find(|c| c.col_id == 2).unwrap();
        assert!(
            col2.bloom_data.is_empty(),
            "col2 with single distinct value should have empty bloom"
        );
    }

    #[test]
    fn test_block_stats_bloom_round_trip() {
        let mut collector = BlockStatsCollector::new();
        let key = make_record_key(1, 1);

        // 3 distinct values
        for val in &[10i64, 500, 1000] {
            let row = make_v2_row(vec![(1, *val)]);
            collector.observe_entry(&key, &row);
        }
        collector.finish_block();

        let original_bloom = collector.completed_blocks()[0].columns[0]
            .bloom_data
            .clone();
        assert!(!original_bloom.is_empty());

        // Serialize → deserialize
        let data = collector.serialize();
        let parsed = BlockStatsCollector::deserialize(&data).unwrap();
        let parsed_bloom = &parsed.completed_blocks()[0].columns[0].bloom_data;
        assert_eq!(
            &original_bloom, parsed_bloom,
            "bloom_data should survive serialization round-trip"
        );
    }

    #[test]
    fn test_row_block_filter_bloom_skip() {
        // Build a block with col1 values: {10, 500, 1000}
        // min=10, max=1000, bloom contains hashes for {10, 500, 1000}
        let mut collector = BlockStatsCollector::new();
        let key = make_record_key(1, 1);
        for val in &[10i64, 500, 1000] {
            let row = make_v2_row(vec![(1, *val)]);
            collector.observe_entry(&key, &row);
        }
        collector.finish_block();
        let blocks = collector.completed_blocks().to_vec();
        let columns = vec![make_column_info(1, FieldTypeTp::LongLong, false)];

        // Equal(250): within [10, 1000] but NOT in bloom → skip
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_signed(250)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(
            rbf.should_skip_block(0),
            "250 is within min/max but not in bloom → should skip"
        );

        // Equal(500): within [10, 1000] AND in bloom → keep
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_signed(500)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(!rbf.should_skip_block(0), "500 is in bloom → should keep");

        // Equal(5): below min → skip (min/max prunes, bloom not consulted)
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_signed(5)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(rbf.should_skip_block(0), "5 below min → should skip");
    }

    #[test]
    fn test_row_block_filter_bloom_in() {
        // Build a block with col1 values: {10, 500, 1000}
        let mut collector = BlockStatsCollector::new();
        let key = make_record_key(1, 1);
        for val in &[10i64, 500, 1000] {
            let row = make_v2_row(vec![(1, *val)]);
            collector.observe_entry(&key, &row);
        }
        collector.finish_block();
        let blocks = collector.completed_blocks().to_vec();
        let columns = vec![make_column_info(1, FieldTypeTp::LongLong, false)];

        // IN(250, 750): both within [10, 1000] but neither in bloom → skip
        let filter = FilterOperator::new_compare(
            FilterType::In,
            CompareOperator::new(1, vec![make_literal_signed(250), make_literal_signed(750)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(
            rbf.should_skip_block(0),
            "IN(250, 750): neither in bloom → should skip"
        );

        // IN(250, 500): 500 is in bloom → keep
        let filter = FilterOperator::new_compare(
            FilterType::In,
            CompareOperator::new(1, vec![make_literal_signed(250), make_literal_signed(500)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(
            !rbf.should_skip_block(0),
            "IN(250, 500): 500 in bloom → should keep"
        );
    }

    #[test]
    fn test_row_block_filter_bloom_string() {
        use tidb_query_datatype::Collation;

        // Build a block with binary-collation string column.
        // We construct block stats manually with a bloom filter.
        let values: Vec<&[u8]> = vec![b"apple", b"banana", b"cherry"];
        let mut hashes = Vec::new();
        for v in &values {
            hashes.extend_from_slice(&super::bloom_hashes_for_v2_value(v));
        }
        hashes.sort_unstable();
        hashes.dedup();
        let bloom_filter = BinaryFuse8::try_from(hashes.as_slice()).unwrap();
        let bloom_data = bloom_filter.to_vec();

        let blocks = vec![BlockStats {
            columns: vec![ColumnMinMax {
                col_id: 1,
                min: b"apple".to_vec(),
                max: b"cherry".to_vec(),
                has_null: false,
                bloom_data,
            }],
        }];
        let columns = vec![make_column_info_with_collation(
            1,
            FieldTypeTp::VarChar,
            false,
            Collation::Utf8Mb4Bin as i32,
        )];

        // Equal "banana": in bloom → keep
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![b"banana".to_vec()]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(!rbf.should_skip_block(0), "banana in bloom → keep");

        // Equal "blueberry": within [apple, cherry] byte range but NOT in bloom → skip
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![b"blueberry".to_vec()]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(rbf.should_skip_block(0), "blueberry not in bloom → skip");

        // Equal "zzz": above max → skip (min/max prunes before bloom)
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![b"zzz".to_vec()]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(rbf.should_skip_block(0), "zzz above max → skip");
    }

    #[test]
    fn test_row_block_filter_bloom_float() {
        // Build a block with f32 (Float) column values: {1.5, 2.5, 3.5}
        // v2 encoding for Float is 4-byte LE f32.
        let f32_values: Vec<f32> = vec![1.5, 2.5, 3.5];
        let mut hashes = Vec::new();
        for &v in &f32_values {
            let v2_bytes = v.to_le_bytes();
            hashes.extend_from_slice(&super::bloom_hashes_for_v2_value(&v2_bytes));
        }
        hashes.sort_unstable();
        hashes.dedup();
        let bloom_filter = BinaryFuse8::try_from(hashes.as_slice()).unwrap();
        let bloom_data = bloom_filter.to_vec();

        let blocks = vec![BlockStats {
            columns: vec![ColumnMinMax {
                col_id: 1,
                min: (1.5f32).to_le_bytes().to_vec(),
                max: (3.5f32).to_le_bytes().to_vec(),
                has_null: false,
                bloom_data,
            }],
        }];
        let columns = vec![make_column_info(1, FieldTypeTp::Float, false)];

        // Equal 2.5: query literal is f64, bloom_query_hash converts to f32 bytes
        // → should match raw hash #3
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_f64(2.5)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(!rbf.should_skip_block(0), "2.5 in bloom → keep");

        // Equal 2.0: within [1.5, 3.5] but NOT in bloom → skip
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_f64(2.0)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks, &[], &filter, &columns);
        assert!(rbf.should_skip_block(0), "2.0 not in bloom → skip");

        // Now test f64 (Double) column
        let f64_values: Vec<f64> = vec![1.5, 2.5, 3.5];
        let mut hashes_d = Vec::new();
        for &v in &f64_values {
            let v2_bytes = v.to_le_bytes();
            hashes_d.extend_from_slice(&super::bloom_hashes_for_v2_value(&v2_bytes));
        }
        hashes_d.sort_unstable();
        hashes_d.dedup();
        let bloom_filter_d = BinaryFuse8::try_from(hashes_d.as_slice()).unwrap();
        let bloom_data_d = bloom_filter_d.to_vec();

        let blocks_d = vec![BlockStats {
            columns: vec![ColumnMinMax {
                col_id: 1,
                min: (1.5f64).to_le_bytes().to_vec(),
                max: (3.5f64).to_le_bytes().to_vec(),
                has_null: false,
                bloom_data: bloom_data_d,
            }],
        }];
        let columns_d = vec![make_column_info(1, FieldTypeTp::Double, false)];

        // Equal 2.5 (Double): raw 8-byte hash should match
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_f64(2.5)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks_d, &[], &filter, &columns_d);
        assert!(!rbf.should_skip_block(0), "Double 2.5 in bloom → keep");

        // Equal 2.0 (Double): not in bloom → skip
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_f64(2.0)]),
        );
        let rbf = super::RowBlockFilter::new(&blocks_d, &[], &filter, &columns_d);
        assert!(rbf.should_skip_block(0), "Double 2.0 not in bloom → skip");
    }

    // -----------------------------------------------------------------------
    // SST-level bloom filter tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_sst_bloom_collection() {
        // Feed entries across 2 blocks, verify SST-level bloom contains values
        // from both blocks.
        let mut collector = BlockStatsCollector::new();
        let key = make_record_key(1, 1);

        // Block 1: col1=10, col1=20
        collector.observe_entry(&key, &make_v2_row(vec![(1, 10)]));
        collector.observe_entry(&key, &make_v2_row(vec![(1, 20)]));
        collector.finish_block();

        // Block 2: col1=500, col1=1000
        collector.observe_entry(&key, &make_v2_row(vec![(1, 500)]));
        collector.observe_entry(&key, &make_v2_row(vec![(1, 1000)]));
        collector.finish_block();

        // sst_col_hashes should have hashes from both blocks.
        assert!(
            collector.sst_col_hashes.contains_key(&1),
            "sst_col_hashes should have col_id 1"
        );
        let hashes = &collector.sst_col_hashes[&1];
        // Each value produces up to 3 hashes; 4 values → expect at least 4 hashes
        assert!(
            hashes.len() >= 4,
            "expected at least 4 hashes, got {}",
            hashes.len()
        );
    }

    #[test]
    fn test_sst_bloom_round_trip() {
        // Serialize/deserialize, verify SST-level bloom data preserved.
        let mut collector = BlockStatsCollector::new();
        let key = make_record_key(1, 1);

        collector.observe_entry(&key, &make_v2_row(vec![(1, 10)]));
        collector.observe_entry(&key, &make_v2_row(vec![(1, 20)]));
        collector.finish_block();

        collector.observe_entry(&key, &make_v2_row(vec![(1, 500)]));
        collector.observe_entry(&key, &make_v2_row(vec![(1, 1000)]));
        collector.finish_block();

        let data = collector.serialize();
        let parsed = BlockStatsCollector::deserialize(&data).unwrap();
        assert_eq!(parsed.block_count(), 2);
        assert_eq!(
            parsed.sst_blooms().len(),
            1,
            "should have 1 SST bloom (for col 1)"
        );
        assert_eq!(parsed.sst_blooms()[0].col_id, 1);
        assert!(!parsed.sst_blooms()[0].bloom_data.is_empty());
    }

    #[test]
    fn test_sst_bloom_skip_entire_sst() {
        // SST with values {10, 500, 1000} across blocks.
        // Query Equal(250) → SST bloom says absent → all blocks skipped.
        let mut builder = StatsFileBuilder::new(100);
        let key = make_record_key(1, 1);

        builder.observe_entry(&key, &make_v2_row(vec![(1, 10)]), 100, false);
        builder.finish_block();
        builder.observe_entry(&key, &make_v2_row(vec![(1, 500)]), 200, false);
        builder.finish_block();
        builder.observe_entry(&key, &make_v2_row(vec![(1, 1000)]), 300, false);
        builder.finish_block();

        let data = builder.finish();
        let file = StatsFile::open(&data).unwrap();
        let block_stats = file.block_stats();
        let sst_blooms = file.sst_blooms();

        assert_eq!(block_stats.len(), 3);
        assert!(!sst_blooms.is_empty(), "should have SST blooms");

        let columns = vec![make_column_info(1, FieldTypeTp::LongLong, false)];
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_signed(250)]),
        );
        let rbf = super::RowBlockFilter::new(block_stats, sst_blooms, &filter, &columns);
        assert!(rbf.should_skip_block(0), "block 0 skipped via SST bloom");
        assert!(rbf.should_skip_block(1), "block 1 skipped via SST bloom");
        assert!(rbf.should_skip_block(2), "block 2 skipped via SST bloom");
    }

    #[test]
    fn test_sst_bloom_no_skip_when_present() {
        // Query Equal(500) → SST bloom says maybe-present → falls through to per-block.
        let mut builder = StatsFileBuilder::new(100);
        let key = make_record_key(1, 1);

        builder.observe_entry(&key, &make_v2_row(vec![(1, 10)]), 100, false);
        builder.finish_block();
        builder.observe_entry(&key, &make_v2_row(vec![(1, 500)]), 200, false);
        builder.finish_block();
        builder.observe_entry(&key, &make_v2_row(vec![(1, 1000)]), 300, false);
        builder.finish_block();

        let data = builder.finish();
        let file = StatsFile::open(&data).unwrap();
        let block_stats = file.block_stats();
        let sst_blooms = file.sst_blooms();

        let columns = vec![make_column_info(1, FieldTypeTp::LongLong, false)];
        let filter = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_signed(500)]),
        );
        let rbf = super::RowBlockFilter::new(block_stats, sst_blooms, &filter, &columns);
        // SST bloom says maybe-present → per-block evaluation:
        // block 0: min=max=10, not 500 → skip
        // block 1: min=max=500, is 500 → keep
        // block 2: min=max=1000, not 500 → skip
        assert!(rbf.should_skip_block(0), "block 0: 500 not in [10,10]");
        assert!(!rbf.should_skip_block(1), "block 1: 500 in [500,500]");
        assert!(rbf.should_skip_block(2), "block 2: 500 not in [1000,1000]");
    }

    #[test]
    fn test_sst_bloom_and_combination() {
        // AND(col1=absent, col2=present) → col1 SST bloom skips → entire SST skipped.
        let mut builder = StatsFileBuilder::new(100);
        let key = make_record_key(1, 1);

        builder.observe_entry(&key, &make_v2_row(vec![(1, 10), (2, 100)]), 100, false);
        builder.finish_block();
        builder.observe_entry(&key, &make_v2_row(vec![(1, 20), (2, 200)]), 200, false);
        builder.finish_block();

        let data = builder.finish();
        let file = StatsFile::open(&data).unwrap();
        let block_stats = file.block_stats();
        let sst_blooms = file.sst_blooms();

        let columns = vec![
            make_column_info(1, FieldTypeTp::LongLong, false),
            make_column_info(2, FieldTypeTp::LongLong, false),
        ];
        // col1=999 is absent, col2=100 is present
        let child1 = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_signed(999)]),
        );
        let child2 = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(2, vec![make_literal_signed(100)]),
        );
        let and_filter = FilterOperator::new(FilterType::And, vec![child1, child2]);
        let rbf = super::RowBlockFilter::new(block_stats, sst_blooms, &and_filter, &columns);
        assert!(rbf.should_skip_block(0), "AND: col1 absent → skip all");
        assert!(rbf.should_skip_block(1), "AND: col1 absent → skip all");
    }

    #[test]
    fn test_sst_bloom_or_combination() {
        // OR(col1=absent, col2=absent) → both absent → skip.
        // OR(col1=absent, col2=present) → Unknown → no skip.
        let mut builder = StatsFileBuilder::new(100);
        let key = make_record_key(1, 1);

        builder.observe_entry(&key, &make_v2_row(vec![(1, 10), (2, 100)]), 100, false);
        builder.finish_block();
        builder.observe_entry(&key, &make_v2_row(vec![(1, 20), (2, 200)]), 200, false);
        builder.finish_block();

        let data = builder.finish();
        let file = StatsFile::open(&data).unwrap();
        let block_stats = file.block_stats();
        let sst_blooms = file.sst_blooms();

        let columns = vec![
            make_column_info(1, FieldTypeTp::LongLong, false),
            make_column_info(2, FieldTypeTp::LongLong, false),
        ];

        // OR(col1=999, col2=888) → both absent → skip entire SST
        let child1 = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_signed(999)]),
        );
        let child2 = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(2, vec![make_literal_signed(888)]),
        );
        let or_filter = FilterOperator::new(FilterType::Or, vec![child1, child2]);
        let rbf = super::RowBlockFilter::new(block_stats, sst_blooms, &or_filter, &columns);
        assert!(rbf.should_skip_block(0), "OR: both absent → skip");
        assert!(rbf.should_skip_block(1), "OR: both absent → skip");

        // OR(col1=999, col2=100) → col2 maybe-present → Unknown → no SST skip
        let child1 = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(1, vec![make_literal_signed(999)]),
        );
        let child2 = FilterOperator::new_compare(
            FilterType::Equal,
            CompareOperator::new(2, vec![make_literal_signed(100)]),
        );
        let or_filter = FilterOperator::new(FilterType::Or, vec![child1, child2]);
        let rbf = super::RowBlockFilter::new(block_stats, sst_blooms, &or_filter, &columns);
        // Block 0 has col2=100 → per-block keeps it
        assert!(
            !rbf.should_skip_block(0),
            "OR: col2 present → no SST skip → per-block keeps block 0"
        );
    }

    #[test]
    fn test_sst_bloom_in_filter() {
        // IN(250, 750) both absent → skip.
        // IN(250, 500) with 500 present → no skip.
        let mut builder = StatsFileBuilder::new(100);
        let key = make_record_key(1, 1);

        builder.observe_entry(&key, &make_v2_row(vec![(1, 10)]), 100, false);
        builder.finish_block();
        builder.observe_entry(&key, &make_v2_row(vec![(1, 500)]), 200, false);
        builder.finish_block();
        builder.observe_entry(&key, &make_v2_row(vec![(1, 1000)]), 300, false);
        builder.finish_block();

        let data = builder.finish();
        let file = StatsFile::open(&data).unwrap();
        let block_stats = file.block_stats();
        let sst_blooms = file.sst_blooms();

        let columns = vec![make_column_info(1, FieldTypeTp::LongLong, false)];

        // IN(250, 750): both absent from SST bloom → skip all
        let filter = FilterOperator::new_compare(
            FilterType::In,
            CompareOperator::new(1, vec![make_literal_signed(250), make_literal_signed(750)]),
        );
        let rbf = super::RowBlockFilter::new(block_stats, sst_blooms, &filter, &columns);
        assert!(rbf.should_skip_block(0), "IN(250,750): both absent → skip");
        assert!(rbf.should_skip_block(1), "IN(250,750): both absent → skip");
        assert!(rbf.should_skip_block(2), "IN(250,750): both absent → skip");

        // IN(250, 500): 500 present → no SST skip → per-block evaluation
        let filter = FilterOperator::new_compare(
            FilterType::In,
            CompareOperator::new(1, vec![make_literal_signed(250), make_literal_signed(500)]),
        );
        let rbf = super::RowBlockFilter::new(block_stats, sst_blooms, &filter, &columns);
        // Per-block: block 1 has min=max=500 → IN(250,500) has 500 in range → keep
        assert!(
            !rbf.should_skip_block(1),
            "IN(250,500): 500 in block 1 → keep"
        );
    }
}
