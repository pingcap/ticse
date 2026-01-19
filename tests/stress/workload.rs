// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Workload generator for stress testing.
//!
//! Generates random operations for crash consistency testing. Operations
//! include:
//! - Basic CRUD: Put, Get, Delete
//! - Range operations: Scan, DeleteRange, BatchGet
//! - Storage operations: Ingest, Flush, Compaction
//! - Region operations: Split, Merge, BatchSplit
//!
//! Threads can either own disjoint key ranges or share a keyspace,
//! depending on the shared_keyspace setting.

use api_version::{api_v2::DEFAULT_KEYSPACE_ID, ApiV2};
use rand::{distributions::Distribution, rngs::StdRng, Rng, SeedableRng};
use zipf::ZipfDistribution;

use crate::config::{KeyDistribution, StressConfig};

/// Types of operations supported by the stress test.
#[derive(Debug, Clone)]
pub enum Operation {
    Put {
        key: Vec<u8>,
        value: Vec<u8>,
        batch_size: usize,
    },
    Get {
        key: Vec<u8>,
    },
    BatchGet {
        keys: Vec<Vec<u8>>,
    },
    Delete {
        key: Vec<u8>,
        batch_size: usize,
    },
    DeleteRange {
        start_key: Vec<u8>,
        end_key: Vec<u8>,
    },
    Scan {
        start_key: Vec<u8>,
        limit: usize,
        reverse: bool,
    },
    Ingest {
        keys: Vec<Vec<u8>>,
        values: Vec<Vec<u8>>,
    },
    Flush,
    Compaction,
    Split {
        split_key: Vec<u8>,
    },
    BatchSplit {
        split_keys: Vec<Vec<u8>>,
    },
    Merge {
        source_key: Vec<u8>,
        target_key: Vec<u8>,
    },
}

pub const USER_KEY_PREFIX: &str = "stress_";

pub fn make_user_key(key_num: u64) -> Vec<u8> {
    let mut key = ApiV2::get_txn_keyspace_prefix(DEFAULT_KEYSPACE_ID);
    key.extend_from_slice(format!("{}{:016}", USER_KEY_PREFIX, key_num).as_bytes());
    key
}

pub fn parse_user_key_num(key: &[u8]) -> Option<u64> {
    let prefix = ApiV2::get_keyspace_prefix(key)?;
    let user_key = &key[prefix.len()..];
    let user_str = std::str::from_utf8(user_key).ok()?;
    let num_str = user_str.strip_prefix(USER_KEY_PREFIX)?;
    num_str.parse().ok()
}

/// Generator for random workload operations.
///
/// Keys are randomly chosen from either a shared keyspace [0, key_range) or a
/// per-thread shard [thread_id * key_range, (thread_id + 1) * key_range).
/// This allows data to accumulate across crashes (new keys) while also testing
/// overwrites (repeated keys).
pub struct WorkloadGenerator {
    rng: StdRng,
    key_base: u64,
    key_span: u64,
    key_distribution: KeyDistribution,
    hot_key_percent: u32,
    hot_op_percent: u32,
    zipf: Option<ZipfDistribution>,
    value_size_min: usize,
    value_size_max: usize,
    ops_count: u64,
    ingest_one_in: u64,
    flush_one_in: u64,
    compaction_one_in: u64,
    split_one_in: u64,
    merge_one_in: u64,
    delete_range_one_in: u64,
    delete_range_width: u64,
    scan_one_in: u64,
    scan_max_limit: usize,
    batch_get_one_in: u64,
    batch_get_size: usize,
    batch_split_one_in: u64,
    batch_split_size: usize,
    op_mix_put_pct: u32,
    op_mix_get_pct: u32,
    op_mix_delete_pct: u32,
    op_mix_scan_pct: u32,
    op_mix_batch_get_pct: u32,
    write_batch_min: usize,
    write_batch_max: usize,
    write_only: bool,
}

impl WorkloadGenerator {
    pub fn new(thread_id: u32, config: &StressConfig, seed: u64) -> Self {
        // Derive per-thread seed following RocksDB's formula
        let thread_seed = seed.wrapping_add(1000).wrapping_add(thread_id as u64);
        let key_base = if config.shared_keyspace {
            0
        } else {
            thread_id as u64 * config.key_range
        };
        let key_span = config.key_range;
        let zipf = if config.key_distribution == KeyDistribution::Zipf {
            Some(
                ZipfDistribution::new(key_span as usize, config.zipf_exponent)
                    .expect("zipf distribution"),
            )
        } else {
            None
        };

        Self {
            rng: StdRng::seed_from_u64(thread_seed),
            key_base,
            key_span,
            key_distribution: config.key_distribution,
            hot_key_percent: config.hot_key_percent,
            hot_op_percent: config.hot_op_percent,
            zipf,
            value_size_min: config.value_size_min,
            value_size_max: config.value_size_max,
            ops_count: 0,
            ingest_one_in: config.ingest_one_in,
            flush_one_in: config.flush_one_in,
            compaction_one_in: config.compaction_one_in,
            split_one_in: config.split_one_in,
            merge_one_in: config.merge_one_in,
            delete_range_one_in: config.delete_range_one_in,
            delete_range_width: config.delete_range_width,
            scan_one_in: config.scan_one_in,
            scan_max_limit: config.scan_max_limit,
            batch_get_one_in: config.batch_get_one_in,
            batch_get_size: config.batch_get_size,
            batch_split_one_in: config.batch_split_one_in,
            batch_split_size: config.batch_split_size,
            op_mix_put_pct: config.op_mix_put_pct,
            op_mix_get_pct: config.op_mix_get_pct,
            op_mix_delete_pct: config.op_mix_delete_pct,
            op_mix_scan_pct: config.op_mix_scan_pct,
            op_mix_batch_get_pct: config.op_mix_batch_get_pct,
            write_batch_min: config.write_batch_min,
            write_batch_max: config.write_batch_max,
            write_only: config.write_only,
        }
    }

    fn make_key(&self, key_num: u64) -> Vec<u8> {
        make_user_key(key_num)
    }

    /// Generate the next operation.
    ///
    /// ## Operation Distribution
    ///
    /// **Background operations** (checked first, probabilistic):
    /// - `ingest_one_in`: Build SST file and ingest into kvengine
    /// - `flush_one_in`: Flush memtable to L0
    /// - `compaction_one_in`: Trigger manual compaction
    /// - `split_one_in`: Split region at random key
    /// - `merge_one_in`: Merge two adjacent regions
    /// - `batch_split_one_in`: Split region at multiple keys
    /// - `delete_range_one_in`: Delete range of keys
    /// - `scan_one_in`: Scan range and verify against RefStore
    /// - `batch_get_one_in`: Batch get and verify against RefStore
    ///
    /// **Normal operations** (when no background op triggered):
    /// - Put/Get/Delete/Scan/BatchGet based on op mix config
    ///
    /// The heavy delete ratio helps stress compaction and tombstone handling.
    /// If write_only is set, only Put/Delete are generated.
    pub fn next_op(&mut self) -> Operation {
        self.ops_count += 1;

        if self.write_only {
            return self.next_write_op();
        }

        // Background operations (probabilistic triggers, checked in priority order)
        if self.one_in(self.ingest_one_in) {
            return self.generate_ingest_op();
        }
        if self.one_in(self.flush_one_in) {
            return Operation::Flush;
        }
        if self.one_in(self.compaction_one_in) {
            return Operation::Compaction;
        }
        if self.one_in(self.split_one_in) {
            return self.generate_split_op();
        }
        if self.one_in(self.merge_one_in) {
            return self.generate_merge_op();
        }
        if self.one_in(self.batch_split_one_in) {
            return self.generate_batch_split_op();
        }
        if self.one_in(self.delete_range_one_in) {
            return self.generate_delete_range_op();
        }
        if self.one_in(self.scan_one_in) {
            return self.generate_scan_op();
        }
        if self.one_in(self.batch_get_one_in) {
            return self.generate_batch_get_op();
        }

        self.next_normal_op()
    }

    fn next_write_op(&mut self) -> Operation {
        let write_total = self.op_mix_put_pct + self.op_mix_delete_pct;
        let op_type = self.rng.gen_range(0..write_total);
        let batch_size = self.write_batch_size();
        if op_type < self.op_mix_put_pct {
            Operation::Put {
                key: self.generate_key(),
                value: self.generate_value(),
                batch_size,
            }
        } else {
            Operation::Delete {
                key: self.generate_key(),
                batch_size,
            }
        }
    }

    fn next_normal_op(&mut self) -> Operation {
        let op_type = self.rng.gen_range(0..100u32);
        let mut cutoff = self.op_mix_put_pct;
        if op_type < cutoff {
            let batch_size = self.write_batch_size();
            return Operation::Put {
                key: self.generate_key(),
                value: self.generate_value(),
                batch_size,
            };
        }
        cutoff += self.op_mix_get_pct;
        if op_type < cutoff {
            return Operation::Get {
                key: self.generate_key(),
            };
        }
        cutoff += self.op_mix_delete_pct;
        if op_type < cutoff {
            let batch_size = self.write_batch_size();
            return Operation::Delete {
                key: self.generate_key(),
                batch_size,
            };
        }
        cutoff += self.op_mix_scan_pct;
        if op_type < cutoff {
            return self.generate_scan_op();
        }

        self.generate_batch_get_op()
    }

    /// Generate a key within the configured keyspace and distribution.
    fn generate_key(&mut self) -> Vec<u8> {
        let offset = self.sample_key_offset(self.key_span);
        let key_num = self.key_base + offset;

        // Include the API V2 keyspace prefix (x + 3 bytes) for transactional keys.
        self.make_key(key_num)
    }

    fn sample_key_offset(&mut self, range: u64) -> u64 {
        if range <= 1 {
            return 0;
        }

        match self.key_distribution {
            KeyDistribution::Uniform => self.rng.gen_range(0..range),
            KeyDistribution::Hot => {
                let hot_keys =
                    ((range * self.hot_key_percent as u64) / 100).max(1);
                let hot_roll = self.rng.gen_range(0..100u32);
                if hot_roll < self.hot_op_percent {
                    self.rng.gen_range(0..hot_keys)
                } else if hot_keys >= range {
                    self.rng.gen_range(0..range)
                } else {
                    let cold_span = range - hot_keys;
                    hot_keys + self.rng.gen_range(0..cold_span)
                }
            }
            KeyDistribution::Zipf => {
                let zipf = self.zipf.as_ref().expect("zipf distribution");
                loop {
                    let sample = zipf.sample(&mut self.rng) as u64;
                    if sample == 0 {
                        continue;
                    }
                    let offset = sample - 1;
                    if offset < range {
                        return offset;
                    }
                }
            }
        }
    }

    /// Generate a random value of the configured size.
    fn generate_value(&mut self) -> Vec<u8> {
        let size = if self.value_size_min == self.value_size_max {
            self.value_size_min
        } else {
            self.rng
                .gen_range(self.value_size_min..=self.value_size_max)
        };
        let mut value = vec![0u8; size];
        self.rng.fill(&mut value[..]);
        value
    }

    /// Returns true with probability 1/n (RocksDB-style OneInOpt).
    ///
    /// If n <= 0, always returns false.
    /// If n > 0, returns true with probability 1/n on average.
    fn one_in(&mut self, n: u64) -> bool {
        n > 0 && self.rng.gen_range(0..n) == 0
    }

    fn write_batch_size(&mut self) -> usize {
        if self.write_batch_min == self.write_batch_max {
            return self.write_batch_min;
        }
        self.rng
            .gen_range(self.write_batch_min..=self.write_batch_max)
    }

    /// Generate an ingest operation with a batch of sorted keys.
    ///
    /// Generates 5-10 random keys from this thread's key range,
    /// sorts them (SST requires sorted keys), and creates an Ingest operation.
    fn generate_ingest_op(&mut self) -> Operation {
        let batch_size = self.rng.gen_range(5..=10);
        let mut keys = Vec::with_capacity(batch_size);
        let mut values = Vec::with_capacity(batch_size);

        for _ in 0..batch_size {
            keys.push(self.generate_key());
            values.push(self.generate_value());
        }

        // Sort keys (SST requires sorted keys)
        let mut kvs: Vec<_> = keys.into_iter().zip(values).collect();
        kvs.sort_by(|a, b| a.0.cmp(&b.0));
        kvs.dedup_by(|a, b| a.0 == b.0);

        if kvs.is_empty() {
            kvs.push((self.generate_key(), self.generate_value()));
        }

        let (sorted_keys, sorted_values): (Vec<_>, Vec<_>) = kvs.into_iter().unzip();

        Operation::Ingest {
            keys: sorted_keys,
            values: sorted_values,
        }
    }

    /// Generate a split operation at a random key in this thread's range.
    fn generate_split_op(&mut self) -> Operation {
        let split_key = self.generate_key();
        Operation::Split { split_key }
    }

    /// Generate a batch split operation with multiple split keys.
    fn generate_batch_split_op(&mut self) -> Operation {
        let mut split_keys = Vec::with_capacity(self.batch_split_size.max(2));

        while split_keys.len() < self.batch_split_size.max(2) {
            split_keys.push(self.generate_key());
        }

        split_keys.sort();
        split_keys.dedup();
        if split_keys.len() < 2 {
            split_keys.push(self.generate_key());
            split_keys.sort();
            split_keys.dedup();
        }

        Operation::BatchSplit { split_keys }
    }

    /// Generate a merge operation between two adjacent regions.
    ///
    /// Selects two random keys from this thread's range. These keys
    /// may fall in different regions, and merge will attempt to merge
    /// the regions containing them (if they are adjacent).
    fn generate_merge_op(&mut self) -> Operation {
        let source_key = self.generate_key();
        let target_key = self.generate_key();
        Operation::Merge {
            source_key,
            target_key,
        }
    }

    /// Generate a delete range operation.
    ///
    /// Similar to RocksDB db_stress TestDeleteRange:
    /// - Selects a random start_key from the configured key range
    /// - If start_key is too close to the end, re-selects to ensure end_key
    ///   doesn't exceed the key range
    /// - Calculates end_key = start_key + delete_range_width
    fn generate_delete_range_op(&mut self) -> Operation {
        let max_offset = self.key_span;

        // Ensure end_key doesn't exceed key range boundary.
        let range_limit = if max_offset <= self.delete_range_width {
            1
        } else {
            max_offset - self.delete_range_width + 1
        };
        let start_offset = self.sample_key_offset(range_limit);
        let end_offset = (start_offset + self.delete_range_width).min(max_offset);

        let start_key_num = self.key_base + start_offset;
        let end_key_num = self.key_base + end_offset;

        let start_key = self.make_key(start_key_num);
        let end_key = self.make_key(end_key_num);

        Operation::DeleteRange { start_key, end_key }
    }

    /// Generate a scan operation.
    ///
    /// Similar to RocksDB db_stress TestIterateAgainstExpected:
    /// - Selects a random start_key from the configured key range
    /// - Randomly determines scan limit (up to scan_max_limit)
    /// - Randomly selects forward or reverse direction
    /// - Ensures scan doesn't exceed key range boundary
    fn generate_scan_op(&mut self) -> Operation {
        let max_offset = self.key_span;

        // Randomly determine scan limit (1 to scan_max_limit)
        let max_span = self.key_span.min(usize::MAX as u64) as usize;
        let max_limit = self.scan_max_limit.max(1).min(max_span);
        let limit = self.rng.gen_range(1..=max_limit);

        // Ensure scan doesn't exceed key range boundary
        let range_limit = if max_offset <= limit as u64 {
            1
        } else {
            max_offset - limit as u64 + 1
        };
        let start_offset = self.sample_key_offset(range_limit);

        let start_key_num = self.key_base + start_offset;
        let start_key = self.make_key(start_key_num);
        let reverse = self.rng.gen_bool(0.5);

        Operation::Scan {
            start_key,
            limit,
            reverse,
        }
    }

    /// Generate a batch get operation with multiple keys.
    fn generate_batch_get_op(&mut self) -> Operation {
        let mut keys = Vec::with_capacity(self.batch_get_size.max(2));
        let target = self.batch_get_size.max(2);

        while keys.len() < target {
            keys.push(self.generate_key());
        }

        Operation::BatchGet { keys }
    }

    /// Select a region from available regions using seed-based RNG.
    ///
    /// This ensures deterministic region selection for Flush/Compaction
    /// operations.
    pub fn select_region(&mut self, region_ids: &[u64]) -> u64 {
        let idx = self.rng.gen_range(0..region_ids.len());
        region_ids[idx]
    }
}

// WorkloadRunner removed - operation execution is now in worker.rs
// The dual-process architecture runs workload on the main thread to avoid
// Send trait issues with ServerCluster.
