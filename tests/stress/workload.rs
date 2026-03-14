// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Workload generator for stress testing.
//!
//! Provides:
//! - Operation generation: Put, Delete, Flush, Compaction
//! - Value generation: Deterministic values with embedded checksums

use api_version::{api_v2::DEFAULT_KEYSPACE_ID, ApiV2};
use rand::{rngs::StdRng, Rng, SeedableRng};

use crate::config::StressConfig;

// =============================================================================
// Operation Types
// =============================================================================

/// Types of operations supported by the stress test.
#[derive(Debug, Clone)]
pub enum Operation {
    Put {
        key: Vec<u8>,
        value: Vec<u8>,
        batch_size: usize,
    },
    Delete {
        key: Vec<u8>,
        batch_size: usize,
    },
    Flush {
        region_selector: u64,
    },
    Compaction {
        region_selector: u64,
    },
}

/// User key prefix (human-readable) used by stress test.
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

// =============================================================================
// Workload Generator
// =============================================================================

/// Generator for random workload operations.
pub struct WorkloadGenerator {
    rng: StdRng,
    key_base: u64,
    key_span: u64,
    value_size_min: usize,
    value_size_max: usize,
    flush_one_in: u64,
    compaction_one_in: u64,
    write_batch_min: usize,
    write_batch_max: usize,
    next_value_base: u32,
}

impl WorkloadGenerator {
    pub fn new(thread_id: u32, config: &StressConfig, seed: u64) -> Self {
        let thread_seed = seed.wrapping_add(1000).wrapping_add(thread_id as u64);
        let key_base = thread_id as u64 * config.key_range;
        let key_span = config.key_range;

        Self {
            rng: StdRng::seed_from_u64(thread_seed),
            key_base,
            key_span,
            value_size_min: config.value_size_min,
            value_size_max: config.value_size_max,
            flush_one_in: config.flush_one_in,
            compaction_one_in: config.compaction_one_in,
            write_batch_min: config.write_batch_min,
            write_batch_max: config.write_batch_max,
            next_value_base: thread_seed as u32,
        }
    }

    /// Generate the next operation.
    pub fn next_op(&mut self) -> Operation {
        if self.one_in(self.flush_one_in) {
            return Operation::Flush {
                region_selector: self.next_region_selector(),
            };
        }
        if self.one_in(self.compaction_one_in) {
            return Operation::Compaction {
                region_selector: self.next_region_selector(),
            };
        }

        let key = self.generate_key();
        let batch_size = self.write_batch_size();
        if self.rng.gen_range(0u32..100) < 70 {
            Operation::Put {
                key,
                value: self.generate_value(),
                batch_size,
            }
        } else {
            Operation::Delete { key, batch_size }
        }
    }

    fn generate_key(&mut self) -> Vec<u8> {
        let offset = if self.key_span <= 1 {
            0
        } else {
            self.rng.gen_range(0..self.key_span)
        };
        let key_num = self.key_base + offset;
        make_user_key(key_num)
    }

    fn generate_value(&mut self) -> Vec<u8> {
        let value_base = self.next_value_base;
        self.next_value_base = self.next_value_base.wrapping_add(1);

        let size = if self.value_size_min == self.value_size_max {
            self.value_size_min
        } else {
            let range = self.value_size_max - self.value_size_min + 1;
            self.value_size_min + (value_base as usize % range)
        };

        let size = size.max(MIN_VALUE_SIZE);
        generate_value_with_size(value_base, size)
    }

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

    fn next_region_selector(&mut self) -> u64 {
        self.rng.gen()
    }
}

// =============================================================================
// Deterministic Value Generation
// =============================================================================

/// Minimum value size (must hold at least value_base).
pub const MIN_VALUE_SIZE: usize = 4;

/// Generate a deterministic value with explicit size.
pub fn generate_value_with_size(value_base: u32, size: usize) -> Vec<u8> {
    assert!(
        size >= MIN_VALUE_SIZE,
        "value size must be at least {} bytes",
        MIN_VALUE_SIZE
    );

    let mut value = vec![0u8; size];
    value[..4].copy_from_slice(&value_base.to_le_bytes());

    for i in 4..size {
        value[i] = (value_base ^ (i as u32)) as u8;
    }

    value
}

/// Extract value_base from a value.
pub fn get_value_base(value: &[u8]) -> Option<u32> {
    if value.len() < MIN_VALUE_SIZE {
        return None;
    }
    Some(u32::from_le_bytes([value[0], value[1], value[2], value[3]]))
}
