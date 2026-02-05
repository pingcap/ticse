// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Minimal workload generator for stress testing.

use api_version::{api_v2::DEFAULT_KEYSPACE_ID, ApiV2};
use rand::{rngs::StdRng, Rng, RngCore, SeedableRng};

use crate::config::StressConfig;

/// User key prefix (human-readable) used by stress test.
pub const USER_KEY_PREFIX: &str = "stress_";

/// Types of operations supported by the minimal stress test.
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
}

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
pub struct WorkloadGenerator {
    rng: StdRng,
    key_base: u64,
    key_span: u64,
    value_size_bytes: usize,
    write_batch_min: usize,
    write_batch_max: usize,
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
            value_size_bytes: config.value_size_bytes,
            write_batch_min: config.write_batch_min,
            write_batch_max: config.write_batch_max,
        }
    }

    fn next_batch_size(&mut self) -> usize {
        if self.write_batch_min == self.write_batch_max {
            self.write_batch_min
        } else {
            self.rng
                .gen_range(self.write_batch_min..=self.write_batch_max)
        }
    }

    pub fn next_op(&mut self) -> Operation {
        let key_num = self.key_base + self.rng.gen_range(0..self.key_span);
        let key = make_user_key(key_num);
        let batch_size = self.next_batch_size();

        // Fixed mix: 70% Put, 30% Delete.
        if self.rng.gen_range(0u32..100) < 70 {
            let value = generate_value_with_size(&mut self.rng, self.value_size_bytes);
            Operation::Put {
                key,
                value,
                batch_size,
            }
        } else {
            Operation::Delete { key, batch_size }
        }
    }
}

pub fn generate_value_with_size(rng: &mut StdRng, size: usize) -> Vec<u8> {
    let mut value = vec![0u8; size];
    rng.fill_bytes(&mut value);
    value
}
