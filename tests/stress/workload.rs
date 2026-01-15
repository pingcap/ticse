// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Workload generator for stress testing.
//!
//! Generates random put/get/delete operations for crash consistency testing.

use rand::{rngs::ThreadRng, Rng};

use crate::config::StressConfig;

/// Types of operations supported by the stress test.
#[derive(Debug, Clone)]
pub enum Operation {
    Put { key: Vec<u8>, value: Vec<u8> },
    Get { key: Vec<u8> },
    Delete { key: Vec<u8> },
}

/// Generator for random workload operations.
///
/// Keys are randomly chosen from a fixed key space [0, key_range) per thread.
/// This allows data to accumulate across crashes (new keys) while also testing
/// overwrites (repeated keys).
pub struct WorkloadGenerator {
    rng: ThreadRng,
    thread_id: u32,
    key_range: u64,
    value_size: usize,
}

impl WorkloadGenerator {
    pub fn new(thread_id: u32, config: &StressConfig) -> Self {
        Self {
            rng: rand::thread_rng(),
            thread_id,
            key_range: config.key_range,
            value_size: config.value_size,
        }
    }

    /// Generate the next operation.
    ///
    /// Operations are distributed as:
    /// - 40% Put
    /// - 20% Get
    /// - 40% Delete (HACK: increased to reproduce crash timing problem faster)
    pub fn next_op(&mut self) -> Operation {
        let op_type = self.rng.gen_range(0..100);

        if op_type < 40 {
            let key = self.generate_key();
            let value = self.generate_value();
            Operation::Put { key, value }
        } else if op_type < 60 {
            let key = self.generate_key();
            Operation::Get { key }
        } else {
            let key = self.generate_key();
            Operation::Delete { key }
        }
    }

    /// Generate a key in this thread's key range.
    ///
    /// Keys are sharded by thread to avoid conflicts:
    /// Thread N owns keys [N * key_range, (N+1) * key_range)
    ///
    /// TODO: Consider shared key space where all threads access [0, max_key).
    /// This tests concurrent writes to the same key. Currently single-threaded
    /// so no locking needed; if multi-threaded, RefStore's RocksDB handles
    /// concurrency internally - just verify final state consistency.
    fn generate_key(&mut self) -> Vec<u8> {
        let base = self.thread_id as u64 * self.key_range;
        let offset = self.rng.gen_range(0..self.key_range);
        let key_num = base + offset;

        // Keys must start with 'x' for API V2 (TXN_KEY_PREFIX = 0x78 = 'x')
        format!("xstress_{:016}", key_num).into_bytes()
    }

    /// Generate a random value of the configured size.
    fn generate_value(&mut self) -> Vec<u8> {
        let mut value = vec![0u8; self.value_size];
        self.rng.fill(&mut value[..]);
        value
    }
}

// WorkloadRunner removed - operation execution is now in worker.rs
// The dual-process architecture runs workload on the main thread to avoid
// Send trait issues with ServerCluster.
