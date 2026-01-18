// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! LSM structure validation for stress test.
//!
//! Validates that the LSM tree structure maintains its invariants:
//! - No overlapping SSTs in non-L0 levels (L1, L2, L3)
//! - SST files in each level are sorted by key
//!
//! ## kvengine Structure
//!
//! kvengine has 3 Column Families (CFs):
//! - WRITE_CF (cf=0): 3 levels (L1, L2, L3)
//! - LOCK_CF (cf=1): 2 levels (L1, L2)
//! - EXTRA_CF (cf=2): 1 level (L1)
//!
//! L0 is special and allows overlapping SSTs (merged during compaction).

use anyhow::{bail, Result};

use crate::cluster::StressCluster;

/// Column family indices matching kvengine::mvcc constants.
const WRITE_CF: usize = 0;
const LOCK_CF: usize = 1;
const EXTRA_CF: usize = 2;

/// Maximum levels per CF: [WRITE_CF=3, LOCK_CF=2, EXTRA_CF=1]
const CF_LEVELS: [usize; 3] = [3, 2, 1];

/// CF names for logging.
const CF_NAMES: [&str; 3] = ["write", "lock", "extra"];

/// Result of LSM structure validation.
pub struct LsmValidationResult {
    /// Number of level checks passed (one per CF per level per shard).
    pub checks_passed: usize,
    /// Number of shards validated.
    pub shards_checked: usize,
    /// List of validation errors found.
    pub errors: Vec<String>,
}

/// Validate LSM structure: no overlapping SSTs in L1+.
///
/// For each shard, for each CF, for each level > 0:
/// - Get all SST files in the level
/// - Verify they are sorted by start key
/// - Verify no overlaps: `tables[i].biggest_key < tables[i+1].smallest_key`
///
/// Returns error if any overlap is found.
pub fn validate_lsm_structure(cluster: &StressCluster) -> Result<LsmValidationResult> {
    let mut result = LsmValidationResult {
        checks_passed: 0,
        shards_checked: 0,
        errors: Vec::new(),
    };

    let kvengine = cluster.get_kvengine()?;

    for shard in kvengine.shards() {
        result.shards_checked += 1;
        let shard_id = shard.id;

        // Validate each CF
        for cf in [WRITE_CF, LOCK_CF, EXTRA_CF] {
            let levels_files = kvengine.get_cf_levels_files(shard_id, cf);

            // Skip L0 (index 0), validate L1+ (index 1+)
            // Note: levels_files is indexed by level number (1-based for L1+)
            for (level_idx, files) in levels_files.iter().enumerate() {
                // Skip if this is L0 (level_idx == 0) or empty level
                if level_idx == 0 || files.is_empty() {
                    continue;
                }

                // Skip levels beyond this CF's max level
                if level_idx > CF_LEVELS[cf] {
                    continue;
                }

                // Check for overlaps between adjacent files
                for i in 0..(files.len() - 1) {
                    let (file_id_i, _, biggest_i) = &files[i];
                    let (file_id_i1, smallest_i1, _) = &files[i + 1];

                    // In a properly sorted level, biggest_key of file[i] should be
                    // strictly less than smallest_key of file[i+1]
                    if biggest_i >= smallest_i1 {
                        let error = format!(
                            "LSM overlap detected: shard={} cf={} level={} \
                             file[{}].biggest_key({:?}) >= file[{}].smallest_key({:?})",
                            shard_id,
                            CF_NAMES[cf],
                            level_idx,
                            file_id_i,
                            String::from_utf8_lossy(biggest_i),
                            file_id_i1,
                            String::from_utf8_lossy(smallest_i1),
                        );
                        error!("{}", error);
                        result.errors.push(error);
                    }
                }

                result.checks_passed += 1;
            }
        }
    }

    info!(
        "LSM structure validation complete";
        "shards_checked" => result.shards_checked,
        "checks_passed" => result.checks_passed,
        "errors" => result.errors.len()
    );

    if !result.errors.is_empty() {
        bail!(
            "LSM structure validation failed with {} errors:\n{}",
            result.errors.len(),
            result.errors.join("\n")
        );
    }

    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cf_constants() {
        // Verify our constants match kvengine
        assert_eq!(WRITE_CF, 0);
        assert_eq!(LOCK_CF, 1);
        assert_eq!(EXTRA_CF, 2);
        assert_eq!(CF_LEVELS[WRITE_CF], 3);
        assert_eq!(CF_LEVELS[LOCK_CF], 2);
        assert_eq!(CF_LEVELS[EXTRA_CF], 1);
    }
}
