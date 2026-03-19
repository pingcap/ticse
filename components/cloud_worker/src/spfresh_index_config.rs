// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::time::Duration;

use serde::{Deserialize, Serialize};

/// SPFresh index options persisted in TiKV as part of [`PersistedIndexConfig`].
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub(crate) struct IndexOptionsConfig {
    pub(crate) rot_algorithm: String,
    pub(crate) min_partition_size: usize,
    pub(crate) max_partition_size: usize,
    pub(crate) base_beam_size: usize,
    pub(crate) max_workers: usize,
    pub(crate) max_fixups: usize,
    pub(crate) stalled_op_timeout_ms: u64,
    pub(crate) max_insert_attempts: usize,
}

impl Default for IndexOptionsConfig {
    fn default() -> Self {
        Self {
            rot_algorithm: "none".to_string(),
            min_partition_size: spfresh::index::IndexOptions::DEFAULT_MIN_PARTITION_SIZE,
            max_partition_size: spfresh::index::IndexOptions::DEFAULT_MAX_PARTITION_SIZE,
            base_beam_size: spfresh::index::IndexOptions::DEFAULT_BASE_BEAM_SIZE,
            max_workers: 32,
            max_fixups: spfresh::fixup::processor::DEFAULT_MAX_FIXUPS,
            stalled_op_timeout_ms: spfresh::index::IndexOptions::DEFAULT_STALLED_OP_TIMEOUT_MS,
            max_insert_attempts: spfresh::index::IndexOptions::DEFAULT_MAX_INSERT_ATTEMPTS,
        }
    }
}

/// Index configuration persisted under the SPFresh metadata key `IndexConfig`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct PersistedIndexConfig {
    pub(crate) dims: usize,
    pub(crate) distance_metric: String,
    pub(crate) seed: u64,
    /// Base table vector column id.
    pub(crate) vector_column_id: i64,
    pub(crate) index_options: IndexOptionsConfig,
}

pub(crate) fn parse_persisted_config(value: &[u8]) -> Result<PersistedIndexConfig, String> {
    serde_json::from_slice::<PersistedIndexConfig>(value)
        .map_err(|e| format!("decode index config: {e:?}"))
}

pub(crate) fn parse_distance_metric(s: &str) -> Result<spfresh::DistanceMetric, String> {
    match s {
        // TiDB uses "l2" to represent L2 squared distance.
        "l2" => Ok(spfresh::DistanceMetric::L2Squared),
        "cosine" => Ok(spfresh::DistanceMetric::Cosine),
        "inner_product" => Ok(spfresh::DistanceMetric::InnerProduct),
        other => Err(format!("unknown distance_metric: {other}")),
    }
}

pub(crate) fn parse_rot_algorithm(s: &str) -> Result<spfresh::rot::RotAlgorithm, String> {
    match s {
        "none" => Ok(spfresh::rot::RotAlgorithm::None),
        "matrix" => Ok(spfresh::rot::RotAlgorithm::Matrix),
        "givens" => Ok(spfresh::rot::RotAlgorithm::Givens),
        other => Err(format!("unknown rot_algorithm: {other}")),
    }
}

pub(crate) fn build_spfresh_index_options(
    cfg: &IndexOptionsConfig,
) -> Result<spfresh::index::IndexOptions, String> {
    let rot_algorithm = parse_rot_algorithm(&cfg.rot_algorithm)?;
    Ok(spfresh::index::IndexOptions {
        rot_algorithm,
        min_partition_size: cfg.min_partition_size,
        max_partition_size: cfg.max_partition_size,
        base_beam_size: cfg.base_beam_size,
        is_deterministic: false,
        max_workers: cfg.max_workers,
        max_fixups: cfg.max_fixups,
        stalled_op_timeout: Duration::from_millis(cfg.stalled_op_timeout_ms),
        max_insert_attempts: cfg.max_insert_attempts,
        max_delete_attempts: spfresh::index::IndexOptions::DEFAULT_MAX_DELETE_ATTEMPTS,
    })
}
