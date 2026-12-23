// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2024 PingCAP, Inc.

use serde::{Deserialize, Serialize};

mod block_iterator;
mod blockv1_builder;
pub mod builder;
mod cache_item;
pub mod l0table;
mod split_columns_block_builder;
mod split_columns_block_codec;
mod split_columns_encoding;
pub mod sstable;
mod table_iterator;

#[cfg(test)]
#[path = "tests/comment_sparse_benchmark.rs"]
mod comment_sparse_benchmark;
#[cfg(test)]
#[path = "tests/test_split_columns.rs"]
mod test_split_columns;
#[cfg(test)]
#[path = "tests/test_util.rs"]
pub(crate) mod test_util;
#[cfg(test)]
#[path = "tests/tpce_benchmark.rs"]
mod tpce_benchmark;

/// Identifies the logical format of an SST's data blocks.
///
/// Current and old-version sections of one [`SsTable`] always use the same
/// format. Different SSTs, including the per-CF SSTs inside one physical L0
/// file, select their formats independently. This value names the persisted
/// format and write policy without depending on a builder or reader type.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum BlockFormat {
    /// The existing V1 block format.
    #[default]
    #[serde(rename = "block", alias = "block-v1")]
    BlockV1,
    /// The SplitColumnsBlock format.
    SplitColumnsBlock,
}

/// Stable on-disk identifier for the existing Block V1 encoding.
const BLOCK_V1_FORMAT_ID: u32 = 1;

/// On-disk identifier for SplitColumnsBlock.
const SPLIT_COLUMNS_BLOCK_FORMAT_ID: u32 = 2;

impl BlockFormat {
    pub(crate) const fn persisted_id(self) -> u32 {
        match self {
            Self::BlockV1 => BLOCK_V1_FORMAT_ID,
            Self::SplitColumnsBlock => SPLIT_COLUMNS_BLOCK_FORMAT_ID,
        }
    }

    pub(crate) const fn from_persisted_id(id: u32) -> Option<Self> {
        match id {
            BLOCK_V1_FORMAT_ID => Some(Self::BlockV1),
            SPLIT_COLUMNS_BLOCK_FORMAT_ID => Some(Self::SplitColumnsBlock),
            _ => None,
        }
    }
}

use blockv1_builder::BlockV1Builder;
pub use builder::*;
pub use l0table::*;
pub use sstable::*;
