// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.
// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Opaque values shared between the SST block cache and block readers.

use std::{mem, sync::Arc};

use bytes::Bytes;
use xorf::BinaryFuse8;

use super::{
    BlockFormat, block_iterator::BlockV1Iterator, split_columns_block_codec::SplitColumnsBlockView,
    sstable::Index,
};
use crate::table::table::{self, Result};

/// A cache value with a flat, format-specific representation.
///
/// The wrapper keeps the representation private without adding another tag,
/// allocation, or level of reference counting.
#[repr(transparent)]
#[derive(Clone)]
pub(super) struct CacheItem(CacheItemRepr);

#[derive(Clone)]
enum CacheItemRepr {
    // Generic cache users can insert arbitrary bytes. Only BlockV1 has a
    // validated SST header that an iterator may use without rechecking.
    RawBlock(Bytes),
    BlockV1(Bytes),
    SplitBlock(Arc<SplitColumnsBlockView>),
    Filter(Arc<BinaryFuse8>),
    Index(Arc<Index>),
}

impl CacheItem {
    pub(super) fn from_data_block(block: DataBlockHandle) -> Self {
        block.into_cache_item()
    }

    pub(super) fn from_raw_block(bytes: Bytes) -> Self {
        Self(CacheItemRepr::RawBlock(bytes))
    }

    pub(super) fn into_raw_block(self) -> Option<Bytes> {
        match self.0 {
            CacheItemRepr::RawBlock(bytes) | CacheItemRepr::BlockV1(bytes) => Some(bytes),
            CacheItemRepr::SplitBlock(_) | CacheItemRepr::Filter(_) | CacheItemRepr::Index(_) => {
                None
            }
        }
    }

    pub(super) fn from_filter(filter: BinaryFuse8) -> Self {
        Self(CacheItemRepr::Filter(Arc::new(filter)))
    }

    pub(super) fn into_filter(self) -> Option<Arc<BinaryFuse8>> {
        match self.0 {
            CacheItemRepr::Filter(filter) => Some(filter),
            CacheItemRepr::RawBlock(_)
            | CacheItemRepr::BlockV1(_)
            | CacheItemRepr::SplitBlock(_)
            | CacheItemRepr::Index(_) => None,
        }
    }

    pub(super) fn from_index(index: Index) -> Self {
        Self(CacheItemRepr::Index(Arc::new(index)))
    }

    pub(super) fn into_index(self) -> Option<Arc<Index>> {
        match self.0 {
            CacheItemRepr::Index(index) => Some(index),
            CacheItemRepr::RawBlock(_)
            | CacheItemRepr::BlockV1(_)
            | CacheItemRepr::SplitBlock(_)
            | CacheItemRepr::Filter(_) => None,
        }
    }

    pub(super) fn payload_size(&self) -> usize {
        match &self.0 {
            CacheItemRepr::RawBlock(bytes) | CacheItemRepr::BlockV1(bytes) => bytes.len(),
            CacheItemRepr::SplitBlock(view) => {
                view.body_len()
                    + mem::size_of::<SplitColumnsBlockView>()
                    + 2 * mem::size_of::<usize>()
                    // Directory arrays are immutable and shared by all readers.
                    + view.column_directory_memory_usage()
            }
            CacheItemRepr::Filter(filter) => {
                mem::size_of::<BinaryFuse8>() + filter.fingerprints.len()
            }
            CacheItemRepr::Index(index) => mem::size_of::<Index>() + index.size(),
        }
    }
}

/// An opaque, immutable handle to a format-specific SST data block.
///
/// A handle owns only a `Bytes` or `Arc` reference. It remains valid after a
/// cache eviction and is consumed once when constructing a block iterator.
#[repr(transparent)]
pub(super) struct DataBlockHandle(CacheItem);

impl DataBlockHandle {
    /// Builds the immutable representation retained by the block cache.
    ///
    /// Block V1 keeps its body because its small header is cursor-coupled and
    /// cheap to decode. SplitColumnsBlock opens its immutable view once so
    /// cache hits only clone an `Arc` before attaching a query-local cursor.
    pub(super) fn prepare(format: BlockFormat, body: Bytes) -> Result<Self> {
        match format {
            BlockFormat::BlockV1 => {
                let body = BlockV1Iterator::validate_header(body)?;
                Ok(Self(CacheItem(CacheItemRepr::BlockV1(body))))
            }
            BlockFormat::SplitColumnsBlock => {
                let view = SplitColumnsBlockView::open(body)?;
                Ok(Self(CacheItem(CacheItemRepr::SplitBlock(Arc::new(view)))))
            }
        }
    }

    pub(super) fn from_cache_item(item: CacheItem) -> Self {
        Self(item)
    }

    fn into_cache_item(self) -> CacheItem {
        self.0
    }

    pub(super) fn into_body_bytes(self, expected: BlockFormat) -> Result<Bytes> {
        match (expected, self.0.0) {
            (BlockFormat::BlockV1, CacheItemRepr::BlockV1(body)) => Ok(body),
            (BlockFormat::SplitColumnsBlock, CacheItemRepr::SplitBlock(view)) => {
                Ok(view.body_bytes())
            }
            (BlockFormat::BlockV1, CacheItemRepr::SplitBlock(_)) => Err(
                data_block_format_mismatch(BlockFormat::BlockV1, BlockFormat::SplitColumnsBlock),
            ),
            (BlockFormat::SplitColumnsBlock, CacheItemRepr::BlockV1(_)) => Err(
                data_block_format_mismatch(BlockFormat::SplitColumnsBlock, BlockFormat::BlockV1),
            ),
            (
                _,
                CacheItemRepr::RawBlock(_) | CacheItemRepr::Filter(_) | CacheItemRepr::Index(_),
            ) => Err(non_data_block_error()),
        }
    }

    pub(super) fn into_block_v1(self) -> Result<Bytes> {
        self.into_body_bytes(BlockFormat::BlockV1)
    }

    pub(super) fn into_split_columns(self) -> Result<Arc<SplitColumnsBlockView>> {
        match self.0.0 {
            CacheItemRepr::SplitBlock(view) => Ok(view),
            CacheItemRepr::BlockV1(_) => Err(data_block_format_mismatch(
                BlockFormat::SplitColumnsBlock,
                BlockFormat::BlockV1,
            )),
            CacheItemRepr::RawBlock(_) | CacheItemRepr::Filter(_) | CacheItemRepr::Index(_) => {
                Err(non_data_block_error())
            }
        }
    }
}

fn non_data_block_error() -> table::Error {
    table::Error::Other("data-block cache key resolved to a non-SST data block".to_owned())
}

fn data_block_format_mismatch(expected: BlockFormat, actual: BlockFormat) -> table::Error {
    table::Error::Other(format!(
        "SST data-block format mismatch: expected {expected:?}, got {actual:?}"
    ))
}
