// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Opaque values shared between the SST block cache and block readers.

use std::{mem, sync::Arc};

use bytes::Bytes;
use xorf::BinaryFuse8;

use super::{BlockFormat, sstable::Index};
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
    RawBlock(Bytes),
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
            CacheItemRepr::RawBlock(bytes) => Some(bytes),
            CacheItemRepr::Filter(_) | CacheItemRepr::Index(_) => None,
        }
    }

    pub(super) fn from_filter(filter: BinaryFuse8) -> Self {
        Self(CacheItemRepr::Filter(Arc::new(filter)))
    }

    pub(super) fn into_filter(self) -> Option<Arc<BinaryFuse8>> {
        match self.0 {
            CacheItemRepr::Filter(filter) => Some(filter),
            CacheItemRepr::RawBlock(_) | CacheItemRepr::Index(_) => None,
        }
    }

    pub(super) fn from_index(index: Index) -> Self {
        Self(CacheItemRepr::Index(Arc::new(index)))
    }

    pub(super) fn into_index(self) -> Option<Arc<Index>> {
        match self.0 {
            CacheItemRepr::Index(index) => Some(index),
            CacheItemRepr::RawBlock(_) | CacheItemRepr::Filter(_) => None,
        }
    }

    pub(super) fn payload_size(&self) -> usize {
        match &self.0 {
            CacheItemRepr::RawBlock(bytes) => bytes.len(),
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
    /// cheap to decode.
    pub(super) fn prepare(format: BlockFormat, body: Bytes) -> Result<Self> {
        match format {
            BlockFormat::BlockV1 => Ok(Self(CacheItem::from_raw_block(body))),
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
            (BlockFormat::BlockV1, CacheItemRepr::RawBlock(body)) => Ok(body),
            (_, CacheItemRepr::Filter(_) | CacheItemRepr::Index(_)) => Err(non_data_block_error()),
        }
    }

    pub(super) fn into_block_v1(self) -> Result<Bytes> {
        match self.0.0 {
            CacheItemRepr::RawBlock(body) => Ok(body),
            CacheItemRepr::Filter(_) | CacheItemRepr::Index(_) => Err(non_data_block_error()),
        }
    }
}

fn non_data_block_error() -> table::Error {
    table::Error::Other("data-block cache key resolved to non-data metadata".to_owned())
}
