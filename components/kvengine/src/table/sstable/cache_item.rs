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

//! Immutable values shared between the SST block cache and block readers.

use std::{mem, sync::Arc};

use bytes::Bytes;
use xorf::BinaryFuse8;

use super::sstable::Index;
use crate::table::table::{self, Result};

/// A cache value whose backing representation stays private to this module.
///
/// The wrapper adds no allocation, tag, or reference-counting layer.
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

/// An immutable data-block owner transferred from the cache to a reader.
///
/// The existing `Bytes` owner keeps the body valid after cache eviction.
/// Turning this handle into a block reader does not copy the body or add an
/// allocation.
#[repr(transparent)]
pub(super) struct DataBlockHandle(CacheItem);

impl DataBlockHandle {
    pub(super) fn from_cache_item(item: CacheItem) -> Self {
        Self(item)
    }

    pub(super) fn into_block_v1(self) -> Result<Bytes> {
        self.0.into_raw_block().ok_or_else(|| {
            table::Error::Other("data-block cache key resolved to non-data metadata".to_owned())
        })
    }
}
