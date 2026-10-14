// Copyright 2025 PingCAP, Inc.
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

use std::{ops::Deref, sync::Arc};

use quick_cache::sync::Cache;
use tikv_util::config::AbsoluteOrPercentSize;

use crate::table::columnar::ColumnarFile;

#[derive(Clone)]
pub struct ColumnarFileCache {
    cache: Arc<Cache<u64, ColumnarFile, ColumnarFileCacheWeighter>>,
}

impl Deref for ColumnarFileCache {
    type Target = Cache<u64, ColumnarFile, ColumnarFileCacheWeighter>;
    fn deref(&self) -> &Self::Target {
        &self.cache
    }
}

impl ColumnarFileCache {
    // NOTE: The `capacity` is not accurate. We use items_capacity to limit the
    // cache usage.
    pub fn new(items_capacity: usize, capacity: u64) -> Self {
        Self {
            cache: Arc::new(Cache::with_weighter(
                items_capacity,
                capacity,
                ColumnarFileCacheWeighter {},
            )),
        }
    }
}

#[derive(Clone)]
pub struct ColumnarFileCacheWeighter;

impl quick_cache::Weighter<u64, ColumnarFile> for ColumnarFileCacheWeighter {
    fn weight(&self, _: &u64, file: &ColumnarFile) -> u64 {
        // NOTE: The mem_size is not accurate.
        file.mem_size()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct ColumnarFileCacheConfig {
    pub cache_size: usize,
    pub cache_cap: AbsoluteOrPercentSize,
}

impl Default for ColumnarFileCacheConfig {
    fn default() -> Self {
        Self {
            cache_size: 4096,
            cache_cap: AbsoluteOrPercentSize::Percent(1.0),
        }
    }
}
