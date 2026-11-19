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

mod cache;
mod compact;
mod dedicated_file;
mod delta_cache;
mod iter;
mod level;
mod options;
mod packed_file;
mod reader;
mod stats;
mod util;

#[cfg(any(test, feature = "testexport"))]
#[cfg_attr(feature = "testexport", allow(unused))]
pub mod test_util;

pub use cache::*;
pub use compact::*;
pub use dedicated_file::*;
pub use delta_cache::*;
pub use iter::*;
pub use level::*;
pub use options::*;
pub use packed_file::*;
pub use reader::*;
pub use stats::FtsRuntimeStats;
pub(crate) use stats::{FtsMergeMvccReader, FtsQueryStatsReader, FtsUnindexedReader, elapsed_ns};
