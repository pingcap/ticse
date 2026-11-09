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

mod brute_force;
mod brute_force_cond;
mod delta;
mod index;
mod index_columnar;
mod join;
mod misc;

pub use brute_force::*;
pub use brute_force_cond::*;
pub use delta::*;
pub use index::*;
pub use index_columnar::*;
pub use join::*;
pub use misc::*;

#[inline]
fn effective_top_k(query: &clara_fts::Query) -> Option<usize> {
    if query.info().get_query_type() != tipb::FtsQueryType::FtsQueryTypeWithScore {
        return None;
    }
    let top_k = query.info().get_top_k() as usize;
    if top_k == 0 { None } else { Some(top_k) }
}
