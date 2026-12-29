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

//! Stateful backup operations; cases own resource setup and scenario values.

pub mod archive;

use std::sync::Arc;

use api_version::ApiV2;
use kvengine::{ShardMeta, dfs::Dfs};
use kvproto::metapb::Region;
use rfstore::store::{
    initial_change_set, initial_region,
    raft_log_backup::testing::worker::{Exporter, leader},
};
use test_pd_client::TestPdClient;
use txn_types::Key;

/// Creates a default-keyspace Region eligible for export.
pub fn region(id: u64) -> (Region, ShardMeta) {
    let mut region = initial_region(1, id, id);
    let end = ApiV2::get_keyspace_end_by_id(0);
    region.set_end_key(Key::from_raw(&end).into_encoded());
    let mut cs = initial_change_set(id, region.get_region_epoch().version).change_set;
    cs.mut_snapshot().set_outer_end(end);
    (region, ShardMeta::new(1, &cs))
}

/// Runs the production export worker against the restore test's storage.
pub fn exporter<'a>(dfs: Arc<dyn Dfs>, regions: impl IntoIterator<Item = &'a Region>) -> Exporter {
    Exporter::new(
        dfs,
        Arc::new(TestPdClient::new(7, false)),
        1,
        &Default::default(),
        regions.into_iter().map(leader).collect(),
        [0],
    )
}
