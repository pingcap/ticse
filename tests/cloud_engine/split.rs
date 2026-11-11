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

use std::time::Duration;

use futures::executor::block_on;
use pd_client::PdClient;
use test_cloud_server::{ServerCluster, alloc_node_id_vec};
use tikv_util::codec::bytes::encode_bytes;

use crate::i_to_key;

#[test]
fn test_split_regions_exceed_limit() {
    const SPLIT_REGION_MAX_KEYS: usize = 64;

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, conf| {
        conf.raft_store.split_region_max_keys = SPLIT_REGION_MAX_KEYS;
    });
    cluster.wait_region_replicated(&[], 3);
    let pd_client = cluster.get_pd_client();

    {
        let split_keys: Vec<Vec<u8>> = (0..=SPLIT_REGION_MAX_KEYS)
            .map(|i| encode_bytes(&i_to_key(i)))
            .collect();
        let (region_ids, percent) =
            block_on(pd_client.split_regions_opt(split_keys, Duration::from_secs(3), 1)).unwrap();
        assert!(region_ids.is_empty());
        assert_eq!(percent, 0);
    }

    {
        let split_keys: Vec<Vec<u8>> = (0..SPLIT_REGION_MAX_KEYS)
            .map(|i| encode_bytes(&i_to_key(i)))
            .collect();
        let region_ids =
            block_on(pd_client.split_regions_with_retry(split_keys, Duration::from_secs(60)))
                .unwrap();
        assert!(!region_ids.is_empty());
    }

    cluster.stop();
}
