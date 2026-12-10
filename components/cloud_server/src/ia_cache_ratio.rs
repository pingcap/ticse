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

//! Reads per-keyspace IA cache configs from keyspace config synced from PD.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use kvengine::ia::manager::{KeyspaceCacheConfigs, KeyspaceCacheGroups};
use pd_client::keyspace_config::KeyspaceConfigProvider;

/// Keyspace meta config key written by the control plane.
pub const KEYSPACE_CONFIG_IA_CACHE_RATIO: &str = "ia_cache_ratio";
/// Keyspace meta config keys written by the control plane.
const KEYSPACE_CONFIG_CLUSTER_ID: &str = "serverless_cluster_id";
const KEYSPACE_CONFIG_IS_BRANCH: &str = "serverless_is_branch";
const KEYSPACE_CONFIG_MAIN_CLUSTER_ID: &str = "serverless_main_cluster_id";

/// IA cache configs read from keyspace config: the `ia_cache_ratio` of each
/// keyspace, and cache groups of instances and their branches.
pub struct IaKeyspaceCacheConfigs {
    provider: Arc<KeyspaceConfigProvider>,
    /// Groups built by `run` from the synced configs, `None` before that.
    groups: Mutex<Option<Arc<KeyspaceCacheGroups>>>,
}

impl IaKeyspaceCacheConfigs {
    pub fn new(provider: Arc<KeyspaceConfigProvider>) -> Self {
        Self {
            provider,
            groups: Mutex::default(),
        }
    }

    /// Rebuilds the cache groups on each config change. IA reads them on every
    /// admission, so the rebuild, which scans all keyspaces, stays off the IA
    /// cache thread. Unchanged groups keep their `Arc`, which IA compares.
    pub async fn run(self: Arc<Self>) {
        let mut changes = self.provider.subscribe();
        loop {
            if self.provider.is_synced() {
                let groups = build_cache_groups(&self.provider.get_map());
                // Compare outside the lock that IA admissions take. This task
                // is the only writer.
                let current = self.groups.lock().unwrap().clone();
                if current.as_deref() != Some(&groups) {
                    *self.groups.lock().unwrap() = Some(Arc::new(groups));
                }
            }
            if changes.changed().await.is_err() {
                return;
            }
        }
    }
}

impl KeyspaceCacheConfigs for IaKeyspaceCacheConfigs {
    /// Synced once the groups are built from the synced configs, so IA never
    /// reconciles with the groups of a partial view.
    fn is_synced(&self) -> bool {
        self.groups.lock().unwrap().is_some()
    }

    /// An invalid value is logged and treated as unset.
    fn cache_ratio(&self, keyspace_id: u32) -> Option<f64> {
        let value = self
            .provider
            .get(keyspace_id, KEYSPACE_CONFIG_IA_CACHE_RATIO)?;
        match parse_ratio(&value) {
            Ok(ratio) => Some(ratio),
            Err(err) => {
                warn!("invalid IA keyspace cache ratio, using the global ratio";
                    "keyspace_id" => keyspace_id, "value" => value, "err" => err);
                None
            }
        }
    }

    fn cache_groups(&self) -> Arc<KeyspaceCacheGroups> {
        self.groups.lock().unwrap().clone().unwrap_or_default()
    }
}

/// Groups an instance with its branches, which read the same files. The
/// group key is the instance's cluster ID, which a branch records as its main
/// cluster ID. A keyspace whose cluster ID is not a non-zero u64 stays
/// ungrouped. The queue is the instance's keyspace, or the smallest member
/// keyspace once the instance is gone. A lone instance stays ungrouped. A
/// group caches at the ratio of its queue keyspace, so branches must not set
/// their own ratio.
fn build_cache_groups(configs: &HashMap<u32, HashMap<String, String>>) -> KeyspaceCacheGroups {
    // Group key -> (instance keyspace, member keyspaces).
    let mut members_by_key: HashMap<u64, (Option<u32>, Vec<u32>)> = HashMap::new();
    for (&keyspace_id, config) in configs {
        let is_branch = config
            .get(KEYSPACE_CONFIG_IS_BRANCH)
            .is_some_and(|value| value == "True");
        let key_name = if is_branch {
            KEYSPACE_CONFIG_MAIN_CLUSTER_ID
        } else {
            KEYSPACE_CONFIG_CLUSTER_ID
        };
        let Some(value) = config.get(key_name).filter(|value| !value.is_empty()) else {
            continue;
        };
        let Some(key) = value.parse::<u64>().ok().filter(|&key| key != 0) else {
            warn!("ignore IA cache group of a keyspace with an invalid cluster ID";
                "keyspace_id" => keyspace_id, "cluster_id" => value);
            continue;
        };
        let (instance, members) = members_by_key.entry(key).or_default();
        members.push(keyspace_id);
        if !is_branch {
            *instance = Some(instance.map_or(keyspace_id, |id| id.min(keyspace_id)));
        }
    }
    let mut groups = KeyspaceCacheGroups::default();
    for (key, (instance, members)) in members_by_key {
        if instance.is_some() && members.len() == 1 {
            continue;
        }
        // Safe: every entry has at least one member.
        let queue_id = instance.unwrap_or_else(|| *members.iter().min().unwrap());
        let queue_ratio = configs[&queue_id].get(KEYSPACE_CONFIG_IA_CACHE_RATIO);
        for member in members {
            let member_ratio = configs[&member].get(KEYSPACE_CONFIG_IA_CACHE_RATIO);
            if member_ratio.is_some() && member_ratio != queue_ratio {
                warn!("ignore IA cache ratio of a keyspace in a cache group";
                    "keyspace_id" => member, "ia_cache_ratio" => ?member_ratio,
                    "queue_keyspace_id" => queue_id, "queue_ia_cache_ratio" => ?queue_ratio);
            }
            groups.queue_ids.insert(member, queue_id);
        }
        groups.group_keys.insert(queue_id, key);
    }
    groups
}

/// A keyspace's share of the node cache grows with its ratio, so a ratio above
/// 1 (for example a percentage written as `50`) is rejected instead of letting
/// it take the capacity of other keyspaces.
fn parse_ratio(value: &str) -> Result<f64, String> {
    let ratio = value.trim().parse::<f64>().map_err(|err| err.to_string())?;
    if !(0.0..=1.0).contains(&ratio) {
        return Err(format!(
            "ia_cache_ratio must be between 0 and 1, got {ratio}"
        ));
    }
    Ok(ratio)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keyspace_config(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|&(key, value)| (key.to_owned(), value.to_owned()))
            .collect()
    }

    #[test]
    fn test_build_cache_groups_groups_instance_with_branches() {
        let instance = |cluster_id| keyspace_config(&[(KEYSPACE_CONFIG_CLUSTER_ID, cluster_id)]);
        let branch = |cluster_id, main_cluster_id| {
            keyspace_config(&[
                (KEYSPACE_CONFIG_CLUSTER_ID, cluster_id),
                (KEYSPACE_CONFIG_IS_BRANCH, "True"),
                (KEYSPACE_CONFIG_MAIN_CLUSTER_ID, main_cluster_id),
            ])
        };
        let configs = HashMap::from([
            // Instance 10 with branches 5 and 20.
            (10, instance("100")),
            (5, branch("101", "100")),
            (20, branch("102", "100")),
            // A lone instance and a keyspace without cluster config.
            (30, instance("300")),
            (
                31,
                keyspace_config(&[(KEYSPACE_CONFIG_IA_CACHE_RATIO, "0.1")]),
            ),
            // Branches 41 and 40 whose instance is gone.
            (41, branch("401", "400")),
            (40, branch("402", "400")),
            // A lone branch whose instance is gone.
            (50, branch("501", "500")),
            // Keyspaces whose cluster IDs are not u64 values.
            (60, instance("bran-xwxd7l3o6nhcfgsdxfphhshkni")),
            (61, branch("602", "0")),
        ]);

        let groups = build_cache_groups(&configs);

        let expected_queue_ids =
            HashMap::from([(10, 10), (5, 10), (20, 10), (41, 40), (40, 40), (50, 50)]);
        assert_eq!(groups.queue_ids, expected_queue_ids);
        let expected_group_keys = HashMap::from([(10, 100), (40, 400), (50, 500)]);
        assert_eq!(groups.group_keys, expected_group_keys);
    }

    #[test]
    fn test_parse_ratio_rejects_invalid_values() {
        assert_eq!(parse_ratio(" 0.5 "), Ok(0.5));
        assert_eq!(parse_ratio("0"), Ok(0.0));
        assert_eq!(parse_ratio("1"), Ok(1.0));
        for value in ["-1", "1.01", "50", "abc", "NaN", "inf", ""] {
            assert!(parse_ratio(value).is_err(), "{}", value);
        }
    }
}
