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

use kvengine::ia::manager::{KeyspaceCacheConfigs, KeyspaceCacheGroups, KeyspaceCacheSnapshot};
use pd_client::keyspace_config::KeyspaceConfigProvider;

/// Keyspace meta config keys written by the control plane.
pub const KEYSPACE_CONFIG_IA_CACHE_RATIO: &str = "ia_cache_ratio";
const KEYSPACE_CONFIG_CLUSTER_ID: &str = "serverless_cluster_id";
const KEYSPACE_CONFIG_IS_BRANCH: &str = "serverless_is_branch";
const KEYSPACE_CONFIG_MAIN_CLUSTER_ID: &str = "serverless_main_cluster_id";

/// IA cache configs read from keyspace config: the `ia_cache_ratio` of each
/// keyspace, and cache groups of instances and their branches.
pub struct IaKeyspaceCacheConfigs {
    provider: Arc<KeyspaceConfigProvider>,
    snapshot: Mutex<Option<KeyspaceCacheSnapshot>>,
}

impl IaKeyspaceCacheConfigs {
    pub fn new(provider: Arc<KeyspaceConfigProvider>) -> Self {
        Self {
            provider,
            snapshot: Mutex::default(),
        }
    }

    /// Rebuilds the cache groups on each config change. IA reads them on every
    /// admission, so the rebuild, which scans all keyspaces, stays off the IA
    /// cache thread. Unchanged groups keep their `Arc`, which IA compares.
    pub async fn run(self: Arc<Self>) {
        let mut changes = self.provider.subscribe();
        loop {
            if self.provider.is_synced() {
                let (mut map, retired) = self.provider.get_map_and_retired();
                map.retain(|id, _| !retired.contains(id));
                let groups = build_cache_groups(&map);
                let current = self.cache_groups();
                let groups = if *current == groups {
                    current
                } else {
                    Arc::new(groups)
                };
                let mut ratios = HashMap::new();
                for (id, config) in map {
                    let Some(value) = config.get(KEYSPACE_CONFIG_IA_CACHE_RATIO) else {
                        continue;
                    };
                    match parse_ratio(value) {
                        Ok(ratio) => {
                            ratios.insert(id, ratio);
                        }
                        Err(err) => {
                            warn!("invalid IA keyspace cache ratio, using the global ratio";
                            "keyspace_id" => id, "value" => value, "err" => err)
                        }
                    }
                }
                // Retired keyspaces may still have local shards before GC
                // finishes; pin their ratio to 0 so they do not fall back to
                // the global ratio and steal disk budget from active keyspaces.
                for id in retired {
                    ratios.insert(id, 0.0);
                }
                // Drop the old map outside the admission lock.
                let old = self
                    .snapshot
                    .lock()
                    .unwrap()
                    .replace(KeyspaceCacheSnapshot {
                        groups,
                        ratios: Arc::new(ratios),
                    });
                drop(old);
            }
            if changes.changed().await.is_err() {
                return;
            }
        }
    }
}

impl KeyspaceCacheConfigs for IaKeyspaceCacheConfigs {
    fn snapshot(&self) -> Option<KeyspaceCacheSnapshot> {
        self.snapshot.lock().unwrap().clone()
    }

    fn cache_groups(&self) -> Arc<KeyspaceCacheGroups> {
        self.snapshot
            .lock()
            .unwrap()
            .as_ref()
            .map(|s| s.groups.clone())
            .unwrap_or_default()
    }
}

/// Groups an instance with its branches, which read the same files. The
/// group key is the instance's cluster ID, which a branch records as its main
/// cluster ID. A keyspace whose cluster ID is not a non-zero u64 stays
/// ungrouped. The queue is the instance's keyspace, or the smallest member
/// keyspace once the instance is gone. A lone instance stays ungrouped. A
/// group caches at the ratio of its current queue owner, so branches should not
/// set their own ratio.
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

    mod reconnect {
        use std::time::Duration;

        use futures::{FutureExt, StreamExt, stream};
        use kvengine::{
            dfs::InMemFs,
            ia::{
                manager::IaManager,
                util::{IaCapacity, IaManagerOptionsBuilder},
            },
            metrics::ENGINE_IA_KEYSPACE_MAIN_QUEUE_CAPACITY,
            stats::StoreUsageStats,
        };
        use kvproto::keyspacepb::KeyspaceMeta;
        use pd_client::{KeyspacesStream, PdClient, PdFuture};

        use super::*;

        struct Snapshot(&'static str, bool);
        impl security::GetSecurityManager for Snapshot {}
        impl PdClient for Snapshot {
            fn watch_keyspaces(&self) -> PdFuture<KeyspacesStream> {
                let mut batch: Vec<_> = [841, 842, 843, 844]
                    .iter()
                    .map(|&id| {
                        let mut meta = KeyspaceMeta::default();
                        meta.set_id(id);
                        meta.mut_config()
                            .insert(KEYSPACE_CONFIG_IA_CACHE_RATIO.into(), self.0.into());
                        meta
                    })
                    .collect();
                if self.1 {
                    batch[0]
                        .mut_config()
                        .insert(KEYSPACE_CONFIG_CLUSTER_ID.into(), "123".into());
                }
                let mut branch = KeyspaceMeta::default();
                branch.set_id(845);
                branch.set_config(keyspace_config(&[
                    (KEYSPACE_CONFIG_IS_BRANCH, "True"),
                    (KEYSPACE_CONFIG_MAIN_CLUSTER_ID, "123"),
                ]));
                batch.push(branch);
                let stream = stream::iter(vec![Ok(batch)])
                    .chain(stream::pending())
                    .boxed();
                Box::pin(async move { Ok(stream) })
            }
        }

        // Drive one full WatchKeyspaces response through the real provider and
        // group publisher. Dropping the pending watch models a disconnected stream.
        fn subscribe(configs: &Arc<IaKeyspaceCacheConfigs>, ratio: &'static str) {
            let watch = configs
                .provider
                .clone()
                .run(Arc::new(Snapshot(ratio, false)));
            assert!(watch.now_or_never().is_none());
            assert!(configs.clone().run().now_or_never().is_none());
            assert!(configs.snapshot().is_some());
        }

        #[test]
        fn test_running_publisher_moves_branch_and_ratio_in_one_snapshot() {
            let configs = Arc::new(IaKeyspaceCacheConfigs::new(Arc::default()));
            let mut publisher = Box::pin(configs.clone().run());
            assert!(publisher.as_mut().now_or_never().is_none());
            let publish = |ratio, has_parent| {
                let watch = configs
                    .provider
                    .clone()
                    .run(Arc::new(Snapshot(ratio, has_parent)));
                assert!(watch.now_or_never().is_none());
            };
            publish("0.1", false);
            assert!(publisher.as_mut().now_or_never().is_none());
            let before = configs.snapshot().unwrap();
            publish("0.75", true);
            assert!(publisher.as_mut().now_or_never().is_none());
            let after = configs.snapshot().unwrap();
            assert_eq!(after.groups.queue_ids[&845], 841);
            assert_eq!(after.ratios[&841], 0.75);
            assert_eq!(before.groups.queue_ids[&845], 845);
            assert_eq!(before.ratios[&841], 0.1);
        }

        #[test]
        fn test_invalid_pd_update_drops_override_without_mutating_old_snapshot() {
            let configs = Arc::new(IaKeyspaceCacheConfigs::new(Arc::default()));
            assert!(configs.snapshot().is_none());
            subscribe(&configs, "0.1");
            let old = configs.snapshot().unwrap();
            assert_eq!(old.groups.queue_ids[&845], 845);
            assert!(!old.ratios.contains_key(&845));
            subscribe(&configs, "NaN");
            let invalid = configs.snapshot().unwrap();
            assert!(invalid.ratios.is_empty());
            assert!(Arc::ptr_eq(&old.groups, &invalid.groups));
            subscribe(&configs, "0");
            assert_eq!(configs.snapshot().unwrap().ratios[&841], 0.0);
            assert!(invalid.ratios.is_empty());
            assert_eq!(old.ratios[&841], 0.1);
        }

        struct Reconnect {
            configs: Arc<IaKeyspaceCacheConfigs>,
            pending: Mutex<Option<&'static str>>,
        }
        impl KeyspaceCacheConfigs for Reconnect {
            fn snapshot(&self) -> Option<KeyspaceCacheSnapshot> {
                let snapshot = self.configs.snapshot()?;
                // Publish the new map after acquisition but before the manager
                // reads either ratio. Both values must still come from the old map.
                if let Some(next) = self.pending.lock().unwrap().take() {
                    subscribe(&self.configs, next);
                    assert!(Arc::ptr_eq(&snapshot.groups, &self.cache_groups()));
                }
                Some(snapshot)
            }

            fn cache_groups(&self) -> Arc<KeyspaceCacheGroups> {
                self.configs.cache_groups()
            }
        }

        #[test]
        fn test_pd_snapshot_is_atomic() {
            check_snapshot([841, 842], "0", "1", 0);
        }

        #[test]
        fn test_pd_product_tiers() {
            check_snapshot([843, 844], "0.1", "0.75", 10);
        }

        fn check_snapshot(ids: [u32; 2], old: &'static str, new: &'static str, initial: i64) {
            let gib = 1_u64 << 30;
            for reconnect in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let options = IaManagerOptionsBuilder::default()
                    .capacity(IaCapacity::MemoryAndDiskCap(
                        100_u64.into(),
                        vec![dir.path().to_path_buf()],
                        (100 * gib).into(),
                    ))
                    .segment_size(1)
                    .dfs_concurrency(1, 1)
                    .dynamic_capacity(true)
                    .keyspace_isolation(true)
                    .build()
                    .unwrap();
                let rt = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(1)
                    .enable_all()
                    .build()
                    .unwrap();
                let handle = rt.handle().clone();
                let mgr =
                    IaManager::new(options, Arc::new(InMemFs::new()), None, rt.into()).unwrap();
                let flush = || {
                    handle
                        .block_on(mgr.flush_tasks(Duration::from_secs(5)))
                        .unwrap()
                };
                mgr.restore_segment_keyspaces([]).unwrap();
                flush();
                let configs = Arc::new(IaKeyspaceCacheConfigs::new(Arc::default()));
                // T1: Both keyspaces start with the same ratio.
                subscribe(&configs, old);
                let source = Arc::new(Reconnect {
                    configs: configs.clone(),
                    pending: Mutex::new(None),
                });
                mgr.set_keyspace_cache_configs(source.clone()).unwrap();
                let mut stats = StoreUsageStats::default();
                stats.ia_data_size_by_keyspace = HashMap::from(ids.map(|id| (id, 100 * gib)));
                let reconcile = || {
                    mgr.notify_data_sizes(&stats, 0, 0).unwrap();
                    flush();
                    ids.map(|id| {
                        ENGINE_IA_KEYSPACE_MAIN_QUEUE_CAPACITY
                            .with_label_values(&[&id.to_string()])
                            .get()
                    })
                };
                // A missing queue need not reset a previous test's metric.
                for id in ids {
                    ENGINE_IA_KEYSPACE_MAIN_QUEUE_CAPACITY
                        .with_label_values(&[&id.to_string()])
                        .set(0);
                }
                assert_eq!(reconcile(), [initial * gib as i64; 2]);
                if reconnect {
                    *source.pending.lock().unwrap() = Some(new);
                } else {
                    subscribe(&configs, new);
                }
                let first = reconcile();
                // T3: Every later lookup sees the same complete snapshot.
                let mut last = first;
                for _ in 0..100 {
                    last = reconcile();
                }
                let expected = if reconnect { initial } else { 50 };
                assert_eq!(first, [expected * gib as i64; 2]);
                assert_eq!(last, [(50 * gib) as i64; 2]);
            }
        }
    }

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
    fn test_retired_parent_hands_off_queue_owner_and_ratio_to_branches() {
        use futures::{FutureExt, StreamExt, stream};
        use kvproto::keyspacepb::{KeyspaceMeta, KeyspaceState};
        use pd_client::{KeyspacesStream, PdClient, PdFuture};

        struct Batches(Vec<Vec<KeyspaceMeta>>);
        impl security::GetSecurityManager for Batches {}
        impl PdClient for Batches {
            fn watch_keyspaces(&self) -> PdFuture<KeyspacesStream> {
                let items: Vec<_> = self.0.iter().cloned().map(Ok).collect();
                let s = stream::iter(items).chain(stream::pending()).boxed();
                Box::pin(async move { Ok(s) })
            }
        }

        let make_meta = |id: u32, state: KeyspaceState, cfg: &[(&str, &str)]| {
            let mut m = KeyspaceMeta::default();
            m.set_id(id);
            m.set_state(state);
            m.set_config(keyspace_config(cfg));
            m
        };
        let parent_cfg = [
            (KEYSPACE_CONFIG_CLUSTER_ID, "100"),
            (KEYSPACE_CONFIG_IA_CACHE_RATIO, "0.8"),
        ];
        let branch_a_cfg = [
            (KEYSPACE_CONFIG_CLUSTER_ID, "101"),
            (KEYSPACE_CONFIG_IS_BRANCH, "True"),
            (KEYSPACE_CONFIG_MAIN_CLUSTER_ID, "100"),
            (KEYSPACE_CONFIG_IA_CACHE_RATIO, "0.25"),
        ];
        let branch_b_cfg = [
            (KEYSPACE_CONFIG_CLUSTER_ID, "102"),
            (KEYSPACE_CONFIG_IS_BRANCH, "True"),
            (KEYSPACE_CONFIG_MAIN_CLUSTER_ID, "100"),
        ];

        let configs = Arc::new(IaKeyspaceCacheConfigs::new(Arc::default()));
        let mut publisher = Box::pin(configs.clone().run());
        assert!(publisher.as_mut().now_or_never().is_none());

        // Live incremental transition: first publish parent 10 as group owner
        // with ratio 0, then tombstone parent 10 while PD retains its cluster
        // ID and ratio.
        let (tx, rx) = futures::channel::mpsc::unbounded();
        struct ChannelPd(Mutex<Option<KeyspacesStream>>);
        impl security::GetSecurityManager for ChannelPd {}
        impl PdClient for ChannelPd {
            fn watch_keyspaces(&self) -> PdFuture<KeyspacesStream> {
                let stream = self.0.lock().unwrap().take().unwrap();
                Box::pin(async move { Ok(stream) })
            }
        }
        let mut watch = Box::pin(
            configs
                .provider
                .clone()
                .run(Arc::new(ChannelPd(Mutex::new(Some(rx.boxed()))))),
        );
        tx.unbounded_send(Ok(vec![
            make_meta(10, KeyspaceState::Enabled, &parent_cfg),
            make_meta(20, KeyspaceState::Enabled, &branch_a_cfg),
            make_meta(30, KeyspaceState::Enabled, &branch_b_cfg),
        ]))
        .unwrap();
        assert!(watch.as_mut().now_or_never().is_none());
        assert!(publisher.as_mut().now_or_never().is_none());
        let before_tombstone = configs.snapshot().unwrap();
        assert_eq!(before_tombstone.groups.queue_ids[&10], 10);
        assert_eq!(before_tombstone.groups.queue_ids[&20], 10);
        assert_eq!(before_tombstone.groups.queue_ids[&30], 10);
        assert_eq!(before_tombstone.ratios[&10], 0.8);

        tx.unbounded_send(Ok(vec![
            make_meta(10, KeyspaceState::Tombstone, &parent_cfg),
            make_meta(40, KeyspaceState::Tombstone, &[]),
        ]))
        .unwrap();
        assert!(watch.as_mut().now_or_never().is_none());
        assert!(publisher.as_mut().now_or_never().is_none());
        let after_tombstone = configs.snapshot().unwrap();
        assert_eq!(after_tombstone.groups.queue_ids.get(&10), None);
        assert_eq!(after_tombstone.groups.queue_ids[&20], 20);
        assert_eq!(after_tombstone.groups.queue_ids[&30], 20);
        assert_eq!(after_tombstone.ratios.get(&10), Some(&0.0));
        assert_eq!(after_tombstone.ratios.get(&40), Some(&0.0));
        assert_eq!(after_tombstone.ratios[&20], 0.25);

        // Reconnect snapshot: Archived parent retaining config and a configless
        // archived keyspace are both excluded from grouping and pinned to 0.
        let reconnect = Arc::new(Batches(vec![vec![
            make_meta(10, KeyspaceState::Archived, &parent_cfg),
            make_meta(20, KeyspaceState::Enabled, &branch_a_cfg),
            make_meta(30, KeyspaceState::Enabled, &branch_b_cfg),
            make_meta(40, KeyspaceState::Archived, &[]),
        ]]));
        assert!(
            configs
                .provider
                .clone()
                .run(reconnect)
                .now_or_never()
                .is_none()
        );
        assert!(publisher.as_mut().now_or_never().is_none());
        let after_reconnect = configs.snapshot().unwrap();
        assert_eq!(after_reconnect.groups.queue_ids.get(&10), None);
        assert_eq!(after_reconnect.groups.queue_ids[&20], 20);
        assert_eq!(after_reconnect.groups.queue_ids[&30], 20);
        assert_eq!(after_reconnect.ratios.get(&10), Some(&0.0));
        assert_eq!(after_reconnect.ratios.get(&40), Some(&0.0));
        assert_eq!(after_reconnect.ratios[&20], 0.25);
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
