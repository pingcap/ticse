// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Complete a keyspace range using only successfully requested Region coverage.

use std::{
    collections::BTreeMap,
    ops::Bound::{Excluded, Included, Unbounded},
};

use async_trait::async_trait;
use futures::{StreamExt, stream::FuturesUnordered};
use kvproto::metapb::{Region, Store};
use pd_client::util::get_all_stores_except_tiflash_async;

use super::RaftGroupBackupClient;
use crate::{
    error::{Error, Result},
    region_scan::keyspace_region_range,
};

/// Returns successful coverage; the client owns retry policy.
#[async_trait]
pub trait RangeOperation: Sync {
    type Output: Send;
    /// Returns successful, self-described Regions intersecting the encoded
    /// ranges. Each returned Region retains its complete, unclipped range.
    async fn request_batch(
        &self,
        client: &RaftGroupBackupClient,
        store: &Store,
        ranges: &[(Vec<u8>, Vec<u8>)],
    ) -> Result<Vec<(Region, Self::Output)>>;
}

/// Successfully requested, disjoint Regions, ordered by start key.
struct RegionTree<T>(BTreeMap<Vec<u8>, (Region, T)>);

impl<T> RegionTree<T> {
    fn insert(&mut self, region: Region, output: T) {
        // Existing Regions do not overlap, so only the immediate predecessor
        // can overlap while starting before the new Region.
        let predecessor = self
            .0
            .range::<[u8], _>((Unbounded, Excluded(region.start_key.as_slice())))
            .next_back()
            .filter(|(_, (old, _))| old.end_key > region.start_key)
            .map(|(key, _)| key.clone());
        let overlap_start = predecessor.as_ref().unwrap_or(&region.start_key);
        let overlaps = (Included(overlap_start), Excluded(&region.end_key));
        // Stores can observe different split/merge epochs in the same round.
        // A late result from an older topology must not replace newer coverage.
        if self
            .0
            .range::<Vec<u8>, _>(overlaps)
            .any(|(_, (old, _))| old.get_region_epoch().version > region.get_region_epoch().version)
        {
            return;
        }
        self.0.extract_if(overlaps, |_, _| true).for_each(drop);
        self.0.insert(region.start_key.clone(), (region, output));
    }

    fn missing_ranges(&self, start: &[u8], end: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut missing = Vec::new();
        let mut covered = start;
        for (region, _) in self.0.values() {
            if covered < region.start_key.as_slice() {
                missing.push((covered.to_vec(), region.start_key.clone()));
            }
            covered = &region.end_key;
        }
        if covered < end {
            missing.push((covered.to_vec(), end.to_vec()));
        }
        missing
    }
}

impl RaftGroupBackupClient {
    /// Retains successful coverage across retry rounds and topology changes.
    pub(crate) async fn request_keyspace<O: RangeOperation>(
        &self,
        keyspace_id: u32,
        operation: &O,
    ) -> Result<Vec<(Region, O::Output)>> {
        let (start, end) = keyspace_region_range(keyspace_id);
        let config = &self.config;
        tokio::time::timeout(config.timeout, async {
            let mut tree = RegionTree(BTreeMap::new());
            let mut retries = 0;
            loop {
                let missing = tree.missing_ranges(&start, &end);
                if missing.is_empty() {
                    return Ok(tree.0.into_values().collect());
                }
                let stores =
                    get_all_stores_except_tiflash_async(self.pd_client.as_ref(), true).await?;
                let mut batches = stores
                    .iter()
                    .map(|store| operation.request_batch(self, store, &missing))
                    .collect::<FuturesUnordered<_>>();
                let mut last_error = None;
                while let Some(batch) = batches.next().await {
                    let regions = match batch {
                        Ok(regions) => regions,
                        Err(error) if self.retryable_error(&error) => {
                            last_error = Some(error);
                            continue;
                        }
                        Err(error) => return Err(error),
                    };
                    for (region, output) in regions {
                        if region.start_key < start
                            || region.end_key > end
                            || region.start_key >= region.end_key
                        {
                            return Err(Error::RangeRequestFailed(format!(
                                "region {} is outside keyspace {keyspace_id}",
                                region.id
                            )));
                        }
                        let index = missing.partition_point(|(_, end)| *end <= region.start_key);
                        if missing
                            .get(index)
                            .is_none_or(|(start, _)| *start >= region.end_key)
                        {
                            return Err(Error::RangeRequestFailed(format!(
                                "region {} does not intersect the requested ranges",
                                region.id
                            )));
                        }
                        tree.insert(region, output);
                    }
                }
                if tree.missing_ranges(&start, &end).is_empty() {
                    return Ok(tree.0.into_values().collect());
                }
                if retries >= config.max_retries {
                    return Err(last_error.unwrap_or_else(|| Error::RangeRequestFailed(format!(
                        "keyspace {keyspace_id} range request incomplete after {retries} retries"
                    ))));
                }
                retries += 1;
                tokio::time::sleep(config.retry_interval).await;
            }
        })
        .await
        .map_err(|_| {
            Error::RangeRequestFailed(format!(
                "keyspace {keyspace_id} range request timed out; partial changes may have applied"
            ))
        })?
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use proptest::prelude::*;
    use test_pd_client::TestPdClient;
    use txn_types::Key;

    use super::*;
    use crate::raft_group_backup::{
        RaftGroupBackupClientConfig, testing::range_request::RangeRequests,
    };

    #[tokio::test]
    async fn test_partial_success_requests_only_uncovered_regions() {
        let [first, second] = test_regions();
        let mut requests = range_requests();
        requests.store(1, &[], [vec![first], vec![second.clone()]]);
        assert_eq!(requests.run().await, vec![1, 2]);
        assert_eq!(
            requests.requests(),
            vec![
                (1, vec![keyspace_region_range(1)]),
                (1, vec![(second.start_key, second.end_key)]),
            ]
        );
    }

    #[tokio::test]
    async fn test_successful_responses_allow_reordering_and_duplicates() {
        let [first, second] = test_regions();
        let mut requests = range_requests();
        let response = vec![second.clone(), first, second];
        requests.store(1, &[], [response.clone()]);
        requests.store(2, &[], [response]);
        requests.store(3, &[("engine", "tiflash")], []);
        assert_eq!(requests.run().await, vec![1, 2]);
        assert_eq!(
            requests.requests(),
            vec![
                (1, vec![keyspace_region_range(1)]),
                (2, vec![keyspace_region_range(1)]),
            ]
        );
    }

    #[test]
    fn test_late_parent_does_not_replace_newer_split_coverage() {
        let mut tree = RegionTree(BTreeMap::new());
        let mut parent = Region {
            id: 1,
            start_key: b"a".to_vec(),
            end_key: b"z".to_vec(),
            ..Default::default()
        };
        parent.mut_region_epoch().version = 1;
        tree.insert(parent.clone(), ());
        let mut child = Region {
            id: 2,
            start_key: b"m".to_vec(),
            end_key: b"z".to_vec(),
            ..Default::default()
        };
        child.mut_region_epoch().version = 2;
        tree.insert(child, ());
        tree.insert(parent, ());
        assert_eq!(
            tree.missing_ranges(b"a", b"z"),
            vec![(b"a".to_vec(), b"m".to_vec())]
        );
        assert_eq!(tree.0.len(), 1);
    }

    proptest! {
        #[test]
        fn test_region_replacement_and_gaps_match_coverage(
            ranges in prop::collection::vec((0u8..32, 1u8..33), 1..100),
        ) {
            let mut tree = RegionTree(BTreeMap::new());
            let mut expected = Vec::<(u8, u8, usize)>::new();
            for (output, (a, b)) in ranges.into_iter().enumerate() {
                let (start, end) = (a.min(b), a.max(b));
                if start == end {
                    continue;
                }
                // Model whole-Region replacement independently of the tree index.
                expected.retain(|&(old_start, old_end, _)| {
                    !(start..end).any(|key| (old_start..old_end).contains(&key))
                });
                expected.push((start, end, output));
                expected.sort_unstable();
                let region = Region {
                    start_key: vec![start],
                    end_key: vec![end],
                    ..Default::default()
                };
                tree.insert(region, output);
                let actual: Vec<_> = tree.0.values().map(|(region, output)| {
                    (region.start_key[0], region.end_key[0], *output)
                }).collect();
                prop_assert_eq!(&actual, &expected);

                let missing = tree.missing_ranges(&[0], &[33]);
                for key in 0..33 {
                    let covered = expected.iter().any(|&(start, end, _)| {
                        (start..end).contains(&key)
                    });
                    let gap = missing.iter().any(|(start, end)| {
                        (start[0]..end[0]).contains(&key)
                    });
                    prop_assert_eq!(gap, !covered);
                }
            }
        }
    }

    fn range_requests() -> RangeRequests {
        let pd = Arc::new(TestPdClient::new(42, false));
        pd.set_bootstrap(true);
        RangeRequests::new(
            pd,
            RaftGroupBackupClientConfig {
                timeout: Duration::from_secs(5),
                retry_interval: Duration::ZERO,
                ..Default::default()
            },
            1,
        )
    }
    /// Two adjacent Regions covering the fixture keyspace.
    pub fn test_regions() -> [Region; 2] {
        let (start, end) = keyspace_region_range(1);
        let middle = Key::from_raw(b"x\0\0\x01m").into_encoded();
        [(1, start, middle.clone()), (2, middle, end)].map(|(id, start_key, end_key)| Region {
            id,
            start_key,
            end_key,
            ..Default::default()
        })
    }
}
