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
pub(super) trait RangeOperation: Sync {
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
    pub(super) async fn request_keyspace<O: RangeOperation>(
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
    use std::{
        sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use kvproto::pdpb;
    use pd_client::{PdClient, PdFuture};
    use proptest::prelude::*;
    use security::{GetSecurityManager, SecurityManager};
    use txn_types::Key;

    use super::{super::RaftGroupBackupClientConfig, *};

    #[derive(Default)]
    struct TestPd {
        security_mgr: Arc<SecurityManager>,
        stores: Vec<Store>,
        store_lookups: AtomicUsize,
    }

    impl GetSecurityManager for TestPd {
        fn get_security_mgr(&self) -> Arc<SecurityManager> {
            self.security_mgr.clone()
        }
    }

    impl PdClient for TestPd {
        fn get_cluster_id(&self) -> pd_client::Result<u64> {
            Ok(42)
        }

        fn scan_regions(&self, _: Vec<u8>, _: Vec<u8>, _: usize) -> PdFuture<Vec<pdpb::Region>> {
            panic!("range requests must discover regions on stores");
        }

        fn get_all_stores_async(&self, _: bool) -> PdFuture<Vec<Store>> {
            self.store_lookups.fetch_add(1, Ordering::Relaxed);
            let result = Ok(self.stores.clone());
            Box::pin(async move { result })
        }
    }

    fn test_pd() -> TestPd {
        TestPd {
            stores: vec![Store {
                id: 1,
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    fn client(pd: Arc<TestPd>) -> RaftGroupBackupClient {
        RaftGroupBackupClient::new(
            pd,
            RaftGroupBackupClientConfig {
                timeout: Duration::from_secs(5),
                retry_interval: Duration::ZERO,
                ..Default::default()
            },
        )
        .unwrap()
    }

    fn test_regions() -> [Region; 2] {
        let (start, end) = keyspace_region_range(1);
        let middle = Key::from_raw(b"x\0\0\x01m").into_encoded();
        [(1, start, middle.clone()), (2, middle, end)].map(|(id, start_key, end_key)| Region {
            id,
            start_key,
            end_key,
            ..Default::default()
        })
    }

    #[derive(Default)]
    struct TestOperation {
        requests: Mutex<Vec<(u64, Vec<(Vec<u8>, Vec<u8>)>)>>,
        responses: Option<Vec<Region>>,
    }

    #[async_trait]
    impl RangeOperation for TestOperation {
        type Output = ();

        async fn request_batch(
            &self,
            _client: &RaftGroupBackupClient,
            store: &Store,
            ranges: &[(Vec<u8>, Vec<u8>)],
        ) -> Result<Vec<(Region, ())>> {
            self.requests
                .lock()
                .unwrap()
                .push((store.id, ranges.to_vec()));
            let regions = self.responses.clone().unwrap_or_else(|| {
                test_regions()
                    .into_iter()
                    .filter(|region| {
                        ranges
                            .iter()
                            .any(|(start, end)| region.start_key < *end && region.end_key > *start)
                    })
                    .take(1)
                    .collect()
            });
            Ok(regions.into_iter().map(|region| (region, ())).collect())
        }
    }

    #[tokio::test]
    async fn test_partial_success_requests_only_uncovered_regions() {
        let pd = Arc::new(test_pd());
        let operation = TestOperation::default();
        let results = client(pd.clone())
            .request_keyspace(1, &operation)
            .await
            .unwrap();
        assert_eq!(
            results.iter().map(|(r, ())| r.id).collect::<Vec<_>>(),
            vec![1, 2]
        );
        let [_, second] = test_regions();
        assert_eq!(
            *operation.requests.lock().unwrap(),
            vec![
                (1, vec![keyspace_region_range(1)]),
                (1, vec![(second.start_key, second.end_key)]),
            ]
        );
        assert_eq!(pd.store_lookups.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn test_successful_responses_allow_reordering_and_duplicates() {
        let mut pd = test_pd();
        pd.stores.push(Store {
            id: 2,
            ..Default::default()
        });
        let mut tiflash = Store {
            id: 3,
            ..Default::default()
        };
        let mut label = kvproto::metapb::StoreLabel::default();
        label.key = "engine".into();
        label.value = "tiflash".into();
        tiflash.labels.push(label);
        pd.stores.push(tiflash);
        let [first, second] = test_regions();
        let operation = TestOperation {
            responses: Some(vec![second.clone(), first, second]),
            ..Default::default()
        };
        let pd = Arc::new(pd);
        let results = client(pd.clone())
            .request_keyspace(1, &operation)
            .await
            .unwrap();
        assert_eq!(
            results
                .iter()
                .map(|(region, ())| region.id)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
        let requests = operation.requests.lock().unwrap();
        let mut requested_stores = requests.iter().map(|(store, _)| *store).collect::<Vec<_>>();
        requested_stores.sort_unstable();
        assert_eq!(requested_stores, vec![1, 2]);
        let expected_ranges = vec![keyspace_region_range(1)];
        assert!(
            requests
                .iter()
                .all(|(_, ranges)| *ranges == expected_ranges)
        );
    }

    #[tokio::test]
    async fn test_results_outside_requested_ranges_abort() {
        let [first, _] = test_regions();
        for (region, expected_error) in [
            (
                Region {
                    id: 3,
                    start_key: b"a".to_vec(),
                    end_key: b"z".to_vec(),
                    ..Default::default()
                },
                "outside keyspace",
            ),
            (first, "does not intersect the requested ranges"),
        ] {
            let pd = Arc::new(test_pd());
            let operation = TestOperation {
                responses: Some(vec![region]),
                ..Default::default()
            };
            let error = client(pd.clone())
                .request_keyspace(1, &operation)
                .await
                .unwrap_err();
            assert!(error.to_string().contains(expected_error), "{error}");
        }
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

    #[test]
    fn test_new_region_replaces_only_overlapping_successes() {
        let mut tree = RegionTree(BTreeMap::new());
        let region = |id, start: &[u8], end: &[u8]| {
            let mut region = Region::default();
            region.id = id;
            region.start_key = start.to_vec();
            region.end_key = end.to_vec();
            region
        };
        tree.insert(region(1, b"a", b"m"), ());
        tree.insert(region(2, b"m", b"z"), ());
        assert!(tree.missing_ranges(b"a", b"z").is_empty());
        tree.insert(region(3, b"a", b"f"), ());
        assert_eq!(
            tree.missing_ranges(b"a", b"z"),
            vec![(b"f".to_vec(), b"m".to_vec())]
        );
        tree.insert(region(4, b"a", b"z"), ());
        assert_eq!(tree.0.len(), 1);
        assert!(tree.missing_ranges(b"a", b"z").is_empty());
        let mut tree = RegionTree(BTreeMap::new());
        tree.insert(region(4, b"a", b"z"), 1);
        tree.insert(region(4, b"a", b"z"), 2);
        assert_eq!(tree.0.values().next().unwrap().1, 2);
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
}
