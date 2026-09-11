// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Complete a keyspace range using only successfully requested Region coverage.

use std::{
    collections::{BTreeMap, HashMap},
    ops::Bound::{Excluded, Included, Unbounded},
    time::Duration,
};

use async_trait::async_trait;
use futures::{StreamExt, stream::FuturesUnordered};
use kvproto::metapb::{Region, Store};
use pd_client::PdClient;

use crate::{
    error::{Error, Result},
    restore_keyspace::scan_keyspace_regions,
};

mod context;

pub use context::RequestContext;

/// The executor sees successes or a terminal failure, never retry-region lists.
#[async_trait]
pub trait RangeOperation: Sync {
    type Output: Send;
    async fn request_batch(
        &self,
        context: &RequestContext,
        store: &Store,
        regions: &[Region],
    ) -> Result<Vec<(u64, Self::Output)>>;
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
        if let Some(key) = predecessor {
            self.0.remove(&key);
        }
        self.0
            .extract_if(
                (Included(&region.start_key), Excluded(&region.end_key)),
                |_, _| true,
            )
            .for_each(drop);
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

/// Fills uncovered ranges through batched operations within one deadline.
/// Any routing or operation error ends the request immediately. A completed
/// range is retained until a newer successful Region overlaps it.
pub async fn request_keyspace<O: RangeOperation>(
    pd: &dyn PdClient,
    keyspace_id: u32,
    timeout: Duration,
    operation: &O,
) -> Result<Vec<(Region, O::Output)>> {
    let (start, end) = crate::committed_log::keyspace_region_range(keyspace_id);
    tokio::time::timeout(timeout, async {
        let security_mgr = pd.get_security_mgr();
        let context = RequestContext {
            cluster_id: pd.get_cluster_id()?,
            client: security_mgr.http_client(hyper::Client::builder())?,
            security_mgr,
            timeout,
        };
        let mut tree = RegionTree(BTreeMap::new());
        let stores = pd.get_all_stores_async(true).await?;
        loop {
            let missing = tree.missing_ranges(&start, &end);
            if missing.is_empty() {
                return Ok(tree.0.into_values().collect());
            }
            let regions = scan_keyspace_regions(pd, keyspace_id).await?;
            let mut store_regions = BTreeMap::<u64, Vec<Region>>::new();
            for (region, leader) in regions {
                // Gaps are ordered and disjoint. Only the first gap ending
                // after this Region starts can determine whether it overlaps.
                let index = missing.partition_point(|(_, end)| *end <= region.start_key);
                if missing
                    .get(index)
                    .is_some_and(|(start, _)| *start < region.end_key)
                {
                    store_regions
                        .entry(leader.store_id)
                        .or_default()
                        .push(region);
                }
            }
            let context = &context;
            let mut batches = stores
                .iter()
                .filter_map(|store| {
                    store_regions
                        .remove(&store.id)
                        .map(|regions| (store, regions))
                })
                .map(|(store, regions)| async move {
                    let outputs = operation.request_batch(context, store, &regions).await?;
                    Ok::<_, Error>((regions, outputs))
                })
                .collect::<FuturesUnordered<_>>();
            while let Some(batch) = batches.next().await {
                let (regions, outputs) = batch?;
                let regions_by_id: HashMap<_, _> =
                    regions.iter().map(|region| (region.id, region)).collect();
                for (id, output) in outputs {
                    let region = regions_by_id.get(&id).copied().ok_or_else(|| {
                        Error::RangeRequestFailed(format!("unrequested region {id}"))
                    })?;
                    if region.start_key < start
                        || region.end_key > end
                        || region.start_key >= region.end_key
                    {
                        return Err(Error::RangeRequestFailed(format!(
                            "region {id} is outside keyspace {keyspace_id}"
                        )));
                    }
                    tree.insert(region.clone(), output);
                }
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .map_err(|_| {
        Error::RangeRequestFailed(format!(
            "keyspace {keyspace_id} range request timed out; partial changes may have applied"
        ))
    })?
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    };

    use kvproto::pdpb;
    use pd_client::PdFuture;
    use proptest::prelude::*;
    use security::{GetSecurityManager, SecurityManager};
    use txn_types::Key;

    use super::*;

    #[derive(Default)]
    struct TestPd {
        security_mgr: Arc<SecurityManager>,
        regions: Vec<pdpb::Region>,
        fail_scan: bool,
        fail_store: bool,
        scans: AtomicUsize,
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
            self.scans.fetch_add(1, Ordering::Relaxed);
            let result = if self.fail_scan {
                Err(pd_client::Error::Other(tikv_util::box_err!("scan failed")))
            } else {
                Ok(self.regions.clone())
            };
            Box::pin(async move { result })
        }

        fn get_all_stores_async(&self, _: bool) -> PdFuture<Vec<Store>> {
            self.store_lookups.fetch_add(1, Ordering::Relaxed);
            let result = if self.fail_store {
                Err(pd_client::Error::Other(tikv_util::box_err!(
                    "store lookup failed"
                )))
            } else {
                let mut store = Store::default();
                store.id = 1;
                Ok(vec![store])
            };
            Box::pin(async move { result })
        }
    }

    fn test_pd() -> TestPd {
        let (start, end) = crate::committed_log::keyspace_region_range(1);
        let middle = Key::from_raw(b"x\0\0\x01m").into_encoded();
        let mut pd = TestPd::default();
        for (id, start, end) in [(1, start, middle.clone()), (2, middle, end)] {
            let mut region = pdpb::Region::default();
            region.mut_region().id = id;
            region.mut_region().start_key = start;
            region.mut_region().end_key = end;
            region.mut_leader().store_id = 1;
            pd.regions.push(region);
        }
        pd
    }

    #[derive(Default)]
    struct TestOperation {
        security_mgr: Arc<SecurityManager>,
        requests: Mutex<Vec<Vec<u64>>>,
        fail: bool,
        response_ids: Option<Vec<u64>>,
    }

    #[async_trait]
    impl RangeOperation for TestOperation {
        type Output = ();

        async fn request_batch(
            &self,
            context: &RequestContext,
            _: &Store,
            regions: &[Region],
        ) -> Result<Vec<(u64, ())>> {
            assert_eq!(context.cluster_id, 42);
            assert_eq!(context.timeout, Duration::from_secs(5));
            assert!(Arc::ptr_eq(&context.security_mgr, &self.security_mgr));
            self.requests
                .lock()
                .unwrap()
                .push(regions.iter().map(|r| r.id).collect());
            if self.fail {
                // Even a 503 must not be classified or retried by the executor.
                return Err(Error::HttpError(
                    http::StatusCode::SERVICE_UNAVAILABLE,
                    "operation failed".into(),
                ));
            }
            let ids = self
                .response_ids
                .clone()
                .unwrap_or_else(|| vec![regions[0].id]);
            Ok(ids.into_iter().map(|id| (id, ())).collect())
        }
    }

    #[tokio::test]
    async fn test_partial_success_requests_only_uncovered_regions() {
        let pd = test_pd();
        let operation = TestOperation {
            security_mgr: pd.security_mgr.clone(),
            ..Default::default()
        };
        let results = request_keyspace(&pd, 1, Duration::from_secs(5), &operation)
            .await
            .unwrap();
        assert_eq!(
            results.iter().map(|(r, ())| r.id).collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_eq!(
            *operation.requests.lock().unwrap(),
            vec![vec![1, 2], vec![2]]
        );
        assert_eq!(pd.scans.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn test_routing_and_operation_errors_abort_without_retry() {
        for failure in ["scan", "store", "operation"] {
            let mut pd = test_pd();
            pd.fail_scan = failure == "scan";
            pd.fail_store = failure == "store";
            let operation = TestOperation {
                security_mgr: pd.security_mgr.clone(),
                fail: failure == "operation",
                ..Default::default()
            };
            let err = request_keyspace(&pd, 1, Duration::from_secs(5), &operation)
                .await
                .unwrap_err();
            assert!(err.to_string().contains(failure), "{err:?}");
            assert_eq!(
                pd.scans.load(Ordering::Relaxed),
                usize::from(failure != "store")
            );
            assert_eq!(pd.store_lookups.load(Ordering::Relaxed), 1);
            assert_eq!(
                operation.requests.lock().unwrap().len(),
                usize::from(failure == "operation")
            );
        }
    }

    #[tokio::test]
    async fn test_successful_responses_allow_reordering_and_duplicates() {
        let pd = test_pd();
        let operation = TestOperation {
            security_mgr: pd.security_mgr.clone(),
            response_ids: Some(vec![2, 1, 2]),
            ..Default::default()
        };
        let results = request_keyspace(&pd, 1, Duration::from_secs(5), &operation)
            .await
            .unwrap();
        assert_eq!(
            results
                .iter()
                .map(|(region, ())| region.id)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_eq!(pd.scans.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn test_unrequested_response_id_aborts() {
        let pd = test_pd();
        let operation = TestOperation {
            security_mgr: pd.security_mgr.clone(),
            response_ids: Some(vec![3]),
            ..Default::default()
        };
        let error = request_keyspace(&pd, 1, Duration::from_secs(5), &operation)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("unrequested region 3"));
        assert_eq!(pd.scans.load(Ordering::Relaxed), 1);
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
