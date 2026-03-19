// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Integration tests that exercise `spfresh` end-to-end across:
//! - multiple distance metrics (`L2Squared`, `Cosine`, `InnerProduct`)
//! - multiple ROT algorithms (`None`, `Matrix`, `Givens`)
//!
//! The goal is to ensure the main public APIs keep working under different
//! configurations, without relying on large golden files.

use std::sync::Arc;

use anyhow::{Context, Result, anyhow};
use spfresh::{
    DistanceMetric, VectorRef,
    index::{Context as IndexContext, Index, IndexOptions, SearchOptions},
    kv_client_mock::MockKvTxnClient,
    kv_txn_client::KvTxnClientTrait,
    kvstore::KvStore,
    partition::KeyBytes,
    partition_meta::LEAF_LEVEL,
    rot::RotAlgorithm,
    search_set::SearchSet,
    store::{BoxFuture, Store},
    store_error,
    txn::Txn,
    vector::measure_distance,
};

const EPS: f64 = 1e-4;

struct TestIndexHarness {
    index: Arc<Index>,
    store: Arc<KvStore>,
    client: MockKvTxnClient,
}

fn default_index_options(rot_algorithm: RotAlgorithm, min: usize, max: usize) -> IndexOptions {
    IndexOptions {
        rot_algorithm,
        min_partition_size: min,
        max_partition_size: max,
        base_beam_size: 32,
        // Determinism keeps these tests stable when they trigger fixups/splits.
        is_deterministic: true,
        // Deterministic mode only supports a single background worker.
        max_workers: 1,
        max_fixups: spfresh::fixup::processor::DEFAULT_MAX_FIXUPS,
        stalled_op_timeout: spfresh::index::IndexOptions::DEFAULT_STALLED_OP_TIMEOUT,
        max_insert_attempts: 32,
        max_delete_attempts: 2,
    }
}

async fn new_test_index(
    dims: usize,
    distance_metric: DistanceMetric,
    options: IndexOptions,
) -> Result<TestIndexHarness> {
    let client = MockKvTxnClient::new();
    let store = Arc::new(
        KvStore::new(Box::new(client.clone()), 1, 1, 1, dims)
            .await
            .context("create mock kv store")?,
    );
    let index = Index::new(store.clone(), dims, distance_metric, 42, options, 1)
        .await
        .context("create index")?;
    Ok(TestIndexHarness {
        index,
        store,
        client,
    })
}

async fn run_txn_typed<T>(
    store: Arc<KvStore>,
    f: impl for<'a> FnOnce(&'a mut dyn Txn) -> BoxFuture<'a, store_error::Result<T>> + Send + 'static,
) -> Result<T>
where
    T: Send + 'static,
{
    // `Store::run_transaction` only returns `Result<()>`. Capture typed results
    // via an out-of-band channel to avoid blocking mutexes in async code.
    let (tx, rx) = tokio::sync::oneshot::channel::<T>();

    store
        .run_transaction(Box::new(move |txn| {
            Box::pin(async move {
                let v = f(txn).await?;
                let _ = tx.send(v);
                Ok(())
            })
        }))
        .await
        .map_err(|e| anyhow!("transaction failed: {e:?}"))?;

    rx.await
        .map_err(|_| anyhow!("transaction did not return a result"))
}

async fn run_snapshot_txn_typed<T>(
    client: &MockKvTxnClient,
    store: Arc<KvStore>,
    f: impl for<'a> FnOnce(&'a mut dyn Txn) -> BoxFuture<'a, store_error::Result<T>> + Send + 'static,
) -> Result<T>
where
    T: Send + 'static,
{
    let (tx, rx) = tokio::sync::oneshot::channel::<T>();

    let read_ts = client
        .current_timestamp()
        .await
        .map_err(|e| anyhow!("current_timestamp failed: {e:?}"))?;

    store
        .run_snapshot_transaction_at(
            read_ts,
            Box::new(move |txn| {
                Box::pin(async move {
                    let v = f(txn).await?;
                    let _ = tx.send(v);
                    Ok(())
                })
            }),
        )
        .await
        .map_err(|e| anyhow!("snapshot transaction failed: {e:?}"))?;

    rx.await
        .map_err(|_| anyhow!("snapshot transaction did not return a result"))
}

async fn insert_vector(test_index: &TestIndexHarness, key: &str, vec: &[f32]) -> Result<()> {
    let store = test_index.store.clone();
    let key: KeyBytes = KeyBytes::copy_from_slice(key.as_bytes());
    let vec = vec.to_vec();
    run_txn_typed(store, {
        let index = test_index.index.clone();
        move |txn| {
            Box::pin(async move {
                let mut ctx = IndexContext::new(txn, index.distance_metric(), LEAF_LEVEL);
                index
                    .insert(&mut ctx, VectorRef::from_f32(&vec), key)
                    .await?;
                Ok(())
            })
        }
    })
    .await
}

async fn search_top1_latest(
    test_index: &TestIndexHarness,
    query: &[f32],
    beam_size: usize,
) -> Result<(KeyBytes, f64)> {
    let store = test_index.store.clone();
    let query = query.to_vec();
    run_snapshot_txn_typed(&test_index.client, store, {
        let index = test_index.index.clone();
        move |txn| {
            Box::pin(async move {
                let mut ctx = IndexContext::new(txn, index.distance_metric(), LEAF_LEVEL);
                let mut set = SearchSet::new();
                set.max_results = 1;
                let opts = SearchOptions::new(beam_size);
                index
                    .search(&mut ctx, VectorRef::from_f32(&query), &mut set, opts)
                    .await?;
                let best = set.pop_best_result().ok_or_else(|| {
                    store_error::Error::Other(Box::new(std::io::Error::new(
                        std::io::ErrorKind::Other,
                        "empty result set",
                    )))
                })?;
                let key = match best.child_key {
                    spfresh::childkey::ChildKey::VectorKey(key) => key,
                    other => {
                        return Err(store_error::Error::Other(Box::new(std::io::Error::new(
                            std::io::ErrorKind::Other,
                            format!("unexpected child key in results: {other:?}"),
                        ))));
                    }
                };
                Ok((key, best.query_distance))
            })
        }
    })
    .await
}

async fn search_top1(
    test_index: &TestIndexHarness,
    query: &[f32],
    beam_size: usize,
) -> Result<(KeyBytes, f64)> {
    search_top1_latest(test_index, query, beam_size).await
}

#[tokio::test]
async fn test_insert_search_across_rot_and_distance() -> Result<()> {
    let dims = 4;
    let vectors: [(&str, [f32; 4]); 4] = [
        ("v1", [1.0, 2.0, 3.0, 4.0]),
        ("v2", [2.0, 0.0, -1.0, 7.0]),
        ("v3", [4.0, 1.0, 0.5, 2.0]),
        ("v4", [3.0, 3.0, 3.0, 3.0]),
    ];
    let query = [1.0, 2.0, 3.0, 4.0];

    for rot in [
        RotAlgorithm::None,
        RotAlgorithm::Matrix,
        RotAlgorithm::Givens,
    ] {
        for metric in [
            DistanceMetric::L2Squared,
            DistanceMetric::Cosine,
            DistanceMetric::InnerProduct,
        ] {
            let options = default_index_options(rot, 1, 128 /* avoid splits */);
            let index = new_test_index(dims, metric, options).await?;
            for (key, vec) in vectors {
                insert_vector(&index, key, &vec).await?;
            }

            // The top-1 result should match brute force search for any metric/ROT.
            let mut best_dist = None::<f64>;
            let mut best_keys: Vec<&str> = Vec::new();
            for (key, vec) in vectors {
                let dist = measure_distance(
                    metric,
                    VectorRef::from_f32(&query),
                    VectorRef::from_f32(&vec),
                );
                match best_dist {
                    None => {
                        best_dist = Some(dist);
                        best_keys.push(key);
                    }
                    Some(cur) if dist < cur - EPS => {
                        best_dist = Some(dist);
                        best_keys.clear();
                        best_keys.push(key);
                    }
                    Some(cur) if (dist - cur).abs() < EPS => {
                        best_keys.push(key);
                    }
                    Some(_) => {}
                }
            }
            let want_dist = best_dist.expect("non-empty dataset");
            let (got_key, got_dist) = search_top1(&index, &query, 64).await?;
            assert!(
                got_dist.is_finite(),
                "non-finite distance returned (metric={:?}, rot={:?}): {}",
                metric,
                rot,
                got_dist
            );
            let got_vec = vectors
                .iter()
                .find(|(key, _vec)| got_key.as_ref() == key.as_bytes())
                .map(|(_key, vec)| vec)
                .ok_or_else(|| anyhow!("unexpected key returned: {:?}", got_key))?;
            let got_exact_dist = measure_distance(
                metric,
                VectorRef::from_f32(&query),
                VectorRef::from_f32(got_vec),
            );
            assert!(
                (got_exact_dist - want_dist).abs() < EPS,
                "wrong exact distance: want {}, got {} (metric={metric:?}, rot={rot:?}, key={:?})",
                want_dist,
                got_exact_dist,
                got_key
            );
            assert!(
                best_keys.iter().any(|k| got_key.as_ref() == k.as_bytes()),
                "wrong top-1 result (metric={metric:?}, rot={rot:?}); want one of {best_keys:?}, got {:?}",
                got_key
            );

            // A non-self query should return the brute-force nearest neighbor.
            let other_query = [1.0, 2.0, 3.0, 5.0];
            let mut best_dist = None::<f64>;
            let mut best_keys: Vec<&str> = Vec::new();
            for (key, vec) in vectors {
                let dist = measure_distance(
                    metric,
                    VectorRef::from_f32(&other_query),
                    VectorRef::from_f32(&vec),
                );
                match best_dist {
                    None => {
                        best_dist = Some(dist);
                        best_keys.push(key);
                    }
                    Some(cur) if dist < cur - EPS => {
                        best_dist = Some(dist);
                        best_keys.clear();
                        best_keys.push(key);
                    }
                    Some(cur) if (dist - cur).abs() < EPS => {
                        best_keys.push(key);
                    }
                    Some(_) => {}
                }
            }
            let want_dist = best_dist.expect("non-empty dataset");
            let (got_key, got_dist) = search_top1(&index, &other_query, 64).await?;
            assert!(
                got_dist.is_finite(),
                "non-finite distance returned (metric={:?}, rot={:?}): {}",
                metric,
                rot,
                got_dist
            );
            let got_vec = vectors
                .iter()
                .find(|(key, _vec)| got_key.as_ref() == key.as_bytes())
                .map(|(_key, vec)| vec)
                .ok_or_else(|| anyhow!("unexpected key returned: {:?}", got_key))?;
            let got_exact_dist = measure_distance(
                metric,
                VectorRef::from_f32(&other_query),
                VectorRef::from_f32(got_vec),
            );
            assert!(
                (got_exact_dist - want_dist).abs() < EPS,
                "wrong exact distance: want {}, got {} (metric={metric:?}, rot={rot:?}, key={:?})",
                want_dist,
                got_exact_dist,
                got_key
            );
            assert!(
                best_keys.iter().any(|k| got_key.as_ref() == k.as_bytes()),
                "wrong top-1 result (metric={metric:?}, rot={rot:?}); want one of {best_keys:?}, got {:?}",
                got_key
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn test_split_fixups_work_with_rot_algorithms() -> Result<()> {
    // Cover both non-spherical and spherical distance paths under non-`None` ROT.
    let cases = [
        (RotAlgorithm::Matrix, DistanceMetric::L2Squared),
        (RotAlgorithm::Givens, DistanceMetric::Cosine),
        (RotAlgorithm::Matrix, DistanceMetric::InnerProduct),
    ];

    for (rot, metric) in cases {
        let dims = 2;
        // Force splits quickly.
        let options = default_index_options(rot, 1, 2);
        let index = new_test_index(dims, metric, options).await?;

        // Use unit vectors with distinct directions so that for *all* metrics,
        // each vector is uniquely closest to itself.
        let inserted: Vec<(&str, [f32; 2])> = vec![
            ("a", [1.0, 0.0]),
            ("b", [0.0, 1.0]),
            ("c", [-1.0, 0.0]),
            ("d", [0.0, -1.0]),
            ("e", [0.6, 0.8]),
        ];
        for (key, vec) in &inserted {
            insert_vector(&index, key, vec).await?;
        }

        // Wait for background split fixups to complete.
        index.index.process_fixups().await;

        // Each inserted vector should remain searchable by exact match.
        for (key, vec) in &inserted {
            let (got_key, got_dist) = search_top1(&index, vec, 64).await?;
            assert_eq!(
                got_key.as_ref(),
                key.as_bytes(),
                "exact-match miss after split (metric={metric:?}, rot={rot:?})"
            );
            assert!(
                got_dist.is_finite(),
                "non-finite distance returned (metric={:?}, rot={:?}): {}",
                metric,
                rot,
                got_dist
            );
        }
    }
    Ok(())
}
