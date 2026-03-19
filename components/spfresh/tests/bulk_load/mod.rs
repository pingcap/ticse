use std::{
    collections::{HashSet, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, anyhow, ensure};
use bytes::Bytes;
use spfresh::{
    DistanceMetric, Vector, VectorRef,
    childkey::ChildKey,
    index::{Context as IndexContext, Index, IndexOptions, SearchOptions},
    kv_client_mock::MockKvTxnClient,
    kv_txn_client::KvTxnClientTrait,
    kvstore::KvStore,
    partition::{KeyBytes, ROOT_KEY},
    partition_meta::{LEAF_LEVEL, PartitionKey, PartitionState},
    rot::RotAlgorithm,
    search_set::SearchSet,
    store::{BoxFuture, Store},
    store_error,
    tikv_row_vector::encode_table_row_key_prefix,
    txn::Txn,
    vector::measure_distance,
};

use crate::dataset::{BuiltinDataset, Dataset, load_dataset};

const VECTOR_COLUMN_ID: i64 = 1;

fn encode_row_v1_vector_value(vector_column_id: i64, vector: &[f32]) -> Vec<u8> {
    use tidb_query_datatype::codec::{
        datum_codec::{ColumnIdDatumEncoder, EvaluableDatumEncoder},
        mysql::VectorFloat32Ref,
    };

    let mut row = Vec::new();
    row.write_column_id_datum(vector_column_id)
        .expect("write column id");
    row.write_evaluable_datum_vector_float32(VectorFloat32Ref::from_f32(vector))
        .expect("write vector datum");
    row
}

async fn put_base_table_rows(
    store: &KvStore,
    table_row_key_prefix: &[u8],
    vector_column_id: i64,
    batch: &[(Vector, KeyBytes)],
) -> Result<()> {
    if batch.is_empty() {
        return Ok(());
    }

    let mut pairs = Vec::with_capacity(batch.len());
    for (vector, key) in batch {
        let mut row_key = Vec::with_capacity(table_row_key_prefix.len() + key.len());
        row_key.extend_from_slice(table_row_key_prefix);
        row_key.extend_from_slice(key.as_ref());
        pairs.push((
            row_key,
            encode_row_v1_vector_value(vector_column_id, vector),
        ));
    }

    store
        .batch_put_raw(pairs)
        .await
        .map_err(|e| anyhow!("seed base-table rows failed: {e:?}"))?;
    Ok(())
}

#[derive(Clone, Copy, Debug)]
struct DatasetCase {
    id: BuiltinDataset,
    min_partition_size: usize,
    max_partition_size: usize,
}

struct LoadedIndexCase {
    dataset_id: BuiltinDataset,
    dataset: Dataset,
    keys: Vec<KeyBytes>,
    client: MockKvTxnClient,
    store: Arc<KvStore>,
    index: Arc<Index>,
}

#[derive(Debug)]
struct SampledQuery {
    idx: usize,
    vector: Vec<f32>,
    truth_topk: HashSet<KeyBytes>,
}

async fn run_txn_typed<T>(
    store: Arc<KvStore>,
    f: impl for<'a> FnOnce(&'a mut dyn Txn) -> BoxFuture<'a, store_error::Result<T>> + Send + 'static,
) -> Result<T>
where
    T: Send + 'static,
{
    let (tx, rx) = tokio::sync::oneshot::channel::<T>();

    store
        .run_transaction(Box::new(move |txn| {
            Box::pin(async move {
                let out = f(txn).await?;
                let _ = tx.send(out);
                Ok(())
            })
        }))
        .await
        .context("transaction failed")?;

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

    let read_ts = client.current_timestamp().await?;

    store
        .run_snapshot_transaction_at(
            read_ts,
            Box::new(move |txn| {
                Box::pin(async move {
                    let out = f(txn).await?;
                    let _ = tx.send(out);
                    Ok(())
                })
            }),
        )
        .await
        .context("snapshot transaction failed")?;

    rx.await
        .map_err(|_| anyhow!("snapshot transaction did not return a result"))
}

fn make_index_options(case: DatasetCase) -> IndexOptions {
    IndexOptions {
        rot_algorithm: RotAlgorithm::None,
        min_partition_size: case.min_partition_size,
        max_partition_size: case.max_partition_size,
        base_beam_size: 8,
        is_deterministic: false,
        max_workers: 2,
        max_fixups: spfresh::fixup::processor::DEFAULT_MAX_FIXUPS,
        stalled_op_timeout: Duration::from_millis(50),
        max_insert_attempts: 32,
        max_delete_attempts: 2,
    }
}

async fn load_index_case(case: DatasetCase) -> Result<LoadedIndexCase> {
    let dataset = load_dataset(case.id).with_context(|| format!("load dataset {:?}", case.id))?;
    let dims = dataset.dims();
    let count = dataset.count();

    let client = MockKvTxnClient::new();
    let store = Arc::new(
        KvStore::new(Box::new(client.clone()), 1, 1, 1, dims)
            .await
            .context("create mock KvStore")?,
    );
    let index = Index::new(
        store.clone(),
        dims,
        DistanceMetric::L2Squared,
        1,
        make_index_options(case),
        VECTOR_COLUMN_ID,
    )
    .await
    .with_context(|| format!("create index for dataset {:?}", case.id))?;
    let table_row_key_prefix = {
        let index_key = store.index_key();
        encode_table_row_key_prefix(index_key.keyspace_id, index_key.table_id)
    };

    let mut keys = Vec::with_capacity(count);
    for i in 0..count {
        keys.push(Bytes::from(format!("vec{}", i).into_bytes()));
    }

    let batch_size = ((case.min_partition_size + case.max_partition_size) / 2).max(1);
    let mut inserted = 0usize;
    while inserted < count {
        let end = (inserted + batch_size).min(count);
        let mut batch = Vec::with_capacity(end - inserted);
        for i in inserted..end {
            batch.push((
                Vector::copy_from_f32(dataset.vector_ref(i).data()),
                keys[i].clone(),
            ));
        }
        put_base_table_rows(
            store.as_ref(),
            table_row_key_prefix.as_slice(),
            VECTOR_COLUMN_ID,
            batch.as_slice(),
        )
        .await
        .with_context(|| {
            format!(
                "seed base-table rows dataset {:?} [{}, {})",
                case.id, inserted, end
            )
        })?;
        run_txn_typed(store.clone(), {
            let index = index.clone();
            move |txn| {
                let batch = batch;
                Box::pin(async move {
                    let mut ctx = IndexContext::new(txn, index.distance_metric(), LEAF_LEVEL);
                    index.batch_insert(&mut ctx, batch).await?;
                    Ok(())
                })
            }
        })
        .await
        .with_context(|| format!("batch_insert dataset {:?} [{}, {})", case.id, inserted, end))?;
        index.process_fixups().await;
        inserted = end;
    }
    index.process_fixups().await;

    Ok(LoadedIndexCase {
        dataset_id: case.id,
        dataset,
        keys,
        client,
        store,
        index,
    })
}

async fn collect_tree_vector_keys(store: &KvStore) -> Result<Vec<KeyBytes>> {
    let mut queue = VecDeque::from([ROOT_KEY]);
    let mut visited: HashSet<PartitionKey> = HashSet::new();
    let mut vector_keys = Vec::new();

    while let Some(partition_key) = queue.pop_front() {
        if !visited.insert(partition_key) {
            continue;
        }

        let partition = store
            .try_get_partition(partition_key)
            .await
            .map_err(|e| anyhow!("try_get_partition({partition_key}): {e:?}"))?;
        ensure!(
            partition.metadata().state_details.state == PartitionState::Ready,
            "partition {} not ready: {}",
            partition_key,
            partition.metadata().state_details
        );

        if partition.level() == LEAF_LEVEL {
            for child in partition.child_keys() {
                match child {
                    ChildKey::VectorKey(key) => vector_keys.push(key.clone()),
                    ChildKey::PartitionKey(child_partition) => {
                        return Err(anyhow!(
                            "leaf partition {} unexpectedly contains child partition {}",
                            partition_key,
                            child_partition
                        ));
                    }
                }
            }
            continue;
        }

        for child in partition.child_keys() {
            match child {
                ChildKey::PartitionKey(pk) => queue.push_back(*pk),
                ChildKey::VectorKey(key) => {
                    return Err(anyhow!(
                        "internal partition {} unexpectedly contains vector key {:?}",
                        partition_key,
                        key
                    ));
                }
            }
        }
    }

    Ok(vector_keys)
}

fn brute_force_topk(
    metric: DistanceMetric,
    dataset: &Dataset,
    keys: &[KeyBytes],
    query: VectorRef<'_>,
    topk: usize,
) -> Vec<KeyBytes> {
    let mut scored: Vec<(f64, usize)> = (0..dataset.count())
        .map(|idx| {
            (
                measure_distance(metric, query, dataset.vector_ref(idx)),
                idx,
            )
        })
        .collect();
    scored.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
    scored
        .into_iter()
        .take(topk)
        .map(|(_, idx)| keys[idx].clone())
        .collect()
}

fn rerank_exact_topk_from_candidates(
    metric: DistanceMetric,
    dataset: &Dataset,
    keys: &[KeyBytes],
    query: VectorRef<'_>,
    candidates: &[KeyBytes],
    topk: usize,
) -> Result<Vec<KeyBytes>> {
    let mut scored = Vec::with_capacity(candidates.len());
    for key in candidates {
        let idx = parse_vec_key_index(key)?;
        scored.push((
            measure_distance(metric, query, dataset.vector_ref(idx)),
            idx,
        ));
    }
    scored.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
    Ok(scored
        .into_iter()
        .take(topk)
        .map(|(_, idx)| keys[idx].clone())
        .collect())
}

fn parse_vec_key_index(key: &KeyBytes) -> Result<usize> {
    let text = std::str::from_utf8(key.as_ref())
        .with_context(|| format!("key is not valid utf8: {:?}", key))?;
    let suffix = text
        .strip_prefix("vec")
        .ok_or_else(|| anyhow!("unexpected key format (expected vec<idx>): {:?}", text))?;
    suffix
        .parse::<usize>()
        .with_context(|| format!("failed to parse key index from {:?}", text))
}

fn sampled_query_indices(count: usize, max_samples: usize) -> Vec<usize> {
    if count == 0 || max_samples == 0 {
        return Vec::new();
    }
    let stride = (count / max_samples).max(1);
    (0..count).step_by(stride).take(max_samples).collect()
}

fn build_sampled_queries(
    case: &LoadedIndexCase,
    topk: usize,
    max_samples: usize,
) -> Vec<SampledQuery> {
    sampled_query_indices(case.dataset.count(), max_samples)
        .into_iter()
        .map(|idx| {
            let vector = case.dataset.vector_owned(idx);
            let truth_topk: HashSet<KeyBytes> = brute_force_topk(
                case.index.distance_metric(),
                &case.dataset,
                &case.keys,
                VectorRef::from_f32(&vector),
                topk,
            )
            .into_iter()
            .collect();
            SampledQuery {
                idx,
                vector,
                truth_topk,
            }
        })
        .collect()
}

async fn search_topk(
    client: &MockKvTxnClient,
    store: Arc<KvStore>,
    index: Arc<Index>,
    query: Vec<f32>,
    topk: usize,
    beam_size: usize,
) -> Result<Vec<KeyBytes>> {
    let with_distances =
        search_topk_with_distances(client, store, index, query, topk, beam_size).await?;
    Ok(with_distances
        .into_iter()
        .map(|(key, _distance)| key)
        .collect())
}

async fn search_topk_with_distances(
    client: &MockKvTxnClient,
    store: Arc<KvStore>,
    index: Arc<Index>,
    query: Vec<f32>,
    topk: usize,
    beam_size: usize,
) -> Result<Vec<(KeyBytes, f64)>> {
    run_snapshot_txn_typed(client, store, move |txn| {
        Box::pin(async move {
            let mut ctx = IndexContext::new(txn, index.distance_metric(), LEAF_LEVEL);
            let mut search_set = SearchSet::new();
            search_set.max_results = topk;
            search_set.include_vectors = false;
            let options = SearchOptions {
                base_beam_size: beam_size,
                allow_fixups: false,
            };
            index
                .search(
                    &mut ctx,
                    VectorRef::from_f32(&query),
                    &mut search_set,
                    options,
                )
                .await?;

            let mut out = Vec::with_capacity(topk);
            for result in search_set.pop_results() {
                match result.child_key {
                    ChildKey::VectorKey(key) => out.push((key, result.query_distance)),
                    other => {
                        return Err(store_error::Error::Other(Box::new(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            format!("unexpected child key in results: {other:?}"),
                        ))));
                    }
                }
            }
            Ok(out)
        })
    })
    .await
}

async fn run_concurrent_search_worker(
    worker_id: usize,
    dataset: Arc<Dataset>,
    keys: Arc<Vec<KeyBytes>>,
    client: MockKvTxnClient,
    store: Arc<KvStore>,
    index: Arc<Index>,
    committed_count: Arc<AtomicUsize>,
    loader_done: Arc<AtomicBool>,
) -> Result<usize> {
    let mut rounds = 0usize;
    let mut cursor = worker_id.saturating_mul(17);

    loop {
        let committed_before = committed_count.load(Ordering::Acquire);
        if committed_before == 0 {
            if loader_done.load(Ordering::Acquire) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
            continue;
        }

        let query_idx = cursor % committed_before;
        cursor = cursor.wrapping_add(17);
        let topk = 16usize.min(committed_before);
        let beam_size = committed_before.max(64);
        let query_vector = dataset.vector_owned(query_idx);
        let results = search_topk_with_distances(
            &client,
            store.clone(),
            index.clone(),
            query_vector,
            topk,
            beam_size,
        )
        .await?;

        ensure!(
            !results.is_empty(),
            "worker {}: empty search results with committed_before={}",
            worker_id,
            committed_before
        );

        let query_key = &keys[query_idx];
        let query_hit_distance = results
            .iter()
            .find(|(key, _)| key == query_key)
            .map(|(_, distance)| *distance)
            .ok_or_else(|| {
                anyhow!(
                    "worker {}: missing query key {:?} in top-{} results",
                    worker_id,
                    query_key,
                    topk
                )
            })?;
        ensure!(
            query_hit_distance.is_finite(),
            "worker {}: query key {:?} distance {} is not finite",
            worker_id,
            query_key,
            query_hit_distance
        );

        let committed_upper = committed_count
            .load(Ordering::Acquire)
            .max(committed_before);
        let mut seen = HashSet::with_capacity(results.len());
        let mut prev_distance = f64::NEG_INFINITY;
        for (key, distance) in &results {
            ensure!(
                seen.insert(key.clone()),
                "worker {}: duplicate search key {:?}",
                worker_id,
                key
            );
            ensure!(
                *distance + 1e-9 >= prev_distance,
                "worker {}: distance order violation (prev={}, current={})",
                worker_id,
                prev_distance,
                distance
            );
            prev_distance = *distance;

            let key_idx = parse_vec_key_index(key)?;
            ensure!(
                key_idx < committed_upper,
                "worker {}: key {:?} has idx={} beyond committed_upper={}",
                worker_id,
                key,
                key_idx,
                committed_upper
            );
        }

        rounds += 1;
        if loader_done.load(Ordering::Acquire) && committed_upper >= dataset.count() && rounds >= 24
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }

    Ok(rounds)
}

async fn recall_for_beam(
    case: &LoadedIndexCase,
    queries: &[SampledQuery],
    topk: usize,
    beam_size: usize,
) -> Result<f64> {
    const OVERSAMPLE_FACTOR: usize = 4;
    let rough_candidates = topk
        .saturating_mul(OVERSAMPLE_FACTOR)
        .min(case.dataset.count());

    let mut total_hits = 0usize;
    for query in queries {
        let rough = search_topk(
            &case.client,
            case.store.clone(),
            case.index.clone(),
            query.vector.clone(),
            rough_candidates,
            beam_size,
        )
        .await?;

        let predicted = rerank_exact_topk_from_candidates(
            case.index.distance_metric(),
            &case.dataset,
            &case.keys,
            VectorRef::from_f32(&query.vector),
            &rough,
            topk,
        )?;
        let predicted_set: HashSet<KeyBytes> = predicted.into_iter().collect();
        total_hits += predicted_set.intersection(&query.truth_topk).count();
    }

    let total = queries.len().saturating_mul(topk);
    if total == 0 {
        return Ok(0.0);
    }
    Ok(total_hits as f64 / total as f64)
}

#[tokio::test]
async fn test_bulk_load_search_matches_bruteforce_with_large_beam() -> Result<()> {
    const OVERSAMPLE_FACTOR: usize = 4;
    let cases = [
        DatasetCase {
            id: BuiltinDataset::Glove100d1k,
            min_partition_size: 8,
            max_partition_size: 24,
        },
        DatasetCase {
            id: BuiltinDataset::Clip512d1050,
            min_partition_size: 8,
            max_partition_size: 24,
        },
    ];

    let topk = 20usize;
    for case in cases {
        let loaded = load_index_case(case).await?;
        let sampled = build_sampled_queries(&loaded, topk, 32);
        let beam_size = loaded.dataset.count();
        let rough_candidates = topk
            .saturating_mul(OVERSAMPLE_FACTOR)
            .min(loaded.dataset.count());

        for query in sampled {
            let SampledQuery {
                idx,
                vector: query_vec,
                truth_topk,
            } = query;
            let rough = search_topk(
                &loaded.client,
                loaded.store.clone(),
                loaded.index.clone(),
                query_vec.clone(),
                rough_candidates,
                beam_size,
            )
            .await?;

            let predicted = rerank_exact_topk_from_candidates(
                loaded.index.distance_metric(),
                &loaded.dataset,
                &loaded.keys,
                VectorRef::from_f32(&query_vec),
                &rough,
                topk,
            )?;
            let predicted_set: HashSet<KeyBytes> = predicted.into_iter().collect();
            ensure!(
                predicted_set == truth_topk,
                "dataset {:?}: mismatched top-{} at query_idx={} with beam_size={}",
                loaded.dataset_id,
                topk,
                idx,
                beam_size
            );
        }
    }

    Ok(())
}

#[tokio::test]
async fn test_bulk_load_recall_improves_with_larger_beam_size() -> Result<()> {
    let cases = [
        DatasetCase {
            id: BuiltinDataset::Glove100d1k,
            min_partition_size: 8,
            max_partition_size: 24,
        },
        DatasetCase {
            id: BuiltinDataset::Clip512d1050,
            min_partition_size: 8,
            max_partition_size: 24,
        },
    ];

    let topk = 20usize;
    for case in cases {
        let loaded = load_index_case(case).await?;
        let sampled = build_sampled_queries(&loaded, topk, 32);

        let mut beam_sizes = vec![1, 2, 4, 8, 16, 32, 64, 128, 256, loaded.dataset.count()];
        beam_sizes.retain(|beam| *beam <= loaded.dataset.count());
        beam_sizes.sort_unstable();
        beam_sizes.dedup();

        let mut recalls = Vec::with_capacity(beam_sizes.len());
        for beam_size in &beam_sizes {
            recalls.push(recall_for_beam(&loaded, &sampled, topk, *beam_size).await?);
        }

        for pair in recalls.windows(2) {
            ensure!(
                pair[1] + 0.01 >= pair[0],
                "dataset {:?}: recall dropped too much when beam increased: {:?}",
                loaded.dataset_id,
                recalls
            );
        }

        let first = *recalls.first().unwrap_or(&0.0);
        let last = *recalls.last().unwrap_or(&0.0);
        ensure!(
            last + 1e-6 >= first,
            "dataset {:?}: recall did not improve when beam increased: {:?}",
            loaded.dataset_id,
            recalls
        );
        ensure!(
            last > first + 0.01 || first > 0.99,
            "dataset {:?}: recall gain is too small across beam sizes {:?}: {:?}",
            loaded.dataset_id,
            beam_sizes,
            recalls
        );
    }

    Ok(())
}

#[tokio::test]
async fn test_bulk_load_concurrent_search_correctness_and_stability() -> Result<()> {
    let case = DatasetCase {
        id: BuiltinDataset::Random20d1k,
        min_partition_size: 8,
        max_partition_size: 24,
    };
    let dataset =
        Arc::new(load_dataset(case.id).with_context(|| format!("load dataset {:?}", case.id))?);
    let dims = dataset.dims();
    let count = dataset.count();
    let keys = Arc::new(
        (0..count)
            .map(|idx| Bytes::from(format!("vec{}", idx).into_bytes()))
            .collect::<Vec<_>>(),
    );

    let client = MockKvTxnClient::new();
    let store = Arc::new(
        KvStore::new(Box::new(client.clone()), 1, 1, 1, dims)
            .await
            .context("create mock KvStore")?,
    );
    let index = Index::new(
        store.clone(),
        dims,
        DistanceMetric::L2Squared,
        1,
        make_index_options(case),
        VECTOR_COLUMN_ID,
    )
    .await
    .context("create index")?;
    let table_row_key_prefix = {
        let index_key = store.index_key();
        encode_table_row_key_prefix(index_key.keyspace_id, index_key.table_id)
    };

    let committed_count = Arc::new(AtomicUsize::new(0));
    let loader_done = Arc::new(AtomicBool::new(false));

    let mut workers = Vec::new();
    for worker_id in 0..2 {
        workers.push(tokio::spawn(run_concurrent_search_worker(
            worker_id,
            dataset.clone(),
            keys.clone(),
            client.clone(),
            store.clone(),
            index.clone(),
            committed_count.clone(),
            loader_done.clone(),
        )));
    }

    let batch_size = ((case.min_partition_size + case.max_partition_size) / 2).max(1);
    let mut inserted = 0usize;
    while inserted < count {
        let end = (inserted + batch_size).min(count);
        let mut batch = Vec::with_capacity(end - inserted);
        for idx in inserted..end {
            batch.push((
                Vector::copy_from_f32(dataset.vector_ref(idx).data()),
                keys[idx].clone(),
            ));
        }
        put_base_table_rows(
            store.as_ref(),
            table_row_key_prefix.as_slice(),
            VECTOR_COLUMN_ID,
            batch.as_slice(),
        )
        .await
        .with_context(|| format!("seed base-table rows [{}, {})", inserted, end))?;
        run_txn_typed(store.clone(), {
            let index = index.clone();
            move |txn| {
                let batch = batch;
                Box::pin(async move {
                    let mut ctx = IndexContext::new(txn, index.distance_metric(), LEAF_LEVEL);
                    index.batch_insert(&mut ctx, batch).await?;
                    Ok(())
                })
            }
        })
        .await
        .with_context(|| format!("batch_insert [{}, {})", inserted, end))?;

        committed_count.store(end, Ordering::Release);
        index.process_fixups().await;
        inserted = end;
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    index.process_fixups().await;
    loader_done.store(true, Ordering::Release);

    let mut total_rounds = 0usize;
    for worker in workers {
        total_rounds += worker
            .await
            .map_err(|e| anyhow!("concurrent search worker panicked: {e}"))??;
    }
    ensure!(
        total_rounds >= 48,
        "expected at least 48 concurrent search rounds, got {}",
        total_rounds
    );

    let vector_keys = collect_tree_vector_keys(store.as_ref()).await?;
    ensure!(
        vector_keys.len() == count,
        "expected {} vectors after concurrent load/search, got {}",
        count,
        vector_keys.len()
    );
    let mut unique = HashSet::with_capacity(vector_keys.len());
    for key in &vector_keys {
        ensure!(
            unique.insert(key.clone()),
            "duplicate key after load: {:?}",
            key
        );
    }

    Ok(())
}

// TODO[concurrent-batch-insert]: test the concurrent batch_insert ensures the
// correctness of the index.
