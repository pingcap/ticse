// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::cmp::Ordering;

use crate::{
    Vector,
    childkey::ChildKey,
    childkey_dedup::ChildKeyDeDup,
    partition::KeyBytes,
    partition_meta::{LEAF_LEVEL, Level, PartitionKey},
};

/// SearchResults is a list of search results from the search set.
pub type SearchResults = Vec<SearchResult>;

/// SearchResult contains a set of results from searching partitions for data
/// vectors that are nearest to a query vector.
#[derive(Debug, Clone)]
pub struct SearchResult {
    /// QueryDistance is the estimated distance of the data vector from the
    /// query vector. The quantizer used by the index determines the
    /// distance metric.
    pub query_distance: f64,
    /// ErrorBound captures the uncertainty of the distance estimate, which is
    /// highly likely to fall within QueryDistance ± ErrorBound.
    pub error_bound: f64,
    /// CentroidDistance is the distance of the result vector from its centroid,
    /// according to the distance metric in use (e.g. L2Squared or Cosine).
    ///
    /// - Interior results: exact (computed from raw centroid vectors).
    /// - Leaf results: approximate. Leaf partitions persist RaBitQ payloads
    ///   instead of raw `f32` vectors.
    ///
    /// NOTE: This is only returned if [`SearchSet::include_centroid_distances`]
    /// is set to true.
    pub centroid_distance: f64,
    /// ParentPartitionKey is the key of the parent of the partition that
    /// contains the data vector.
    pub parent_partition_key: PartitionKey,
    /// ChildKey is the primary key of the data vector if it's in a leaf
    /// partition, or the key of its partition if it's in a root/branch
    /// partition.
    pub child_key: ChildKey,
    /// Vector payload associated with this result (when requested).
    ///
    /// This may be omitted when callers only need distances / keys.
    ///
    /// - Interior results: the child partition centroid vector (storage/ROT
    ///   space).
    /// - Leaf results: always `None`. Leaf partitions store RaBitQ payloads, so
    ///   exact vectors must be fetched from the base table for reranking /
    ///   returning.
    pub vector: Option<Vector>,
}

/// Orders candidates by:
/// 1) `query_distance` (ascending),
/// 2) `error_bound` (ascending),
/// 3) `child_key` (ascending).
#[inline]
pub(crate) fn compare_by_distance_error_then_key(
    query_distance: f64,
    error_bound: f64,
    child_key: &ChildKey,
    other_query_distance: f64,
    other_error_bound: f64,
    other_child_key: &ChildKey,
) -> Ordering {
    match query_distance.total_cmp(&other_query_distance) {
        Ordering::Equal => {}
        ord => return ord,
    }

    match error_bound.total_cmp(&other_error_bound) {
        Ordering::Equal => {}
        ord => return ord,
    }

    child_key.compare(other_child_key)
}

impl SearchResult {
    /// maybe_closer returns true if this result's data vector may be closer (or
    /// the same distance) to the query vector than the given result's data
    /// vector.
    pub fn maybe_closer(&self, other: &SearchResult) -> bool {
        self.query_distance - self.error_bound <= other.query_distance + other.error_bound
    }

    /// compare returns an ordering comparing two search results.
    /// Results are ordered by distance. If distances are equal, then the lowest
    /// error bound breaks ties. If error bounds are equal, then the child key
    /// breaks ties.
    pub fn compare(&self, other: &SearchResult) -> Ordering {
        compare_by_distance_error_then_key(
            self.query_distance,
            self.error_bound,
            &self.child_key,
            other.query_distance,
            other.error_bound,
            &other.child_key,
        )
    }
}

impl PartialEq for SearchResult {
    fn eq(&self, other: &Self) -> bool {
        self.compare(other) == Ordering::Equal
    }
}

impl Eq for SearchResult {}

impl PartialOrd for SearchResult {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SearchResult {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reverse ordering for max-heap behavior (we want min elements)
        other.compare(self)
    }
}

/// SearchStats tracks useful information about searches, such as how many
/// vectors and partitions were scanned.
#[derive(Debug, Clone, Default)]
pub struct SearchStats {
    /// PartitionCount is the number of partitions that were scanned for nearby
    /// vectors.
    pub partition_count: usize,
    /// VectorCount is the total number of vectors that were
    /// scanned in the search for the closest vectors.
    pub vector_count: usize,
    /// LeafVectorCount is the total number of leaf vectors
    /// (i.e. those in leaf partitions) that were scanned in the search for the
    /// closest vectors.
    pub leaf_vector_count: usize,
}

impl SearchStats {
    /// searched_partition records statistics resulting from the scan of a
    /// partition at the given level.
    pub fn searched_partition(&mut self, level: Level, vector_count: usize) {
        self.partition_count += 1;
        self.vector_count += vector_count;
        if level == LEAF_LEVEL {
            self.leaf_vector_count += vector_count;
        }
    }

    /// Add updates these statistics by adding the given statistics.
    pub fn add(&mut self, other: &SearchStats) {
        self.partition_count += other.partition_count;
        self.vector_count += other.vector_count;
        self.leaf_vector_count += other.leaf_vector_count;
    }
}

/// SearchSet incrementally maintains the nearest candidates that result from
/// searching a partition for the data vectors that are nearest to a query
/// vector. Candidates are repeatedly added via the Add methods and then the pop
/// methods returns a sorted list of the best candidates. Candidates are
/// de-duplicated, such that no two results will have the same child key.
///
/// Callers must set [`Self::max_results`] before calling any `pop_*` method.
/// `max_results` defaults to `0`, which causes all `pop_*` methods to return an
/// empty result set.
#[derive(Clone, Default)]
pub struct SearchSet {
    /// MaxResults specifies the max number of best search results to return
    /// from a call to the pop methods.
    pub max_results: usize,

    /// MatchKey, if non-empty, filters out all search candidates that do not
    /// have a matching primary key.
    pub match_key: Option<KeyBytes>,

    /// ExcludedPartitions specifies which partitions to skip during search.
    /// Vectors in any of these partitions will not be added to the set.
    pub excluded_partitions: Vec<PartitionKey>,

    /// IncludeCentroidDistances indicates that search results need to have
    /// their CentroidDistance field set. This records the vector's distance
    /// from the centroid of its partition.
    pub include_centroid_distances: bool,

    /// IncludeVectors indicates that search results should include their
    /// associated vectors in [`SearchResult::vector`], when available.
    ///
    /// Leaf partitions do not return vectors, even when `include_vectors` is
    /// true. Callers must fetch base-table vectors for reranking / returning
    /// exact row vectors.
    ///
    /// Defaults to false.
    pub include_vectors: bool,

    /// Stats tracks useful information about the search, such as how many
    /// vectors and partitions were scanned.
    pub stats: SearchStats,

    /// deDuper is used to de-duplicate search results by their child keys.
    de_duper: Option<ChildKeyDeDup>,
    /// If true, then at least one `pop_*` method has been called since the
    /// last time candidates were added. When new candidates are subsequently
    /// added, the de-duper is cleared so that duplicates can appear across
    /// batches (i.e., across calls to `Searcher::next`).
    dedup_stale: bool,
    /// pruningThreshold records how many results can be added to the search set
    /// before a pruning pass happens, where the best results are retained and
    /// worse results are discarded.
    pruning_threshold: usize,
    /// candidates is the list of search results added so far to the set, in
    /// unsorted order. Periodically, these are pruned so that its length never
    /// exceeds the pruning threshold.
    candidates: Vec<SearchResult>,
}

impl SearchSet {
    /// Create a new SearchSet with default values.
    pub fn new() -> Self {
        SearchSet::default()
    }

    /// count returns the number of search candidates in the set.
    pub fn count(&self) -> usize {
        self.candidates.len()
    }

    /// max_results_limit returns the configured result cap for this search set.
    pub(crate) fn max_results_limit(&self) -> usize {
        self.max_results
    }

    /// clear removes all candidates from the set, but does not otherwise
    /// disturb other settings.
    pub fn clear(&mut self) {
        self.candidates.clear();
        if let Some(ref mut de_duper) = self.de_duper {
            de_duper.clear();
        }
        self.stats = SearchStats::default();
        self.dedup_stale = false;
    }

    /// remove_by_parent removes all results that are in the given parent
    /// partition.
    pub fn remove_by_parent(&mut self, parent_partition_key: PartitionKey) {
        self.candidates
            .retain(|c| c.parent_partition_key != parent_partition_key);
    }

    /// add includes a new candidate in the search set.
    pub fn add(&mut self, candidate: SearchResult) {
        self.reset_deduper_if_stale();

        if let Some(ref match_key) = self.match_key {
            // Filter out candidates without a matching primary key.
            if let Some(key_bytes) = candidate.child_key.key_bytes() {
                if key_bytes != match_key.as_ref() {
                    return;
                }
            } else {
                return;
            }
        }

        // Skip vectors in excluded partitions.
        if !self.excluded_partitions.is_empty()
            && self
                .excluded_partitions
                .contains(&candidate.parent_partition_key)
        {
            return;
        }

        if self.candidates.capacity() == 0 {
            // Pre-allocate some capacity for candidates on first use, while
            // preserving any existing allocation across `clear()` calls.
            self.candidates.reserve(16);
        }
        self.candidates.push(candidate);
        self.check_prune_candidates();
    }

    /// add_all includes a set of candidates in the search set.
    pub fn add_all(&mut self, candidates: SearchResults) {
        self.reset_deduper_if_stale();
        self.candidates.reserve(candidates.len());
        for candidate in candidates {
            self.add(candidate);
        }
    }

    /// append_set moves all candidates from `other` into this set.
    ///
    /// This is equivalent to repeatedly calling [`Self::add`] with candidates
    /// taken from `other`, but it avoids cloning and can use a fast-path when
    /// no per-candidate filtering is required.
    pub(crate) fn append_set(&mut self, other: &mut SearchSet) {
        if other.count() == 0 {
            other.clear();
            return;
        }

        self.reset_deduper_if_stale();
        if self.match_key.is_some() || !self.excluded_partitions.is_empty() {
            for candidate in other.candidates.drain(..) {
                self.add(candidate);
            }
            other.clear();
            return;
        }

        self.candidates.reserve(other.candidates.len());
        self.candidates.append(&mut other.candidates);
        self.check_prune_candidates();
        other.clear();
    }

    /// Returns a mutable view of the current candidate list (internal).
    pub(crate) fn candidates_mut(&mut self) -> &mut [SearchResult] {
        &mut self.candidates
    }

    /// pop_results removes the best results from the set, returning them in
    /// sorted order, by distance. The number of best results is always <=
    /// max_results. This method may be called repeatedly to get additional
    /// results that may be cached in the set.
    /// As long as the Add methods are not called between calls to pop methods,
    /// duplicates will never be returned.
    pub fn pop_results(&mut self) -> SearchResults {
        let (count, dups) = self.find_best_candidates(self.max_results);
        let mut popped = Vec::with_capacity(count);
        let mut drained = self.candidates.drain(..count + dups);
        for _ in 0..count {
            let candidate = drained
                .next()
                .expect("drain iterator should yield `count` candidates");
            popped.push(candidate);
        }
        drop(drained);
        self.dedup_stale = true;
        popped
    }

    /// pop_best_result removes the best result from the set and returns it, or
    /// None if there are no more results. This method may be called
    /// repeatedly to get additional results that may be cached in the set.
    /// As long as the Add methods are not called between calls to pop methods,
    /// duplicates will never be returned.
    pub fn pop_best_result(&mut self) -> Option<SearchResult> {
        let (count, dups) = self.find_best_candidates(1);
        if count == 0 {
            // No unique candidates remain. Drain any duplicates that were
            // identified so subsequent calls see an empty set.
            if dups > 0 {
                self.candidates.drain(..dups);
            }
            self.dedup_stale = true;
            return None;
        }

        let mut drained = self.candidates.drain(..count + dups);
        let popped = drained
            .next()
            .expect("drain iterator should yield `count` candidates");
        drop(drained);
        self.dedup_stale = true;
        Some(popped)
    }

    /// Clears the deduper if candidate ordering has changed since the last
    /// dedup pass.
    fn reset_deduper_if_stale(&mut self) {
        if !self.dedup_stale {
            return;
        }
        if let Some(ref mut de_duper) = self.de_duper {
            de_duper.clear();
        }
        self.dedup_stale = false;
    }

    /// check_prune_candidates checks if the length of the candidates slice has
    /// reached the pruning threshold. If so, it prunes results with the
    /// highest distances.
    fn check_prune_candidates(&mut self) {
        if self.pruning_threshold == 0 {
            self.pruning_threshold = 1024.max(self.max_results.saturating_mul(2));
        }
        if self.candidates.len() >= self.pruning_threshold {
            self.prune_candidates();
        }
    }

    /// prune_candidates reduces the number of search candidates to max_results
    /// retaining only the best candidates by distance.
    ///
    /// Candidates that are farther away are discarded. Pruning happens only
    /// after a sizeable number of candidates have been added to the search
    /// set.
    fn prune_candidates(&mut self) {
        let (count, _) = self.find_best_candidates(self.max_results);
        self.candidates.truncate(count);
        if let Some(ref mut de_duper) = self.de_duper {
            de_duper.clear();
        }
        self.dedup_stale = false;
    }

    /// find_best_candidates finds the best candidates by distance, up to the
    /// specified maximum number of results, and returns their count. The
    /// best candidates are moved to the front of the candidates slice in
    /// sorted order. findBestCandidates also returns the number of
    /// duplicate candidates it found. These are moved just beyond the best
    /// candidates.
    fn find_best_candidates(&mut self, max_results: usize) -> (usize, usize) {
        if max_results == 0 || self.candidates.is_empty() {
            return (0, 0);
        }

        if self.de_duper.is_none() {
            self.de_duper = Some(ChildKeyDeDup::new(max_results));
        }
        let de_duper = self
            .de_duper
            .as_mut()
            .expect("de_duper must be initialized before finding best candidates");

        // Sort all candidates by estimated distance.
        self.candidates.sort_unstable_by(|a, b| a.compare(b));

        let mut non_dup_count = 0;
        let mut total_count = 0;
        for i in 0..self.candidates.len() {
            if non_dup_count >= max_results {
                break;
            }
            if de_duper.try_add(&self.candidates[i].child_key) {
                if i != non_dup_count {
                    self.candidates.swap(i, non_dup_count);
                }
                non_dup_count += 1;
            }
            total_count += 1;
        }

        (non_dup_count, total_count - non_dup_count)
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    struct CommonResults {
        r1: SearchResult,
        r2: SearchResult,
        r3: SearchResult,
        r4: SearchResult,
        r5: SearchResult,
        r6: SearchResult,
        r7: SearchResult,
        r8: SearchResult,
        r9: SearchResult,
    }

    fn create_result(
        query_distance: f64,
        error_bound: f64,
        parent_partition_key: PartitionKey,
        key_byte: u8,
    ) -> SearchResult {
        SearchResult {
            query_distance,
            error_bound,
            centroid_distance: 0.0,
            parent_partition_key,
            child_key: ChildKey::VectorKey(Bytes::from(vec![key_byte])),
            vector: None,
        }
    }

    fn common_results() -> CommonResults {
        CommonResults {
            r1: create_result(3.0, 0.5, 100, 10),
            r2: create_result(6.0, 1.0, 200, 20),
            r3: create_result(1.0, 0.5, 300, 30),
            r4: create_result(4.0, 0.5, 400, 40),
            r5: create_result(6.0, 1.5, 500, 50),
            r6: create_result(5.0, 1.0, 600, 60),
            r7: create_result(4.0, 1.5, 700, 70),
            r8: create_result(0.5, 0.5, 800, 80),
            r9: create_result(9.0, 1.0, 500, 90),
        }
    }

    fn child_keys(results: &[SearchResult]) -> Vec<ChildKey> {
        results.iter().map(|r| r.child_key.clone()).collect()
    }

    fn new_search_set(max_results: usize) -> SearchSet {
        SearchSet {
            max_results,
            ..Default::default()
        }
    }

    #[test]
    fn test_search_result() {
        let r1 = create_result(1.0, 0.5, 100, 10);
        let r2 = create_result(2.0, 0.0, 200, 20);
        let r3 = create_result(2.0, 1.0, 200, 30);
        let r4 = create_result(2.0, 1.0, 300, 40);
        let r5 = create_result(4.0, 1.0, 300, 40);

        // MaybeCloser.
        assert!(r1.maybe_closer(&r1));
        assert!(r1.maybe_closer(&r2));
        assert!(!r2.maybe_closer(&r1));
        assert!(r3.maybe_closer(&r1));
        assert!(r5.maybe_closer(&r4));

        // Compare.
        assert_eq!(Ordering::Equal, r1.compare(&r1));
        assert_eq!(Ordering::Less, r1.compare(&r2));
        assert_eq!(Ordering::Greater, r2.compare(&r1));

        assert_eq!(Ordering::Less, r2.compare(&r3));
        assert_eq!(Ordering::Greater, r3.compare(&r2));

        assert_eq!(Ordering::Less, r3.compare(&r4));
        assert_eq!(Ordering::Greater, r4.compare(&r3));
    }

    #[test]
    fn test_search_result_compare_is_total_order_for_nan() {
        // Prefer numeric distances over NaN distances, even if the NaN result has a
        // smaller key.
        let nan = create_result(f64::NAN, 0.0, 1, 0);
        let zero = create_result(0.0, 0.0, 1, 1);

        let mut results = [nan, zero];
        results.sort();

        assert_eq!(
            results.last().unwrap().child_key,
            ChildKey::VectorKey(Bytes::from(vec![1]))
        );
    }

    #[test]
    fn test_search_stats() {
        let mut stats = SearchStats::default();
        stats.searched_partition(LEAF_LEVEL, 10);
        stats.searched_partition(LEAF_LEVEL + 1, 10);
        stats.add(&SearchStats {
            partition_count: 3,
            vector_count: 30,
            leaf_vector_count: 15,
        });
        assert_eq!(5, stats.partition_count);
        assert_eq!(50, stats.vector_count);
        assert_eq!(25, stats.leaf_vector_count);
    }

    #[test]
    fn test_search_set_empty() {
        let mut search_set = new_search_set(3);
        assert_eq!(0, search_set.count());
        assert_eq!(0, search_set.pop_results().len());
    }

    #[test]
    fn test_search_set_new_defaults_to_zero_max_results() {
        let mut search_set = SearchSet::new();
        assert_eq!(search_set.max_results, 0);

        search_set.add(create_result(1.0, 0.0, 1, 1));
        assert_eq!(search_set.count(), 1);

        // `pop_results` uses `max_results`, so with the default of `0` it should
        // return no results and leave the candidates intact.
        assert!(search_set.pop_results().is_empty());
        assert_eq!(search_set.count(), 1);
    }

    #[test]
    fn test_pop_results_respects_max_results() {
        let results = common_results();

        let mut search_set = new_search_set(3);
        search_set.add_all(vec![
            results.r1.clone(),
            results.r2,
            results.r3.clone(),
            results.r4.clone(),
        ]);

        let popped = search_set.pop_results();
        assert_eq!(
            child_keys(&popped),
            vec![
                results.r3.child_key.clone(),
                results.r1.child_key.clone(),
                results.r4.child_key.clone(),
            ]
        );
    }

    #[test]
    fn test_pop_results_expands_prefix_for_duplicates() {
        let result1 = create_result(1.0, 0.0, 100, 10);
        let result2 = create_result(2.0, 0.0, 100, 20);
        let result3 = create_result(3.0, 0.0, 100, 30);

        let mut search_set = SearchSet {
            max_results: 2,
            ..Default::default()
        };
        search_set.add_all(vec![
            result1.clone(),
            result1.clone(),
            result1.clone(),
            result2.clone(),
            result3,
        ]);

        let results = search_set.pop_results();
        assert_eq!(2, results.len());
        assert_eq!(result1.child_key, results[0].child_key);
        assert_eq!(result2.child_key, results[1].child_key);
    }

    #[test]
    fn test_ignore_results_without_matching_primary_key() {
        let results = common_results();

        let mut search_set = SearchSet {
            max_results: 2,
            match_key: Some(Bytes::from(vec![60])),
            ..Default::default()
        };
        search_set.add_all(vec![
            results.r1,
            results.r2,
            results.r3,
            results.r4,
            results.r5,
            results.r6.clone(),
            results.r7,
        ]);

        let popped = search_set.pop_results();
        assert_eq!(child_keys(&popped), vec![results.r6.child_key.clone()]);
    }

    #[test]
    fn test_remove_by_parent() {
        let results = common_results();

        let mut search_set = new_search_set(6);
        search_set.add_all(vec![
            results.r1.clone(),
            results.r2.clone(),
            results.r3.clone(),
            results.r4.clone(),
            results.r5.clone(),
            results.r6.clone(),
        ]);
        search_set.remove_by_parent(100);

        let popped = search_set.pop_results();
        assert_eq!(
            child_keys(&popped),
            vec![
                results.r3.child_key.clone(),
                results.r4.child_key.clone(),
                results.r6.child_key.clone(),
                results.r2.child_key.clone(),
                results.r5.child_key.clone(),
            ]
        );

        // Test removing different parent
        let mut search_set = new_search_set(6);
        search_set.add_all(vec![
            results.r1.clone(),
            results.r2,
            results.r3.clone(),
            results.r4.clone(),
            results.r5.clone(),
            results.r6.clone(),
        ]);
        search_set.remove_by_parent(200);

        let popped = search_set.pop_results();
        assert_eq!(
            child_keys(&popped),
            vec![
                results.r3.child_key.clone(),
                results.r1.child_key.clone(),
                results.r4.child_key.clone(),
                results.r6.child_key.clone(),
                results.r5.child_key.clone(),
            ]
        );
    }

    #[test]
    fn test_trigger_pruning() {
        let results = common_results();

        let mut search_set = new_search_set(3);
        search_set.pruning_threshold = 5;
        search_set.add_all(vec![
            results.r1.clone(),
            results.r2,
            results.r3.clone(),
            results.r4.clone(),
            results.r5,
            results.r6,
        ]);
        assert_eq!(4, search_set.count());

        let popped = search_set.pop_results();
        assert_eq!(
            child_keys(&popped),
            vec![
                results.r3.child_key.clone(),
                results.r1.child_key.clone(),
                results.r4.child_key.clone(),
            ]
        );
    }

    #[test]
    fn test_pop_results_repeatedly_with_duplicates() {
        let results = common_results();

        let mut search_set = SearchSet {
            max_results: 2,
            ..Default::default()
        };
        search_set.add_all(vec![
            results.r1.clone(),
            results.r2.clone(),
            results.r1.clone(),
            results.r3.clone(),
            results.r4.clone(),
            results.r1.clone(),
            results.r2.clone(),
        ]);

        let popped = search_set.pop_results();
        assert_eq!(
            child_keys(&popped),
            vec![results.r3.child_key.clone(), results.r1.child_key.clone(),]
        );

        let popped = search_set.pop_results();
        assert_eq!(
            child_keys(&popped),
            vec![results.r4.child_key.clone(), results.r2.child_key.clone(),]
        );

        assert!(search_set.pop_results().is_empty());

        // After results have been popped, a subsequent add starts a new batch
        // and duplicates can be returned again.
        search_set.add_all(vec![results.r1.clone(), results.r1.clone()]);
        let popped = search_set.pop_results();
        assert_eq!(child_keys(&popped), vec![results.r1.child_key.clone()]);
    }

    #[test]
    fn test_pop_best_result_repeatedly_with_duplicates() {
        let results = common_results();

        let mut search_set = new_search_set(3);
        search_set.add_all(vec![
            results.r1.clone(),
            results.r2.clone(),
            results.r1.clone(),
            results.r3.clone(),
            results.r4.clone(),
            results.r1.clone(),
            results.r5.clone(),
            results.r6.clone(),
            results.r7.clone(),
            results.r1.clone(),
            results.r8.clone(),
        ]);

        assert_eq!(
            results.r8.child_key.clone(),
            search_set.pop_best_result().unwrap().child_key
        );
        assert_eq!(
            results.r3.child_key.clone(),
            search_set.pop_best_result().unwrap().child_key
        );
        assert_eq!(
            results.r1.child_key.clone(),
            search_set.pop_best_result().unwrap().child_key
        );
        assert_eq!(
            results.r4.child_key.clone(),
            search_set.pop_best_result().unwrap().child_key
        );
        assert_eq!(
            results.r7.child_key.clone(),
            search_set.pop_best_result().unwrap().child_key
        );
        assert_eq!(
            results.r6.child_key.clone(),
            search_set.pop_best_result().unwrap().child_key
        );
        assert_eq!(
            results.r2.child_key.clone(),
            search_set.pop_best_result().unwrap().child_key
        );
        assert_eq!(
            results.r5.child_key.clone(),
            search_set.pop_best_result().unwrap().child_key
        );

        // After results have been popped, a subsequent add starts a new batch
        // and duplicates can be returned again.
        search_set.add_all(vec![
            results.r1.clone(),
            results.r5.clone(),
            results.r3.clone(),
            results.r8.clone(),
        ]);
        let popped = search_set.pop_results();
        assert_eq!(
            child_keys(&popped),
            vec![
                results.r8.child_key.clone(),
                results.r3.child_key.clone(),
                results.r1.child_key.clone(),
            ]
        );
    }

    #[test]
    fn test_pop_best_result_drains_remaining_duplicates() {
        let result = create_result(1.0, 0.0, 100, 10);
        let mut search_set = SearchSet {
            max_results: 3,
            ..Default::default()
        };

        // Leave a trailing duplicate that will be filtered by the deduper on
        // the second pop.
        search_set.add_all(vec![result.clone(), result]);
        assert!(search_set.pop_best_result().is_some());
        assert!(search_set.pop_best_result().is_none());
        assert_eq!(0, search_set.count());
    }

    #[test]
    fn test_append_set_no_filters_moves_candidates() {
        let results = common_results();

        let mut set1 = new_search_set(10);
        set1.add_all(vec![results.r1.clone(), results.r2.clone()]);

        let mut set2 = new_search_set(10);
        set2.add_all(vec![results.r1.clone(), results.r3.clone()]);

        set2.append_set(&mut set1);
        assert_eq!(0, set1.count());

        let popped = set2.pop_results();
        assert_eq!(
            child_keys(&popped),
            vec![
                results.r3.child_key.clone(),
                results.r1.child_key.clone(),
                results.r2.child_key.clone(),
            ]
        );
    }

    #[test]
    fn test_excluded_partitions() {
        let results = common_results();

        let mut search_set = SearchSet {
            max_results: 9,
            excluded_partitions: vec![100, 500, 800],
            ..Default::default()
        };
        search_set.add_all(vec![
            results.r1.clone(),
            results.r2.clone(),
            results.r3.clone(),
            results.r4.clone(),
            results.r1.clone(),
            results.r5,
            results.r6.clone(),
            results.r7.clone(),
            results.r8,
            results.r9,
        ]);

        let popped = search_set.pop_results();
        assert_eq!(
            child_keys(&popped),
            vec![
                results.r3.child_key.clone(),
                results.r4.child_key.clone(),
                results.r7.child_key.clone(),
                results.r6.child_key.clone(),
                results.r2.child_key.clone(),
            ]
        );

        let mut set1 = SearchSet {
            max_results: 3,
            excluded_partitions: vec![200],
            ..Default::default()
        };
        let mut set2 = SearchSet {
            max_results: 3,
            ..Default::default()
        };
        set2.add_all(vec![
            results.r1.clone(),
            results.r2.clone(),
            results.r3.clone(),
        ]);
        set1.append_set(&mut set2);
        let popped = set1.pop_results();
        assert_eq!(
            child_keys(&popped),
            vec![results.r3.child_key.clone(), results.r1.child_key.clone()]
        );
    }
}
