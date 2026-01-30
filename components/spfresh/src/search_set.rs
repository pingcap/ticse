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
    /// CentroidDistance is the exact distance of the result vector from its
    /// centroid, according to the distance metric in use (e.g. L2Squared or
    /// Cosine).
    /// NOTE: This is only returned if the SearchSet.IncludeCentroidDistances is
    /// set to true.
    pub centroid_distance: f64,
    /// ParentPartitionKey is the key of the parent of the partition that
    /// contains the data vector.
    pub parent_partition_key: PartitionKey,
    /// ChildKey is the primary key of the data vector if it's in a leaf
    /// partition, or the key of its partition if it's in a root/branch
    /// partition.
    pub child_key: ChildKey,
    /// Vector is the full-size vector associated with this result.
    ///
    /// This may be omitted when callers only need distances / keys.
    ///
    /// - Leaf results: the full data vector (original space when
    ///   [`SearchSet::return_original_vectors`] is true).
    /// - Interior results: the child partition centroid vector (ROT space).
    pub vector: Option<Vector>,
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
        // Compare distances.
        match self.query_distance.total_cmp(&other.query_distance) {
            Ordering::Equal => {}
            ord => return ord,
        }

        // Compare error bounds.
        match self.error_bound.total_cmp(&other.error_bound) {
            Ordering::Equal => {}
            ord => return ord,
        }

        // Compare child keys.
        self.child_key.compare(&other.child_key)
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
#[derive(Clone)]
pub struct SearchSet {
    /// MaxResults specifies the max number of best search results to return
    /// from a call to the pop methods.
    pub max_results: usize,

    /// MaxExtraResults is the maximum number of additional candidates (beyond
    /// MaxResults) that will be returned by the pop methods. These results are
    /// within the error threshold of being among the best results and are used
    /// for reranking.
    pub max_extra_results: usize,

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
    /// associated vectors in [`SearchResult::vector`].
    ///
    /// When false, search implementations may omit vectors to avoid extra work
    /// (e.g. for routing-only queries).
    pub include_vectors: bool,

    /// ReturnOriginalVectors controls whether leaf result vectors are returned
    /// in original (pre-ROT) space.
    ///
    /// This is only relevant when [`Self::include_vectors`] is true; when false
    /// this setting is ignored.
    pub return_original_vectors: bool,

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

impl Default for SearchSet {
    fn default() -> Self {
        SearchSet {
            max_results: 0,
            max_extra_results: 0,
            match_key: None,
            excluded_partitions: Vec::new(),
            include_centroid_distances: false,
            include_vectors: true,
            return_original_vectors: true,
            stats: SearchStats::default(),
            de_duper: None,
            dedup_stale: false,
            pruning_threshold: 0,
            candidates: Vec::new(),
        }
    }
}

impl SearchSet {
    /// Create a new SearchSet with default values.
    pub fn new() -> Self {
        SearchSet::default()
    }

    /// count returns the number of search candidates in the set.
    /// NOTE: This can be greater than MaxResults + MaxExtraResults in the case
    /// where pruning has not yet taken place.
    pub fn count(&self) -> usize {
        self.candidates.len()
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

    /// find_best_distances sets the input "distances" slice to the
    /// QueryDistance values for the closest candidate search results. It
    /// returns the distances, possibly truncated if there are not enough
    /// search results to fill it. The returned distances are unsorted and
    /// duplicates are not filtered.
    pub fn find_best_distances(&self, mut distances: Vec<f64>) -> Vec<f64> {
        let n = self.candidates.len();
        let k = distances.len().min(n);

        if k == 0 {
            return Vec::new();
        }

        // Copy all distances to the output slice. Track the max distance.
        let mut max_distance = self.candidates[0].query_distance;
        let mut max_offset = 0;
        for (i, distance_slot) in distances.iter_mut().take(k).enumerate() {
            let distance = self.candidates[i].query_distance;
            if distance > max_distance {
                max_distance = distance;
                max_offset = i;
            }
            *distance_slot = distance;
        }

        // For each remaining candidate, if its distance is smaller than the largest
        // in our result so far, replace that largest one.
        for i in k..n {
            let distance = self.candidates[i].query_distance;
            if distance < max_distance {
                distances[max_offset] = distance;
                max_distance = distances[0];
                max_offset = 0;
                for (j, &distance) in distances.iter().take(k).enumerate().skip(1) {
                    if distance > max_distance {
                        max_distance = distance;
                        max_offset = j;
                    }
                }
            }
        }

        distances.truncate(k);
        distances
    }

    /// pop_results removes the best results from the set, returning them in
    /// sorted order, by distance. The number of best results is always <=
    /// max_results + max_extra_results. This method may be called
    /// repeatedly to get additional results that may be cached in the set.
    /// As long as the Add methods are not called between calls to pop methods,
    /// duplicates will never be returned.
    pub fn pop_results(&mut self) -> SearchResults {
        let (count, dups) = self.find_best_candidates(self.max_results, self.max_extra_results);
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
        let (count, dups) = self.find_best_candidates(1, 0);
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
            self.pruning_threshold = 1024.max((self.max_results + self.max_extra_results) * 2);
        }
        if self.candidates.len() >= self.pruning_threshold {
            self.prune_candidates();
        }
    }

    /// prune_candidates reduces the number of search candidates to max_results
    /// + max_extra_results, retaining only the best candidates by distance.
    ///
    /// Candidates that are farther away are discarded. Pruning happens only
    /// after a sizeable number of candidates have been added to the search
    /// set.
    fn prune_candidates(&mut self) {
        let (count, _) = self.find_best_candidates(self.max_results, self.max_extra_results);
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
    fn find_best_candidates(&mut self, max_results: usize, extra_results: usize) -> (usize, usize) {
        if max_results == 0 || self.candidates.is_empty() {
            return (0, 0);
        }

        if self.de_duper.is_none() {
            self.de_duper = Some(ChildKeyDeDup::new(max_results + extra_results));
        }

        if extra_results == 0 {
            return self.find_best_candidates_no_extra(max_results);
        }

        self.find_best_candidates_full_sort(max_results, extra_results)
    }

    fn find_best_candidates_no_extra(&mut self, max_results: usize) -> (usize, usize) {
        let total_candidates = self.candidates.len();
        let baseline = self
            .de_duper
            .as_ref()
            .cloned()
            .unwrap_or_else(|| ChildKeyDeDup::new(max_results));

        let mut scan_len = max_results.min(total_candidates);
        while scan_len < total_candidates {
            // Partition candidates so the best `scan_len` are in the prefix.
            self.candidates
                .select_nth_unstable_by(scan_len - 1, |a, b| a.compare(b));
            self.candidates[..scan_len].sort_unstable_by(|a, b| a.compare(b));

            if self.prefix_has_enough_unique(&baseline, max_results, scan_len) {
                break;
            }

            scan_len = (scan_len.saturating_mul(2)).min(total_candidates);
        }

        self.candidates[..scan_len].sort_unstable_by(|a, b| a.compare(b));
        let de_duper = self
            .de_duper
            .as_mut()
            .expect("de_duper must be initialized before finding best candidates");
        *de_duper = baseline;

        let mut non_dup_count = 0;
        let mut total_count = 0;
        for i in 0..scan_len {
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

    fn prefix_has_enough_unique(
        &self,
        baseline: &ChildKeyDeDup,
        max_results: usize,
        scan_len: usize,
    ) -> bool {
        let mut probe = baseline.clone();
        let mut non_dup_count = 0;
        for candidate in self.candidates[..scan_len].iter() {
            if probe.try_add(&candidate.child_key) {
                non_dup_count += 1;
                if non_dup_count >= max_results {
                    return true;
                }
            }
        }
        false
    }

    fn find_best_candidates_full_sort(
        &mut self,
        max_results: usize,
        extra_results: usize,
    ) -> (usize, usize) {
        let de_duper = self.de_duper.as_mut().unwrap();

        // Sort all candidates by distance
        self.candidates.sort_unstable_by(|a, b| a.compare(b));

        let mut non_dup_count = 0;
        let mut total_count = 0;
        let mut threshold_candidate: Option<(f64, f64)> = None;

        let total_candidates = self.candidates.len();

        // Process candidates in sorted order
        for i in 0..total_candidates {
            if non_dup_count >= max_results + extra_results {
                break;
            }

            let candidate_distance = self.candidates[i].query_distance;
            let candidate_error = self.candidates[i].error_bound;

            if let Some((threshold_distance, threshold_error)) = threshold_candidate {
                if candidate_distance - candidate_error > threshold_distance + threshold_error {
                    // Remaining candidates are not likely to have distance <= the threshold
                    break;
                }
            }

            // Check for duplicate child keys.
            if de_duper.try_add(&self.candidates[i].child_key) {
                // Not a duplicate
                // Move to position non_dup_count (compact non-dups to front)
                if i != non_dup_count {
                    self.candidates.swap(i, non_dup_count);
                }
                non_dup_count += 1;

                // Once we have max_results candidates, start looking for extra results.
                if extra_results > 0
                    && threshold_candidate.is_none()
                    && non_dup_count >= max_results
                {
                    let threshold = &self.candidates[non_dup_count - 1];
                    threshold_candidate = Some((threshold.query_distance, threshold.error_bound));
                }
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
        let mut search_set = SearchSet {
            max_results: 3,
            max_extra_results: 7,
            ..Default::default()
        };
        assert_eq!(0, search_set.count());
        assert_eq!(0, search_set.pop_results().len());
    }

    #[test]
    fn test_exceed_max_results_outside_error_bounds() {
        let result1 = create_result(3.0, 0.5, 100, 10);
        let result2 = create_result(6.0, 1.0, 200, 20);
        let result3 = create_result(1.0, 0.5, 300, 30);
        let result4 = create_result(4.0, 0.5, 400, 40);

        let mut search_set = SearchSet {
            max_results: 3,
            max_extra_results: 7,
            ..Default::default()
        };
        search_set.add(result1.clone());
        search_set.add(result2);
        search_set.add(result3.clone());
        search_set.add(result4.clone());
        assert_eq!(4, search_set.count());

        let results = search_set.pop_results();
        assert_eq!(3, results.len());
        assert_eq!(result3.child_key, results[0].child_key);
        assert_eq!(result1.child_key, results[1].child_key);
        assert_eq!(result4.child_key, results[2].child_key);
    }

    #[test]
    fn test_exceed_max_results_within_error_bounds() {
        let result1 = create_result(3.0, 0.5, 100, 10);
        let result2 = create_result(6.0, 1.0, 200, 20);
        let result3 = create_result(1.0, 0.5, 300, 30);
        let result4 = create_result(4.0, 0.5, 400, 40);
        let result5 = create_result(6.0, 1.5, 500, 50);
        let result6 = create_result(5.0, 1.0, 600, 60);

        let mut search_set = SearchSet {
            max_results: 3,
            max_extra_results: 7,
            ..Default::default()
        };
        search_set.add_all(vec![
            result1.clone(),
            result2,
            result3.clone(),
            result4.clone(),
            result5,
            result6.clone(),
        ]);

        let results = search_set.pop_results();
        assert_eq!(4, results.len());
        assert_eq!(result3.child_key, results[0].child_key);
        assert_eq!(result1.child_key, results[1].child_key);
        assert_eq!(result4.child_key, results[2].child_key);
        assert_eq!(result6.child_key, results[3].child_key);
    }

    #[test]
    fn test_dont_allow_extra_results() {
        let result1 = create_result(3.0, 0.5, 100, 10);
        let result2 = create_result(6.0, 1.0, 200, 20);
        let result3 = create_result(1.0, 0.5, 300, 30);
        let result4 = create_result(4.0, 0.5, 400, 40);
        let result5 = create_result(6.0, 1.5, 500, 50);
        let result6 = create_result(5.0, 1.0, 600, 60);

        let mut search_set = SearchSet {
            max_results: 3,
            max_extra_results: 0,
            ..Default::default()
        };
        search_set.add_all(vec![
            result1.clone(),
            result2,
            result3.clone(),
            result4.clone(),
            result5,
            result6,
        ]);

        let results = search_set.pop_results();
        assert_eq!(3, results.len());
        assert_eq!(result3.child_key, results[0].child_key);
        assert_eq!(result1.child_key, results[1].child_key);
        assert_eq!(result4.child_key, results[2].child_key);
    }

    #[test]
    fn test_pop_results_no_extra_expands_prefix_for_duplicates() {
        let result1 = create_result(1.0, 0.0, 100, 10);
        let result2 = create_result(2.0, 0.0, 100, 20);
        let result3 = create_result(3.0, 0.0, 100, 30);

        let mut search_set = SearchSet {
            max_results: 2,
            max_extra_results: 0,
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
    fn test_ignore_duplicate_results() {
        let result1 = create_result(3.0, 0.5, 100, 10);
        let result2 = create_result(6.0, 1.0, 200, 20);
        let result3 = create_result(1.0, 0.5, 300, 30);
        let result4 = create_result(4.0, 0.5, 400, 40);
        let result5 = create_result(6.0, 1.5, 500, 50);
        let result6 = create_result(5.0, 1.0, 600, 60);
        let result7 = create_result(4.0, 1.5, 700, 70);

        let mut search_set = SearchSet {
            max_results: 3,
            max_extra_results: 7,
            ..Default::default()
        };
        search_set.add_all(vec![
            result1.clone(),
            result2,
            result1.clone(),
            result3.clone(),
            result4.clone(),
            result1.clone(),
            result5,
            result6.clone(),
            result7.clone(),
            result1,
        ]);

        let results = search_set.pop_results();
        assert_eq!(5, results.len());
        assert_eq!(result3.child_key, results[0].child_key);
        assert_eq!(result4.child_key, results[2].child_key);
        assert_eq!(result7.child_key, results[3].child_key);
        assert_eq!(result6.child_key, results[4].child_key);
    }

    #[test]
    fn test_ignore_results_without_matching_primary_key() {
        let result1 = create_result(3.0, 0.5, 100, 10);
        let result2 = create_result(6.0, 1.0, 200, 20);
        let result3 = create_result(1.0, 0.5, 300, 30);
        let result4 = create_result(4.0, 0.5, 400, 40);
        let result5 = create_result(6.0, 1.5, 500, 50);
        let result6 = create_result(5.0, 1.0, 600, 60);
        let result7 = create_result(4.0, 1.5, 700, 70);

        let mut search_set = SearchSet {
            max_results: 2,
            match_key: Some(Bytes::from(vec![60])),
            ..Default::default()
        };
        search_set.add_all(vec![
            result1,
            result2,
            result3,
            result4,
            result5,
            result6.clone(),
            result7,
        ]);

        let results = search_set.pop_results();
        assert_eq!(1, results.len());
        assert_eq!(result6.child_key, results[0].child_key);
    }

    #[test]
    fn test_remove_by_parent() {
        let result1 = create_result(3.0, 0.5, 100, 10);
        let result2 = create_result(6.0, 1.0, 200, 20);
        let result3 = create_result(1.0, 0.5, 300, 30);
        let result4 = create_result(4.0, 0.5, 400, 40);
        let result5 = create_result(6.0, 1.5, 500, 50);
        let result6 = create_result(5.0, 1.0, 600, 60);

        let mut search_set = SearchSet {
            max_results: 4,
            max_extra_results: 2,
            ..Default::default()
        };
        search_set.add_all(vec![
            result1.clone(),
            result2.clone(),
            result3.clone(),
            result4.clone(),
            result5.clone(),
            result6.clone(),
        ]);
        search_set.remove_by_parent(100);

        let results = search_set.pop_results();
        assert_eq!(5, results.len());
        assert_eq!(result3.child_key, results[0].child_key);
        assert_eq!(result4.child_key, results[1].child_key);
        assert_eq!(result6.child_key, results[2].child_key);
        assert_eq!(result2.child_key, results[3].child_key);
        assert_eq!(result5.child_key, results[4].child_key);

        // Test removing different parent
        let mut search_set = SearchSet {
            max_results: 4,
            max_extra_results: 2,
            ..Default::default()
        };
        search_set.add_all(vec![
            result1.clone(),
            result2,
            result3.clone(),
            result4.clone(),
            result5.clone(),
            result6.clone(),
        ]);
        search_set.remove_by_parent(200);

        let results = search_set.pop_results();
        assert_eq!(5, results.len());
        assert_eq!(result3.child_key, results[0].child_key);
        assert_eq!(result1.child_key, results[1].child_key);
        assert_eq!(result4.child_key, results[2].child_key);
        assert_eq!(result6.child_key, results[3].child_key);
        assert_eq!(result5.child_key, results[4].child_key);
    }

    #[test]
    fn test_trigger_pruning() {
        let result1 = create_result(3.0, 0.5, 100, 10);
        let result2 = create_result(6.0, 1.0, 200, 20);
        let result3 = create_result(1.0, 0.5, 300, 30);
        let result4 = create_result(4.0, 0.5, 400, 40);
        let result5 = create_result(6.0, 1.5, 500, 50);
        let result6 = create_result(5.0, 1.0, 600, 60);

        let mut search_set = SearchSet {
            max_results: 2,
            max_extra_results: 1,
            ..Default::default()
        };
        search_set.pruning_threshold = 5;
        search_set.add_all(vec![
            result1.clone(),
            result2,
            result3.clone(),
            result4.clone(),
            result5,
            result6,
        ]);
        assert_eq!(4, search_set.count());

        let results = search_set.pop_results();
        assert_eq!(3, results.len());
        assert_eq!(result3.child_key, results[0].child_key);
        assert_eq!(result1.child_key, results[1].child_key);
        assert_eq!(result4.child_key, results[2].child_key);
    }

    #[test]
    fn test_pop_results_repeatedly_with_duplicates() {
        let result1 = create_result(3.0, 0.5, 100, 10);
        let result2 = create_result(6.0, 1.0, 200, 20);
        let result3 = create_result(1.0, 0.5, 300, 30);
        let result4 = create_result(4.0, 0.5, 400, 40);
        let result5 = create_result(6.0, 1.5, 500, 50);
        let result6 = create_result(5.0, 1.0, 600, 60);
        let result7 = create_result(4.0, 1.5, 700, 70);
        let result8 = create_result(0.5, 0.5, 800, 80);

        let mut search_set = SearchSet {
            max_results: 2,
            max_extra_results: 1,
            ..Default::default()
        };
        search_set.add_all(vec![
            result1.clone(),
            result2.clone(),
            result1.clone(),
            result3.clone(),
            result4.clone(),
            result1.clone(),
            result5.clone(),
            result6.clone(),
            result7.clone(),
            result1.clone(),
            result8.clone(),
        ]);

        let results = search_set.pop_results();
        assert_eq!(2, results.len());
        assert_eq!(result8.child_key, results[0].child_key);
        assert_eq!(result3.child_key, results[1].child_key);

        let results = search_set.pop_results();
        assert_eq!(3, results.len());
        assert_eq!(result1.child_key, results[0].child_key);
        assert_eq!(result4.child_key, results[1].child_key);
        assert_eq!(result7.child_key, results[2].child_key);

        let results = search_set.pop_results();
        assert_eq!(3, results.len());
        assert_eq!(result6.child_key, results[0].child_key);
        assert_eq!(result2.child_key, results[1].child_key);
        assert_eq!(result5.child_key, results[2].child_key);

        // After results have been popped, a subsequent add starts a new batch
        // and duplicates can be returned again.
        search_set.add_all(vec![result1.clone(), result1.clone()]);
        let results = search_set.pop_results();
        assert_eq!(1, results.len());
        assert_eq!(result1.child_key, results[0].child_key);
    }

    #[test]
    fn test_pop_best_result_repeatedly_with_duplicates() {
        let result1 = create_result(3.0, 0.5, 100, 10);
        let result2 = create_result(6.0, 1.0, 200, 20);
        let result3 = create_result(1.0, 0.5, 300, 30);
        let result4 = create_result(4.0, 0.5, 400, 40);
        let result5 = create_result(6.0, 1.5, 500, 50);
        let result6 = create_result(5.0, 1.0, 600, 60);
        let result7 = create_result(4.0, 1.5, 700, 70);
        let result8 = create_result(0.5, 0.5, 800, 80);

        let mut search_set = SearchSet {
            max_results: 3,
            max_extra_results: 7,
            ..Default::default()
        };
        search_set.add_all(vec![
            result1.clone(),
            result2.clone(),
            result1.clone(),
            result3.clone(),
            result4.clone(),
            result1.clone(),
            result5.clone(),
            result6.clone(),
            result7.clone(),
            result1.clone(),
            result8.clone(),
        ]);

        assert_eq!(
            result8.child_key,
            search_set.pop_best_result().unwrap().child_key
        );
        assert_eq!(
            result3.child_key,
            search_set.pop_best_result().unwrap().child_key
        );
        assert_eq!(
            result1.child_key,
            search_set.pop_best_result().unwrap().child_key
        );
        assert_eq!(
            result4.child_key,
            search_set.pop_best_result().unwrap().child_key
        );
        assert_eq!(
            result7.child_key,
            search_set.pop_best_result().unwrap().child_key
        );
        assert_eq!(
            result6.child_key,
            search_set.pop_best_result().unwrap().child_key
        );
        assert_eq!(
            result2.child_key,
            search_set.pop_best_result().unwrap().child_key
        );
        assert_eq!(
            result5.child_key,
            search_set.pop_best_result().unwrap().child_key
        );

        // After results have been popped, a subsequent add starts a new batch
        // and duplicates can be returned again.
        search_set.add_all(vec![
            result1.clone(),
            result5,
            result3.clone(),
            result8.clone(),
        ]);
        let results = search_set.pop_results();
        assert_eq!(3, results.len());
    }

    #[test]
    fn test_pop_best_result_drains_remaining_duplicates() {
        let result = create_result(1.0, 0.0, 100, 10);
        let mut search_set = SearchSet {
            max_results: 3,
            max_extra_results: 0,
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
    fn test_add_set_no_match_key() {
        let result1 = create_result(3.0, 0.5, 100, 10);
        let result2 = create_result(6.0, 1.0, 200, 20);
        let result3 = create_result(1.0, 0.5, 300, 30);
        let result4 = create_result(4.0, 0.5, 400, 40);
        let result5 = create_result(6.0, 1.5, 500, 50);
        let result6 = create_result(5.0, 1.0, 600, 60);
        let result7 = create_result(4.0, 1.5, 700, 70);
        let result8 = create_result(0.5, 0.5, 800, 80);

        // set1 has results 1 to 4.
        let mut set1 = SearchSet {
            max_results: 3,
            max_extra_results: 1,
            ..Default::default()
        };
        set1.add_all(vec![
            result1.clone(),
            result2.clone(),
            result1.clone(),
            result3.clone(),
            result4.clone(),
        ]);

        // set2 has results 5 to 8, with duplicate results 1 and 2.
        let mut set2 = SearchSet {
            max_results: 2,
            max_extra_results: 1,
            ..Default::default()
        };
        set2.add_all(vec![
            result1.clone(),
            result5.clone(),
            result6.clone(),
            result2.clone(),
            result7.clone(),
            result1.clone(),
            result8.clone(),
        ]);

        // Move all candidates from set1 into set2.
        set2.append_set(&mut set1);
        assert_eq!(0, set1.count());
        assert_eq!(12, set2.count());

        let results2 = set2.pop_results();
        assert_eq!(2, results2.len());
        assert_eq!(result8.child_key, results2[0].child_key);
        assert_eq!(result3.child_key, results2[1].child_key);

        let results2 = set2.pop_results();
        assert_eq!(3, results2.len());
        assert_eq!(result1.child_key, results2[0].child_key);
        assert_eq!(result4.child_key, results2[1].child_key);
        assert_eq!(result7.child_key, results2[2].child_key);

        let results2 = set2.pop_results();
        assert_eq!(3, results2.len());
        assert_eq!(result6.child_key, results2[0].child_key);
        assert_eq!(result2.child_key, results2[1].child_key);
        assert_eq!(result5.child_key, results2[2].child_key);

        // Add empty set.
        let mut set1 = SearchSet {
            max_results: 3,
            max_extra_results: 1,
            ..Default::default()
        };
        set1.add_all(vec![result1.clone(), result2, result1, result3, result4]);
        let mut set2 = SearchSet {
            max_results: 2,
            max_extra_results: 1,
            ..Default::default()
        };
        set1.append_set(&mut set2);
        assert_eq!(5, set1.count());
    }

    #[test]
    fn test_find_best_distances() {
        let result1 = create_result(3.0, 0.5, 100, 10);
        let result2 = create_result(6.0, 1.0, 200, 20);
        let result3 = create_result(1.0, 0.5, 300, 30);
        let result4 = create_result(4.0, 0.5, 400, 40);
        let result5 = create_result(6.0, 1.5, 500, 50);
        let result6 = create_result(5.0, 1.0, 600, 60);
        let result7 = create_result(4.0, 1.5, 700, 70);
        let result8 = create_result(0.5, 0.5, 800, 80);

        let mut search_set = SearchSet {
            max_results: 2,
            max_extra_results: 1,
            ..Default::default()
        };
        search_set.add_all(vec![
            result1.clone(),
            result2,
            result3,
            result4,
            result1.clone(),
            result5,
            result6,
            result7,
            result1,
            result8,
        ]);

        let distances = vec![0.0; 0];
        assert_eq!(Vec::<f64>::new(), search_set.find_best_distances(distances));

        let distances = vec![0.0; 1];
        let result = search_set.find_best_distances(distances);
        assert_eq!(1, result.len());
        assert_eq!(0.5, result[0]);

        let distances = vec![0.0; 4];
        let result = search_set.find_best_distances(distances);
        assert_eq!(4, result.len());
        assert!(result.contains(&0.5));
        assert!(result.contains(&3.0));
        assert!(result.contains(&1.0));

        let distances = vec![0.0; 8];
        let result = search_set.find_best_distances(distances);
        assert_eq!(8, result.len());

        let distances = vec![0.0; 12];
        let result = search_set.find_best_distances(distances);
        assert_eq!(10, result.len()); // Only 10 unique results
    }

    #[test]
    fn test_find_best_distances_recomputes_max() {
        let mut search_set = SearchSet {
            max_results: 3,
            ..Default::default()
        };
        search_set.add_all(vec![
            create_result(1.0, 0.0, 100, 1),
            create_result(2.0, 0.0, 200, 2),
            create_result(3.0, 0.0, 300, 3),
            create_result(2.5, 0.0, 400, 4),
            create_result(2.6, 0.0, 500, 5),
        ]);

        let mut distances = search_set.find_best_distances(vec![0.0; 3]);
        distances.sort_by(|a, b| a.partial_cmp(b).unwrap_or(Ordering::Equal));
        assert_eq!(distances, vec![1.0, 2.0, 2.5]);
    }

    #[test]
    fn test_excluded_partitions() {
        let result1 = create_result(3.0, 0.5, 100, 10);
        let result2 = create_result(6.0, 1.0, 200, 20);
        let result3 = create_result(1.0, 0.5, 300, 30);
        let result4 = create_result(4.0, 0.5, 400, 40);
        let result5 = create_result(6.0, 1.5, 500, 50);
        let result6 = create_result(5.0, 1.0, 600, 60);
        let result7 = create_result(4.0, 1.5, 700, 70);
        let result8 = create_result(0.5, 0.5, 800, 80);
        let result9 = create_result(9.0, 1.0, 500, 90);

        let mut search_set = SearchSet {
            max_results: 9,
            excluded_partitions: vec![100, 500, 800],
            ..Default::default()
        };
        search_set.add_all(vec![
            result1.clone(),
            result2.clone(),
            result3.clone(),
            result4.clone(),
            result1.clone(),
            result5,
            result6.clone(),
            result7.clone(),
            result8,
            result9,
        ]);

        let results = search_set.pop_results();
        assert_eq!(5, results.len());
        assert_eq!(result3.child_key, results[0].child_key);
        assert_eq!(result4.child_key, results[1].child_key);
        assert_eq!(result7.child_key, results[2].child_key);
        assert_eq!(result6.child_key, results[3].child_key);
        assert_eq!(result2.child_key, results[4].child_key);

        let mut set1 = SearchSet {
            max_results: 3,
            excluded_partitions: vec![200],
            ..Default::default()
        };
        let mut set2 = SearchSet {
            max_results: 3,
            ..Default::default()
        };
        set2.add_all(vec![result1, result2, result3.clone()]);
        set1.append_set(&mut set2);
        let results = set1.pop_results();
        assert_eq!(2, results.len());
        assert_eq!(result3.child_key, results[0].child_key);
    }
}
