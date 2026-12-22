// Copyright 2017 PingCAP, Inc.
// Copyright 2017 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2023 PingCAP, Inc.

use collections::{HashMap, HashSet};
use mur3::murmurhash3_x64_128;

/// A sampled sketch counts how many times it saw a hash up to this value. The
/// NDV estimate needs the hashes seen exactly once and exactly twice.
const MAX_SAMPLE_COUNT: u8 = 4;

/// FMSketch (Flajolet-Martin Sketch) is a probabilistic data structure that
/// estimates the count of unique elements in a stream. It employs a hash
/// function to convert each element into a binary number and then counts the
/// trailing zeroes in each hashed value. **This variant of the FM sketch uses a
/// set to store unique hashed values and a binary mask to track the maximum
/// number of trailing zeroes.** The estimated count of distinct values is
/// calculated as 2^r * count, where 'r' is the maximum number of trailing
/// zeroes observed and 'count' is the number of unique hashed values. The
/// fundamental idea is that our hash function maps the input domain onto a
/// logarithmic scale. This is achieved by hashing the input value and counting
/// the number of trailing zeroes in the binary representation of the hash
/// value. Each distinct value is mapped to 'i' with a probability of 2^-(i+1).
/// For example, a value is mapped to 0 with a probability of 1/2, to 1 with a
/// probability of 1/4, to 2 with a probability of 1/8, and so on. This is
/// achieved by hashing the input value and counting the trailing zeroes in the
/// hash value. If we have a set of 'n' distinct values, the count of distinct
/// values with 'r' trailing zeroes is n / 2^r. Therefore, the estimated count
/// of distinct values is 2^r * count = n. The level-by-level approach increases
/// the accuracy of the estimation by ensuring a minimum count of distinct
/// values at each level. This way, the final estimation is less likely to be
/// skewed by outliers. For more details, refer to the following papers:
///  1. https://www.vldb.org/conf/2001/P541.pdf
///  2. https://algo.inria.fr/flajolet/Publications/FlMa85.pdf
#[derive(Clone)]
pub struct FmSketch {
    /// A binary mask used to track the maximum number of trailing zeroes in the
    /// hashed values. Also used to track the level of the sketch.
    /// Every time the retained hashes exceed the maximum size, the mask
    /// will be moved to the next level.
    mask: u64,
    /// The maximum number of retained hashes. If the count exceeds this value,
    /// the mask will be moved to the next level. And only the hashed values
    /// with trailing zeroes greater than or equal to the new mask are kept.
    max_size: usize,
    /// All hashes in full-input mode; empty in sampled mode.
    hash_set: HashSet<u64>,
    /// The hashes in sampled mode, each with the number of times it was seen,
    /// at most `MAX_SAMPLE_COUNT`. `None` keeps full-input mode free of
    /// duplicate tracking.
    sample_counts: Option<HashMap<u64, u8>>,
}

impl FmSketch {
    /// Creates a new FmSketch with the given maximum size.
    pub fn new(max_size: usize) -> FmSketch {
        FmSketch {
            mask: 0,
            max_size,
            hash_set: HashSet::with_capacity_and_hasher(max_size + 1, Default::default()),
            sample_counts: None,
        }
    }

    pub fn track_duplicates(&mut self) {
        // A hash that is already in the sketch would count as seen one time.
        debug_assert!(self.hash_set.is_empty());
        self.sample_counts = Some(HashMap::default());
    }

    pub fn insert(&mut self, bytes: &[u8]) {
        let hash = murmurhash3_x64_128(bytes, 0).0;
        self.insert_hash_value(hash);
    }

    pub fn into_proto(self) -> tipb::FmSketch {
        let mut proto = tipb::FmSketch::default();
        proto.set_mask(self.mask);
        let hash = self.hash_set.into_iter().collect();
        proto.set_hashset(hash);
        for (hash, count) in self.sample_counts.into_iter().flatten() {
            match count {
                1 => proto.mut_hashset().push(hash),
                2 => proto.mut_double_hashset().push(hash),
                3 => proto.mut_triple_hashset().push(hash),
                _ => proto.mut_multi_hashset().push(hash),
            }
        }
        proto
    }

    pub fn insert_hash_value(&mut self, hash_val: u64) {
        self.insert_counted_hash(hash_val, 1);
    }

    /// Inserts a hash that its source, a row or a merged sketch, saw `count`
    /// times.
    fn insert_counted_hash(&mut self, hash_val: u64, count: u8) {
        // If the hashed value is already covered by the mask, we can skip it.
        // This is because the number of trailing zeroes in the hashed value is less
        // than the mask.
        if (hash_val & self.mask) != 0 {
            return;
        }
        if let Some(sample_counts) = &mut self.sample_counts {
            let kept = sample_counts.entry(hash_val).or_insert(0);
            *kept = MAX_SAMPLE_COUNT.min(*kept + count);
        } else {
            // Put the hashed value into the hashset.
            self.hash_set.insert(hash_val);
        }
        // We track the unique hashed values level by level to ensure a minimum count of
        // distinct values at each level. This way, the final estimation is less
        // likely to be skewed by outliers.
        if self.hash_set.len() + self.sample_counts.as_ref().map_or(0, HashMap::len) > self.max_size
        {
            // If the size of the hashset exceeds the maximum size, move the mask to the
            // next level.
            self.mask = (self.mask << 1) | 1;
            // Clean up the hashset by removing the hashed values with trailing zeroes less
            // than the new mask.
            self.filter();
        }
    }

    fn filter(&mut self) {
        let mask = self.mask;
        self.hash_set.retain(|&x| x & mask == 0);
        if let Some(sample_counts) = &mut self.sample_counts {
            sample_counts.retain(|&x, _| x & mask == 0);
        }
    }

    /// Merges `other` into `self` so the result estimates the distinct count
    /// of the union. `self.max_size` remains the bound; `other` is expected
    /// to share it.
    pub fn merge(&mut self, other: &FmSketch) {
        // A sketch at mask `m` holds exactly the seen hashes with `h & m == 0`,
        // so the union is representable only at the coarser (larger) mask:
        // adopt it and drop the hashes it excludes first, then insert the
        // rest through `insert_counted_hash`, which escalates the mask again if
        // `max_size` is exceeded. Mirrors TiDB's `FMSketch.MergeFMSketch`:
        // https://github.com/pingcap/tidb/blob/master/pkg/statistics/fmsketch.go
        if self.mask < other.mask {
            self.mask = other.mask;
            self.filter();
        }
        for hash in &other.hash_set {
            self.insert_hash_value(*hash);
        }
        for (&hash, &count) in other.sample_counts.iter().flatten() {
            self.insert_counted_hash(hash, count);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{iter::repeat_n, slice::from_ref};

    use tidb_query_datatype::{
        codec::{Result, datum, datum::Datum},
        expr::EvalContext,
    };

    use super::*;

    struct TestData {
        samples: Vec<Datum>,
        rc: Vec<Datum>,
        pk: Vec<Datum>,
    }

    fn generate_samples(count: usize) -> Vec<Datum> {
        let start = 1000;
        let mut samples: Vec<usize> = (0..1)
            .chain(repeat_n(2, start - 1))
            .chain(1000..count)
            .collect();
        let mut id = start;
        while id < count {
            samples[id] += 1;
            id += 3;
        }

        id = start;
        while id < count {
            samples[id] += 2;
            id += 5;
        }
        samples.into_iter().map(|v| Datum::I64(v as i64)).collect()
    }

    impl Default for TestData {
        fn default() -> TestData {
            let samples = generate_samples(10000);
            let count = 100000;
            let rc = generate_samples(count);
            TestData {
                samples,
                rc,
                pk: (0..count as i64).map(Datum::I64).collect(),
            }
        }
    }

    fn build_fmsketch(values: &[Datum], max_size: usize) -> Result<FmSketch> {
        let mut s = FmSketch::new(max_size);
        for value in values {
            let bytes = datum::encode_value(&mut EvalContext::default(), from_ref(value))?;
            s.insert(&bytes);
        }
        Ok(s)
    }

    impl FmSketch {
        // ndv returns the approximate number of distinct elements
        pub fn ndv(&self) -> u64 {
            // The estimated count of distinct values is 2^r * count, where 'r' is the
            // maximum number of trailing zeroes observed and 'count' is the number of
            // unique hashed values. The fundamental idea is that the hash
            // function maps the input domain onto a logarithmic scale.
            // This is achieved by hashing the input value and counting the number of
            // trailing zeroes in the binary representation of the hash value.
            // So the count of distinct values with 'r' trailing zeroes is n / 2^r, where
            // 'n' is the number of distinct values. Therefore, the estimated
            // count of distinct values is 2^r * count = n.
            (self.mask + 1) * (self.hash_set.len() as u64)
        }
    }

    // This test was ported from https://github.com/pingcap/tidb/blob/a7bcc2b335a5b631a7a20a193709ec5a376ef8eb/statistics/fmsketch_test.go.
    #[test]
    fn test_sketch() {
        let max_size = 1000;
        let data = TestData::default();
        let sample = build_fmsketch(&data.samples, max_size).unwrap();
        assert_eq!(sample.ndv(), 6232);
        let rc = build_fmsketch(&data.rc, max_size).unwrap();
        assert_eq!(rc.ndv(), 73344);
        let pk = build_fmsketch(&data.pk, max_size).unwrap();
        assert_eq!(pk.ndv(), 100480);

        let max_size = 2;
        let mut sketch = FmSketch::new(max_size);
        sketch.insert_hash_value(1);
        sketch.insert_hash_value(2);
        assert_eq!(sketch.hash_set.len(), max_size);
        sketch.insert_hash_value(4);
        assert_eq!(sketch.hash_set.len(), max_size);
    }

    #[test]
    fn test_merge_adopts_higher_mask_and_preserves_bounds() {
        let mut receiver = FmSketch::new(2);
        receiver.mask = 1;
        receiver.hash_set.insert(4);
        let mut source = FmSketch::new(2);
        source.mask = 3;
        source.hash_set.extend([8, 12]);

        receiver.merge(&source);

        assert!(receiver.mask >= source.mask);
        assert!(receiver.hash_set.len() <= receiver.max_size);
        assert!(
            receiver
                .hash_set
                .iter()
                .all(|hash| hash & receiver.mask == 0)
        );

        // The counts must survive both cross-input duplicates and a higher
        // mask, regardless of which input is merged first.
        //
        // `whole` comes from the same insert code as the merge inputs, so a
        // comparison with `whole` alone cannot detect a wrong rule that both
        // sides share, for example a cap on the counts that is too low. The
        // literal values detect it. With a capacity of 2 the mask reaches 3,
        // and only 0 and 64 pass that mask.
        for (capacity, mask, counts) in [
            (2, 3, vec![(0, 2), (64, 4)]),
            (16, 0, vec![(0, 2), (1, 3), (2, 1), (3, 1), (64, 4)]),
        ] {
            let build = |values: &[u64]| {
                let mut sketch = FmSketch::new(capacity);
                sketch.track_duplicates();
                for &value in values {
                    sketch.insert_hash_value(value);
                }
                sketch
            };
            let whole = build(&[0, 1, 1, 2, 64, 64, 0, 1, 3, 64, 64, 64]);
            assert_eq!(whole.mask, mask);
            assert_eq!(whole.sample_counts, Some(counts.into_iter().collect()));
            let left = build(&[0, 1, 1, 2, 64, 64]);
            let right = build(&[0, 1, 3, 64, 64, 64]);
            for (mut first, second) in [(left.clone(), right.clone()), (right, left)] {
                first.merge(&second);
                assert_eq!(first.mask, whole.mask);
                assert_eq!(first.sample_counts, whole.sample_counts);
            }
        }
    }
}
