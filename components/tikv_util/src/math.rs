// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::sync::{
    Mutex,
    atomic::{AtomicU32, Ordering},
};

use num_traits::{CheckedAdd, Zero};

/// Returns the sum, or `None` if any intermediate addition overflows.
/// An empty slice sums to zero.
pub fn checked_sum<T: CheckedAdd + Zero>(values: &[T]) -> Option<T> {
    values
        .iter()
        .try_fold(T::zero(), |sum, value| sum.checked_add(value))
}

struct MovingAvgU32Inner {
    buffer: Vec<u32>,
    current_index: usize,
    sum: u32,
}

pub struct MovingAvgU32 {
    protected: Mutex<MovingAvgU32Inner>,
    cached_avg: AtomicU32,
}

impl MovingAvgU32 {
    pub fn new(size: usize) -> Self {
        MovingAvgU32 {
            protected: Mutex::new(MovingAvgU32Inner {
                buffer: vec![0; size],
                current_index: 0,
                sum: 0,
            }),
            cached_avg: AtomicU32::new(0),
        }
    }

    pub fn add(&self, sample: u32) -> (u32, u32) {
        let mut inner = self.protected.lock().unwrap();
        let current_index = (inner.current_index + 1) % inner.buffer.len();
        inner.current_index = current_index;
        let old_avg = inner.sum / inner.buffer.len() as u32;
        inner.sum = inner.sum + sample - inner.buffer[current_index];
        inner.buffer[current_index] = sample;
        let new_avg = inner.sum / inner.buffer.len() as u32;
        self.cached_avg.store(new_avg, Ordering::Relaxed);
        (old_avg, new_avg)
    }

    pub fn fetch(&self) -> u32 {
        self.cached_avg.load(Ordering::Relaxed)
    }

    pub fn clear(&self) {
        let mut inner = self.protected.lock().unwrap();
        inner.buffer.fill(0);
        inner.current_index = 0;
        inner.sum = 0;
        self.cached_avg.store(0, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_checked_sum_returns_sum_or_none_on_usize_overflow() {
        assert_eq!(checked_sum::<usize>(&[]), Some(0));
        assert_eq!(checked_sum::<usize>(&[0, 0]), Some(0));
        assert_eq!(checked_sum::<usize>(&[1, 2, 3, 4]), Some(10));
        assert_eq!(checked_sum(&[usize::MAX]), Some(usize::MAX));
        assert_eq!(checked_sum(&[usize::MAX - 1, 1]), Some(usize::MAX));
        assert_eq!(checked_sum(&[usize::MAX, 0]), Some(usize::MAX));
        assert_eq!(checked_sum(&[usize::MAX, 1]), None);
        assert_eq!(checked_sum(&[usize::MAX - 1, 1, 1]), None);
    }

    #[test]
    fn test_checked_sum_rejects_unsigned_integer_overflow() {
        assert_eq!(checked_sum(&[u8::MAX - 1, 1]), Some(u8::MAX));
        assert_eq!(checked_sum(&[u8::MAX, 1]), None);
        assert_eq!(checked_sum(&[u16::MAX, 1]), None);
        assert_eq!(checked_sum(&[u32::MAX, 1]), None);
        assert_eq!(checked_sum(&[u64::MAX, 1]), None);
        assert_eq!(checked_sum(&[u128::MAX, 1]), None);
    }

    #[test]
    fn test_checked_sum_rejects_signed_integer_overflow_and_underflow() {
        assert_eq!(checked_sum::<i8>(&[]), Some(0));
        assert_eq!(checked_sum::<i8>(&[-2, 3, -1]), Some(0));
        assert_eq!(checked_sum(&[i8::MAX - 1, 1]), Some(i8::MAX));
        assert_eq!(checked_sum(&[i8::MIN + 1, -1]), Some(i8::MIN));
        assert_eq!(checked_sum(&[i8::MAX, 1]), None);
        assert_eq!(checked_sum(&[i8::MIN, -1]), None);
        // Reject intermediate overflow even when the mathematical total fits.
        assert_eq!(checked_sum(&[i8::MAX, 1, -1]), None);
        assert_eq!(checked_sum(&[i8::MIN, -1, 1]), None);
        assert_eq!(checked_sum(&[i16::MIN, -1]), None);
        assert_eq!(checked_sum(&[i32::MAX, 1]), None);
        assert_eq!(checked_sum(&[i64::MIN, -1]), None);
        assert_eq!(checked_sum(&[i128::MAX, 1]), None);
        assert_eq!(checked_sum(&[isize::MIN, -1]), None);
    }

    #[test]
    fn test_monotonic_sequence() {
        let avg = MovingAvgU32::new(5);
        for i in (0..100).rev() {
            avg.add(i);
            if 100 - i >= 5 {
                assert_eq!(avg.fetch(), i + 2);
            } else {
                assert_eq!(avg.fetch(), ((i + 99) * (100 - i) / 10));
            }
        }
        avg.clear();
        for i in 0..100 {
            avg.add(i);
            if i >= 4 {
                assert_eq!(avg.fetch(), i - 2);
            } else {
                assert_eq!(avg.fetch(), (i * (i + 1) / 10));
            }
        }
    }

    #[test]
    fn test_random_sequence() {
        use rand::Rng;
        let mut rng = rand::thread_rng();

        let avg = MovingAvgU32::new(105);
        let mut external_sum = 0;
        for _ in 0..100 {
            let n: u32 = rng.gen_range(0..u32::MAX / 100);
            external_sum += n;
            avg.add(n);
            assert_eq!(avg.fetch(), external_sum / 105);
        }
    }
}
