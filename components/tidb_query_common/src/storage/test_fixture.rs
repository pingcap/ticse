// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    collections::{BTreeMap, btree_map},
    sync::Arc,
};

use super::{Result, range::*};

pub type ErrorBuilder = Box<dyn Send + Sync + Fn() -> crate::error::StorageError>;

pub type FixtureValue = std::result::Result<Vec<u8>, ErrorBuilder>;

/// A `Storage` implementation that returns fixed source data (i.e. fixture).
/// Useful in tests.
#[derive(Clone)]
pub struct FixtureStorage {
    data: Arc<BTreeMap<Vec<u8>, FixtureValue>>,
    commit_ts: Arc<BTreeMap<Vec<u8>, u64>>,
    data_view_unsafe: Option<btree_map::Range<'static, Vec<u8>, FixtureValue>>,
    is_backward_scan: bool,
    is_key_only: bool,
    load_commit_ts: bool,
    scanned_bytes: usize,
    cacheable: bool,
}

impl FixtureStorage {
    pub fn new(data: BTreeMap<Vec<u8>, FixtureValue>) -> Self {
        Self {
            data: Arc::new(data),
            commit_ts: Arc::new(BTreeMap::new()),
            data_view_unsafe: None,
            is_backward_scan: false,
            is_key_only: false,
            load_commit_ts: false,
            scanned_bytes: 0,
            cacheable: false,
        }
    }

    /// Attaches commit timestamps to fixture keys for tests that request MVCC
    /// metadata.
    pub fn with_commit_ts(mut self, commit_ts: BTreeMap<Vec<u8>, u64>) -> Self {
        self.commit_ts = Arc::new(commit_ts);
        self
    }

    /// Allows this fixture to produce cacheable responses.
    pub fn with_cacheable_data(mut self) -> Self {
        self.cacheable = true;
        self
    }
}

impl<'a, 'b> From<&'b [(&'a [u8], &'a [u8])]> for FixtureStorage {
    fn from(v: &'b [(&'a [u8], &'a [u8])]) -> FixtureStorage {
        let tree: BTreeMap<_, _> = v
            .iter()
            .map(|(k, v)| (k.to_vec(), Ok(v.to_vec())))
            .collect();
        Self::new(tree)
    }
}

impl From<Vec<(Vec<u8>, Vec<u8>)>> for FixtureStorage {
    fn from(v: Vec<(Vec<u8>, Vec<u8>)>) -> FixtureStorage {
        let tree: BTreeMap<_, _> = v.into_iter().map(|(k, v)| (k, Ok(v))).collect();
        Self::new(tree)
    }
}

#[maybe_async::async_trait]
impl super::Storage for FixtureStorage {
    type Statistics = ();

    #[maybe_async]
    async fn begin_scan(
        &mut self,
        is_backward_scan: bool,
        is_key_only: bool,
        load_commit_ts: bool,
        range: IntervalRange,
    ) -> Result<()> {
        let data_view = self
            .data
            .range(range.lower_inclusive..range.upper_exclusive);
        // Erase the lifetime to be 'static.
        self.data_view_unsafe = unsafe {
            Some(std::mem::transmute::<
                btree_map::Range<'_, Vec<u8>, FixtureValue>,
                btree_map::Range<'static, Vec<u8>, FixtureValue>,
            >(data_view))
        };
        self.is_backward_scan = is_backward_scan;
        self.is_key_only = is_key_only;
        self.load_commit_ts = load_commit_ts;
        Ok(())
    }

    #[maybe_async]
    async fn scan_next_entry(&mut self) -> Result<Option<super::OwnedKvPairEntry>> {
        let value = if !self.is_backward_scan {
            // During the call of this function, `data` must be valid and we are only
            // returning data clones to outside, so this access is safe.
            self.data_view_unsafe.as_mut().unwrap().next()
        } else {
            self.data_view_unsafe.as_mut().unwrap().next_back()
        };
        match value {
            None => Ok(None),
            Some((k, Ok(v))) => {
                let value = if !self.is_key_only {
                    v.clone()
                } else {
                    Vec::new()
                };
                self.scanned_bytes += k.len() + value.len();
                Ok(Some(super::OwnedKvPairEntry {
                    key: k.clone(),
                    value,
                    commit_ts: self
                        .load_commit_ts
                        .then(|| self.commit_ts.get(k).copied())
                        .flatten(),
                }))
            }
            Some((_k, Err(err_producer))) => Err(err_producer()),
        }
    }

    #[maybe_async]
    async fn get_entry(
        &mut self,
        is_key_only: bool,
        load_commit_ts: bool,
        range: PointRange,
    ) -> Result<Option<super::OwnedKvPairEntry>> {
        let r = self.data.get(&range.0);
        match r {
            None => Ok(None),
            Some(Ok(v)) => {
                let value = if !is_key_only { v.clone() } else { Vec::new() };
                self.scanned_bytes += range.0.len() + value.len();
                Ok(Some(super::OwnedKvPairEntry {
                    commit_ts: load_commit_ts
                        .then(|| self.commit_ts.get(&range.0).copied())
                        .flatten(),
                    key: range.0,
                    value,
                }))
            }
            Some(Err(err_producer)) => Err(err_producer()),
        }
    }

    fn collect_statistics(&mut self, _dest: &mut Self::Statistics) {}

    fn scanned_bytes(&self) -> usize {
        self.scanned_bytes
    }

    fn met_uncacheable_data(&self) -> Option<bool> {
        self.cacheable.then_some(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{OwnedKvPairEntry, Storage};

    fn entry(key: &[u8], value: &[u8]) -> OwnedKvPairEntry {
        OwnedKvPairEntry {
            key: key.to_vec(),
            value: value.to_vec(),
            commit_ts: None,
        }
    }

    #[test]
    fn test_basic() {
        let data: &[(&'static [u8], &'static [u8])] = &[
            (b"foo", b"1"),
            (b"bar", b"2"),
            (b"foo_2", b"3"),
            (b"bar_2", b"4"),
            (b"foo_3", b"5"),
        ];
        let mut storage = FixtureStorage::from(data);

        // Get Key only = false
        assert_eq!(
            storage
                .get_entry(false, false, PointRange::from("a"))
                .unwrap(),
            None
        );
        assert_eq!(
            storage
                .get_entry(false, false, PointRange::from("foo"))
                .unwrap(),
            Some(entry(b"foo", b"1"))
        );

        // Get Key only = true
        assert_eq!(
            storage
                .get_entry(true, false, PointRange::from("a"))
                .unwrap(),
            None
        );
        assert_eq!(
            storage
                .get_entry(true, false, PointRange::from("foo"))
                .unwrap(),
            Some(entry(b"foo", b""))
        );

        // Scan Backward = false, Key only = false
        storage
            .begin_scan(false, false, false, IntervalRange::from(("foo", "foo_3")))
            .unwrap();

        assert_eq!(
            storage.scan_next_entry().unwrap(),
            Some(entry(b"foo", b"1"))
        );

        let mut s2 = storage.clone();
        assert_eq!(s2.scan_next_entry().unwrap(), Some(entry(b"foo_2", b"3")));

        assert_eq!(
            storage.scan_next_entry().unwrap(),
            Some(entry(b"foo_2", b"3"))
        );
        assert_eq!(storage.scan_next_entry().unwrap(), None);
        assert_eq!(storage.scan_next_entry().unwrap(), None);

        assert_eq!(s2.scan_next_entry().unwrap(), None);
        assert_eq!(s2.scan_next_entry().unwrap(), None);

        // Scan Backward = false, Key only = false
        storage
            .begin_scan(false, false, false, IntervalRange::from(("bar", "bar_2")))
            .unwrap();

        assert_eq!(
            storage.scan_next_entry().unwrap(),
            Some(entry(b"bar", b"2"))
        );
        assert_eq!(storage.scan_next_entry().unwrap(), None);

        // Scan Backward = false, Key only = true
        storage
            .begin_scan(false, true, false, IntervalRange::from(("bar", "foo_")))
            .unwrap();

        assert_eq!(storage.scan_next_entry().unwrap(), Some(entry(b"bar", b"")));
        assert_eq!(
            storage.scan_next_entry().unwrap(),
            Some(entry(b"bar_2", b""))
        );
        assert_eq!(storage.scan_next_entry().unwrap(), Some(entry(b"foo", b"")));
        assert_eq!(storage.scan_next_entry().unwrap(), None);

        // Scan Backward = true, Key only = false
        storage
            .begin_scan(true, false, false, IntervalRange::from(("foo", "foo_3")))
            .unwrap();

        assert_eq!(
            storage.scan_next_entry().unwrap(),
            Some(entry(b"foo_2", b"3"))
        );
        assert_eq!(
            storage.scan_next_entry().unwrap(),
            Some(entry(b"foo", b"1"))
        );
        assert_eq!(storage.scan_next_entry().unwrap(), None);
        assert_eq!(storage.scan_next_entry().unwrap(), None);

        // Scan empty range
        storage
            .begin_scan(false, false, false, IntervalRange::from(("faa", "fab")))
            .unwrap();
        assert_eq!(storage.scan_next_entry().unwrap(), None);

        storage
            .begin_scan(false, false, false, IntervalRange::from(("foo", "foo")))
            .unwrap();
        assert_eq!(storage.scan_next_entry().unwrap(), None);
    }
}
