// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

mod range;
pub mod ranges_iter;
mod row_value;
pub mod scanner;
pub mod test_fixture;

use anyhow::anyhow;
use async_trait::async_trait;
use kvproto::{coprocessor::KeyRange, metapb::Region};
use raft;

pub use self::{
    range::*,
    row_value::{ColumnRow, RequestedColumns, RowBlock, RowCell, RowValue},
};
use crate::error::StorageError;

pub type Result<T> = std::result::Result<T, crate::error::StorageError>;

pub type OwnedKvPair = (Vec<u8>, Vec<u8>);

/// An owned key-value pair with optional MVCC metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnedKvPairEntry {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    /// The commit timestamp of `value`, or `None` when it was not requested.
    pub commit_ts: Option<u64>,
}

/// An owned query row that can retain shared storage backing across scan steps.
#[derive(Debug)]
pub struct OwnedRowPairEntry {
    pub key: Vec<u8>,
    pub value: RowValue,
    /// The commit timestamp, when requested by the scan.
    pub commit_ts: Option<u64>,
}

impl From<OwnedKvPairEntry> for OwnedRowPairEntry {
    fn from(entry: OwnedKvPairEntry) -> Self {
        Self {
            key: entry.key,
            value: entry.value.into(),
            commit_ts: entry.commit_ts,
        }
    }
}

/// The abstract storage interface. The table scan and index scan executor
/// relies on a `Storage` implementation to provide source data.
#[maybe_async::async_trait]
pub trait Storage: Send {
    type Statistics;

    // TODO: Use const generics.
    // TODO: Use reference is better.
    #[maybe_async]
    fn begin_scan(
        &mut self,
        is_backward_scan: bool,
        is_key_only: bool,
        load_commit_ts: bool,
        range: IntervalRange,
    ) -> Result<()>;

    #[maybe_async]
    fn scan_next_entry(&mut self) -> Result<Option<OwnedKvPairEntry>>;

    /// Offers field access with the number of deduplicated stored columns to
    /// read. `None` retains byte access; a storage implementation may also
    /// return bytes when this count is at least the row's present-field count.
    fn set_row_value_column_count(&mut self, _projected_column_count: Option<usize>) {}

    /// Fetches the next row, retaining storage backing when supported.
    #[maybe_async]
    fn scan_next_row_entry(&mut self) -> Result<Option<OwnedRowPairEntry>> {
        Ok(self.scan_next_entry().await?.map(Into::into))
    }

    /// Where supported, advance the open interval to an inclusive forward or
    /// exclusive backward boundary. The caller also filters returned keys,
    /// so storage without cursor positioning can continue sequentially.
    #[maybe_async]
    async fn advance_scan(&mut self, _boundary: &[u8]) -> Result<()> {
        Ok(())
    }

    #[maybe_async]
    fn get_entry(
        &mut self,
        is_key_only: bool,
        load_commit_ts: bool,
        range: PointRange,
    ) -> Result<Option<OwnedKvPairEntry>>;

    fn met_uncacheable_data(&self) -> Option<bool>;

    fn collect_statistics(&mut self, dest: &mut Self::Statistics);

    /// Returns cumulative scanned bytes without draining storage statistics.
    fn scanned_bytes(&self) -> usize;

    fn get_read_ts(&self) -> u64 {
        u64::MAX
    }

    /// Returns whether the underlying snapshot can be read synchronously.
    fn is_snapshot_sync(&self) -> bool {
        true
    }
}

#[maybe_async::async_trait]
impl<T: Storage + ?Sized> Storage for Box<T> {
    type Statistics = T::Statistics;

    #[maybe_async]
    async fn begin_scan(
        &mut self,
        is_backward_scan: bool,
        is_key_only: bool,
        load_commit_ts: bool,
        range: IntervalRange,
    ) -> Result<()> {
        (**self)
            .begin_scan(is_backward_scan, is_key_only, load_commit_ts, range)
            .await
    }

    #[maybe_async]
    async fn scan_next_entry(&mut self) -> Result<Option<OwnedKvPairEntry>> {
        (**self).scan_next_entry().await
    }

    fn set_row_value_column_count(&mut self, projected_column_count: Option<usize>) {
        (**self).set_row_value_column_count(projected_column_count);
    }

    #[maybe_async]
    async fn scan_next_row_entry(&mut self) -> Result<Option<OwnedRowPairEntry>> {
        (**self).scan_next_row_entry().await
    }

    #[maybe_async]
    async fn advance_scan(&mut self, boundary: &[u8]) -> Result<()> {
        (**self).advance_scan(boundary).await
    }

    #[maybe_async]
    async fn get_entry(
        &mut self,
        is_key_only: bool,
        load_commit_ts: bool,
        range: PointRange,
    ) -> Result<Option<OwnedKvPairEntry>> {
        (**self).get_entry(is_key_only, load_commit_ts, range).await
    }

    fn met_uncacheable_data(&self) -> Option<bool> {
        (**self).met_uncacheable_data()
    }

    fn collect_statistics(&mut self, dest: &mut Self::Statistics) {
        (**self).collect_statistics(dest);
    }

    fn scanned_bytes(&self) -> usize {
        (**self).scanned_bytes()
    }

    fn is_snapshot_sync(&self) -> bool {
        (**self).is_snapshot_sync()
    }
}

pub type StateRole = raft::StateRole;

/// The result of find_region_by_key
#[derive(Debug, Clone, PartialEq)]
pub enum FindRegionResult {
    /// A region that contains the specified key is found.
    Found { region: Region, role: StateRole },
    /// No region that contains the specified key is found.
    /// The field `next_region_start` indicates the start key of the nearest
    /// region in the local store after the specified key.
    /// For example, if the regions are distributed in the local store as
    /// follows: | ------------- [a, b) ------- c ------ [d, e) ------------- |
    ///                            |            |          |
    ///                         region1        key       region2
    /// Because the region of the key is found in the local store,
    /// NotFound { next_region_start: "d" } will be returned.
    /// It is useful to get the "hole" after the specified key in the local
    /// store, and the caller can use it to determine whether the following keys
    /// can be located in the local store or not without accessing the
    /// storage.
    NotFound { next_region_start: Option<Vec<u8>> },
}

impl FindRegionResult {
    /// Creates a `FindRegionResult` with the found region and its role.
    #[inline]
    pub fn with_found(region: Region, role: StateRole) -> Self {
        FindRegionResult::Found { region, role }
    }

    /// Creates a `FindRegionResult` with no region found; the next region start
    /// key is attached.
    #[inline]
    pub fn with_not_found(next_region_start: Option<Vec<u8>>) -> Self {
        FindRegionResult::NotFound { next_region_start }
    }

    #[inline]
    pub fn is_found(&self) -> bool {
        matches!(self, FindRegionResult::Found { .. })
    }
}

/// The abstract interface for accessing some extra region storages in the
/// cop-task.
/// For example, in the `IndexLookUp` executor can use it to find the regions
/// and storages where the primary keys are located.
#[async_trait]
pub trait RegionStorageAccessor: Sync + Send + Clone {
    type Storage;

    /// Find the region that contains the specified key.
    /// If found, `FindRegionResult::Found`, which contains the region and its
    /// role will be returned.
    /// Otherwise, `FindRegionResult::NotFound` will be returned.
    /// The argument `key` should be the comparable format, you should use
    /// `Key::from_raw` encode the raw key.
    async fn find_region_by_key(&self, key: &[u8]) -> FindRegionResult;
    /// Get the local storage for the specified region.
    /// It receives a region and a list of key ranges which need to be scanned.
    async fn get_local_region_storage(
        &self,
        region: &Region,
        key_ranges: &[KeyRange],
    ) -> Result<Self::Storage>;
    /// Get the original cop-task region id.
    fn get_original_region_id(&self) -> Option<u64> {
        None
    }
}

/// StubAccessor is only a placeholder that does not provide any real
/// functionality.
/// It should not be instantiated.
#[derive(Debug)]
pub struct StubAccessor<S> {
    _phantom: std::marker::PhantomData<fn() -> S>,
}

impl<S> StubAccessor<S> {
    pub fn none() -> Option<Self> {
        None
    }
}

impl<S> Clone for StubAccessor<S> {
    fn clone(&self) -> Self {
        StubAccessor {
            _phantom: std::marker::PhantomData,
        }
    }
}

#[async_trait]
impl<S> RegionStorageAccessor for StubAccessor<S> {
    type Storage = S;

    async fn find_region_by_key(&self, _key: &[u8]) -> FindRegionResult {
        FindRegionResult::with_not_found(None)
    }

    async fn get_local_region_storage(
        &self,
        _region: &Region,
        _key_ranges: &[KeyRange],
    ) -> Result<Self::Storage> {
        Err(StorageError::from(anyhow!("unsupported")))
    }
}
