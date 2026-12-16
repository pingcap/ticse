// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{num::NonZeroU64, sync::Arc};

use kvengine::SnapAccess;
use kvproto::{kvrpcpb::ExtraOp as TxnExtraOp, metapb::Region};
use pd_client::BucketMeta;
use raftstore::store::TxnExt;

/// Snapshot of a region.
///
/// Only data within a region can be accessed.
#[derive(Clone, Debug)]
pub struct RegionSnapshot {
    pub snap: SnapAccess,
    /// Region metadata captured by the applier for CDC initialization.
    pub region: Option<Arc<Region>>,
    // `None` means the snapshot does not provide peer related transaction extensions.
    pub txn_ext: Option<Arc<TxnExt>>,
    pub term: Option<NonZeroU64>,
    pub txn_extra_op: TxnExtraOp,
    pub bucket_meta: Option<Arc<BucketMeta>>,
}

impl RegionSnapshot {
    /// Wraps a KVEngine read view before any peer metadata is attached.
    pub fn from_snapshot(snap: SnapAccess, region: Option<Arc<Region>>) -> RegionSnapshot {
        RegionSnapshot {
            snap,
            region,
            txn_ext: None,
            term: None,
            txn_extra_op: TxnExtraOp::Noop,
            bucket_meta: None,
        }
    }

    /// Returns the write sequence captured by this snapshot.
    #[inline]
    pub fn get_applied_index(&self) -> u64 {
        self.snap.get_write_sequence()
    }
}
