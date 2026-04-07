// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{fmt, sync::Arc};

use dashmap::DashSet;
use kvproto::kvrpcpb;
use tikv_util::worker::{ScheduleError, Scheduler};

use crate::store::PeerTag;

/// The leader-local split entry point that triggered active txn-file lock
/// resolution.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResolveSource {
    AutoSplit,
    HalfSplit,
    ValidateSplit,
}

impl ResolveSource {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AutoSplit => "auto_split",
            Self::HalfSplit => "half_split",
            Self::ValidateSplit => "validate_split",
        }
    }
}

impl fmt::Display for ResolveSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A best-effort background resolve request for old txn-file locks seen by the
/// split path.
#[derive(Debug)]
pub struct ResolveTxnFileLocksTask {
    pub tag: PeerTag,
    pub region_id: u64,
    pub source: ResolveSource,
    pub locks: Vec<kvrpcpb::LockInfo>,
}

impl fmt::Display for ResolveTxnFileLocksTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "resolve txn file locks [tag={}, region={}, source={}, locks={}]",
            self.tag,
            self.region_id,
            self.source,
            self.locks.len()
        )
    }
}

/// A thin scheduler wrapper that deduplicates active resolve tasks by region.
#[derive(Clone)]
pub struct TxnFileLockResolveScheduler {
    scheduler: Scheduler<ResolveTxnFileLocksTask>,
    inflight_regions: Arc<DashSet<u64>>,
}

#[must_use]
pub struct TxnFileLockResolveGuard {
    scheduler: TxnFileLockResolveScheduler,
    region_id: u64,
}

impl Drop for TxnFileLockResolveGuard {
    fn drop(&mut self) {
        self.scheduler.finish(self.region_id);
    }
}

impl TxnFileLockResolveScheduler {
    pub fn new(scheduler: Scheduler<ResolveTxnFileLocksTask>) -> Self {
        Self {
            scheduler,
            inflight_regions: Arc::new(DashSet::new()),
        }
    }

    #[allow(dead_code)]
    #[cfg(any(test, feature = "testexport"))]
    pub(crate) fn dummy() -> Self {
        let (scheduler, _receiver) = tikv_util::worker::dummy_scheduler();
        Self::new(scheduler)
    }

    pub fn is_inflight(&self, region_id: u64) -> bool {
        self.inflight_regions.contains(&region_id)
    }

    /// Returns `Ok(true)` if the task was scheduled, `Ok(false)` if the task is
    /// empty or the region already has an in-flight task, and an error when
    /// the worker is full or stopped.
    pub fn schedule(
        &self,
        task: ResolveTxnFileLocksTask,
    ) -> Result<bool, ScheduleError<ResolveTxnFileLocksTask>> {
        if task.locks.is_empty() {
            return Ok(false);
        }
        if !self.inflight_regions.insert(task.region_id) {
            return Ok(false);
        }
        if let Err(err) = self.scheduler.schedule(task) {
            match err {
                ScheduleError::Stopped(task) => {
                    self.inflight_regions.remove(&task.region_id);
                    return Err(ScheduleError::Stopped(task));
                }
                ScheduleError::Full(task) => {
                    self.inflight_regions.remove(&task.region_id);
                    return Err(ScheduleError::Full(task));
                }
            }
        }
        Ok(true)
    }

    pub fn finish(&self, region_id: u64) {
        self.inflight_regions.remove(&region_id);
    }

    pub fn finish_guard(&self, region_id: u64) -> TxnFileLockResolveGuard {
        TxnFileLockResolveGuard {
            scheduler: self.clone(),
            region_id,
        }
    }
}
