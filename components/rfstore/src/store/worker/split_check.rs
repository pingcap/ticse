// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    fmt,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use kvengine::{ApproxSplitKey, Engine, Shard};
use kvproto::metapb::RegionEpoch;
use raftstore::store::{
    metrics::LOAD_BASE_SPLIT_EVENT,
    worker_metrics::{CHECK_SPLIT_COUNTER, CHECK_SPLIT_HISTOGRAM},
};
use slog_global::warn;
use tikv_util::worker::{
    Runnable, ScheduleError, Scheduler as WorkerScheduler, Worker as TaskWorker,
};
use txn_types::Key;

use crate::RaftRouter;

/// A best-effort request to find an approximate split key from current SST
/// metadata.
pub enum Task {
    ApproximateHalfSplit {
        region_id: u64,
        peer_id: u64,
        region_epoch: RegionEpoch,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        /// Encoded Region bucket key used only if SST metadata has no in-span
        /// candidate. Last-resort liveness split.
        fallback_key: Option<Vec<u8>>,
    },
}

impl fmt::Display for Task {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Task::ApproximateHalfSplit { region_id, .. } => {
                write!(f, "approximate half split for region {}", region_id)
            }
        }
    }
}

/// The result of trying to admit a split-check task.
#[derive(Debug, Eq, PartialEq)]
pub enum ScheduleOutcome {
    Scheduled,
    Busy,
}

/// A store-wide single-flight scheduler for approximate split checks.
#[derive(Clone)]
pub struct Scheduler {
    scheduler: WorkerScheduler<Task>,
    in_flight: Arc<AtomicBool>,
}

impl Scheduler {
    /// Starts a split-check runner on the supplied worker.
    pub fn start<S: Into<String>>(
        worker: &TaskWorker,
        name: S,
        engine: Engine,
        router: RaftRouter,
    ) -> Self {
        let in_flight = Arc::new(AtomicBool::new(false));
        let runner = Runner {
            engine,
            router,
            in_flight: in_flight.clone(),
        };
        Self {
            scheduler: worker.start(name, runner),
            in_flight,
        }
    }

    /// Schedules the task if no split check is pending or running.
    pub fn schedule(&self, task: Task) -> Result<ScheduleOutcome, ScheduleError<Task>> {
        if self
            .in_flight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Ok(ScheduleOutcome::Busy);
        }

        match self.scheduler.schedule(task) {
            Ok(()) => Ok(ScheduleOutcome::Scheduled),
            Err(ScheduleError::Full(_)) => {
                self.in_flight.store(false, Ordering::Release);
                Ok(ScheduleOutcome::Busy)
            }
            Err(ScheduleError::Stopped(task)) => {
                self.in_flight.store(false, Ordering::Release);
                Err(ScheduleError::Stopped(task))
            }
        }
    }
}

struct InFlightGuard {
    in_flight: Arc<AtomicBool>,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.in_flight.store(false, Ordering::Release);
    }
}

struct Runner {
    engine: Engine,
    router: RaftRouter,
    in_flight: Arc<AtomicBool>,
}

impl Runnable for Runner {
    type Task = Task;

    fn run(&mut self, task: Self::Task) {
        let _in_flight_guard = InFlightGuard {
            in_flight: self.in_flight.clone(),
        };
        match task {
            Task::ApproximateHalfSplit {
                region_id,
                peer_id,
                region_epoch,
                start_key,
                end_key,
                fallback_key,
            } => {
                let _timer = CHECK_SPLIT_HISTOGRAM.start_coarse_timer();
                let Some(shard) = self.current_shard(region_id, &region_epoch) else {
                    LOAD_BASE_SPLIT_EVENT.fallback_dispatch_failed.inc();
                    CHECK_SPLIT_COUNTER.ignore.inc();
                    return;
                };
                // With no usable bucket fallback, retain a Region-wide SST key
                // from the same search instead of running a second index pass.
                let (candidate, valid_start, valid_end) = if fallback_key.is_none() {
                    (
                        shard.approx_split_with_region_fallback(&start_key, &end_key),
                        shard.outer_start.as_ref(),
                        shard.outer_end.as_ref(),
                    )
                } else {
                    (
                        shard.approx_split(&start_key, &end_key),
                        start_key.as_slice(),
                        end_key.as_slice(),
                    )
                };
                let split_key = match candidate {
                    Ok(Some(ApproxSplitKey::Sst(key)))
                        if outer_key_strictly_inside(&key, valid_start, valid_end) =>
                    {
                        LOAD_BASE_SPLIT_EVENT.fallback_sst.inc();
                        key
                    }
                    Ok(Some(ApproxSplitKey::Block(key)))
                        if outer_key_strictly_inside(&key, valid_start, valid_end) =>
                    {
                        LOAD_BASE_SPLIT_EVENT.fallback_block.inc();
                        key
                    }
                    Ok(Some(_)) | Ok(None) => match fallback_key {
                        Some(key) => {
                            // Last-resort Region-wide bucket split so a still-hot
                            // Region can keep shrinking when the hot span has no
                            // usable in-span SST/block start.
                            LOAD_BASE_SPLIT_EVENT.fallback_bucket.inc();
                            Key::from_encoded(key)
                        }
                        None => {
                            LOAD_BASE_SPLIT_EVENT.fallback_no_candidate.inc();
                            CHECK_SPLIT_COUNTER.ignore.inc();
                            return;
                        }
                    },
                    Err(err) => {
                        // Index-load failures inside `approx_split` are counted by
                        // `kv_engine_half_split_index_error` and no longer return
                        // Err, so last-resort bucket fallback can still run.
                        warn!(
                            "failed to load SST index for half split";
                            "region_id" => region_id,
                            "err" => ?err,
                        );
                        LOAD_BASE_SPLIT_EVENT.fallback_index_error.inc();
                        CHECK_SPLIT_COUNTER.fail.inc();
                        return;
                    }
                };

                if self
                    .router
                    .ask_load_split(region_id, peer_id, region_epoch, split_key)
                {
                    CHECK_SPLIT_COUNTER.success.inc();
                } else {
                    LOAD_BASE_SPLIT_EVENT.fallback_dispatch_failed.inc();
                    CHECK_SPLIT_COUNTER.fail.inc();
                }
            }
        }
    }
}

impl Runner {
    fn current_shard(&self, region_id: u64, region_epoch: &RegionEpoch) -> Option<Arc<Shard>> {
        self.engine
            .get_shard(region_id)
            .filter(|shard| shard.ver == region_epoch.get_version() && shard.is_active())
    }
}

fn outer_key_strictly_inside(key: &Key, start: &[u8], end: &[u8]) -> bool {
    let Ok(raw) = key.to_raw() else {
        return false;
    };
    (start.is_empty() || raw.as_slice() > start) && (end.is_empty() || raw.as_slice() < end)
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{Arc, Barrier},
        thread,
        time::Duration,
    };

    use kvproto::metapb::RegionEpoch;
    use tikv_util::worker::dummy_scheduler;

    use super::*;
    use crate::{raft_router_peer_channel, store::tests::new_test_engines};

    fn new_task(region_id: u64) -> Task {
        Task::ApproximateHalfSplit {
            region_id,
            peer_id: 1,
            region_epoch: RegionEpoch::default(),
            start_key: Vec::new(),
            end_key: Vec::new(),
            fallback_key: None,
        }
    }

    #[test]
    fn test_outer_key_strictly_inside() {
        let key = Key::from_raw(b"m");
        assert!(outer_key_strictly_inside(&key, b"a", b"z"));
        assert!(!outer_key_strictly_inside(&key, b"m", b"z"));
        assert!(!outer_key_strictly_inside(&key, b"a", b"m"));
        assert!(outer_key_strictly_inside(&key, b"", b"z"));
        assert!(outer_key_strictly_inside(&key, b"a", b""));
        assert!(!outer_key_strictly_inside(&Key::from_raw(b"a"), b"a", b""));
    }

    #[test]
    fn test_split_check_scheduler_admits_only_one_concurrent_task() {
        const CALLERS: usize = 8;

        let (worker_scheduler, mut receiver) = dummy_scheduler();
        let in_flight = Arc::new(AtomicBool::new(false));
        let scheduler = Scheduler {
            scheduler: worker_scheduler,
            in_flight: in_flight.clone(),
        };
        let barrier = Arc::new(Barrier::new(CALLERS + 1));
        let handles = (0..CALLERS)
            .map(|region_id| {
                let scheduler = scheduler.clone();
                let barrier = barrier.clone();
                thread::spawn(move || {
                    barrier.wait();
                    matches!(
                        scheduler.schedule(new_task(region_id as u64)),
                        Ok(ScheduleOutcome::Scheduled)
                    )
                })
            })
            .collect::<Vec<_>>();

        barrier.wait();
        let admitted = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .filter(|admitted| *admitted)
            .count();

        assert_eq!(admitted, 1);
        assert!(in_flight.load(Ordering::Acquire));
        assert!(
            receiver
                .recv_timeout(Duration::from_secs(1))
                .unwrap()
                .is_some()
        );
        assert!(receiver.recv_timeout(Duration::from_millis(10)).is_err());
    }

    #[test]
    fn test_current_shard_requires_matching_active_version() {
        let (engines, _temp_dir) = new_test_engines();
        let shard = engines.kv.shards().next().unwrap();
        let region_id = shard.id;
        let (peer_sender, _peer_receiver) = raft_router_peer_channel(0);
        let (store_sender, _store_receiver) = tikv_util::mpsc::unbounded();
        let runner = Runner {
            engine: engines.kv.clone(),
            router: RaftRouter::new(peer_sender, store_sender),
            in_flight: Arc::new(AtomicBool::new(false)),
        };
        let mut region_epoch = RegionEpoch::default();
        region_epoch.set_version(shard.ver);

        let current = runner.current_shard(region_id, &region_epoch).unwrap();
        assert!(Arc::ptr_eq(&current, &shard));

        region_epoch.set_version(shard.ver + 1);
        assert!(runner.current_shard(region_id, &region_epoch).is_none());

        region_epoch.set_version(shard.ver);
        engines.kv.set_shard_active(shard.id_ver(), false, None);
        assert!(runner.current_shard(region_id, &region_epoch).is_none());
    }
}
