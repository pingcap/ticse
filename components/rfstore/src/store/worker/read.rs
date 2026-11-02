// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{fmt, sync::mpsc::SyncSender};

use fail::fail_point;
use raft::GetEntriesContext;
use rfengine::RfEngine;
use tikv_util::worker::Runnable;

use crate::store::{
    peer_storage::RaftlogFetchResult,
    witness_suffix::{WitnessSuffixFetch, WitnessSuffixRequest},
};

/// Task for async raft log reading.
pub enum ReadTask {
    /// Filesystem sampling stays off the Raft FSM and never consults PD.
    WitnessResources {
        peer_id: u64,
        checkpoint_index: u64,
        /// The caller proves an uninitialized, zero-frontier W. An absent
        /// RFEngine row then means no retained log, not a failed file read.
        empty_uninitialized_peer: bool,
        #[cfg(any(test, feature = "testexport"))]
        disk_stats_for_test: Option<(u64, u64)>,
        callback:
            Box<dyn FnOnce(Option<rfengine::RetainedLogUsage>, Option<u64>, Option<u64>) + Send>,
    },
    /// Read-only follower-W evidence. Its caller-owned reply channel is
    /// independent of the Store and Peer receivers paused by pre-step.
    WitnessSuffixEvidence {
        request: WitnessSuffixRequest,
        completion: SyncSender<WitnessSuffixFetch>,
    },
    FetchLogs {
        region_id: u64,
        peer_id: u64,
        context: GetEntriesContext,
        low: u64,
        high: u64,
        max_size: usize,
        tried_cnt: usize,
        term: u64,
        generation: uuid::Uuid,
    },
}

impl fmt::Display for ReadTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ReadTask::WitnessResources {
                peer_id,
                checkpoint_index,
                ..
            } => {
                write!(
                    f,
                    "WitnessResources(peer_id={}, checkpoint_index={})",
                    peer_id, checkpoint_index
                )
            }
            ReadTask::WitnessSuffixEvidence { request, .. } => {
                write!(f, "WitnessSuffixEvidence({request})")
            }
            ReadTask::FetchLogs {
                region_id,
                peer_id,
                low,
                high,
                ..
            } => {
                write!(
                    f,
                    "FetchLogs(region_id={}, peer_id={}, range=[{}, {}))",
                    region_id, peer_id, low, high
                )
            }
        }
    }
}

#[derive(Debug)]
pub struct FetchedLogs {
    pub context: GetEntriesContext,
    pub logs: Box<RaftlogFetchResult>,
}

/// A router for receiving fetched result.
pub trait AsyncReadNotifier: Send {
    fn notify_logs_fetched(&self, region_id: u64, fetched: FetchedLogs);
}

pub struct ReadRunner<N>
where
    N: AsyncReadNotifier,
{
    notifier: N,
    raft_engine: RfEngine,
}

impl<N> ReadRunner<N>
where
    N: AsyncReadNotifier,
{
    fn witness_resources(
        &self,
        peer_id: u64,
        checkpoint_index: u64,
        empty_uninitialized_peer: bool,
        #[cfg(any(test, feature = "testexport"))] disk_stats_for_test: Option<(u64, u64)>,
    ) -> (Option<rfengine::RetainedLogUsage>, Option<u64>, Option<u64>) {
        fail_point!("witness_resource_sample_unknown", |_| (None, None, None));
        let usage = if empty_uninitialized_peer
            && checkpoint_index == 0
            && self.raft_engine.get_truncated_index(peer_id).is_none()
        {
            // The peer has never published any durable state. Existing peers
            // and all filesystem failures retain the ordinary Unknown result.
            Some(rfengine::RetainedLogUsage::default())
        } else {
            self.raft_engine
                .retained_log_usage_after(peer_id, checkpoint_index)
                .ok()
        };
        // Both the rlog/WAL data directory and an independent sync WAL
        // mount must have recovery headroom. Never use KV disk stats.
        let directories = self
            .raft_engine
            .db_dir()
            .into_iter()
            .chain(self.raft_engine.sync_wal_dirs());
        let samples = directories
            .map(|path| {
                #[cfg(any(test, feature = "testexport"))]
                let disk_stats = disk_stats_for_test.map(Ok).unwrap_or_else(|| {
                    tikv_util::sys::disk::get_disks_stats(&[path.to_path_buf()])
                });
                #[cfg(not(any(test, feature = "testexport")))]
                let disk_stats = tikv_util::sys::disk::get_disks_stats(&[path.to_path_buf()]);
                disk_stats.and_then(|(capacity, available)| {
                    if capacity == 0 || available > capacity {
                        return Err(std::io::Error::other("invalid raft disk capacity sample"));
                    }
                    let used = capacity - available;
                    let used_percent =
                        (u128::from(used) * 100).div_ceil(u128::from(capacity)) as u64;
                    Ok((available, used_percent.min(100)))
                })
            })
            .collect::<std::io::Result<Vec<_>>>()
            .ok();
        let available = samples
            .as_ref()
            .and_then(|samples| samples.iter().map(|(available, _)| *available).min());
        let used_percent = samples
            .as_ref()
            .and_then(|samples| samples.iter().map(|(_, used)| *used).max());
        (usage, available, used_percent)
    }

    pub fn new(raft_engine: RfEngine, notifier: N) -> Self {
        ReadRunner {
            notifier,
            raft_engine,
        }
    }
}

impl<N> Runnable for ReadRunner<N>
where
    N: AsyncReadNotifier,
{
    type Task = ReadTask;

    fn run(&mut self, task: ReadTask) {
        match task {
            ReadTask::WitnessResources {
                peer_id,
                checkpoint_index,
                empty_uninitialized_peer,
                #[cfg(any(test, feature = "testexport"))]
                disk_stats_for_test,
                callback,
            } => {
                let (usage, available, used_percent) = self.witness_resources(
                    peer_id,
                    checkpoint_index,
                    empty_uninitialized_peer,
                    #[cfg(any(test, feature = "testexport"))]
                    disk_stats_for_test,
                );
                callback(usage, available, used_percent);
            }
            ReadTask::WitnessSuffixEvidence {
                request,
                completion,
            } => {
                // A full or dropped one-shot receiver is Unknown to its caller.
                // Never block this worker on a paused Store or Peer receiver.
                let _ = completion.try_send(request.fetch(&self.raft_engine));
            }
            ReadTask::FetchLogs {
                region_id,
                peer_id,
                low,
                high,
                max_size,
                context,
                tried_cnt,
                term,
                generation,
            } => {
                let mut ents = Vec::with_capacity((high - low) as usize);
                let res = self.raft_engine.fetch_raft_entries_to(
                    peer_id,
                    low,
                    high,
                    Some(max_size),
                    &mut ents,
                    None, // No async context needed for sync execution
                );

                let hit_size_limit = res
                    .as_ref()
                    .map(|c| (*c as u64) != high - low)
                    .unwrap_or(false);

                self.notifier.notify_logs_fetched(
                    region_id,
                    FetchedLogs {
                        context,
                        logs: Box::new(RaftlogFetchResult {
                            ents: res.map(|_| ents).map_err(|e| e.into()),
                            low,
                            max_size: max_size as u64,
                            hit_size_limit,
                            tried_cnt,
                            term,
                            generation,
                        }),
                    },
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use raft::eraftpb::Entry;
    use rfengine::{RfEngineConfig, WriteBatch};

    use super::*;

    struct NoopNotifier;

    impl AsyncReadNotifier for NoopNotifier {
        fn notify_logs_fetched(&self, _: u64, _: FetchedLogs) {
            panic!("resource sampling must not request Raft log delivery");
        }
    }

    #[test]
    fn test_missing_peer_usage_requires_an_empty_zero_frontier_proof() {
        let directory = tempfile::tempdir().unwrap();
        let engine =
            RfEngine::open(directory.path(), &RfEngineConfig::default(), None, None).unwrap();
        let runner = ReadRunner::new(engine, NoopNotifier);
        for (empty_peer, checkpoint) in [(false, 0), (true, 1)] {
            let (usage, available, used) =
                runner.witness_resources(1, checkpoint, empty_peer, Some((100, 90)));
            assert!(usage.is_none());
            assert_eq!(available, Some(90));
            assert_eq!(used, Some(10));
        }
        let (usage, available, used) = runner.witness_resources(1, 0, true, Some((100, 90)));
        let usage = usage.unwrap();
        assert_eq!(usage.bytes, 0);
        assert_eq!(usage.bytes_after_checkpoint, 0);
        assert_eq!(usage.last_index, 0);
        assert_eq!(available, Some(90));
        assert_eq!(used, Some(10));
    }

    #[test]
    fn test_empty_peer_usage_does_not_hide_critical_or_unknown_disk_space() {
        let directory = tempfile::tempdir().unwrap();
        let engine =
            RfEngine::open(directory.path(), &RfEngineConfig::default(), None, None).unwrap();
        let runner = ReadRunner::new(engine, NoopNotifier);
        let (usage, available, used) = runner.witness_resources(1, 0, true, Some((100, 5)));
        assert!(usage.is_some());
        assert_eq!(available, Some(5));
        assert_eq!(used, Some(95));
        for invalid in [(0, 0), (100, 101)] {
            let (usage, available, used) = runner.witness_resources(1, 0, true, Some(invalid));
            assert!(usage.is_some());
            assert!(available.is_none());
            assert!(used.is_none());
        }
    }

    #[test]
    fn test_empty_peer_hint_cannot_conceal_existing_retained_logs() {
        let directory = tempfile::tempdir().unwrap();
        let engine =
            RfEngine::open(directory.path(), &RfEngineConfig::default(), None, None).unwrap();
        let mut entry = Entry::default();
        entry.set_index(1);
        entry.set_term(1);
        entry.set_data(vec![7; 256].into());
        let mut batch = WriteBatch::new();
        batch.append_raft_log(1, 1, 0, &entry);
        engine.write(batch).unwrap();
        let runner = ReadRunner::new(engine, NoopNotifier);
        let (usage, ..) = runner.witness_resources(1, 0, true, Some((100, 90)));
        let usage = usage.unwrap();
        assert_eq!(usage.last_index, 1);
        assert!(usage.bytes >= 256);
        assert!(usage.bytes_after_checkpoint >= 256);
    }
}
