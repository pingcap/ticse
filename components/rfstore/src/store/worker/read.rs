// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::fmt;

use fail::fail_point;
use raft::GetEntriesContext;
use rfengine::RfEngine;
use tikv_util::worker::Runnable;

use crate::store::peer_storage::RaftlogFetchResult;

/// Task for async raft log reading.
pub enum ReadTask {
    /// Filesystem sampling stays off the Raft FSM and never consults PD.
    WitnessResources {
        peer_id: u64,
        callback: Box<dyn FnOnce(Option<rfengine::RetainedLogUsage>, Option<u64>) + Send>,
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
            ReadTask::WitnessResources { peer_id, .. } => {
                write!(f, "WitnessResources(peer_id={})", peer_id)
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
    fn witness_resources(&self, peer_id: u64) -> (Option<rfengine::RetainedLogUsage>, Option<u64>) {
        fail_point!("witness_resource_sample_unknown", |_| (None, None));
        let usage = self.raft_engine.retained_log_usage(peer_id).ok();
        // Both the rlog/WAL data directory and an independent sync WAL
        // mount must have recovery headroom. Never use KV disk stats.
        let directories = self
            .raft_engine
            .db_dir()
            .into_iter()
            .chain(self.raft_engine.sync_wal_dirs());
        let available = directories
            .map(|path| {
                tikv_util::sys::disk::get_disks_stats(&[path.to_path_buf()])
                    .map(|(_, available)| available)
            })
            .collect::<std::io::Result<Vec<_>>>()
            .ok()
            .and_then(|samples| samples.into_iter().min());
        (usage, available)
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
            ReadTask::WitnessResources { peer_id, callback } => {
                let (usage, available) = self.witness_resources(peer_id);
                callback(usage, available);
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
