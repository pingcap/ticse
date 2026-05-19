// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{fmt, sync::Arc};

use kvengine::shard::Shard;
use kvproto::{kvrpcpb::KeyRange, metapb::RegionEpoch};
use raft::GetEntriesContext;
use raftstore::store::{
    get_half_split_scan_budget, worker_metrics::HALF_SPLIT_KEY_RANGE_HISTOGRAM,
};
use rfengine::RfEngine;
use tikv_util::worker::Runnable;
use txn_types::Key;

use crate::store::peer_storage::RaftlogFetchResult;

#[derive(Debug)]
pub struct HalfSplitKeyScanResult {
    pub region_id: u64,
    pub region_epoch: RegionEpoch,
    pub split_key: Option<Key>,
}

/// Task for async raft log reading.
pub enum ReadTask {
    FetchLogs {
        region_id: u64,
        peer_id: u64,
        context: GetEntriesContext,
        low: u64,
        high: u64,
        max_size: usize,
        tried_cnt: usize,
        term: u64,
    },
    ScanHalfSplitKey {
        region_id: u64,
        region_epoch: RegionEpoch,
        shard: Arc<Shard>,
        bucket_size: u64,
        sample_num: usize,
        key_range: KeyRange,
    },
}

impl fmt::Display for ReadTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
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
            ReadTask::ScanHalfSplitKey { region_id, .. } => {
                write!(f, "ScanHalfSplitKey(region_id={})", region_id)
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
    fn notify_half_split_key_scanned(&self, result: HalfSplitKeyScanResult);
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
            ReadTask::FetchLogs {
                region_id,
                peer_id,
                low,
                high,
                max_size,
                context,
                tried_cnt,
                term,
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
                        }),
                    },
                );
            }
            ReadTask::ScanHalfSplitKey {
                region_id,
                region_epoch,
                shard,
                bucket_size,
                sample_num,
                key_range,
            } => {
                let scan_budget = get_half_split_scan_budget();
                let _timer = HALF_SPLIT_KEY_RANGE_HISTOGRAM.start_coarse_timer();
                let split_key = shard
                    .get_evenly_split_keys(sample_num, bucket_size)
                    .and_then(|keys| {
                        let in_range: Vec<_> = keys
                            .into_iter()
                            .filter(|k| {
                                k.as_ref() > key_range.start_key.as_slice()
                                    && k.as_ref() < key_range.end_key.as_slice()
                            })
                            .collect();
                        let mid = in_range.len() / 2;
                        in_range.into_iter().nth(mid).map(|k| Key::from_raw(&k))
                    })
                    .or_else(|| {
                        shard
                            .new_snap_access()
                            .find_half_split_key_in_range(key_range, scan_budget)
                    });
                self.notifier
                    .notify_half_split_key_scanned(HalfSplitKeyScanResult {
                        region_id,
                        region_epoch,
                        split_key,
                    });
            }
        }
    }
}
