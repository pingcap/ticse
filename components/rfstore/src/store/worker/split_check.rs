// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{fmt, sync::Arc};

use kvengine::{ApproxSplitKey, Shard};
use kvproto::metapb::RegionEpoch;
use raftstore::store::{
    metrics::LOAD_BASE_SPLIT_EVENT,
    worker_metrics::{CHECK_SPLIT_COUNTER, CHECK_SPLIT_HISTOGRAM},
};
use slog_global::warn;
use tikv_util::worker::Runnable;

use crate::RaftRouter;

pub enum Task {
    ApproximateHalfSplit {
        region_id: u64,
        region_epoch: RegionEpoch,
        shard: Arc<Shard>,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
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

pub struct Runner {
    router: RaftRouter,
}

impl Runner {
    pub fn new(router: RaftRouter) -> Self {
        Self { router }
    }
}

impl Runnable for Runner {
    type Task = Task;

    fn run(&mut self, task: Self::Task) {
        match task {
            Task::ApproximateHalfSplit {
                region_id,
                region_epoch,
                shard,
                start_key,
                end_key,
            } => {
                let _timer = CHECK_SPLIT_HISTOGRAM.start_coarse_timer();
                let split_key = match shard.approx_split(&start_key, &end_key) {
                    Ok(Some(ApproxSplitKey::Sst(key))) => {
                        LOAD_BASE_SPLIT_EVENT.fallback_sst.inc();
                        key
                    }
                    Ok(Some(ApproxSplitKey::Block(key))) => {
                        LOAD_BASE_SPLIT_EVENT.fallback_block.inc();
                        key
                    }
                    Ok(None) => {
                        LOAD_BASE_SPLIT_EVENT.fallback_no_candidate.inc();
                        CHECK_SPLIT_COUNTER.ignore.inc();
                        return;
                    }
                    Err(err) => {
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
                    .ask_load_split(region_id, region_epoch, split_key)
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
