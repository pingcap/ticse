use std::{fmt::Display, sync::Arc};

use kvengine::Shard;
use kvproto::{kvrpcpb::KeyRange, metapb::RegionEpoch};
use raftstore::store::worker_metrics::{CHECK_SPLIT_COUNTER, CHECK_SPLIT_HISTOGRAM};
use tikv_util::worker::Runnable;

use crate::RaftRouter;

pub enum Task {
    SplitCheckTask {
        region_id: u64,
        region_epoch: RegionEpoch,
        shard: Arc<Shard>,
        bucket_size: u64,
        key_range: KeyRange,
    },
}

impl Display for Task {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Task::SplitCheckTask {
                region_id,
                key_range,
                ..
            } => write!(
                f,
                "[split check worker] Split Check Task for {}, start_key: {:?}, end_key: {:?}",
                region_id, key_range.start_key, key_range.end_key,
            ),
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
            Task::SplitCheckTask {
                region_id,
                region_epoch,
                shard,
                bucket_size,
                key_range,
            } => {
                let _timer = CHECK_SPLIT_HISTOGRAM.start_coarse_timer();
                if let Some(split_key) =
                    shard.bucket_split(bucket_size, &key_range.start_key, &key_range.end_key)
                {
                    if self
                        .router
                        .ask_load_split(region_id, region_epoch, split_key)
                    {
                        CHECK_SPLIT_COUNTER.success.inc()
                    } else {
                        CHECK_SPLIT_COUNTER.fail.inc()
                    }
                } else {
                    CHECK_SPLIT_COUNTER.ignore.inc()
                }
            }
        }
    }
}
