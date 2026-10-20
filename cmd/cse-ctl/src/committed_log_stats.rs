// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{num::NonZeroUsize, path::PathBuf};

use clap::Args;
use kvengine::dfs::new_dfs_from_config;
use native_br::raft_group_backup::collect_committed_log_storage_stats;

use crate::common::CommonConfig;

#[derive(Args)]
pub struct RaftGroupBackupStatsArgs {
    /// The path of the config file.
    #[clap(long, default_value = "")]
    pub config: PathBuf,

    /// Maximum number of concurrent object reads.
    #[clap(long, default_value = "4")]
    pub concurrency: NonZeroUsize,
}

pub fn execute_committed_log_stats(args: RaftGroupBackupStatsArgs) {
    let config = CommonConfig::from_args(&args.config, "");
    let dfs = new_dfs_from_config(config.dfs);
    let stats = dfs
        .get_runtime()
        .block_on(collect_committed_log_storage_stats(
            dfs.as_ref(),
            args.concurrency,
        ))
        .expect("failed to collect committed-log stats");
    println!("{}", serde_json::to_string_pretty(&stats).unwrap());
}
