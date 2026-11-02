// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{path::PathBuf, sync::Arc};

use clap::Args;
use native_br::packing::{MigratePackEnv, NoopReporter, UnpackRun};
use tikv_util::{config::ReadableSize, info};

use crate::common::CommonConfig;

#[derive(Args)]
/// Arguments for the unpack backup command
pub struct UnpackBackupArgs {
    /// The path of the config file
    #[clap(long, default_value = "")]
    pub config: PathBuf,

    /// The S3 path to the exotic (source) packed backup
    /// Format: bucket/path/to/packed_backup.meta
    #[clap(long)]
    pub exotic_path: String,

    /// PD endpoints, use `,` to separate multiple PDs
    #[clap(long, default_value_t = String::new())]
    pub pd: String,

    /// Path of file that contains list of trusted SSL CAs
    #[clap(long, default_value = "")]
    pub cacert: PathBuf,

    /// Path of file that contains X509 certificate in PEM format
    #[clap(long, default_value = "")]
    pub cert: PathBuf,

    /// Path of file that contains X509 key in PEM format
    #[clap(long, default_value = "")]
    pub key: PathBuf,

    /// Max throughput for unpack copy process, e.g. 500MiB. 0 to disable the
    /// limit.
    #[clap(long, default_value = "0")]
    pub max_throughput: ReadableSize,
}

pub fn execute_unpack_backup(args: UnpackBackupArgs) {
    info!(
        "Begin unpacking backup with exotic path: {}",
        args.exotic_path
    );

    let mut config = CommonConfig::from_args(&args.config, &args.pd);

    // Override security settings from args if provided
    if args.cacert.exists() {
        config.security.ca_path = args.cacert.to_str().unwrap().to_owned();
    }
    if args.cert.exists() {
        config.security.cert_path = args.cert.to_str().unwrap().to_owned();
    }
    if args.key.exists() {
        config.security.key_path = args.key.to_str().unwrap().to_owned();
    }

    let ctx = config.create_context();
    let dfs = ctx.dfs.clone();
    let pd_client = ctx.pd_client;

    // Use the DFS runtime to execute the async operations
    let handle = dfs.get_runtime().handle().clone();

    let load_exotic_backup = async {
        info!("Loading exotic packed backup from: {}", args.exotic_path);

        let migrate_env = MigratePackEnv::load_exotic(dfs.clone(), &args.exotic_path)
            .await?
            .with_rate_limit(args.max_throughput, "unpack", 0);
        let mut unpack_run = UnpackRun::new(migrate_env, pd_client, Arc::new(NoopReporter));
        let result = unpack_run.execute().await?;
        Ok::<String, native_br::error::Error>(result)
    };
    match handle.block_on(load_exotic_backup) {
        Ok(backup_name) => {
            info!("Successfully unpacked backup!");
            info!("New packed backup saved as: {}", backup_name);
        }
        Err(e) => {
            panic!("Failed to unpack backup: {:?}", e);
        }
    }
}
