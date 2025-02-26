use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

use api_version::ApiV2;
use clap::{Args, Subcommand};
use futures::executor::block_on;
use log_wrappers::hex_encode_upper;
use pd_client::pd_control::{PdControl, RegionInfo};
use security::{SecurityConfig, SecurityManager};
use tikv_util::{
    codec::bytes::encode_bytes,
    config::{ReadableDuration, ReadableSize},
};

#[derive(Args)]
pub struct RegionCommand {
    #[clap(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Merge regions based on keyspace and target size.
    Merge(RegionMergeArgs),
}

pub fn execute_region_command(region_cmd: RegionCommand) {
    match region_cmd.command {
        Commands::Merge(args) => {
            execute_region_merge(args);
        }
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, Default)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct RegionCommandConfig {
    pub pd: pd_client::Config,
    pub security: SecurityConfig,
}

impl RegionCommandConfig {
    fn from_args(path: &Path, pd: &str) -> Self {
        let mut config = Self::default();
        if path.exists() {
            let data = std::fs::read(path).expect("failed to read config file");
            config = toml::from_slice(&data).unwrap();
        }
        // override from args and ENV
        if !pd.is_empty() {
            config.pd.endpoints = pd.split(',').map(|x| x.to_owned()).collect();
        }
        config.security.override_from_env();
        config
    }
}

#[derive(Args)]
pub struct RegionMergeArgs {
    /// The path of the config file.
    #[clap(long, default_value = "")]
    pub config: PathBuf,
    /// PD endpoints, use `,` to separate multiple PDs
    #[clap(
        long,
        default_value = "http://serverless-cluster-pd.tidb-serverless.svc:2379"
    )]
    pub pd: String,
    /// The keyspace ID.
    #[clap(long)]
    keyspace_id: u32,
    /// The target region size.
    #[clap(long, default_value = "500MiB")]
    target_region_size: ReadableSize,
    /// The interval between each merge operation.
    #[clap(long, default_value = "5s")]
    interval: ReadableDuration,
    #[clap(long)]
    dry_run: bool,
    #[clap(long)]
    verbose: bool,
}

pub fn execute_region_merge(args: RegionMergeArgs) {
    let config = RegionCommandConfig::from_args(&args.config, &args.pd);
    let keyspace_id = args.keyspace_id;
    let target_region_size_mb = args.target_region_size.as_mb();

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _enter = runtime.enter();

    let ks_start_key = encode_bytes(&ApiV2::get_keyspace_prefix_by_id(keyspace_id));
    let ks_end_key = encode_bytes(&ApiV2::get_keyspace_prefix_by_id(keyspace_id + 1));
    if args.verbose {
        println!(
            "Start region merge, keyspace_id: {}, start_key: {:?}, end_key: {:?}",
            keyspace_id,
            hex_encode_upper(&ks_start_key),
            hex_encode_upper(&ks_end_key)
        );
    }

    let security_mgr = Arc::new(SecurityManager::new(&config.security).unwrap());
    let pd_ctl = PdControl::new(config.pd, security_mgr).unwrap();

    let mut current_region = block_on(pd_ctl.get_region(&ks_start_key)).unwrap().unwrap();

    while !current_region.end_key.is_empty() && current_region.end_key < ks_end_key {
        if args.verbose {
            println!("Current region: {:?}", current_region);
        }

        let next_region = block_on(pd_ctl.get_region(&current_region.end_key))
            .unwrap()
            .unwrap();

        // approximate_size == 1 is a special case, which means the region is empty, and
        // split by placement rule.
        if current_region.approximate_size > 1
            && next_region.approximate_size > 1
            && current_region.approximate_size + next_region.approximate_size
                < target_region_size_mb * 3 / 2
        {
            merge_region(&pd_ctl, &current_region, &next_region, &args);
            std::thread::sleep(args.interval.0);

            if next_region.end_key.is_empty() {
                break;
            }
            current_region = block_on(pd_ctl.get_region(&next_region.end_key))
                .unwrap()
                .unwrap();
        } else {
            current_region = next_region;
        }
    }
}

fn merge_region(
    pd_ctl: &PdControl,
    source: &RegionInfo,
    target: &RegionInfo,
    args: &RegionMergeArgs,
) {
    if !args.dry_run {
        match block_on(pd_ctl.merge_regions(source.id, target.id)) {
            Ok(msg) => {
                if args.verbose {
                    println!(
                        "Merge regions: {} -> {}: {} ({:?} -> {:?})",
                        source.id, target.id, msg, source, target
                    );
                } else {
                    println!("Merge regions: {} -> {}", source.id, target.id);
                }
            }
            Err(err) => {
                eprintln!(
                    "Warning: Failed to merge regions: {:?}, source {:?}, target {:?}",
                    err, source, target
                );
            }
        }
    } else {
        println!(
            "dry-run: Merge regions: {} -> {} ({:?} -> {:?})",
            source.id, target.id, source, target
        );
    }
}
