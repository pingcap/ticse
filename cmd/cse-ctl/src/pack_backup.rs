// Copyright 2026 PingCAP, Inc.

use std::{path::PathBuf, sync::Arc};

use clap::Args;
use native_br::packing::{self, NoopReporter, PackConfig};
use tikv_util::{crit, info};

#[derive(Args)]
/// Arguments for the pack backup command
pub struct PackBackupArgs {
    /// The path of the config file
    #[clap(long, default_value = "")]
    pub config: PathBuf,

    /// The name of the backup to pack
    #[clap(long)]
    pub backup_name: String,

    /// The name of the keyspace
    #[clap(long, conflicts_with = "keyspace-name-like")]
    pub keyspace_name: Option<String>,

    /// A regular expression selecting keyspace names
    #[clap(long, conflicts_with = "keyspace-name")]
    pub keyspace_name_like: Option<String>,

    /// Use offline PD mode, which is unsafe but allows packing backups
    /// without connecting to a PD instance. When this were set,
    /// will bypass PD and allocate from current local TSO to the new flushed
    /// SSTs.
    #[clap(long)]
    pub offline: bool,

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

    /// The directory to store temporary data
    #[clap(long)]
    pub data_dir: Option<PathBuf>,
}

impl PackBackupArgs {
    fn verify(&self) -> Result<(), String> {
        if self.offline && !self.pd.is_empty() {
            return Err(format!(
                "you specified both `--offline`({}) and `--pd`({:?}), please remove one of them",
                self.offline, self.pd
            ));
        }
        if self.keyspace_name.is_some() && self.keyspace_name_like.is_some() {
            return Err(
                "you specified both `--keyspace-name` and `--keyspace-name-like`; remove one"
                    .to_owned(),
            );
        }

        Ok(())
    }
}

fn apply_keyspace_selector_override(
    config: &mut PackConfig,
    keyspace_name: Option<String>,
    keyspace_name_like: Option<String>,
) {
    match (keyspace_name, keyspace_name_like) {
        (Some(keyspace_name), None) => {
            config.keyspace_name = keyspace_name;
            config.keyspace_name_like = None;
        }
        (None, Some(keyspace_name_like)) => {
            config.keyspace_name.clear();
            config.keyspace_name_like = Some(keyspace_name_like);
        }
        (None, None) => {}
        (Some(_), Some(_)) => unreachable!("keyspace selectors were verified as exclusive"),
    }
}

pub fn execute_pack_backup(args: PackBackupArgs) {
    if let Err(err) = args.verify() {
        crit!("Failed to verify arguments."; "err" => err);
    }

    let mut config = PackConfig::default();
    if args.config.exists() {
        let data = std::fs::read(args.config.clone()).expect("failed to read config file");
        config = toml::from_slice(&data).unwrap();
    }

    // override from args and ENV
    config.backup_name = args.backup_name.clone();
    apply_keyspace_selector_override(&mut config, args.keyspace_name, args.keyspace_name_like);
    config.offline = args.offline;
    config.data_dir = args.data_dir;

    if !args.pd.is_empty() {
        config.pd_config.endpoints = args.pd.split(',').map(|x| x.to_owned()).collect();
    }
    if args.cacert.exists() {
        config.security.ca_path = args.cacert.to_str().unwrap().to_owned();
    }
    if args.cert.exists() {
        config.security.cert_path = args.cert.to_str().unwrap().to_owned();
    }
    if args.key.exists() {
        config.security.key_path = args.key.to_str().unwrap().to_owned();
    }

    config.dfs.override_from_env();
    config.security.override_from_env();

    let reporter = Arc::new(NoopReporter);
    match packing::pack_backups_with_cfg(reporter, config) {
        Ok(packed) => {
            info!(
                "Successfully packed {} keyspaces from backup: {}",
                packed.keyspaces.len(),
                args.backup_name
            );
            info!("Packed batch prefix: {}", packed.batch_prefix);
            for meta in packed.keyspaces {
                info!(
                    "Packed keyspace {}: {}",
                    meta.packed_content.get_keyspace_name(),
                    meta.copyable_path
                );
            }
        }
        Err(e) => {
            panic!("Failed to pack backup: {:?}", e);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_apply_keyspace_selector_override() {
        let cases = [
            ("config-exact", None, None, None, "config-exact", None),
            ("", Some("^config-"), None, None, "", Some("^config-")),
            (
                "",
                Some("^config-"),
                Some("cli-exact"),
                None,
                "cli-exact",
                None,
            ),
            ("config-exact", None, None, Some("^cli-"), "", Some("^cli-")),
        ];

        for (config_name, config_like, cli_name, cli_like, expected_name, expected_like) in cases {
            let mut config = PackConfig {
                keyspace_name: config_name.to_owned(),
                keyspace_name_like: config_like.map(str::to_owned),
                ..Default::default()
            };
            apply_keyspace_selector_override(
                &mut config,
                cli_name.map(str::to_owned),
                cli_like.map(str::to_owned),
            );
            assert_eq!(config.keyspace_name, expected_name);
            assert_eq!(config.keyspace_name_like.as_deref(), expected_like);
        }
    }
}
