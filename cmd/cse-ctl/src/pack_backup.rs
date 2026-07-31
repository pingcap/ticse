// Copyright 2026 PingCAP, Inc.

use std::{path::PathBuf, sync::Arc};

use clap::Args;
use native_br::packing::{self, NoopReporter, PackConfig, PackKeyspaceSelectorConfig};
use tikv_util::{crit, info};

/// Optional CLI overrides for the composite keyspace selector.
#[derive(Args, Clone, Debug, Default, PartialEq, Eq)]
pub struct PackKeyspaceSelectArgs {
    /// Regular expression matched against serverless_tenant_id
    #[clap(long = "keyspace-select.tenant-id-like", value_name = "REGEXP")]
    pub tenant_id_like: Option<String>,

    /// Regular expression matched against serverless_project_id
    #[clap(long = "keyspace-select.project-id-like", value_name = "REGEXP")]
    pub project_id_like: Option<String>,

    /// Regular expression matched against serverless_cluster_id
    #[clap(long = "keyspace-select.cluster-id-like", value_name = "REGEXP")]
    pub cluster_id_like: Option<String>,

    /// Local file or dfs:<object-key> containing one exact
    /// serverless_cluster_id per line
    #[clap(long = "keyspace-select.cluster-id-in", value_name = "SOURCE")]
    pub cluster_id_in: Option<PathBuf>,

    /// Regular expression matched against the keyspace name
    #[clap(long = "keyspace-select.name-like", value_name = "REGEXP")]
    pub name_like: Option<String>,

    /// Select keyspaces whose ID modulo shard-total equals this number
    #[clap(long = "keyspace-select.shard-number", value_name = "NUMBER")]
    pub shard_number: Option<u32>,

    /// Modulus paired with shard-number
    #[clap(long = "keyspace-select.shard-total", value_name = "TOTAL")]
    pub shard_total: Option<u32>,
}

impl PackKeyspaceSelectArgs {
    fn apply_to(&self, select: &mut PackKeyspaceSelectorConfig) {
        if let Some(value) = &self.tenant_id_like {
            select.tenant_id_like = Some(value.clone());
        }
        if let Some(value) = &self.project_id_like {
            select.project_id_like = Some(value.clone());
        }
        if let Some(value) = &self.cluster_id_like {
            select.cluster_id_like = Some(value.clone());
        }
        if let Some(value) = &self.cluster_id_in {
            select.cluster_id_in = Some(value.clone());
        }
        if let Some(value) = &self.name_like {
            select.name_like = Some(value.clone());
        }
        if let Some(value) = self.shard_number {
            select.shard_number = Some(value);
        }
        if let Some(value) = self.shard_total {
            select.shard_total = Some(value);
        }
    }
}

#[derive(Args)]
/// Arguments for the pack backup command
pub struct PackBackupArgs {
    /// The path of the config file
    #[clap(long, default_value = "")]
    pub config: PathBuf,

    /// The name of the backup to pack
    #[clap(long)]
    pub backup_name: String,

    #[clap(flatten)]
    pub keyspace_select: PackKeyspaceSelectArgs,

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

    /// Resume the pack with this ID and skip already published manifests
    #[clap(long, value_name = "PACK_ID")]
    pub use_id: Option<String>,
}

impl PackBackupArgs {
    fn verify(&self) -> Result<(), String> {
        if self.offline && !self.pd.is_empty() {
            return Err(format!(
                "you specified both `--offline`({}) and `--pd`({:?}), please remove one of them",
                self.offline, self.pd
            ));
        }
        Ok(())
    }
}

pub fn execute_pack_backup(args: PackBackupArgs) {
    // cse-ctl runs one command per process, so keep redaction enabled for the
    // entire pack-backup execution.
    log_wrappers::set_redact_info_log(true);

    if let Err(err) = args.verify() {
        crit!("Failed to verify arguments."; "err" => err);
    }

    let config = load_pack_config(&args);

    let reporter = Arc::new(NoopReporter);
    match packing::pack_backups_with_cfg(reporter, config) {
        Ok(packed) => {
            info!(
                "Successfully packed {} keyspaces from backup: {}; skipped {} completed keyspaces and {} empty keyspaces",
                packed.keyspaces.len(),
                args.backup_name,
                packed.skipped_keyspaces.len(),
                packed.empty_keyspaces.len()
            );
            info!("Packed batch prefix: {}", packed.batch_prefix);
            for meta in packed.keyspaces {
                info!(
                    "Packed keyspace {}: {}",
                    meta.packed_content.get_keyspace_name(),
                    meta.copyable_path
                );
            }
            for keyspace_name in packed.empty_keyspaces {
                info!("Skipped empty keyspace: {}", keyspace_name);
            }
        }
        Err(e) => {
            panic!("Failed to pack backup: {:?}", e);
        }
    }
}

fn load_pack_config(args: &PackBackupArgs) -> PackConfig {
    let mut config = PackConfig::default();
    if args.config.exists() {
        let data = std::fs::read(args.config.clone()).expect("failed to read config file");
        config = toml::from_slice(&data).unwrap();
    }

    // override from args and ENV
    config.backup_name = args.backup_name.clone();
    args.keyspace_select.apply_to(&mut config.keyspace_select);
    config.offline = args.offline;
    config.data_dir = args.data_dir.clone();
    config.use_id.clone_from(&args.use_id);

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
    config
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;

    use super::*;

    struct EnvGuard(Vec<(&'static str, Option<OsString>)>);

    impl EnvGuard {
        fn clear(names: &[&'static str]) -> Self {
            let values = names
                .iter()
                .map(|&name| {
                    let old = std::env::var_os(name);
                    std::env::remove_var(name);
                    (name, old)
                })
                .collect();
            Self(values)
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            for (name, value) in self.0.drain(..) {
                match value {
                    Some(value) => std::env::set_var(name, value),
                    None => std::env::remove_var(name),
                }
            }
        }
    }

    #[test]
    #[serial_test::serial]
    fn test_load_pack_config_merges_file_and_legacy_master_key_env() {
        const MASTER_KEY_ENV: [&str; 4] = [
            "CSE_MASTER_KEY_ID",
            "CSE_MASTER_KEY_CIPHER_TEXT",
            "CSE_MASTER_KEY_VENDOR",
            "CSE_MASTER_KEY_ENDPOINT",
        ];
        let _env_guard = EnvGuard::clear(&MASTER_KEY_ENV);
        let config_file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(
            config_file.path(),
            r#"
backup_name = "ignored-by-cli"
offline = false

[keyspace_select]
tenant_id_like = "^config-tenant$"
project_id_like = "^config-project$"
cluster_id_like = "^config-cluster$"
cluster_id_in = "/config/cluster-ids"
name_like = "^config-name$"
shard_number = 1
shard_total = 8

[pd_config]

[dfs]

[security]

[security.master-key]
key-id = "config-key"
cipher-text = "config-ciphertext"
vendor = "test"
region = "config-region"
endpoint = "config-endpoint"
encryption-context = { tenant = "config-tenant" }
"#,
        )
        .unwrap();
        let args = PackBackupArgs {
            config: config_file.path().to_owned(),
            backup_name: "backup.meta".to_owned(),
            keyspace_select: PackKeyspaceSelectArgs {
                tenant_id_like: Some("^cli-tenant$".to_owned()),
                cluster_id_in: Some(PathBuf::from("/cli/cluster-ids")),
                name_like: Some("^cli-name$".to_owned()),
                shard_number: Some(3),
                ..Default::default()
            },
            offline: true,
            pd: String::new(),
            cacert: PathBuf::new(),
            cert: PathBuf::new(),
            key: PathBuf::new(),
            data_dir: None,
            use_id: Some("20260718T123045.123456789Z-000000000000002a".to_owned()),
        };

        let config = load_pack_config(&args);
        assert_eq!(
            config.use_id.as_deref(),
            Some("20260718T123045.123456789Z-000000000000002a")
        );
        assert_eq!(
            config.keyspace_select,
            PackKeyspaceSelectorConfig {
                tenant_id_like: Some("^cli-tenant$".to_owned()),
                project_id_like: Some("^config-project$".to_owned()),
                cluster_id_like: Some("^config-cluster$".to_owned()),
                cluster_id_in: Some(PathBuf::from("/cli/cluster-ids")),
                name_like: Some("^cli-name$".to_owned()),
                shard_number: Some(3),
                shard_total: Some(8),
            }
        );
        assert_eq!(config.security.master_key.key_id, "config-key");
        assert_eq!(config.security.master_key.vendor, "test");
        assert_eq!(config.security.master_key.region, "config-region");
        assert_eq!(
            config
                .security
                .master_key
                .encryption_context
                .get("tenant")
                .map(String::as_str),
            Some("config-tenant")
        );
        assert!(
            futures::executor::block_on(config.security.new_master_key())
                .unwrap()
                .is_valid()
        );

        std::env::set_var("CSE_MASTER_KEY_ID", "env-key");
        std::env::set_var("CSE_MASTER_KEY_CIPHER_TEXT", "env-ciphertext");
        std::env::set_var("CSE_MASTER_KEY_VENDOR", "test");
        std::env::set_var("CSE_MASTER_KEY_ENDPOINT", "env-endpoint");
        let config = load_pack_config(&args);
        assert_eq!(config.security.master_key.key_id, "env-key");
        assert_eq!(config.security.master_key.cipher_text, "env-ciphertext");
        assert_eq!(config.security.master_key.vendor, "test");
        assert_eq!(config.security.master_key.endpoint, "env-endpoint");
        assert_eq!(config.security.master_key.region, "config-region");
        assert!(
            futures::executor::block_on(config.security.new_master_key())
                .unwrap()
                .is_valid()
        );
    }
}
