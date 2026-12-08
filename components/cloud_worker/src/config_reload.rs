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

//! Startup config resolution and file-based config reload for `tikv-worker`
//! processes, including the coprocessor worker deployment. The operator
//! contract of `PUT /config/reload` is shared with `tikv-server`; see
//! `doc/features/config-hot-reload.md`.

use std::{
    collections::BTreeSet,
    fmt,
    path::PathBuf,
    sync::{Arc, Mutex, PoisonError},
};

use arc_swap::{ArcSwap, Guard};
pub use cloud_server::config_reload::{OverrideDiagnostic, OverrideSource, ReloadOutcome};
use cloud_server::config_reload::{is_sha256_hex, sha256_hex, supplied_fields};
use slog_global::{error, info, warn};
use tikv::config::reload::{ComparisonError, changed_serialized_fields};
use tikv_util::config::{ReadableDuration, canonicalize_path};

use crate::{Config, native_br::NativeBrManager, remote_cop::BlackListConfigWithReqTypes};

const ZSTD_COMPRESSION_LEVEL_FOR_REMOTE: &str = "5";

/// Black list settings, read by every remote coprocessor request.
const BLACK_LIST: &str = "black-list";

/// Native BR settings whose consumers all read the live value: the global
/// restore rate limiter changes at once, the restore task TTL is read by the
/// next cleanup, and the others are read when a restore task starts. Running
/// restore tasks keep the settings they started with. The remaining native BR
/// settings are consumed when the backup worker, the restore concurrency limit,
/// or the object cache is built at startup.
const LIVE_NATIVE_BR_SETTINGS: &[&str] = &[
    "native-br.lower-memory",
    "native-br.online-snapshot-attempt-timeout",
    "native-br.online-snapshot-capture-concurrency",
    "native-br.online-snapshot-max-unaligned-voter-peers",
    "native-br.online-snapshot-placement-concurrency",
    "native-br.restore-coarse-split-regions-factor",
    "native-br.restore-max-retry",
    "native-br.restore-rate-limit",
    "native-br.restore-snapshot-concurrency",
    "native-br.restore-store-concurrency",
    "native-br.restore-strict-tolerate",
    "native-br.restore-task-ttl",
    "native-br.restore-timeout-fetch-wal",
    "native-br.restore-timeout-pd-control",
    "native-br.restore-timeout-restore-snapshot",
    "native-br.restore-timeout-wait-flush",
    "native-br.restore-tolerate-err",
];

/// Settings given on the command line. They take precedence over the file, at
/// startup and on reload.
#[derive(Clone, Debug, Default)]
pub struct CommandLineOverrides {
    pub addr: Option<String>,
    pub log_file: Option<String>,
    pub log_level: Option<String>,
    pub pd_endpoints: Option<Vec<String>>,
    pub ca_path: Option<String>,
    pub cert_path: Option<String>,
    pub key_path: Option<String>,
    pub update_interval: Option<ReadableDuration>,
    pub register: Option<bool>,
    pub data_dir: Option<String>,
    pub cop_addr: Option<String>,
    pub run_worker_scaler: Option<bool>,
    /// Overrides the deprecated top-level field, which in turn overrides
    /// `[load-data] report-wru`.
    pub report_wru: Option<bool>,
    pub push_metrics_addr: Option<String>,
    pub push_metrics_interval: Option<ReadableDuration>,
}

impl CommandLineOverrides {
    fn apply(&self, config: &mut Config) {
        fn set<T: Clone>(target: &mut T, value: &Option<T>) {
            if let Some(value) = value {
                *target = value.clone();
            }
        }
        set(&mut config.addr, &self.addr);
        set(&mut config.log_file, &self.log_file);
        set(&mut config.log_level, &self.log_level);
        set(&mut config.pd.endpoints, &self.pd_endpoints);
        set(&mut config.security.ca_path, &self.ca_path);
        set(&mut config.security.cert_path, &self.cert_path);
        set(&mut config.security.key_path, &self.key_path);
        set(&mut config.update_interval, &self.update_interval);
        set(&mut config.register, &self.register);
        set(&mut config.data_dir, &self.data_dir);
        set(&mut config.cop_addr, &self.cop_addr);
        set(&mut config.worker_scaler.run, &self.run_worker_scaler);
        if self.report_wru.is_some() {
            config.report_wru = self.report_wru;
        }
        set(&mut config.push_metrics_addr, &self.push_metrics_addr);
        set(
            &mut config.push_metrics_interval,
            &self.push_metrics_interval,
        );
    }
}

/// The config file a worker started from and the command line that overrode
/// it, retained so that a reload resolves the file as startup did.
#[derive(Clone, Debug)]
pub struct StartupConfigSource {
    /// The path given by `--config`: the mount path, not a resolved ConfigMap
    /// projection.
    pub path: PathBuf,
    pub command_line: CommandLineOverrides,
}

/// A config resolved from file contents as startup resolves it.
pub struct ResolvedConfig {
    pub config: Config,
    /// Keys in the file that no setting reads. Startup ignores them; reload
    /// rejects the file, so that a misspelled setting is not silently reset to
    /// its default.
    pub unknown_fields: Vec<String>,
    /// File settings masked by the command line or the environment.
    pub overrides: Vec<OverrideDiagnostic>,
}

/// Why config file contents cannot be resolved. The message may contain
/// config values: reload neither reports nor logs it.
#[derive(Debug)]
pub enum ResolutionError {
    Parse(String),
    Validation(String),
    Comparison,
}

impl fmt::Display for ResolutionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Parse(message) => write!(f, "failed to parse config: {message}"),
            Self::Validation(message) => write!(f, "invalid config: {message}"),
            Self::Comparison => write!(f, "failed to compare config overrides"),
        }
    }
}

/// Resolves config file contents into the config that a worker runs: parses
/// it over the defaults, then applies the command line, the data directory
/// canonicalization, the environment, the remote compression default, and
/// validation, in startup order. Has no side effects, so reload can call it.
pub fn resolve_config(
    contents: &str,
    command_line: &CommandLineOverrides,
) -> Result<ResolvedConfig, ResolutionError> {
    let mut unknown_fields = Vec::new();
    let mut deserializer = toml::Deserializer::new(contents);
    let mut config: Config = serde_ignored::deserialize(&mut deserializer, |path| {
        unknown_fields.push(path.to_string())
    })
    .map_err(|err| ResolutionError::Parse(err.to_string()))?;
    deserializer
        .end()
        .map_err(|err| ResolutionError::Parse(err.to_string()))?;
    let supplied: toml::Value =
        toml::from_str(contents).map_err(|err| ResolutionError::Parse(err.to_string()))?;
    let mut file_fields = BTreeSet::new();
    supplied_fields(&supplied, "", &mut file_fields);

    let mut override_stages = Vec::with_capacity(2);
    let before = config.clone();
    command_line.apply(&mut config);
    override_stages.push((before, config.clone(), OverrideSource::CommandLine));
    prepare_data_dir(&mut config).map_err(ResolutionError::Validation)?;
    let before = config.clone();
    config.dfs.override_from_env();
    config.security.override_from_env();
    override_stages.push((before, config.clone(), OverrideSource::Environment));
    if config.dfs.zstd_compression_level.is_empty() {
        config.dfs.zstd_compression_level = ZSTD_COMPRESSION_LEVEL_FOR_REMOTE.to_string();
    }
    config
        .validate()
        .map_err(|err| ResolutionError::Validation(err.to_string()))?;

    let mut overrides = BTreeSet::new();
    for (before, after, source) in override_stages {
        // Names are matched literally, as `tikv-server` reload does.
        for field in changed_fields(&before, &after).map_err(|_| ResolutionError::Comparison)? {
            if file_fields.contains(&field) {
                overrides.insert(OverrideDiagnostic { field, source });
            }
        }
    }
    Ok(ResolvedConfig {
        config,
        unknown_fields,
        overrides: overrides.into_iter().collect(),
    })
}

/// Preserves the working-directory fallback for tasks, but does not discover
/// disk capacity there unless a data directory was explicitly configured.
fn prepare_data_dir(config: &mut Config) -> Result<(), String> {
    if config.data_dir.is_empty() {
        config.io_capacity.enabled = false;
    }
    config.data_dir = canonicalize_path(&config.data_dir)
        .map_err(|err| format!("failed to canonicalize data dir: {err:?}"))?;
    Ok(())
}

/// The serialized settings that differ, by dotted path, plus the deprecated
/// `report-wru`, which is not serialized but still overrides
/// `load-data.report-wru`.
fn changed_fields(current: &Config, candidate: &Config) -> Result<Vec<String>, ComparisonError> {
    let mut fields: BTreeSet<_> = changed_serialized_fields(current, candidate, |path| {
        path == "security.master-key.encryption-context"
    })?
    .into_iter()
    .collect();
    if current.report_wru != candidate.report_wru {
        fields.insert("report-wru".to_owned());
    }
    Ok(fields.into_iter().collect())
}

fn is_setting_or_child(field: &str, setting: &str) -> bool {
    field
        .strip_prefix(setting)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
}

fn is_live_native_br_field(field: &str) -> bool {
    LIVE_NATIVE_BR_SETTINGS
        .iter()
        .any(|setting| is_setting_or_child(field, setting))
}

/// Whether every consumer of `field` reads its live value, so a reload changes
/// the worker's behavior rather than only a config copy.
fn is_live_field(field: &str) -> bool {
    is_setting_or_child(field, BLACK_LIST) || is_live_native_br_field(field)
}

/// Owns the settings that change at runtime and applies config file reloads
/// to their consumers.
///
/// `applied` is the comparison baseline: the startup config with every
/// applied reload. It changes only together with the consumers, under its
/// lock, which also serializes `PUT /config/reload` and the native BR
/// background reread. A panic while applying poisons the lock; from then on
/// the consumers may differ from `applied`, so every reload of a file with the
/// expected digest returns `runtime_state_uncertain`.
pub(crate) struct ConfigReloader {
    source: Option<StartupConfigSource>,
    applied: Mutex<Config>,
    black_list: ArcSwap<BlackListConfigWithReqTypes>,
    br_manager: Arc<NativeBrManager>,
}

impl ConfigReloader {
    /// `config` must be the config that the worker started with, resolved from
    /// `source` when there is one.
    pub(crate) fn new(
        config: &Config,
        source: Option<StartupConfigSource>,
        br_manager: Arc<NativeBrManager>,
    ) -> Self {
        Self {
            source,
            applied: Mutex::new(config.clone()),
            black_list: ArcSwap::from_pointee(config.black_list.clone()),
            br_manager,
        }
    }

    /// The live remote coprocessor black list.
    pub(crate) fn black_list(&self) -> Guard<Arc<BlackListConfigWithReqTypes>> {
        self.black_list.load()
    }

    /// Reloads the startup config file if its content has `expected_sha256`.
    /// Applies the file only if every changed setting is live; otherwise
    /// applies nothing. The file is never written.
    pub(crate) fn reload(&self, expected_sha256: &str) -> ReloadOutcome {
        if !is_sha256_hex(expected_sha256) {
            return ReloadOutcome::InvalidRequest;
        }
        let lock = self.applied.lock();
        let runtime_state_uncertain = lock.is_err();
        let mut applied = lock.unwrap_or_else(PoisonError::into_inner);
        let Some(source) = &self.source else {
            return ReloadOutcome::ConfigReadFailed;
        };
        let Ok(contents) = std::fs::read(&source.path) else {
            return ReloadOutcome::ConfigReadFailed;
        };
        let observed_sha256 = sha256_hex(&contents);
        if observed_sha256 != expected_sha256 {
            return ReloadOutcome::ConfigContentMismatch {
                expected_sha256: expected_sha256.to_owned(),
                observed_sha256,
            };
        }
        let resolved = match std::str::from_utf8(&contents)
            .ok()
            .map(|contents| resolve_config(contents, &source.command_line))
        {
            Some(Ok(resolved)) if resolved.unknown_fields.is_empty() => resolved,
            _ => return ReloadOutcome::InvalidConfig,
        };
        if runtime_state_uncertain {
            return ReloadOutcome::RuntimeStateUncertain;
        }
        let Ok(changed_fields) = changed_fields(&applied, &resolved.config) else {
            return ReloadOutcome::InvalidConfig;
        };
        let restart_required: Vec<_> = changed_fields
            .iter()
            .filter(|field| !is_live_field(field))
            .cloned()
            .collect();
        if !restart_required.is_empty() {
            return ReloadOutcome::RestartRequired {
                fields: restart_required,
            };
        }
        if changed_fields.is_empty() {
            return ReloadOutcome::Unchanged {
                applied_sha256: observed_sha256,
                changed_fields,
                overridden_fields: resolved.overrides,
            };
        }
        self.apply(&mut applied, &resolved.config);
        info!("config reloaded"; "changed_fields" => ?changed_fields, "sha256" => &observed_sha256);
        ReloadOutcome::Reloaded {
            applied_sha256: observed_sha256,
            changed_fields,
            overridden_fields: resolved.overrides,
        }
    }

    /// Applies native BR changes of the startup config file without a request,
    /// as workers have done since before `PUT /config/reload`. Only a file
    /// whose changes are all live native BR settings is applied, so this never
    /// applies part of a file that a reload would reject. `last_skipped_sha256`
    /// keeps a skipped file from being logged on every call.
    pub(crate) fn reread_native_br(&self, last_skipped_sha256: &mut Option<String>) {
        let Some(source) = &self.source else {
            return;
        };
        let Ok(mut applied) = self.applied.lock() else {
            return;
        };
        let contents = match std::fs::read(&source.path) {
            Ok(contents) => contents,
            Err(err) => {
                error!("failed to read config file"; "err" => ?err);
                return;
            }
        };
        let sha256 = sha256_hex(&contents);
        let mut skip = |reason: &str, fields: &[String]| {
            if last_skipped_sha256.as_deref() != Some(sha256.as_str()) {
                warn!("native BR settings of the config file are not reread: {}", reason;
                    "fields" => ?fields, "sha256" => &sha256);
                *last_skipped_sha256 = Some(sha256.clone());
            }
        };
        let resolved = match std::str::from_utf8(&contents)
            .ok()
            .map(|contents| resolve_config(contents, &source.command_line))
        {
            Some(Ok(resolved)) if resolved.unknown_fields.is_empty() => resolved,
            Some(Ok(resolved)) => {
                return skip("the file has unknown fields", &resolved.unknown_fields);
            }
            _ => return skip("the file is invalid", &[]),
        };
        let Ok(changed_fields) = changed_fields(&applied, &resolved.config) else {
            return skip("the file cannot be compared", &[]);
        };
        if changed_fields.is_empty() {
            return;
        }
        let other_fields: Vec<_> = changed_fields
            .iter()
            .filter(|field| !is_live_native_br_field(field))
            .cloned()
            .collect();
        if !other_fields.is_empty() {
            return skip(
                "the file changes other settings; use PUT /config/reload or restart",
                &other_fields,
            );
        }
        self.apply(&mut applied, &resolved.config);
        info!("native BR settings reread from config file";
            "changed_fields" => ?changed_fields, "sha256" => &sha256);
    }

    /// Applies the live settings of `candidate`, which differs from `applied`
    /// in live settings only.
    fn apply(&self, applied: &mut Config, candidate: &Config) {
        if applied.black_list != candidate.black_list {
            self.black_list
                .store(Arc::new(candidate.black_list.clone()));
            applied.black_list = candidate.black_list.clone();
        }
        if applied.native_br != candidate.native_br {
            self.br_manager
                .update_native_br_config(candidate.native_br.clone());
            applied.native_br = candidate.native_br.clone();
        }
        debug_assert_eq!(changed_fields(applied, candidate), Ok(vec![]));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resolve(contents: &str) -> Config {
        resolve_config(contents, &CommandLineOverrides::default())
            .unwrap()
            .config
    }

    #[test]
    fn test_live_fields_are_black_list_and_task_read_native_br_settings() {
        for field in [
            "black-list.remote-cop.keyspace-ids",
            "black-list.analyze.keyspace-ids",
            "black-list.checksum.keyspace-ids",
            "native-br.restore-rate-limit.max-throughput",
            "native-br.restore-rate-limit.enable",
            "native-br.restore-task-ttl",
            "native-br.restore-max-retry",
        ] {
            assert!(is_live_field(field), "{}", field);
        }
        for field in [
            "black-listed",
            "native-br.restore-rate-limit-extra",
            // Consumed when the backup worker, restore concurrency limit, or
            // object cache is built.
            "native-br.backup-interval",
            "native-br.instant-backup-timeout",
            "native-br.restore-concurrency-per-core",
            "native-br.restore-object-cache-capacity",
            "native-br.restore-cache-for-decompressed-wal-chunks",
            // Runtimes, listeners, caches and limiters are built at startup.
            "thread-pool-size-factor",
            "addr",
            "cop-addr",
            "cop-block-cache-size",
            "cop-max-resp-size",
            "coprocessor-limiter.global-concurrency-factor",
            "log-level",
            "security.cert-allowed-cn",
            "report-wru",
        ] {
            assert!(!is_live_field(field), "{}", field);
        }
    }

    #[test]
    fn test_live_native_br_settings_are_serialized_names() {
        let serialized = serde_json::to_value(Config::default()).unwrap();
        for setting in LIVE_NATIVE_BR_SETTINGS {
            let name = setting.strip_prefix("native-br.").unwrap();
            assert!(serialized["native-br"].get(name).is_some(), "{}", setting);
        }
        assert!(serialized.get(BLACK_LIST).is_some());
    }

    #[test]
    fn test_resolution_matches_startup_and_rejects_nothing_startup_accepts() {
        let resolved = resolve_config(
            "unknown-setting = 1\n[native-br]\nrestore-task-ttl = '2h'\n",
            &CommandLineOverrides::default(),
        )
        .unwrap();
        assert_eq!(resolved.unknown_fields, ["unknown-setting"]);
        assert_eq!(
            resolved.config.native_br.restore_task_ttl,
            ReadableDuration::hours(2)
        );
        assert_eq!(
            resolved.config.data_dir,
            canonicalize_path(".").unwrap(),
            "an empty data dir falls back to the working directory"
        );
        assert!(!resolved.config.io_capacity.enabled);
        assert_eq!(resolved.config.dfs.zstd_compression_level, "5");
        assert!(matches!(
            resolve_config("addr = [", &CommandLineOverrides::default()),
            Err(ResolutionError::Parse(_))
        ));
        assert!(matches!(
            resolve_config(
                "[coprocessor-limiter]\nglobal-concurrency-factor = -1.0\n",
                &CommandLineOverrides::default()
            ),
            Err(ResolutionError::Validation(_))
        ));
    }

    #[test]
    fn test_data_dir_preparation_gates_capacity_observer() {
        let cwd = canonicalize_path(".").unwrap();
        for (data_dir, enabled, expected) in
            [("", true, false), (".", true, true), (".", false, false)]
        {
            let mut config = Config::default();
            config.data_dir = data_dir.to_owned();
            config.io_capacity.enabled = enabled;
            prepare_data_dir(&mut config).unwrap();
            assert_eq!(config.data_dir, cwd);
            assert_eq!(config.io_capacity.enabled, expected);
        }
    }

    #[test]
    fn test_command_line_overrides_mask_the_file_and_are_reported() {
        let command_line = CommandLineOverrides {
            addr: Some("127.0.0.1:1".to_owned()),
            log_level: Some("warn".to_owned()),
            report_wru: Some(true),
            ..Default::default()
        };
        let text = "addr = '127.0.0.1:2'\nlog-level = 'debug'\ncop-addr = '127.0.0.1:3'\n";
        let resolved = resolve_config(text, &command_line).unwrap();
        assert_eq!(resolved.config.addr, "127.0.0.1:1");
        assert_eq!(resolved.config.log_level, "warn");
        assert_eq!(resolved.config.cop_addr, "127.0.0.1:3");
        assert_eq!(
            resolved.overrides,
            [
                OverrideDiagnostic {
                    field: "addr".to_owned(),
                    source: OverrideSource::CommandLine,
                },
                OverrideDiagnostic {
                    field: "log-level".to_owned(),
                    source: OverrideSource::CommandLine,
                },
            ]
        );
        // A masked file edit changes nothing.
        let masked = resolve_config(&text.replace("debug", "error"), &command_line).unwrap();
        assert_eq!(changed_fields(&resolved.config, &masked.config), Ok(vec![]));
    }

    #[test]
    fn test_changed_fields_include_unserialized_report_wru() {
        let current = resolve("");
        let candidate = resolve("report-wru = true\n[black-list.analyze]\nkeyspace-ids = [7]\n");
        assert_eq!(
            changed_fields(&current, &candidate),
            Ok(vec![
                "black-list.analyze.keyspace-ids".to_owned(),
                "report-wru".to_owned(),
            ])
        );
    }
}
