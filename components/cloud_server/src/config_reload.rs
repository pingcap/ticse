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

//! Startup-equivalent candidate resolution. This module does not apply changes
//! or expose an HTTP route. Environment and resource limits are
//! process-immutable.

use std::{collections::BTreeSet, path::PathBuf};

use serde::Serialize;
use tikv::config::{
    TikvConfig, check_critical_config_for_reload,
    reload::{ComparisonError, ReloadCandidate, changed_fields},
};

use crate::setup::{
    CommandLineOverrides, configured_memory_usage_throttling_level, normalize_and_validate_config,
};

/// Settings consumed before validation materializes defaults.
/// These are effective settings, not environment/resource snapshots.
#[derive(Clone)]
pub struct StartupEffectiveSettings {
    memory_throttling_level: u64,
}

impl StartupEffectiveSettings {
    /// Captures the throttling threshold from the configured (not validated)
    /// memory limit.
    pub fn new(config: &TikvConfig) -> Self {
        Self {
            memory_throttling_level: configured_memory_usage_throttling_level(
                config.memory_usage_limit,
            ),
        }
    }

    /// Reports only originating field names, never captured values.
    pub fn changed_fields(&self, candidate: &Self) -> Vec<String> {
        let mut fields = Vec::new();
        if self.memory_throttling_level != candidate.memory_throttling_level {
            fields.push("memory-usage-limit".to_owned());
        }
        fields
    }
}

/// Immutable startup inputs and early-consumer evidence retained for reload.
#[derive(Clone)]
pub struct ReloadContext {
    /// Startup configuration path; empty when no file was supplied.
    pub config_path: PathBuf,
    command_line: CommandLineOverrides,
    pub startup: StartupEffectiveSettings,
}

/// Safe failure categories; parser/validator error text is deliberately
/// dropped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResolutionError {
    NoConfigFile,
    Parse,
    UnknownFields,
    Validation,
    CriticalConfig,
    Comparison,
}

impl From<ComparisonError> for ResolutionError {
    fn from(_: ComparisonError) -> Self {
        Self::Comparison
    }
}

/// A field supplied by the file but masked by an immutable higher-precedence
/// input.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct OverrideDiagnostic {
    pub field: String,
    pub source: OverrideSource,
}

/// Only fixed source names may leave the resolver.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OverrideSource {
    CommandLine,
    Environment,
}

/// Fully validated candidate, with early startup behavior and safe diagnostics.
pub struct ResolvedConfig {
    pub config: TikvConfig,
    pub startup: StartupEffectiveSettings,
    pub overrides: Vec<OverrideDiagnostic>,
}

impl ReloadContext {
    /// Resolves a controller candidate, including restart-only early consumers.
    /// Invoke inside `ConfigController::reload`'s resolver closure, after that
    /// closure reads and verifies the requested file snapshot.
    pub fn resolve_candidate(
        &self,
        contents: &str,
    ) -> Result<ReloadCandidate<Vec<OverrideDiagnostic>>, ResolutionError> {
        let resolved = self.resolve(contents)?;
        Ok(ReloadCandidate {
            restart_required: self.startup.changed_fields(&resolved.startup),
            config: resolved.config,
            metadata: resolved.overrides,
        })
    }

    /// Must run before startup validation fills defaults. The configured path
    /// remains the mount path (not a canonicalized ConfigMap projection).
    pub fn new(config: &TikvConfig, command_line: CommandLineOverrides) -> Self {
        Self {
            config_path: PathBuf::from(&config.cfg_path),
            command_line,
            startup: StartupEffectiveSettings::new(config),
        }
    }

    /// Parses from defaults and replays calculations only. Never invokes server
    /// preparation, initialization, global registration, persistence, or
    /// fatal!.
    pub fn resolve(&self, contents: &str) -> Result<ResolvedConfig, ResolutionError> {
        if self.config_path.as_os_str().is_empty() {
            return Err(ResolutionError::NoConfigFile);
        }
        let mut unknown = Vec::new();
        let mut config = TikvConfig::from_toml_str(contents, &self.config_path, Some(&mut unknown))
            .map_err(|_| ResolutionError::Parse)?;
        // Known limitation: serde_ignored misses unknown raftstore fields buffered
        // by Serde for the flattened apply-/store- fields. These unknown settings
        // may be silently ignored. This gap is currently accepted.
        if !unknown.is_empty() {
            return Err(ResolutionError::UnknownFields);
        }
        let supplied: toml::Value = toml::from_str(contents).map_err(|_| ResolutionError::Parse)?;
        let mut file_fields = BTreeSet::new();
        supplied_fields(&supplied, "", &mut file_fields);
        let mut override_stages = Vec::new();

        let before = config.clone();
        self.command_line.apply(&mut config);
        override_stages.push((before, config.clone(), OverrideSource::CommandLine));
        config.logger_compatible_adjust();

        let before = config.clone();
        config.override_from_env();
        override_stages.push((before, config.clone(), OverrideSource::Environment));
        config.adjust_dfs_config();
        let startup = StartupEffectiveSettings::new(&config);

        // Observe the existing validation reader on a clone. Actual validation
        // invokes it at its original position; there is no duplicate env mapping.
        let mut env_adjusted = config.clone();
        env_adjusted.apply_validation_environment_overrides();
        override_stages.push((config.clone(), env_adjusted, OverrideSource::Environment));
        normalize_and_validate_config(&mut config).map_err(|_| ResolutionError::Validation)?;
        check_critical_config_for_reload(&config).map_err(|_| ResolutionError::CriticalConfig)?;
        // Validation failures take precedence over comparison/diagnostic work.
        let mut overrides = BTreeSet::new();
        for (before, after, source) in override_stages {
            observe_overrides(&before, &after, &file_fields, source, &mut overrides)?;
        }
        Ok(ResolvedConfig {
            config,
            startup,
            overrides: overrides.into_iter().collect(),
        })
    }
}

impl ResolvedConfig {
    /// Serde-visible differences plus separately captured early startup
    /// settings.
    pub fn changed_fields(
        &self,
        current: &TikvConfig,
        startup: &StartupEffectiveSettings,
    ) -> Result<Vec<String>, ComparisonError> {
        let mut fields: BTreeSet<_> = changed_fields(current, &self.config)?.into_iter().collect();
        fields.extend(startup.changed_fields(&self.startup));
        Ok(fields.into_iter().collect())
    }
}

fn observe_overrides(
    before: &TikvConfig,
    after: &TikvConfig,
    supplied: &BTreeSet<String>,
    source: OverrideSource,
    overrides: &mut BTreeSet<OverrideDiagnostic>,
) -> Result<(), ComparisonError> {
    // Match names literally instead of duplicating compatibility migrations.
    // Legacy names may yield missing diagnostics or retain their old spelling,
    // since these snapshots can precede adjustment. Effective config resolution
    // still runs the normal compatibility adjustments independently.
    for field in changed_fields(before, after)? {
        if supplied.contains(&field) {
            overrides.insert(OverrideDiagnostic { field, source });
        }
    }
    Ok(())
}

fn supplied_fields(value: &toml::Value, path: &str, fields: &mut BTreeSet<String>) {
    fields.insert(path.to_owned());
    if let toml::Value::Table(table) = value {
        for (key, value) in table {
            let path = if path.is_empty() {
                key.clone()
            } else {
                format!("{path}.{key}")
            };
            supplied_fields(value, &path, fields);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{path::Path, process::Command};

    use kvengine::ia::util::IaConfig;
    use tikv_util::config::{ReadableDuration, ReadableSize};

    use super::*;

    const OVERFLOWING_RAFT_HEARTBEAT_SETTINGS: [&str; 2] = [
        // The heartbeat interval itself overflows.
        "[raftstore]\nraft-base-tick-interval = '10000000000000s'\nraft-heartbeat-ticks = 4000000000\n",
        // Only doubling the heartbeat interval for keepalive overflows.
        "[raftstore]\nraft-base-tick-interval = '10000000000000s'\nraft-heartbeat-ticks = 1000000\n",
    ];

    fn fixture() -> (ReloadContext, tempfile::TempDir) {
        let (mut config, dir) = TikvConfig::with_tmp().unwrap();
        config.cfg_path = dir.path().join("published.toml").display().to_string();
        let context = ReloadContext::new(&config, CommandLineOverrides::default());
        (context, dir)
    }

    fn file_in(dir: &tempfile::TempDir, fields: &str) -> String {
        format!(
            "[storage]\ndata-dir = {:?}\n{fields}",
            dir.path().join("data").display().to_string()
        )
    }

    #[test]
    fn test_reload_candidate_rejects_early_memory_change_before_dispatch() {
        use tikv::config::{ConfigController, LogConfigManager, Module, reload::ReloadError};
        let (context, dir) = fixture();
        let initial = context.resolve(&file_in(&dir, "")).unwrap();
        let controller = ConfigController::new(initial.config.clone());
        controller.register(Module::Log, Box::new(LogConfigManager));
        let text = format!(
            "memory-usage-limit = '{}B'\n{}",
            initial.config.memory_usage_limit.unwrap().0,
            file_in(&dir, "[log]\nlevel = 'debug'\n")
        );
        let candidate = context.resolve_candidate(&text).unwrap();
        // Omission uses the process memory limit for the early threshold, while
        // an explicit, normalized default uses that smaller configured limit.
        assert_eq!(candidate.restart_required, ["memory-usage-limit"]);
        assert_eq!(
            controller
                .reload(|_| context.resolve_candidate(&text))
                .unwrap_err(),
            ReloadError::RestartRequired(vec!["memory-usage-limit".into()])
        );
        assert_eq!(controller.get_current(), initial.config);
    }

    #[test]
    fn test_resolution_rejects_missing_startup_config_file_even_after_persistence() {
        let (mut config, _dir) = TikvConfig::with_tmp().unwrap();
        config.cfg_path.clear();
        let context = ReloadContext::new(&config, CommandLineOverrides::default());
        assert_eq!(
            context.resolve("").err(),
            Some(ResolutionError::NoConfigFile)
        );

        normalize_and_validate_config(&mut config).unwrap();
        tikv::config::persist_config(&config).unwrap();
        let persisted_path =
            Path::new(&config.storage.data_dir).join(tikv::config::LAST_CONFIG_FILE);
        assert_eq!(Path::new(&config.cfg_path), persisted_path);
        let persisted = std::fs::read_to_string(&persisted_path).unwrap();

        assert!(context.config_path.as_os_str().is_empty());
        assert_eq!(
            context.resolve(&persisted).err(),
            Some(ResolutionError::NoConfigFile)
        );
        assert_eq!(std::fs::read_to_string(&persisted_path).unwrap(), persisted);
    }

    #[test]
    fn test_resolution_accepts_explicit_persisted_config_path() {
        let (config, _dir) = TikvConfig::with_tmp().unwrap();
        let context = ReloadContext::new(&config, CommandLineOverrides::default());
        let text = toml::to_string(&config).unwrap();
        let resolved = context.resolve(&text).unwrap();
        tikv::config::persist_config(&resolved.config).unwrap();

        let persisted = std::fs::read_to_string(&context.config_path).unwrap();
        let resolved = context.resolve(&persisted).unwrap();
        assert_eq!(resolved.config.cfg_path, config.cfg_path);
        assert_eq!(context.config_path, Path::new(&config.cfg_path));
    }

    #[test]
    fn test_resolution_matches_startup_calculations_without_initialization() {
        let (context, dir) = fixture();
        let text = file_in(
            &dir,
            "[server]\naddr = '127.0.0.1:20161'\n[readpool.unified]\nmax-thread-count = 100000\n",
        );
        let resolved = context.resolve(&text).unwrap();
        let mut cold = TikvConfig::from_toml_str(&text, &context.config_path, None).unwrap();
        cold.logger_compatible_adjust();
        cold.override_from_env();
        cold.adjust_dfs_config();
        cold.compatible_adjust();
        cold.adjust_cpu_limited_worker_counts();
        cold.validate().unwrap();
        assert!(
            resolved
                .changed_fields(&cold, &context.startup)
                .unwrap()
                .is_empty()
        );
        assert!(!dir.path().join("data").exists());
        assert!(!context.config_path.exists());
        assert!(!dir.path().join("last_tikv.toml").exists());
        assert_eq!(
            resolved.config.cfg_path,
            context.config_path.display().to_string()
        );
        assert_eq!(resolved.config.server.advertise_addr, "127.0.0.1:20161");
        assert!(resolved.config.readpool.unified.max_thread_count < 100000);
    }

    #[test]
    fn test_resolution_starts_from_defaults_and_validates_complete_candidate() {
        let (context, dir) = fixture();
        let first = context
            .resolve(&file_in(&dir, "[log]\nlevel = 'debug'\n"))
            .unwrap();
        let omitted = context.resolve(&file_in(&dir, "")).unwrap();
        assert_ne!(first.config.log.level, omitted.config.log.level);
        assert_eq!(omitted.config.log.level, TikvConfig::default().log.level);
        for (text, error) in [
            (
                "[not-a-known-section]\nprivate-key = 'secret'",
                ResolutionError::UnknownFields,
            ),
            ("private-key = [", ResolutionError::Parse),
            (
                "[log]\nlevel = 'debug'\n[storage]\nrange-scan-max-time-slice-us = 0",
                ResolutionError::Validation,
            ),
            (
                "[storage]\nmax-ts.action-on-invalid-update = 'secret-invalid-value'",
                ResolutionError::Validation,
            ),
        ] {
            assert_eq!(context.resolve(text).err(), Some(error));
        }
    }

    #[test]
    fn test_resolution_validates_serde_omitted_titan_settings() {
        let (context, dir) = fixture();
        let text = file_in(&dir, "[rocksdb.defaultcf.titan]\ngc-merge-rewrite = true\n");
        assert_eq!(
            context.resolve(&text).err(),
            Some(ResolutionError::Validation)
        );
    }

    #[test]
    fn test_resolution_rejects_overflowing_raft_heartbeat_timing() {
        let (context, dir) = fixture();
        for settings in OVERFLOWING_RAFT_HEARTBEAT_SETTINGS {
            assert_eq!(
                context.resolve(&file_in(&dir, settings)).err(),
                Some(ResolutionError::Validation)
            );
        }
    }

    #[test]
    fn test_resolution_safely_compares_persisted_config_with_overflowing_raft_heartbeat_timing() {
        let (context, dir) = fixture();
        let text = file_in(&dir, "");
        let initial = context.resolve(&text).unwrap();
        tikv::config::persist_config(&initial.config).unwrap();
        let persisted_path = dir.path().join("data").join(tikv::config::LAST_CONFIG_FILE);

        for settings in OVERFLOWING_RAFT_HEARTBEAT_SETTINGS {
            // Historical validation is best effort; compatible files still pass.
            let previous = file_in(&dir, settings);
            std::fs::write(&persisted_path, &previous).unwrap();
            context.resolve(&text).unwrap();
            assert_eq!(std::fs::read_to_string(&persisted_path).unwrap(), previous);

            // A validation error must not bypass the critical-config comparison.
            let incompatible = format!("{previous}[rocksdb]\nwal-dir = 'different-wal-dir'\n");
            std::fs::write(&persisted_path, &incompatible).unwrap();
            assert_eq!(
                context.resolve(&text).err(),
                Some(ResolutionError::CriticalConfig)
            );
            assert_eq!(
                std::fs::read_to_string(&persisted_path).unwrap(),
                incompatible
            );
        }
    }

    #[test]
    fn test_resolution_preserves_published_and_persisted_file_bytes() {
        let (context, dir) = fixture();
        let text = file_in(&dir, "");
        let initial = context.resolve(&text).unwrap();
        tikv::config::persist_config(&initial.config).unwrap();
        std::fs::write(&context.config_path, &text).unwrap();
        let persisted_path = dir.path().join("data").join(tikv::config::LAST_CONFIG_FILE);
        let persisted = std::fs::read(&persisted_path).unwrap();

        context
            .resolve(&file_in(&dir, "[log]\nlevel = 'debug'\n"))
            .unwrap();
        assert_eq!(
            context
                .resolve("[storage]\nrange-scan-max-time-slice-us = 0")
                .err(),
            Some(ResolutionError::Validation)
        );
        assert_eq!(
            std::fs::read(&context.config_path).unwrap(),
            text.as_bytes()
        );
        assert_eq!(std::fs::read(&persisted_path).unwrap(), persisted);

        std::fs::write(&persisted_path, "private-value = [").unwrap();
        assert_eq!(
            context.resolve(&text).err(),
            Some(ResolutionError::CriticalConfig)
        );
        assert_eq!(
            std::fs::read(&persisted_path).unwrap(),
            b"private-value = ["
        );
        assert_eq!(
            std::fs::read(&context.config_path).unwrap(),
            text.as_bytes()
        );
    }

    #[test]
    fn test_omitted_memory_limit_can_have_distinct_early_effective_threshold() {
        let (context, dir) = fixture();
        let omitted_text = file_in(&dir, "");
        let omitted = context.resolve(&omitted_text).unwrap();
        let explicit_text = format!(
            "memory-usage-limit = '{}B'\n{omitted_text}",
            omitted.config.memory_usage_limit.unwrap().0
        );
        let explicit = context.resolve(&explicit_text).unwrap();
        assert!(
            changed_fields(&omitted.config, &explicit.config)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            explicit
                .changed_fields(&omitted.config, &omitted.startup)
                .unwrap(),
            ["memory-usage-limit"]
        );
        let zero = context
            .resolve(&format!("memory-usage-limit = '0B'\n{omitted_text}"))
            .unwrap();
        assert!(
            zero.changed_fields(&omitted.config, &omitted.startup)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn test_logging_compatibility_preserves_startup_precedence() {
        let (context, dir) = fixture();
        for (logging, expected_level, expected_file) in [
            (
                "log-level = 'error'\nlog-file = 'old.log'\n",
                slog::Level::Error,
                "old.log",
            ),
            (
                "log-level = 'error'\nlog-file = 'old.log'\n[log]\nlevel = 'debug'\n[log.file]\nfilename = 'new.log'\n",
                slog::Level::Debug,
                "new.log",
            ),
            (
                "log-level = 'error'\n[log]\nlevel = 'info'\n",
                slog::Level::Error,
                "",
            ),
        ] {
            let text = format!("{logging}{}", file_in(&dir, ""));
            let resolved = context.resolve(&text).unwrap();
            assert_eq!(resolved.config.log.level, expected_level.into());
            assert_eq!(resolved.config.log.file.filename, expected_file);
        }
    }

    #[test]
    fn test_override_diagnostics_match_supplied_names_without_legacy_normalization() {
        let (mut context, dir) = fixture();
        let mut app = clap::App::new("test");
        for name in [
            "log-level",
            "log-file",
            "addr",
            "advertise-addr",
            "status-addr",
            "advertise-status-addr",
            "data-dir",
            "pd-endpoints",
            "labels",
            "capacity",
            "metrics-addr",
            "push-metrics-addr",
        ] {
            app = app.arg(clap::Arg::with_name(name).long(name).takes_value(true));
        }
        let matches = app
            .arg(
                clap::Arg::with_name("push-metrics-interval")
                    .long("push-metrics-interval")
                    .default_value("30"),
            )
            .get_matches_from(vec!["test", "--log-level", "debug"]);
        context.command_line = CommandLineOverrides::from_matches(&matches);
        let text = format!(
            "log-level = 'error'\n{}[server]\npush-metrics-interval = '60s'\n",
            file_in(&dir, "")
        );
        let resolved = context.resolve(&text).unwrap();
        assert_eq!(
            resolved.overrides,
            [
                OverrideDiagnostic {
                    field: "log-level".into(),
                    source: OverrideSource::CommandLine
                },
                OverrideDiagnostic {
                    field: "server.push-metrics-interval".into(),
                    source: OverrideSource::CommandLine
                },
            ]
        );
        let masked = context
            .resolve(&text.replace("'error'", "'warn'").replace("'60s'", "'90s'"))
            .unwrap();
        assert!(
            masked
                .changed_fields(&resolved.config, &resolved.startup)
                .unwrap()
                .is_empty()
        );
        // Current names still identify the effective field.
        let modern = context
            .resolve(&text.replace("log-level = 'error'", "[log]\nlevel = 'error'"))
            .unwrap();
        assert_eq!(
            modern.overrides,
            [
                OverrideDiagnostic {
                    field: "log.level".into(),
                    source: OverrideSource::CommandLine
                },
                resolved.overrides[1].clone(),
            ]
        );
        // Resetting an already-default legacy field produces no diff, so its
        // override diagnostic is absent even though the CLI still takes effect.
        let legacy_default = context.resolve(&text.replace("'error'", "'info'")).unwrap();
        assert_eq!(legacy_default.overrides, [resolved.overrides[1].clone()]);
        assert_eq!(legacy_default.config.log.level, slog::Level::Debug.into());
        let omitted = context.resolve(&file_in(&dir, "")).unwrap();
        assert!(omitted.overrides.is_empty());
        assert_eq!(
            omitted.config.server.push_metrics_interval,
            ReadableDuration::secs(30)
        );
    }

    #[test]
    fn test_resolution_uses_subprocess_environment() {
        let dir = tempfile::tempdir().unwrap();
        let cert = dir.path().join("cert");
        std::fs::write(&cert, "test TLS files are only opened by validation").unwrap();
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "config_reload::tests::test_resolution_environment_child",
                "--nocapture",
            ])
            .env("CSE_RELOAD_ENV_TEST", "1")
            .env_remove("TIKV_DISABLE_LOG_TARGETS")
            .env("CSE_RELOAD_TEST_DIR", dir.path())
            .env("DFS_BACKEND", "s3")
            .env("DFS_S3_ENDPOINT", "memory")
            .env("DFS_S3_BUCKET", "environment-bucket")
            .env("DFS_S3_SECRET_KEY", "environment-secret")
            .env("CSE_MASTER_KEY_CIPHER_TEXT", "environment-cipher")
            .env("CSE_MASTER_KEY_ID", "environment-key")
            .env("CSE_MASTER_KEY_VENDOR", "aws")
            .env("AWS_REGION", "environment-region")
            .env("ALIBABA_CLOUD_REGION_ID", "region")
            .env("CA_PATH", &cert)
            .env("CERT_PATH", &cert)
            .env("KEY_PATH", &cert)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "child failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let diagnostics = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        // Reload retains startup validation and compatibility diagnostics,
        // including invalid action values and log paths, but not credentials.
        assert!(diagnostics.contains(
            "storage.max-ts.action-on-invalid-update is set to an invalid value invalid-action"
        ));
        assert!(
            diagnostics.contains("override log.file.filename with log-file, \"private-log-file\"")
        );
        for secret in [
            "environment-secret",
            "environment-cipher",
            "file-secret",
            "file-cipher",
        ] {
            assert!(!diagnostics.contains(secret));
        }
    }

    #[test]
    fn test_resolution_environment_child() {
        if std::env::var_os("CSE_RELOAD_ENV_TEST").is_none() {
            return;
        }
        tikv_util::logger::init_log(
            tikv_util::logger::text_format(tikv_util::logger::term_writer(), false),
            slog::Level::Trace,
            false,
            false,
            vec![],
            0,
        )
        .unwrap();
        // This isolated process has no concurrent test updating these globals.
        tikv::server::metrics::GRPC_COMPRESSION_TYPE_FOR_MSG.set(123);
        tikv::server::metrics::GRPC_COMPRESSION_TYPE_FOR_RAFT.set(124);
        tikv_util::sys::register_memory_usage_throttling_level(125);
        let dir = PathBuf::from(std::env::var_os("CSE_RELOAD_TEST_DIR").unwrap());
        let text = format!(
            "log-file = 'private-log-file'\n[storage]\ndata-dir = {:?}\n[dfs]\ns3-endpoint = ''\ns3-bucket = ''\ns3-secret-key = 'file-secret'\n[security]\nca-path = 'file-ca'\ncert-path = 'file-cert'\nkey-path = 'file-key'\n[security.master-key]\ncipher-text = 'file-cipher'\nkey-id = 'file-key'\nvendor = 'test'\nregion = 'file-region'\n[rfengine]\nenable-compact-rate-limiter = false\n",
            dir.join("data").display().to_string()
        );
        let file = TikvConfig::from_toml_str(&text, Path::new("mounted.toml"), None).unwrap();
        let context = ReloadContext::new(&file, CommandLineOverrides::default());
        let resolved = context.resolve(&text).unwrap();
        let cert = dir.join("cert").display().to_string();
        assert_eq!(resolved.config.security.ca_path, cert);
        assert_eq!(resolved.config.security.cert_path, cert);
        assert_eq!(resolved.config.security.key_path, cert);
        assert_eq!(resolved.config.dfs.s3_endpoint, "memory");
        assert_ne!(resolved.config.kvengine.ia, IaConfig::disabled());
        assert!(resolved.config.rfengine.enable_compact_rate_limiter);
        for field in [
            "dfs.s3-endpoint",
            "dfs.s3-bucket",
            "dfs.s3-secret-key",
            "security.ca-path",
            "security.cert-path",
            "security.key-path",
            "security.master-key.cipher-text",
            "security.master-key.region",
            "rfengine.enable-compact-rate-limiter",
        ] {
            assert!(resolved.overrides.contains(&OverrideDiagnostic {
                field: field.into(),
                source: OverrideSource::Environment
            }));
        }
        let masked = context
            .resolve(
                &text
                    .replace("file-secret", "another-file-secret")
                    .replace("file-cipher", "another-file-cipher"),
            )
            .unwrap();
        assert!(
            masked
                .changed_fields(&resolved.config, &resolved.startup)
                .unwrap()
                .is_empty()
        );
        // Environment-masked TLS file changes do not change startup behavior.
        for field in ["file-ca", "file-cert", "file-key"] {
            let masked_tls = context
                .resolve(&text.replace(field, "another-file-path"))
                .unwrap();
            assert!(
                masked_tls
                    .changed_fields(&resolved.config, &resolved.startup)
                    .unwrap()
                    .is_empty()
            );
        }
        // Unmasked TLS settings are compared through the effective config.
        let changed_tls = context
            .resolve(&text.replace("[security]\n", "[security]\ncert-allowed-cn = ['client']\n"))
            .unwrap();
        assert_eq!(
            changed_tls
                .changed_fields(&resolved.config, &resolved.startup)
                .unwrap(),
            ["security.cert-allowed-cn"]
        );
        // Numeric startup helpers reuse the fixed process resource readers.
        assert_eq!(
            resolved.config.server.push_metrics_interval,
            TikvConfig::default().server.push_metrics_interval
        );
        assert!(resolved.config.memory_usage_limit.unwrap() > ReadableSize(0));
        assert!(resolved.config.server.grpc_keepalive_time >= ReadableDuration::secs(1));
        assert_eq!(
            context
                .resolve("[storage.max-ts]\naction-on-invalid-update = 'invalid-action'")
                .err(),
            Some(ResolutionError::Validation)
        );
        assert_eq!(
            tikv::server::metrics::GRPC_COMPRESSION_TYPE_FOR_MSG.get(),
            123
        );
        assert_eq!(
            tikv::server::metrics::GRPC_COMPRESSION_TYPE_FOR_RAFT.get(),
            124
        );
        assert_eq!(tikv_util::sys::memory_usage_throttling_level(), 125);
    }
}
