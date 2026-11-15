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

use kvengine::ia::util::IaConfig;
use security::SecurityConfig;
use serde::Serialize;
use tikv::config::{
    TikvConfig, check_critical_config_for_reload,
    reload::{ComparisonError, changed_fields},
};

use crate::setup::{
    CommandLineOverrides, configured_memory_usage_throttling_level, normalize_and_validate_config,
};

const ZSTD_COMPRESSION_LEVEL_FOR_LOCAL: &str = "3";

/// Applies the existing readers; no environment values are retained separately.
pub fn apply_environment_overrides(config: &mut TikvConfig) {
    config.dfs.override_from_env();
    config.security.override_from_env();
}

/// Whether startup constructs builtin DFS, after environment overrides.
pub fn uses_builtin_dfs(config: &TikvConfig) -> bool {
    !config.dfs.backend.eq_ignore_ascii_case("azure")
        && config.dfs.s3_bucket.is_empty()
        && config.dfs.s3_endpoint.is_empty()
}

/// Applies only DFS-dependent calculations, without constructing a DFS client.
/// Returns whether builtin DFS is selected.
pub fn adjust_dfs_config(config: &mut TikvConfig) -> bool {
    if config.dfs.zstd_compression_level.is_empty() {
        config.dfs.zstd_compression_level = ZSTD_COMPRESSION_LEVEL_FOR_LOCAL.to_owned();
    }
    let builtin = uses_builtin_dfs(config);
    if builtin {
        config.kvengine.ia = IaConfig::disabled();
    }
    builtin
}

/// Settings consumed before later overrides or default materialization.
/// These are effective settings, not environment/resource snapshots.
#[derive(Clone)]
pub struct StartupEffectiveSettings {
    tls: EarlyTlsSettings,
    memory_throttling_level: u64,
}

#[derive(Clone)]
struct EarlyTlsSettings {
    ca_path: String,
    cert_path: String,
    key_path: String,
    override_ssl_target: String,
    cert_allowed_cn: BTreeSet<String>,
}

impl StartupEffectiveSettings {
    /// Captures TLS from the actual security manager and the configured (not
    /// validated) memory limit. Only TLS-consumed fields participate below.
    pub fn new(config: &TikvConfig, early_security: &SecurityConfig) -> Self {
        Self {
            tls: EarlyTlsSettings {
                ca_path: early_security.ca_path.clone(),
                cert_path: early_security.cert_path.clone(),
                key_path: early_security.key_path.clone(),
                override_ssl_target: early_security.override_ssl_target.clone(),
                cert_allowed_cn: early_security.cert_allowed_cn.iter().cloned().collect(),
            },
            memory_throttling_level: configured_memory_usage_throttling_level(
                config.memory_usage_limit,
            ),
        }
    }

    /// Reports only originating field names, never captured values.
    pub fn changed_fields(&self, candidate: &Self) -> Vec<String> {
        let mut fields = Vec::new();
        macro_rules! tls {
            ($($field:ident),* $(,)?) => {
                $(if self.tls.$field != candidate.tls.$field {
                    fields.push(format!("security.{}", stringify!($field).replace('_', "-")));
                })*
            };
        }
        tls!(
            ca_path,
            cert_path,
            key_path,
            override_ssl_target,
            cert_allowed_cn
        );
        if self.memory_throttling_level != candidate.memory_throttling_level {
            fields.push("memory-usage-limit".to_owned());
        }
        fields.sort();
        fields
    }
}

/// Immutable startup inputs and early-consumer evidence retained for reload.
#[derive(Clone)]
pub struct ReloadContext {
    pub config_path: PathBuf,
    command_line: CommandLineOverrides,
    pub startup: StartupEffectiveSettings,
}

/// Safe failure categories; parser/validator error text is deliberately
/// dropped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResolutionError {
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
    /// Must run before startup validation fills defaults. The configured path
    /// remains the mount path (not a canonicalized ConfigMap projection).
    pub fn new(
        config: &TikvConfig,
        early_security: &SecurityConfig,
        command_line: CommandLineOverrides,
    ) -> Self {
        Self {
            config_path: PathBuf::from(&config.cfg_path),
            command_line,
            startup: StartupEffectiveSettings::new(config, early_security),
        }
    }

    /// Parses from defaults and replays calculations only. Never invokes server
    /// preparation, initialization, global registration, persistence, or
    /// fatal!.
    pub fn resolve(&self, contents: &str) -> Result<ResolvedConfig, ResolutionError> {
        let mut unknown = Vec::new();
        let mut config = TikvConfig::from_toml_str(contents, &self.config_path, Some(&mut unknown))
            .map_err(|_| ResolutionError::Parse)?;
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
        let startup = StartupEffectiveSettings::new(&config, &config.security);

        let before = config.clone();
        apply_environment_overrides(&mut config);
        override_stages.push((before, config.clone(), OverrideSource::Environment));
        adjust_dfs_config(&mut config);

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
        // Startup falls back to last_tikv.toml only after validation. Retain the
        // original mount path when one was explicitly configured.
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

    use tikv_util::config::{ReadableDuration, ReadableSize};

    use super::*;

    fn fixture() -> (ReloadContext, tempfile::TempDir) {
        let (mut config, dir) = TikvConfig::with_tmp().unwrap();
        config.cfg_path = dir.path().join("published.toml").display().to_string();
        let context =
            ReloadContext::new(&config, &config.security, CommandLineOverrides::default());
        (context, dir)
    }

    fn file_in(dir: &tempfile::TempDir, fields: &str) -> String {
        format!(
            "[storage]\ndata-dir = {:?}\n{fields}",
            dir.path().join("data").display().to_string()
        )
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
        apply_environment_overrides(&mut cold);
        adjust_dfs_config(&mut cold);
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
    fn test_dfs_dependency_uses_effective_backend_before_disabling_ia() {
        let mut config = TikvConfig::default();
        assert!(uses_builtin_dfs(&config));
        assert!(adjust_dfs_config(&mut config));
        assert_eq!(config.kvengine.ia, IaConfig::disabled());
        assert_eq!(config.dfs.zstd_compression_level, "3");
        for backend in ["azure", "AZURE"] {
            let mut config = TikvConfig::default();
            config.dfs.backend = backend.into();
            let ia = config.kvengine.ia.clone();
            assert!(!uses_builtin_dfs(&config));
            assert!(!adjust_dfs_config(&mut config));
            assert_eq!(config.kvengine.ia, ia);
        }
        config.dfs.s3_endpoint = "memory".into();
        assert!(!uses_builtin_dfs(&config));
        assert!(!adjust_dfs_config(&mut config));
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
        let context = ReloadContext::new(&file, &file.security, CommandLineOverrides::default());
        let resolved = context.resolve(&text).unwrap();
        assert_eq!(resolved.config.dfs.s3_endpoint, "memory");
        assert_ne!(resolved.config.kvengine.ia, IaConfig::disabled());
        assert!(resolved.config.rfengine.enable_compact_rate_limiter);
        for field in [
            "dfs.s3-endpoint",
            "dfs.s3-bucket",
            "dfs.s3-secret-key",
            "security.ca-path",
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
        // TLS retains its file settings before the same environment masks them.
        let early_tls = context
            .resolve(&text.replace("file-ca", "different-file-ca"))
            .unwrap();
        assert!(
            changed_fields(&resolved.config, &early_tls.config)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            early_tls
                .changed_fields(&resolved.config, &resolved.startup)
                .unwrap(),
            ["security.ca-path"]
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
