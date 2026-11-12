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
use tikv::config::{TikvConfig, check_critical_config_for_reload};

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
pub fn adjust_dfs_config(config: &mut TikvConfig) {
    if config.dfs.zstd_compression_level.is_empty() {
        config.dfs.zstd_compression_level = ZSTD_COMPRESSION_LEVEL_FOR_LOCAL.to_owned();
    }
    if uses_builtin_dfs(config) {
        config.kvengine.ia = IaConfig::disabled();
    }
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

    /// Reports only originating canonical fields, never captured values.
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
}

/// Fully validated candidate, including early startup behavior.
pub struct ResolvedConfig {
    pub config: TikvConfig,
    pub startup: StartupEffectiveSettings,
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
        self.command_line.apply(&mut config);
        config.logger_compatible_adjust_for_reload();
        let startup = StartupEffectiveSettings::new(&config, &config.security);
        apply_environment_overrides(&mut config);
        adjust_dfs_config(&mut config);
        normalize_and_validate_config(&mut config).map_err(|_| ResolutionError::Validation)?;
        check_critical_config_for_reload(&config).map_err(|_| ResolutionError::CriticalConfig)?;
        Ok(ResolvedConfig { config, startup })
    }
}

#[cfg(test)]
mod tests {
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
        cold.validate_for_reload().unwrap();
        assert!(resolved.config == cold);
        assert!(resolved.startup.changed_fields(&context.startup).is_empty());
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
    fn test_dfs_dependency_uses_effective_backend_before_disabling_ia() {
        let mut config = TikvConfig::default();
        assert!(uses_builtin_dfs(&config));
        adjust_dfs_config(&mut config);
        assert_eq!(config.kvengine.ia, IaConfig::disabled());
        assert_eq!(config.dfs.zstd_compression_level, "3");
        for backend in ["azure", "AZURE"] {
            let mut config = TikvConfig::default();
            config.dfs.backend = backend.into();
            let ia = config.kvengine.ia.clone();
            assert!(!uses_builtin_dfs(&config));
            adjust_dfs_config(&mut config);
            assert_eq!(config.kvengine.ia, ia);
        }
        config.dfs.s3_endpoint = "memory".into();
        assert!(!uses_builtin_dfs(&config));
    }
}
