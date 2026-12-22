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

//! File-based config reload: startup-equivalent candidate resolution and one
//! reload attempt of the startup config file. Environment and resource limits
//! are process-immutable.

use std::{collections::BTreeSet, path::PathBuf};

use hyper::{Body, Response, StatusCode, body::HttpBody, header};
use serde::{Deserialize, Serialize};
use tikv::config::{
    ConfigController, ReloadError, TikvConfig, check_critical_config_for_reload,
    reload::{ComparisonError, changed_fields},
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
        // The live-config comparison serializes floats as JSON, which writes
        // nan and inf alike as null, so a switch between them would be missed.
        if has_non_finite_float(&supplied) {
            return Err(ResolutionError::Validation);
        }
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
        // The shared validator omits resource control. Validate the full candidate
        // before manager dry runs classify unsupported changes as restart-only.
        config
            .resource_control
            .validate()
            .map_err(|_| ResolutionError::Validation)?;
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

/// The result of one reload attempt, serialized as the response body with
/// `code` naming the variant. Holds digests and field names only, never config
/// values. The operator contract is in `doc/features/config-hot-reload.md`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "code", rename_all = "snake_case")]
pub enum ReloadOutcome {
    /// Every changed field was applied by its config manager.
    Reloaded {
        applied_sha256: String,
        changed_fields: Vec<String>,
        overridden_fields: Vec<OverrideDiagnostic>,
    },
    /// The file already matches the live config, so `changed_fields` is empty;
    /// it is kept so that both successes have the same fields.
    Unchanged {
        applied_sha256: String,
        changed_fields: Vec<String>,
        overridden_fields: Vec<OverrideDiagnostic>,
    },
    /// The expected digest is not 64 lowercase hexadecimal characters.
    InvalidRequest,
    /// The file cannot be parsed, has unknown fields, or fails validation.
    InvalidConfig,
    /// These changed fields cannot be applied at runtime. Nothing was applied.
    RestartRequired { fields: Vec<String> },
    /// See `ReloadError::RuntimeStateUncertain`. Only a restart recovers.
    RuntimeStateUncertain,
    /// The mount does not have the expected content yet.
    ConfigContentMismatch {
        expected_sha256: String,
        observed_sha256: String,
    },
    /// The startup config file cannot be read.
    ConfigReadFailed,
    /// A manager failed. Changes to other modules may have been applied.
    ApplyFailed,
}

impl ReloadContext {
    /// Reloads the startup config file if its content has `expected_sha256`.
    /// The digest is checked on the same bytes that are then resolved, so a
    /// file replaced in between cannot be applied. The file is never written.
    pub fn reload(&self, controller: &ConfigController, expected_sha256: &str) -> ReloadOutcome {
        if !is_sha256_hex(expected_sha256) {
            return ReloadOutcome::InvalidRequest;
        }
        // Hold the update lock from reading the file to applying it, so a
        // `POST /config` that persists to the same file cannot run in between.
        let updates = controller.lock_updates();
        // An empty path, from a server started without `--config`, fails here.
        let Ok(contents) = std::fs::read(&self.config_path) else {
            return ReloadOutcome::ConfigReadFailed;
        };
        let observed_sha256 = sha256_hex(&contents);
        if observed_sha256 != expected_sha256 {
            return ReloadOutcome::ConfigContentMismatch {
                expected_sha256: expected_sha256.to_owned(),
                observed_sha256,
            };
        }
        let Ok(contents) = std::str::from_utf8(&contents) else {
            return ReloadOutcome::InvalidConfig;
        };
        let resolved = match self.resolve(contents) {
            Ok(resolved) => resolved,
            Err(ResolutionError::NoConfigFile) => return ReloadOutcome::ConfigReadFailed,
            Err(_) => return ReloadOutcome::InvalidConfig,
        };
        // Settings consumed before validation can differ even when their
        // validated values match, so compare them with the startup settings.
        let startup_fields = self.startup.changed_fields(&resolved.startup);
        match updates.reload(&resolved.config, startup_fields) {
            Ok(changed_fields) if changed_fields.is_empty() => ReloadOutcome::Unchanged {
                applied_sha256: observed_sha256,
                changed_fields,
                overridden_fields: resolved.overrides,
            },
            Ok(changed_fields) => ReloadOutcome::Reloaded {
                applied_sha256: observed_sha256,
                changed_fields,
                overridden_fields: resolved.overrides,
            },
            Err(ReloadError::Invalid) => ReloadOutcome::InvalidConfig,
            Err(ReloadError::RestartRequired(fields)) => ReloadOutcome::RestartRequired { fields },
            Err(ReloadError::ApplyFailed) => ReloadOutcome::ApplyFailed,
            Err(ReloadError::RuntimeStateUncertain) => ReloadOutcome::RuntimeStateUncertain,
        }
    }
}

/// Whether `digest` is 64 lowercase hexadecimal characters.
pub fn is_sha256_hex(digest: &str) -> bool {
    digest.len() == 64
        && digest
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// The SHA-256 of `contents` in lowercase hexadecimal, as `expected_sha256`
/// and `applied_sha256` carry it.
pub fn sha256_hex(contents: &[u8]) -> String {
    hex::encode(openssl::sha::sha256(contents))
}

/// The largest `PUT /config/reload` request body; a valid one is under 100
/// bytes.
const MAX_RELOAD_REQUEST_BYTES: usize = 4096;

/// The `PUT /config/reload` request body.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReloadRequest {
    /// SHA-256 of the exact config file bytes, in lowercase hexadecimal.
    pub expected_sha256: String,
}

/// Reads a `ReloadRequest`, or returns `None` for a body that is too large,
/// is not a JSON object, or has missing or unknown fields. The content type is
/// not checked.
pub async fn read_reload_request(mut body: Body) -> hyper::Result<Option<ReloadRequest>> {
    let mut bytes = Vec::new();
    while let Some(chunk) = body.data().await {
        let chunk = chunk?;
        if bytes.len() + chunk.len() > MAX_RELOAD_REQUEST_BYTES {
            return Ok(None);
        }
        bytes.extend_from_slice(&chunk);
    }
    // Serde also accepts a struct as a JSON array of its fields.
    let is_object = bytes.iter().find(|b| !b.is_ascii_whitespace()) == Some(&b'{');
    Ok(is_object
        .then(|| serde_json::from_slice(&bytes).ok())
        .flatten())
}

/// The `PUT /config/reload` response: the serialized outcome with the HTTP
/// status that the operator contract assigns to its code.
pub fn reload_response(outcome: &ReloadOutcome) -> Response<Body> {
    let status = match outcome {
        ReloadOutcome::Reloaded { .. } | ReloadOutcome::Unchanged { .. } => StatusCode::OK,
        ReloadOutcome::InvalidRequest | ReloadOutcome::InvalidConfig => StatusCode::BAD_REQUEST,
        ReloadOutcome::RestartRequired { .. } | ReloadOutcome::RuntimeStateUncertain => {
            StatusCode::CONFLICT
        }
        ReloadOutcome::ConfigContentMismatch { .. } => StatusCode::PRECONDITION_FAILED,
        ReloadOutcome::ConfigReadFailed | ReloadOutcome::ApplyFailed => {
            StatusCode::INTERNAL_SERVER_ERROR
        }
    };
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(serde_json::to_vec(outcome).unwrap()))
        .unwrap()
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

/// Whether a parsed config file supplies a NaN or infinite float anywhere.
pub fn has_non_finite_float(value: &toml::Value) -> bool {
    match value {
        toml::Value::Float(f) => !f.is_finite(),
        toml::Value::Array(values) => values.iter().any(has_non_finite_float),
        toml::Value::Table(table) => table.values().any(has_non_finite_float),
        _ => false,
    }
}

/// Collects the dotted path of every table and value that a parsed config
/// file supplies, including the empty root path.
pub fn supplied_fields(value: &toml::Value, path: &str, fields: &mut BTreeSet<String>) {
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
    use std::{
        path::Path,
        process::Command,
        sync::{Mutex, mpsc},
        time::Duration,
    };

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

    /// Applies every split change, or fails every dispatch.
    struct SplitCfgMgr {
        fail: bool,
    }

    impl online_config::ConfigManager for SplitCfgMgr {
        fn dispatch(&mut self, _: online_config::ConfigChange) -> online_config::Result<()> {
            if self.fail {
                return Err("injected dispatch failure".into());
            }
            Ok(())
        }

        fn dry_run(&self, change: &online_config::ConfigChange) -> online_config::ConfigChange {
            change.clone()
        }
    }

    /// Publishes a startup config file and starts the live config from it, as
    /// startup does.
    fn reload_fixture(fail: bool) -> (ReloadContext, ConfigController, tempfile::TempDir) {
        let (context, dir) = fixture();
        let text = file_in(&dir, "");
        std::fs::write(&context.config_path, &text).unwrap();
        let controller = ConfigController::new(context.resolve(&text).unwrap().config);
        controller.register(tikv::config::Module::Split, Box::new(SplitCfgMgr { fail }));
        (context, controller, dir)
    }

    /// The serde-visible fields and the early startup settings that differ
    /// between `resolved` and `current` with its `startup` settings.
    fn all_changed_fields(
        resolved: &ResolvedConfig,
        current: &TikvConfig,
        startup: &StartupEffectiveSettings,
    ) -> Vec<String> {
        let mut fields = changed_fields(current, &resolved.config).unwrap();
        fields.extend(startup.changed_fields(&resolved.startup));
        fields.sort_unstable();
        fields.dedup();
        fields
    }

    fn sha256(contents: &[u8]) -> String {
        sha256_hex(contents)
    }

    #[test]
    fn test_reload_verifies_the_digest_of_the_bytes_it_resolves() {
        let (context, controller, dir) = reload_fixture(false);
        let text = file_in(&dir, "");
        let digest = sha256(text.as_bytes());
        for invalid in ["", "abc", &digest.to_uppercase(), &format!("{digest}0")] {
            assert_eq!(
                context.reload(&controller, invalid),
                ReloadOutcome::InvalidRequest
            );
        }
        let stale = sha256(b"stale");
        assert_eq!(
            context.reload(&controller, &stale),
            ReloadOutcome::ConfigContentMismatch {
                expected_sha256: stale.clone(),
                observed_sha256: digest.clone(),
            }
        );
        // Comments and whitespace are part of the content.
        std::fs::write(&context.config_path, format!("{text}# comment\n")).unwrap();
        assert!(matches!(
            context.reload(&controller, &digest),
            ReloadOutcome::ConfigContentMismatch { .. }
        ));
        for invalid in [&[0xff][..], b"private-key = ["] {
            std::fs::write(&context.config_path, invalid).unwrap();
            // The digest is compared before the content is parsed.
            assert!(matches!(
                context.reload(&controller, &digest),
                ReloadOutcome::ConfigContentMismatch { .. }
            ));
            assert_eq!(
                context.reload(&controller, &sha256(invalid)),
                ReloadOutcome::InvalidConfig
            );
        }
        std::fs::remove_file(&context.config_path).unwrap();
        assert_eq!(
            context.reload(&controller, &digest),
            ReloadOutcome::ConfigReadFailed
        );
    }

    #[test]
    fn test_reload_applies_runtime_changes_and_then_reports_unchanged() {
        let (context, controller, dir) = reload_fixture(false);
        let text = file_in(&dir, "");
        assert_eq!(
            context.reload(&controller, &sha256(text.as_bytes())),
            ReloadOutcome::Unchanged {
                applied_sha256: sha256(text.as_bytes()),
                changed_fields: vec![],
                overridden_fields: vec![],
            }
        );

        let changed = file_in(&dir, "[split]\nqps-threshold = 12345\n");
        std::fs::write(&context.config_path, &changed).unwrap();
        let digest = sha256(changed.as_bytes());
        assert_eq!(
            context.reload(&controller, &digest),
            ReloadOutcome::Reloaded {
                applied_sha256: digest.clone(),
                changed_fields: vec!["split.qps-threshold".to_owned()],
                overridden_fields: vec![],
            }
        );
        assert_eq!(controller.get_current().split.qps_threshold, 12345);
        // A retry, for example after a lost response, confirms convergence.
        assert!(matches!(
            context.reload(&controller, &digest),
            ReloadOutcome::Unchanged { .. }
        ));
        assert_eq!(
            std::fs::read_to_string(&context.config_path).unwrap(),
            changed
        );
    }

    #[test]
    fn test_reload_rejects_restart_only_changes_without_applying_any() {
        let (context, controller, dir) = reload_fixture(false);
        let current = controller.get_current();
        let changed = file_in(
            &dir,
            "[split]\nqps-threshold = 12345\n[raftstore]\nraft-log-gc-threshold = 12345\n",
        );
        std::fs::write(&context.config_path, &changed).unwrap();
        assert_eq!(
            context.reload(&controller, &sha256(changed.as_bytes())),
            ReloadOutcome::RestartRequired {
                fields: vec!["raftstore.raft-log-gc-threshold".to_owned()],
            }
        );
        assert_eq!(controller.get_current(), current);

        // Settings consumed before validation are listed with the others.
        let limit = current.memory_usage_limit.unwrap().0;
        let changed = format!("memory-usage-limit = '{limit}B'\n{changed}");
        std::fs::write(&context.config_path, &changed).unwrap();
        assert_eq!(
            context.reload(&controller, &sha256(changed.as_bytes())),
            ReloadOutcome::RestartRequired {
                fields: vec![
                    "memory-usage-limit".to_owned(),
                    "raftstore.raft-log-gc-threshold".to_owned(),
                ],
            }
        );
    }

    #[test]
    fn test_reload_rejects_non_finite_floats_without_applying_any() {
        let (context, controller, dir) = reload_fixture(false);
        let current = controller.get_current();
        for value in ["inf", "nan"] {
            let changed = format!(
                "memory-usage-high-water = {value}\n{}",
                file_in(&dir, "[split]\nqps-threshold = 12345\n")
            );
            std::fs::write(&context.config_path, &changed).unwrap();
            assert_eq!(
                context.reload(&controller, &sha256(changed.as_bytes())),
                ReloadOutcome::InvalidConfig,
                "{value}"
            );
            assert_eq!(controller.get_current(), current);
        }
    }

    #[test]
    fn test_reload_reports_apply_failure_and_then_uncertain_state() {
        let (context, controller, dir) = reload_fixture(true);
        let changed = file_in(&dir, "[split]\nqps-threshold = 12345\n");
        std::fs::write(&context.config_path, &changed).unwrap();
        let digest = sha256(changed.as_bytes());
        assert_eq!(
            context.reload(&controller, &digest),
            ReloadOutcome::ApplyFailed
        );
        assert_eq!(
            context.reload(&controller, &digest),
            ReloadOutcome::RuntimeStateUncertain
        );
    }

    /// Blocks its first dispatch until `release` is dropped, after reporting
    /// on `entered` that it holds the update lock.
    struct BlockingSplitCfgMgr {
        entered: mpsc::Sender<()>,
        release: Mutex<mpsc::Receiver<()>>,
    }

    impl online_config::ConfigManager for BlockingSplitCfgMgr {
        fn dispatch(&mut self, _: online_config::ConfigChange) -> online_config::Result<()> {
            let _ = self.entered.send(());
            // Returns at once after the sender is dropped.
            let _ = self.release.lock().unwrap().recv();
            Ok(())
        }

        fn dry_run(&self, change: &online_config::ConfigChange) -> online_config::ConfigChange {
            change.clone()
        }
    }

    #[test]
    fn test_reload_reads_the_file_after_a_concurrent_persisting_update() {
        let (context, controller, dir) = reload_fixture(false);
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        controller.register(
            tikv::config::Module::Split,
            Box::new(BlockingSplitCfgMgr {
                entered: entered_tx,
                release: Mutex::new(release_rx),
            }),
        );
        let old_digest = sha256(file_in(&dir, "").as_bytes());

        let (update, reload) = std::thread::scope(|s| {
            // A persisting `POST /config` holds the update lock in dispatch.
            let update = s.spawn(|| {
                controller
                    .update_config("split.qps-threshold", "12345")
                    .map_err(|e| e.to_string())
            });
            entered_rx.recv().unwrap();
            // A reload of the file as it was before the update starts meanwhile.
            let reload = s.spawn(|| context.reload(&controller, &old_digest));
            // Only widens the window in which a reload that reads the file
            // before taking the lock would see the old bytes.
            std::thread::sleep(Duration::from_millis(100));
            drop(release_tx);
            (update.join().unwrap(), reload.join().unwrap())
        });

        // The reload sees the file the update wrote, and does not revert it.
        update.unwrap();
        let written = std::fs::read(&context.config_path).unwrap();
        assert_eq!(
            reload,
            ReloadOutcome::ConfigContentMismatch {
                expected_sha256: old_digest,
                observed_sha256: sha256(&written),
            }
        );
        assert!(
            String::from_utf8(written)
                .unwrap()
                .contains("qps-threshold = 12345")
        );
        assert_eq!(controller.get_current().split.qps_threshold, 12345);
    }

    #[test]
    fn test_reload_outcome_is_serialized_with_its_code() {
        let outcome = ReloadOutcome::Reloaded {
            applied_sha256: "digest".to_owned(),
            changed_fields: vec!["log.level".to_owned()],
            overridden_fields: vec![OverrideDiagnostic {
                field: "log.file.filename".to_owned(),
                source: OverrideSource::CommandLine,
            }],
        };
        assert_eq!(
            serde_json::to_value(outcome).unwrap(),
            serde_json::json!({
                "code": "reloaded",
                "applied_sha256": "digest",
                "changed_fields": ["log.level"],
                "overridden_fields": [{"field": "log.file.filename", "source": "command_line"}],
            })
        );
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
        assert!(all_changed_fields(&resolved, &cold, &context.startup).is_empty());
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
            all_changed_fields(&explicit, &omitted.config, &omitted.startup),
            ["memory-usage-limit"]
        );
        let zero = context
            .resolve(&format!("memory-usage-limit = '0B'\n{omitted_text}"))
            .unwrap();
        assert!(all_changed_fields(&zero, &omitted.config, &omitted.startup).is_empty());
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
        assert!(all_changed_fields(&masked, &resolved.config, &resolved.startup).is_empty());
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
            .env("KVENGINE_EXTRA_DIRS", " /disk2, /disk1 ")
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
            "log-file = 'private-log-file'\n[storage]\ndata-dir = {:?}\n[dfs]\ns3-endpoint = ''\ns3-bucket = ''\ns3-secret-key = 'file-secret'\n[security]\nca-path = 'file-ca'\ncert-path = 'file-cert'\nkey-path = 'file-key'\n[security.master-key]\ncipher-text = 'file-cipher'\nkey-id = 'file-key'\nvendor = 'test'\nregion = 'file-region'\n[rfengine]\nenable-compact-rate-limiter = false\n[kvengine]\nextra-dirs = ['file-dir']\n",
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
        assert_eq!(resolved.config.kvengine.extra_dirs, ["/disk2", "/disk1"]);
        assert_ne!(resolved.config.kvengine.ia, IaConfig::disabled());
        assert!(resolved.config.rfengine.enable_compact_rate_limiter);
        for field in [
            "dfs.s3-endpoint",
            "kvengine.extra-dirs",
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
        assert!(all_changed_fields(&masked, &resolved.config, &resolved.startup).is_empty());
        // Environment-masked TLS file changes do not change startup behavior.
        for field in ["file-ca", "file-cert", "file-key"] {
            let masked_tls = context
                .resolve(&text.replace(field, "another-file-path"))
                .unwrap();
            assert!(
                all_changed_fields(&masked_tls, &resolved.config, &resolved.startup).is_empty()
            );
        }
        // Unmasked TLS settings are compared through the effective config.
        let changed_tls = context
            .resolve(&text.replace("[security]\n", "[security]\ncert-allowed-cn = ['client']\n"))
            .unwrap();
        assert_eq!(
            all_changed_fields(&changed_tls, &resolved.config, &resolved.startup),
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

        // Reading last_tikv.toml must not reapply today's environment.
        let mut previous = resolved.config.clone();
        previous.kvengine.extra_dirs.reverse();
        tikv::config::persist_config(&previous).unwrap();
        assert_eq!(
            context.resolve(&text).err(),
            Some(ResolutionError::CriticalConfig)
        );
    }
}
