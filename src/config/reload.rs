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

//! Serde-visible configuration comparison, independent of the partial online
//! diff. Serde controls field visibility and precision; omitted fields are
//! ignored even if they affect runtime behavior. No configuration values are
//! reset or restored. Callers must resolve compatibility aliases and validate
//! candidates separately. Values (including secrets) stay private; only
//! serialized field names escape.

use std::collections::BTreeSet;

use online_config::{ConfigChange, ConfigValue, OnlineConfig};
use serde_json::Value;

use super::{ConfigController, TikvConfig};

/// An internal serialization failure. Never include config values or serializer
/// diagnostics when reporting this error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ComparisonError;

/// Candidate produced under the controller writer guard. The resolver owns
/// parsing and startup normalization; `restart_required` covers early consumers
/// not represented by the final config. Metadata stays with this attempt.
pub struct ReloadCandidate<T> {
    pub config: TikvConfig,
    pub restart_required: Vec<String>,
    pub metadata: T,
}

/// Confirmed runtime application (an empty field list means unchanged).
#[derive(Debug)]
pub struct ReloadOutcome<T> {
    pub changed_fields: Vec<String>,
    pub metadata: T,
}

/// Safe controller failures. Resolver errors remain typed so the HTTP adapter
/// can distinguish read/protocol errors without exposing boxed diagnostics.
#[derive(Debug, PartialEq, Eq)]
pub enum ReloadError<E> {
    Resolve(E),
    InvalidConfig,
    Comparison,
    RestartRequired(Vec<String>),
    RuntimeStateUncertain,
    ApplyFailed,
}

impl ConfigController {
    /// Resolves and applies one non-persisting reload attempt. The writer guard
    /// is acquired before reading current state and covers the resolver, which
    /// must include the file read and content verification.
    ///
    /// Callbacks may read the controller but must not invoke mutation methods.
    /// A running attempt is not cancelled by dropping its HTTP response.
    pub fn reload<T, E>(
        &self,
        resolve: impl FnOnce(&TikvConfig) -> Result<ReloadCandidate<T>, E>,
    ) -> Result<ReloadOutcome<T>, ReloadError<E>> {
        let _guard = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        let current = self.get_current();
        let mut candidate = resolve(&current).map_err(ReloadError::Resolve)?;
        candidate.config.adjust_cpu_limited_worker_counts();
        candidate
            .config
            .validate()
            .map_err(|_| ReloadError::InvalidConfig)?;
        if self.runtime_state_uncertain() {
            return Err(ReloadError::RuntimeStateUncertain);
        }

        let fields =
            changed_fields(&current, &candidate.config).map_err(|_| ReloadError::Comparison)?;
        let mut restart: BTreeSet<_> = candidate.restart_required.into_iter().collect();
        let diff = current.diff(&candidate.config);
        let mut online_only = current.clone();
        online_only
            .update(diff.clone())
            .map_err(|_| ReloadError::Comparison)?;
        restart.extend(
            changed_fields(&online_only, &candidate.config).map_err(|_| ReloadError::Comparison)?,
        );

        // Inspect every manager before invoking any dispatch. Derive diagnostic
        // paths through serialization, not from manager or request strings.
        let mut unsupported = ConfigChange::new();
        for (name, value) in &diff {
            let rejected = match value {
                ConfigValue::Module(change) => match self.manager(name) {
                    Some(manager) => manager
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .precheck_reload(change)
                        .map_err(|_| ReloadError::InvalidConfig)?,
                    None => change.clone(),
                },
                _ => {
                    unsupported.insert(name.clone(), value.clone());
                    continue;
                }
            };
            if !rejected.is_empty() {
                unsupported.insert(name.clone(), ConfigValue::Module(rejected));
            }
        }
        let mut rejected_config = current.clone();
        rejected_config
            .update(unsupported.clone())
            .map_err(|_| ReloadError::Comparison)?;
        let rejected_fields =
            changed_fields(&current, &rejected_config).map_err(|_| ReloadError::Comparison)?;
        // Fail closed if unsupported online changes have no serializable path.
        if !unsupported.is_empty() && rejected_fields.is_empty() {
            return Err(ReloadError::Comparison);
        }
        restart.extend(rejected_fields);
        if !restart.is_empty() {
            return Err(ReloadError::RestartRequired(restart.into_iter().collect()));
        }
        if !fields.is_empty() {
            self.dispatch_changes(diff)
                .map_err(|_| ReloadError::ApplyFailed)?;
        }
        Ok(ReloadOutcome {
            changed_fields: fields,
            metadata: candidate.metadata,
        })
    }
}

#[cfg(test)]
mod application_tests;

/// Compares the serialized representation of resolved settings.
///
/// Serde is the source of truth for field visibility and precision, including
/// restart-only and secret fields. Fields omitted by serde are not compared,
/// even alongside visible edits. This neither mutates inputs nor checks for
/// serialization loss; callers must resolve aliases and validate candidates.
/// Paths retain their serialized names without legacy-name normalization.
pub fn changed_fields(
    current: &TikvConfig,
    candidate: &TikvConfig,
) -> Result<Vec<String>, ComparisonError> {
    let old = comparison_value(current)?;
    let new = comparison_value(candidate)?;
    let mut fields = BTreeSet::new();
    compare_values(&old, &new, "", &mut fields);
    Ok(fields.into_iter().collect())
}

fn comparison_value(config: &TikvConfig) -> Result<Value, ComparisonError> {
    // Do not use get_encoder(), Debug, or redacted_for_logging() here.
    serde_json::to_value(config).map_err(|_| ComparisonError)
}

/// Whether an object-valued setting must be compared as a whole to avoid
/// exposing caller-controlled map keys.
fn is_atomic_setting(path: &str) -> bool {
    matches!(
        path,
        "server.labels" | "security.master-key.encryption-context"
    )
}

fn compare_values(old: &Value, new: &Value, path: &str, fields: &mut BTreeSet<String>) {
    if old == new {
        return;
    }
    if !is_atomic_setting(path) {
        if let (Value::Object(old), Value::Object(new)) = (old, new) {
            for key in old.keys().chain(new.keys()).collect::<BTreeSet<_>>() {
                let child = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                compare_values(
                    old.get(key).unwrap_or(&Value::Null),
                    new.get(key).unwrap_or(&Value::Null),
                    &child,
                    fields,
                );
            }
            return;
        }
    }
    // Lists (including lists of structs) and optional values are atomic too.
    fields.insert(path.to_owned());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_only_explicit_map_settings_are_atomic() {
        assert!(is_atomic_setting("server.labels"));
        assert!(is_atomic_setting("security.master-key.encryption-context"));
        for path in [
            "",
            "server",
            "security.master-key",
            "log.file",
            "server.labels-extra",
            "server.labels.entry",
            "security.master-key.encryption-context.entry",
        ] {
            assert!(
                !is_atomic_setting(path),
                "unexpected atomic setting: {}",
                path
            );
        }
    }

    #[test]
    fn test_serde_omitted_fields_are_ignored_without_mutating_inputs() {
        use tikv_util::config::ReadableDuration;

        let old = TikvConfig::default();
        let mut new = old.clone();
        // Cover skip_serializing and skip, including fields with runtime effects.
        new.enable_io_snoop = !old.enable_io_snoop;
        new.server.raft_client_max_backoff = ReadableDuration::secs(73);
        new.server.end_point_concurrency = Some(73);
        new.security.override_ssl_target = "private-target".into();
        new.rfengine.cli_mode = true;
        new.rocksdb.defaultcf.titan.sample_ratio = Some(0.73);
        let original = new.clone();
        assert!(changed_fields(&old, &new).unwrap().is_empty());
        assert!(changed_fields(&new, &old).unwrap().is_empty());
        assert!(changed_fields(&new, &new).unwrap().is_empty());
        assert_eq!(new, original);
        assert_eq!(old, TikvConfig::default());

        // Omitted fields remain ignored alongside a visible edit.
        new.log.level = slog::Level::Debug.into();
        let original = new.clone();
        assert_eq!(changed_fields(&old, &new).unwrap(), ["log.level"]);
        assert_eq!(new, original);
    }

    #[test]
    fn test_comparison_does_not_bypass_titan_validation() {
        let old = TikvConfig::default();
        let mut new = old.clone();
        for titan in [
            &mut new.rocksdb.defaultcf.titan,
            &mut new.rocksdb.writecf.titan,
            &mut new.rocksdb.lockcf.titan,
            &mut new.rocksdb.raftcf.titan,
            &mut new.raftdb.defaultcf.titan,
        ] {
            titan.gc_merge_rewrite = true;
        }
        assert!(changed_fields(&old, &new).unwrap().is_empty());
        for titan in [
            &new.rocksdb.defaultcf.titan,
            &new.rocksdb.writecf.titan,
            &new.rocksdb.lockcf.titan,
            &new.rocksdb.raftcf.titan,
            &new.raftdb.defaultcf.titan,
        ] {
            titan.validate().unwrap_err();
        }
    }

    #[test]
    fn test_active_titan_fields_are_still_reported() {
        use tikv_util::config::ReadableSize;

        let old = TikvConfig::default();
        let mut new = old.clone();
        new.rocksdb.defaultcf.titan.min_blob_size = ReadableSize::kb(73);
        new.raftdb.defaultcf.titan.level_merge = true;
        assert_eq!(
            changed_fields(&old, &new).unwrap(),
            [
                "raftdb.defaultcf.titan.level-merge",
                "rocksdb.defaultcf.titan.min-blob-size",
            ]
        );
    }

    #[test]
    fn test_nested_optional_and_flattened_serde_names() {
        let old = TikvConfig::default();
        let mut new = old.clone();
        new.raft_store.apply_batch_system.pool_size += 1;
        new.kvengine.txn_file_worker_pool_size = Some(2);
        new.log.file.max_size += 1;
        assert_eq!(
            changed_fields(&old, &new).unwrap(),
            [
                "kvengine.txn-file-worker-pool-size",
                "log.file.max-size",
                "raftstore.apply-pool-size",
            ]
        );
    }

    #[test]
    fn test_legacy_serde_alias_reports_only_the_canonical_field() {
        let current = TikvConfig::default();
        let candidate = TikvConfig::from_toml_str(
            "[raftstore]\nskip-store-size-metrics-threshold = '73MB'",
            std::path::Path::new("config.toml"),
            None,
        )
        .unwrap();
        assert_eq!(
            changed_fields(&current, &candidate).unwrap(),
            ["raftstore.skip-storage-size-metrics-threshold"]
        );
    }

    #[test]
    fn test_consumed_legacy_alias_reports_serde_visible_destination() {
        use tikv_util::config::ReadableSize;

        let mut current = TikvConfig::default();
        let mut candidate = current.clone();
        candidate.raft_store.region_max_size = ReadableSize::mb(73);
        current.compatible_adjust();
        candidate.compatible_adjust();
        assert_eq!(
            changed_fields(&current, &candidate).unwrap(),
            ["coprocessor.region-max-size"]
        );
    }

    #[test]
    fn test_mixed_online_and_restart_only_changes_are_both_reported() {
        use online_config::OnlineConfig;

        let current = TikvConfig::default();
        let mut candidate = current.clone();
        candidate.log.level = slog::Level::Debug.into();
        candidate.security.master_key.cipher_text = "restart-only-secret".into();
        let mut online_only = current.clone();
        online_only.update(current.diff(&candidate)).unwrap();
        assert_eq!(
            changed_fields(&current, &candidate).unwrap(),
            ["log.level", "security.master-key.cipher-text"]
        );
        assert_eq!(
            changed_fields(&online_only, &candidate).unwrap(),
            ["security.master-key.cipher-text"]
        );
    }

    #[test]
    fn test_serde_visible_restart_only_and_secret_fields_are_reported() {
        let old = TikvConfig::default();
        let mut new = old.clone();
        new.log.level = slog::Level::Debug.into();
        new.dfs.s3_secret_key = "secret must never appear in paths".into();
        new.backup_stream.num_threads += 1;
        assert_eq!(
            changed_fields(&old, &new).unwrap(),
            ["dfs.s3-secret-key", "log-backup.num-threads", "log.level"]
        );
    }

    #[test]
    fn test_collection_paths_do_not_expose_entries() {
        let old = TikvConfig::default();
        let mut new = old.clone();
        new.server
            .labels
            .insert("private-label".into(), "value".into());
        new.security
            .master_key
            .encryption_context
            .insert("private-context".into(), "secret".into());
        new.security.cert_allowed_cn.insert("private-cn".into());
        new.pd.endpoints.reverse();
        assert_eq!(
            changed_fields(&old, &new).unwrap(),
            [
                "security.cert-allowed-cn",
                "security.master-key.encryption-context",
                "server.labels",
            ]
        );
        let mut same = new.clone();
        // Equal sets may have different capacities and insertion orders.
        same.security.cert_allowed_cn =
            collections::HashSet::with_capacity_and_hasher(64, Default::default());
        same.security
            .cert_allowed_cn
            .extend(["another-cn".into(), "private-cn".into()]);
        new.security.cert_allowed_cn.insert("another-cn".into());
        assert!(changed_fields(&new, &same).unwrap().is_empty());
        same.pd.endpoints = vec!["a".into(), "b".into()];
        new.pd.endpoints = vec!["b".into(), "a".into()];
        assert_eq!(changed_fields(&new, &same).unwrap(), ["pd.endpoints"]);
    }

    #[test]
    fn test_serde_omitted_process_bookkeeping_is_ignored() {
        let old = TikvConfig::default();
        let mut new = old.clone();
        new.cfg_path = "different".into();
        new.server.cluster_id = 42;
        assert!(changed_fields(&old, &new).unwrap().is_empty());
    }

    #[test]
    fn test_comparison_uses_serialized_duration_precision() {
        let current = TikvConfig::default();
        let mut candidate = current.clone();
        // ReadableDuration serialization is only microsecond-precise. A
        // programmatic sub-microsecond edit is outside the comparison contract.
        candidate.server.grpc_keepalive_time.0 += std::time::Duration::from_nanos(1);
        assert!(changed_fields(&current, &candidate).unwrap().is_empty());
        candidate.log.level = slog::Level::Debug.into();
        assert_eq!(changed_fields(&current, &candidate).unwrap(), ["log.level"]);
    }

    #[test]
    fn test_comparison_uses_serde_json_representation_of_non_finite_values() {
        let current = TikvConfig::default();
        let mut candidate = current.clone();
        candidate.memory_usage_high_water = f64::NAN;
        assert_eq!(
            changed_fields(&current, &candidate).unwrap(),
            ["memory-usage-high-water"]
        );
        assert!(changed_fields(&candidate, &candidate).unwrap().is_empty());
        let mut same = candidate.clone();
        same.memory_usage_high_water = f64::INFINITY;
        // serde_json represents both non-finite values as null, not an error.
        assert!(changed_fields(&candidate, &same).unwrap().is_empty());
        same.log.level = slog::Level::Debug.into();
        assert_eq!(changed_fields(&candidate, &same).unwrap(), ["log.level"]);
    }
}
