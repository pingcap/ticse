// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    convert::TryFrom,
    net::{IpAddr, SocketAddr},
};

use tikv_util::config::{ReadableDuration, ReadableSize};
use txn_types::Key;

use super::{
    error::{Error, Result},
    types::{ConfigurationError, FIXTURE_KEY_PREFIX},
};
use crate::storage::config::LocalTransactionConfig;

pub(crate) const DEFAULT_MAX_CONNECTIONS: usize = 16;
pub(crate) const TPCC_WORKLOAD_THREADS: usize = 16;
pub(crate) const SYSBENCH_WORKLOAD_THREADS: usize = 32;
// Go's database/sql pool may open one connection beyond the 16 pinned worker
// connections and 16 concurrent SQLSink connections.
pub(crate) const TPCC_MAX_CONNECTIONS: usize = 2 * TPCC_WORKLOAD_THREADS + 1;
pub(crate) const MAX_RUNTIME_WORKERS: usize = 8;
pub(crate) const MAX_PREPARED_STATEMENTS: usize = 256;
pub(crate) const MAX_SQL_BYTES: u64 = 2 * 1024 * 1024;
pub(crate) const MAX_PARAMETERS: usize = 64;
pub(crate) const TPCC_MAX_PREPARED_STATEMENTS: usize = 128;
pub(crate) const SYSBENCH_MAX_PREPARED_STATEMENTS: usize = 512;
pub(crate) const TPCC_MAX_PARAMETERS: usize = 135;
pub(crate) const MAX_PARAMETER_BYTES: u64 = 1024 * 1024;
pub(crate) const MAX_KEY_BYTES: u64 = 4 * 1024;
pub(crate) const MAX_VALUE_BYTES: u64 = 1024 * 1024;

pub(crate) const MAX_TPCC_INSERT_ROWS: usize = 1024;
const MAX_TPCC_CATALOG_RECORDS: usize = 128;
const MAX_TPCC_CATALOG_BYTES: u64 = 1024 * 1024;
const TPCC_DDL_WORKERS: usize = 1;
const MAX_TPCC_DDL_QUEUE_CAPACITY: usize = TPCC_WORKLOAD_THREADS;
const MAX_TPCC_STAGED_OPERATIONS: usize = 1;
pub(crate) const MAX_CATALOG_SCAN_PAGE_KEYS: usize = 4096;
const MAX_TPCC_SCAN_PAGE_BYTES: u64 = 16 * 1024 * 1024;
const MAX_TPCC_CHECK_WORKSPACE_BYTES: u64 = 4 * 1024 * 1024;
const MAX_TPCC_AGGREGATE_CHECK_WORKSPACE_BYTES: u64 =
    TPCC_MAX_CONNECTIONS as u64 * MAX_TPCC_CHECK_WORKSPACE_BYTES;
const MAX_TPCC_RETAINED_MEMORY_BYTES: u64 = 768 * 1024 * 1024;
pub(crate) const REQUIRED_TPCC_MUTATIONS: usize = 4096;
pub(crate) const REQUIRED_TPCC_MUTATION_BYTES: u64 = 16 * 1024 * 1024;
pub(crate) const REQUIRED_TPCC_KEY_BYTES: u64 = 8 * 1024;
pub(crate) const REQUIRED_TPCC_VALUE_BYTES: u64 = 4 * 1024 * 1024;
const SYSBENCH_DDL_QUEUE_CAPACITY: usize = SYSBENCH_WORKLOAD_THREADS;

/// Restart-only switch for the fixed 32-table Sysbench profile.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct SysbenchConfig {
    /// Enables the fixed Sysbench catalog and local execution inventory.
    pub enabled: bool,
}

impl SysbenchConfig {
    fn validate(&self, parent: &Config) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        if !parent.enabled {
            return Err(Error::InvalidConfiguration {
                reason: ConfigurationError::SysbenchRequiresEmbeddedSql,
            });
        }
        if parent.max_connections != TPCC_MAX_CONNECTIONS {
            return Err(invalid_limit("sysbench.requires-max-connections-33"));
        }
        if parent.max_prepared_statements != SYSBENCH_MAX_PREPARED_STATEMENTS {
            return Err(invalid_limit(
                "sysbench.requires-max-prepared-statements-512",
            ));
        }
        if parent.max_sql_bytes.0 != MAX_SQL_BYTES {
            return Err(invalid_limit("sysbench.requires-max-sql-bytes-2mib"));
        }
        if parent.max_parameters != MAX_PARAMETERS {
            return Err(invalid_limit("sysbench.requires-max-parameters-64"));
        }
        if parent.max_parameter_bytes.0 != MAX_PARAMETER_BYTES {
            return Err(invalid_limit("sysbench.requires-max-parameter-bytes-1mib"));
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(crate) struct CatalogRuntimeLimits {
    pub(crate) ddl_queue_capacity: usize,
    pub(crate) ddl_phase_timeout: ReadableDuration,
    pub(crate) recovery_timeout: ReadableDuration,
}

/// Restart-only resource and deadline bounds for the frozen TPCC catalog path.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct TpccConfig {
    /// Enables the U6 catalog path for the configured new Table Group.
    pub enabled: bool,
    /// Maximum literal rows accepted by one frozen TPCC INSERT.
    pub max_insert_rows: usize,
    /// Maximum records decoded from the durable catalog prefix.
    pub max_catalog_records: usize,
    /// Maximum aggregate encoded bytes decoded for one catalog snapshot.
    pub max_catalog_bytes: ReadableSize,
    /// Number of process-scoped DDL workers; U6 requires exactly one.
    pub ddl_worker_count: usize,
    /// Maximum fully validated DDL requests waiting for the worker.
    pub ddl_queue_capacity: usize,
    /// Maximum durable STAGED operations retained by U6.
    pub max_staged_operations: usize,
    /// Maximum keys requested from U4 by one scan page.
    pub scan_page_keys: usize,
    /// Maximum encoded bytes returned in one scan page.
    pub scan_page_bytes: ReadableSize,
    /// Maximum evaluator workspace retained by one check.
    pub check_workspace_bytes: ReadableSize,
    /// Maximum evaluator workspace retained by all admitted checks.
    pub aggregate_check_workspace_bytes: ReadableSize,
    /// Maximum incremental retained memory for the U6 SQL path.
    pub retained_memory_budget: ReadableSize,
    /// Maximum wait for one DDL transition phase.
    pub ddl_phase_timeout: ReadableDuration,
    /// Maximum wait for startup catalog recovery.
    pub recovery_timeout: ReadableDuration,
}

impl Default for TpccConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_insert_rows: MAX_TPCC_INSERT_ROWS,
            max_catalog_records: MAX_TPCC_CATALOG_RECORDS,
            max_catalog_bytes: ReadableSize(MAX_TPCC_CATALOG_BYTES),
            ddl_worker_count: TPCC_DDL_WORKERS,
            ddl_queue_capacity: MAX_TPCC_DDL_QUEUE_CAPACITY,
            max_staged_operations: MAX_TPCC_STAGED_OPERATIONS,
            scan_page_keys: MAX_CATALOG_SCAN_PAGE_KEYS,
            scan_page_bytes: ReadableSize(MAX_TPCC_SCAN_PAGE_BYTES),
            check_workspace_bytes: ReadableSize(MAX_TPCC_CHECK_WORKSPACE_BYTES),
            aggregate_check_workspace_bytes: ReadableSize(MAX_TPCC_AGGREGATE_CHECK_WORKSPACE_BYTES),
            retained_memory_budget: ReadableSize(MAX_TPCC_RETAINED_MEMORY_BYTES),
            ddl_phase_timeout: ReadableDuration::secs(30),
            recovery_timeout: ReadableDuration::secs(60),
        }
    }
}

impl TpccConfig {
    fn validate(&self, parent: &Config) -> Result<()> {
        validate_nonzero_limit(
            "tpcc.max-insert-rows",
            self.max_insert_rows as u64,
            MAX_TPCC_INSERT_ROWS as u64,
        )?;
        validate_nonzero_limit(
            "tpcc.max-catalog-records",
            self.max_catalog_records as u64,
            MAX_TPCC_CATALOG_RECORDS as u64,
        )?;
        validate_nonzero_limit(
            "tpcc.max-catalog-bytes",
            self.max_catalog_bytes.0,
            MAX_TPCC_CATALOG_BYTES,
        )?;
        if self.ddl_worker_count != TPCC_DDL_WORKERS {
            return Err(invalid_limit("tpcc.ddl-worker-count"));
        }
        validate_nonzero_limit(
            "tpcc.ddl-queue-capacity",
            self.ddl_queue_capacity as u64,
            MAX_TPCC_DDL_QUEUE_CAPACITY as u64,
        )?;
        if self.max_staged_operations != MAX_TPCC_STAGED_OPERATIONS {
            return Err(invalid_limit("tpcc.max-staged-operations"));
        }
        validate_nonzero_limit(
            "tpcc.scan-page-keys",
            self.scan_page_keys as u64,
            MAX_CATALOG_SCAN_PAGE_KEYS as u64,
        )?;
        validate_nonzero_limit(
            "tpcc.scan-page-bytes",
            self.scan_page_bytes.0,
            MAX_TPCC_SCAN_PAGE_BYTES,
        )?;
        validate_nonzero_limit(
            "tpcc.check-workspace-bytes",
            self.check_workspace_bytes.0,
            MAX_TPCC_CHECK_WORKSPACE_BYTES,
        )?;
        validate_nonzero_limit(
            "tpcc.aggregate-check-workspace-bytes",
            self.aggregate_check_workspace_bytes.0,
            MAX_TPCC_AGGREGATE_CHECK_WORKSPACE_BYTES,
        )?;
        validate_nonzero_limit(
            "tpcc.retained-memory-budget",
            self.retained_memory_budget.0,
            MAX_TPCC_RETAINED_MEMORY_BYTES,
        )?;
        validate_duration_limit(
            "tpcc.ddl-phase-timeout",
            self.ddl_phase_timeout,
            ReadableDuration::secs(30),
        )?;
        validate_duration_limit(
            "tpcc.recovery-timeout",
            self.recovery_timeout,
            ReadableDuration::secs(60),
        )?;

        if !self.enabled {
            return Ok(());
        }
        if !parent.enabled {
            return Err(Error::InvalidConfiguration {
                reason: ConfigurationError::TpccRequiresEmbeddedSql,
            });
        }
        if parent.max_connections != TPCC_MAX_CONNECTIONS {
            return Err(invalid_limit("tpcc.requires-max-connections-33"));
        }
        if parent.max_sql_bytes.0 != MAX_SQL_BYTES {
            return Err(invalid_limit("tpcc.requires-max-sql-bytes-2mib"));
        }
        if parent.max_prepared_statements != TPCC_MAX_PREPARED_STATEMENTS {
            return Err(invalid_limit("tpcc.requires-max-prepared-statements-128"));
        }
        if parent.max_parameters != TPCC_MAX_PARAMETERS {
            return Err(invalid_limit("tpcc.requires-max-parameters-135"));
        }
        if parent.max_parameter_bytes.0 != MAX_PARAMETER_BYTES {
            return Err(invalid_limit("tpcc.requires-max-parameter-bytes-1mib"));
        }
        if self.max_insert_rows != MAX_TPCC_INSERT_ROWS {
            return Err(invalid_limit("tpcc.requires-max-insert-rows-1024"));
        }
        if self.ddl_queue_capacity > parent.max_connections {
            return Err(invalid_limit("tpcc.ddl-queue-capacity"));
        }

        let aggregate_workspace = self
            .check_workspace_bytes
            .0
            .checked_mul(parent.max_connections as u64)
            .ok_or_else(|| invalid_limit("tpcc.aggregate-check-workspace-bytes"))?;
        if aggregate_workspace > self.aggregate_check_workspace_bytes.0 {
            return Err(invalid_limit("tpcc.aggregate-check-workspace-bytes"));
        }
        let retained_minimum = parent
            .max_sql_bytes
            .0
            .checked_add(parent.max_parameter_bytes.0)
            .and_then(|bytes| bytes.checked_add(REQUIRED_TPCC_MUTATION_BYTES))
            .and_then(|bytes| bytes.checked_add(self.check_workspace_bytes.0))
            .and_then(|bytes| bytes.checked_mul(parent.max_connections as u64))
            .and_then(|bytes| bytes.checked_add(self.max_catalog_bytes.0))
            .ok_or_else(|| invalid_limit("tpcc.retained-memory-budget"))?;
        if retained_minimum > self.retained_memory_budget.0 {
            return Err(invalid_limit("tpcc.retained-memory-budget"));
        }
        Ok(())
    }

    pub(crate) fn validate_local_transaction(
        &self,
        local_transaction: &LocalTransactionConfig,
    ) -> std::result::Result<(), &'static str> {
        if !self.enabled {
            return Ok(());
        }
        if local_transaction.max_mutations != REQUIRED_TPCC_MUTATIONS {
            return Err(
                "embedded-sql.tpcc requires storage.local-transaction.max-mutations = 4096",
            );
        }
        if local_transaction.max_mutation_bytes.0 != REQUIRED_TPCC_MUTATION_BYTES {
            return Err(
                "embedded-sql.tpcc requires storage.local-transaction.max-mutation-bytes = 16MiB",
            );
        }
        if local_transaction.max_key_size.0 != REQUIRED_TPCC_KEY_BYTES {
            return Err("embedded-sql.tpcc requires storage.local-transaction.max-key-size = 8KiB");
        }
        if local_transaction.max_value_size.0 != REQUIRED_TPCC_VALUE_BYTES {
            return Err(
                "embedded-sql.tpcc requires storage.local-transaction.max-value-size = 4MiB",
            );
        }
        if local_transaction.max_scan_keys < self.scan_page_keys {
            return Err(
                "embedded-sql.tpcc scan-page-keys must not exceed storage.local-transaction.max-scan-keys",
            );
        }
        if local_transaction.max_scan_bytes.0 < self.scan_page_bytes.0 {
            return Err(
                "embedded-sql.tpcc scan-page-bytes must not exceed storage.local-transaction.max-scan-bytes",
            );
        }
        Ok(())
    }
}

/// Restart-only bounds for the embedded SQL listener and its sessions.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct Config {
    /// Enables the restart-only embedded SQL listener.
    pub enabled: bool,
    /// Loopback or private socket address used by the plaintext listener.
    pub listen_address: String,
    /// Private address advertised to TiProxy, or empty for legacy loopback.
    pub advertise_address: String,
    /// Ready Table Group Region used for every U5 transaction.
    pub region_id: u64,
    /// Sole MySQL username accepted by the listener.
    pub username: String,
    /// File containing the password used to derive the native verifier.
    pub password_file: String,
    /// Allows explicit empty-password authentication for isolated tests.
    pub allow_empty_password: bool,
    /// Maximum admitted connections: 16 normally and 33 for pinned TPCC.
    pub max_connections: usize,
    /// Worker threads owned by the dedicated SQL runtime.
    pub runtime_worker_threads: usize,
    /// Maximum prepared statements retained by one session.
    pub max_prepared_statements: usize,
    /// Maximum bytes accepted for one SQL statement.
    pub max_sql_bytes: ReadableSize,
    /// Maximum parameters declared by one prepared statement.
    pub max_parameters: usize,
    /// Maximum aggregate bytes retained for one execution's parameters.
    pub max_parameter_bytes: ReadableSize,
    /// Maximum raw fixture-key bytes accepted from a client.
    pub max_key_bytes: ReadableSize,
    /// Maximum fixture-value bytes accepted from a client.
    pub max_value_bytes: ReadableSize,
    /// Deadline for draining SQL connections during shutdown.
    pub shutdown_timeout: ReadableDuration,
    /// Frozen TPCC catalog-path configuration, disabled by default.
    pub tpcc: TpccConfig,
    /// Fixed 32-table Sysbench profile, disabled by default.
    pub sysbench: SysbenchConfig,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            enabled: false,
            listen_address: "127.0.0.1:4000".to_owned(),
            advertise_address: String::new(),
            region_id: 0,
            username: "root".to_owned(),
            password_file: String::new(),
            allow_empty_password: false,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            runtime_worker_threads: 2,
            max_prepared_statements: 128,
            max_sql_bytes: ReadableSize(16 * 1024),
            max_parameters: MAX_PARAMETERS,
            max_parameter_bytes: ReadableSize(MAX_PARAMETER_BYTES),
            max_key_bytes: ReadableSize(MAX_KEY_BYTES),
            max_value_bytes: ReadableSize(MAX_VALUE_BYTES),
            shutdown_timeout: ReadableDuration::secs(5),
            tpcc: TpccConfig::default(),
            sysbench: SysbenchConfig::default(),
        }
    }
}

impl Config {
    /// Validates restart-only listener settings without reading credentials or
    /// creating runtime resources.
    pub fn validate(&self) -> Result<()> {
        let address =
            self.listen_address
                .parse::<SocketAddr>()
                .map_err(|_| Error::InvalidConfiguration {
                    reason: ConfigurationError::InvalidAddress,
                })?;
        self.validate_addresses(address)?;

        if self.tpcc.enabled && self.sysbench.enabled {
            return Err(Error::InvalidConfiguration {
                reason: ConfigurationError::ConflictingWorkloadProfiles,
            });
        }
        if self.tpcc.enabled && !self.enabled {
            return Err(Error::InvalidConfiguration {
                reason: ConfigurationError::TpccRequiresEmbeddedSql,
            });
        }
        let maximum_connections = if self.catalog_enabled() {
            TPCC_MAX_CONNECTIONS
        } else {
            DEFAULT_MAX_CONNECTIONS
        };
        validate_nonzero_limit(
            "max-connections",
            self.max_connections as u64,
            maximum_connections as u64,
        )?;
        validate_nonzero_limit(
            "runtime-worker-threads",
            self.runtime_worker_threads as u64,
            MAX_RUNTIME_WORKERS as u64,
        )?;
        let maximum_prepared_statements = if self.sysbench.enabled {
            SYSBENCH_MAX_PREPARED_STATEMENTS
        } else {
            MAX_PREPARED_STATEMENTS
        };
        validate_nonzero_limit(
            "max-prepared-statements",
            self.max_prepared_statements as u64,
            maximum_prepared_statements as u64,
        )?;
        validate_nonzero_limit("max-sql-bytes", self.max_sql_bytes.0, MAX_SQL_BYTES)?;
        let maximum_parameters = if self.tpcc.enabled {
            TPCC_MAX_PARAMETERS
        } else {
            MAX_PARAMETERS
        };
        if self.max_parameters > maximum_parameters {
            return Err(invalid_limit("max-parameters"));
        }
        validate_nonzero_limit(
            "max-parameter-bytes",
            self.max_parameter_bytes.0,
            MAX_PARAMETER_BYTES,
        )?;
        validate_nonzero_limit("max-key-bytes", self.max_key_bytes.0, MAX_KEY_BYTES)?;
        validate_nonzero_limit("max-value-bytes", self.max_value_bytes.0, MAX_VALUE_BYTES)?;
        if self.shutdown_timeout < ReadableDuration::millis(1)
            || self.shutdown_timeout > ReadableDuration::secs(30)
        {
            return Err(invalid_limit("shutdown-timeout"));
        }
        self.tpcc.validate(self)?;
        self.sysbench.validate(self)?;

        if self.enabled {
            if self.region_id == 0 {
                return Err(Error::InvalidConfiguration {
                    reason: ConfigurationError::MissingRegion,
                });
            }
            let has_password_file = !self.password_file.is_empty();
            if self.username.is_empty() || has_password_file == self.allow_empty_password {
                return Err(Error::InvalidConfiguration {
                    reason: ConfigurationError::MissingAuthentication,
                });
            }
        }

        Ok(())
    }

    /// Returns the transaction concurrency required behind admitted sessions.
    pub(crate) fn required_local_transaction_concurrency(&self) -> usize {
        if self.sysbench.enabled {
            SYSBENCH_WORKLOAD_THREADS
        } else if self.tpcc.enabled {
            TPCC_WORKLOAD_THREADS
        } else {
            self.max_connections
        }
    }

    /// Returns whether either closed catalog-backed workload is enabled.
    pub fn catalog_enabled(&self) -> bool {
        self.tpcc.enabled || self.sysbench.enabled
    }

    pub(crate) fn catalog_runtime_limits(&self) -> Option<CatalogRuntimeLimits> {
        if self.tpcc.enabled {
            Some(CatalogRuntimeLimits {
                ddl_queue_capacity: self.tpcc.ddl_queue_capacity,
                ddl_phase_timeout: self.tpcc.ddl_phase_timeout,
                recovery_timeout: self.tpcc.recovery_timeout,
            })
        } else if self.sysbench.enabled {
            Some(CatalogRuntimeLimits {
                ddl_queue_capacity: SYSBENCH_DDL_QUEUE_CAPACITY,
                ddl_phase_timeout: ReadableDuration::secs(30),
                recovery_timeout: ReadableDuration::secs(60),
            })
        } else {
            None
        }
    }

    pub(crate) fn validate_local_transaction(
        &self,
        local_transaction: &LocalTransactionConfig,
    ) -> std::result::Result<(), &'static str> {
        if self.tpcc.enabled {
            return self.tpcc.validate_local_transaction(local_transaction);
        }
        if !self.sysbench.enabled {
            return Ok(());
        }
        if local_transaction.max_mutations != REQUIRED_TPCC_MUTATIONS {
            return Err(
                "embedded-sql.sysbench requires storage.local-transaction.max-mutations = 4096",
            );
        }
        if local_transaction.max_mutation_bytes.0 != REQUIRED_TPCC_MUTATION_BYTES {
            return Err(
                "embedded-sql.sysbench requires storage.local-transaction.max-mutation-bytes = 16MiB",
            );
        }
        if local_transaction.max_key_size.0 != REQUIRED_TPCC_KEY_BYTES {
            return Err(
                "embedded-sql.sysbench requires storage.local-transaction.max-key-size = 8KiB",
            );
        }
        if local_transaction.max_value_size.0 != REQUIRED_TPCC_VALUE_BYTES {
            return Err(
                "embedded-sql.sysbench requires storage.local-transaction.max-value-size = 4MiB",
            );
        }
        if local_transaction.max_scan_keys < MAX_CATALOG_SCAN_PAGE_KEYS {
            return Err(
                "embedded-sql.sysbench scan-page-keys must not exceed storage.local-transaction.max-scan-keys",
            );
        }
        if local_transaction.max_scan_bytes.0 < MAX_TPCC_SCAN_PAGE_BYTES {
            return Err(
                "embedded-sql.sysbench scan-page-bytes must not exceed storage.local-transaction.max-scan-bytes",
            );
        }
        Ok(())
    }

    pub(crate) fn advertised_address(&self, bound_address: SocketAddr) -> Result<SocketAddr> {
        if self.advertise_address.is_empty() {
            return Ok(bound_address);
        }
        let mut address = self.advertise_address.parse::<SocketAddr>().map_err(|_| {
            Error::InvalidConfiguration {
                reason: ConfigurationError::InvalidAddress,
            }
        })?;
        if address.port() == 0 {
            address.set_port(bound_address.port());
        }
        Ok(address)
    }

    fn validate_addresses(&self, listen_address: SocketAddr) -> Result<()> {
        if self.advertise_address.is_empty() {
            if !listen_address.ip().is_loopback() {
                return Err(Error::InvalidConfiguration {
                    reason: ConfigurationError::NonLoopbackAddress,
                });
            }
            return Ok(());
        }

        let advertise_address = self.advertise_address.parse::<SocketAddr>().map_err(|_| {
            Error::InvalidConfiguration {
                reason: ConfigurationError::InvalidAddress,
            }
        })?;
        if !is_private_sql_ip(advertise_address.ip()) || advertise_address.ip().is_unspecified() {
            return Err(Error::InvalidConfiguration {
                reason: ConfigurationError::NonPrivateAddress,
            });
        }
        if !listen_address.ip().is_unspecified() && !is_private_sql_ip(listen_address.ip()) {
            return Err(Error::InvalidConfiguration {
                reason: ConfigurationError::NonPrivateAddress,
            });
        }
        if listen_address.ip().is_loopback() && !advertise_address.ip().is_loopback() {
            return Err(Error::InvalidConfiguration {
                reason: ConfigurationError::IncompatibleAdvertiseAddress,
            });
        }
        Ok(())
    }

    pub(crate) fn maximum_encoded_fixture_key_bytes(&self) -> Option<u64> {
        let user_key_bytes = usize::try_from(self.max_key_bytes.0).ok()?;
        let raw_key_bytes = 4_usize
            .checked_add(FIXTURE_KEY_PREFIX.len())?
            .checked_add(user_key_bytes)?;
        let encoded_key = Key::from_raw(&vec![0; raw_key_bytes]);
        u64::try_from(encoded_key.len()).ok()
    }
}

fn is_private_sql_ip(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(address) => address.is_loopback() || address.is_private(),
        IpAddr::V6(address) => address.is_loopback() || address.is_unique_local(),
    }
}

fn validate_nonzero_limit(field: &'static str, value: u64, maximum: u64) -> Result<()> {
    if value == 0 || value > maximum {
        return Err(invalid_limit(field));
    }
    Ok(())
}

fn validate_duration_limit(
    field: &'static str,
    value: ReadableDuration,
    maximum: ReadableDuration,
) -> Result<()> {
    if value < ReadableDuration::millis(1) || value > maximum {
        return Err(invalid_limit(field));
    }
    Ok(())
}

fn invalid_limit(field: &'static str) -> Error {
    Error::InvalidConfiguration {
        reason: ConfigurationError::InvalidLimits { field },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::embedded_sql::types::ConfigurationError;

    fn enabled_config() -> Config {
        Config {
            enabled: true,
            region_id: 1,
            allow_empty_password: true,
            ..Config::default()
        }
    }

    fn enabled_tpcc_config() -> Config {
        let mut config = enabled_config();
        config.max_connections = TPCC_MAX_CONNECTIONS;
        config.max_prepared_statements = TPCC_MAX_PREPARED_STATEMENTS;
        config.max_sql_bytes = ReadableSize(MAX_SQL_BYTES);
        config.max_parameters = TPCC_MAX_PARAMETERS;
        config.max_parameter_bytes = ReadableSize(MAX_PARAMETER_BYTES);
        config.tpcc.enabled = true;
        config
    }

    fn enabled_sysbench_config() -> Config {
        let mut config = enabled_config();
        config.max_connections = TPCC_MAX_CONNECTIONS;
        config.max_prepared_statements = SYSBENCH_MAX_PREPARED_STATEMENTS;
        config.max_sql_bytes = ReadableSize(MAX_SQL_BYTES);
        config.max_parameters = MAX_PARAMETERS;
        config.max_parameter_bytes = ReadableSize(MAX_PARAMETER_BYTES);
        config.sysbench.enabled = true;
        config
    }

    fn assert_invalid(config: Config, expected: ConfigurationError) {
        match config.validate() {
            Err(Error::InvalidConfiguration { reason }) => assert_eq!(reason, expected),
            result => panic!("expected invalid configuration, got {:?}", result),
        }
    }

    #[test]
    fn embedded_sql_config_is_default_disabled_and_bounded() {
        let config = Config::default();

        assert!(!config.enabled);
        config.validate().unwrap();
        assert_eq!(config.max_connections, DEFAULT_MAX_CONNECTIONS);
        assert!(config.runtime_worker_threads <= MAX_RUNTIME_WORKERS);
        assert!(config.max_prepared_statements <= MAX_PREPARED_STATEMENTS);
        assert!(config.max_sql_bytes.0 <= MAX_SQL_BYTES);
        assert_eq!(config.max_parameters, MAX_PARAMETERS);
        assert!(config.max_parameter_bytes.0 <= MAX_PARAMETER_BYTES);
        assert!(config.max_key_bytes.0 <= MAX_KEY_BYTES);
        assert!(config.max_value_bytes.0 <= MAX_VALUE_BYTES);
        assert!(!config.tpcc.enabled);
        assert!(!config.sysbench.enabled);
    }

    #[test]
    fn sysbench_profile_requires_its_exact_bounded_resources() {
        let config = enabled_sysbench_config();
        config.validate().unwrap();
        assert!(config.catalog_enabled());
        assert_eq!(
            config.required_local_transaction_concurrency(),
            SYSBENCH_WORKLOAD_THREADS
        );
        let limits = config.catalog_runtime_limits().unwrap();
        assert_eq!(limits.ddl_queue_capacity, SYSBENCH_DDL_QUEUE_CAPACITY);

        let mut disabled_listener = config.clone();
        disabled_listener.enabled = false;
        assert_invalid(
            disabled_listener,
            ConfigurationError::SysbenchRequiresEmbeddedSql,
        );

        let mut insufficient_prepared = config.clone();
        insufficient_prepared.max_prepared_statements = MAX_PREPARED_STATEMENTS;
        assert_invalid(
            insufficient_prepared,
            ConfigurationError::InvalidLimits {
                field: "sysbench.requires-max-prepared-statements-512",
            },
        );

        let mut conflicting = config;
        conflicting.tpcc.enabled = true;
        assert_invalid(conflicting, ConfigurationError::ConflictingWorkloadProfiles);
    }

    #[test]
    fn embedded_sql_config_accepts_exact_resource_maxima() {
        let mut config = enabled_config();
        config.max_connections = DEFAULT_MAX_CONNECTIONS;
        config.runtime_worker_threads = MAX_RUNTIME_WORKERS;
        config.max_prepared_statements = MAX_PREPARED_STATEMENTS;
        config.max_sql_bytes = ReadableSize(MAX_SQL_BYTES);
        config.max_parameters = MAX_PARAMETERS;
        config.max_parameter_bytes = ReadableSize(MAX_PARAMETER_BYTES);
        config.max_key_bytes = ReadableSize(MAX_KEY_BYTES);
        config.max_value_bytes = ReadableSize(MAX_VALUE_BYTES);
        config.shutdown_timeout = ReadableDuration::secs(30);

        config.validate().unwrap();
    }

    #[test]
    fn embedded_sql_config_rejects_each_resource_overflow() {
        macro_rules! assert_overflow {
            ($field:ident, $value:expr, $name:literal) => {{
                let mut config = enabled_config();
                config.$field = $value;
                assert_invalid(config, ConfigurationError::InvalidLimits { field: $name });
            }};
        }

        assert_overflow!(
            max_connections,
            DEFAULT_MAX_CONNECTIONS + 1,
            "max-connections"
        );
        assert_overflow!(
            runtime_worker_threads,
            MAX_RUNTIME_WORKERS + 1,
            "runtime-worker-threads"
        );
        assert_overflow!(
            max_prepared_statements,
            MAX_PREPARED_STATEMENTS + 1,
            "max-prepared-statements"
        );
        assert_overflow!(
            max_sql_bytes,
            ReadableSize(MAX_SQL_BYTES + 1),
            "max-sql-bytes"
        );
        assert_overflow!(max_parameters, MAX_PARAMETERS + 1, "max-parameters");
        assert_overflow!(
            max_parameter_bytes,
            ReadableSize(MAX_PARAMETER_BYTES + 1),
            "max-parameter-bytes"
        );
        assert_overflow!(
            max_key_bytes,
            ReadableSize(MAX_KEY_BYTES + 1),
            "max-key-bytes"
        );
        assert_overflow!(
            max_value_bytes,
            ReadableSize(MAX_VALUE_BYTES + 1),
            "max-value-bytes"
        );
        assert_overflow!(
            shutdown_timeout,
            ReadableDuration::millis(30_001),
            "shutdown-timeout"
        );
    }

    #[test]
    fn embedded_sql_config_rejects_zero_required_resources() {
        macro_rules! assert_zero {
            ($field:ident, $value:expr, $name:literal) => {{
                let mut config = enabled_config();
                config.$field = $value;
                assert_invalid(config, ConfigurationError::InvalidLimits { field: $name });
            }};
        }

        assert_zero!(max_connections, 0, "max-connections");
        assert_zero!(runtime_worker_threads, 0, "runtime-worker-threads");
        assert_zero!(max_prepared_statements, 0, "max-prepared-statements");
        assert_zero!(max_sql_bytes, ReadableSize(0), "max-sql-bytes");
        assert_zero!(max_parameter_bytes, ReadableSize(0), "max-parameter-bytes");
        assert_zero!(max_key_bytes, ReadableSize(0), "max-key-bytes");
        assert_zero!(max_value_bytes, ReadableSize(0), "max-value-bytes");
        assert_zero!(
            shutdown_timeout,
            ReadableDuration::millis(0),
            "shutdown-timeout"
        );

        let mut no_parameters = enabled_config();
        no_parameters.max_parameters = 0;
        no_parameters.validate().unwrap();
    }

    #[test]
    fn embedded_sql_config_requires_loopback_region_and_one_auth_mode() {
        let mut config = enabled_config();
        config.listen_address = "not-an-address".to_owned();
        assert_invalid(config, ConfigurationError::InvalidAddress);

        let mut config = enabled_config();
        config.listen_address = "0.0.0.0:4000".to_owned();
        assert_invalid(config, ConfigurationError::NonLoopbackAddress);

        let mut config = enabled_config();
        config.listen_address = "0.0.0.0:4000".to_owned();
        config.advertise_address = "172.31.0.10:4000".to_owned();
        config.validate().unwrap();
        assert_eq!(
            config
                .advertised_address("0.0.0.0:4123".parse().unwrap())
                .unwrap(),
            "172.31.0.10:4000".parse().unwrap()
        );

        let mut dynamic_port = enabled_config();
        dynamic_port.advertise_address = "127.0.0.1:0".to_owned();
        assert_eq!(
            dynamic_port
                .advertised_address("127.0.0.1:4123".parse().unwrap())
                .unwrap(),
            "127.0.0.1:4123".parse().unwrap()
        );

        let mut public = enabled_config();
        public.listen_address = "0.0.0.0:4000".to_owned();
        public.advertise_address = "8.8.8.8:4000".to_owned();
        assert_invalid(public, ConfigurationError::NonPrivateAddress);

        let mut unreachable = enabled_config();
        unreachable.advertise_address = "172.31.0.10:4000".to_owned();
        assert_invalid(
            unreachable,
            ConfigurationError::IncompatibleAdvertiseAddress,
        );

        let mut config = enabled_config();
        config.region_id = 0;
        assert_invalid(config, ConfigurationError::MissingRegion);

        let mut config = enabled_config();
        config.allow_empty_password = false;
        assert_invalid(config, ConfigurationError::MissingAuthentication);

        let mut config = enabled_config();
        config.password_file = "/run/secrets/tikv-sql-password".to_owned();
        assert_invalid(config, ConfigurationError::MissingAuthentication);

        let mut password_config = enabled_config();
        password_config.allow_empty_password = false;
        password_config.password_file = "/run/secrets/tikv-sql-password".to_owned();
        password_config.validate().unwrap();
    }

    #[test]
    fn tpcc_config_accepts_the_fixed_maximum_profile() {
        let config = enabled_tpcc_config();

        config.validate().unwrap();
        assert_eq!(config.max_connections, 33);
        assert_eq!(config.required_local_transaction_concurrency(), 16);
        assert_eq!(config.max_prepared_statements, 128);
        assert_eq!(config.max_sql_bytes.0, 2 * 1024 * 1024);
        assert_eq!(config.max_parameters, 135);
        assert_eq!(config.max_parameter_bytes.0, 1024 * 1024);
        assert_eq!(config.tpcc.max_insert_rows, 1024);
        assert_eq!(config.tpcc.ddl_worker_count, 1);
        assert_eq!(config.tpcc.ddl_queue_capacity, 16);
        assert_eq!(config.tpcc.max_staged_operations, 1);
        assert_eq!(config.tpcc.scan_page_keys, 4096);
        assert_eq!(config.tpcc.scan_page_bytes.0, 16 * 1024 * 1024);
        assert_eq!(config.tpcc.max_catalog_records, 128);
        assert_eq!(config.tpcc.max_catalog_bytes.0, 1024 * 1024);
        assert_eq!(config.tpcc.check_workspace_bytes.0, 4 * 1024 * 1024);
        assert_eq!(
            config.tpcc.aggregate_check_workspace_bytes.0,
            132 * 1024 * 1024
        );
        assert_eq!(config.tpcc.retained_memory_budget.0, 768 * 1024 * 1024);

        let mut minimum_memory = config;
        minimum_memory.tpcc.retained_memory_budget = ReadableSize(760 * 1024 * 1024);
        minimum_memory.validate().unwrap();
    }

    #[test]
    fn tpcc_config_rejects_each_fixed_resource_overflow() {
        macro_rules! assert_tpcc_invalid {
            ($field:ident, $value:expr, $name:literal) => {{
                let mut config = enabled_tpcc_config();
                config.tpcc.$field = $value;
                assert_invalid(config, ConfigurationError::InvalidLimits { field: $name });
            }};
        }

        assert_tpcc_invalid!(max_insert_rows, 1025, "tpcc.max-insert-rows");
        assert_tpcc_invalid!(max_catalog_records, 129, "tpcc.max-catalog-records");
        assert_tpcc_invalid!(
            max_catalog_bytes,
            ReadableSize(1024 * 1024 + 1),
            "tpcc.max-catalog-bytes"
        );
        assert_tpcc_invalid!(ddl_worker_count, 2, "tpcc.ddl-worker-count");
        assert_tpcc_invalid!(ddl_queue_capacity, 17, "tpcc.ddl-queue-capacity");
        assert_tpcc_invalid!(max_staged_operations, 2, "tpcc.max-staged-operations");
        assert_tpcc_invalid!(scan_page_keys, 4097, "tpcc.scan-page-keys");
        assert_tpcc_invalid!(
            scan_page_bytes,
            ReadableSize(16 * 1024 * 1024 + 1),
            "tpcc.scan-page-bytes"
        );
        assert_tpcc_invalid!(
            check_workspace_bytes,
            ReadableSize(4 * 1024 * 1024 + 1),
            "tpcc.check-workspace-bytes"
        );
        assert_tpcc_invalid!(
            aggregate_check_workspace_bytes,
            ReadableSize(132 * 1024 * 1024 + 1),
            "tpcc.aggregate-check-workspace-bytes"
        );
        assert_tpcc_invalid!(
            retained_memory_budget,
            ReadableSize(768 * 1024 * 1024 + 1),
            "tpcc.retained-memory-budget"
        );
        assert_tpcc_invalid!(
            ddl_phase_timeout,
            ReadableDuration::millis(30_001),
            "tpcc.ddl-phase-timeout"
        );
        assert_tpcc_invalid!(
            recovery_timeout,
            ReadableDuration::millis(60_001),
            "tpcc.recovery-timeout"
        );
    }

    #[test]
    fn tpcc_config_rejects_zero_and_inconsistent_resources() {
        for field in [
            "tpcc.max-insert-rows",
            "tpcc.max-catalog-records",
            "tpcc.max-catalog-bytes",
            "tpcc.ddl-worker-count",
            "tpcc.ddl-queue-capacity",
            "tpcc.max-staged-operations",
            "tpcc.scan-page-keys",
            "tpcc.scan-page-bytes",
            "tpcc.check-workspace-bytes",
            "tpcc.aggregate-check-workspace-bytes",
            "tpcc.retained-memory-budget",
            "tpcc.ddl-phase-timeout",
            "tpcc.recovery-timeout",
        ] {
            let mut config = enabled_tpcc_config();
            match field {
                "tpcc.max-insert-rows" => config.tpcc.max_insert_rows = 0,
                "tpcc.max-catalog-records" => config.tpcc.max_catalog_records = 0,
                "tpcc.max-catalog-bytes" => config.tpcc.max_catalog_bytes = ReadableSize(0),
                "tpcc.ddl-worker-count" => config.tpcc.ddl_worker_count = 0,
                "tpcc.ddl-queue-capacity" => config.tpcc.ddl_queue_capacity = 0,
                "tpcc.max-staged-operations" => config.tpcc.max_staged_operations = 0,
                "tpcc.scan-page-keys" => config.tpcc.scan_page_keys = 0,
                "tpcc.scan-page-bytes" => config.tpcc.scan_page_bytes = ReadableSize(0),
                "tpcc.check-workspace-bytes" => config.tpcc.check_workspace_bytes = ReadableSize(0),
                "tpcc.aggregate-check-workspace-bytes" => {
                    config.tpcc.aggregate_check_workspace_bytes = ReadableSize(0)
                }
                "tpcc.retained-memory-budget" => {
                    config.tpcc.retained_memory_budget = ReadableSize(0)
                }
                "tpcc.ddl-phase-timeout" => {
                    config.tpcc.ddl_phase_timeout = ReadableDuration::millis(0)
                }
                "tpcc.recovery-timeout" => {
                    config.tpcc.recovery_timeout = ReadableDuration::millis(0)
                }
                _ => unreachable!(),
            }
            assert_invalid(config, ConfigurationError::InvalidLimits { field });
        }

        let mut config = enabled_tpcc_config();
        config.tpcc.aggregate_check_workspace_bytes = ReadableSize(131 * 1024 * 1024);
        assert_invalid(
            config,
            ConfigurationError::InvalidLimits {
                field: "tpcc.aggregate-check-workspace-bytes",
            },
        );

        let mut config = enabled_tpcc_config();
        config.tpcc.retained_memory_budget = ReadableSize(759 * 1024 * 1024);
        assert_invalid(
            config,
            ConfigurationError::InvalidLimits {
                field: "tpcc.retained-memory-budget",
            },
        );
    }

    #[test]
    fn tpcc_config_requires_the_embedded_sql_profile() {
        let mut config = Config::default();
        config.tpcc.enabled = true;
        assert_invalid(config, ConfigurationError::TpccRequiresEmbeddedSql);

        let mut config = enabled_tpcc_config();
        config.max_connections = TPCC_MAX_CONNECTIONS - 1;
        assert_invalid(
            config,
            ConfigurationError::InvalidLimits {
                field: "tpcc.requires-max-connections-33",
            },
        );

        let mut config = enabled_tpcc_config();
        config.max_sql_bytes = ReadableSize(MAX_SQL_BYTES - 1);
        assert_invalid(
            config,
            ConfigurationError::InvalidLimits {
                field: "tpcc.requires-max-sql-bytes-2mib",
            },
        );

        let mut config = enabled_tpcc_config();
        config.max_prepared_statements = TPCC_MAX_PREPARED_STATEMENTS - 1;
        assert_invalid(
            config,
            ConfigurationError::InvalidLimits {
                field: "tpcc.requires-max-prepared-statements-128",
            },
        );

        for max_parameters in [MAX_PARAMETERS, TPCC_MAX_PARAMETERS - 1] {
            let mut config = enabled_tpcc_config();
            config.max_parameters = max_parameters;
            assert_invalid(
                config,
                ConfigurationError::InvalidLimits {
                    field: "tpcc.requires-max-parameters-135",
                },
            );
        }

        let mut config = enabled_tpcc_config();
        config.tpcc.retained_memory_budget = ReadableSize(1);
        config.max_parameters = TPCC_MAX_PARAMETERS + 1;
        assert_invalid(
            config,
            ConfigurationError::InvalidLimits {
                field: "max-parameters",
            },
        );

        let mut config = enabled_tpcc_config();
        config.max_parameter_bytes = ReadableSize(MAX_PARAMETER_BYTES - 1);
        assert_invalid(
            config,
            ConfigurationError::InvalidLimits {
                field: "tpcc.requires-max-parameter-bytes-1mib",
            },
        );

        let mut config = enabled_tpcc_config();
        config.tpcc.max_insert_rows = 1023;
        assert_invalid(
            config,
            ConfigurationError::InvalidLimits {
                field: "tpcc.requires-max-insert-rows-1024",
            },
        );
    }
}
