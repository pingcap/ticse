// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{env, error::Error, fmt, time::Duration};

use online_config::OnlineConfig;
use tikv_util::config::{ReadableDuration, ReadableSize};

#[derive(Clone, Serialize, Deserialize, PartialEq, OnlineConfig)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct Config {
    #[online_config(skip)]
    pub backend: String,

    #[online_config(skip)]
    pub prefix: String,

    #[online_config(skip)]
    pub s3_endpoint: String,

    #[online_config(skip)]
    pub s3_key_id: String,

    #[online_config(skip)]
    pub s3_secret_key: String,

    #[online_config(skip)]
    pub s3_bucket: String,

    #[online_config(skip)]
    pub s3_region: String,

    /// How to authenticate to GCS: "oauth" sends the caller's own Google access
    /// token as a bearer token and signs nothing. Anything else falls back to
    /// the default credential chain, and a static DFS_S3_KEY_ID still wins over
    /// both.
    #[online_config(skip)]
    pub gcs_auth_mode: String,

    pub remote_compactor_addr: String,

    #[online_config(skip)]
    pub zstd_compression_level: String,

    #[online_config(skip)]
    pub allow_fallback_local: bool,

    /// Set to true during recovery for safety.
    #[online_config(skip)]
    pub read_only: bool,

    /// Read throughput limit (bytes/sec) for DFS reads.
    ///
    /// Set to 0 to disable (unlimited).
    ///
    /// NOTE: Azure backend is not supported.
    #[online_config(skip)]
    pub max_read_throughput: ReadableSize,

    #[online_config(skip)]
    pub conn_options: ConnOptions,

    #[online_config(skip)]
    pub azure: AzureConfig,
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("backend", &self.backend)
            .field("prefix", &self.prefix)
            .field("s3_endpoint", &self.s3_endpoint)
            .field("s3_key_id", &redacted_credential(&self.s3_key_id))
            .field("s3_secret_key", &redacted_credential(&self.s3_secret_key))
            .field("s3_bucket", &self.s3_bucket)
            .field("s3_region", &self.s3_region)
            .field("gcs_auth_mode", &self.gcs_auth_mode)
            .field("remote_compactor_addr", &self.remote_compactor_addr)
            .field("zstd_compression_level", &self.zstd_compression_level)
            .field("allow_fallback_local", &self.allow_fallback_local)
            .field("read_only", &self.read_only)
            .field("max_read_throughput", &self.max_read_throughput)
            .field("conn_options", &self.conn_options)
            .field("azure", &self.azure)
            .finish()
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            backend: "s3".to_string(),
            prefix: "".to_string(),
            s3_endpoint: "".to_string(),
            s3_key_id: "".to_string(),
            s3_secret_key: "".to_string(),
            gcs_auth_mode: "".to_string(),
            s3_bucket: "".to_string(),
            s3_region: "".to_string(),
            remote_compactor_addr: "".to_string(),
            zstd_compression_level: "".to_string(),
            allow_fallback_local: true,
            read_only: false,
            max_read_throughput: ReadableSize(0),
            conn_options: ConnOptions::default(),
            azure: AzureConfig::default(),
        }
    }
}

impl Config {
    /// Returns a DFS config for diagnostic serialization without static
    /// credentials. The original config remains usable for authentication
    /// and persistence.
    pub fn redacted_for_logging(&self) -> Self {
        let mut config = self.clone();
        config.s3_key_id = redacted_credential(&self.s3_key_id).to_string();
        config.s3_secret_key = redacted_credential(&self.s3_secret_key).to_string();
        config.azure.connection_string =
            redacted_credential(&self.azure.connection_string).to_string();
        config.azure.account_key = redacted_credential(&self.azure.account_key).to_string();
        config
    }

    /// Checks that the configured compactor URL is usable with the store's HTTP
    /// transport.
    pub fn validate_remote_compactor_addr(
        &self,
        require_https: bool,
    ) -> Result<(), Box<dyn Error>> {
        let url = &self.remote_compactor_addr;
        if url.is_empty() {
            return Ok(());
        }
        let uri = url
            .parse::<http::Uri>()
            .map_err(|err| format!("invalid dfs.remote-compactor-addr: {err}"))?;
        let (Some(scheme @ ("http" | "https")), Some(authority)) =
            (uri.scheme_str(), uri.authority())
        else {
            return Err("dfs.remote-compactor-addr must be an absolute HTTP(S) URL".into());
        };
        if require_https && scheme == "http" {
            return Err(
                "dfs.remote-compactor-addr must use HTTPS when security.ca-path is set".into(),
            );
        }
        if !require_https && scheme == "https" {
            return Err(
                "dfs.remote-compactor-addr must use HTTP when security.ca-path is empty".into(),
            );
        }
        // URI parsing alone can treat an invalid port as absent. URL parsing
        // checks the host and port, but accepts an empty port.
        if authority.as_str().ends_with(':') {
            return Err("dfs.remote-compactor-addr must not specify an empty port".into());
        }
        url::Url::parse(url).map_err(|err| format!("invalid dfs.remote-compactor-addr: {err}"))?;
        Ok(())
    }

    fn env_or_default(name: &str, val: &mut String) {
        if let Ok(v) = env::var(name) {
            *val = v;
        }
    }

    fn env_or_default_bool(name: &str, val: &mut bool) {
        if let Ok(v) = env::var(name) {
            *val = v == "true";
        }
    }

    pub fn override_from_env(&mut self) {
        Self::env_or_default("DFS_BACKEND", &mut self.backend);
        Self::env_or_default("DFS_S3_BUCKET", &mut self.s3_bucket);
        Self::env_or_default("DFS_S3_ENDPOINT", &mut self.s3_endpoint);
        Self::env_or_default("DFS_PREFIX", &mut self.prefix);
        Self::env_or_default("DFS_S3_KEY_ID", &mut self.s3_key_id);
        Self::env_or_default("DFS_S3_SECRET_KEY", &mut self.s3_secret_key);
        Self::env_or_default("DFS_GCS_AUTH_MODE", &mut self.gcs_auth_mode);
        Self::env_or_default("DFS_S3_REGION", &mut self.s3_region);
        self.azure.override_from_env();
        Self::env_or_default(
            "DFS_ZSTD_COMPRESSION_LEVEL",
            &mut self.zstd_compression_level,
        );

        Self::env_or_default_bool("DFS_ALLOW_FALLBACK_LOCAL", &mut self.allow_fallback_local);
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct AzureConfig {
    // Local fields — never overwritten at runtime by S3Override.
    /// SAS connection string; AccountKey and UseDevelopmentStorage are
    /// unsupported.
    pub connection_string: String,
    pub account_name: String,
    /// Retained to reject legacy SharedKey configuration explicitly.
    pub account_key: String,
    pub container: String,
    pub endpoint: String,

    // Exotic source endpoint — cross-account read source.
    // The full source path (container + blob key) comes from `exotic_backup`
    // in the API request; only the endpoint needs to be stored here.
    // TODO: exotic_endpoint should not be part of DFS config long-term.
    // It should be passed as a plain parameter (like exotic_backup) instead
    // of being baked into the DFS instance.
    pub exotic_endpoint: String,
}

impl fmt::Debug for AzureConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AzureConfig")
            .field(
                "connection_string",
                &redacted_credential(&self.connection_string),
            )
            .field("account_name", &self.account_name)
            .field("account_key", &redacted_credential(&self.account_key))
            .field("container", &self.container)
            .field("endpoint", &self.endpoint)
            .field("exotic_endpoint", &self.exotic_endpoint)
            .finish()
    }
}

impl AzureConfig {
    fn override_from_env(&mut self) {
        Config::env_or_default("DFS_AZURE_CONNECTION_STRING", &mut self.connection_string);
        Config::env_or_default("DFS_AZURE_ACCOUNT_NAME", &mut self.account_name);
        Config::env_or_default("DFS_AZURE_ACCOUNT_KEY", &mut self.account_key);
        Config::env_or_default("DFS_AZURE_CONTAINER", &mut self.container);
        Config::env_or_default("DFS_AZURE_ENDPOINT", &mut self.endpoint);
        Config::env_or_default("DFS_AZURE_EXOTIC_ENDPOINT", &mut self.exotic_endpoint);
    }
}

const DEFAULT_MAX_RETRY_COUNT: u32 = 9;
const RETRY_SLEEP_INTERVAL: Duration = Duration::from_millis(500);
const CONNECTION_TIMEOUT: Duration = Duration::from_secs(5);
const DISPATCH_TIMEOUT: Duration = Duration::from_secs(10);
const READ_BODY_TIMEOUT: Duration = Duration::from_secs(10);
const KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(20);
const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct ConnOptions {
    pub max_retry_count: u32,
    pub retry_sleep_interval: ReadableDuration,
    pub conn_timeout: ReadableDuration,
    pub dispatch_timeout: ReadableDuration,
    // The timeout adds to dispatch timeout per MB of body size.
    pub write_timeout_per_mb: ReadableDuration,
    pub read_body_timeout: ReadableDuration,
    pub keep_alive_duration: ReadableDuration,
    pub pool_idle_timeout: ReadableDuration,
}

impl Default for ConnOptions {
    fn default() -> Self {
        Self {
            max_retry_count: DEFAULT_MAX_RETRY_COUNT,
            retry_sleep_interval: ReadableDuration(RETRY_SLEEP_INTERVAL),
            conn_timeout: ReadableDuration(CONNECTION_TIMEOUT),
            dispatch_timeout: ReadableDuration(DISPATCH_TIMEOUT),
            write_timeout_per_mb: ReadableDuration(Duration::from_millis(100)),
            read_body_timeout: ReadableDuration(READ_BODY_TIMEOUT),
            keep_alive_duration: ReadableDuration(KEEP_ALIVE_INTERVAL),
            pool_idle_timeout: ReadableDuration(POOL_IDLE_TIMEOUT),
        }
    }
}

fn redacted_credential(value: &str) -> &str {
    // Keep unset credentials empty so logs distinguish them from configured
    // secrets.
    if value.is_empty() { "" } else { "[REDACTED]" }
}

#[cfg(test)]
mod tests {
    use super::{AzureConfig, Config};

    #[test]
    fn test_debug_redacts_credentials_directly_and_nested() {
        let config = Config {
            s3_key_id: "synthetic-s3-id-6503".to_string(),
            s3_secret_key: "synthetic-s3-secret-6503".to_string(),
            s3_bucket: "diagnostic-bucket".to_string(),
            azure: AzureConfig {
                connection_string: "synthetic-azure-connection-6503".to_string(),
                account_name: "diagnostic-account".to_string(),
                account_key: "synthetic-azure-key-6503".to_string(),
                container: "diagnostic-container".to_string(),
                ..AzureConfig::default()
            },
            ..Config::default()
        };

        assert_eq!(config.s3_key_id, "synthetic-s3-id-6503");
        assert_eq!(config.azure.account_key, "synthetic-azure-key-6503");
        for debug in [
            format!("{:?}", config),
            format!("{:#?}", config),
            format!("{:?}", config.azure),
            format!("{:#?}", config.azure),
        ] {
            for secret in [
                &config.s3_key_id,
                &config.s3_secret_key,
                &config.azure.connection_string,
                &config.azure.account_key,
            ] {
                assert!(!debug.contains(secret));
            }
            for field in [
                "connection_string: \"[REDACTED]\"",
                "account_key: \"[REDACTED]\"",
            ] {
                assert!(debug.contains(field));
            }
            assert!(debug.contains("account_name: \"diagnostic-account\""));
            assert!(debug.contains("container: \"diagnostic-container\""));
        }
        for debug in [format!("{:?}", config), format!("{:#?}", config)] {
            assert!(debug.contains("s3_key_id: \"[REDACTED]\""));
            assert!(debug.contains("s3_secret_key: \"[REDACTED]\""));
            assert!(debug.contains("backend: \"s3\""));
            assert!(debug.contains("s3_bucket: \"diagnostic-bucket\""));
            assert!(debug.contains("conn_options: ConnOptions"));
        }
    }

    #[test]
    fn test_debug_leaves_empty_credentials_empty() {
        let config = Config::default();
        for debug in [format!("{:?}", config), format!("{:#?}", config)] {
            for field in [
                "s3_key_id",
                "s3_secret_key",
                "connection_string",
                "account_key",
            ] {
                assert!(debug.contains(&format!("{}: \"\"", field)));
            }
        }
        for debug in [
            format!("{:?}", config.azure),
            format!("{:#?}", config.azure),
        ] {
            assert!(debug.contains("connection_string: \"\""));
            assert!(debug.contains("account_key: \"\""));
        }
    }

    #[test]
    fn test_credentials_survive_json_round_trip() {
        let config = Config {
            s3_key_id: "synthetic-s3-id-6503".to_string(),
            s3_secret_key: "synthetic-s3-secret-6503".to_string(),
            azure: AzureConfig {
                connection_string: "synthetic-azure-connection-6503".to_string(),
                account_key: "synthetic-azure-key-6503".to_string(),
                ..AzureConfig::default()
            },
            ..Config::default()
        };

        let json = serde_json::to_string(&config).unwrap();
        assert!(json.contains(&config.s3_key_id));
        assert!(json.contains(&config.s3_secret_key));
        assert!(json.contains(&config.azure.connection_string));
        assert!(json.contains(&config.azure.account_key));
        let decoded: Config = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, config);
    }

    #[test]
    fn test_logging_snapshot_redacts_credentials_without_changing_serialization() {
        let config = Config {
            s3_key_id: "synthetic-s3-id-6503".to_string(),
            s3_secret_key: "synthetic-s3-secret-6503".to_string(),
            s3_bucket: "diagnostic-bucket".to_string(),
            azure: AzureConfig {
                connection_string: "synthetic-azure-connection-6503".to_string(),
                account_name: "diagnostic-account".to_string(),
                account_key: "synthetic-azure-key-6503".to_string(),
                ..AzureConfig::default()
            },
            ..Config::default()
        };

        let log_json = serde_json::to_string(&config.redacted_for_logging()).unwrap();
        for credential in [
            &config.s3_key_id,
            &config.s3_secret_key,
            &config.azure.connection_string,
            &config.azure.account_key,
        ] {
            assert!(!log_json.contains(credential));
            assert!(serde_json::to_string(&config).unwrap().contains(credential));
        }
        let log_config: Config = serde_json::from_str(&log_json).unwrap();
        assert_eq!(log_config.s3_key_id, "[REDACTED]");
        assert_eq!(log_config.s3_secret_key, "[REDACTED]");
        assert_eq!(log_config.azure.connection_string, "[REDACTED]");
        assert_eq!(log_config.azure.account_key, "[REDACTED]");
        assert_eq!(log_config.s3_bucket, config.s3_bucket);
        assert_eq!(log_config.azure.account_name, config.azure.account_name);
    }

    #[test]
    fn test_logging_snapshot_leaves_empty_credentials_empty() {
        let config = Config::default();
        let log_config = config.redacted_for_logging();

        assert_eq!(log_config.s3_key_id, "");
        assert_eq!(log_config.s3_secret_key, "");
        assert_eq!(log_config.azure.connection_string, "");
        assert_eq!(log_config.azure.account_key, "");
        assert_eq!(config.s3_key_id, "");
        assert_eq!(config.azure.account_key, "");
    }

    #[test]
    fn test_mixed_credentials_mask_only_configured_fields() {
        let config = Config {
            s3_key_id: "synthetic-s3-id-6503".to_string(),
            azure: AzureConfig {
                account_key: "synthetic-azure-key-6503".to_string(),
                ..AzureConfig::default()
            },
            ..Config::default()
        };

        for debug in [format!("{:?}", config), format!("{:#?}", config)] {
            assert!(debug.contains("s3_key_id: \"[REDACTED]\""));
            assert!(debug.contains("s3_secret_key: \"\""));
            assert!(debug.contains("connection_string: \"\""));
            assert!(debug.contains("account_key: \"[REDACTED]\""));
            assert!(!debug.contains(&config.s3_key_id));
            assert!(!debug.contains(&config.azure.account_key));
        }
        let log_json = serde_json::to_string(&config.redacted_for_logging()).unwrap();
        assert!(!log_json.contains(&config.s3_key_id));
        assert!(!log_json.contains(&config.azure.account_key));
        let logged: Config = serde_json::from_str(&log_json).unwrap();
        assert_eq!(logged.s3_key_id, "[REDACTED]");
        assert_eq!(logged.s3_secret_key, "");
        assert_eq!(logged.azure.connection_string, "");
        assert_eq!(logged.azure.account_key, "[REDACTED]");
        assert_eq!(config.s3_key_id, "synthetic-s3-id-6503");
    }
}
