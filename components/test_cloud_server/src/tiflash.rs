// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{fs, path::PathBuf, process, process::Command};

use dashmap::DashMap;
use kvengine::dfs::DFSConfig;
use serde_derive::Serialize;
use tikv_util::info;

const TIFLASH_HTTP_PORT_BASE: u16 = 8123;
const TIFLASH_TCP_PORT_BASE: u16 = 9000;
const TIFLASH_SERVICE_PORT_BASE: u16 = 3930;
const TIFLASH_METRICS_PORT_BASE: u16 = 8234;
const TIFLASH_PROXY_PORT_BASE: u16 = 20170;
const TIFLASH_PROXY_STATUS_PORT_BASE: u16 = 20292;

pub struct TiFlashServers {
    bin_path: PathBuf,
    data_path: PathBuf,
    servers: DashMap<u16 /* idx */, process::Child>,
}

impl TiFlashServers {
    pub fn new(bin_path: PathBuf, data_path: PathBuf) -> Self {
        Self {
            bin_path,
            data_path,
            servers: DashMap::new(),
        }
    }

    pub fn start(&self, idx: u16, dfs: DFSConfig, pd_endpoints: &[String]) {
        let data_dir = self.data_path.join(format!("tiflash-{idx}"));
        let tmp_dir = self.data_path.join(format!("tiflash-tmp-{idx}"));
        let log_file = self.data_path.join(format!("tiflash-{idx}.log"));
        let error_log_file = self.data_path.join(format!("tiflash-error-{idx}.log"));
        let config_file = self.data_path.join(format!("tiflash-{idx}.toml"));

        let proxy_data_dir = self.data_path.join(format!("tiflash-proxy-{idx}"));
        let proxy_log_file = self.data_path.join(format!("tiflash-proxy-{idx}.log"));
        let proxy_config_file = self.data_path.join(format!("tiflash-proxy-{idx}.toml"));

        let service_addr = format!("127.0.0.1:{}", TIFLASH_SERVICE_PORT_BASE + idx);

        let config = TiFlashConfig {
            http_port: TIFLASH_HTTP_PORT_BASE + idx,
            tcp_port: TIFLASH_TCP_PORT_BASE + idx,
            path: data_dir.to_str().unwrap().to_owned(),
            tmp_path: tmp_dir.to_str().unwrap().to_owned(),
            flash: FlashConfig {
                service_addr: service_addr.clone(),
                proxy: ProxyConfig {
                    config: proxy_config_file.to_str().unwrap().to_owned(),
                },
            },
            logger: LoggerConfig {
                log: log_file.to_str().unwrap().to_owned(),
                errorlog: error_log_file.to_str().unwrap().to_owned(),
                ..Default::default()
            },
            raft: RaftConfig {
                pd_addr: pd_endpoints.join(","),
            },
            status: StatusConfig {
                metrics_port: TIFLASH_METRICS_PORT_BASE + idx,
            },
            ..Default::default()
        };
        let config_toml = toml::to_string(&config).unwrap();
        fs::write(&config_file, config_toml).unwrap();

        let proxy_config = TiFlashProxyConfig {
            log_file: proxy_log_file.to_str().unwrap().to_owned(),
            dfs,
            server: ProxyServerConfig {
                addr: format!("127.0.0.1:{}", TIFLASH_PROXY_PORT_BASE + idx),
                engine_addr: service_addr,
                status_addr: format!("127.0.0.1:{}", TIFLASH_PROXY_STATUS_PORT_BASE + idx),
            },
            storage: ProxyStorageConfig {
                data_dir: proxy_data_dir.to_str().unwrap().to_owned(),
                ..Default::default()
            },
            ..Default::default()
        };
        let proxy_toml = toml::to_string(&proxy_config).unwrap();
        fs::write(&proxy_config_file, proxy_toml).unwrap();

        let mut cmd = Command::new(&self.bin_path);
        cmd.arg("server")
            .arg(format!("--config-file={}", config_file.display()));
        info!("start tiflash"; "cmd" => ?cmd);
        let child = cmd.spawn().unwrap();
        let old = self.servers.insert(idx, child);
        assert!(old.is_none(), "tiflash-{} already started", idx);
    }
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
struct TiFlashConfig {
    default_profile: String,
    display_name: String,
    http_port: u16,
    tcp_port: u16,
    listen_host: String,
    path: String,
    tmp_path: String,
    flash: FlashConfig,
    logger: LoggerConfig,
    raft: RaftConfig,
    status: StatusConfig,
    storage: StorageConfig,
}

impl Default for TiFlashConfig {
    fn default() -> Self {
        Self {
            default_profile: "default".to_owned(),
            display_name: "TiFlash".to_owned(),
            http_port: TIFLASH_HTTP_PORT_BASE,
            tcp_port: TIFLASH_TCP_PORT_BASE,
            listen_host: "127.0.0.1".to_owned(),
            path: "data".to_owned(),
            tmp_path: "tmp".to_owned(),
            flash: FlashConfig::default(),
            logger: LoggerConfig::default(),
            raft: RaftConfig::default(),
            status: StatusConfig::default(),
            storage: StorageConfig::default(),
        }
    }
}

#[derive(Default, Serialize)]
#[serde(rename_all = "snake_case")]
struct FlashConfig {
    service_addr: String,
    proxy: ProxyConfig,
}

#[derive(Default, Serialize)]
#[serde(rename_all = "snake_case")]
struct ProxyConfig {
    config: String,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
struct LoggerConfig {
    count: usize,
    errorlog: String,
    level: String,
    log: String,
    size: String,
}

impl Default for LoggerConfig {
    fn default() -> Self {
        Self {
            count: 10,
            errorlog: "error.log".to_owned(),
            log: "info.log".to_owned(),
            level: "info".to_owned(),
            size: "300M".to_owned(),
        }
    }
}

#[derive(Default, Serialize)]
#[serde(rename_all = "snake_case")]
struct RaftConfig {
    pd_addr: String,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
struct StatusConfig {
    metrics_port: u16,
}

impl Default for StatusConfig {
    fn default() -> Self {
        Self {
            metrics_port: TIFLASH_SERVICE_PORT_BASE,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
struct StorageConfig {
    api_version: u16,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self { api_version: 2 }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct TiFlashProxyConfig {
    log_file: String,
    log_level: String,
    dfs: DFSConfig,
    server: ProxyServerConfig,
    storage: ProxyStorageConfig,
    engine_store: ProxyEngineStoreConfig,
    raft_engine: ProxyRaftEngineConfig,
}

impl Default for TiFlashProxyConfig {
    fn default() -> Self {
        Self {
            log_file: "tiflash-proxy.log".to_owned(),
            log_level: "info".to_owned(),
            dfs: DFSConfig::default(),
            server: ProxyServerConfig::default(),
            storage: ProxyStorageConfig::default(),
            engine_store: ProxyEngineStoreConfig::default(),
            raft_engine: ProxyRaftEngineConfig::default(),
        }
    }
}

#[derive(Default, Serialize)]
#[serde(rename_all = "kebab-case")]
struct ProxyServerConfig {
    addr: String,
    engine_addr: String,
    status_addr: String,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct ProxyStorageConfig {
    data_dir: String,
    api_version: u16,
    enable_ttl: bool,
    reserve_space: String,
}

impl Default for ProxyStorageConfig {
    fn default() -> Self {
        Self {
            data_dir: "data".to_owned(),
            api_version: 2,
            enable_ttl: true,
            reserve_space: "0".to_owned(),
        }
    }
}

#[derive(Default, Serialize)]
#[serde(rename_all = "kebab-case")]
struct ProxyRaftEngineConfig {
    enable: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct ProxyEngineStoreConfig {
    enable_fast_add_peer: bool,
}

impl Default for ProxyEngineStoreConfig {
    fn default() -> Self {
        Self {
            enable_fast_add_peer: true,
        }
    }
}
