// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

#![feature(proc_macro_hygiene)]

use std::{path::Path, process};

use clap::{App, Arg, crate_authors};
use cloud_server::{
    EmbeddedWorkerHandle, TikvServer,
    setup::{ensure_no_unrecognized_config, validate_and_persist_config},
    signal_handler,
};
use cloud_worker::{
    EmbeddedWorkerConfig, build_embedded_worker, schema_manager,
    worker_scaler::{WorkerScaler, WorkerScalerConfig},
};
use load_data::task::LoadDataConfig;
use serde::Deserialize;
use serde_json::{Map, Value};
use tikv::config::{TikvConfig, to_flatten_config_info};

fn main() {
    let build_timestamp = option_env!("TIKV_BUILD_TIME");
    let version_info = tikv::tikv_version_info(build_timestamp);

    let matches = App::new("TiKV")
        .about("A distributed transactional key-value database powered by Rust and Raft")
        .author(crate_authors!())
        .version(version_info.as_ref())
        .long_version(version_info.as_ref())
        .arg(
            Arg::with_name("config")
                .short("C")
                .long("config")
                .value_name("FILE")
                .help("Set the configuration file")
                .takes_value(true),
        )
        .arg(
            Arg::with_name("config-check")
                .required(false)
                .long("config-check")
                .takes_value(false)
                .help("Check config file validity and exit"),
        )
        .arg(
            Arg::with_name("config-info")
                .required(false)
                .long("config-info")
                .takes_value(true)
                .value_name("FORMAT")
                .possible_values(&["json"])
                .help("print configuration information with specified format")
        )
        .arg(
            Arg::with_name("log-level")
                .short("L")
                .long("log-level")
                .alias("log")
                .takes_value(true)
                .value_name("LEVEL")
                .possible_values(&[
                    "trace", "debug", "info", "warn", "warning", "error", "critical", "fatal",
                ])
                .help("Set the log level"),
        )
        .arg(
            Arg::with_name("log-file")
                .short("f")
                .long("log-file")
                .takes_value(true)
                .value_name("FILE")
                .help("Sets log file")
                .long_help("Set the log file path. If not set, logs will output to stderr"),
        )
        .arg(
            Arg::with_name("addr")
                .short("A")
                .long("addr")
                .takes_value(true)
                .value_name("IP:PORT")
                .help("Set the listening address"),
        )
        .arg(
            Arg::with_name("advertise-addr")
                .long("advertise-addr")
                .takes_value(true)
                .value_name("IP:PORT")
                .help("Set the advertise listening address for client communication"),
        )
        .arg(
            Arg::with_name("status-addr")
                .long("status-addr")
                .takes_value(true)
                .value_name("IP:PORT")
                .help("Set the HTTP listening address for the status report service"),
        )
        .arg(
            Arg::with_name("advertise-status-addr")
                .long("advertise-status-addr")
                .takes_value(true)
                .value_name("IP:PORT")
                .help("Set the advertise listening address for the client communication of status report service"),
        )
        .arg(
            Arg::with_name("data-dir")
                .long("data-dir")
                .short("s")
                .alias("store")
                .takes_value(true)
                .value_name("PATH")
                .help("Set the directory used to store data"),
        )
        .arg(
            Arg::with_name("capacity")
                .long("capacity")
                .takes_value(true)
                .value_name("CAPACITY")
                .help("Set the store capacity")
                .long_help("Set the store capacity to use. If not set, use entire partition"),
        )
        .arg(
            Arg::with_name("pd-endpoints")
                .long("pd-endpoints")
                .aliases(&["pd", "pd-endpoint"])
                .takes_value(true)
                .value_name("PD_URL")
                .multiple(true)
                .use_delimiter(true)
                .require_delimiter(true)
                .value_delimiter(",")
                .help("Sets PD endpoints")
                .long_help("Set the PD endpoints to use. Use `,` to separate multiple PDs"),
        )
        .arg(
            Arg::with_name("labels")
                .long("labels")
                .alias("label")
                .takes_value(true)
                .value_name("KEY=VALUE")
                .multiple(true)
                .use_delimiter(true)
                .require_delimiter(true)
                .value_delimiter(",")
                .help("Sets server labels")
                .long_help(
                    "Set the server labels. Uses `,` to separate kv pairs, like \
                     `zone=cn,disk=ssd`",
                ),
        )
        .arg(
            Arg::with_name("print-sample-config")
                .long("print-sample-config")
                .help("Print a sample config to stdout"),
        )
        .arg(
            Arg::with_name("metrics-addr")
                .long("metrics-addr")
                .value_name("IP:PORT")
                .hidden(true)
                .help("Sets Prometheus Pushgateway address")
                .long_help(
                    "Sets push address to the Prometheus Pushgateway, \
                     leaves it empty will disable Prometheus push",
                ),
        )
        .arg(
            Arg::with_name("push-metrics-addr")
                .long("push-metrics-addr")
                .value_name("ADDR")
                .help("Sets Prometheus Pushgateway address")
                .long_help(
                    "Sets push address to the Prometheus Pushgateway, \
                     leaves it empty will disable Prometheus push",
                ),
        )
        .arg(
            Arg::with_name("push-metrics-interval")
                .long("push-metrics-interval")
                .hidden(false)
                .help("Sets Prometheus Pushgateway push interval, in seconds")
                .default_value("30")
                .long_help(
                    "Sets push interval to the Prometheus Pushgateway, \
                     default is 30(s)",
                ),
        )
        .get_matches();

    if matches.is_present("print-sample-config") {
        let config = TikvConfig::default();
        println!("{}", toml::to_string_pretty(&config).unwrap());
        process::exit(0);
    }

    let mut unrecognized_keys = Vec::new();
    let is_config_check = matches.is_present("config-check");

    let mut config = matches
        .value_of_os("config")
        .map_or_else(TikvConfig::default, |path| {
            let path = Path::new(path);
            TikvConfig::from_file(
                path,
                if is_config_check {
                    Some(&mut unrecognized_keys)
                } else {
                    None
                },
            )
            .unwrap_or_else(|e| {
                panic!(
                    "invalid auto generated configuration file {}, err {}",
                    path.display(),
                    e
                );
            })
        });

    cloud_server::setup::overwrite_config_with_cmd_args(&mut config, &matches);
    config.logger_compatible_adjust();

    if is_config_check {
        validate_and_persist_config(&mut config, false);
        ensure_no_unrecognized_config(&unrecognized_keys);
        println!("config check successful");
        process::exit(0)
    }

    let is_config_info = matches.is_present("config-info");
    if is_config_info {
        let config_infos = to_flatten_config_info(&config);
        let mut result = Map::new();
        result.insert("Component".into(), "TiKV Server".into());
        result.insert("Version".into(), tikv::tikv_build_version().into());
        result.insert("Parameters".into(), Value::Array(config_infos));
        println!("{}", serde_json::to_string_pretty(&result).unwrap());
        process::exit(0);
    }

    // Re-parse the same TOML file to pick up the cloud_worker-specific
    // subtables (`[worker-scaler]`, `[load-data]`) that `TikvConfig` cannot
    // hold directly, because the `tikv` crate would otherwise need to depend
    // on `cloud_worker` and create a dependency cycle. Sections that are
    // absent fall back to `Default`.
    let embedded_extras = matches
        .value_of_os("config")
        .map(|p| read_embedded_extras(Path::new(p)))
        .unwrap_or_default();

    let mut tikv = TikvServer::new(config);
    let embedded = build_embedded_worker_handle(&tikv, embedded_extras);
    tikv.set_embedded_worker(embedded);
    tikv.run();
    signal_handler::wait_for_signal();
    tikv.stop();
}

/// Cloud_worker subtables that the operator may set in the same TOML file as
/// the tikv-server config but that cannot live inside `TikvConfig` directly
/// (would create a `tikv → cloud_worker → cloud_server → tikv` cycle).
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "kebab-case")]
struct EmbeddedExtras {
    worker_scaler: WorkerScalerConfig,
    load_data: LoadDataConfig,
}

fn read_embedded_extras(path: &Path) -> EmbeddedExtras {
    let raw = match std::fs::read_to_string(path) {
        Ok(s) => s,
        Err(e) => panic!(
            "failed to read tikv-server config for embedded extras at {}: {}",
            path.display(),
            e
        ),
    };
    toml::from_str(&raw).unwrap_or_else(|e| {
        panic!(
            "failed to parse [worker-scaler] / [load-data] sections in {}: {}",
            path.display(),
            e
        )
    })
}

/// Build the in-process `EmbeddedWorker` that hosts `/write_sst`,
/// `/txn_chunk`, `/load_data`, and (when enabled) the schema-manager push
/// loop on tikv-server itself, so deployments do not need a dedicated
/// tikv-worker pod for these endpoints.
///
/// Reuses, not reconstructs, the heavy resources `TikvServer` already owns:
/// the same `Arc<dyn Dfs>`, `Arc<dyn PdClient>`, `MasterKey`,
/// `Arc<EncryptionKeyManager>`, and kvengine `TableBuilderOptions` (block
/// size, compression level, checksum type). This matters because the embedded
/// write_sst handler builds SST files that kvengine reads back — if the
/// embedded path used a separate encryption key manager or a different block
/// size, kvengine would fail to decode them.
///
/// LOAD DATA orchestration is gated by `[worker-scaler] run`. When true, this
/// function builds a `WorkerScaler` (async, hits the Kubernetes API to load
/// the StatefulSet template) and starts its background loop. When false, the
/// `/load_data` endpoint stays mounted but POSTs return 503.
///
/// Schema-manager is gated by `schema_manager_enabled` in `TikvConfig`. The
/// operator is expected to set this to `true` on exactly one StatefulSet
/// ordinal (typically `tikv-server-0`) so the cluster has a single
/// broadcaster. The other replicas build an `EmbeddedWorker` whose
/// `start_schema_manager` is a no-op.
fn build_embedded_worker_handle(tikv: &TikvServer, extras: EmbeddedExtras) -> EmbeddedWorkerHandle {
    let cfg = tikv.config();
    let cluster_id = tikv
        .pd_client()
        .get_cluster_id()
        .expect("failed to read cluster_id from PD");
    let block_size = tikv.kv_engine().opts.table_builder_options.block_size;
    let compression_lvl = cfg
        .dfs
        .zstd_compression_level
        .parse()
        .expect("invalid zstd compression level");

    // SchemaManagerConfig defaults match the cloud_worker defaults (refresh
    // interval, scan batch size, upload concurrency, history versions). Only
    // the two operator-visible knobs are overridden: `enabled` from
    // TikvConfig and `dir` derived from the storage data directory so the
    // on-disk MetaFile lives next to kvengine state.
    let mut schema_manager_cfg = schema_manager::SchemaManagerConfig::default();
    schema_manager_cfg.enabled = cfg.schema_manager_enabled;
    schema_manager_cfg.dir = Path::new(&cfg.storage.data_dir).join("schema-manager");

    let data_dir = Path::new(&cfg.storage.data_dir).to_path_buf();
    let worker_scaler_cfg = extras.worker_scaler.clone();
    let load_data_cfg = extras.load_data.clone();

    // Build WorkerScaler if the operator opted into LOAD DATA orchestration.
    // The construction is async (it hits the Kubernetes API to load the
    // StatefulSet template) and the running scaler needs its own task on a
    // long-lived runtime. Both run on the DFS runtime, which lives for the
    // process lifetime alongside the engine's other async work.
    let worker_scaler_opt = if worker_scaler_cfg.run {
        let runtime = tikv.dfs().get_runtime();
        let scaler = runtime
            .block_on(WorkerScaler::new(
                &worker_scaler_cfg,
                cluster_id,
                tikv.security_mgr().clone(),
            ))
            .unwrap_or_else(|e| panic!("failed to construct WorkerScaler: {e}"));
        let scaler_clone = scaler.clone();
        runtime.spawn(async move {
            scaler_clone.run().await;
        });
        Some(scaler)
    } else {
        None
    };

    let embedded_cfg = EmbeddedWorkerConfig {
        cluster_id,
        block_size,
        compression_lvl,
        // kvengine's default checksum matches what cloud_worker uses for SSTs
        // and txn chunks. See `cloud_worker::Config::default`.
        checksum_type: kvengine::table::ChecksumType::default(),
        schema_manager: schema_manager_cfg,
        pd_endpoints: cfg.pd.endpoints.clone(),
        worker_scaler: worker_scaler_cfg,
        load_data: load_data_cfg,
        data_dir,
    };

    build_embedded_worker(
        embedded_cfg,
        tikv.pd_client().clone(),
        tikv.dfs().clone(),
        tikv.kv_engine().get_encryption_key_manager(),
        tikv.master_key().clone(),
        tikv.security_mgr().clone(),
        cfg.security.clone(),
        tikv.kv_engine().columnar_meta_cache(),
        worker_scaler_opt,
    )
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use cloud_worker::worker_scaler::WorkerScalerConfig;
    use load_data::task::LoadDataConfig;

    use super::{EmbeddedExtras, read_embedded_extras};

    fn write_toml(content: &str) -> tempfile::NamedTempFile {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(content.as_bytes()).unwrap();
        f
    }

    #[test]
    fn test_embedded_extras_empty_file_uses_defaults() {
        let f = write_toml("");
        let extras = read_embedded_extras(f.path());
        let default_scaler = WorkerScalerConfig::default();
        assert_eq!(extras.worker_scaler.run, default_scaler.run);
        assert_eq!(extras.worker_scaler.namespace, default_scaler.namespace);
        let default_ld = LoadDataConfig::default();
        assert_eq!(
            extras.load_data.kvpairs_worker_num,
            default_ld.kvpairs_worker_num
        );
        assert_eq!(
            extras.load_data.enable_checkpoint,
            default_ld.enable_checkpoint
        );
    }

    #[test]
    fn test_embedded_extras_only_unrelated_sections() {
        // Sections that look like a real tikv-server config should not break
        // EmbeddedExtras parsing — unknown sections must be silently ignored.
        let f = write_toml(
            r#"
[server]
addr = "127.0.0.1:20160"

[storage]
data-dir = "/tmp/tikv"

[kvengine]
"#,
        );
        let extras = read_embedded_extras(f.path());
        // Defaults still apply when our sections are absent.
        assert!(!extras.worker_scaler.run);
        assert!(!extras.load_data.enable_checkpoint);
    }

    #[test]
    fn test_embedded_extras_worker_scaler_run_true() {
        let f = write_toml(
            r#"
[worker-scaler]
run = true
namespace = "test-ns"
template-sts-name = "load-data-worker-template"
"#,
        );
        let extras = read_embedded_extras(f.path());
        assert!(extras.worker_scaler.run);
        assert_eq!(extras.worker_scaler.namespace, "test-ns");
        assert_eq!(
            extras.worker_scaler.template_sts_name,
            "load-data-worker-template"
        );
    }

    #[test]
    fn test_embedded_extras_load_data_overrides_default() {
        let f = write_toml(
            r#"
[load-data]
enable-checkpoint = true
kvpairs-worker-num = 8
"#,
        );
        let extras = read_embedded_extras(f.path());
        assert!(extras.load_data.enable_checkpoint);
        assert_eq!(extras.load_data.kvpairs_worker_num, 8);
    }

    #[test]
    fn test_embedded_extras_both_sections() {
        // Both sections present alongside unrelated tikv-server keys.
        let f = write_toml(
            r#"
[server]
status-addr = "127.0.0.1:20180"

[worker-scaler]
run = true
namespace = "ns1"

[load-data]
enable-checkpoint = true

[storage]
data-dir = "/data"
"#,
        );
        let extras = read_embedded_extras(f.path());
        assert!(extras.worker_scaler.run);
        assert_eq!(extras.worker_scaler.namespace, "ns1");
        assert!(extras.load_data.enable_checkpoint);
    }

    #[test]
    fn test_embedded_extras_default_constructor() {
        // The `Default` impl is the path taken when no config file is given
        // (e.g. tests, sample-config printing). It must not panic and must
        // match the per-field defaults.
        let extras = EmbeddedExtras::default();
        let default_scaler = WorkerScalerConfig::default();
        assert_eq!(extras.worker_scaler.run, default_scaler.run);
        assert_eq!(extras.worker_scaler.namespace, default_scaler.namespace);
    }
}
