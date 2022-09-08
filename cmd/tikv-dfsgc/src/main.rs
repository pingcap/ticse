// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

#[macro_use]
extern crate serde_derive;

use std::{
    collections::HashSet,
    path::PathBuf,
    str::FromStr,
    sync::Arc,
    time::{Duration, Instant},
};

use clap::{App, Arg};
use grpcio::EnvBuilder;
use http::Uri;
use hyper::body::Buf;
use kvengine::{
    dfs,
    dfs::{DFSConfig, DFS, S3FS},
};
use kvproto::metapb::Store;
use pd_client::{PdClient, RpcClient};
use security::{SecurityConfig, SecurityManager};
use slog_global::{error, info};

fn main() {
    init_logger();
    let matches = App::new("tikv-dfsgc")
        .about("tikv dfs gc worker")
        .arg(
            Arg::with_name("config")
                .short("C")
                .long("config")
                .value_name("FILE")
                .help("Set the configuration file")
                .takes_value(true)
                .required(true),
        )
        .arg(
            Arg::with_name("start")
                .long("start")
                .help("The start file id to GC")
                .default_value("0"),
        )
        .get_matches();
    let config_path = matches.value_of_os("config").unwrap();
    let start_after = matches
        .value_of("start")
        .map(|s| u64::from_str_radix(s, 10).unwrap_or(0))
        .unwrap_or(0);
    let result = std::fs::read(PathBuf::from(config_path));
    if result.is_err() {
        error!("failed to read config file {:?}", result.unwrap_err());
        return;
    }
    let data = result.unwrap();
    let config: Config = toml::from_slice(&data).unwrap();
    let security_mgr = Arc::new(
        SecurityManager::new(&config.security)
            .unwrap_or_else(|e| panic!("failed to create security manager: {:?}", e)),
    );
    let env = Arc::new(EnvBuilder::new().cq_count(1).build());
    let pd_client = RpcClient::new(&config.pd, Some(env), security_mgr)
        .unwrap_or_else(|e| panic!("failed to create rpc client: {:?}", e));
    let s3fs = S3FS::new(
        config.dfs.prefix,
        config.dfs.s3_endpoint,
        config.dfs.s3_key_id,
        config.dfs.s3_secret_key,
        config.dfs.s3_region,
        config.dfs.s3_bucket,
    );
    let mut gc_worker = GcWorker::new(pd_client, s3fs);
    gc_worker.collect_valid_files();
    gc_worker.remove_garbage_files(start_after);
}

struct GcWorker {
    pd: RpcClient,
    s3fs: S3FS,
    valid_files: HashSet<u64>,
}

impl GcWorker {
    fn new(pd: RpcClient, s3fs: S3FS) -> Self {
        Self {
            pd,
            s3fs,
            valid_files: HashSet::default(),
        }
    }

    fn collect_valid_files(&mut self) {
        let all_stores = self
            .pd
            .get_all_stores(true)
            .unwrap_or_else(|e| panic!("failed get all stores {:?}", e));
        let start_time = Instant::now();
        let stores_len = all_stores.len();
        let (tx, rx) = std::sync::mpsc::sync_channel(stores_len);
        for store in all_stores {
            let tx = tx.clone();
            self.s3fs.get_runtime().spawn(async move {
                tx.send(Self::get_store_files(store).await).unwrap();
            });
        }
        for _ in 0..stores_len {
            let store_files_ids = rx.recv().unwrap();
            for (_, region_file_ids) in store_files_ids {
                self.valid_files.extend(region_file_ids.into_iter());
            }
        }
        let elapsed = start_time.elapsed();
        info!(
            "collect {} valid files from {} stores in {:?}",
            self.valid_files.len(),
            stores_len,
            elapsed
        );
        // If all peers of a region are moved during the collection, it is possible that some files
        // are not collected, cause data lost.
        // As it takes time to move peer, we concurrently collect the store files to make the the
        // collection faster and assume it takes at least 30s to move all peers.
        assert!(elapsed < Duration::from_secs(30));
    }

    async fn get_store_files(store: Store) -> Vec<(u64, Vec<u64>)> {
        let uri =
            Uri::from_str(&format!("http://{}/kvengine/files", &store.status_address)).unwrap();
        let client = hyper::Client::new();
        let resp = client.get(uri).await.unwrap();
        let body = hyper::body::to_bytes(resp.into_body()).await.unwrap();
        serde_json::from_slice(body.chunk()).unwrap()
    }

    fn remove_garbage_files(&self, mut start_after: u64) {
        info!("start remove garbage files after {}", start_after);
        loop {
            let s3fs = self.s3fs.clone();
            let (files, has_more) = self
                .s3fs
                .get_runtime()
                .block_on(s3fs.list(start_after))
                .unwrap();
            info!("listed {} files", files.len());
            for &file_id in &files {
                if !self.valid_files.contains(&file_id) {
                    // Remove the files one by one to prevent reach API rate limit.
                    self.remove_garbage_file(file_id);
                }
            }
            if !has_more || files.is_empty() {
                break;
            }
            start_after = *files.last().unwrap();
        }
        info!("finished");
    }

    fn remove_garbage_file(&self, id: u64) {
        let opts = dfs::Options::new(0, 0);
        let s3fs = self.s3fs.clone();
        self.s3fs.get_runtime().block_on(async move {
            if !s3fs.is_removed(id).await {
                s3fs.remove(id, opts).await;
            }
        });
        info!("removed {}", id);
    }
}

fn init_logger() {
    use slog::Drain;
    let decorator = slog_term::PlainDecorator::new(std::io::stdout());
    let drain = slog_term::CompactFormat::new(decorator).build();
    let drain = std::sync::Mutex::new(drain).fuse();
    let logger = slog::Logger::root(drain, slog::o!());
    slog_global::set_global(logger);
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, Default)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct Config {
    pub pd: pd_client::Config,
    pub security: SecurityConfig,
    pub dfs: DFSConfig,
}
