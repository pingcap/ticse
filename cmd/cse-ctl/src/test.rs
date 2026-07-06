// Copyright 2024 PingCAP, Inc.

use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use clap::{Args, Subcommand};
use engine_traits::GetObjectOptions;
use futures::io::Cursor;
use kvengine::dfs::{
    DFSConfig, Dfs, KVENGINE_DFS_REQUEST_COUNTER, KVENGINE_DFS_REQUEST_COUNTER_VEC, S3Fs,
    UploadOptions, new_dfs_from_config,
};
use rand::{RngCore, thread_rng};
use sha2::{Digest, Sha256};
use tikv_util::{config::ReadableSize, error, info, warn};

#[derive(Args)]
pub struct TestArgs {
    #[clap(subcommand)]
    command: TestCommands,
}

#[derive(Subcommand)]
enum TestCommands {
    BurnCpus(BurnCpusArgs),
    S3Permission(S3PermissionArgs),
    UploadRandomFile(UploadRandomFileArgs),
}

#[derive(Args)]
pub struct BurnCpusArgs {
    /// The number of CPUs to burn.
    #[clap(long, default_value_t = 1)]
    pub cpus: usize,
    /// The burn duration in seconds.
    #[clap(long, default_value_t = 1)]
    pub seconds: usize,
}

#[derive(Args)]
pub struct S3PermissionArgs {
    /// The duration in seconds.
    #[clap(long, default_value_t = 0)]
    pub seconds: usize,

    /// The path of the config file.
    #[clap(long, default_value = "")]
    pub prefix: String,
    /// The path of the config file.
    #[clap(long)]
    pub read_only: bool,
}

#[derive(Args)]
pub struct UploadRandomFileArgs {
    /// The path of the config file.
    #[clap(long)]
    pub config: Option<PathBuf>,

    /// The random file size.
    #[clap(long)]
    pub size: ReadableSize,

    /// Multipart upload concurrency.
    #[clap(long = "upload.concurrency", default_value_t = 8)]
    pub upload_concurrency: usize,

    /// Multipart upload part size.
    #[clap(long = "upload.multipart-size", default_value = "256MiB")]
    pub upload_part_size: ReadableSize,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, Default)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct S3Config {
    pub dfs: DFSConfig,
}

const DFS_REQUEST_TYPES: &[&str] = &[
    "get",
    "put",
    "delete",
    "list",
    "head",
    "copy",
    "get_tagging",
    "create_multipart_upload",
    "upload_part",
    "complete_multipart_upload",
    "abort_multipart_upload",
];

const DFS_FILE_TYPES: &[&str] = &["sst", "txn", "schema", "col", "blob", "vec", "unknown"];

struct DfsRequestCountSnapshot {
    counts: Vec<(&'static str, u64)>,
}

impl DfsRequestCountSnapshot {
    fn new() -> Self {
        KVENGINE_DFS_REQUEST_COUNTER.flush();
        let counts = DFS_REQUEST_TYPES
            .iter()
            .map(|request_type| (*request_type, dfs_request_count(request_type)))
            .collect();
        Self { counts }
    }

    fn diff(&self) -> Vec<(&'static str, u64)> {
        let current = Self::new();
        self.counts
            .iter()
            .zip(current.counts)
            .map(|((request_type, old_count), (_, new_count))| {
                (*request_type, new_count.saturating_sub(*old_count))
            })
            .collect()
    }
}

struct AwsRequestCountLogger {
    start: DfsRequestCountSnapshot,
}

impl AwsRequestCountLogger {
    fn new() -> Self {
        Self {
            start: DfsRequestCountSnapshot::new(),
        }
    }
}

impl Drop for AwsRequestCountLogger {
    fn drop(&mut self) {
        let counts = self
            .start
            .diff()
            .into_iter()
            .map(|(request_type, count)| format!("{} {}", request_type, count))
            .collect::<Vec<_>>()
            .join(", ");
        info!("AWS request counts: {}", counts);
    }
}

pub fn execute_test(args: TestArgs) {
    match args.command {
        TestCommands::BurnCpus(args) => {
            execute_burn_cpus(args);
        }
        TestCommands::S3Permission(args) => {
            execute_s3_read_write(args);
        }
        TestCommands::UploadRandomFile(args) => {
            execute_upload_random_file(args);
        }
    }
}

fn load_s3_config(path: Option<&Path>) -> Option<S3Config> {
    let mut config = S3Config::default();
    if let Some(path) = path {
        if !path.exists() {
            error!("config file not found: {}", path.display());
            return None;
        }
        let data = match std::fs::read(path) {
            Ok(data) => data,
            Err(err) => {
                error!("failed to read config file {}: {:?}", path.display(), err);
                return None;
            }
        };
        config = match toml::from_slice(&data) {
            Ok(config) => config,
            Err(err) => {
                error!("failed to parse config file {}: {:?}", path.display(), err);
                return None;
            }
        };
    }
    config.dfs.override_from_env();
    Some(config)
}

fn sha256_hex(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

fn dfs_request_count(request_type: &str) -> u64 {
    DFS_FILE_TYPES
        .iter()
        .map(|file_type| {
            KVENGINE_DFS_REQUEST_COUNTER_VEC
                .get_metric_with_label_values(&[request_type, file_type])
                .map(|counter| counter.get())
                .unwrap_or(0)
        })
        .sum()
}

fn execute_upload_random_file(args: UploadRandomFileArgs) {
    let Some(config) = load_s3_config(args.config.as_deref()) else {
        return;
    };
    let Ok(size) = usize::try_from(args.size.0) else {
        error!("size {} does not fit in usize", args.size.0);
        return;
    };
    if args.upload_concurrency == 0 {
        error!("upload.concurrency must be positive");
        return;
    }
    if args.upload_part_size.0 == 0 {
        error!("upload.multipart-size must be positive");
        return;
    }
    let Ok(part_size) = usize::try_from(args.upload_part_size.0) else {
        error!(
            "upload.multipart-size {} does not fit in usize",
            args.upload_part_size.0
        );
        return;
    };

    let mut data = vec![0; size];
    thread_rng().fill_bytes(&mut data);
    let expected_hash = sha256_hex(&data);
    let data = bytes::Bytes::from(data);
    let dfs = new_dfs_from_config(config.dfs);
    let _request_count_logger = AwsRequestCountLogger::new();
    let key = format!(
        "{}/cse-ctl/test/random-upload-{}.bin",
        dfs.get_prefix(),
        expected_hash
    );
    info!(
        "generated random file: key {}, size {}, sha256 {}",
        key, args.size.0, expected_hash
    );

    let runtime = dfs.get_runtime();
    let upload_options = UploadOptions::default()
        .with_upload_concurrency(args.upload_concurrency)
        .with_part_size(part_size);
    let upload_reader = Box::new(Cursor::new(data.clone()));
    if let Err(err) = runtime.block_on(dfs.upload(key.clone(), upload_reader, upload_options)) {
        error!("failed to upload random file {}: {:?}", key, err);
        return;
    }
    info!("uploaded random file: {}", key);

    let read_data = match runtime.block_on(dfs.get_object(
        key.clone(),
        key.clone(),
        GetObjectOptions::default(),
    )) {
        Ok(data) => data,
        Err(err) => {
            error!("failed to read random file {}: {:?}", key, err);
            return;
        }
    };
    let actual_hash = sha256_hex(&read_data);
    if read_data.len() != size || actual_hash != expected_hash {
        error!(
            "random file verification failed: key {}, expected size {}, actual size {}, expected sha256 {}, actual sha256 {}",
            key,
            size,
            read_data.len(),
            expected_hash,
            actual_hash
        );
        return;
    }
    info!(
        "verified random file: key {}, size {}, sha256 {}",
        key,
        read_data.len(),
        actual_hash
    );
}

fn execute_s3_read_write(args: S3PermissionArgs) {
    let mut config = S3Config::default();
    config.dfs.override_from_env();
    let prefix = if config.dfs.prefix.is_empty() {
        args.prefix.clone()
    } else {
        config.dfs.prefix.clone()
    };

    if !args.prefix.is_empty() && prefix != args.prefix {
        error!("args prefix and env prefix are not match");
        return;
    }

    config.dfs.prefix = prefix.clone();
    config.dfs.read_only = args.read_only;
    let s3fs = Arc::new(S3Fs::new_from_config(config.dfs));

    let start_time = Instant::now();
    let mut counter = 0;
    let runtime = s3fs.get_runtime();
    let mut start_after = String::new();
    let mut to_be_cleanup = HashSet::new();

    loop {
        // Stop condition
        if args.seconds != 0 && start_time.elapsed().as_secs() >= args.seconds as u64 {
            info!("Test duration reached: {} seconds", args.seconds);
            break;
        }

        if args.read_only {
            info!("Start to list objects from {}", start_after);
            let (files, _has_more) = match s3fs.list_objects(start_after.as_str(), None, None) {
                Ok(result) => result,
                Err(err) => {
                    error!("Failed to list objects: {:?}", err);
                    break;
                }
            };

            info!("Listed {} files", files.len());
            if files.is_empty() {
                info!("Finished listing files, start it over");
                start_after = String::new();
                std::thread::sleep(Duration::from_secs(3)); // Sleep to avoid tight loop or API throttling
                continue;
            }

            for file in &files {
                let key = &file.key;
                if let Err(err) = runtime.block_on(s3fs.get_object(
                    key.clone(),
                    key.clone(),
                    engine_traits::GetObjectOptions::default(),
                )) {
                    error!("Failed to get object {}: {:?}", key, err);
                }
            }
            start_after = files.last().unwrap().key.clone();
        } else {
            // READ-WRITE MODE
            if counter > 10 {
                counter = 0
            }
            let key = format!("{}/test_{}.txt", prefix, counter);
            let content = bytes::Bytes::from(format!("test content #{}", counter));

            match runtime.block_on(s3fs.put_object(key.clone(), content.clone(), key.clone())) {
                Ok(_) => {
                    info!("Uploaded object: {}", key);
                    to_be_cleanup.insert(key.clone());
                }

                Err(err) => {
                    error!("Failed to upload object: {:?}", err);
                    break;
                }
            }

            // Optional read-back verification
            match runtime.block_on(s3fs.get_object(
                key.clone(),
                key.clone(),
                engine_traits::GetObjectOptions::default(),
            )) {
                Ok(data) => {
                    if data != content {
                        warn!("Read content mismatch for key {}", key);
                    } else {
                        info!("Verified uploaded object: {}", key);
                    }
                }
                Err(err) => warn!("Failed to verify object: {:?}", err),
            }
        }

        counter += 1;
        std::thread::sleep(Duration::from_secs(3)); // Sleep to avoid tight loop or API throttling
    }

    if !to_be_cleanup.is_empty() {
        for key in to_be_cleanup {
            match runtime.block_on(s3fs.delete_object(key.clone(), key.clone())) {
                Ok(()) => info!("cleanup uploaded object: {}", key),
                Err(err) => warn!("Failed to verify object: {:?}", err),
            }
        }
    }

    info!(
        "S3 permission test completed after {} seconds",
        start_time.elapsed().as_secs()
    );
}

// TODO: support number of cpus in decimal.
fn execute_burn_cpus(args: BurnCpusArgs) {
    let run = Arc::new(AtomicBool::new(true));
    let mut handles = Vec::with_capacity(args.cpus);
    for _ in 0..args.cpus {
        let run = run.clone();
        let h = std::thread::spawn(move || {
            let mut count = 0u64;
            while run.load(Ordering::Relaxed) {
                for _ in 0..u16::MAX {
                    count = count.wrapping_add(1u64);
                }
            }
            count
        });
        handles.push(h);
    }

    std::thread::sleep(Duration::from_secs(args.seconds as u64));
    run.store(false, Ordering::Relaxed);

    let total: u64 = handles.into_iter().map(|h| h.join().unwrap()).sum();
    let avg = total as f64 / args.seconds as f64 / args.cpus as f64;
    println!("counter: {total}, avg (per cpu x second): {avg}");
}
