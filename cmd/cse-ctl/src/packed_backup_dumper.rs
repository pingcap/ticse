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

use std::{
    error::Error,
    io,
    path::{Component, Path, PathBuf},
};

use clap::Args;
use cloud_encryption::{MasterKey, MasterKeyConfig};
use engine_traits::GetObjectOptions;
use kvengine::dfs::{DFSConfig, Dfs, new_dfs_from_config};
use kvenginepb::PackedBackup;
use native_br::packed_reader::{
    DEFAULT_PACKED_SCAN_CONCURRENCY, PackedBackupReader, PackedReaderConfig,
    http::PackedReaderHttpServer,
};
use protobuf::Message;
use tikv_util::config::{AbsoluteOrPercentSize, ReadableDuration};

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

#[derive(Args)]
/// Serve raw KV scans from one packed backup over an HTTP Unix socket.
pub struct PackedBackupDumperArgs {
    /// Packed backup metadata path as
    /// `<bucket-or-container>/<meta-object-key>`. Configure DFS through the
    /// DFS_* environment variables.
    #[clap(long)]
    pub metadata_url: String,

    /// Listen for HTTP requests on this Unix socket.
    #[clap(long)]
    pub unix_socket: PathBuf,

    /// Decrypt legacy-encrypted content using the CSE_MASTER_KEY_* environment
    /// configuration.
    #[clap(long)]
    pub legacy_encryption: bool,

    /// MVCC timestamp to export. It must be between the packed backup's
    /// `safe_ts` and `backup_ts`, inclusive. Defaults to `backup_ts`.
    #[clap(long)]
    pub snapshot: Option<u64>,

    /// Number of worker threads in the dedicated scan runtime.
    /// This limits parallel execution, not the number of live snapshots.
    #[clap(long, default_value_t = DEFAULT_PACKED_SCAN_CONCURRENCY)]
    pub scan_concurrency: usize,

    /// Hard upper bound on heap-resident SST bytes held by scans, written as an
    /// absolute size (e.g. "10GiB") or a percentage of total memory (e.g.
    /// "80%").
    #[clap(long, default_value = "80%")]
    pub strict_file_memory_quota: AbsoluteOrPercentSize,

    /// Max time a file read waits for `--strict-file-memory-quota` before the
    /// scan fails.
    #[clap(long, default_value_t = ReadableDuration::secs(2))]
    pub strict_file_memory_quota_wait_timeout: ReadableDuration,
}

/// Serve packed-backup ranges as repeated
/// `(u32_le key_len, u32_le value_len, key, value)` frames.
pub fn execute_packed_backup_dumper(args: PackedBackupDumperArgs) -> Result<()> {
    let server = initialize_server(&args)?;
    serve(server, args.unix_socket)
}

pub(super) fn serve(server: PackedReaderHttpServer, socket: PathBuf) -> Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .thread_name("packed-http")
        .enable_all()
        .build()?;
    runtime.block_on(async move {
        tokio::select! {
            result = server.serve_unix_socket(socket) => result,
            result = shutdown_signal() => result,
        }
    })?;
    Ok(())
}

async fn shutdown_signal() -> io::Result<()> {
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        _ = interrupt.recv() => Ok(()),
        _ = terminate.recv() => Ok(()),
    }
}

fn initialize_server(args: &PackedBackupDumperArgs) -> Result<PackedReaderHttpServer> {
    if args.scan_concurrency == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--scan-concurrency must be greater than zero",
        )
        .into());
    }
    let mut config = DFSConfig::default();
    config.override_from_env();
    config.read_only = true;
    let dfs = new_dfs_from_config(config);
    let metadata_key = metadata_object_key(&args.metadata_url, &dfs.get_storage_name())?;
    let packed = load_manifest(dfs.as_ref(), metadata_key)?;
    let legacy_master_key = load_legacy_master_key(dfs.as_ref(), args.legacy_encryption)?;
    let config = PackedReaderConfig {
        strict_file_memory_quota: args.strict_file_memory_quota,
        strict_file_memory_quota_wait_timeout: args.strict_file_memory_quota_wait_timeout,
    };
    let reader = PackedBackupReader::new(&packed, dfs, legacy_master_key, args.snapshot, config)?;
    Ok(PackedReaderHttpServer::new(reader, args.scan_concurrency)?)
}

/// Resolve the optional process-wide legacy key for offline backup readers.
pub fn load_legacy_master_key(dfs: &dyn Dfs, enabled: bool) -> Result<MasterKey> {
    if !enabled {
        return Ok(MasterKey::new(&[]));
    }
    let mut config = MasterKeyConfig::default();
    config.override_from_env();
    let master_key = dfs
        .get_runtime()
        .block_on(config.decrypt(true))
        .map_err(|err| io::Error::other(format!("decrypt legacy master key: {err}")))?;
    if !master_key.is_valid() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--legacy-encryption requires CSE_MASTER_KEY_* environment configuration",
        )
        .into());
    }
    Ok(master_key)
}

fn load_manifest(dfs: &dyn Dfs, metadata_key: &str) -> Result<PackedBackup> {
    let data = dfs.get_runtime().block_on(dfs.get_object(
        metadata_key.to_owned(),
        metadata_key.to_owned(),
        GetObjectOptions::default(),
    ))?;
    let mut packed = PackedBackup::default();
    packed.merge_from_bytes(&data).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("decode packed backup metadata {metadata_key}: {err}"),
        )
    })?;
    Ok(packed)
}

fn metadata_object_key<'a>(metadata_path: &'a str, storage_name: &str) -> Result<&'a str> {
    let is_relative_path = !metadata_path.is_empty()
        && !metadata_path.contains("://")
        && !metadata_path.contains('?')
        && !metadata_path.contains('#')
        && Path::new(metadata_path)
            .components()
            .all(|component| matches!(component, Component::Normal(_)));
    if !is_relative_path {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--metadata-url must use the relative path format \
             <bucket-or-container>/<meta-object-key>",
        )
        .into());
    }

    let Some((path_storage_name, object_key)) = metadata_path.split_once('/') else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--metadata-url must use the relative path format \
             <bucket-or-container>/<meta-object-key>",
        )
        .into());
    };
    if object_key.is_empty() || object_key.starts_with('/') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--metadata-url must contain a non-empty relative metadata object key",
        )
        .into());
    }
    if path_storage_name != storage_name {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "--metadata-url storage {path_storage_name:?} does not match configured DFS \
                 storage {storage_name:?}"
            ),
        )
        .into());
    }
    Ok(object_key)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metadata_url_uses_cloud_worker_exotic_path_format() {
        for (path, expected_key) in [
            ("bucket/backup.meta", "backup.meta"),
            (
                "bucket/prefix/packed_backup/backup.meta",
                "prefix/packed_backup/backup.meta",
            ),
        ] {
            assert_eq!(metadata_object_key(path, "bucket").unwrap(), expected_key);
        }
        for path in [
            "",
            "backup.meta",
            "/bucket/backup.meta",
            "bucket/",
            "bucket//backup.meta",
            "./bucket/backup.meta",
            "../bucket/backup.meta",
            "bucket/packed/../backup.meta",
            "s3://bucket/backup.meta",
            "https://localhost/bucket/backup.meta",
            "bucket/backup.meta?region=test",
            "bucket/backup.meta#fragment",
        ] {
            assert!(
                metadata_object_key(path, "bucket").is_err(),
                "accepted {path:?}"
            );
        }
        let error = metadata_object_key("other/backup.meta", "bucket").unwrap_err();
        assert!(
            error
                .to_string()
                .contains("does not match configured DFS storage")
        );
    }

    #[test]
    fn packed_backup_dumper_rejects_zero_scan_concurrency_before_loading_dfs() {
        let err = execute_packed_backup_dumper(PackedBackupDumperArgs {
            metadata_url: "bucket/backup.meta".to_owned(),
            unix_socket: PathBuf::from("/tmp/cse-packed-test.sock"),
            legacy_encryption: false,
            snapshot: None,
            scan_concurrency: 0,
            strict_file_memory_quota: AbsoluteOrPercentSize::Percent(80.0),
            strict_file_memory_quota_wait_timeout: ReadableDuration::secs(2),
        })
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("--scan-concurrency must be greater than zero")
        );
    }
}
