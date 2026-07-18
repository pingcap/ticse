// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    error::Error,
    io::{self, BufWriter, Write},
    time::Instant,
};

use clap::Args;
use cloud_encryption::{MasterKey, MasterKeyConfig};
use engine_traits::GetObjectOptions;
use kvengine::dfs::{DFSConfig, Dfs, new_dfs_from_config};
use kvenginepb::PackedBackup;
use native_br::packed_reader::{PackedBackupReader, PackedScanStats};
use protobuf::Message;
use tikv_util::info;
use url::Url;

#[path = "dumper_observability.rs"]
mod observability;

use observability::{DumperObservedWriter, DumperRunObservation, emit_dumper_scan_stage};

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

#[derive(Args)]
/// Stream one raw KV range from a packed backup, then exit.
pub struct DumperArgs {
    /// Exact packed backup metadata URL. S3 URLs accept endpoint, access-key,
    /// secret-access-key, and region query parameters.
    #[clap(long)]
    pub metadata_url: String,

    /// Inclusive TiDB inner key, encoded as hexadecimal without an API V2
    /// keyspace prefix.
    #[clap(long)]
    pub start_key_hex: String,

    /// Exclusive TiDB inner key, encoded as hexadecimal without an API V2
    /// keyspace prefix.
    #[clap(long)]
    pub end_key_hex: String,

    /// Decrypt legacy-encrypted content using the CSE_MASTER_KEY_* environment
    /// configuration.
    #[clap(long)]
    pub legacy_encryption: bool,
}

struct PackedSource {
    config: DFSConfig,
    metadata_key: String,
}

/// Stream one packed-backup range as repeated
/// `(u32_le key_len, u32_le value_len, key, value)` frames. Clean process EOF
/// terminates the stream.
pub fn execute_dumper(args: DumperArgs) -> Result<()> {
    let total_started = Instant::now();
    let mut observation = DumperRunObservation::new(total_started);
    let result = execute_dumper_inner(&args, total_started, &mut observation);
    observation.finish(&args, result.as_ref().err().map(|err| format!("{err:?}")));
    result
}

fn execute_dumper_inner(
    args: &DumperArgs,
    total_started: Instant,
    observation: &mut DumperRunObservation,
) -> Result<()> {
    let (start_key, end_key) = decode_range(&args.start_key_hex, &args.end_key_hex)?;
    observation.range_start = format_log_key(&start_key);
    observation.range_end = format_log_key(&end_key);
    observation.set_stage("parse_source");
    let source = parse_source(&args.metadata_url)?;
    observation.metadata_key.clone_from(&source.metadata_key);
    info!(
        "starting packed dumper scan";
        "metadata_key" => source.metadata_key.clone(),
        "range_start" => observation.range_start.clone(),
        "range_end" => observation.range_end.clone(),
        "legacy_encryption" => args.legacy_encryption,
    );

    let metadata_dfs = new_dfs_from_config(source.config.clone());
    observation.set_stage("load_manifest");
    let manifest_load_started = Instant::now();
    let manifest_result = load_manifest(metadata_dfs.as_ref(), &source.metadata_key);
    observation.manifest_load_duration = manifest_load_started.elapsed();
    let (packed, manifest_bytes) = manifest_result?;
    observation.record_manifest(&packed, manifest_bytes);

    observation.set_stage("load_legacy_key");
    let legacy_key_load_started = Instant::now();
    let legacy_key_result = load_legacy_master_key(metadata_dfs.as_ref(), args.legacy_encryption);
    observation.legacy_key_load_duration = legacy_key_load_started.elapsed();
    let legacy_master_key = legacy_key_result?;

    let mut content_config = source.config;
    if !packed.content_bucket.is_empty() {
        content_config.s3_bucket.clone_from(&packed.content_bucket);
    }
    let content_dfs = new_dfs_from_config(content_config);
    observation.set_stage("init_reader");
    let reader_init_started = Instant::now();
    let reader_result = PackedBackupReader::new(&packed, content_dfs, legacy_master_key);
    observation.reader_init_duration = reader_init_started.elapsed();
    let reader = reader_result?;

    let stdout = io::stdout();
    let mut output = BufWriter::with_capacity(
        256 * 1024,
        DumperObservedWriter::new(stdout.lock(), total_started),
    );
    observation.set_stage("scan");
    let scan_started = Instant::now();
    let mut first_row_produced_latency = None;
    let mut scan_first_row_latency = None;
    let mut emitted_rows = 0u64;
    let mut emitted_key_bytes = 0u64;
    let mut emitted_value_bytes = 0u64;
    let mut scan_stage = "";
    let mut scan_shard_id = 0u64;
    let mut scan_shard_ver = 0u64;
    let mut scan_stats = PackedScanStats::default();
    let scan_result = metadata_dfs
        .get_runtime()
        .block_on(reader.scan_range_observed(
            &start_key,
            &end_key,
            &mut scan_stats,
            |key, value| {
                write_row(&mut output, key, value)?;
                if first_row_produced_latency.is_none() {
                    first_row_produced_latency = Some(total_started.elapsed());
                    scan_first_row_latency = Some(scan_started.elapsed());
                }
                emitted_rows += 1;
                emitted_key_bytes += key.len() as u64;
                emitted_value_bytes += value.len() as u64;
                Ok(())
            },
            |stage, shard_id, shard_ver| {
                scan_stage = stage.as_str();
                scan_shard_id = shard_id;
                scan_shard_ver = shard_ver;
                emit_dumper_scan_stage(stage, shard_id, shard_ver);
            },
        ));
    observation.scan_duration = scan_started.elapsed();
    observation.first_row_produced_latency = first_row_produced_latency;
    observation.scan_stage = scan_stage;
    observation.scan_shard_id = scan_shard_id;
    observation.scan_shard_ver = scan_shard_ver;
    observation.record_writer(output.get_ref());
    observation.scan = scan_stats;
    if let Err(err) = scan_result {
        observation.scan.rows = observation.scan.rows.max(emitted_rows);
        observation.scan.key_bytes = observation.scan.key_bytes.max(emitted_key_bytes);
        observation.scan.value_bytes = observation.scan.value_bytes.max(emitted_value_bytes);
        observation.scan.first_row_latency = observation
            .scan
            .first_row_latency
            .or(scan_first_row_latency);
        return Err(err.into());
    }
    observation.scan_completed = true;
    observation.set_stage("flush_stdout");
    let flush_started = Instant::now();
    let flush_result = output.flush();
    observation.flush_duration = flush_started.elapsed();
    observation.record_writer(output.get_ref());
    flush_result?;
    observation.set_stage("complete");
    Ok(())
}

fn format_log_key(key: &[u8]) -> String {
    const MAX_LOG_KEY_BYTES: usize = 32;
    let prefix_len = key.len().min(MAX_LOG_KEY_BYTES);
    let prefix = hex::encode(&key[..prefix_len]);
    if key.len() > MAX_LOG_KEY_BYTES {
        format!("{prefix}...({} bytes)", key.len())
    } else {
        prefix
    }
}

fn load_legacy_master_key(dfs: &dyn Dfs, enabled: bool) -> Result<MasterKey> {
    if !enabled {
        return Ok(MasterKey::new(&[]));
    }
    let mut config = MasterKeyConfig::default();
    config.override_from_env();
    let master_key = dfs
        .get_runtime()
        .block_on(config.decrypt())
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

fn load_manifest(dfs: &dyn Dfs, metadata_key: &str) -> Result<(PackedBackup, usize)> {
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
    Ok((packed, data.len()))
}

fn decode_range(start_key_hex: &str, end_key_hex: &str) -> Result<(Vec<u8>, Vec<u8>)> {
    let start_key = hex::decode(start_key_hex).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid --start-key-hex: {err}"),
        )
    })?;
    let end_key = hex::decode(end_key_hex).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid --end-key-hex: {err}"),
        )
    })?;
    if start_key.is_empty() || end_key.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "CSE dumper range keys must not be empty",
        )
        .into());
    }
    if start_key >= end_key {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "CSE dumper start key must be less than end key",
        )
        .into());
    }
    Ok((start_key, end_key))
}

fn write_row(output: &mut impl Write, key: &[u8], value: &[u8]) -> io::Result<()> {
    let key_len = u32::try_from(key.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "packed row key exceeds 4 GiB"))?;
    let value_len = u32::try_from(value.len()).map_err(|_| {
        io::Error::new(io::ErrorKind::InvalidData, "packed row value exceeds 4 GiB")
    })?;
    write_u32(output, key_len)?;
    write_u32(output, value_len)?;
    output.write_all(key)?;
    output.write_all(value)
}

fn write_u32(output: &mut impl Write, value: u32) -> io::Result<()> {
    output.write_all(&value.to_le_bytes())
}

fn parse_source(raw: &str) -> Result<PackedSource> {
    let url = Url::parse(raw).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid packed backup metadata URL: {err}"),
        )
    })?;
    let mut config = DFSConfig::default();
    config.override_from_env();
    config.read_only = true;

    let metadata_key = match url.scheme() {
        "s3" => {
            config.s3_bucket = required_host(&url, "S3 bucket")?.to_owned();
            trimmed_path(&url)?
        }
        "http" | "https" => {
            config.s3_endpoint = format!(
                "{}://{}",
                url.scheme(),
                required_host_with_port(&url, "object-store endpoint")?
            );
            let path = trimmed_path(&url)?;
            let (bucket, key) = path.split_once('/').ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "HTTP packed backup URL must include /<bucket>/<metadata-key>",
                )
            })?;
            config.s3_bucket = bucket.to_owned();
            key.to_owned()
        }
        scheme => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("unsupported packed backup URL scheme {scheme:?}"),
            )
            .into());
        }
    };

    if !url.username().is_empty() {
        config.s3_key_id = url.username().to_owned();
    }
    if let Some(password) = url.password() {
        config.s3_secret_key = password.to_owned();
    }
    for (name, value) in url.query_pairs() {
        match name.as_ref() {
            "endpoint" => config.s3_endpoint = value.into_owned(),
            "access-key" => config.s3_key_id = value.into_owned(),
            "secret-access-key" => config.s3_secret_key = value.into_owned(),
            "region" => config.s3_region = value.into_owned(),
            // Accepted for compatibility with TiDB object-store URLs. CSE
            // infers path style from endpoints with an explicit port.
            "force-path-style" => {}
            _ => {}
        }
    }
    if config.s3_region.is_empty() {
        config.s3_region = "us-east-1".to_owned();
    }
    Ok(PackedSource {
        config,
        metadata_key,
    })
}

fn required_host<'a>(url: &'a Url, description: &str) -> Result<&'a str> {
    url.host_str().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("packed backup URL has no {description}"),
        )
        .into()
    })
}

fn required_host_with_port(url: &Url, description: &str) -> Result<String> {
    let host = required_host(url, description)?;
    Ok(match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    })
}

fn trimmed_path(url: &Url) -> Result<String> {
    let path = url.path().trim_matches('/');
    if path.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "packed backup URL does not name a metadata object",
        )
        .into());
    }
    Ok(path.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metadata_urls_map_to_read_only_dfs_sources() {
        let cases = [
            (
                "s3://bucket/path/to/meta?endpoint=http%3A%2F%2Flocalhost%3A9000&access-key=user&secret-access-key=pass&region=test",
                "bucket",
                "path/to/meta",
                "http://localhost:9000",
                "user",
                "pass",
            ),
            (
                "http://user:pass@localhost:9000/bucket/path/to/meta",
                "bucket",
                "path/to/meta",
                "http://localhost:9000",
                "user",
                "pass",
            ),
        ];
        for (raw, bucket, key, endpoint, access_key, secret_key) in cases {
            let source = parse_source(raw).unwrap();
            assert!(source.config.read_only);
            assert_eq!(source.config.s3_bucket, bucket);
            assert_eq!(source.metadata_key, key);
            assert_eq!(source.config.s3_endpoint, endpoint);
            assert_eq!(source.config.s3_key_id, access_key);
            assert_eq!(source.config.s3_secret_key, secret_key);
        }
        assert!(parse_source("file:///tmp/packed.meta").is_err());
        assert!(parse_source("http://localhost:9000/bucket").is_err());
    }

    #[test]
    fn dumper_ranges_are_hex_encoded_non_empty_and_ordered() {
        assert_eq!(decode_range("6d", "6e").unwrap(), (vec![b'm'], vec![b'n']));
        for (start, end) in [
            ("", "01"),
            ("01", ""),
            ("zz", "02"),
            ("02", "01"),
            ("01", "01"),
        ] {
            assert!(
                decode_range(start, end).is_err(),
                "accepted [{start},{end})"
            );
        }
    }
}
