// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    error::Error,
    io::{self, BufReader, BufWriter, Read, Write},
};

use clap::Args;
use engine_traits::GetObjectOptions;
use kvengine::dfs::{DFSConfig, Dfs, new_dfs_from_config};
use kvenginepb::PackedBackup;
use native_br::packed_reader::{PackedBackupReader, PackedDatabaseSchema};
use protobuf::Message;
use serde_json::Value;
use url::Url;

const PROTOCOL_MAGIC: &[u8] = b"CSEDUMP\0\x01";
const REQUEST_CLOSE: u8 = 0;
const REQUEST_SCHEMA: u8 = 1;
const REQUEST_SCAN: u8 = 2;

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

#[derive(Args)]
/// Stream packed-backup schema and visible TiDB rows to Dumpling.
pub struct DumperArgs {
    /// Exact packed backup metadata URL. S3 URLs accept endpoint, access-key,
    /// secret-access-key, and region query parameters.
    #[clap(long)]
    pub metadata_url: String,
}

#[derive(Serialize)]
struct SchemaManifest {
    version: u32,
    cluster_id: u64,
    keyspace_id: u32,
    read_ts: u64,
    databases: Vec<DatabaseManifest>,
}

#[derive(Serialize)]
struct DatabaseManifest {
    database: Value,
    tables: Vec<Value>,
}

struct PackedSource {
    config: DFSConfig,
    metadata_key: String,
}

/// Run the long-lived binary protocol used by Dumpling workers.
///
/// The server writes `PROTOCOL_MAGIC` once. Requests arrive on stdin as one
/// opcode. A schema response is one length-prefixed JSON document. A scan
/// request additionally carries `u32 count` and `count` little-endian `i64`
/// physical table IDs; its response is a sequence of
/// `(u32 key_len, u32 value_len, key, value)` records terminated by two zero
/// lengths. No table rows are text encoded or buffered as a whole table.
pub fn execute_dumper(args: DumperArgs) -> Result<()> {
    let source = parse_source(&args.metadata_url)?;
    let metadata_dfs = new_dfs_from_config(source.config.clone());
    let packed = load_manifest(metadata_dfs.as_ref(), &source.metadata_key)?;

    let mut content_config = source.config;
    if !packed.content_bucket.is_empty() {
        content_config.s3_bucket.clone_from(&packed.content_bucket);
    }
    let content_dfs = new_dfs_from_config(content_config);
    let reader = PackedBackupReader::new(&packed, content_dfs)?;

    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut input = BufReader::new(stdin.lock());
    let mut output = BufWriter::with_capacity(256 * 1024, stdout.lock());
    output.write_all(PROTOCOL_MAGIC)?;
    output.flush()?;

    loop {
        let mut request = [0_u8; 1];
        match input.read_exact(&mut request) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(err) => return Err(err.into()),
        }
        match request[0] {
            REQUEST_CLOSE => return Ok(()),
            REQUEST_SCHEMA => {
                let databases = metadata_dfs.get_runtime().block_on(reader.load_schema())?;
                write_schema_manifest(&mut output, &packed, databases)?;
                output.flush()?;
            }
            REQUEST_SCAN => {
                let table_ids = read_table_ids(&mut input)?;
                metadata_dfs.get_runtime().block_on(
                    reader.scan_tables(&table_ids, |key, value| write_row(&mut output, key, value)),
                )?;
                write_u32(&mut output, 0)?;
                write_u32(&mut output, 0)?;
                output.flush()?;
            }
            opcode => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unsupported CSE dumper request opcode {opcode}"),
                )
                .into());
            }
        }
    }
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

fn write_schema_manifest(
    output: &mut impl Write,
    packed: &PackedBackup,
    databases: Vec<PackedDatabaseSchema>,
) -> Result<()> {
    let databases = databases
        .into_iter()
        .map(|database| DatabaseManifest {
            database: database.database,
            tables: database.tables,
        })
        .collect();
    let manifest = SchemaManifest {
        version: 1,
        cluster_id: packed.cluster_id,
        keyspace_id: packed.keyspace_id,
        read_ts: packed.backup_ts,
        databases,
    };
    let data = serde_json::to_vec(&manifest)?;
    write_u32(output, u32::try_from(data.len())?)?;
    output.write_all(&data)?;
    Ok(())
}

fn read_table_ids(input: &mut impl Read) -> Result<Vec<i64>> {
    let count = read_u32(input)? as usize;
    if count == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "CSE dumper scan requires at least one physical table ID",
        )
        .into());
    }
    let mut table_ids = Vec::with_capacity(count);
    for _ in 0..count {
        let mut bytes = [0_u8; 8];
        input.read_exact(&mut bytes)?;
        table_ids.push(i64::from_le_bytes(bytes));
    }
    Ok(table_ids)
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

fn read_u32(input: &mut impl Read) -> io::Result<u32> {
    let mut bytes = [0_u8; 4];
    input.read_exact(&mut bytes)?;
    Ok(u32::from_le_bytes(bytes))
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
}
