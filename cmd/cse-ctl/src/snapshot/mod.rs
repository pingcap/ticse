// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

mod codec;
mod source;

use std::{
    error::Error,
    fs::{self, File, OpenOptions},
    io::{self, BufWriter, Write},
    path::{Path, PathBuf},
};

use clap::{Args, Subcommand};
use codec::{Encoder, for_each_record, invalid};
use futures::TryStreamExt;
use kvengine::dfs::new_dfs_from_config;
use kvenginepb::PackedBackup;
use native_br::packed_reader::{PackedBackupReader, PackedReaderConfig};
use protobuf::Message;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use source::parse_source;
use tikv_util::config::{AbsoluteOrPercentSize, ReadableSize};

use crate::packed_backup_dumper::load_legacy_master_key;

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

#[derive(Args)]
pub struct SnapshotArgs {
    #[clap(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    Plan(TaskArgs),
    MaterializeRange(TaskArgs),
    /// Produce a language-independent codec fixture without a backup server.
    Fixture {
        #[clap(long)]
        output: PathBuf,
    },
}
#[derive(Args)]
struct TaskArgs {
    #[clap(long)]
    task_spec: PathBuf,
    /// Maximum packed-file memory retained by this export process.
    #[clap(long, default_value_t = 512)]
    file_memory_limit_mib: usize,
}

pub fn execute(args: SnapshotArgs) -> Result<()> {
    log_wrappers::set_redact_info_log(true);
    match args.command {
        Command::Fixture { output } => {
            let mut e = Encoder::new(
                File::create(output)?,
                &json!({"chunk_format_version":1,"job_id":"golden","snapshot_id":"golden","snapshot_ts":42,"range_id":"r0","attempt_id":"a0","plan_digest":"golden","physical_table_id":1,"chunk_seq":0,"compression":"none"}),
            )?;
            e.push(b"a", b"value-a")?;
            e.push(b"b", &[0, 1, 255])?;
            let (f, _) = e.finish()?;
            f.sync_all()?;
            Ok(())
        }
        Command::Plan(args) => run(args, true),
        Command::MaterializeRange(args) => run(args, false),
    }
}

fn field<'a>(v: &'a Value, name: &str) -> io::Result<&'a str> {
    v[name]
        .as_str()
        .ok_or_else(|| invalid(format!("missing string {name}")))
}
fn number(v: &Value, name: &str) -> io::Result<u64> {
    v[name]
        .as_u64()
        .ok_or_else(|| invalid(format!("missing integer {name}")))
}
fn key(v: &Value, name: &str) -> Result<Vec<u8>> {
    Ok(base64::decode(field(v, name)?)?)
}
fn read_json(p: &Path) -> Result<Value> {
    let f = File::open(p)?;
    if f.metadata()?.len() > 4 * 1024 * 1024 {
        return Err(invalid("task spec exceeds 4 MiB").into());
    }
    Ok(serde_json::from_reader(f)?)
}
fn immutable(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut f = OpenOptions::new().create_new(true).write(true).open(path)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    Ok(())
}
fn object_ref(path: &Path) -> Result<Value> {
    let mut f = File::open(path)?;
    let mut hash = Sha256::new();
    let size = io::copy(&mut f, &mut hash)?;
    Ok(json!({"uri":path.to_string_lossy(),"digest":format!("{:x}",hash.finalize()),"size":size}))
}

/// Hash exactly the bytes accepted by the writer, including partial writes.
/// Chunk publication still waits for flushing and syncing the underlying file.
struct ChecksumWriter<W> {
    inner: W,
    hash: Sha256,
    size: u64,
}

impl<W> ChecksumWriter<W> {
    fn new(inner: W) -> Self {
        Self {
            inner,
            hash: Sha256::new(),
            size: 0,
        }
    }
}

impl<W: Write> Write for ChecksumWriter<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let n = self.inner.write(bytes)?;
        self.hash.update(&bytes[..n]);
        self.size += n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

fn run(args: TaskArgs, planning: bool) -> Result<()> {
    let task = read_json(&args.task_spec)?;
    if number(&task, "protocol_version")? != 1 {
        return Err(invalid("unsupported protocol").into());
    }
    let spec = &task["spec"];
    let output = PathBuf::from(field(&task, "output_dir")?);
    fs::create_dir_all(&output)?;
    let source = parse_source(field(spec, "backup_uri")?)?;
    let dfs = new_dfs_from_config(source.config.clone());
    // Decode the same bytes whose checksum was verified; never hash a second
    // fetch that could differ from the manifest actually scanned.
    let bytes = dfs.get_runtime().block_on(dfs.get_object(
        source.metadata_key.clone(),
        source.metadata_key,
        Default::default(),
    ))?;
    if format!("{:x}", Sha256::digest(&bytes)) != field(spec, "backup_digest")? {
        return Err(invalid("backup manifest digest mismatch").into());
    }
    let mut packed = PackedBackup::default();
    packed.merge_from_bytes(&bytes)?;
    if packed.backup_ts != number(spec, "snapshot_ts")?
        || packed.keyspace_id as u64 != number(spec, "keyspace_id")?
    {
        return Err(invalid("backup timestamp/keyspace differs from frozen spec").into());
    }
    let master = load_legacy_master_key(
        dfs.as_ref(),
        task["legacy_encryption"].as_bool().unwrap_or(false),
    )?;
    let mut content = source.config;
    if !packed.content_bucket.is_empty() {
        content.s3_bucket = packed.content_bucket.clone();
    }
    if args.file_memory_limit_mib == 0 {
        return Err(invalid("file memory limit must be positive").into());
    }
    let file_memory_limit = args
        .file_memory_limit_mib
        .checked_mul(1024 * 1024)
        .ok_or_else(|| invalid("file memory limit exceeds usize"))?;
    let reader = PackedBackupReader::new(
        &packed,
        new_dfs_from_config(content),
        master,
        Some(packed.backup_ts),
        PackedReaderConfig {
            strict_file_memory_quota: AbsoluteOrPercentSize::Abs(ReadableSize(
                file_memory_limit as u64,
            )),
            ..PackedReaderConfig::default()
        },
    )?;
    let job = field(spec, "job_id")?;
    if planning {
        let spans = spec["selected_spans"]
            .as_array()
            .ok_or_else(|| invalid("selected_spans required"))?;
        let mut ranges = Vec::new();
        for span in spans {
            let start = key(span, "start_key")?;
            let end = key(span, "end_key")?;
            if start.is_empty() || start >= end {
                return Err(invalid("invalid selected span").into());
            }
            let table = number(span, "physical_table_id")?;
            for range in reader.shard_ranges(&start, &end)? {
                ranges.push(
                    json!({"range_id":format!("r{:08}",ranges.len()),"physical_table_id":table,
                    "start_key":base64::encode(&range.start),"end_key":base64::encode(&range.end)}),
                );
            }
        }
        let plan = json!({"protocol_version":1,"job_id":job,"snapshot_id":spec["snapshot_id"],"snapshot_ts":packed.backup_ts,"ranges":ranges});
        let path = output.join("plan.json");
        immutable(&path, &serde_json::to_vec(&plan)?)?;
        println!("{}", object_ref(&path)?);
        return Ok(());
    }
    let range = &task["range"];
    let start = key(range, "start_key")?;
    let end = key(range, "end_key")?;
    let table = number(range, "physical_table_id")?;
    let attempt = field(&task, "attempt_id")?;
    let range_id = field(range, "range_id")?;
    let plan_digest = field(&task, "plan_digest")?;
    let chunk_limit = task["chunk_bytes"].as_u64().unwrap_or(64 * 1024 * 1024);
    if !(1024 * 1024..=64 * 1024 * 1024).contains(&chunk_limit) {
        return Err(invalid("demo chunk_bytes must be 1–64 MiB").into());
    }
    let mut chunks = Vec::new();
    let mut encoder: Option<Encoder<ChecksumWriter<BufWriter<File>>>> = None;
    let mut chunk_payload = 0u64;
    let mut count = 0u64;
    let mut last = Vec::new();
    let mut current_path = PathBuf::new();
    let mut close_chunk = |encoder: Encoder<ChecksumWriter<BufWriter<File>>>,
                           path: &Path|
     -> io::Result<()> {
        let (mut writer, footer) = encoder.finish()?;
        writer.flush()?;
        writer.inner.get_ref().sync_all()?;
        let mut entry = json!({"uri":path.to_string_lossy(),"digest":format!("{:x}",writer.hash.finalize()),"size":writer.size});
        entry["kv_count"] = footer["kv_count"].clone();
        entry["logical_bytes"] = footer["logical_bytes"].clone();
        entry["first_key"] = footer["first_key"].clone();
        entry["last_key"] = footer["last_key"].clone();
        chunks.push(entry);
        if chunks.len() > 2048 {
            return Err(invalid("range has too many chunks"));
        }
        Ok(())
    };
    let mut seq = 0u64;
    // Consume one batch at a time. On a stream or encoder failure, dropping
    // the lazy scan releases its current shard; no candidate is published.
    let mut scan = reader.scan_range(&start, &end)?;
    dfs.get_runtime().block_on(async {
        while let Some(batch) = scan.try_next().await? {
            for_each_record(&batch.into_bytes(), |key, value| {
                if key < start.as_slice()
                    || key >= end.as_slice()
                    || (!last.is_empty() && key <= last.as_slice())
                {
                    return Err(invalid("reader key outside range or not increasing"));
                }
                if key.len() < 11
                    || key[0] != b't'
                    || &key[9..11] != b"_r"
                    || (u64::from_be_bytes(key[1..9].try_into().unwrap()) ^ (1u64 << 63)) != table
                {
                    return Err(invalid("reader returned non-row or wrong-table key"));
                }
                let size = (key.len() + value.len() + 8) as u64;
                // Leave enough room for bounded header/footer/block frames.
                if size + 128 * 1024 > chunk_limit {
                    return Err(invalid("record exceeds chunk budget"));
                }
                if encoder.is_some() && chunk_payload + size + 128 * 1024 > chunk_limit {
                    close_chunk(encoder.take().unwrap(), &current_path)?;
                    chunk_payload = 0;
                }
                if encoder.is_none() {
                    current_path = output.join(format!("chunk-{seq:06}.skv"));
                    let file = OpenOptions::new().write(true).create_new(true).open(&current_path)?;
                    encoder = Some(Encoder::new(ChecksumWriter::new(BufWriter::new(file)), &json!({"chunk_format_version":1,"compression":"none",
                        "job_id":job,"snapshot_id":spec["snapshot_id"],"snapshot_ts":packed.backup_ts,
                        "plan_digest":plan_digest,"range_id":range_id,"attempt_id":attempt,"physical_table_id":table,"chunk_seq":seq}))?);
                    seq += 1;
                }
                encoder.as_mut().unwrap().push(key, value)?;
                chunk_payload += size;
                count += 1;
                last = key.to_vec();
                Ok(())
            })?;
        }
        Ok::<(), Box<dyn Error + Send + Sync>>(())
    })?;
    drop(scan);
    if let Some(e) = encoder {
        close_chunk(e, &current_path)?;
    }
    let candidate = json!({"protocol_version":1,"job_id":job,"snapshot_id":spec["snapshot_id"],"snapshot_ts":packed.backup_ts,
        "plan_digest":plan_digest,"range":range,"attempt_id":attempt,"chunks":chunks,"kv_count":count});
    let bytes = serde_json::to_vec(&candidate)?;
    if bytes.len() > 1024 * 1024 {
        return Err(invalid("RangeExport exceeds 1 MiB").into());
    }
    let path = output.join("candidate.json");
    immutable(&path, &bytes)?;
    File::open(&output)?.sync_all()?;
    println!("{}", object_ref(&path)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checksum_tracks_only_accepted_bytes() {
        let mut writer = ChecksumWriter::new(io::Cursor::new([0u8; 5]));
        let error = writer.write_all(b"abcdef").unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::WriteZero);
        assert_eq!(writer.size, 5);
        assert_eq!(writer.hash.finalize(), Sha256::digest(b"abcde"));
    }

    #[test]
    fn checksum_covers_complete_encoded_chunk() {
        let mut encoder = Encoder::new(ChecksumWriter::new(Vec::new()), &json!({})).unwrap();
        encoder.push(b"a", b"value").unwrap();
        let (writer, _) = encoder.finish().unwrap();
        assert!(writer.inner.ends_with(codec::END));
        assert_eq!(writer.size, writer.inner.len() as u64);
        assert_eq!(writer.hash.finalize(), Sha256::digest(&writer.inner));
    }
}
