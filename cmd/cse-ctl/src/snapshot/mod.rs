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

mod codec;
mod source;

use std::{
    error::Error,
    fs::{self, File, OpenOptions},
    io::{self, BufWriter, Write},
    path::{Path, PathBuf},
};

use bytes::Bytes;
use clap::{Args, Subcommand};
use codec::{Encoder, for_each_record, invalid};
use futures::{Stream, TryStreamExt};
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
    /// Split selected spans at packed shard boundaries.
    Plan(TaskArgs),
    /// Export one planned range and publish its receipt after a complete scan.
    MaterializeRange(TaskArgs),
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
    // Receipts must be complete at first visibility, even if the process dies.
    let dir = path
        .parent()
        .ok_or_else(|| invalid("missing output directory"))?;
    let mut file = tempfile::NamedTempFile::new_in(dir)?;
    file.write_all(bytes)?;
    file.as_file().sync_all()?;
    file.persist_noclobber(path)?;
    File::open(dir)?.sync_all()?;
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

fn verified_manifest(spec: &Value, bytes: &[u8]) -> Result<PackedBackup> {
    if format!("{:x}", Sha256::digest(bytes)) != field(spec, "backup_digest")? {
        return Err(invalid("backup manifest digest mismatch").into());
    }
    let mut packed = PackedBackup::default();
    packed.merge_from_bytes(bytes)?;
    if packed.backup_ts != number(spec, "snapshot_ts")?
        || packed.keyspace_id as u64 != number(spec, "keyspace_id")?
    {
        return Err(invalid("backup timestamp/keyspace differs from frozen spec").into());
    }
    Ok(packed)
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
    let bytes = dfs
        .get_runtime()
        .block_on(dfs.get_object(
            source.metadata_key.clone(),
            source.metadata_key,
            Default::default(),
        ))
        .map_err(|_| invalid("cannot fetch packed backup manifest"))?;
    let packed = verified_manifest(spec, &bytes)?;
    let master = load_legacy_master_key(
        dfs.as_ref(),
        task["legacy_encryption"].as_bool().unwrap_or(false),
    )
    .map_err(|_| invalid("cannot resolve backup encryption key"))?;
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
    )
    .map_err(|_| invalid("cannot initialize packed backup reader"))?;
    if planning {
        return write_plan(spec, &output, &reader);
    }
    let range = &task["range"];
    let start = key(range, "start_key")?;
    let end = key(range, "end_key")?;
    let scan = reader
        .scan_range(&start, &end)?
        .map_ok(|batch| batch.into_bytes())
        .map_err(|err| {
            // DFS errors can contain the underlying request URL.
            if err.to_string().contains("memory limit exceeded") {
                invalid("packed scan memory limit exceeded; check --file-memory-limit-mib")
            } else {
                invalid("packed backup scan failed")
            }
        });
    dfs.get_runtime()
        .block_on(materialize(&task, &output, &start, &end, scan))
}

fn write_plan(spec: &Value, output: &Path, reader: &PackedBackupReader) -> Result<()> {
    let job = field(spec, "job_id")?;
    let snapshot_id = field(spec, "snapshot_id")?;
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
    let plan = json!({
        "protocol_version": 1,
        "job_id": job,
        "snapshot_id": snapshot_id,
        "snapshot_ts": reader.read_ts(),
        "ranges": ranges,
    });
    let path = output.join("plan.json");
    immutable(&path, &serde_json::to_vec(&plan)?)?;
    println!("{}", object_ref(&path)?);
    Ok(())
}

async fn materialize(
    task: &Value,
    output: &Path,
    start: &[u8],
    end: &[u8],
    mut scan: impl Stream<Item = io::Result<Bytes>> + Unpin,
) -> Result<()> {
    let spec = &task["spec"];
    let job = field(spec, "job_id")?;
    let snapshot_id = field(spec, "snapshot_id")?;
    let snapshot_ts = number(spec, "snapshot_ts")?;
    let range = &task["range"];
    let table = number(range, "physical_table_id")?;
    let attempt = field(task, "attempt_id")?;
    let range_id = field(range, "range_id")?;
    let plan_digest = field(task, "plan_digest")?;
    let chunk_limit = match task.get("chunk_bytes") {
        None => 64 * 1024 * 1024,
        Some(value) => value
            .as_u64()
            .ok_or_else(|| invalid("invalid chunk_bytes"))?,
    };
    if !(1024 * 1024..=64 * 1024 * 1024).contains(&chunk_limit) {
        return Err(invalid("chunk_bytes must be 1–64 MiB").into());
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
        if writer.size > chunk_limit {
            return Err(invalid("encoded chunk exceeds chunk budget"));
        }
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
    while let Some(batch) = scan.try_next().await? {
        for_each_record(&batch, |key, value| {
            if key < start || key >= end || (!last.is_empty() && key <= last.as_slice()) {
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
                let file = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&current_path)?;
                encoder = Some(Encoder::new(
                    ChecksumWriter::new(BufWriter::new(file)),
                    &json!({"chunk_format_version":1,"compression":"none",
                        "job_id":job,"snapshot_id":snapshot_id,"snapshot_ts":snapshot_ts,
                        "plan_digest":plan_digest,"range_id":range_id,"attempt_id":attempt,"physical_table_id":table,"chunk_seq":seq}),
                )?);
                seq += 1;
            }
            encoder.as_mut().unwrap().push(key, value)?;
            chunk_payload += size;
            count += 1;
            last.clear();
            last.extend_from_slice(key);
            Ok(())
        })?;
    }
    drop(scan);
    if let Some(e) = encoder {
        close_chunk(e, &current_path)?;
    }
    let candidate = json!({
        "protocol_version": 1,
        "job_id": job,
        "snapshot_id": snapshot_id,
        "snapshot_ts": snapshot_ts,
        "plan_digest": plan_digest,
        "range": range,
        "attempt_id": attempt,
        "chunks": chunks,
        "kv_count": count,
    });
    let bytes = serde_json::to_vec(&candidate)?;
    if bytes.len() > 1024 * 1024 {
        return Err(invalid("RangeExport exceeds 1 MiB").into());
    }
    let path = output.join("candidate.json");
    immutable(&path, &bytes)?;
    println!("{}", object_ref(&path)?);
    Ok(())
}

#[cfg(test)]
mod tests;
