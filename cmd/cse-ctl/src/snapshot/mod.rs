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

mod prepare;
mod source;

use std::{
    error::Error,
    fs::File,
    io::{self, Write},
    path::{Path, PathBuf},
};

use clap::{Args, Subcommand};
use kvenginepb::PackedBackup;
use native_br::packed_reader::{
    PackedBackupReader, PackedReaderConfig, http::PackedReaderHttpServer,
};
use protobuf::Message;
use serde_json::Value;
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
    /// Pack a native backup for one keyspace into a local attempt directory.
    Prepare(TaskArgs),
    /// Resolve the immutable backup identity before CDC installs GC protection.
    Inspect(TaskArgs),
    /// Serve a verified remote or locally prepared manifest on a private
    /// socket.
    Serve(TaskArgs),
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
        Command::Prepare(args) => prepare::run(&read_json(&args.task_spec)?),
        Command::Inspect(args) => prepare::inspect(&read_json(&args.task_spec)?),
        Command::Serve(args) => run(args),
    }
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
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

fn run(args: TaskArgs) -> Result<()> {
    let task = read_json(&args.task_spec)?;
    if number(&task, "protocol_version")? != 1 {
        return Err(invalid("unsupported protocol").into());
    }
    let spec = &task["spec"];
    let (packed, dfs) = prepare::open_manifest(spec)?;
    let master = load_legacy_master_key(
        dfs.as_ref(),
        task["legacy_encryption"].as_bool().unwrap_or(false),
    )
    .map_err(|_| invalid("cannot resolve backup encryption key"))?;
    if args.file_memory_limit_mib == 0 {
        return Err(invalid("file memory limit must be positive").into());
    }
    let file_memory_limit = args
        .file_memory_limit_mib
        .checked_mul(1024 * 1024)
        .ok_or_else(|| invalid("file memory limit exceeds usize"))?;
    let reader = PackedBackupReader::new(
        &packed,
        dfs,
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
    let workers = usize::try_from(number(&task, "workers")?)?;
    let server = PackedReaderHttpServer::new(reader, workers)?;
    crate::packed_backup_dumper::serve(server, PathBuf::from(field(&task, "socket")?))
        .map_err(|_| invalid("snapshot dumper stopped").into())
}

#[cfg(test)]
mod tests;
