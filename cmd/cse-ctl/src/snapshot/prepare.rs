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
    fs, io,
    path::{Path, PathBuf},
    sync::Arc,
};

use async_trait::async_trait;
use bytes::Bytes;
use engine_traits::GetObjectOptions;
use kvengine::dfs::{self, Dfs, FileType, Options, new_dfs_from_config};
use kvenginepb::PackedBackup;
use native_br::{
    archive::get_cluster_backup_file_and_meta,
    packing::{NoopReporter, PackContext, PackEnv, offline_pd::OfflinePd},
};
use protobuf::Message;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::{Result, field, immutable, invalid, number, parse_source, verified_manifest};

// During preparation OverlaidFs writes only to this layer. During scans
// PackedContentDfs calls get_object with keys from the verified manifest.
struct LocalPack {
    root: PathBuf,
    source: Arc<dyn Dfs>,
}

const LOCAL: &str = "snapshot-local://";

impl LocalPack {
    fn path(&self, id: u64, ty: FileType) -> PathBuf {
        self.root.join(format!("{id:016x}-{:08x}", ty as u32))
    }

    fn missing(id: u64, e: io::Error) -> dfs::Error {
        if e.kind() == io::ErrorKind::NotFound {
            dfs::Error::NotExists(id)
        } else {
            e.into()
        }
    }
}

#[async_trait]
impl Dfs for LocalPack {
    fn file_key(&self, id: u64, ty: FileType) -> String {
        format!("{LOCAL}{id:016x}-{:08x}", ty as u32)
    }

    async fn exists(&self, id: u64, opts: Options) -> dfs::Result<bool> {
        Ok(self.path(id, opts.file_type).try_exists()?)
    }

    async fn size(&self, id: u64, opts: Options) -> dfs::Result<u64> {
        Ok(fs::metadata(self.path(id, opts.file_type))
            .map_err(|e| Self::missing(id, e))?
            .len())
    }

    async fn read_file(&self, id: u64, opts: Options) -> dfs::Result<Bytes> {
        let data =
            Bytes::from(fs::read(self.path(id, opts.file_type)).map_err(|e| Self::missing(id, e))?);
        let end = opts.end_off.unwrap_or(data.len() as u64);
        if opts.start_off > end || end > data.len() as u64 {
            return Err(dfs::Error::Other("invalid local pack read bounds".into()));
        }
        Ok(data.slice(opts.start_off as usize..end as usize))
    }

    async fn create(&self, id: u64, data: Bytes, opts: Options) -> dfs::Result<()> {
        immutable(&self.path(id, opts.file_type), &data)
            .map_err(|_| dfs::Error::Other("cannot publish local pack file".into()))
    }

    async fn permanently_remove(&self, _: u64, _: Options) -> dfs::Result<()> {
        Err(dfs::Error::ReadOnly)
    }

    fn get_runtime(&self) -> &tokio::runtime::Runtime {
        self.source.get_runtime()
    }
    fn get_prefix(&self) -> String {
        LOCAL.to_owned()
    }
    fn get_storage_name(&self) -> String {
        self.source.get_storage_name()
    }

    async fn get_object(
        &self,
        key: String,
        name: String,
        opts: GetObjectOptions,
    ) -> dfs::Result<Bytes> {
        if let Some(file) = key.strip_prefix(LOCAL) {
            // Never interpret a manifest key as an arbitrary filesystem path.
            if file.len() != 25
                || file.as_bytes()[16] != b'-'
                || !file
                    .bytes()
                    .enumerate()
                    .all(|(i, b)| i == 16 || b.is_ascii_hexdigit())
            {
                return Err(dfs::Error::Other("invalid local pack key".into()));
            }
            return Ok(Bytes::from(fs::read(self.root.join(file))?));
        }
        self.source.get_object(key, name, opts).await
    }
}

fn native_path(key: &str) -> Result<(&str, &str)> {
    let (prefix, name) = key
        .rsplit_once("/backup/")
        .ok_or_else(|| invalid("expected <prefix>/backup/<name>"))?;
    if prefix.is_empty() || name.is_empty() || key.split('/').any(|v| matches!(v, "" | "." | ".."))
    {
        return Err(invalid("invalid native backup path").into());
    }
    Ok((prefix, name))
}

fn fetch_manifest(source: &super::source::PackedSource) -> Result<(Arc<dyn Dfs>, Bytes)> {
    let dfs = new_dfs_from_config(source.config.clone());
    let bytes = dfs
        .get_runtime()
        .block_on(dfs.get_object(
            source.metadata_key.clone(),
            source.metadata_key.clone(),
            Default::default(),
        ))
        .map_err(|_| invalid("cannot fetch packed backup manifest"))?;
    Ok((dfs, bytes))
}

pub(super) fn inspect(task: &Value) -> Result<()> {
    let spec = &task["spec"];
    let source = parse_source(field(spec, "backup_uri")?)?;
    if !field(spec, "backup_digest")?.is_empty() || source.metadata_key.ends_with(".packed.meta") {
        let (_, bytes) = fetch_manifest(&source)?;
        let mut packed = PackedBackup::default();
        packed
            .merge_from_bytes(&bytes)
            .map_err(|_| invalid("invalid packed manifest"))?;
        if u64::from(packed.keyspace_id) != number(spec, "keyspace_id")? {
            return Err(invalid("packed backup keyspace mismatch").into());
        }
        return identity(task, packed.cluster_id, packed.backup_ts, &bytes, true);
    }
    native(task, true)
}

fn identity(task: &Value, cluster: u64, ts: u64, bytes: &[u8], packed: bool) -> Result<()> {
    let value = json!({"cluster_id":cluster, "snapshot_ts":ts,
        "source_digest":format!("{:x}", Sha256::digest(bytes)), "packed":packed});
    immutable(
        &Path::new(field(task, "output_dir")?).join("identity.json"),
        &serde_json::to_vec(&value)?,
    )
}

pub(super) fn run(task: &Value) -> Result<()> {
    native(task, false)
}

fn native(task: &Value, inspect: bool) -> Result<()> {
    if number(task, "protocol_version")? != 1 {
        return Err(invalid("unsupported protocol").into());
    }
    let spec = &task["spec"];
    let output = Path::new(field(task, "output_dir")?);
    let mut source = parse_source(field(spec, "backup_uri")?)?;
    let (prefix, name) = native_path(&source.metadata_key)?;
    source.config.prefix = prefix.to_owned();
    let dfs = new_dfs_from_config(source.config);
    let (bytes, meta) = get_cluster_backup_file_and_meta(dfs.as_ref(), name.to_owned())
        .map_err(|_| invalid("cannot read native backup metadata"))?;
    if !inspect && meta.backup_ts != number(spec, "snapshot_ts")? {
        return Err(invalid("native backup timestamp mismatch").into());
    }
    let pd = dfs
        .get_runtime()
        .block_on(OfflinePd::new(meta.cluster_id, meta.keyspace_meta.clone()))
        .map_err(|_| invalid("cannot load offline PD"))?;
    let ks = pd
        .get_keyspace_by_name(field(task, "keyspace_name")?)
        .map_err(|_| invalid("missing keyspace in backup"))?;
    if ks.state != "ENABLED" || u64::from(ks.id) != number(spec, "keyspace_id")? {
        return Err(invalid("native backup keyspace mismatch or disabled").into());
    }
    if inspect {
        return identity(task, meta.cluster_id, meta.backup_ts, &bytes, false);
    }
    fs::create_dir_all(output)?;
    let work = tempfile::tempdir_in(output)?;
    let env = PackEnv {
        pd_client: Arc::new(pd),
        tmpfs: Arc::new(LocalPack {
            root: output.to_owned(),
            source: dfs.clone(),
        }),
        dfs,
        work_path: work.path().to_owned(),
        _temp_dir: Some(work),
        restore_conf: Default::default(),
        master_key: None,
        reporter: Arc::new(NoopReporter),
    };
    let mut ctx = PackContext::create_from_env(env, meta, None, ks)
        .map_err(|_| invalid("cannot reconstruct backup for offline pack"))?;
    // Use a separate runtime: pack can block waiting for the DFS runtime.
    let runtime = tokio::runtime::Runtime::new()?;
    let packed = runtime
        .block_on(ctx.create_pack())
        .map_err(|_| invalid("offline pack failed"))?;
    drop(ctx);
    let manifest = packed.write_to_bytes()?;
    let receipt = json!({
        "snapshot_ts":packed.backup_ts, "keyspace_id":packed.keyspace_id,
        "source_digest":format!("{:x}",Sha256::digest(&bytes)),
        "backup_digest":format!("{:x}",Sha256::digest(&manifest)),
    });
    immutable(&output.join("manifest.pb"), &manifest)?;
    immutable(
        &output.join("prepared.json"),
        &serde_json::to_vec(&receipt)?,
    )
}

pub(super) fn open_manifest(spec: &Value) -> Result<(PackedBackup, Arc<dyn Dfs>)> {
    let mut source = parse_source(field(spec, "backup_uri")?)?;
    if let Some(dir) = spec.get("prepared_dir") {
        let root = PathBuf::from(
            dir.as_str()
                .ok_or_else(|| invalid("invalid prepared directory"))?,
        );
        source.config.prefix = native_path(&source.metadata_key)?.0.to_owned();
        let packed = verified_manifest(spec, &fs::read(root.join("manifest.pb"))?)?;
        return Ok((
            packed,
            Arc::new(LocalPack {
                root,
                source: new_dfs_from_config(source.config),
            }),
        ));
    }
    let (dfs, bytes) = fetch_manifest(&source)?;
    let packed = verified_manifest(spec, &bytes)?;
    if !packed.content_bucket.is_empty() && packed.content_bucket != source.config.s3_bucket {
        source.config.s3_bucket = packed.content_bucket.clone();
        return Ok((packed, new_dfs_from_config(source.config)));
    }
    Ok((packed, dfs))
}

#[cfg(test)]
mod tests {
    use kvengine::dfs::{InMemFs, OverlaidFs};

    use super::*;

    #[test]
    fn native_manifest_path_keeps_the_full_dfs_prefix() {
        assert_eq!(
            native_path("one/two/backup/20261130/025415.meta").unwrap(),
            ("one/two", "20261130/025415.meta")
        );
        for key in [
            "backup/test",
            "root/backup/",
            "root/backup/../other",
            "root/packed_backup/test",
        ] {
            assert!(native_path(key).is_err());
        }
    }

    #[test]
    fn only_overlay_files_are_local_and_missing_files_fail_closed() {
        let dir = tempfile::tempdir().unwrap();
        let source = Arc::new(InMemFs::new());
        let local = Arc::new(LocalPack {
            root: dir.path().to_owned(),
            source: source.clone(),
        });
        let overlay = OverlaidFs::new(source.clone(), local.clone());
        let opts = Options::default();
        source.get_runtime().block_on(async {
            source
                .create(1, Bytes::from_static(b"old"), opts)
                .await
                .unwrap();
            assert_eq!(overlay.read_file(1, opts).await.unwrap(), b"old"[..]);
            overlay
                .create(2, Bytes::from_static(b"new"), opts)
                .await
                .unwrap();
            assert!(!source.exists(2, opts).await.unwrap());
            assert!(overlay.file_is_modified(opts.file_type, 2));
            let key = local.file_key(2, opts.file_type);
            assert_eq!(
                local
                    .get_object(key.clone(), String::new(), Default::default())
                    .await
                    .unwrap(),
                b"new"[..]
            );
            fs::remove_file(local.path(2, opts.file_type)).unwrap();
            for invalid in [key, format!("{LOCAL}../manifest.pb")] {
                assert!(
                    local
                        .get_object(invalid, String::new(), Default::default())
                        .await
                        .is_err()
                );
            }
        });
    }
}
