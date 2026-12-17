// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.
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
    collections::HashSet,
    fmt,
    fmt::Formatter,
    fs,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

use bytes::Buf;
use chrono::DateTime;
use engine_traits::ListObjectContent;
use futures::{StreamExt, TryStreamExt, stream};
use kvengine::dfs::{self, Dfs, FileType, try_parse_all_file_id};
use kvenginepb::PackedBackup;
use kvproto::metapb::Store;
use native_br::{
    backup::ONLINE_PACKED_BACKUP_PREFIX,
    error::{Error, Result},
};
use pd_client::{PdClient, util::get_all_stores_except_tiflash};
use protobuf::Message;
use security::SecurityManager;
use serde::{Deserialize, Serialize};
use tikv_util::{box_err, error, info, warn};

/// Minimum production start-time safety interval for DFS GC.
///
/// This must remain larger than online snapshot restore's recent-file retain
/// skip interval so clock drift cannot make both sides skip the same file.
pub const DFS_GC_MIN_START_TIME_SAFE_INTERVAL: Duration = Duration::from_secs(30 * 60);

// All Store inventories must describe one short observation window, before
// peer movement can hide a file from every observed replica.
const STORE_FILES_COLLECTION_TIMEOUT: Duration = Duration::from_secs(30);

// Manifest bodies can be large. Bound in-flight GETs separately from marker
// writes.
const MAX_MANIFEST_READS: usize = 16;

/// Settings for one DFS GC pass. Permanent deletion is only for test profiles.
pub struct GcOptions {
    /// Resume listing after this object key, or the saved progress if later.
    pub start_after: String,
    /// Permanently delete removed objects older than this duration (tests
    /// only).
    pub gc_lifetime: Option<Duration>,
    /// Maximum concurrent object-store requests.
    pub concurrency: usize,
    /// Object types eligible for collection.
    pub file_types_whitelist: Vec<FileType>,
    /// Exclude recently modified objects; production requires at least 30 min.
    pub start_time_safe_interval: Duration,
    /// Read online packed manifests and retain their canonical file references.
    /// Enabled by scheduled GC only; defaults to false for CLI behavior.
    pub protect_packed_backups: bool,
}

impl Default for GcOptions {
    fn default() -> Self {
        Self {
            start_after: String::new(),
            gc_lifetime: None,
            concurrency: 50,
            file_types_whitelist: vec![FileType::Sst],
            start_time_safe_interval: Duration::from_secs(3600),
            protect_packed_backups: false,
        }
    }
}

impl GcOptions {
    /// Daily cluster cleanup with live Store and online packed-backup
    /// protection. Encryption dictionaries are excluded: Store inventories
    /// do not report their references. Keep the CLI defaults independent of
    /// this policy.
    pub fn scheduled(start_time_safe_interval: Duration) -> Self {
        Self {
            file_types_whitelist: vec![
                FileType::Sst,
                FileType::TxnChunk,
                FileType::Schema,
                FileType::Columnar,
                FileType::Blob,
                FileType::VectorIndex,
                FileType::FtsPackedFile,
                FileType::FtsDedicatedFile,
            ],
            start_time_safe_interval,
            protect_packed_backups: true,
            ..Default::default()
        }
    }
}

/// Executes one DFS GC pass, retaining files referenced by Stores and, when
/// enabled, online packed manifests. Call from a blocking thread and exclude
/// online packing for the entire call. All submitted removals are drained
/// before returning.
pub fn run_gc(
    pd: Arc<dyn PdClient>,
    dfs: Arc<dyn Dfs>,
    progress_file_path: PathBuf,
    options: GcOptions,
) -> Result<()> {
    let GcOptions {
        start_after,
        gc_lifetime,
        concurrency,
        file_types_whitelist,
        start_time_safe_interval,
        protect_packed_backups,
    } = options;
    if concurrency == 0
        || (gc_lifetime.is_none() && start_time_safe_interval < DFS_GC_MIN_START_TIME_SAFE_INTERVAL)
    {
        return Err(box_err!(
            "invalid DFS GC concurrency or start-time safety interval"
        ));
    }
    let safe_interval = chrono::Duration::from_std(start_time_safe_interval)
        .map_err(|err| -> Error { box_err!(err) })?;
    // Take the cutoff before collecting live files. The safety interval covers
    // clock drift and files created before kvengine applies them.
    let start_time = chrono::Utc::now()
        .checked_sub_signed(safe_interval)
        .ok_or_else(|| -> Error {
            box_err!("DFS GC start-time safety interval is out of range")
        })?;
    let mut worker = GcWorker::new(
        pd,
        dfs.clone(),
        progress_file_path,
        gc_lifetime
            .map(chrono::Duration::from_std)
            .transpose()
            .map_err(|err| -> Error { box_err!(err) })?,
        concurrency,
        file_types_whitelist,
    );
    worker.collect_valid_files(STORE_FILES_COLLECTION_TIMEOUT)?;
    // Manifest collection completes before any removal is submitted.
    dfs.get_runtime().block_on(async {
        if protect_packed_backups {
            worker.collect_packed_files().await?;
        }
        worker.remove_garbage_files(start_after, start_time).await
    })
}

/// A canonical DFS object that is still referenced but has a deletion marker.
#[derive(Debug, Serialize, Deserialize)]
pub struct DeletedReferencedFile {
    pub file_id: u64,
    pub file_type: String,
    /// Object path in the same bucket/key format as packed-backup paths.
    pub path: String,
    pub referenced_by_cluster: bool,
    pub referenced_by_packed_backup: bool,
}

/// Result of a complete, read-only reference/deletion-marker scan.
#[derive(Debug, Serialize, Deserialize)]
pub struct VerifyGcResponse {
    /// True when no checked referenced object has a deletion marker.
    pub passed: bool,
    /// Unique file IDs reported by live Store inventories.
    pub cluster_referenced_files: usize,
    /// Unique canonical file IDs referenced by online packed manifests in this
    /// DFS.
    pub packed_backup_referenced_files: usize,
    /// Existing canonical referenced objects whose deletion markers were read.
    pub checked_files: usize,
    pub delete_tagged_files: Vec<DeletedReferencedFile>,
}

/// Checks existing canonical DFS objects referenced by Stores or published
/// online packed manifests for deletion markers. Never repairs tags or removes
/// files. Call from a blocking thread and exclude local packing and GC through
/// return. Inventory, manifest, listing or tag errors fail the scan without a
/// partial success response. Missing objects and payload integrity are outside
/// its scope.
pub fn verify_gc(pd: Arc<dyn PdClient>, dfs: Arc<dyn Dfs>) -> Result<VerifyGcResponse> {
    let cluster_files = GcWorker::collect_store_file_ids(
        pd.as_ref(),
        dfs.as_ref(),
        STORE_FILES_COLLECTION_TIMEOUT,
    )?;
    dfs.get_runtime().block_on(async {
        let mut packed_files = HashSet::new();
        GcWorker::collect_packed_file_ids(dfs.as_ref(), MAX_MANIFEST_READS, &mut packed_files)
            .await?;
        verify_referenced_files(dfs.as_ref(), &cluster_files, &packed_files).await
    })
}

async fn verify_referenced_files(
    dfs: &dyn Dfs,
    cluster_files: &HashSet<u64>,
    packed_files: &HashSet<u64>,
) -> Result<VerifyGcResponse> {
    let mut report = VerifyGcResponse {
        passed: true,
        cluster_referenced_files: cluster_files.len(),
        packed_backup_referenced_files: packed_files.len(),
        checked_files: 0,
        delete_tagged_files: Vec::new(),
    };
    let mut cursor = String::new();
    loop {
        let (objects, _, next) = dfs.list(&cursor, None, Some(1000)).await?;
        let candidates = objects.into_iter().filter_map(|object| {
            let (file_id, file_type) = try_parse_all_file_id(&object.key)?;
            let cluster = cluster_files.contains(&file_id);
            let packed = packed_files.contains(&file_id);
            ((cluster || packed) && object.key == dfs.file_key(file_id, file_type))
                .then_some((file_id, file_type, object.key, cluster, packed))
        });
        // Only tag reads are concurrent; each listing page bounds queued work.
        let page: Vec<_> = stream::iter(candidates)
            .map(|(file_id, file_type, key, cluster, packed)| async move {
                let removed = dfs.is_removed(&key).await.map_err(|err| -> Error {
                    box_err!("check DFS deletion marker for {}: {}", key, err)
                })?;
                Result::Ok(removed.then(|| DeletedReferencedFile {
                    file_id,
                    file_type: file_type.suffix().to_owned(),
                    path: format!("{}/{}", dfs.get_storage_name(), key),
                    referenced_by_cluster: cluster,
                    referenced_by_packed_backup: packed,
                }))
            })
            .buffer_unordered(50)
            .try_collect()
            .await?;
        report.checked_files += page.len();
        report
            .delete_tagged_files
            .extend(page.into_iter().flatten());
        match next {
            Some(next) => cursor = next,
            None => break,
        }
    }
    report
        .delete_tagged_files
        .sort_unstable_by(|a, b| a.path.cmp(&b.path));
    report.passed = report.delete_tagged_files.is_empty();
    Ok(report)
}

struct GcWorker {
    pd: Arc<dyn PdClient>,
    dfs: Arc<dyn Dfs>,
    progress_file_path: PathBuf,
    valid_files: HashSet<u64>,
    gc_lifetime: Option<chrono::Duration>,
    concurrency: usize,
    file_types_whitelist: Vec<FileType>,
}

#[derive(Default)]
struct GcStat {
    checked: usize,
    removed: usize,
    permanently_removed: usize,
    retained: usize,
}

impl fmt::Display for GcStat {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} files checked, {} files removed, {} files permanently removed, {} files retained",
            self.checked, self.removed, self.permanently_removed, self.retained,
        )
    }
}

enum FileAction {
    Unchanged,
    Removed,
    PermanentlyRemoved,
    Retained,
}

#[derive(Debug)]
struct S3Object {
    pub file_id: u64,
    pub ftype: FileType,
    pub key: String,
    pub last_modified: DateTime<chrono::Utc>,
    pub storage_class: String,
    pub size: u64, // in bytes.
}

impl S3Object {
    fn from_list_object_content(
        file_id: u64,
        ftype: FileType,
        obj: ListObjectContent,
    ) -> Result<Self> {
        let last_modified =
            DateTime::parse_from_rfc3339(&obj.last_modified).map_err(|err| -> Error {
                box_err!("invalid last_modified for {}: {}", obj.key, err)
            })?;
        Ok(Self {
            file_id,
            ftype,
            key: obj.key,
            last_modified: last_modified.into(),
            storage_class: obj.storage_class,
            size: obj.size,
        })
    }
}

impl GcWorker {
    fn new(
        pd: Arc<dyn PdClient>,
        dfs: Arc<dyn Dfs>,
        progress_file_path: PathBuf,
        gc_lifetime: Option<chrono::Duration>,
        concurrency: usize,
        file_types_whitelist: Vec<FileType>,
    ) -> Self {
        Self {
            pd,
            dfs,
            progress_file_path,
            valid_files: HashSet::default(),
            gc_lifetime,
            concurrency,
            file_types_whitelist,
        }
    }

    fn collect_valid_files(&mut self, timeout: Duration) -> Result<()> {
        self.valid_files =
            Self::collect_store_file_ids(self.pd.as_ref(), self.dfs.as_ref(), timeout)?;
        Ok(())
    }

    fn collect_store_file_ids(
        pd: &dyn PdClient,
        dfs: &dyn Dfs,
        timeout: Duration,
    ) -> Result<HashSet<u64>> {
        let all_stores = get_all_stores_except_tiflash(pd)?;
        let start_time = Instant::now();
        let deadline = start_time + timeout;
        let stores_len = all_stores.len();
        let (tx, rx) = std::sync::mpsc::sync_channel(stores_len);
        for store in all_stores {
            let tx = tx.clone();
            let security_mgr = pd.get_security_mgr().clone();
            dfs.get_runtime().spawn(async move {
                let store_id = store.id;
                // One shared deadline covers connecting, headers, and the full
                // body. Pending read-only requests remain bounded on any exit.
                let result = tokio::time::timeout_at(
                    tokio::time::Instant::from_std(deadline),
                    Self::get_store_files(store, security_mgr),
                )
                .await
                .unwrap_or_else(|_| {
                    Err(box_err!(
                        "collect_valid_files store {} timed out after {:?}",
                        store_id,
                        timeout
                    ))
                });
                // Another Store failure or timeout may have closed the receiver.
                let _ = tx.send(result);
            });
        }
        drop(tx);
        let mut valid_files = HashSet::default();
        for _ in 0..stores_len {
            // Bound the blocking caller too, even if the DFS runtime is busy
            // and cannot poll its HTTP timeout futures promptly.
            let store_files_ids = rx
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .map_err(|err| -> Error {
                    box_err!("collect_valid_files failed within {:?}: {}", timeout, err)
                })??;
            for (_, region_file_ids) in store_files_ids {
                valid_files.extend(region_file_ids);
            }
        }
        let elapsed = start_time.elapsed();
        info!(
            "collect {} valid files from {} stores in {:?}",
            valid_files.len(),
            stores_len,
            elapsed
        );
        // Moving all peers during observation could hide a live Region's files.
        // Include time spent merging the last Store's response in the deadline.
        if elapsed >= timeout {
            return Err(box_err!(
                "collect_valid_files exceeded {:?}: elapsed {:?}",
                timeout,
                elapsed
            ));
        }

        Ok(valid_files)
    }

    async fn collect_packed_files(&mut self) -> Result<()> {
        Self::collect_packed_file_ids(
            self.dfs.as_ref(),
            self.concurrency.min(MAX_MANIFEST_READS),
            &mut self.valid_files,
        )
        .await
    }

    async fn collect_packed_file_ids(
        dfs: &dyn Dfs,
        concurrency: usize,
        valid_files: &mut HashSet<u64>,
    ) -> Result<()> {
        let prefix = dfs.get_prefix();
        // packed_backup_prefixed trims boundary slashes, but Dfs::list uses the
        // raw prefix. Reject mismatched namespaces rather than sweep without
        // manifest protection. Normalizing DFS itself would move existing keys.
        if prefix != prefix.trim_matches('/') {
            return Err(box_err!(
                "packed backup protection requires a DFS prefix without leading or trailing '/': {:?}",
                prefix
            ));
        }
        let mut start_after = String::new();
        loop {
            // Dfs::list prepends the DFS prefix itself.
            let (objects, _, next) = dfs
                .list(&start_after, Some(ONLINE_PACKED_BACKUP_PREFIX), None)
                .await?;
            let manifests = objects
                .into_iter()
                .filter(|object| object.key.ends_with(".packed.meta"));
            let mut reads = stream::iter(manifests)
                .map(|object| async move {
                    let key = object.key;
                    let bytes = dfs
                        .get_object(key.clone(), key.clone(), Default::default())
                        .await?;
                    dfs::Result::Ok((key, bytes))
                })
                .buffer_unordered(concurrency);
            while let Some((key, bytes)) = reads.try_next().await? {
                let mut packed = PackedBackup::default();
                packed.merge_from_bytes(&bytes).map_err(|err| -> Error {
                    box_err!("invalid packed manifest {}: {}", key, err)
                })?;
                if packed.content_bucket != dfs.get_storage_name() {
                    continue;
                }
                for file in packed.get_content_file_refs() {
                    let file_type = u8::try_from(file.file_type)
                        .ok()
                        .and_then(FileType::from_u8)
                        .ok_or_else(|| -> Error {
                            box_err!("invalid packed file type {}", file.file_type)
                        })?;
                    if file.file_abs_path == dfs.file_key(file.file_id, file_type) {
                        valid_files.insert(file.file_id);
                    }
                }
            }
            match next {
                Some(next) => start_after = next,
                None => return Ok(()),
            }
        }
    }

    async fn get_store_files(
        store: Store,
        security_mgr: Arc<SecurityManager>,
    ) -> Result<Vec<(u64, Vec<u64>)>> {
        let uri = security_mgr.build_uri(format!("{}/kvengine/files", &store.status_address))?;
        let client = security_mgr.http_client(hyper::Client::builder())?;
        let resp = client
            .get(uri)
            .await
            .map_err(|e| Error::Other(box_err!("get_store_files error {:?}", e)))?;
        if !resp.status().is_success() {
            return Err(box_err!(
                "get_store_files for store {} returned {}",
                store.id,
                resp.status()
            ));
        }
        let body = hyper::body::to_bytes(resp.into_body())
            .await
            .map_err(|err| -> Error { box_err!(err) })?;
        serde_json::from_slice(body.chunk()).map_err(|err| -> Error { box_err!(err) })
    }

    async fn remove_garbage_files(
        &self,
        mut start_after: String,
        start_time: DateTime<chrono::Utc>,
    ) -> Result<()> {
        if let Ok(data) = fs::read_to_string(self.progress_file_path.as_path()) {
            let state_start_after = data;
            if start_after < state_start_after {
                info!(
                    "update start_after {} to {} from state file",
                    start_after, state_start_after
                );
                start_after = state_start_after;
            }
        }
        info!(
            "start remove garbage files after {}, start_time {}, gc lifetime {:?}",
            start_after, start_time, self.gc_lifetime
        );

        let mut stat = GcStat::default();
        loop {
            info!("loop start: {}", start_after);
            let (files, _, next_start_after) = self.dfs.list(&start_after, None, None).await?;
            let files_len = files.len();
            let candidates = files.into_iter().filter_map(|object| {
                let (id, file_type) = try_parse_all_file_id(&object.key)?;
                // Removal addresses the canonical object by ID and type. Its
                // age and deletion marker must come from that same object.
                if !self.file_types_whitelist.contains(&file_type)
                    || object.key != self.dfs.file_key(id, file_type)
                {
                    return None;
                }
                match S3Object::from_list_object_content(id, file_type, object) {
                    Ok(obj) if obj.last_modified >= start_time => None,
                    result => Some(result),
                }
            });
            let mut results = stream::iter(candidates)
                .map(|object| async {
                    let s3_obj = object?;
                    self.collect_object(&s3_obj, start_time)
                        .await
                        .map_err(|err| -> Error {
                            box_err!("DFS GC failed for {}: {}", s3_obj.key, err)
                        })
                })
                .buffer_unordered(self.concurrency);

            // Drain the page before advancing the cursor or releasing exclusion.
            let mut first_error = None;
            while let Some(result) = results.next().await {
                match result {
                    Ok(FileAction::Unchanged) => {}
                    Ok(FileAction::Removed) => stat.removed += 1,
                    Ok(FileAction::PermanentlyRemoved) => stat.permanently_removed += 1,
                    Ok(FileAction::Retained) => stat.retained += 1,
                    Err(err) => {
                        error!("DFS GC object failed"; "err" => ?err);
                        first_error.get_or_insert(err);
                    }
                }
                stat.checked += 1;
            }
            info!("DFS GC page completed"; "start_after" => &start_after, "listed" => files_len);
            if let Some(err) = first_error {
                return Err(err);
            }

            if let Some(next_start_after) = next_start_after {
                start_after = next_start_after;
                fs::write(self.progress_file_path.as_path(), start_after.as_bytes())
                    .map_err(|err| -> Error { box_err!(err) })?;
            } else {
                break;
            }
        }
        if self.progress_file_path.exists() {
            fs::remove_file(self.progress_file_path.as_path())
                .map_err(|err| -> Error { box_err!(err) })?;
        }

        info!("finished: {} files valid, {}", self.valid_files.len(), stat);
        Ok(())
    }

    fn is_storage_class_for_remove(storage_class: &str) -> bool {
        storage_class == dfs::STORAGE_CLASS_STANDARD_IA
            || storage_class == dfs::OSS_STORAGE_CLASS_IA
    }

    async fn is_file_removed(&self, s3_obj: &S3Object) -> Result<bool> {
        Ok(Self::is_storage_class_for_remove(&s3_obj.storage_class)
            || self.dfs.is_removed(&s3_obj.key).await?)
    }

    async fn collect_object(
        &self,
        s3_obj: &S3Object,
        start_time: DateTime<chrono::Utc>,
    ) -> Result<FileAction> {
        let removed = self.is_file_removed(s3_obj).await?;
        if self.valid_files.contains(&s3_obj.file_id) {
            if removed {
                warn!("{} in-used but removed: {:?}", s3_obj.file_id, s3_obj);
                self.dfs.retain_file(&s3_obj.key).await?;
                info!("{} is retained", s3_obj.file_id);
                return Ok(FileAction::Retained);
            }
            return Ok(FileAction::Unchanged);
        }
        let opts = dfs::Options::default().with_type(s3_obj.ftype);
        if !removed {
            self.dfs
                .mark_removed(s3_obj.file_id, Some(s3_obj.size), opts)
                .await?;
            info!(
                "{}.{} ({}) is removed",
                s3_obj.file_id, s3_obj.ftype, &s3_obj.key
            );
            return Ok(FileAction::Removed);
        }
        if let Some(gc_lifetime) = self.gc_lifetime {
            let duration = start_time - s3_obj.last_modified;
            if duration > gc_lifetime {
                self.dfs.permanently_remove(s3_obj.file_id, opts).await?;
                info!(
                    "{}.{} ({}) is permanently removed, removed at {} ({:.2} min)",
                    s3_obj.file_id,
                    s3_obj.ftype,
                    &s3_obj.key,
                    s3_obj.last_modified,
                    duration.num_seconds() as f64 / 60.0
                );
                return Ok(FileAction::PermanentlyRemoved);
            }
        }
        Ok(FileAction::Unchanged)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        io::{Read, Write},
        net::TcpListener,
        sync::atomic::{AtomicUsize, Ordering},
    };

    use async_trait::async_trait;
    use bytes::Bytes;
    use engine_traits::GetObjectOptions;
    use kvengine::dfs::{InMemFs, Options};
    use kvenginepb::FileRef;
    use native_br::backup::packed_backup_prefixed;
    use security::GetSecurityManager;

    use super::*;

    #[derive(Default)]
    struct TestPd {
        stores: Vec<Store>,
    }
    impl PdClient for TestPd {
        fn get_all_stores_async(
            &self,
            _exclude_tombstone: bool,
        ) -> pd_client::PdFuture<Vec<Store>> {
            let stores = self.stores.clone();
            Box::pin(async move { Ok(stores) })
        }
    }
    impl GetSecurityManager for TestPd {}

    struct TestDfs {
        inner: InMemFs,
        objects: BTreeMap<String, Bytes>,
        last_modified: BTreeMap<String, DateTime<chrono::Utc>>,
        removed: AtomicUsize,
        removed_files: std::sync::Mutex<Vec<(u64, FileType)>>,
        prefix: String,
        page_size: usize,
        tagged: HashSet<String>,
        tag_reads: AtomicUsize,
        active_reads: AtomicUsize,
        peak_reads: AtomicUsize,
        fail_lists: bool,
        fail_mark: Option<u64>,
    }

    impl Default for TestDfs {
        fn default() -> Self {
            Self {
                inner: InMemFs::new(),
                objects: BTreeMap::new(),
                last_modified: BTreeMap::new(),
                removed: AtomicUsize::new(0),
                removed_files: std::sync::Mutex::new(Vec::new()),
                prefix: "gc-test".into(),
                page_size: 1000,
                tagged: HashSet::new(),
                tag_reads: AtomicUsize::new(0),
                active_reads: AtomicUsize::new(0),
                peak_reads: AtomicUsize::new(0),
                fail_lists: false,
                fail_mark: None,
            }
        }
    }

    #[async_trait]
    impl Dfs for TestDfs {
        async fn exists(&self, id: u64, opts: Options) -> dfs::Result<bool> {
            self.inner.exists(id, opts).await
        }
        async fn size(&self, id: u64, opts: Options) -> dfs::Result<u64> {
            self.inner.size(id, opts).await
        }
        async fn read_file(&self, id: u64, opts: Options) -> dfs::Result<Bytes> {
            self.inner.read_file(id, opts).await
        }
        async fn create(&self, id: u64, data: Bytes, opts: Options) -> dfs::Result<()> {
            self.inner.create(id, data, opts).await
        }
        async fn mark_removed(&self, id: u64, _len: Option<u64>, opts: Options) -> dfs::Result<()> {
            if self.fail_mark == Some(id) {
                return Err(dfs::Error::Other("injected marker write error".into()));
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
            self.removed.fetch_add(1, Ordering::SeqCst);
            self.removed_files
                .lock()
                .unwrap()
                .push((id, opts.file_type));
            Ok(())
        }
        async fn permanently_remove(&self, id: u64, opts: Options) -> dfs::Result<()> {
            self.inner.permanently_remove(id, opts).await
        }
        fn get_runtime(&self) -> &tokio::runtime::Runtime {
            self.inner.get_runtime()
        }
        fn get_prefix(&self) -> String {
            self.prefix.clone()
        }
        fn get_storage_name(&self) -> String {
            "gc-bucket".into()
        }
        async fn list(
            &self,
            start: &str,
            prefix: Option<&str>,
            max: Option<u32>,
        ) -> dfs::Result<(Vec<ListObjectContent>, bool, Option<String>)> {
            if self.fail_lists {
                return Err(dfs::Error::Other("injected listing error".into()));
            }
            // Match the relative prefix and cursor contract of S3 and Azure.
            let prefix = format!("{}/{}", self.prefix, prefix.unwrap_or_default());
            let start = format!("{prefix}{start}");
            let page_size = max.map_or(self.page_size, |max| self.page_size.min(max as usize));
            let mut objects = self
                .objects
                .keys()
                .filter(|key| key.as_str() > start.as_str() && key.starts_with(&prefix))
                .take(page_size + 1)
                .map(|key| ListObjectContent {
                    key: key.clone(),
                    last_modified: self
                        .last_modified
                        .get(key)
                        .map_or_else(|| "2020-01-01T00:00:00Z".into(), DateTime::to_rfc3339),
                    ..Default::default()
                })
                .collect::<Vec<_>>();
            let has_more = objects.len() > page_size;
            objects.truncate(page_size);
            let next = has_more.then(|| objects.last().unwrap().key[prefix.len()..].to_owned());
            Ok((objects, has_more, next))
        }
        async fn get_object(
            &self,
            key: String,
            _name: String,
            _opts: GetObjectOptions,
        ) -> dfs::Result<Bytes> {
            let active = self.active_reads.fetch_add(1, Ordering::Relaxed) + 1;
            tikv_util::defer!({
                self.active_reads.fetch_sub(1, Ordering::Relaxed);
            });
            self.peak_reads.fetch_max(active, Ordering::Relaxed);
            tokio::task::yield_now().await;
            self.objects
                .get(&key)
                .cloned()
                .ok_or_else(|| dfs::Error::Other("missing object".into()))
        }
        async fn is_removed(&self, key: &str) -> dfs::Result<bool> {
            self.tag_reads.fetch_add(1, Ordering::Relaxed);
            if key == self.file_key(1, FileType::Sst) {
                return Err(dfs::Error::Other("injected object metadata error".into()));
            }
            Ok(self.tagged.contains(key))
        }
    }

    #[test]
    fn test_verify_gc_reports_cluster_and_packed_references_without_repairing_tags() {
        let mut dfs = TestDfs {
            page_size: 2,
            ..Default::default()
        };
        let mut cluster = HashSet::new();
        let mut packed = HashSet::new();
        let types = GcOptions::scheduled(Duration::from_secs(3600)).file_types_whitelist;
        for (index, file_type) in types.iter().copied().enumerate() {
            let id = 10 + index as u64;
            let key = dfs.file_key(id, file_type);
            dfs.objects.insert(key.clone(), Bytes::new());
            dfs.tagged.insert(key.clone());
            // Recent referenced files are checked too, without the GC age filter.
            dfs.last_modified.insert(key, chrono::Utc::now());
            if index % 3 != 1 {
                cluster.insert(id);
            }
            if index % 3 != 0 {
                packed.insert(id);
            }
        }
        cluster.insert(500);
        dfs.objects
            .insert(dfs.file_key(500, FileType::Sst), Bytes::new());
        let orphan = dfs.file_key(600, FileType::Sst);
        dfs.objects.insert(orphan.clone(), Bytes::new());
        dfs.tagged.insert(orphan);
        dfs.objects
            .insert("gc-test/copied/000000000000000a.sst".into(), Bytes::new());
        dfs.tagged
            .insert("gc-test/copied/000000000000000a.sst".into());

        let report = dfs
            .get_runtime()
            .block_on(verify_referenced_files(&dfs, &cluster, &packed))
            .unwrap();
        assert!(!report.passed);
        assert_eq!(report.cluster_referenced_files, cluster.len());
        assert_eq!(report.packed_backup_referenced_files, packed.len());
        assert_eq!(report.checked_files, types.len() + 1);
        assert_eq!(report.delete_tagged_files.len(), types.len());
        assert_eq!(dfs.tag_reads.load(Ordering::Relaxed), types.len() + 1);
        for issue in report.delete_tagged_files {
            assert!(issue.path.starts_with("gc-bucket/gc-test/"));
            assert_eq!(
                issue.referenced_by_cluster,
                cluster.contains(&issue.file_id)
            );
            assert_eq!(
                issue.referenced_by_packed_backup,
                packed.contains(&issue.file_id)
            );
            assert!(
                dfs.tagged
                    .contains(issue.path.strip_prefix("gc-bucket/").unwrap())
            );
        }
        assert_eq!(dfs.removed.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn test_verify_gc_reads_manifest_references_and_ignores_foreign_objects() {
        for deleted in [false, true] {
            let mut dfs = TestDfs {
                page_size: 1,
                ..Default::default()
            };
            let key = dfs.file_key(10, FileType::Blob);
            dfs.objects.insert(key.clone(), Bytes::new());
            if deleted {
                dfs.tagged.insert(key.clone());
            }
            for (id, bucket, path) in [
                (10, dfs.get_storage_name(), key.clone()),
                (20, dfs.get_storage_name(), "copied/20.blob".into()),
                (
                    30,
                    "foreign-bucket".into(),
                    dfs.file_key(30, FileType::Blob),
                ),
            ] {
                let mut manifest = PackedBackup::default();
                manifest.content_bucket = bucket;
                manifest.mut_content_file_refs().push(FileRef {
                    file_id: id,
                    file_type: FileType::Blob as u32,
                    file_abs_path: path,
                    ..Default::default()
                });
                dfs.objects.insert(
                    packed_backup_prefixed(
                        &dfs.get_prefix(),
                        &format!("online/{id}/snapshot.packed.meta"),
                    ),
                    manifest.write_to_bytes().unwrap().into(),
                );
            }
            let dfs = Arc::new(dfs);
            let report = verify_gc(Arc::new(TestPd::default()), dfs.clone()).unwrap();
            assert_eq!(report.passed, !deleted);
            assert_eq!(report.cluster_referenced_files, 0);
            assert_eq!(report.packed_backup_referenced_files, 1);
            assert_eq!(report.checked_files, 1);
            assert_eq!(report.delete_tagged_files.len(), usize::from(deleted));
            assert_eq!(dfs.removed.load(Ordering::Relaxed), 0);
        }
    }

    #[test]
    fn test_only_online_pack_manifests_protect_files_in_gc_and_verification() {
        let mut dfs = TestDfs::default();
        for (id, path) in [
            (11, "online/manual/1/snapshot.packed.meta"),
            (12, "online/scheduled/1/snapshot.packed.meta"),
            (20, "native/backup/tenant/snapshot.packed.meta"),
        ] {
            let key = dfs.file_key(id, FileType::Sst);
            let mut manifest = PackedBackup::default();
            manifest.content_bucket = dfs.get_storage_name();
            manifest.mut_content_file_refs().push(FileRef {
                file_id: id,
                file_type: FileType::Sst as u32,
                file_abs_path: key.clone(),
                ..Default::default()
            });
            dfs.objects.insert(key, Bytes::new());
            dfs.objects.insert(
                packed_backup_prefixed(&dfs.prefix, path),
                manifest.write_to_bytes().unwrap().into(),
            );
        }
        // A damaged manifest outside the online prefix cannot stop either scan.
        dfs.objects.insert(
            packed_backup_prefixed(&dfs.prefix, "exotic/unpacked.packed.meta"),
            Bytes::from_static(b"corrupt"),
        );
        let dfs = Arc::new(dfs);
        let pd = Arc::new(TestPd::default());
        let report = verify_gc(pd.clone(), dfs.clone()).unwrap();
        assert_eq!(report.packed_backup_referenced_files, 2);
        assert_eq!(report.checked_files, 2);
        let dir = tempfile::tempdir().unwrap();
        run_gc(
            pd,
            dfs.clone(),
            dir.path().join("gc.progress"),
            GcOptions::scheduled(Duration::from_secs(3600)),
        )
        .unwrap();
        assert_eq!(*dfs.removed_files.lock().unwrap(), [(20, FileType::Sst)]);
    }

    #[test]
    fn test_verify_gc_propagates_manifest_listing_and_tag_errors() {
        for stage in ["manifest", "listing", "tag"] {
            let mut dfs = TestDfs::default();
            match stage {
                "manifest" => {
                    dfs.objects.insert(
                        packed_backup_prefixed(&dfs.get_prefix(), "online/bad.packed.meta"),
                        Bytes::from_static(b"corrupt"),
                    );
                }
                "listing" => dfs.fail_lists = true,
                "tag" => {
                    let mut packed = PackedBackup::default();
                    packed.content_bucket = dfs.get_storage_name();
                    packed.mut_content_file_refs().push(FileRef {
                        file_id: 1,
                        file_type: FileType::Sst as u32,
                        file_abs_path: dfs.file_key(1, FileType::Sst),
                        ..Default::default()
                    });
                    dfs.objects
                        .insert(dfs.file_key(1, FileType::Sst), Bytes::new());
                    dfs.objects.insert(
                        packed_backup_prefixed(&dfs.get_prefix(), "online/1.packed.meta"),
                        packed.write_to_bytes().unwrap().into(),
                    );
                }
                _ => unreachable!(),
            }
            verify_gc(Arc::new(TestPd::default()), Arc::new(dfs)).unwrap_err();
        }
    }

    fn worker(dfs: Arc<TestDfs>, progress: PathBuf) -> GcWorker {
        GcWorker::new(
            Arc::new(TestPd::default()),
            dfs,
            progress,
            None,
            3,
            vec![FileType::Sst],
        )
    }

    #[test]
    fn test_scheduled_gc_cleans_all_data_types_and_protects_references_and_recent_files() {
        let mut dfs = TestDfs::default();
        let cutoff: DateTime<chrono::Utc> = "2026-11-05T00:00:00Z".parse().unwrap();
        let options = GcOptions::scheduled(Duration::from_secs(24 * 3600));
        let mut live_files = HashSet::new();
        let mut expected_removed = Vec::new();
        let mut packed = PackedBackup::default();
        packed.content_bucket = dfs.get_storage_name();
        for (index, file_type) in options.file_types_whitelist.iter().copied().enumerate() {
            let base = 100 + index as u64 * 10;
            for offset in 0..5 {
                dfs.objects
                    .insert(dfs.file_key(base + offset, file_type), Bytes::new());
            }
            // An older copy with the same ID must never authorize removing
            // the recent canonical object.
            let recent_key = dfs.file_key(base + 3, file_type);
            dfs.objects
                .insert(format!("{}/copies/{recent_key}", dfs.prefix), Bytes::new());
            expected_removed.push((base, file_type));
            live_files.insert(base + 1);
            packed.mut_content_file_refs().push(FileRef {
                file_id: base + 2,
                file_type: file_type as u32,
                file_abs_path: dfs.file_key(base + 2, file_type),
                ..Default::default()
            });
            // Only files strictly older than the cutoff are eligible.
            for (offset, modified) in [
                (0, cutoff - chrono::Duration::nanoseconds(1)),
                (3, cutoff + chrono::Duration::seconds(1)),
                (4, cutoff),
            ] {
                dfs.last_modified
                    .insert(dfs.file_key(base + offset, file_type), modified);
            }
        }
        assert_eq!(expected_removed.len(), 8);
        // Encryption dictionaries and metadata have separate lifetimes.
        dfs.objects
            .insert(dfs.file_key(999, FileType::EncryptionDict), Bytes::new());
        dfs.objects.insert(
            packed_backup_prefixed(&dfs.get_prefix(), "online/snapshot.packed.meta"),
            packed.write_to_bytes().unwrap().into(),
        );
        let dfs = Arc::new(dfs);
        let dir = tempfile::tempdir().unwrap();
        let mut gc = worker(dfs.clone(), dir.path().join("gc.progress"));
        gc.file_types_whitelist = options.file_types_whitelist;
        gc.valid_files = live_files;
        dfs.get_runtime().block_on(async {
            gc.collect_packed_files().await.unwrap();
            gc.remove_garbage_files(String::new(), cutoff)
                .await
                .unwrap();
        });
        let mut removed = dfs.removed_files.lock().unwrap().clone();
        removed.sort_unstable();
        expected_removed.sort_unstable();
        assert_eq!(removed, expected_removed);
    }

    #[test]
    fn test_scheduled_gc_uses_configured_last_modified_protection_window() {
        for (hours, expected) in [(24, vec![10]), (12, vec![10, 20]), (48, vec![])] {
            let mut dfs = TestDfs::default();
            let now = chrono::Utc::now();
            for (id, age_hours) in [(10, 36), (20, 18), (30, 1)] {
                let key = dfs.file_key(id, FileType::Blob);
                dfs.objects.insert(key.clone(), Bytes::new());
                dfs.last_modified
                    .insert(key, now - chrono::Duration::hours(age_hours));
            }
            let dfs = Arc::new(dfs);
            let dir = tempfile::tempdir().unwrap();
            run_gc(
                Arc::new(TestPd::default()),
                dfs.clone(),
                dir.path().join("gc.progress"),
                GcOptions::scheduled(Duration::from_secs(hours * 3600)),
            )
            .unwrap();
            let mut removed = dfs
                .removed_files
                .lock()
                .unwrap()
                .iter()
                .map(|(id, _)| *id)
                .collect::<Vec<_>>();
            removed.sort_unstable();
            assert_eq!(removed, expected, "protection window: {hours}h");
        }
    }

    #[test]
    fn test_gc_protects_packed_files_only_when_enabled() {
        for protect_packed_backups in [false, true] {
            for corrupt_manifest in [false, true] {
                let mut dfs = TestDfs::default();
                let mut packed = PackedBackup::default();
                packed.content_bucket = dfs.get_storage_name();
                packed.mut_content_file_refs().push(FileRef {
                    file_id: 10,
                    file_type: FileType::Sst as u32,
                    file_abs_path: dfs.file_key(10, FileType::Sst),
                    ..Default::default()
                });
                let manifest = if corrupt_manifest {
                    Bytes::from_static(b"corrupt manifest")
                } else {
                    packed.write_to_bytes().unwrap().into()
                };
                dfs.objects.insert(
                    packed_backup_prefixed(&dfs.get_prefix(), "online/snapshot.packed.meta"),
                    manifest,
                );
                dfs.objects
                    .insert(dfs.file_key(10, FileType::Sst), Bytes::new());
                let dfs = Arc::new(dfs);
                let dir = tempfile::tempdir().unwrap();
                let result = run_gc(
                    Arc::new(TestPd::default()),
                    dfs.clone(),
                    dir.path().join("gc.progress"),
                    GcOptions {
                        protect_packed_backups,
                        ..Default::default()
                    },
                );
                if protect_packed_backups && corrupt_manifest {
                    result.unwrap_err();
                } else {
                    result.unwrap();
                }
                assert_eq!(
                    dfs.removed.load(Ordering::SeqCst),
                    usize::from(!protect_packed_backups),
                    "protection: {protect_packed_backups}, corrupt: {corrupt_manifest}"
                );
            }
        }
    }

    #[test]
    fn test_manifest_reads_are_bounded_and_decode_errors_stop_the_sweep() {
        for corrupt in [false, true] {
            let mut dfs = TestDfs::default();
            for i in 0..=MAX_MANIFEST_READS {
                let key = packed_backup_prefixed(
                    &dfs.get_prefix(),
                    &format!("online/{i:02}.packed.meta"),
                );
                let data = if corrupt && i == 0 {
                    Bytes::from_static(b"corrupt manifest")
                } else {
                    PackedBackup::default().write_to_bytes().unwrap().into()
                };
                dfs.objects.insert(key, data);
            }
            dfs.objects
                .insert(dfs.file_key(42, FileType::Sst), Bytes::new());
            let dfs = Arc::new(dfs);
            let dir = tempfile::tempdir().unwrap();
            let result = run_gc(
                Arc::new(TestPd::default()),
                dfs.clone(),
                dir.path().join("gc.progress"),
                GcOptions::scheduled(Duration::from_secs(86400)),
            );
            assert_eq!(result.is_err(), corrupt);
            assert_eq!(dfs.peak_reads.load(Ordering::Relaxed), MAX_MANIFEST_READS);
            assert_eq!(dfs.active_reads.load(Ordering::Relaxed), 0);
            assert_eq!(dfs.removed.load(Ordering::Relaxed), usize::from(!corrupt));
        }
    }

    #[test]
    fn test_gc_collects_packed_files_with_relative_prefix_and_pagination() {
        for prefix in ["", "gc-test", "nested/gc-test", "nested//gc-test"] {
            let mut dfs = TestDfs {
                prefix: prefix.into(),
                page_size: 1,
                ..Default::default()
            };
            for id in 1..=3 {
                let mut packed = PackedBackup::default();
                packed.content_bucket = dfs.get_storage_name();
                packed.mut_content_file_refs().push(FileRef {
                    file_id: id,
                    file_type: FileType::Sst as u32,
                    file_abs_path: dfs.file_key(id, FileType::Sst),
                    ..Default::default()
                });
                dfs.objects.insert(
                    packed_backup_prefixed(prefix, &format!("online/{id}/snapshot.packed.meta")),
                    packed.write_to_bytes().unwrap().into(),
                );
            }
            let dfs = Arc::new(dfs);
            let dir = tempfile::tempdir().unwrap();
            let mut gc = worker(dfs.clone(), dir.path().join("gc.progress"));
            dfs.get_runtime()
                .block_on(gc.collect_packed_files())
                .unwrap();
            assert_eq!(gc.valid_files, HashSet::from([1, 2, 3]), "{prefix}");
        }
    }

    #[test]
    fn test_gc_protects_canonical_packed_files_and_rejects_corrupt_manifests() {
        let mut dfs = TestDfs::default();
        let mut packed = PackedBackup::default();
        packed.content_bucket = dfs.get_storage_name();
        for (id, path) in [
            (10, dfs.file_key(10, FileType::Sst)),
            (20, "copied/20.sst".into()),
        ] {
            packed.mut_content_file_refs().push(FileRef {
                file_id: id,
                file_type: FileType::Sst as u32,
                file_abs_path: path,
                ..Default::default()
            });
        }
        let manifest = packed_backup_prefixed(&dfs.get_prefix(), "online/snapshot.packed.meta");
        dfs.objects
            .insert(manifest.clone(), packed.write_to_bytes().unwrap().into());
        let dir = tempfile::tempdir().unwrap();
        let dfs = Arc::new(dfs);
        let mut gc = worker(dfs.clone(), dir.path().join("gc.progress"));
        dfs.get_runtime()
            .block_on(gc.collect_packed_files())
            .unwrap();
        assert!(gc.valid_files.contains(&10));
        assert!(!gc.valid_files.contains(&20));
        drop(gc);
        let mut dfs = Arc::try_unwrap(dfs).ok().unwrap();
        dfs.objects
            .insert(manifest, Bytes::from_static(b"corrupt manifest"));
        let dfs = Arc::new(dfs);
        let mut gc = worker(dfs.clone(), dir.path().join("gc.progress"));
        dfs.get_runtime()
            .block_on(gc.collect_packed_files())
            .unwrap_err();
    }

    #[test]
    fn test_gc_rejects_noncanonical_prefix_before_removing_packed_files() {
        for prefix in [
            "gc-test/",
            "/gc-test",
            "/nested/gc-test/",
            "nested/gc-test//",
            "/",
            "///",
        ] {
            let mut dfs = TestDfs {
                prefix: prefix.into(),
                page_size: 1,
                ..Default::default()
            };
            let mut packed = PackedBackup::default();
            packed.content_bucket = dfs.get_storage_name();
            packed.mut_content_file_refs().push(FileRef {
                file_id: 10,
                file_type: FileType::Sst as u32,
                file_abs_path: dfs.file_key(10, FileType::Sst),
                ..Default::default()
            });
            dfs.objects.insert(
                packed_backup_prefixed(prefix, "online/1/snapshot.packed.meta"),
                packed.write_to_bytes().unwrap().into(),
            );
            dfs.objects
                .insert(dfs.file_key(10, FileType::Sst), Bytes::new());
            let dfs = Arc::new(dfs);
            let dir = tempfile::tempdir().unwrap();

            // An unsupported manifest namespace must stop the entire GC pass.
            let err = run_gc(
                Arc::new(TestPd::default()),
                dfs.clone(),
                dir.path().join("gc.progress"),
                GcOptions {
                    protect_packed_backups: true,
                    ..Default::default()
                },
            )
            .unwrap_err();
            assert!(err.to_string().contains("DFS prefix"), "{prefix:?}: {err}");
            assert_eq!(dfs.removed.load(Ordering::SeqCst), 0, "{prefix:?}");

            // Store-only CLI collection retains its existing prefix behavior.
            run_gc(
                Arc::new(TestPd::default()),
                dfs.clone(),
                dir.path().join("gc.progress"),
                GcOptions::default(),
            )
            .unwrap();
            assert_eq!(dfs.removed.load(Ordering::SeqCst), 1, "{prefix:?}");
        }
    }

    #[test]
    fn test_gc_drains_removals_before_returning_an_error() {
        let mut dfs = TestDfs {
            fail_mark: Some(10),
            ..Default::default()
        };
        for id in 10..=12 {
            dfs.objects
                .insert(dfs.file_key(id, FileType::Sst), Bytes::new());
        }
        let dfs = Arc::new(dfs);
        let dir = tempfile::tempdir().unwrap();
        let gc = worker(dfs.clone(), dir.path().join("gc.progress"));
        let err = dfs
            .get_runtime()
            .block_on(gc.remove_garbage_files(String::new(), chrono::Utc::now()))
            .unwrap_err();
        assert!(err.to_string().contains("marker write error"));
        assert_eq!(dfs.removed.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn test_gc_store_collection_times_out_and_releases_waiting_pack() {
        for stall_body in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let mut store = Store::default();
            store.id = 1;
            store.status_address = listener.local_addr().unwrap().to_string();
            let (request_started_tx, request_started_rx) = std::sync::mpsc::sync_channel(1);
            let (release_server_tx, release_server_rx) = std::sync::mpsc::sync_channel(1);
            let server = std::thread::spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let mut request = [0; 4096];
                assert!(stream.read(&mut request).unwrap() > 0);
                if stall_body {
                    // Send successful headers and part of a body that never ends.
                    stream
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 128\r\n\r\n[[1,[10]]")
                        .unwrap();
                }
                request_started_tx.send(()).unwrap();
                // Remain unresponsive until after collection and lock release.
                let _ = release_server_rx.recv_timeout(Duration::from_secs(5));
            });

            let dfs = Arc::new(TestDfs::default());
            let dir = tempfile::tempdir().unwrap();
            let mut gc = worker(dfs.clone(), dir.path().join("gc.progress"));
            gc.pd = Arc::new(TestPd {
                stores: vec![store],
            });
            gc.valid_files = HashSet::from([99]);

            // Match the scheduler: blocking GC owns the exclusive guard, while
            // a pack waits for a shared guard on the same lock.
            let lock = Arc::new(tokio::sync::RwLock::new(()));
            let guard = dfs.get_runtime().block_on(lock.clone().write_owned());
            let pack = dfs.get_runtime().spawn(async move {
                let _guard = lock.read_owned().await;
            });
            let collection = dfs.get_runtime().spawn_blocking(move || {
                let _guard = guard;
                let result = gc.collect_valid_files(Duration::from_millis(500));
                (result, gc.valid_files)
            });
            request_started_rx
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
            let (result, valid_files) = dfs.get_runtime().block_on(async {
                let result = tokio::time::timeout(Duration::from_secs(5), collection)
                    .await
                    .unwrap()
                    .unwrap();
                tokio::time::timeout(Duration::from_secs(1), pack)
                    .await
                    .unwrap()
                    .unwrap();
                result
            });
            release_server_tx.send(()).unwrap();
            server.join().unwrap();

            let err = result.unwrap_err();
            assert!(err.to_string().contains("collect_valid_files"), "{err}");
            assert_eq!(valid_files, HashSet::from([99]));
            assert_eq!(dfs.removed.load(Ordering::SeqCst), 0);
        }
    }
}
