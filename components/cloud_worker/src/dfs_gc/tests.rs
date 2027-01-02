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
    convert::Infallible,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use async_trait::async_trait;
use bytes::Bytes;
use engine_traits::{GetObjectOptions, ListObjectContent};
use hyper::{
    Body, Response, StatusCode,
    service::{make_service_fn, service_fn},
};
use kvengine::dfs::{self, Options, Tagging};
use pd_client::PdFuture;
use protobuf::Message;
use rfenginepb::{InitialSnapshot, RaftLogBackupMeta, RaftLogSegmentMeta};
use rfstore::store::{peer_storage::encode_snap_data, raft_log_backup::format::SegmentMeta};
use security::GetSecurityManager;

use super::*;

struct TestPd {
    store: Store,
    change_topology: bool,
    calls: AtomicUsize,
}

impl GetSecurityManager for TestPd {}

#[async_trait]
impl PdClient for TestPd {
    fn get_all_stores_async(&self, exclude_tombstone: bool) -> PdFuture<Vec<Store>> {
        assert!(exclude_tombstone);
        let mut store = self.store.clone();
        if self.calls.fetch_add(1, Ordering::SeqCst) > 0 && self.change_topology {
            store.id += 1;
        }
        Box::pin(async move { Ok(vec![store]) })
    }
}

/// A small object store: copies and deletes change the listing.
#[derive(Default)]
struct TestDfs {
    objects: Mutex<Vec<ListObjectContent>>,
    /// `(source, target, tags written to the target)` of every copy request.
    /// `None` keeps the source's tags.
    copies: Mutex<Vec<(String, String, Option<String>)>>,
    deletes: Mutex<Vec<String>>,
    raft_manifest: Option<Bytes>,
    segment: Option<Bytes>,
    segment_reads: AtomicUsize,
    fail_second_page: bool,
    fail_backup_listing: bool,
    fail_copy: bool,
    /// The source expires just before the copy reaches it.
    source_expires: bool,
    fail_delete: bool,
}

impl TestDfs {
    fn keys(&self) -> Vec<String> {
        let mut keys: Vec<_> = self
            .objects
            .lock()
            .unwrap()
            .iter()
            .map(|o| o.key.clone())
            .collect();
        keys.sort();
        keys
    }
}

// A regular function keeps async_trait's generated return expression from
// triggering diverging_sub_expression while still failing unexpected calls.
fn unexpected_dfs_call<T>(operation: &str) -> T {
    panic!("unexpected DFS operation: {}", operation)
}

#[async_trait]
impl Dfs for TestDfs {
    async fn exists(&self, _: u64, _: Options) -> dfs::Result<bool> {
        unexpected_dfs_call("exists")
    }

    async fn size(&self, _: u64, _: Options) -> dfs::Result<u64> {
        unexpected_dfs_call("size")
    }

    async fn read_file(&self, id: u64, opts: Options) -> dfs::Result<Bytes> {
        assert_eq!(opts.file_type, FileType::RaftLogSegmentMeta);
        assert_eq!(id, 101);
        self.segment_reads.fetch_add(1, Ordering::Relaxed);
        self.segment.clone().ok_or(dfs::Error::NotExists(id))
    }

    async fn get_object(&self, key: String, _: String, _: GetObjectOptions) -> dfs::Result<Bytes> {
        assert_eq!(key, RAFT_MANIFEST);
        Ok(self.raft_manifest.clone().unwrap())
    }

    async fn create(&self, _: u64, _: Bytes, _: Options) -> dfs::Result<()> {
        unexpected_dfs_call("create")
    }

    async fn remove(&self, _: u64, _: Option<u64>, _: Options) {
        unexpected_dfs_call("remove")
    }

    async fn permanently_remove(&self, _: u64, _: Options) -> dfs::Result<()> {
        unexpected_dfs_call("permanently_remove")
    }

    fn get_runtime(&self) -> &tokio::runtime::Runtime {
        unreachable!("the worker owns its runtime")
    }

    fn get_prefix(&self) -> String {
        "cluster".into()
    }

    fn get_storage_name(&self) -> String {
        "bucket".into()
    }

    async fn list(
        &self,
        start_after: &str,
        prefix: Option<&str>,
        _: Option<u32>,
    ) -> dfs::Result<(Vec<ListObjectContent>, bool, Option<String>)> {
        let objects = self.objects.lock().unwrap().clone();
        match prefix {
            Some("gc_deleted/") => {
                let recycled = objects
                    .into_iter()
                    .filter(|o| o.key.starts_with("cluster/gc_deleted/"))
                    .collect();
                return Ok((recycled, false, None));
            }
            Some(_) if self.fail_backup_listing => {
                return Err(dfs::Error::Other("backup listing failed".into()));
            }
            Some("raft_log_backup/") if self.raft_manifest.is_some() => {
                return Ok((
                    vec![ListObjectContent {
                        key: RAFT_MANIFEST.into(),
                        etag: "immutable".into(),
                        ..Default::default()
                    }],
                    false,
                    None,
                ));
            }
            Some(_) => return Ok((vec![], false, None)),
            None => {}
        }
        if self.fail_second_page && !start_after.is_empty() {
            return Err(dfs::Error::Other("inventory page failed".into()));
        }
        Ok((
            objects,
            self.fail_second_page,
            self.fail_second_page.then(|| "next-page".into()),
        ))
    }

    async fn exist(&self, key: String, _: String) -> dfs::Result<bool> {
        Ok(self.objects.lock().unwrap().iter().any(|o| o.key == key))
    }

    async fn raw_copy_object(
        &self,
        source: &str,
        target: &str,
        tagging: Option<&Tagging>,
        _: Option<&str>,
    ) -> dfs::Result<()> {
        self.copies.lock().unwrap().push((
            source.into(),
            target.into(),
            tagging.map(Tagging::to_url_encoded),
        ));
        let mut objects = self.objects.lock().unwrap();
        if self.source_expires {
            objects.retain(|o| Some(o.key.as_str()) != source.strip_prefix("bucket/"));
        }
        if self.fail_copy || self.source_expires {
            return Err(dfs::Error::Other("copy failed".into()));
        }
        let mut copy = objects
            .iter()
            .find(|o| Some(o.key.as_str()) == source.strip_prefix("bucket/"))
            .expect("copy source exists")
            .clone();
        copy.key = target.into();
        objects.retain(|o| o.key != target);
        objects.push(copy);
        Ok(())
    }

    async fn delete_object(&self, key: String, _: String) -> dfs::Result<()> {
        if self.fail_delete {
            return Err(dfs::Error::Other("delete is not permitted".into()));
        }
        self.objects.lock().unwrap().retain(|o| o.key != key);
        self.deletes.lock().unwrap().push(key);
        Ok(())
    }
}

struct RootServer(tokio::task::JoinHandle<()>);

impl Drop for RootServer {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn root_server(status: StatusCode, complete: bool, roots: &[u64]) -> (Store, RootServer) {
    let body = serde_json::to_string(&DfsGcRoots {
        files: vec![(1, roots.to_vec())],
        snapshots: Vec::new(),
    })
    .unwrap();
    root_response(status, complete.then_some("2"), body).await
}

async fn root_response(
    status: StatusCode,
    version: Option<&'static str>,
    body: String,
) -> (Store, RootServer) {
    let service = make_service_fn(move |_| {
        let body = body.clone();
        async move {
            Ok::<_, Infallible>(service_fn(move |request| {
                assert_eq!(request.uri().path(), "/kvengine/files");
                assert_eq!(request.uri().query(), Some("dfs_gc_roots=2"));
                let mut response = Response::builder().status(status);
                if let Some(version) = version {
                    response = response.header("x-cse-dfs-gc-roots", version);
                }
                let response = response.body(Body::from(body.clone())).unwrap();
                async move { Ok::<_, Infallible>(response) }
            }))
        }
    });
    let server = hyper::Server::bind(&"127.0.0.1:0".parse().unwrap()).serve(service);
    let mut store = Store::new();
    store.id = 1;
    store.status_address = server.local_addr().to_string();
    let server = RootServer(tokio::spawn(async move { server.await.unwrap() }));
    (store, server)
}

/// An SST that the store roots of a test reference, so that the namespace is
/// seen to belong to the cluster.
const LIVE: u64 = 99;

fn object(dfs: &TestDfs, id: u64) -> ListObjectContent {
    ListObjectContent {
        key: dfs.file_key(id, FileType::Sst),
        last_modified: (Utc::now() - chrono::Duration::days(10)).to_rfc3339(),
        size: 50,
        ..Default::default()
    }
}

/// The object as GC leaves it in the recycle path.
fn recycled(dfs: &TestDfs, id: u64) -> ListObjectContent {
    let mut object = object(dfs, id);
    object.key = recycle_key(&dfs.get_prefix(), &object.key).unwrap();
    object
}

/// A worker whose history already holds every current canonical SST as a
/// candidate that lost its roots four days ago, last confirmed two hours ago.
fn worker(dfs: Arc<TestDfs>, store: Store, change_topology: bool) -> Worker {
    let candidates = dfs
        .objects
        .lock()
        .unwrap()
        .iter()
        .filter_map(|object| {
            let (id, _) = try_parse_sst_file_id(&object.key)?;
            if dfs.file_key(id, FileType::Sst) != object.key {
                return None;
            }
            let candidate = state::Candidate {
                object: Object {
                    modified: DateTime::parse_from_rfc3339(&object.last_modified)
                        .unwrap()
                        .into(),
                    size: object.size,
                },
                first_zero_ref: Utc::now() - chrono::Duration::days(4),
            };
            Some((id, candidate))
        })
        .collect();
    Worker {
        config: DfsGcConfig {
            mode: DfsGcMode::Move,
            ..Default::default()
        },
        pd: Arc::new(TestPd {
            store,
            change_topology,
            calls: AtomicUsize::new(0),
        }),
        cluster_id: 7,
        bucket: dfs.get_storage_name(),
        dfs,
        state: State {
            last_completed_at: Some(Utc::now() - chrono::Duration::hours(2)),
            candidates,
        },
        backups: RetainedRootCollector::default(),
        halt_reason: None,
    }
}

#[tokio::test]
async fn test_gc_thread_waits_for_online_pack_and_releases_lock_after_round() {
    let (store, _server) = root_server(StatusCode::OK, true, &[LIVE]).await;
    let dfs = Arc::new(TestDfs::default());
    dfs.objects.lock().unwrap().push(object(&dfs, 11));
    let mut worker = worker(dfs.clone(), store, false);
    dfs.objects.lock().unwrap().push(object(&dfs, LIVE));
    let lifecycle = WorkerLifecycle::default();
    let _shutdown = lifecycle.close_on_drop();
    let gate = Arc::new(tokio::sync::RwLock::new(()));
    let online_pack = gate.read().await;
    let job = tokio::task::spawn_blocking({
        let gate = gate.clone();
        let lifecycle = lifecycle.clone();
        move || worker.run(&lifecycle, &gate)
    });
    // Once GC is queued, Tokio will not admit another reader ahead of it.
    tokio::time::timeout(Duration::from_secs(10), async {
        while gate.try_read().is_ok() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(dfs.deletes.lock().unwrap().is_empty());
    drop(online_pack);
    let _next_pack = tokio::time::timeout(Duration::from_secs(10), gate.read())
        .await
        .unwrap();
    lifecycle.close();
    job.await.unwrap();
    assert_eq!(*dfs.deletes.lock().unwrap(), [object(&dfs, 11).key]);
}

#[tokio::test]
async fn test_store_roots_require_snapshot_inventory_and_current_version() {
    let snapshot = DfsGcSnapshot {
        region_id: 7,
        segment_meta_id: 101,
        ordinal: 0,
        index: 42,
    };
    let body = serde_json::to_string(&DfsGcRoots {
        files: vec![(7, vec![LIVE])],
        snapshots: vec![snapshot, snapshot],
    })
    .unwrap();
    let (store, _server) = root_response(StatusCode::OK, Some("2"), body.clone()).await;
    let worker = worker(Arc::new(TestDfs::default()), store, false);
    let live = worker.collect_live_roots().await.unwrap();
    assert_eq!(live.files, HashSet::from([LIVE]));
    assert_eq!(live.snapshots, HashSet::from([snapshot]));

    // A legacy Store or a partial response must stop GC before the first move.
    for (version, body) in [("1", body), ("2", r#"{"files":[[7,[99]]}"#.into())] {
        let (store, _server) = root_response(StatusCode::OK, Some(version), body).await;
        collect_store_roots(store, worker.pd.get_security_mgr().clone())
            .await
            .unwrap_err();
    }
}

const RAFT_MANIFEST: &str = "cluster/raft_log_backup/k0000000000000001/0000000000000064.meta";

fn initial_snapshot(region_id: u64, file: u64) -> InitialSnapshot {
    let mut region = kvproto::metapb::Region::new();
    region.id = region_id;
    region.mut_region_epoch().version = 1;
    let mut cs = kvenginepb::ChangeSet::new();
    cs.shard_id = region_id;
    cs.shard_ver = 1;
    cs.mut_snapshot().data_sequence = 5;
    cs.mut_snapshot().l0_creates.push(kvenginepb::L0Create {
        id: file,
        ..Default::default()
    });
    let mut snapshot = InitialSnapshot::new();
    snapshot.index = 5;
    snapshot.set_snapshot_data(encode_snap_data(&region, &cs));
    snapshot
}

#[tokio::test]
async fn test_raft_log_roots_protect_live_and_retained_snapshots_and_dependencies() {
    // An ingest can refresh the layout without advancing the snapshot index.
    // Both ordinals for the same Region and index must remain protected.
    let body = serde_json::to_string(&DfsGcRoots {
        files: vec![(1, vec![LIVE])],
        snapshots: vec![DfsGcSnapshot {
            region_id: 1,
            segment_meta_id: 101,
            ordinal: 0,
            index: 5,
        }],
    })
    .unwrap();
    let (store, _server) = root_response(StatusCode::OK, Some("2"), body).await;
    let mut segment = RaftLogSegmentMeta::new();
    segment.initial_snapshots.push(initial_snapshot(1, 11));
    segment.initial_snapshots.push(initial_snapshot(1, 12));
    segment.initial_snapshots.push(initial_snapshot(3, 14));
    let mut manifest = RaftLogBackupMeta::new();
    manifest.version = RaftLogBackupMeta::VERSION;
    manifest.segment_meta_id_upper_bound = 102;
    manifest.cluster_id = 7;
    manifest.backup_ts = 100;
    let mut region = rfenginepb::RegionMeta::new();
    region.region_id = 1;
    let state = region.mut_state();
    state.exported_index = 8;
    state.nop_after_index = 7;
    let snapshot = state.mut_initial_snapshot();
    snapshot.index = 5;
    snapshot.segment_meta_id = 101;
    snapshot.ordinal = 1;
    // A file can also be needed before its recorded last use.
    state.dependency_objects.push(rfenginepb::FileDependency {
        file_type: FileType::Sst as u32,
        file_id: 13,
        index: 8,
        ..Default::default()
    });
    manifest.regions.push(region);
    let mut region = rfenginepb::RegionMeta::new();
    region.region_id = 3;
    region.mut_state().exported_index = 5;
    region.mut_state().nop_after_index = 5;
    let snapshot = region.mut_state().mut_initial_snapshot();
    snapshot.index = 5;
    snapshot.segment_meta_id = 101;
    snapshot.ordinal = 2;
    manifest.regions.push(region);

    let dfs = Arc::new(TestDfs {
        raft_manifest: Some(manifest.write_to_bytes().unwrap().into()),
        segment: Some(SegmentMeta::encode(segment).unwrap()),
        ..Default::default()
    });
    dfs.objects.lock().unwrap().push(object(&dfs, 15));
    let mut worker = worker(dfs.clone(), store, false);
    dfs.objects
        .lock()
        .unwrap()
        .extend([LIVE, 11, 12, 13, 14].map(|id| object(&dfs, id)));
    let summary = worker.round().await.unwrap();
    assert_eq!(summary.backup_manifests, 1);
    assert_eq!(summary.backup_only_ref.objects, 4);
    assert_eq!(dfs.segment_reads.load(Ordering::Relaxed), 1);
    assert_eq!(*dfs.deletes.lock().unwrap(), [object(&dfs, 15).key]);
}

#[tokio::test]
async fn test_unresolvable_active_snapshot_aborts_before_reclaim_without_a_manifest() {
    let body = serde_json::to_string(&DfsGcRoots {
        files: vec![(1, vec![LIVE])],
        snapshots: vec![DfsGcSnapshot {
            region_id: 1,
            segment_meta_id: 101,
            ordinal: 0,
            index: 5,
        }],
    })
    .unwrap();
    let (store, _server) = root_response(StatusCode::OK, Some("2"), body).await;
    for snapshot in [
        None,
        Some(initial_snapshot(2, 11)),
        Some({
            let mut snapshot = initial_snapshot(1, 11);
            snapshot.index += 1;
            snapshot
        }),
    ] {
        let dfs = Arc::new(TestDfs {
            segment: snapshot.map(|snapshot| {
                let mut segment = RaftLogSegmentMeta::new();
                segment.initial_snapshots.push(snapshot);
                SegmentMeta::encode(segment).unwrap()
            }),
            ..Default::default()
        });
        *dfs.objects.lock().unwrap() = vec![object(&dfs, 11), object(&dfs, LIVE)];
        let mut worker = worker(dfs.clone(), store.clone(), false);
        let last = worker.state.last_completed_at;
        assert_eq!(worker.round().await.unwrap_err().0, Stage::BackupRoots);
        assert_eq!(worker.state.last_completed_at, last);
        assert!(dfs.copies.lock().unwrap().is_empty());
        assert!(dfs.deletes.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn test_incomplete_round_never_moves_or_changes_history() {
    for (status, complete, fail_second_page, fail_backup_listing, change_topology, stage) in [
        (
            StatusCode::SERVICE_UNAVAILABLE,
            true,
            false,
            false,
            false,
            Stage::StoreRoots,
        ),
        (
            StatusCode::OK,
            false,
            false,
            false,
            false,
            Stage::StoreRoots,
        ),
        (StatusCode::OK, true, true, false, false, Stage::Listing),
        (StatusCode::OK, true, false, true, false, Stage::BackupRoots),
        (
            StatusCode::OK,
            true,
            false,
            false,
            true,
            Stage::TopologyChanged,
        ),
    ] {
        let (store, _server) = root_server(status, complete, &[LIVE]).await;
        let dfs = Arc::new(TestDfs {
            fail_second_page,
            fail_backup_listing,
            ..Default::default()
        });
        *dfs.objects.lock().unwrap() = vec![object(&dfs, 11), object(&dfs, LIVE)];
        let mut worker = worker(dfs.clone(), store, change_topology);
        let before = format!("{:?}", worker.state);
        assert_eq!(worker.round().await.unwrap_err().0, stage);
        assert!(dfs.copies.lock().unwrap().is_empty());
        assert!(dfs.deletes.lock().unwrap().is_empty());
        assert_eq!(format!("{:?}", worker.state), before);
    }
}

#[tokio::test]
async fn test_complete_round_moves_only_canonical_unreferenced_ssts() {
    let (store, _server) = root_server(StatusCode::OK, true, &[12]).await;
    let dfs = Arc::new(TestDfs::default());
    let dead = object(&dfs, 11);
    let live = object(&dfs, 12);
    let mut foreign = object(&dfs, 13);
    foreign.key = format!("another-cluster/{}", foreign.key);
    let mut copied = object(&dfs, 14);
    copied.key = format!("cluster/packed_backup/{}", copied.key);
    dfs.objects.lock().unwrap().push(dead.clone());
    let mut worker = worker(dfs.clone(), store, false);
    dfs.objects
        .lock()
        .unwrap()
        .extend([live.clone(), foreign.clone(), copied.clone()]);
    worker.round().await.unwrap();

    // The copy lands in the recycle path, without the original's tags,
    // before the original is deleted.
    let recycled = recycled(&dfs, 11);
    assert_eq!(
        *dfs.copies.lock().unwrap(),
        vec![(
            format!("bucket/{}", dead.key),
            recycled.key.clone(),
            Some(String::new())
        )]
    );
    assert_eq!(*dfs.deletes.lock().unwrap(), vec![dead.key]);
    let mut remaining = vec![live.key, foreign.key, copied.key, recycled.key];
    remaining.sort();
    assert_eq!(dfs.keys(), remaining);
}

#[tokio::test]
async fn test_failed_copy_keeps_the_original_and_its_candidate() {
    let (store, _server) = root_server(StatusCode::OK, true, &[LIVE]).await;
    let dfs = Arc::new(TestDfs {
        fail_copy: true,
        ..Default::default()
    });
    dfs.objects.lock().unwrap().push(object(&dfs, 11));
    let mut worker = worker(dfs.clone(), store, false);
    dfs.objects.lock().unwrap().push(object(&dfs, LIVE));
    let before = dfs.keys();
    let summary = worker.round().await.unwrap();
    assert_eq!(summary.delete_errors, 1);
    assert!(dfs.deletes.lock().unwrap().is_empty());
    assert_eq!(dfs.keys(), before);
    assert!(worker.state.candidates.contains_key(&11));
}

#[tokio::test]
async fn test_repeated_copy_failures_stop_the_round() {
    let (store, _server) = root_server(StatusCode::OK, true, &[LIVE]).await;
    let dfs = Arc::new(TestDfs {
        fail_copy: true,
        ..Default::default()
    });
    let dead = MAX_CONSECUTIVE_COPY_FAILURES + 5;
    *dfs.objects.lock().unwrap() = (0..dead).map(|id| object(&dfs, 1000 + id)).collect();
    let mut worker = worker(dfs.clone(), store, false);
    dfs.objects.lock().unwrap().push(object(&dfs, LIVE));
    worker.config.concurrency = 1;
    let summary = worker.round().await.unwrap();
    assert_eq!(summary.eligible.objects, dead);
    assert_eq!(summary.delete_errors, MAX_CONSECUTIVE_COPY_FAILURES);
    assert_eq!(
        dfs.copies.lock().unwrap().len() as u64,
        MAX_CONSECUTIVE_COPY_FAILURES
    );
    assert!(dfs.deletes.lock().unwrap().is_empty());
}

#[tokio::test]
async fn test_source_that_expired_after_listing_is_not_a_failure() {
    let (store, _server) = root_server(StatusCode::OK, true, &[LIVE]).await;
    let dfs = Arc::new(TestDfs {
        source_expires: true,
        ..Default::default()
    });
    dfs.objects.lock().unwrap().push(object(&dfs, 11));
    let mut worker = worker(dfs.clone(), store, false);
    let live = object(&dfs, LIVE);
    dfs.objects.lock().unwrap().push(live.clone());
    let summary = worker.round().await.unwrap();
    assert_eq!(summary.delete_errors, 0);
    assert_eq!(summary.deleted, Usage::default());
    assert!(dfs.deletes.lock().unwrap().is_empty());
    assert_eq!(dfs.keys(), vec![live.key]);
}

#[tokio::test]
async fn test_failed_delete_stops_copying_more_candidates() {
    let (store, _server) = root_server(StatusCode::OK, true, &[LIVE]).await;
    let dfs = Arc::new(TestDfs {
        fail_delete: true,
        ..Default::default()
    });
    let originals = vec![object(&dfs, 11), object(&dfs, 12), object(&dfs, 13)];
    *dfs.objects.lock().unwrap() = originals.clone();
    let mut worker = worker(dfs.clone(), store, false);
    dfs.objects.lock().unwrap().push(object(&dfs, LIVE));
    worker.config.concurrency = 1;
    let summary = worker.round().await.unwrap();
    assert_eq!(summary.delete_errors, 1);
    // One copy was made before the delete failed; every original is kept.
    assert_eq!(dfs.copies.lock().unwrap().len(), 1);
    for (id, original) in (11..).zip(originals) {
        assert!(dfs.keys().contains(&original.key));
        assert!(worker.state.candidates.contains_key(&id));
    }
}

#[tokio::test]
async fn test_rewritten_object_starts_a_new_grace_period() {
    let (store, _server) = root_server(StatusCode::OK, true, &[LIVE]).await;
    let dfs = Arc::new(TestDfs::default());
    dfs.objects.lock().unwrap().push(object(&dfs, 11));
    let mut worker = worker(dfs.clone(), store, false);
    dfs.objects.lock().unwrap().push(object(&dfs, LIVE));

    // The key was written again after the candidate was recorded.
    let rewritten = Utc::now() - chrono::Duration::days(1);
    dfs.objects.lock().unwrap()[0].last_modified = rewritten.to_rfc3339();
    worker.round().await.unwrap();
    assert!(dfs.copies.lock().unwrap().is_empty());
    assert!(dfs.deletes.lock().unwrap().is_empty());
    let candidate = &worker.state.candidates[&11];
    assert_eq!(candidate.object.modified, rewritten);
    assert!(Utc::now() - candidate.first_zero_ref < chrono::Duration::minutes(1));
}

#[tokio::test]
async fn test_delete_mode_removes_the_sst_without_a_recycled_copy() {
    let (store, _server) = root_server(StatusCode::OK, true, &[12]).await;
    let dfs = Arc::new(TestDfs::default());
    let dead = object(&dfs, 11);
    let live = object(&dfs, 12);
    dfs.objects.lock().unwrap().push(dead.clone());
    let mut worker = worker(dfs.clone(), store, false);
    dfs.objects.lock().unwrap().push(live.clone());
    worker.config.mode = DfsGcMode::Delete;

    let summary = worker.round().await.unwrap();

    assert!(dfs.copies.lock().unwrap().is_empty());
    assert_eq!(*dfs.deletes.lock().unwrap(), vec![dead.key]);
    assert_eq!(dfs.keys(), vec![live.key]);
    assert_eq!(
        summary.deleted,
        Usage {
            objects: 1,
            bytes: 50
        }
    );
}

#[tokio::test]
async fn test_dryrun_round_records_candidates_without_moving() {
    let (store, _server) = root_server(StatusCode::OK, true, &[LIVE]).await;
    let dfs = Arc::new(TestDfs::default());
    dfs.objects.lock().unwrap().push(object(&dfs, 11));
    let mut worker = worker(dfs.clone(), store, false);
    dfs.objects.lock().unwrap().push(object(&dfs, LIVE));
    worker.config.mode = DfsGcMode::Dryrun;
    let before = worker.state.last_completed_at;
    worker.round().await.unwrap();
    assert!(dfs.copies.lock().unwrap().is_empty());
    assert!(dfs.deletes.lock().unwrap().is_empty());
    assert_eq!(worker.state.candidates.len(), 1);
    assert!(worker.state.last_completed_at > before);
}

#[tokio::test]
async fn test_referenced_sst_left_only_in_recycle_path_halts_gc_until_restart() {
    let (store, _server) = root_server(StatusCode::OK, true, &[12]).await;
    let dfs = Arc::new(TestDfs::default());
    let dead = object(&dfs, 11);
    dfs.objects.lock().unwrap().push(dead.clone());
    let mut restarted = worker(dfs.clone(), store.clone(), false);
    dfs.objects.lock().unwrap().push(object(&dfs, 12));
    let mut worker = worker(dfs.clone(), store, false);

    // The missing original takes precedence over a returning reference.
    *dfs.objects.lock().unwrap() = vec![dead.clone(), recycled(&dfs, 12)];
    let before = format!("{:?}", worker.state);
    assert_eq!(worker.round().await.unwrap_err().0, Stage::RecycledInUse);
    assert!(dfs.copies.lock().unwrap().is_empty());
    assert!(dfs.deletes.lock().unwrap().is_empty());
    assert_eq!(format!("{:?}", worker.state), before);

    // Restoring the original does not resume this worker.
    dfs.objects.lock().unwrap().push(object(&dfs, 12));
    assert_eq!(worker.round().await.unwrap_err().0, Stage::RecycledInUse);
    assert!(dfs.deletes.lock().unwrap().is_empty());

    // A restarted worker runs again; the leftover copy is harmless.
    restarted.round().await.unwrap();
    assert_eq!(*dfs.deletes.lock().unwrap(), vec![dead.key]);
}

#[tokio::test]
async fn test_restore_recycled_puts_back_only_missing_originals() {
    let dfs = TestDfs::default();
    let lost = recycled(&dfs, 11);
    let kept = object(&dfs, 12);
    let mut unknown = object(&dfs, 13);
    unknown.key = format!("cluster/gc_deleted/packed_backup/{}", unknown.key);
    *dfs.objects.lock().unwrap() = vec![lost.clone(), recycled(&dfs, 12), kept, unknown];
    let before = dfs.keys();

    let summary = restore_recycled(&dfs, NonZeroUsize::new(4).unwrap())
        .await
        .unwrap();
    assert_eq!(
        summary,
        RestoreSummary {
            restored: 1,
            skipped: 1,
        }
    );
    // The restored object drops any tag carried by its recycled copy.
    let original = dfs.file_key(11, FileType::Sst);
    assert_eq!(
        *dfs.copies.lock().unwrap(),
        vec![(
            format!("bucket/{}", lost.key),
            original.clone(),
            Some(String::new())
        )]
    );
    let mut after = before;
    after.push(original);
    after.sort();
    assert_eq!(dfs.keys(), after);

    // Restoring again finds every original in place.
    let summary = restore_recycled(&dfs, NonZeroUsize::new(4).unwrap())
        .await
        .unwrap();
    assert_eq!(
        summary,
        RestoreSummary {
            restored: 0,
            skipped: 2,
        }
    );
}

#[test]
fn test_recycle_key_keeps_the_original_location() {
    let key = "cluster/3f/0000000000a1b2c3.sst";
    let recycled = recycle_key("cluster", key).unwrap();
    assert_eq!(recycled, "cluster/gc_deleted/3f/0000000000a1b2c3.sst");
    assert_eq!(original_key("cluster", &recycled).unwrap(), key);
    assert_eq!(
        recycle_key("cluster", "another/3f/0000000000a1b2c3.sst"),
        None
    );
    assert_eq!(
        recycle_key("cluster", "cluster2/3f/0000000000a1b2c3.sst"),
        None
    );
    assert_eq!(original_key("cluster", key), None);
    assert_eq!(
        original_key("cluster", "cluster/gc_deleted2/3f/x.sst"),
        None
    );
}

#[test]
fn test_mode_names_in_config() {
    for (name, mode) in [
        ("dryrun", DfsGcMode::Dryrun),
        ("move", DfsGcMode::Move),
        ("delete", DfsGcMode::Delete),
    ] {
        let config: DfsGcConfig = toml::from_str(&format!("mode = '{name}'")).unwrap();
        assert_eq!(config.mode, mode);
        assert_eq!(mode.as_str(), name);
    }
    toml::from_str::<DfsGcConfig>("mode = 'purge'").unwrap_err();
}

#[test]
fn test_enabled_config_requires_explicit_prefix() {
    let mut config: crate::Config =
        toml::from_str("[dfs]\nprefix = 'cluster'\n[dfs-gc]\nenabled = true\n").unwrap();
    assert_eq!(config.dfs_gc.mode, DfsGcMode::Dryrun);
    config.validate().unwrap();
    config.dfsgc.interval = ReadableDuration::hours(1);
    assert!(
        config
            .validate()
            .unwrap_err()
            .to_string()
            .contains("dfsgc.interval")
    );
    config.dfsgc.interval = ReadableDuration::ZERO;
    // Backup manifests are listed under the prefix as written, so a
    // slash-wrapped prefix would hide them.
    for prefix in ["", "/", "/cluster", "cluster/"] {
        config.dfs.prefix = prefix.into();
        config.validate().unwrap_err();
    }
    // A disabled GC never runs, so its settings do not block worker startup.
    config.dfs_gc.enabled = false;
    config.dfs.prefix.clear();
    config.validate().unwrap();
}

#[test]
fn test_zero_ref_grace_can_be_one_round_and_must_exceed_timeout() {
    let mut config: crate::Config =
        toml::from_str("[dfs]\nprefix = 'cluster'\n[dfs-gc]\nenabled = true\n").unwrap();
    assert_eq!(config.dfs_gc.zero_ref_grace, ReadableDuration::hours(72));
    config.dfs_gc.zero_ref_grace = config.dfs_gc.round_interval;
    config.validate().unwrap();

    config.dfs_gc.zero_ref_grace = ReadableDuration::minutes(59);
    assert!(
        config
            .validate()
            .unwrap_err()
            .to_string()
            .contains("round interval")
    );

    config.dfs_gc.zero_ref_grace = config.dfs_gc.round_interval;
    config.dfs_gc.round_timeout = config.dfs_gc.zero_ref_grace;
    assert!(
        config
            .validate()
            .unwrap_err()
            .to_string()
            .contains("round-timeout")
    );
}

#[tokio::test]
async fn test_round_summary_classifies_every_canonical_sst() {
    let (store, _server) = root_server(StatusCode::OK, true, &[12]).await;
    let dfs = Arc::new(TestDfs::default());
    let eligible = object(&dfs, 11);
    let live = object(&dfs, 12);
    dfs.objects.lock().unwrap().push(eligible.clone());
    let mut worker = worker(dfs.clone(), store, false);
    dfs.objects.lock().unwrap().push(live);
    // Observed for the first time in this round.
    let mut candidate = object(&dfs, 13);
    candidate.size = 70;
    let mut young = object(&dfs, 14);
    young.last_modified = Utc::now().to_rfc3339();
    young.size = 30;
    // Moved by an earlier round and not expired yet.
    let mut expiring = recycled(&dfs, 15);
    expiring.size = 20;
    dfs.objects
        .lock()
        .unwrap()
        .extend([candidate.clone(), young.clone(), expiring]);

    let summary = worker.round().await.unwrap();

    assert_eq!(summary.stores, 1);
    assert_eq!(summary.store_file_ids, 1);
    assert_eq!(summary.scanned, 5);
    let usage = |bytes| Usage { objects: 1, bytes };
    assert_eq!(summary.store_ref, usage(50));
    assert_eq!(summary.backup_only_ref, Usage::default());
    assert_eq!(summary.too_young, usage(30));
    assert_eq!(summary.candidate, usage(70));
    assert_eq!(summary.eligible, usage(50));
    assert_eq!(summary.unreferenced_bytes, [70, 0, 50, 0]);
    assert!(summary.oldest_candidate_age_secs >= 4 * 24 * 3600);
    assert_eq!(summary.recycled, usage(20));
    assert_eq!(summary.deleted, usage(50));
    assert_eq!(*dfs.deletes.lock().unwrap(), vec![eligible.key]);
}

#[tokio::test]
async fn test_eligible_sst_referenced_again_halts_entire_batch_until_restart() {
    for mode in [DfsGcMode::Move, DfsGcMode::Delete] {
        let (store, server) = root_server(StatusCode::OK, true, &[12]).await;
        let dfs = Arc::new(TestDfs::default());
        // Both SSTs passed grace last round. Only 12 has regained a root.
        *dfs.objects.lock().unwrap() = vec![object(&dfs, 11), object(&dfs, 12)];
        let mut gc = worker(dfs.clone(), store, false);
        gc.config.mode = mode;
        let before = format!("{:?}", gc.state);
        assert_eq!(gc.round().await.unwrap_err().0, Stage::RereferencedEligible);
        assert_eq!(format!("{:?}", gc.state), before);

        // Later rounds must return the same reason without fetching roots.
        drop(server);
        assert_eq!(gc.round().await.unwrap_err().0, Stage::RereferencedEligible);
        assert!(dfs.copies.lock().unwrap().is_empty());
        assert!(dfs.deletes.lock().unwrap().is_empty());

        // A fresh worker observes 11 for a full grace period again.
        let (store, _server) = root_server(StatusCode::OK, true, &[12]).await;
        let mut restarted = worker(dfs.clone(), store, false);
        restarted.config.mode = mode;
        restarted.state = State::default();
        let summary = restarted.round().await.unwrap();
        assert_eq!(summary.candidate.objects, 1);
        assert_eq!(summary.eligible.objects, 0);
        assert!(dfs.copies.lock().unwrap().is_empty());
        assert!(dfs.deletes.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn test_reference_to_deleted_sst_halts_before_deleting_another_sst() {
    let (store, _server) = root_server(StatusCode::OK, true, &[LIVE, 12]).await;
    let dfs = Arc::new(TestDfs::default());
    let eligible = object(&dfs, 11);
    *dfs.objects.lock().unwrap() = vec![eligible.clone(), object(&dfs, 12)];
    let mut gc = worker(dfs.clone(), store, false);
    gc.config.mode = DfsGcMode::Delete;
    // The previous round deleted 12. There is no original or recycled copy.
    *dfs.objects.lock().unwrap() = vec![eligible, object(&dfs, LIVE)];
    assert_eq!(gc.round().await.unwrap_err().0, Stage::RereferencedEligible);
    assert!(dfs.deletes.lock().unwrap().is_empty());
}

#[tokio::test]
async fn test_reference_returning_within_grace_does_not_halt_reclamation() {
    let (store, _server) = root_server(StatusCode::OK, true, &[12]).await;
    let dfs = Arc::new(TestDfs::default());
    *dfs.objects.lock().unwrap() = vec![object(&dfs, 11), object(&dfs, 12)];
    let mut gc = worker(dfs.clone(), store, false);
    gc.state.candidates.get_mut(&12).unwrap().first_zero_ref =
        Utc::now() - chrono::Duration::hours(3);
    let summary = gc.round().await.unwrap();
    assert_eq!(summary.rereferenced_candidates, 1);
    assert_eq!(summary.rereferenced_eligible, 0);
    assert_eq!(*dfs.deletes.lock().unwrap(), [object(&dfs, 11).key]);
}

#[tokio::test]
async fn test_dryrun_reports_references_returning_before_and_after_grace() {
    let (store, _server) = root_server(StatusCode::OK, true, &[11, 12, 13]).await;
    let dfs = Arc::new(TestDfs::default());
    let missed = object(&dfs, 11);
    *dfs.objects.lock().unwrap() = vec![missed.clone(), object(&dfs, 12), object(&dfs, 13)];
    let mut worker = worker(dfs.clone(), store, false);
    worker.config.mode = DfsGcMode::Dryrun;
    // The previous round, two hours ago, found 11 eligible. 12 had been a
    // candidate for a day, and 13 was one hour short of the grace period.
    for (id, unreferenced_for) in [(12, 24), (13, 73)] {
        worker.state.candidates.get_mut(&id).unwrap().first_zero_ref =
            Utc::now() - chrono::Duration::hours(unreferenced_for);
    }

    let summary = worker.round().await.unwrap();

    assert_eq!(summary.rereferenced_eligible, 1);
    assert_eq!(summary.rereferenced_eligible_sample, vec![missed.key]);
    assert_eq!(summary.rereferenced_candidates, 2);
    assert!(worker.state.candidates.is_empty());
    assert!(dfs.deletes.lock().unwrap().is_empty());

    // An SST that stays referenced is not reported again.
    worker.state.last_completed_at = Some(Utc::now() - chrono::Duration::hours(2));
    let summary = worker.round().await.unwrap();
    assert_eq!(summary.rereferenced_eligible, 0);
    assert_eq!(summary.rereferenced_candidates, 0);
}

#[tokio::test]
async fn test_prefix_of_another_cluster_fails_the_round() {
    // The stores reference a file, but no SST under the prefix is theirs.
    let (store, _server) = root_server(StatusCode::OK, true, &[12]).await;
    let dfs = Arc::new(TestDfs::default());
    dfs.objects.lock().unwrap().push(object(&dfs, 11));
    let mut worker = worker(dfs.clone(), store, false);
    let before = format!("{:?}", worker.state);

    assert_eq!(
        worker.round().await.unwrap_err().0,
        Stage::NamespaceMismatch
    );
    assert!(dfs.copies.lock().unwrap().is_empty());
    assert!(dfs.deletes.lock().unwrap().is_empty());
    assert_eq!(format!("{:?}", worker.state), before);

    // A namespace without unreferenced SSTs, as in a new cluster, completes.
    dfs.objects.lock().unwrap().clear();
    worker.round().await.unwrap();
}
