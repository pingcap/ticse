// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Real Compose acceptance. Restore operations use only the generated gRPC
//! client.

use std::{
    collections::BTreeSet,
    env, fs,
    path::PathBuf,
    sync::Arc,
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use api_version::ApiV2;
use bytes::Bytes;
use external_storage_export::{BackendConfig, UnpinReader, create_storage};
use futures::io::Cursor;
use grpcio::{CallOption, Channel, ChannelBuilder, Environment};
use hyper::{Body, Client, Request};
use kvengine::{
    EncryptionState,
    table::{
        self,
        file::InMemFile,
        sstable::{BlockCache, SsTable},
    },
};
use kvproto::{
    brpb::{S3, StorageBackend},
    import_sstpb::{
        DownloadRequest, DownloadRequestType, ImportSstClient, MultiIngestRequest,
        RestoreRegionRequest, RestoreRegionSource, RewriteRule, SstMeta,
    },
    kvrpcpb::{ApiVersion, Context, GetRequest, ScanRequest, SplitRegionRequest},
    pdpb::{GetRegionRequest, GetRegionResponse, GetStoreRequest, PdClient, RequestHeader},
    tikvpb::TikvClient,
};
use test_sst_importer::gen_sst_file_with_kvs;
use txn_types::{Key, TimeStamp, Write, WriteType};
use uuid::Uuid;

const RPC_TIMEOUT: Duration = Duration::from_secs(180);
const WAIT_TIMEOUT: Duration = Duration::from_secs(120);

struct ComposeClient {
    env: Arc<Environment>,
    pd: PdClient,
    header: RequestHeader,
    pd_http: String,
}

impl ComposeClient {
    fn new() -> Self {
        let env = Arc::new(Environment::new(2));
        let pd = PdClient::new(
            ChannelBuilder::new(env.clone())
                .connect(&required_env("CLASSIC_RESTORE_COMPOSE_PD_ADDR")),
        );
        let mut header = RequestHeader::default();
        header.set_cluster_id(
            required_env("CLASSIC_RESTORE_COMPOSE_CLUSTER_ID")
                .parse()
                .unwrap(),
        );
        Self {
            env,
            pd,
            header,
            pd_http: required_env("CLASSIC_RESTORE_COMPOSE_PD_URL"),
        }
    }

    fn region(&self, key: &[u8]) -> GetRegionResponse {
        let mut request = GetRegionRequest::default();
        request.set_header(self.header.clone());
        request.set_region_key(Key::from_raw(key).into_encoded());
        let response = self.pd.get_region_opt(&request, call_option()).unwrap();
        assert!(
            !response.get_header().has_error(),
            "{:?}",
            response.get_header()
        );
        response
    }

    fn channel(&self, store_id: u64) -> Channel {
        let mut request = GetStoreRequest::default();
        request.set_header(self.header.clone());
        request.set_store_id(store_id);
        let response = self.pd.get_store_opt(&request, call_option()).unwrap();
        assert!(
            !response.get_header().has_error(),
            "{:?}",
            response.get_header()
        );
        // The isolated overlay publishes these ports; PD keeps container addresses.
        let address = match response.get_store().get_address() {
            "tikv-1:20160" => env::var("CLASSIC_RESTORE_COMPOSE_STORE_1_ADDR")
                .unwrap_or_else(|_| "127.0.0.1:20161".to_owned()),
            "tikv-2:20160" => env::var("CLASSIC_RESTORE_COMPOSE_STORE_2_ADDR")
                .unwrap_or_else(|_| "127.0.0.1:20162".to_owned()),
            "tikv-3:20160" => env::var("CLASSIC_RESTORE_COMPOSE_STORE_3_ADDR")
                .unwrap_or_else(|_| "127.0.0.1:20163".to_owned()),
            address => panic!("unexpected Compose store address: {}", address),
        };
        ChannelBuilder::new(self.env.clone()).connect(&address)
    }

    fn context(region: &GetRegionResponse) -> Context {
        let mut context = Context::default();
        context.set_region_id(region.get_region().get_id());
        context.set_region_epoch(region.get_region().get_region_epoch().clone());
        context.set_peer(region.get_leader().clone());
        context.set_api_version(ApiVersion::V2);
        context
    }

    fn split(&self, key: &[u8]) {
        let deadline = Instant::now() + WAIT_TIMEOUT;
        loop {
            let region = self.region(key);
            if region.get_region().get_start_key() == Key::from_raw(key).as_encoded() {
                return;
            }
            if region.has_leader() {
                let mut request = SplitRegionRequest::default();
                request.set_context(Self::context(&region));
                request.set_split_key(key.to_vec());
                let response = TikvClient::new(self.channel(region.get_leader().get_store_id()))
                    .split_region_opt(&request, call_option())
                    .unwrap();
                assert!(response.get_errors().is_empty(), "{:?}", response);
                if response.has_region_error() {
                    let error = response.get_region_error();
                    assert!(
                        error.has_not_leader() || error.has_epoch_not_match(),
                        "split failed: {:?}",
                        error
                    );
                }
            }
            assert!(
                Instant::now() < deadline,
                "timed out splitting target Region"
            );
            thread::sleep(Duration::from_millis(100));
        }
    }

    fn ready_region(&self, start: &[u8], end: &[u8]) -> GetRegionResponse {
        let deadline = Instant::now() + WAIT_TIMEOUT;
        loop {
            let region = self.region(start);
            if region.has_leader()
                && region.get_region().get_peers().len() == 3
                && region.get_pending_peers().is_empty()
                && region.get_down_peers().is_empty()
                && region.get_region().get_start_key() == Key::from_raw(start).as_encoded()
                && region.get_region().get_end_key() == Key::from_raw(end).as_encoded()
            {
                return region;
            }
            assert!(
                Instant::now() < deadline,
                "target Region not ready: {:?}",
                region
            );
            thread::sleep(Duration::from_millis(100));
        }
    }

    fn restore(&self, request: &mut RestoreRegionRequest, start: &[u8], end: &[u8]) {
        let region = self.ready_region(start, end);
        request.set_context(Self::context(&region));
        let response = ImportSstClient::new(self.channel(region.get_leader().get_store_id()))
            .restore_region_opt(request, call_option())
            .expect("RestoreRegion transport failed");
        assert!(
            !response.has_error(),
            "RestoreRegion failed: {:?}",
            response
        );
        eprintln!(
            "RestoreRegion applied: region={} leader_store={}",
            region.get_region().get_id(),
            region.get_leader().get_store_id()
        );
    }

    async fn restore_concurrent(
        &self,
        request: &mut RestoreRegionRequest,
        start: &[u8],
        end: &[u8],
    ) {
        let region = self.ready_region(start, end);
        request.set_context(Self::context(&region));
        let client = ImportSstClient::new(self.channel(region.get_leader().get_store_id()));
        // Both RPCs are started before either is awaited. Worker logs separately
        // establish whether the two real Prepare executions overlapped.
        let mut first = client
            .restore_region_async_opt(request, call_option())
            .unwrap();
        let mut second = client
            .restore_region_async_opt(request, call_option())
            .unwrap();
        let mut later = None;
        if let Ok(root) = env::var("CLASSIC_RESTORE_COMPOSE_APPLY_BARRIER") {
            let barrier = PathBuf::from(root).join(format!(
                "{}-{}",
                region.get_region().get_id(),
                hex::encode(request.get_restore_task_id())
            ));
            fs::create_dir(&barrier).unwrap();
            fs::write(
                barrier.join("started.json"),
                serde_json::to_vec_pretty(&serde_json::json!({
                    "region_id": region.get_region().get_id(),
                    "task_id": hex::encode(request.get_restore_task_id()),
                    "leader_store_id": region.get_leader().get_store_id(),
                }))
                .unwrap(),
            )
            .unwrap();
            // The runner creates this marker only after real failpoint log
            // markers prove original Apply and duplicate preprocess were hit.
            wait_for_test_marker(&barrier.join("check-pending")).await;
            assert!(
                tokio::time::timeout(
                    Duration::from_millis(300),
                    futures::future::select(&mut first, &mut second)
                )
                .await
                .is_err(),
                "a RestoreRegion callback passed the original paused Apply"
            );
            let mut ordered = client
                .restore_region_async_opt(request, call_option())
                .unwrap();
            fs::write(
                barrier.join("later-started.json"),
                serde_json::to_vec(&serde_json::json!({
                    "started": true,
                    "at_unix_ns": SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos(),
                }))
                .unwrap(),
            )
            .unwrap();
            tokio::time::timeout(Duration::from_millis(300), &mut ordered)
                .await
                .expect_err("later same-Region restore passed the paused Apply");
            later = Some(ordered);
            fs::write(
                barrier.join("pending.json"),
                b"{\"both_pending\":true,\"later_pending\":true}",
            )
            .unwrap();
            wait_for_test_marker(&barrier.join("release")).await;
        }
        let (first, second) = futures::join!(first, second);
        for response in [first.unwrap(), second.unwrap()] {
            assert!(
                !response.has_error(),
                "concurrent RestoreRegion failed: {:?}",
                response
            );
        }
        if let Some(ordered) = later {
            let response = ordered.await.unwrap();
            assert!(
                !response.has_error(),
                "later ordered RestoreRegion failed: {:?}",
                response
            );
        }
    }

    fn status_url(&self, store_id: u64) -> String {
        let mut request = GetStoreRequest::default();
        request.set_header(self.header.clone());
        request.set_store_id(store_id);
        let response = self.pd.get_store_opt(&request, call_option()).unwrap();
        assert!(!response.get_header().has_error());
        let index = match response.get_store().get_address() {
            "tikv-1:20160" => 1,
            "tikv-2:20160" => 2,
            "tikv-3:20160" => 3,
            address => panic!("unexpected Store address: {}", address),
        };
        env::var(format!("CLASSIC_RESTORE_COMPOSE_STORE_{index}_STATUS_URL"))
            .unwrap_or_else(|_| format!("http://127.0.0.1:{}", 20180 + index))
    }

    /// Inspect referenced physical SST records, without the KV read path's
    /// equal-key/version merging. Each peer is first elected leader and read.
    async fn assert_physical_rows(
        &self,
        start: &[u8],
        end: &[u8],
        expected: &[(Vec<u8>, u64, Vec<u8>)],
        commit_ts: u64,
        evidence: &std::path::Path,
        phase: &str,
    ) -> BTreeSet<u64> {
        let region = self.ready_region(start, end);
        let mut common_ids = None;
        for peer in region.get_region().get_peers() {
            let store_id = peer.get_store_id();
            self.transfer_leader(start, store_id).await;
            let base = self.status_url(store_id);
            let metadata = http_get(&format!(
                "{base}/kvengine/meta/{}",
                region.get_region().get_id()
            ))
            .await;
            let change: kvenginepb::ChangeSet = protobuf::parse_from_bytes(&metadata).unwrap();
            assert_eq!(change.get_shard_id(), region.get_region().get_id());
            assert_eq!(
                change.get_shard_ver(),
                region.get_region().get_region_epoch().get_version()
            );
            assert!(change.has_snapshot(), "metadata response has no snapshot");
            let snapshot = change.get_snapshot();
            assert_eq!(snapshot.get_outer_start(), start);
            assert_eq!(snapshot.get_outer_end(), end);
            // This isolated fixture is ingest-only. A new L0 or compaction would
            // require a different physical oracle instead of silently skipping it.
            assert!(
                snapshot.get_l0_creates().is_empty(),
                "unexpected L0 in isolated ingest fixture"
            );
            let ids: BTreeSet<_> = snapshot
                .get_table_creates()
                .iter()
                .filter(|table| table.get_cf() == kvengine::WRITE_CF as i32)
                .map(|table| table.get_id())
                .collect();
            assert!(!ids.is_empty(), "no referenced WRITE SSTs");
            fs::write(
                evidence.join(format!("{phase}-store-{store_id}-meta.pb")),
                &metadata,
            )
            .unwrap();
            let mut actual = Vec::new();
            for id in &ids {
                let bytes = http_get(&format!("{base}/dfs/{id}?file_type=sst")).await;
                fs::write(
                    evidence.join(format!("{phase}-store-{store_id}-sst-{id}.bin")),
                    &bytes,
                )
                .unwrap();
                let table = SsTable::new(
                    Arc::new(InMemFile::new(*id, bytes)),
                    BlockCache::None,
                    EncryptionState::Disabled,
                )
                .unwrap();
                actual.extend(physical_sst_rows(&table));
            }
            actual.sort();
            let mut expected_physical: Vec<_> = expected
                .iter()
                .map(|(key, version, value)| {
                    (
                        table::InnerKey::from_outer_key(key).to_vec(),
                        *version,
                        value.clone(),
                    )
                })
                .collect();
            expected_physical.sort();
            fs::write(
                evidence.join(format!("{phase}-store-{store_id}-physical.json")),
                serde_json::to_vec_pretty(&serde_json::json!({"file_ids": ids, "rows": actual}))
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(
                actual, expected_physical,
                "physical MVCC mismatch on store {store_id}"
            );
            let mut latest = std::collections::BTreeMap::new();
            for (key, version, value) in expected {
                if *version <= commit_ts {
                    let entry = latest
                        .entry(key.clone())
                        .or_insert((*version, value.clone()));
                    if *version > entry.0 {
                        *entry = (*version, value.clone());
                    }
                }
            }
            let latest: Vec<_> = latest
                .into_iter()
                .map(|(key, (_, value))| (key, value))
                .collect();
            self.assert_rows(start, end, &latest, commit_ts + 1);
            if let Some(previous) = &common_ids {
                assert_eq!(previous, &ids, "peers reference different restore output");
            } else {
                common_ids = Some(ids);
            }
        }
        common_ids.unwrap()
    }

    fn legacy_download_and_ingest(
        &self,
        fixture: &RestoreRegionRequest,
        start: &[u8],
        end: &[u8],
        round: usize,
    ) -> Vec<Uuid> {
        let region = self.ready_region(start, end);
        let mut metas = Vec::new();
        let mut uuids = Vec::new();
        for source in fixture.get_sources() {
            // BR allocates a fresh SST UUID when rebuilding Download requests.
            // All peers receive the same UUID for this file within one round.
            let uuid = Uuid::new_v4();
            uuids.push(uuid);
            let mut meta = SstMeta::default();
            meta.set_uuid(uuid.as_bytes().to_vec());
            meta.set_region_id(region.get_region().get_id());
            meta.set_region_epoch(region.get_region().get_region_epoch().clone());
            meta.set_api_version(ApiVersion::V2);
            meta.set_cf_name(source.get_cf().to_owned());
            meta.set_length(source.get_length());
            meta.mut_range().set_start(start.to_vec());
            meta.mut_range().set_end(end.to_vec());
            meta.set_end_key_exclusive(true);
            let mut download = DownloadRequest::default();
            download.set_request_type(DownloadRequestType::Keyspace);
            download.set_storage_backend(fixture.get_storage_backend().clone());
            download.set_name(source.get_name().to_owned());
            download.set_rewrite_rule(source.get_rewrite_rule().clone());
            download.set_sst(meta.clone());
            let mut downloaded_meta = None;
            for peer in region.get_region().get_peers() {
                let response = ImportSstClient::new(self.channel(peer.get_store_id()))
                    .download_opt(&download, call_option())
                    .expect("legacy Download transport failed");
                assert!(
                    !response.has_error(),
                    "legacy Download failed: {:?}",
                    response
                );
                assert!(
                    !response.get_is_empty(),
                    "legacy fixture unexpectedly cropped to empty"
                );
                // Keyspace Download accepts logical bounds/prefixes, but returns
                // encoded MVCC bounds. BR truncates their timestamps for ingest.
                let mut result = meta.clone();
                result.mut_range().set_start(
                    Key::from_encoded(response.get_range().get_start().to_vec())
                        .truncate_ts()
                        .unwrap()
                        .into_encoded(),
                );
                result.mut_range().set_end(
                    Key::from_encoded(response.get_range().get_end().to_vec())
                        .truncate_ts()
                        .unwrap()
                        .into_encoded(),
                );
                // DownloadResponse reports an inclusive last key.
                result.set_end_key_exclusive(false);
                if let Some(previous) = &downloaded_meta {
                    assert_eq!(previous, &result, "peers downloaded different SST bounds");
                } else {
                    downloaded_meta = Some(result);
                }
                eprintln!(
                    "legacy Download succeeded: round={} region={} store={} cf={} uuid={}",
                    round,
                    region.get_region().get_id(),
                    peer.get_store_id(),
                    source.get_cf(),
                    uuid.to_simple(),
                );
            }
            metas.push(downloaded_meta.unwrap());
        }
        let current = self.ready_region(start, end);
        assert_eq!(
            current.get_region(),
            region.get_region(),
            "Region changed during Download"
        );
        let mut ingest = MultiIngestRequest::default();
        ingest.set_context(Self::context(&current));
        ingest.set_ssts(metas.into());
        let response = ImportSstClient::new(self.channel(current.get_leader().get_store_id()))
            .multi_ingest_opt(&ingest, call_option())
            .expect("legacy MultiIngest transport failed");
        assert!(
            !response.has_error(),
            "legacy MultiIngest failed: {:?}",
            response
        );
        eprintln!(
            "legacy MultiIngest succeeded: round={} region={} leader_store={}",
            round,
            current.get_region().get_id(),
            current.get_leader().get_store_id(),
        );
        uuids
    }

    fn assert_value(&self, key: &[u8], expected: Option<&[u8]>, version: u64) {
        let region = self.region(key);
        let mut request = GetRequest::default();
        request.set_context(Self::context(&region));
        request.set_key(key.to_vec());
        request.set_version(version);
        let response = TikvClient::new(self.channel(region.get_leader().get_store_id()))
            .kv_get_opt(&request, call_option())
            .unwrap();
        assert!(!response.has_region_error(), "{:?}", response);
        assert!(!response.has_error(), "{:?}", response);
        assert_eq!(response.get_not_found(), expected.is_none());
        assert_eq!(response.get_value(), expected.unwrap_or_default());
    }

    fn assert_rows(
        &self,
        start: &[u8],
        end: &[u8],
        expected: &[(Vec<u8>, Vec<u8>)],
        version: u64,
    ) -> u64 {
        let region = self.ready_region(start, end);
        let mut request = ScanRequest::default();
        request.set_context(Self::context(&region));
        request.set_start_key(start.to_vec());
        request.set_end_key(end.to_vec());
        request.set_limit(100);
        request.set_version(version);
        let response = TikvClient::new(self.channel(region.get_leader().get_store_id()))
            .kv_scan_opt(&request, call_option())
            .unwrap();
        assert!(!response.has_region_error(), "{:?}", response);
        let rows: Vec<_> = response
            .get_pairs()
            .iter()
            .map(|pair| {
                assert!(!pair.has_error(), "{:?}", pair);
                (pair.get_key().to_vec(), pair.get_value().to_vec())
            })
            .collect();
        assert_eq!(rows, expected);
        eprintln!(
            "verified region={} leader_store={} rows={}",
            region.get_region().get_id(),
            region.get_leader().get_store_id(),
            rows.len()
        );
        region.get_leader().get_store_id()
    }

    async fn transfer_leader(&self, start: &[u8], store_id: u64) {
        let region = self.region(start);
        if region.get_leader().get_store_id() == store_id {
            return;
        }
        let body = serde_json::json!({
            "name": "transfer-leader",
            "region_id": region.get_region().get_id(),
            "to_store_id": store_id,
        });
        let request = Request::post(format!("{}/pd/api/v1/operators", self.pd_http))
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&body).unwrap()))
            .unwrap();
        let response = tokio::time::timeout(WAIT_TIMEOUT, Client::new().request(request))
            .await
            .unwrap()
            .unwrap();
        let status = response.status();
        let body = tokio::time::timeout(WAIT_TIMEOUT, hyper::body::to_bytes(response.into_body()))
            .await
            .unwrap()
            .unwrap();
        assert!(
            status.is_success(),
            "PD transfer-leader failed: {} {:?}",
            status,
            body
        );
        let deadline = Instant::now() + WAIT_TIMEOUT;
        loop {
            let current = self.region(start);
            if current.get_leader().get_store_id() == store_id {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "leader did not transfer to store {}",
                store_id
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

enum Scenario {
    NormalAndEmpty,
    Retry,
    LegacyRedownload,
    StableRetry,
    StableConcurrent,
    DistinctBatches,
    MultipleVersions,
}

#[test]
#[ignore]
fn test_classic_restore_region_compose_normal_and_empty() {
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(run_compose(Scenario::NormalAndEmpty));
}

#[test]
#[ignore]
fn test_classic_restore_region_compose_retry() {
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(run_compose(Scenario::Retry));
}

#[test]
#[ignore]
fn test_classic_restore_legacy_redownload_compose() {
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(run_compose(Scenario::LegacyRedownload));
}

#[test]
#[ignore]
fn test_classic_restore_region_compose_stable_retry() {
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(run_compose(Scenario::StableRetry));
}

#[test]
#[ignore]
fn test_classic_restore_region_compose_stable_concurrent() {
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(run_compose(Scenario::StableConcurrent));
}

#[test]
#[ignore]
fn test_classic_restore_region_compose_distinct_batches() {
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(run_compose(Scenario::DistinctBatches));
}

#[test]
#[ignore]
fn test_classic_restore_region_compose_multiple_versions() {
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(run_compose(Scenario::MultipleVersions));
}

async fn run_compose(scenario: Scenario) {
    let cluster = ComposeClient::new();
    let run_id = Uuid::new_v4().to_simple().to_string();
    let evidence = PathBuf::from(
        env::var("CLASSIC_RESTORE_COMPOSE_EVIDENCE_DIR")
            .unwrap_or_else(|_| "target/classic-restore-e2e/service".to_owned()),
    )
    .join(&run_id);
    fs::create_dir_all(&evidence).unwrap();
    eprintln!("service E2E evidence: {}", evidence.display());
    let source_prefix = format!(
        "{}/{}",
        required_env("CLASSIC_RESTORE_COMPOSE_PREFIX"),
        run_id
    );
    // Use a real, enabled non-default keyspace selected from PD. CSE represents
    // keyspace zero without a prefix, so x000000 is not a valid substitute here.
    let keyspace_id: u32 = required_env("CLASSIC_RESTORE_COMPOSE_KEYSPACE_ID")
        .parse()
        .unwrap();
    const SOURCE_KEYSPACE_ID: u32 = 0x00ff_fffe;
    assert!((1..=0x00ff_ffff).contains(&keyspace_id));
    assert_ne!(keyspace_id, SOURCE_KEYSPACE_ID);
    let keyspace_prefix = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    let target_prefix = [
        keyspace_prefix.as_slice(),
        b"classic-restore/",
        run_id.as_bytes(),
        b"/",
    ]
    .concat();
    // The backup uses a distinct keyspace prefix as well as a different logical
    // path; successful reads therefore prove the complete prefix rewrite.
    let source_keyspace_prefix = ApiV2::get_keyspace_prefix_by_id(SOURCE_KEYSPACE_ID);
    let source_key_prefix = [source_keyspace_prefix.as_slice(), b"classic-backup/"].concat();
    let target_key = |suffix: &[u8]| [target_prefix.as_slice(), suffix].concat();
    let start = target_key(b"m");
    let end = target_key(b"t");
    let empty_start = target_key(b"u");
    let empty_end = target_key(b"v");
    let timestamp = (SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64)
        << 18;
    let commit_ts = timestamp + 10;
    let read_ts = timestamp + 100;

    // Produce genuine Classic write/default SSTs spanning both target boundaries.
    let fixture = tempfile::tempdir().unwrap();
    let suffixes = [b"a", b"m", b"n", b"s", b"t", b"z"];
    let long_value = vec![b'L'; 512];
    let mut write_rows = Vec::new();
    let mut expected = Vec::new();
    for suffix in suffixes {
        let raw_key = [source_key_prefix.as_slice(), suffix].concat();
        let value = if suffix == b"n" {
            long_value.clone()
        } else {
            [b"value-".as_slice(), suffix].concat()
        };
        let short_value = (suffix != b"n").then(|| value.clone());
        let write = Write::new(WriteType::Put, TimeStamp::new(timestamp), short_value)
            .as_ref()
            .to_bytes();
        write_rows.push((mvcc_key(&raw_key, commit_ts), write));
        if matches!(scenario, Scenario::MultipleVersions) && suffix == b"n" {
            let old = Write::new(
                WriteType::Put,
                TimeStamp::new(timestamp - 5),
                Some(b"old-value".to_vec()),
            )
            .as_ref()
            .to_bytes();
            write_rows.push((mvcc_key(&raw_key, commit_ts - 5), old));
        }
        if suffix >= b"m" && suffix < b"t" {
            expected.push((target_key(suffix), value));
        }
    }
    let mut expected_versions: Vec<_> = expected
        .iter()
        .map(|(key, value)| (key.clone(), commit_ts, value.clone()))
        .collect();
    if matches!(scenario, Scenario::MultipleVersions) {
        expected_versions.push((target_key(b"n"), commit_ts - 5, b"old-value".to_vec()));
    }
    let write_refs: Vec<_> = write_rows
        .iter()
        .map(|(key, value)| (key.as_slice(), value.as_slice()))
        .collect();
    let (_, write_bytes) = gen_sst_file_with_kvs(fixture.path().join("write.sst"), &write_refs);
    let default_key = mvcc_key(&[source_key_prefix.as_slice(), b"n"].concat(), timestamp);
    let (_, default_bytes) = gen_sst_file_with_kvs(
        fixture.path().join("default.sst"),
        &[(default_key.as_slice(), long_value.as_slice())],
    );
    let host_backend = backend(
        &required_env("CLASSIC_RESTORE_COMPOSE_MINIO_ENDPOINT"),
        &source_prefix,
    );
    let storage = create_storage(&host_backend, BackendConfig::default()).unwrap();
    let mut request = RestoreRegionRequest::default();
    request.set_storage_backend(backend(
        &required_env("CLASSIC_RESTORE_COMPOSE_SOURCE_ENDPOINT"),
        &source_prefix,
    ));
    for (name, cf, bytes) in [
        ("write.sst", "write", write_bytes),
        ("default.sst", "default", default_bytes),
    ] {
        let length = bytes.len() as u64;
        fs::write(evidence.join(format!("source-{name}")), &bytes).unwrap();
        storage
            .write(name, UnpinReader(Box::new(Cursor::new(bytes))), length)
            .await
            .unwrap();
        let mut source = RestoreRegionSource::default();
        source.set_name(name.to_owned());
        source.set_length(length);
        source.set_cf(cf.to_owned());
        let mut rewrite = RewriteRule::default();
        rewrite.set_old_key_prefix(source_key_prefix.to_vec());
        rewrite.set_new_key_prefix(target_prefix.clone());
        source.set_rewrite_rule(rewrite);
        request.mut_sources().push(source);
    }

    fs::write(
        evidence.join("expected-first.json"),
        serde_json::to_vec_pretty(&expected_versions).unwrap(),
    )
    .unwrap();
    let source_manifest: Vec<_> = request
        .get_sources()
        .iter()
        .map(|source| {
            serde_json::json!({
                "name": source.get_name(), "length": source.get_length(), "cf": source.get_cf(),
                "old_prefix": hex::encode(source.get_rewrite_rule().get_old_key_prefix()),
                "new_prefix": hex::encode(source.get_rewrite_rule().get_new_key_prefix()),
                "new_timestamp": source.get_rewrite_rule().get_new_timestamp(),
            })
        })
        .collect();
    fs::write(
        evidence.join("source-manifest.json"),
        serde_json::to_vec_pretty(&source_manifest).unwrap(),
    )
    .unwrap();

    // Pre-split real Regions and use their current leader/epoch from PD.
    for key in [&start, &end, &empty_start, &empty_end] {
        cluster.split(key);
    }
    let region = cluster.ready_region(&start, &end);
    cluster.assert_rows(&start, &end, &[], read_ts);
    cluster.assert_rows(&empty_start, &empty_end, &[], read_ts);
    if matches!(scenario, Scenario::LegacyRedownload) {
        let first_ids = cluster.legacy_download_and_ingest(&request, &start, &end, 1);
        cluster.assert_rows(&start, &end, &expected, read_ts);
        for suffix in [b"a", b"t", b"z"] {
            cluster.assert_value(&target_key(suffix), None, read_ts);
        }
        cluster
            .assert_physical_rows(
                &start,
                &end,
                &expected_versions,
                commit_ts,
                &evidence,
                "legacy-first",
            )
            .await;
        eprintln!("legacy first-round data verified: commit_ts={}", commit_ts);
        // Reuse the identical backup objects, rewrite rules and MVCC timestamps;
        // only the per-file Download UUIDs are rebuilt for this second attempt.
        let second_ids = cluster.legacy_download_and_ingest(&request, &start, &end, 2);
        assert!(first_ids.iter().all(|id| !second_ids.contains(id)));
        cluster
            .assert_physical_rows(
                &start,
                &end,
                &expected_versions,
                commit_ts,
                &evidence,
                "legacy-redownload",
            )
            .await;
        cluster.assert_rows(&start, &end, &expected, read_ts);
        eprintln!("legacy redownload data verified: commit_ts={}", commit_ts);
        return;
    }
    let stable = matches!(
        scenario,
        Scenario::StableRetry
            | Scenario::StableConcurrent
            | Scenario::DistinctBatches
            | Scenario::MultipleVersions
    );
    if stable {
        request.set_restore_task_id(run_id.as_bytes().to_vec());
        assert_eq!(request.get_restore_task_id().len(), 32);
    }
    fs::write(evidence.join("scenario.json"), serde_json::to_vec_pretty(&serde_json::json!({
        "region_id": region.get_region().get_id(), "task_id": hex::encode(request.get_restore_task_id()),
        "commit_ts": commit_ts, "start": hex::encode(&start), "end": hex::encode(&end),
        "concurrent": matches!(scenario, Scenario::StableConcurrent)
    })).unwrap()).unwrap();
    if matches!(scenario, Scenario::StableConcurrent) {
        cluster.restore_concurrent(&mut request, &start, &end).await;
    } else {
        cluster.restore(&mut request, &start, &end);
    }
    cluster.assert_rows(&start, &end, &expected, read_ts);
    for suffix in [b"a", b"t", b"z"] {
        cluster.assert_value(&target_key(suffix), None, read_ts);
    }

    if matches!(scenario, Scenario::MultipleVersions) {
        cluster.assert_value(&target_key(b"n"), None, commit_ts - 6);
        cluster.assert_value(&target_key(b"n"), Some(b"old-value"), commit_ts - 5);
        cluster.assert_value(&target_key(b"n"), Some(&long_value), commit_ts);
    }
    if matches!(scenario, Scenario::DistinctBatches) {
        let batch_a = request.get_restore_task_id().to_vec();
        let first = cluster
            .assert_physical_rows(
                &start,
                &end,
                &expected_versions,
                commit_ts,
                &evidence,
                "batch-a",
            )
            .await;
        // A second disjoint key batch belongs to the same unchanged Region.
        let mut second_rows = Vec::new();
        for suffix in [b"sa".as_slice(), b"sb".as_slice()] {
            let value = [b"second-".as_slice(), suffix].concat();
            let write = Write::new(
                WriteType::Put,
                TimeStamp::new(timestamp),
                Some(value.clone()),
            )
            .as_ref()
            .to_bytes();
            second_rows.push((
                mvcc_key(&[source_key_prefix.as_slice(), suffix].concat(), commit_ts),
                write,
            ));
            expected.push((target_key(suffix), value.clone()));
            expected_versions.push((target_key(suffix), commit_ts, value));
        }
        expected.sort();
        let refs: Vec<_> = second_rows
            .iter()
            .map(|(key, value)| (key.as_slice(), value.as_slice()))
            .collect();
        let (_, bytes) = gen_sst_file_with_kvs(fixture.path().join("second-write.sst"), &refs);
        let length = bytes.len() as u64;
        fs::write(evidence.join("source-second-write.sst"), &bytes).unwrap();
        storage
            .write(
                "second-write.sst",
                UnpinReader(Box::new(Cursor::new(bytes))),
                length,
            )
            .await
            .unwrap();
        let mut source = request.get_sources()[0].clone();
        source.set_name("second-write.sst".to_owned());
        source.set_length(length);
        request.set_sources(vec![source].into());
        request.set_restore_task_id(Uuid::new_v4().to_simple().to_string().into_bytes());
        assert_ne!(batch_a, request.get_restore_task_id());
        fs::write(
            evidence.join("distinct-batches.json"),
            serde_json::to_vec_pretty(&serde_json::json!({
                "region_id": region.get_region().get_id(),
                "batch_a_task_id": hex::encode(batch_a),
                "batch_b_task_id": hex::encode(request.get_restore_task_id()),
                "batch_a_file_ids": first,
                "batch_b_source_name": "second-write.sst",
                "batch_b_source_length": length,
                "batch_b_old_prefix": hex::encode(&source_key_prefix),
                "batch_b_new_prefix": hex::encode(&target_prefix),
            }))
            .unwrap(),
        )
        .unwrap();
        cluster.restore(&mut request, &start, &end);
        cluster.assert_rows(&start, &end, &expected, read_ts);
    }

    fs::write(
        evidence.join("expected-final.json"),
        serde_json::to_vec_pretty(&expected_versions).unwrap(),
    )
    .unwrap();
    if stable {
        let first_ids = cluster
            .assert_physical_rows(
                &start,
                &end,
                &expected_versions,
                commit_ts,
                &evidence,
                "first",
            )
            .await;
        if let Ok(barrier_root) = env::var("CLASSIC_RESTORE_COMPOSE_RESTART_BARRIER") {
            let barrier = PathBuf::from(barrier_root).join(&run_id);
            fs::create_dir(&barrier).unwrap();
            let current = cluster.ready_region(&start, &end);
            let store_ids: Vec<_> = current
                .get_region()
                .get_peers()
                .iter()
                .map(|peer| peer.get_store_id())
                .collect();
            // The environment runner restarts only this run's selected Store,
            // records its new process identity/readiness, then creates release.
            let ready = serde_json::json!({
                "run_id": run_id,
                "region_id": current.get_region().get_id(),
                "task_id": hex::encode(request.get_restore_task_id()),
                "leader_store_id": current.get_leader().get_store_id(),
                "peer_store_ids": store_ids,
                "accepted_file_ids": first_ids,
            });
            fs::write(
                barrier.join("ready.json.tmp"),
                serde_json::to_vec_pretty(&ready).unwrap(),
            )
            .unwrap();
            fs::rename(barrier.join("ready.json.tmp"), barrier.join("ready.json")).unwrap();
            let deadline = Instant::now() + WAIT_TIMEOUT;
            while !barrier.join("release").exists() {
                assert!(
                    Instant::now() < deadline,
                    "restart runner did not release {}",
                    barrier.display()
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            fs::write(
                evidence.join("restart-barrier.json"),
                serde_json::to_vec_pretty(&ready).unwrap(),
            )
            .unwrap();
        }
        cluster.restore(&mut request, &start, &end);
        let retry_ids = cluster
            .assert_physical_rows(
                &start,
                &end,
                &expected_versions,
                commit_ts,
                &evidence,
                "retry",
            )
            .await;
        assert_eq!(
            first_ids, retry_ids,
            "duplicate task installed fresh Worker output"
        );
        eprintln!("stable task ID physical acceptance passed: {}", run_id);
        return;
    }

    if matches!(scenario, Scenario::Retry) {
        // A lost success response can cause the caller to submit the same
        // sources. This is a real second build, not a cached BuildResult.
        cluster.restore(&mut request, &start, &end);
        cluster.assert_rows(&start, &end, &expected, read_ts);
        eprintln!("RestoreRegion Compose retry acceptance passed");
        return;
    }

    // Read through each actual peer as leader, proving follower prepare/Apply.
    assert_eq!(region.get_region().get_peers().len(), 3);
    for peer in region.get_region().get_peers() {
        cluster.transfer_leader(&start, peer.get_store_id()).await;
        let read_store = cluster.assert_rows(&start, &end, &expected, read_ts);
        assert_eq!(read_store, peer.get_store_id());
    }

    // The same sources crop to zero rows in this separate empty Region.
    cluster.restore(&mut request, &empty_start, &empty_end);
    cluster.assert_rows(&empty_start, &empty_end, &[], read_ts);
    eprintln!(
        "RestoreRegion Compose normal acceptance passed: rewrite, bounds, three leaders, empty"
    );
}

fn call_option() -> CallOption {
    CallOption::default().timeout(RPC_TIMEOUT)
}

fn required_env(name: &str) -> String {
    let value = env::var(name).unwrap_or_else(|_| panic!("missing {}", name));
    assert!(!value.is_empty(), "empty {}", name);
    value
}

fn backend(endpoint: &str, prefix: &str) -> StorageBackend {
    let mut s3 = S3::default();
    s3.set_endpoint(endpoint.to_owned());
    s3.set_region(required_env("CLASSIC_RESTORE_COMPOSE_REGION"));
    s3.set_bucket(required_env("CLASSIC_RESTORE_COMPOSE_BUCKET"));
    s3.set_prefix(prefix.to_owned());
    s3.set_access_key(required_env("CLASSIC_RESTORE_COMPOSE_ACCESS_KEY"));
    s3.set_secret_access_key(required_env("CLASSIC_RESTORE_COMPOSE_SECRET_KEY"));
    s3.set_force_path_style(true);
    let mut backend = StorageBackend::default();
    backend.set_s3(s3);
    backend
}

fn mvcc_key(raw_key: &[u8], timestamp: u64) -> Vec<u8> {
    Key::from_raw(raw_key)
        .append_ts(TimeStamp::new(timestamp))
        .into_encoded()
}

async fn http_get(url: &str) -> Bytes {
    let response = tokio::time::timeout(WAIT_TIMEOUT, Client::new().get(url.parse().unwrap()))
        .await
        .unwrap()
        .unwrap();
    assert!(
        response.status().is_success(),
        "GET {url}: {}",
        response.status()
    );
    tokio::time::timeout(WAIT_TIMEOUT, hyper::body::to_bytes(response.into_body()))
        .await
        .unwrap()
        .unwrap()
}

/// Enumerate both latest and historical records. The engine iterator panics on
/// block I/O/checksum failures; its public trait has no separate error
/// accessor. Comparing the physical entry count also prevents early termination
/// passing.
fn physical_sst_rows(table: &SsTable) -> Vec<(Vec<u8>, u64, Vec<u8>)> {
    let mut rows = Vec::new();
    let mut iter = table.new_iterator(false, false);
    table::Iterator::rewind(&mut *iter);
    while table::Iterator::valid(&*iter) {
        loop {
            let value = table::Iterator::value(&*iter);
            rows.push((
                table::Iterator::key(&*iter).to_vec(),
                value.version,
                value.get_value().to_vec(),
            ));
            if !table::Iterator::next_version(&mut *iter) {
                break;
            }
        }
        table::Iterator::next(&mut *iter);
    }
    assert_eq!(
        rows.len() as u64,
        u64::from(table.entries) + u64::from(table.old_entries),
        "physical iterator omitted records"
    );
    rows
}

#[test]
fn test_physical_sst_oracle_reads_old_versions() {
    use kvengine::table::{ChecksumType, InnerKey, NO_COMPRESSION, Value, sstable::Builder};
    let mut builder = Builder::new(42, 4096, NO_COMPRESSION, 0, ChecksumType::default(), None);
    for (key, version, value) in [(b"a", 20, b"new"), (b"a", 10, b"old"), (b"b", 15, b"two")] {
        let encoded = Value::encode_buf(0, &[], version, value);
        builder
            .add(
                InnerKey::from_inner_buf(key),
                &Value::decode(&encoded),
                None,
            )
            .unwrap();
    }
    let mut bytes = Vec::new();
    builder.finish(0, &mut bytes).unwrap();
    let table = SsTable::new(
        Arc::new(InMemFile::new(42, bytes.into())),
        BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap();
    assert_eq!(table.old_entries, 1);
    assert_eq!(
        physical_sst_rows(&table),
        vec![
            (b"a".to_vec(), 20, b"new".to_vec()),
            (b"a".to_vec(), 10, b"old".to_vec()),
            (b"b".to_vec(), 15, b"two".to_vec()),
        ]
    );
}

/// Read-only physical inspection for the independently restored BR SQL fixture.
/// The BR runner owns SQL values/index checks and the selected Region list.
#[test]
#[ignore]
fn test_classic_restore_region_compose_inspect_physical_regions() {
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let regions: Vec<u64> = serde_json::from_str(&required_env("CLASSIC_RESTORE_COMPOSE_INSPECT_REGIONS")).unwrap();
        assert!(!regions.is_empty());
        let evidence = PathBuf::from(required_env("CLASSIC_RESTORE_COMPOSE_EVIDENCE_DIR"));
        fs::create_dir_all(&evidence).unwrap();
        for region_id in regions {
            let mut common_versions = None;
            for index in 1..=3 {
                let status = required_env(&format!("CLASSIC_RESTORE_COMPOSE_STORE_{index}_STATUS_URL"));
                let metadata = http_get(&format!("{status}/kvengine/meta/{region_id}")).await;
                let change: kvenginepb::ChangeSet = protobuf::parse_from_bytes(&metadata).unwrap();
                assert_eq!(change.get_shard_id(), region_id);
                assert!(change.get_shard_ver() > 0 && change.has_snapshot());
                let snapshot = change.get_snapshot();
                fs::write(evidence.join(format!("region-{region_id}-peer-{index}-meta.pb")), &metadata).unwrap();
                assert!(snapshot.get_l0_creates().is_empty(), "INCOMPLETE: physical SQL oracle does not inspect L0 files");
                let start = table::InnerKey::from_outer_key(snapshot.get_outer_start()).to_vec();
                let end = table::InnerKey::from_outer_end_key(snapshot.get_outer_end()).to_vec();
                let mut versions = std::collections::BTreeMap::new();
                let mut file_ids = Vec::new();
                for meta in snapshot.get_table_creates().iter().filter(|meta| meta.get_cf() == kvengine::WRITE_CF as i32) {
                    let id = meta.get_id();
                    file_ids.push(id);
                    let bytes = http_get(&format!("{status}/dfs/{id}?file_type=sst")).await;
                    fs::write(evidence.join(format!("region-{region_id}-peer-{index}-sst-{id}.bin")), &bytes).unwrap();
                    let table = SsTable::new(Arc::new(InMemFile::new(id, bytes)), BlockCache::None, EncryptionState::Disabled).unwrap();
                    for (key, version, _) in physical_sst_rows(&table) {
                        if key >= start && (end.is_empty() || key < end) {
                            *versions.entry((key, version)).or_insert(0usize) += 1;
                        }
                    }
                }
                assert!(!file_ids.is_empty() && !versions.is_empty(), "INCOMPLETE: selected Region has no physical WRITE records");
                let records: Vec<_> = versions.iter().map(|((key, version), count)| serde_json::json!({
                    "key": hex::encode(key), "version": version, "count": count,
                })).collect();
                fs::write(evidence.join(format!("region-{region_id}-peer-{index}-physical.json")), serde_json::to_vec_pretty(&serde_json::json!({
                    "region_id": region_id, "region_version": change.get_shard_ver(),
                    "meta_sequence": change.get_sequence(), "file_ids": file_ids, "records": records,
                })).unwrap()).unwrap();
                assert!(versions.values().all(|count| *count == 1), "duplicate physical (key, timestamp) in Region {} peer {}", region_id, index);
                if let Some(previous) = &common_versions {
                    assert_eq!(previous, &versions, "replicas have different physical records");
                } else {
                    common_versions = Some(versions);
                }
            }
        }
    });
}

async fn wait_for_test_marker(path: &std::path::Path) {
    let deadline = Instant::now() + WAIT_TIMEOUT;
    while !path.exists() {
        assert!(
            Instant::now() < deadline,
            "test runner did not create {}",
            path.display()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
