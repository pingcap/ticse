// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{collections::HashSet, sync::Arc};

use bytes::Bytes;
use sst_importer::SstImporter;
use tikv_util::time::Limiter;
use tokio_util::sync::CancellationToken;

use super::{
    cse_build::RewrittenLegacyEntries,
    prepared_result::{
        MAX_PREPARED_RESULT_OUTPUTS, PrepareExecutionIdentity, PreparedResultV1, PreparedSstV1,
        decode_prepared_result, encode_prepared_result,
    },
    source_download::{
        DownloadedLegacySsts, LegacySstDownloadPlan, download_rewritten_legacy_ssts,
    },
    target_store::{
        PrepareExecutionError, TargetBuildContract, TargetRuntimeAccess, ValidatedTargetRuntime,
        preflight_target, publish_prepared_result, publish_sst, read_prepared_result_bytes,
        verify_sst_size,
    },
};

/// Durable publication identity returned after a prepared result is confirmed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedPrepareExecution {
    prepare_execution_id: u64,
    prepared_result_hash: [u8; 32],
}

impl PublishedPrepareExecution {
    /// Returns the physical execution ID confirmed by this publication.
    pub fn prepare_execution_id(&self) -> u64 {
        self.prepare_execution_id
    }

    /// Returns the domain-separated digest of the canonical prepared result.
    pub fn prepared_result_hash(&self) -> [u8; 32] {
        self.prepared_result_hash
    }
}

/// Downloads, converts, and publishes one physical classic restore execution.
///
/// An existing exact-execution manifest is authoritative and is replayed after
/// bounded decoding and referenced-size validation, even when cancellation was
/// already requested. A fresh execution publishes regular SSTs serially and
/// makes them authoritative only by publishing its canonical manifest last.
/// While that manifest is absent, the caller must serialize writers for the
/// exact execution identity; ordinary target PUT does not provide fencing.
/// Calls that find an existing manifest may replay it concurrently.
pub async fn prepare_execution(
    importer: Arc<SstImporter>,
    plan: &LegacySstDownloadPlan,
    speed_limiter: Limiter,
    identity: &PrepareExecutionIdentity,
    contract: &TargetBuildContract,
    runtime: &TargetRuntimeAccess,
    cancellation: &CancellationToken,
) -> Result<PublishedPrepareExecution, PrepareExecutionError> {
    let target = preflight_target(contract, runtime)?;

    if let Some(bytes) = read_prepared_result_bytes(&target, identity).await? {
        return replay_prepared_execution(&target, identity, &bytes).await;
    }

    check_cancelled(cancellation)?;
    let downloaded = download_rewritten_legacy_ssts(importer.clone(), plan, speed_limiter)
        .await
        .map_err(|error| source_or_build("download legacy SSTs", error))?;
    let outputs = prepare_downloaded_outputs(importer, downloaded, &target, cancellation).await?;

    check_cancelled(cancellation)?;
    let result = PreparedResultV1::new(identity.clone(), outputs)
        .map_err(|error| source_or_build("build prepared result", error))?;
    let canonical = encode_prepared_result(&result)
        .map_err(|error| source_or_build("encode prepared result", error))?;
    check_cancelled(cancellation)?;

    // Once manifest publication starts, cancellation can no longer override a
    // committed or read-back-confirmed success.
    let prepared_result_hash = publish_prepared_result(&target, identity, &canonical).await?;
    Ok(PublishedPrepareExecution {
        prepare_execution_id: identity.prepare_execution_id(),
        prepared_result_hash,
    })
}

async fn replay_prepared_execution(
    target: &ValidatedTargetRuntime<'_>,
    identity: &PrepareExecutionIdentity,
    bytes: &[u8],
) -> Result<PublishedPrepareExecution, PrepareExecutionError> {
    let result =
        decode_prepared_result(bytes, identity).map_err(|_| PrepareExecutionError::Corruption {
            object: "prepared result",
            reason: "object is not canonical for the expected execution",
        })?;
    for output in result.outputs() {
        verify_sst_size(target, output).await?;
    }
    let canonical =
        encode_prepared_result(&result).map_err(|_| PrepareExecutionError::Corruption {
            object: "prepared result",
            reason: "canonical object cannot be re-encoded",
        })?;
    Ok(PublishedPrepareExecution {
        prepare_execution_id: identity.prepare_execution_id(),
        prepared_result_hash: canonical.hash(),
    })
}

async fn prepare_downloaded_outputs(
    importer: Arc<SstImporter>,
    downloaded: DownloadedLegacySsts,
    target: &ValidatedTargetRuntime<'_>,
    cancellation: &CancellationToken,
) -> Result<Vec<PreparedSstV1>, PrepareExecutionError> {
    let (source, cleanup) = downloaded.into_source_and_cleanup();
    if let Err(primary) = check_cancelled(cancellation) {
        let _ = cleanup.cleanup();
        return Err(primary);
    }

    let mut entries = match RewrittenLegacyEntries::new(importer, source) {
        Ok(entries) => entries,
        Err(error) => {
            return finish_source_with_cleanup(
                Err(error),
                cleanup.cleanup(),
                "open rewritten legacy SST entries",
                "clean importer files",
            );
        }
    };

    let processing_result = build_and_publish_outputs(&mut entries, target, cancellation).await;
    let conversion_result = entries.into_result();
    let finalization_result = finish_source_with_cleanup(
        conversion_result,
        cleanup.cleanup(),
        "finalize legacy SST conversion",
        "clean importer files",
    );

    let outputs = processing_result?;
    finalization_result?;
    Ok(outputs)
}

async fn build_and_publish_outputs(
    entries: &mut RewrittenLegacyEntries,
    target: &ValidatedTargetRuntime<'_>,
    cancellation: &CancellationToken,
) -> Result<Vec<PreparedSstV1>, PrepareExecutionError> {
    let mut outputs = Vec::new();
    let mut allocated_file_ids = HashSet::new();
    let Some(mut stream) = entries
        .table_stream(target.build_options())
        .map_err(|error| source_or_build("open regular CSE table stream", error))?
    else {
        return Ok(outputs);
    };

    while stream.has_next() {
        check_cancelled(cancellation)?;
        if outputs.len() >= MAX_PREPARED_RESULT_OUTPUTS {
            return Err(PrepareExecutionError::SourceOrBuild {
                operation: "limit prepared result outputs",
            });
        }
        let file_id = target.allocate_file_id().await?;
        check_cancelled(cancellation)?;
        if file_id == 0 {
            return Err(PrepareExecutionError::Dependency {
                operation: "allocate nonzero target file ID",
            });
        }
        if !allocated_file_ids.insert(file_id) {
            return Err(PrepareExecutionError::Dependency {
                operation: "allocate unique target file ID",
            });
        }
        let file = stream
            .build_next(file_id)
            .map_err(|error| source_or_build("build regular CSE SST", error))?;
        check_cancelled(cancellation)?;
        let prepared = publish_sst(target, file.id, Bytes::from(file.data)).await?;
        outputs.push(prepared);
        check_cancelled(cancellation)?;
    }
    Ok(outputs)
}

fn check_cancelled(cancellation: &CancellationToken) -> Result<(), PrepareExecutionError> {
    if cancellation.is_cancelled() {
        Err(PrepareExecutionError::Cancelled)
    } else {
        Ok(())
    }
}

fn source_or_build<T>(operation: &'static str, _source: T) -> PrepareExecutionError {
    PrepareExecutionError::SourceOrBuild { operation }
}

fn finish_source_with_cleanup<T>(
    operation_result: rfstore::Result<T>,
    cleanup_result: rfstore::Result<()>,
    operation: &'static str,
    cleanup_operation: &'static str,
) -> Result<T, PrepareExecutionError> {
    match (operation_result, cleanup_result) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(_), _) => Err(PrepareExecutionError::SourceOrBuild { operation }),
        (Ok(_), Err(_)) => Err(PrepareExecutionError::SourceOrBuild {
            operation: cleanup_operation,
        }),
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{HashMap, HashSet, VecDeque},
        convert::TryInto,
        sync::{Arc, Mutex},
    };

    use async_trait::async_trait;

    use super::*;
    use crate::classic_restore::{
        fixture::{ExternalLegacySstFixture, read_regular_cse_rows},
        prepared_result::{CanonicalPreparedResultV1, prepared_result_relative_path},
        target_store::{
            BuilderCompatibility, CompressionProfile, CseTableFormat, CseValueFormat, DfsWriteHint,
            FullObjectKey, InternalChecksum, RegularTableBuildProfile, SegmentationAlgorithm,
            TargetBackend, TargetDfsAccess, TargetEncryptionProfile, TargetFileIdAllocator,
            TargetNamespaceDescriptor, TargetOutputStore, TargetStoreCapabilities,
            TargetStoreError,
        },
    };

    const TARGET_CLUSTER_ID: u64 = 101;

    #[derive(Clone, Debug, PartialEq, Eq)]
    enum Event {
        Allocate(u64),
        PutSst { file_id: u64, data: Bytes },
        ReadSst { file_id: u64 },
        SizeSst { file_id: u64 },
        PutControl { key: String, data: Bytes },
        ReadControl { key: String },
        SizeControl { key: String },
    }

    #[derive(Clone, Copy)]
    enum PutAction {
        Success,
        FailBeforeCommit,
    }

    #[derive(Clone, Copy)]
    enum SizeAction {
        Actual,
        Value(u64),
        Dependency,
    }

    #[derive(Default)]
    struct StoreState {
        data: HashMap<u64, Bytes>,
        control: HashMap<String, Bytes>,
        put_sst_actions: VecDeque<PutAction>,
        size_sst_actions: VecDeque<SizeAction>,
        cancel_on_put_sst: Option<CancellationToken>,
    }

    struct ScriptedStore {
        state: Mutex<StoreState>,
        events: Arc<Mutex<Vec<Event>>>,
    }

    impl ScriptedStore {
        fn new(events: Arc<Mutex<Vec<Event>>>) -> Self {
            Self {
                state: Mutex::new(StoreState::default()),
                events,
            }
        }

        fn data(&self) -> HashMap<u64, Bytes> {
            self.state.lock().unwrap().data.clone()
        }

        fn control(&self) -> HashMap<String, Bytes> {
            self.state.lock().unwrap().control.clone()
        }

        fn seed_sst(&self, file_id: u64, data: Bytes) {
            self.state.lock().unwrap().data.insert(file_id, data);
        }

        fn seed_control(&self, key: String, data: Bytes) {
            self.state.lock().unwrap().control.insert(key, data);
        }

        fn push_put_sst_actions(&self, actions: impl IntoIterator<Item = PutAction>) {
            self.state.lock().unwrap().put_sst_actions.extend(actions);
        }

        fn push_size_sst_actions(&self, actions: impl IntoIterator<Item = SizeAction>) {
            self.state.lock().unwrap().size_sst_actions.extend(actions);
        }

        fn cancel_on_next_put_sst(&self, cancellation: CancellationToken) {
            self.state.lock().unwrap().cancel_on_put_sst = Some(cancellation);
        }
    }

    #[async_trait]
    impl TargetOutputStore for ScriptedStore {
        async fn put_sst(
            &self,
            file_id: u64,
            data: Bytes,
            _hint: DfsWriteHint,
        ) -> Result<(), TargetStoreError> {
            self.events.lock().unwrap().push(Event::PutSst {
                file_id,
                data: data.clone(),
            });
            let mut state = self.state.lock().unwrap();
            let action = state
                .put_sst_actions
                .pop_front()
                .unwrap_or(PutAction::Success);
            match action {
                PutAction::Success => {
                    state.data.insert(file_id, data);
                    if let Some(cancellation) = state.cancel_on_put_sst.take() {
                        cancellation.cancel();
                    }
                    Ok(())
                }
                PutAction::FailBeforeCommit => Err(TargetStoreError::Dependency),
            }
        }

        async fn read_sst(
            &self,
            file_id: u64,
            max_bytes: u64,
            _hint: DfsWriteHint,
        ) -> Result<Bytes, TargetStoreError> {
            self.events.lock().unwrap().push(Event::ReadSst { file_id });
            let state = self.state.lock().unwrap();
            let data = state
                .data
                .get(&file_id)
                .cloned()
                .ok_or(TargetStoreError::NotFound)?;
            let end = std::cmp::min(data.len() as u64, max_bytes) as usize;
            Ok(data.slice(..end))
        }

        async fn size_sst(
            &self,
            file_id: u64,
            _hint: DfsWriteHint,
        ) -> Result<u64, TargetStoreError> {
            self.events.lock().unwrap().push(Event::SizeSst { file_id });
            let mut state = self.state.lock().unwrap();
            match state
                .size_sst_actions
                .pop_front()
                .unwrap_or(SizeAction::Actual)
            {
                SizeAction::Actual => state
                    .data
                    .get(&file_id)
                    .map(|data| data.len() as u64)
                    .ok_or(TargetStoreError::NotFound),
                SizeAction::Value(size) => Ok(size),
                SizeAction::Dependency => Err(TargetStoreError::Dependency),
            }
        }

        async fn put_control(
            &self,
            key: &FullObjectKey,
            data: Bytes,
        ) -> Result<(), TargetStoreError> {
            self.events.lock().unwrap().push(Event::PutControl {
                key: key.as_str().to_owned(),
                data: data.clone(),
            });
            let mut state = self.state.lock().unwrap();
            state.control.insert(key.as_str().to_owned(), data);
            Ok(())
        }

        async fn read_control(
            &self,
            key: &FullObjectKey,
            max_bytes: u64,
        ) -> Result<Bytes, TargetStoreError> {
            self.events.lock().unwrap().push(Event::ReadControl {
                key: key.as_str().to_owned(),
            });
            let state = self.state.lock().unwrap();
            let data = state
                .control
                .get(key.as_str())
                .cloned()
                .ok_or(TargetStoreError::NotFound)?;
            let end = std::cmp::min(data.len() as u64, max_bytes) as usize;
            Ok(data.slice(..end))
        }

        async fn size_control(&self, key: &FullObjectKey) -> Result<u64, TargetStoreError> {
            self.events.lock().unwrap().push(Event::SizeControl {
                key: key.as_str().to_owned(),
            });
            let state = self.state.lock().unwrap();
            state
                .control
                .get(key.as_str())
                .map(|data| data.len() as u64)
                .ok_or(TargetStoreError::NotFound)
        }
    }

    struct ScriptedAllocator {
        ids: Mutex<VecDeque<u64>>,
        events: Arc<Mutex<Vec<Event>>>,
    }

    impl ScriptedAllocator {
        fn new(ids: impl IntoIterator<Item = u64>, events: Arc<Mutex<Vec<Event>>>) -> Self {
            Self {
                ids: Mutex::new(ids.into_iter().collect()),
                events,
            }
        }
    }

    #[async_trait]
    impl TargetFileIdAllocator for ScriptedAllocator {
        async fn allocate_file_id(&self) -> Result<u64, PrepareExecutionError> {
            let id = self.ids.lock().unwrap().pop_front().ok_or_else(|| {
                PrepareExecutionError::Dependency {
                    operation: "allocate scripted target file ID",
                }
            })?;
            self.events.lock().unwrap().push(Event::Allocate(id));
            Ok(id)
        }
    }

    struct TargetFixture {
        namespace: TargetNamespaceDescriptor,
        contract: TargetBuildContract,
        runtime: TargetRuntimeAccess,
        store: Arc<ScriptedStore>,
        events: Arc<Mutex<Vec<Event>>>,
    }

    impl TargetFixture {
        fn new(ids: impl IntoIterator<Item = u64>) -> Self {
            let namespace = TargetNamespaceDescriptor::new(
                TargetBackend::S3,
                "https://target.example.invalid".to_owned(),
                "target-bucket".to_owned(),
                "restore-prefix".to_owned(),
                1,
            )
            .unwrap();
            let profile = RegularTableBuildProfile::new(
                BuilderCompatibility::V1,
                CseTableFormat::RegularV1,
                CseValueFormat::TxnV1,
                4 * 1024,
                SegmentationAlgorithm::TargetSizeV1,
                1,
                CompressionProfile::Zstd { level: 1 },
                InternalChecksum::Crc32c,
            )
            .unwrap();
            let contract = TargetBuildContract::new(
                TARGET_CLUSTER_ID,
                namespace.fingerprint(),
                namespace.layout_revision(),
                DfsWriteHint::new(42, 6).unwrap(),
                profile,
                TargetEncryptionProfile::Disabled,
            )
            .unwrap();
            let events = Arc::new(Mutex::new(Vec::new()));
            let allocator = Arc::new(ScriptedAllocator::new(ids, events.clone()));
            let store = Arc::new(ScriptedStore::new(events.clone()));
            let runtime = TargetRuntimeAccess::new(
                TARGET_CLUSTER_ID,
                allocator,
                TargetDfsAccess::new(
                    namespace.clone(),
                    TargetStoreCapabilities::stage5_v1(),
                    store.clone(),
                ),
            )
            .unwrap();
            Self {
                namespace,
                contract,
                runtime,
                store,
                events,
            }
        }

        fn events(&self) -> Vec<Event> {
            self.events.lock().unwrap().clone()
        }

        fn manifest_key(&self, identity: &PrepareExecutionIdentity) -> String {
            manifest_key(&self.namespace, identity)
        }
    }

    fn identity(prepare_execution_id: u64) -> PrepareExecutionIdentity {
        PrepareExecutionIdentity::new(
            b"restore-a".to_vec(),
            b"task-a".to_vec(),
            prepare_execution_id,
            [9; 32],
        )
        .unwrap()
    }

    fn manifest_key(
        namespace: &TargetNamespaceDescriptor,
        identity: &PrepareExecutionIdentity,
    ) -> String {
        let relative = prepared_result_relative_path(identity).unwrap();
        format!("{}/{}", namespace.effective_prefix(), relative.as_str())
    }

    fn canonical_result(
        identity: &PrepareExecutionIdentity,
        outputs: Vec<PreparedSstV1>,
    ) -> CanonicalPreparedResultV1 {
        encode_prepared_result(&PreparedResultV1::new(identity.clone(), outputs).unwrap()).unwrap()
    }

    fn tokio_runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    fn run_prepare(
        source: &ExternalLegacySstFixture,
        plan: &LegacySstDownloadPlan,
        identity: &PrepareExecutionIdentity,
        target: &TargetFixture,
        cancellation: &CancellationToken,
    ) -> Result<PublishedPrepareExecution, PrepareExecutionError> {
        tokio_runtime().block_on(prepare_execution(
            source.importer.clone(),
            plan,
            Limiter::new(f64::INFINITY),
            identity,
            &target.contract,
            &target.runtime,
            cancellation,
        ))
    }

    fn assert_send<T: Send>(_: T) {}

    fn control_manifest(
        target: &TargetFixture,
        identity: &PrepareExecutionIdentity,
    ) -> PreparedResultV1 {
        let control = target.store.control();
        let bytes = control
            .get(&target.manifest_key(identity))
            .cloned()
            .unwrap();
        decode_prepared_result(&bytes, identity).unwrap()
    }

    #[test]
    fn test_prepare_execution_publishes_serial_ssts_and_manifest_last() {
        let source = ExternalLegacySstFixture::new();
        let (plan, expected_rows) = source.download_plan();
        let identity = identity(11);
        let target = TargetFixture::new([1001, 1002, 1003]);

        let published = run_prepare(
            &source,
            &plan,
            &identity,
            &target,
            &CancellationToken::new(),
        )
        .unwrap();

        source.assert_importer_clean(&plan);
        assert_eq!(published.prepare_execution_id(), 11);
        let manifest = control_manifest(&target, &identity);
        assert_eq!(manifest.outputs().len(), expected_rows.len());
        let data = target.store.data();
        let mut files = Vec::new();
        for output in manifest.outputs() {
            let bytes = data.get(&output.file_id()).unwrap();
            assert_eq!(output.size(), bytes.len() as u64);
            let sha256: [u8; 32] = file_system::sha256(bytes).unwrap().try_into().unwrap();
            assert_eq!(*output.physical_sha256(), sha256);
            files.push((output.file_id(), bytes.clone()));
        }
        assert_eq!(read_regular_cse_rows(&files), expected_rows);
        assert_eq!(
            published.prepared_result_hash(),
            canonical_result(&identity, manifest.outputs().to_vec()).hash()
        );

        let ordered = target
            .events()
            .into_iter()
            .filter_map(|event| match event {
                Event::Allocate(file_id) => Some(("allocate", file_id)),
                Event::PutSst { file_id, .. } => Some(("put", file_id)),
                Event::SizeSst { file_id } => Some(("size", file_id)),
                Event::PutControl { .. } => Some(("manifest", 0)),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(
            ordered,
            [
                ("allocate", 1001),
                ("put", 1001),
                ("size", 1001),
                ("allocate", 1002),
                ("put", 1002),
                ("size", 1002),
                ("allocate", 1003),
                ("put", 1003),
                ("size", 1003),
                ("manifest", 0),
            ]
        );
    }

    #[test]
    fn test_prepare_execution_future_is_send() {
        let source = ExternalLegacySstFixture::new();
        let plan = source.all_empty_plan();
        let identity = identity(110);
        let target = TargetFixture::new([]);
        let cancellation = CancellationToken::new();

        assert_send(prepare_execution(
            source.importer.clone(),
            &plan,
            Limiter::new(f64::INFINITY),
            &identity,
            &target.contract,
            &target.runtime,
            &cancellation,
        ));
    }

    #[test]
    fn test_absent_manifest_and_pre_cancel_does_not_start_source_or_data_side_effects() {
        let source = ExternalLegacySstFixture::new();
        let (mut plan, _) = source.download_plan();
        plan.ssts[0].object_name = "must-not-be-downloaded.sst".to_owned();
        let identity = identity(111);
        let target = TargetFixture::new([]);
        let cancellation = CancellationToken::new();
        cancellation.cancel();

        let error = run_prepare(&source, &plan, &identity, &target, &cancellation).unwrap_err();

        assert!(matches!(error, PrepareExecutionError::Cancelled));
        assert_eq!(
            target.events(),
            [Event::SizeControl {
                key: target.manifest_key(&identity),
            }]
        );
        assert!(target.store.data().is_empty());
        assert!(target.store.control().is_empty());
        source.assert_importer_clean(&plan);
    }

    #[test]
    fn test_zero_crop_publishes_empty_manifest_without_allocating() {
        let source = ExternalLegacySstFixture::new();
        let plan = source.all_empty_plan();
        let identity = identity(12);
        let target = TargetFixture::new([]);

        run_prepare(
            &source,
            &plan,
            &identity,
            &target,
            &CancellationToken::new(),
        )
        .unwrap();

        source.assert_importer_clean(&plan);
        assert!(target.store.data().is_empty());
        assert!(control_manifest(&target, &identity).outputs().is_empty());
        assert!(
            !target
                .events()
                .iter()
                .any(|event| matches!(event, Event::Allocate(_)))
        );
    }

    #[test]
    fn test_existing_manifest_replays_despite_cancellation_and_bypasses_source() {
        let source = ExternalLegacySstFixture::new();
        let (mut plan, _) = source.download_plan();
        plan.ssts[0].object_name = "must-not-be-downloaded.sst".to_owned();
        let identity = identity(13);
        let target = TargetFixture::new([]);
        let data = Bytes::from_static(b"data");
        let physical_sha256 = file_system::sha256(&data).unwrap().try_into().unwrap();
        let output = PreparedSstV1::new(5001, data.len() as u64, physical_sha256).unwrap();
        let canonical = canonical_result(&identity, vec![output]);
        target.store.seed_sst(5001, data);
        target
            .store
            .seed_control(target.manifest_key(&identity), canonical.bytes());
        let cancellation = CancellationToken::new();
        cancellation.cancel();

        let published = run_prepare(&source, &plan, &identity, &target, &cancellation).unwrap();

        assert_eq!(published.prepared_result_hash(), canonical.hash());
        assert_eq!(
            target.events(),
            [
                Event::SizeControl {
                    key: target.manifest_key(&identity),
                },
                Event::ReadControl {
                    key: target.manifest_key(&identity),
                },
                Event::SizeSst { file_id: 5001 },
            ]
        );
        source.assert_importer_clean(&plan);
    }

    #[test]
    fn test_completed_execution_replays_after_response_loss_without_writes() {
        let source = ExternalLegacySstFixture::new();
        let (mut plan, _) = source.download_plan();
        let identity = identity(132);
        let target = TargetFixture::new([5201, 5202, 5203]);

        let first = run_prepare(
            &source,
            &plan,
            &identity,
            &target,
            &CancellationToken::new(),
        )
        .unwrap();
        source.assert_importer_clean(&plan);
        let manifest = control_manifest(&target, &identity);
        let data_before_replay = target.store.data();
        let control_before_replay = target.store.control();
        let event_count_before_replay = target.events().len();

        // Model a lost success response: retry the exact execution after its
        // source objects have become unavailable.
        for (index, input) in plan.ssts.iter_mut().enumerate() {
            input.object_name = format!("must-not-be-replayed-{}.sst", index);
        }
        let replay = run_prepare(
            &source,
            &plan,
            &identity,
            &target,
            &CancellationToken::new(),
        )
        .unwrap();

        assert_eq!(replay.prepared_result_hash(), first.prepared_result_hash());
        assert_eq!(target.store.data(), data_before_replay);
        assert_eq!(target.store.control(), control_before_replay);
        let mut expected_replay_events = vec![
            Event::SizeControl {
                key: target.manifest_key(&identity),
            },
            Event::ReadControl {
                key: target.manifest_key(&identity),
            },
        ];
        expected_replay_events.extend(manifest.outputs().iter().map(|output| Event::SizeSst {
            file_id: output.file_id(),
        }));
        let events = target.events();
        assert_eq!(
            &events[event_count_before_replay..],
            expected_replay_events.as_slice()
        );
        source.assert_importer_clean(&plan);
    }

    #[test]
    fn test_existing_manifest_with_missing_sst_is_corruption_without_source_io() {
        let source = ExternalLegacySstFixture::new();
        let (mut plan, _) = source.download_plan();
        plan.ssts[0].object_name = "must-not-be-downloaded.sst".to_owned();
        let identity = identity(131);
        let target = TargetFixture::new([]);
        let output = PreparedSstV1::new(5101, 4, [7; 32]).unwrap();
        let canonical = canonical_result(&identity, vec![output]);
        target
            .store
            .seed_control(target.manifest_key(&identity), canonical.bytes());

        let error = run_prepare(
            &source,
            &plan,
            &identity,
            &target,
            &CancellationToken::new(),
        )
        .unwrap_err();

        assert!(matches!(error, PrepareExecutionError::Corruption { .. }));
        assert_eq!(
            target.events(),
            [
                Event::SizeControl {
                    key: target.manifest_key(&identity),
                },
                Event::ReadControl {
                    key: target.manifest_key(&identity),
                },
                Event::SizeSst { file_id: 5101 },
            ]
        );
        assert!(target.store.data().is_empty());
        source.assert_importer_clean(&plan);
    }

    #[test]
    fn test_missing_default_leaves_provisional_sst_without_manifest() {
        let source = ExternalLegacySstFixture::new();
        let plan = source.missing_default_plan();
        let identity = identity(14);
        let target = TargetFixture::new([6001]);

        let error = run_prepare(
            &source,
            &plan,
            &identity,
            &target,
            &CancellationToken::new(),
        )
        .unwrap_err();

        assert!(matches!(error, PrepareExecutionError::SourceOrBuild { .. }));
        assert_eq!(target.store.data().len(), 1);
        assert!(target.store.control().is_empty());
        assert!(
            !target
                .events()
                .iter()
                .any(|event| matches!(event, Event::PutControl { .. }))
        );
        source.assert_importer_clean(&plan);
    }

    #[test]
    fn test_publish_error_precedes_converter_sticky_error() {
        let source = ExternalLegacySstFixture::new();
        let plan = source.missing_default_plan();
        let identity = identity(141);
        let target = TargetFixture::new([6101]);
        target
            .store
            .push_put_sst_actions([PutAction::FailBeforeCommit, PutAction::FailBeforeCommit]);

        let error = run_prepare(
            &source,
            &plan,
            &identity,
            &target,
            &CancellationToken::new(),
        )
        .unwrap_err();

        // Advancing the first table discovers the missing Default value, but
        // the simultaneous target publication error remains authoritative.
        assert!(matches!(
            error,
            PrepareExecutionError::Dependency {
                operation: "confirm target SST PUT"
            }
        ));
        assert!(target.store.data().is_empty());
        assert!(target.store.control().is_empty());
        assert!(
            !target
                .events()
                .iter()
                .any(|event| matches!(event, Event::PutControl { .. }))
        );
        source.assert_importer_clean(&plan);
    }

    #[test]
    fn test_upload_failure_does_not_publish_manifest() {
        let source = ExternalLegacySstFixture::new();
        let (plan, _) = source.download_plan();
        let identity = identity(15);
        let target = TargetFixture::new([7001]);
        target
            .store
            .push_put_sst_actions([PutAction::FailBeforeCommit, PutAction::FailBeforeCommit]);

        let error = run_prepare(
            &source,
            &plan,
            &identity,
            &target,
            &CancellationToken::new(),
        )
        .unwrap_err();

        assert!(matches!(error, PrepareExecutionError::Dependency { .. }));
        assert!(target.store.data().is_empty());
        assert!(target.store.control().is_empty());
        source.assert_importer_clean(&plan);
    }

    #[test]
    fn test_allocator_failure_cleans_source_without_publishing() {
        let source = ExternalLegacySstFixture::new();
        let (plan, _) = source.download_plan();
        let identity = identity(152);
        let target = TargetFixture::new([]);

        let error = run_prepare(
            &source,
            &plan,
            &identity,
            &target,
            &CancellationToken::new(),
        )
        .unwrap_err();

        assert!(matches!(error, PrepareExecutionError::Dependency { .. }));
        assert!(target.store.data().is_empty());
        assert!(target.store.control().is_empty());
        assert!(
            !target
                .events()
                .iter()
                .any(|event| matches!(event, Event::PutSst { .. } | Event::PutControl { .. }))
        );
        source.assert_importer_clean(&plan);
    }

    #[test]
    fn test_zero_allocator_id_fails_before_build_or_put() {
        let source = ExternalLegacySstFixture::new();
        let (plan, _) = source.download_plan();
        let identity = identity(153);
        let target = TargetFixture::new([0]);

        let error = run_prepare(
            &source,
            &plan,
            &identity,
            &target,
            &CancellationToken::new(),
        )
        .unwrap_err();

        assert!(matches!(error, PrepareExecutionError::Dependency { .. }));
        assert_eq!(
            target
                .events()
                .iter()
                .filter(|event| matches!(event, Event::Allocate(0)))
                .count(),
            1
        );
        assert!(target.store.data().is_empty());
        assert!(target.store.control().is_empty());
        assert!(
            !target
                .events()
                .iter()
                .any(|event| matches!(event, Event::PutSst { .. } | Event::PutControl { .. }))
        );
        source.assert_importer_clean(&plan);
    }

    #[test]
    fn test_duplicate_allocator_id_fails_before_second_build_or_put() {
        let source = ExternalLegacySstFixture::new();
        let (plan, _) = source.download_plan();
        let identity = identity(151);
        let target = TargetFixture::new([7101, 7101]);

        let error = run_prepare(
            &source,
            &plan,
            &identity,
            &target,
            &CancellationToken::new(),
        )
        .unwrap_err();

        assert!(matches!(error, PrepareExecutionError::Dependency { .. }));
        assert_eq!(target.store.data().len(), 1);
        assert!(target.store.control().is_empty());
        assert_eq!(
            target
                .events()
                .iter()
                .filter(|event| matches!(event, Event::Allocate(7101)))
                .count(),
            2
        );
        assert_eq!(
            target
                .events()
                .iter()
                .filter(|event| matches!(event, Event::PutSst { .. }))
                .count(),
            1
        );
        source.assert_importer_clean(&plan);
    }

    #[test]
    fn test_size_failure_leaves_sst_without_manifest() {
        let source = ExternalLegacySstFixture::new();
        let (plan, _) = source.download_plan();
        let identity = identity(16);
        let target = TargetFixture::new([8001]);
        target.store.push_size_sst_actions([SizeAction::Value(0)]);

        let error = run_prepare(
            &source,
            &plan,
            &identity,
            &target,
            &CancellationToken::new(),
        )
        .unwrap_err();

        assert!(matches!(error, PrepareExecutionError::Corruption { .. }));
        assert_eq!(target.store.data().len(), 1);
        assert!(target.store.control().is_empty());
        source.assert_importer_clean(&plan);
    }

    #[test]
    fn test_cancellation_after_put_finishes_size_check_without_manifest() {
        let source = ExternalLegacySstFixture::new();
        let (plan, _) = source.download_plan();
        let identity = identity(17);
        let target = TargetFixture::new([9001]);
        let cancellation = CancellationToken::new();
        target.store.cancel_on_next_put_sst(cancellation.clone());

        let error = run_prepare(&source, &plan, &identity, &target, &cancellation).unwrap_err();

        assert!(matches!(error, PrepareExecutionError::Cancelled));
        assert_eq!(target.store.data().len(), 1);
        assert!(target.store.control().is_empty());
        assert!(
            target
                .events()
                .iter()
                .any(|event| matches!(event, Event::SizeSst { file_id: 9001 }))
        );
        source.assert_importer_clean(&plan);
    }

    #[test]
    fn test_prepare_execution_ids_isolate_nonempty_outputs_and_late_writes() {
        let first_source = ExternalLegacySstFixture::new();
        let (first_plan, _) = first_source.download_plan();
        let second_source = ExternalLegacySstFixture::new();
        let (second_plan, _) = second_source.download_plan();
        let first_identity = identity(21);
        let second_identity = identity(22);
        let target = TargetFixture::new([9201, 9202, 9203, 9301, 9302, 9303]);

        let first = run_prepare(
            &first_source,
            &first_plan,
            &first_identity,
            &target,
            &CancellationToken::new(),
        )
        .unwrap();
        let second = run_prepare(
            &second_source,
            &second_plan,
            &second_identity,
            &target,
            &CancellationToken::new(),
        )
        .unwrap();

        let first_key = target.manifest_key(&first_identity);
        let second_key = target.manifest_key(&second_identity);
        assert_ne!(first_key, second_key);
        let first_manifest = control_manifest(&target, &first_identity);
        let second_manifest = control_manifest(&target, &second_identity);
        let first_ids = first_manifest
            .outputs()
            .iter()
            .map(PreparedSstV1::file_id)
            .collect::<HashSet<_>>();
        let second_ids = second_manifest
            .outputs()
            .iter()
            .map(PreparedSstV1::file_id)
            .collect::<HashSet<_>>();
        assert_eq!(first_ids.len(), 3);
        assert_eq!(second_ids.len(), 3);
        assert!(first_ids.is_disjoint(&second_ids));
        assert_ne!(first.prepared_result_hash(), second.prepared_result_hash());

        let control_before_late_write = target.store.control();
        let second_manifest_bytes = control_before_late_write.get(&second_key).cloned().unwrap();
        let data_before_late_write = target.store.data();
        let second_data = second_ids
            .iter()
            .map(|file_id| {
                (
                    *file_id,
                    data_before_late_write.get(file_id).cloned().unwrap(),
                )
            })
            .collect::<HashMap<_, _>>();

        // A delayed E1 writer can only address E1's IDs and control key. It
        // must not mutate E2's independently allocated data or manifest.
        for file_id in &first_ids {
            target
                .store
                .seed_sst(*file_id, Bytes::from_static(b"late-e1-data"));
        }
        target
            .store
            .seed_control(first_key.clone(), Bytes::from_static(b"late-e1-control"));

        let control_after_late_write = target.store.control();
        assert_eq!(
            control_after_late_write.get(&second_key),
            Some(&second_manifest_bytes)
        );
        assert_ne!(
            control_after_late_write.get(&first_key),
            control_before_late_write.get(&first_key)
        );
        let data_after_late_write = target.store.data();
        for (file_id, expected) in &second_data {
            assert_eq!(data_after_late_write.get(file_id), Some(expected));
        }
        first_source.assert_importer_clean(&first_plan);
        second_source.assert_importer_clean(&second_plan);
    }

    #[test]
    fn test_malformed_existing_manifest_is_corruption_without_source_io() {
        let source = ExternalLegacySstFixture::new();
        let (mut plan, _) = source.download_plan();
        plan.ssts[0].object_name = "must-not-be-downloaded.sst".to_owned();
        let identity = identity(23);
        let target = TargetFixture::new([]);
        target.store.seed_control(
            target.manifest_key(&identity),
            Bytes::from_static(b"not canonical protobuf"),
        );

        let error = run_prepare(
            &source,
            &plan,
            &identity,
            &target,
            &CancellationToken::new(),
        )
        .unwrap_err();

        assert!(matches!(error, PrepareExecutionError::Corruption { .. }));
        assert!(
            !target
                .events()
                .iter()
                .any(|event| matches!(event, Event::Allocate(_) | Event::PutSst { .. }))
        );
        source.assert_importer_clean(&plan);
    }

    #[test]
    fn test_size_dependency_does_not_publish_manifest() {
        let source = ExternalLegacySstFixture::new();
        let (plan, _) = source.download_plan();
        let identity = identity(24);
        let target = TargetFixture::new([9101]);
        target.store.push_size_sst_actions([SizeAction::Dependency]);

        let error = run_prepare(
            &source,
            &plan,
            &identity,
            &target,
            &CancellationToken::new(),
        )
        .unwrap_err();

        assert!(matches!(error, PrepareExecutionError::Dependency { .. }));
        assert_eq!(target.store.data().len(), 1);
        assert!(target.store.control().is_empty());
        source.assert_importer_clean(&plan);
    }
}
