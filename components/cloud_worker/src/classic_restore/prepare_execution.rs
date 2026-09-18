// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{collections::HashSet, sync::Arc};

use bytes::Bytes;
use rfstore::store::classic_restore::worker_protocol::{
    BuiltSst, MAX_BUILD_OUTPUTS, PrepareTaskResult, PrepareTaskResultBuilder,
    WorkerProtocolErrorKind,
};
use sst_importer::SstImporter;
use tikv_util::time::Limiter;
use tokio_util::sync::CancellationToken;

use super::{
    cse_build::RewrittenLegacyEntries,
    source_download::{
        DownloadRewrittenLegacySstsError, DownloadedLegacySsts, LegacySstDownloadPlan,
        download_rewritten_legacy_ssts_cancellable,
    },
    target_store::{
        PrepareExecutionError, TargetBuildContract, TargetRuntimeAccess, ValidatedTargetRuntime,
        preflight_target, publish_sst,
    },
};

/// Downloads, converts, builds, and publishes one classic restore Prepare task.
///
/// Every call is an independent physical execution. It obtains fresh target
/// file IDs as outputs are discovered and returns metadata from the exact
/// builder results whose bytes were successfully published. No result or other
/// control object is read from or written to target DFS.
pub async fn prepare_task(
    importer: Arc<SstImporter>,
    plan: &LegacySstDownloadPlan,
    speed_limiter: Limiter,
    contract: &TargetBuildContract,
    runtime: &TargetRuntimeAccess,
    cancellation: &CancellationToken,
) -> Result<PrepareTaskResult, PrepareExecutionError> {
    let target = preflight_target(contract, runtime)?;
    check_cancelled(cancellation)?;

    let downloaded = match download_rewritten_legacy_ssts_cancellable(
        importer.clone(),
        plan,
        speed_limiter,
        cancellation,
    )
    .await
    {
        Ok(downloaded) => downloaded,
        Err(DownloadRewrittenLegacySstsError::Cancelled) => {
            return Err(PrepareExecutionError::Cancelled);
        }
        Err(DownloadRewrittenLegacySstsError::Source(error)) => {
            return Err(source_or_build("download legacy SSTs", error));
        }
    };
    prepare_downloaded_outputs(importer, downloaded, &target, cancellation).await
}

async fn prepare_downloaded_outputs(
    importer: Arc<SstImporter>,
    downloaded: DownloadedLegacySsts,
    target: &ValidatedTargetRuntime<'_>,
    cancellation: &CancellationToken,
) -> Result<PrepareTaskResult, PrepareExecutionError> {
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

    let result = processing_result?;
    finalization_result?;
    result
        .validate()
        .map_err(|error| source_or_build("validate Prepare task result", error))?;
    Ok(result)
}

async fn build_and_publish_outputs(
    entries: &mut RewrittenLegacyEntries,
    target: &ValidatedTargetRuntime<'_>,
    cancellation: &CancellationToken,
) -> Result<PrepareTaskResult, PrepareExecutionError> {
    build_and_publish_outputs_with_limit(entries, target, cancellation, MAX_BUILD_OUTPUTS).await
}

async fn build_and_publish_outputs_with_limit(
    entries: &mut RewrittenLegacyEntries,
    target: &ValidatedTargetRuntime<'_>,
    cancellation: &CancellationToken,
    max_outputs: usize,
) -> Result<PrepareTaskResult, PrepareExecutionError> {
    let mut result = PrepareTaskResultBuilder::new();
    let mut output_count = 0;
    let mut allocated_file_ids = HashSet::new();
    let Some(mut stream) = entries
        .table_stream(target.build_options())
        .map_err(|error| source_or_build("open regular CSE table stream", error))?
    else {
        return Ok(result.finish());
    };

    while stream.has_next() {
        check_cancelled(cancellation)?;
        // Check the bound before obtaining an ID so rejected output 100,001
        // cannot consume a target-cluster file identity.
        if output_count >= max_outputs {
            return Err(PrepareExecutionError::ResultTooLarge);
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
        if file.id != file_id {
            return Err(PrepareExecutionError::SourceOrBuild {
                operation: "verify built target file ID",
            });
        }

        let output = BuiltSst {
            file_id: file.id,
            smallest: file.smallest,
            biggest: file.biggest,
            meta_offset: file.meta_offset,
        };
        let file_max_ts = file.max_ts;
        // Transfer the completed SST to DFS without copying its bytes.
        let data = Bytes::from(file.data);
        append_and_publish_output(&mut result, target, output, file_max_ts, data).await?;
        output_count += 1;
        check_cancelled(cancellation)?;
    }
    Ok(result.finish())
}

async fn append_and_publish_output(
    result: &mut PrepareTaskResultBuilder,
    target: &ValidatedTargetRuntime<'_>,
    output: BuiltSst,
    output_max_ts: u64,
    data: Bytes,
) -> Result<(), PrepareExecutionError> {
    let file_id = output.file_id;
    // Establish that the eventual HTTP result remains valid and representable
    // before making the descriptor's target SST durable.
    if let Err(error) = result.try_push(output, output_max_ts) {
        return Err(if error.kind() == WorkerProtocolErrorKind::TooLarge {
            PrepareExecutionError::ResultTooLarge
        } else {
            source_or_build("build bounded Prepare task result", error)
        });
    }
    publish_sst(target, file_id, data).await
}

fn check_cancelled(cancellation: &CancellationToken) -> Result<(), PrepareExecutionError> {
    if cancellation.is_cancelled() {
        Err(PrepareExecutionError::Cancelled)
    } else {
        Ok(())
    }
}

fn source_or_build<T: std::error::Error + 'static>(
    operation: &'static str,
    source: T,
) -> PrepareExecutionError {
    PrepareExecutionError::Classified {
        reason: super::classify_error::classify(&source),
        operation,
    }
}

fn finish_source_with_cleanup<T>(
    operation_result: rfstore::Result<T>,
    cleanup_result: rfstore::Result<()>,
    operation: &'static str,
    cleanup_operation: &'static str,
) -> Result<T, PrepareExecutionError> {
    match (operation_result, cleanup_result) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(error), _) => Err(source_or_build(operation, error)),
        (Ok(_), Err(error)) => Err(source_or_build(cleanup_operation, error)),
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{HashMap, HashSet, VecDeque},
        sync::{Arc, Mutex},
    };

    use async_trait::async_trait;
    use rfstore::store::classic_restore::worker_protocol::MAX_BUILD_RESULT_BYTES;

    use super::*;
    use crate::classic_restore::{
        fixture::{ExternalLegacySstFixture, LegacySstFixture, read_regular_cse_rows},
        target_store::{
            DfsWriteHint, TargetDfsAccess, TargetFileIdAllocator, TargetOutputStore,
            TargetStoreError, regular_table_build_options,
        },
    };

    const TARGET_CLUSTER_ID: u64 = 101;

    #[derive(Clone, Debug, PartialEq, Eq)]
    enum Event {
        Allocate(u64),
        PutSst { file_id: u64, data: Bytes },
        SizeSst { file_id: u64 },
    }

    #[derive(Clone, Copy)]
    enum PutAction {
        Success,
        FailBeforeCommit,
        CommitThenFail,
    }

    #[derive(Clone, Copy)]
    enum SizeAction {
        Actual,
        Dependency,
    }

    #[derive(Default)]
    struct StoreState {
        data: HashMap<u64, Bytes>,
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
                PutAction::CommitThenFail => {
                    state.data.insert(file_id, data);
                    Err(TargetStoreError::Classified(
                        rfstore::store::classic_restore::worker_protocol::ErrorReason::DependencyUnavailable,
                    ))
                }
            }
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
                SizeAction::Dependency => Err(TargetStoreError::Dependency),
            }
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
        contract: TargetBuildContract,
        runtime: TargetRuntimeAccess,
        store: Arc<ScriptedStore>,
        events: Arc<Mutex<Vec<Event>>>,
    }

    impl TargetFixture {
        fn new(ids: impl IntoIterator<Item = u64>) -> Self {
            let contract =
                TargetBuildContract::new(TARGET_CLUSTER_ID, DfsWriteHint::new(42, 6).unwrap())
                    .unwrap();
            let events = Arc::new(Mutex::new(Vec::new()));
            let allocator = Arc::new(ScriptedAllocator::new(ids, events.clone()));
            let store = Arc::new(ScriptedStore::new(events.clone()));
            let runtime = TargetRuntimeAccess::new(
                TARGET_CLUSTER_ID,
                allocator,
                TargetDfsAccess::new(store.clone()),
                regular_table_build_options(4096, 1, 1, kvengine::table::ChecksumType::Crc32c)
                    .unwrap(),
            )
            .unwrap();
            Self {
                contract,
                runtime,
                store,
                events,
            }
        }

        fn events(&self) -> Vec<Event> {
            self.events.lock().unwrap().clone()
        }

        fn validated_target(&self) -> ValidatedTargetRuntime<'_> {
            preflight_target(&self.contract, &self.runtime).unwrap()
        }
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
        target: &TargetFixture,
        cancellation: &CancellationToken,
    ) -> Result<PrepareTaskResult, PrepareExecutionError> {
        tokio_runtime().block_on(prepare_task(
            source.importer.clone(),
            plan,
            Limiter::new(f64::INFINITY),
            &target.contract,
            &target.runtime,
            cancellation,
        ))
    }

    fn assert_send<T: Send>(_: T) {}

    #[test]
    fn test_prepare_task_returns_builder_metadata_and_max_ts_without_control_io() {
        for encrypted in [false, true] {
            let source = ExternalLegacySstFixture::new();
            let (plan, expected_rows) = if encrypted {
                source.encrypted_download_plan()
            } else {
                source.download_plan()
            };
            let target = TargetFixture::new([1001, 1002, 1003]);

            let result = run_prepare(&source, &plan, &target, &CancellationToken::new()).unwrap();

            source.assert_importer_clean(&plan);
            result.validate().unwrap();
            assert_eq!(result.outputs.len(), expected_rows.len());
            assert_eq!(
                result
                    .outputs
                    .iter()
                    .map(|output| output.file_id)
                    .collect::<Vec<_>>(),
                [1001, 1002, 1003]
            );
            assert_eq!(
                result.max_ts,
                expected_rows.iter().map(|row| row.commit_ts).max().unwrap()
            );
            for (output, expected) in result.outputs.iter().zip(&expected_rows) {
                assert_eq!(output.smallest, expected.key);
                assert_eq!(output.biggest, expected.key);
                assert!(output.meta_offset > 0);
            }

            let data = target.store.data();
            let files = result
                .outputs
                .iter()
                .map(|output| (output.file_id, data[&output.file_id].clone()))
                .collect::<Vec<_>>();
            assert_eq!(read_regular_cse_rows(&files), expected_rows);

            let ordered = target
                .events()
                .into_iter()
                .map(|event| match event {
                    Event::Allocate(file_id) => ("allocate", file_id),
                    Event::PutSst { file_id, .. } => ("put", file_id),
                    Event::SizeSst { file_id } => ("size", file_id),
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
                ]
            );
        }
    }

    #[test]
    fn test_prepare_task_future_is_send() {
        let source = ExternalLegacySstFixture::new();
        let plan = source.all_empty_plan();
        let target = TargetFixture::new([]);
        let cancellation = CancellationToken::new();

        assert_send(prepare_task(
            source.importer.clone(),
            &plan,
            Limiter::new(f64::INFINITY),
            &target.contract,
            &target.runtime,
            &cancellation,
        ));
    }

    #[test]
    fn test_pre_cancelled_task_has_no_source_or_target_side_effects() {
        let source = ExternalLegacySstFixture::new();
        let (mut plan, _) = source.download_plan();
        plan.ssts[0].object_name = "must-not-be-downloaded.sst".to_owned();
        let target = TargetFixture::new([]);
        let cancellation = CancellationToken::new();
        cancellation.cancel();

        let error = run_prepare(&source, &plan, &target, &cancellation).unwrap_err();

        assert!(matches!(error, PrepareExecutionError::Cancelled));
        assert!(target.events().is_empty());
        assert!(target.store.data().is_empty());
        source.assert_importer_clean(&plan);
    }

    #[test]
    fn test_zero_crop_returns_empty_result_without_allocating() {
        let source = ExternalLegacySstFixture::new();
        let plan = source.all_empty_plan();
        let target = TargetFixture::new([]);

        let result = run_prepare(&source, &plan, &target, &CancellationToken::new()).unwrap();

        source.assert_importer_clean(&plan);
        assert!(result.outputs.is_empty());
        assert_eq!(result.max_ts, 0);
        assert!(target.store.data().is_empty());
        assert!(
            !target
                .events()
                .iter()
                .any(|event| matches!(event, Event::Allocate(_)))
        );
    }

    #[test]
    fn test_conversion_error_cleans_source_after_publishing_completed_sst() {
        let source = ExternalLegacySstFixture::new();
        let plan = source.missing_default_plan();
        let target = TargetFixture::new([6001]);

        let error = run_prepare(&source, &plan, &target, &CancellationToken::new()).unwrap_err();

        assert!(matches!(
            error,
            PrepareExecutionError::Classified {
                reason: rfstore::store::classic_restore::worker_protocol::ErrorReason::Corruption,
                ..
            }
        ));
        assert_eq!(
            target
                .events()
                .iter()
                .filter(|event| matches!(event, Event::Allocate(_)))
                .count(),
            1
        );
        assert_eq!(
            target
                .events()
                .iter()
                .filter(|event| matches!(event, Event::PutSst { .. }))
                .count(),
            1
        );
        assert_eq!(target.store.data().len(), 1);
        source.assert_importer_clean(&plan);
    }

    #[test]
    fn test_default_only_source_is_rejected_and_cleaned_before_target_io() {
        let source = ExternalLegacySstFixture::new();
        let plan = source.default_only_plan();
        let target = TargetFixture::new([]);
        let error = run_prepare(&source, &plan, &target, &CancellationToken::new()).unwrap_err();
        assert!(matches!(
            error,
            PrepareExecutionError::Classified {
                reason: rfstore::store::classic_restore::worker_protocol::ErrorReason::Internal,
                operation: "open rewritten legacy SST entries",
            }
        ));
        assert!(target.events().is_empty());
        source.assert_importer_clean(&plan);
    }

    #[test]
    fn test_upload_error_precedes_converter_sticky_error() {
        let source = ExternalLegacySstFixture::new();
        // Building its first complete SST also encounters the missing Default
        // entry and records a sticky converter error before publication.
        let plan = source.missing_default_plan();
        let target = TargetFixture::new([6001]);
        target
            .store
            .push_put_sst_actions([PutAction::FailBeforeCommit]);

        let error = run_prepare(&source, &plan, &target, &CancellationToken::new()).unwrap_err();

        assert!(matches!(
            error,
            PrepareExecutionError::Dependency {
                operation: "publish target SST"
            }
        ));
        assert_eq!(
            target
                .events()
                .iter()
                .filter(|event| matches!(event, Event::Allocate(_)))
                .count(),
            1
        );
        assert_eq!(
            target
                .events()
                .iter()
                .filter(|event| matches!(event, Event::PutSst { .. }))
                .count(),
            1
        );
        assert!(target.store.data().is_empty());
        source.assert_importer_clean(&plan);
    }

    #[test]
    fn test_upload_failure_after_partial_publication_cleans_source_without_result() {
        for commit_before_error in [false, true] {
            let source = ExternalLegacySstFixture::new();
            let (plan, _) = source.download_plan();
            let target = TargetFixture::new([7001, 7002]);
            target.store.push_put_sst_actions([
                PutAction::Success,
                if commit_before_error {
                    PutAction::CommitThenFail
                } else {
                    PutAction::FailBeforeCommit
                },
            ]);

            let error =
                run_prepare(&source, &plan, &target, &CancellationToken::new()).unwrap_err();

            if commit_before_error {
                assert!(matches!(error, PrepareExecutionError::Classified {
                    reason: rfstore::store::classic_restore::worker_protocol::ErrorReason::DependencyUnavailable,
                    ..
                }));
            } else {
                assert!(matches!(error, PrepareExecutionError::Dependency { .. }));
            }
            let events = target.events();
            assert_eq!(events.len(), 5);
            assert!(matches!(events[0], Event::Allocate(7001)));
            assert!(matches!(events[1], Event::PutSst { file_id: 7001, .. }));
            assert!(matches!(events[2], Event::SizeSst { file_id: 7001 }));
            assert!(matches!(events[3], Event::Allocate(7002)));
            assert!(matches!(events[4], Event::PutSst { file_id: 7002, .. }));
            let data = target.store.data();
            assert!(data.contains_key(&7001));
            assert_eq!(data.contains_key(&7002), commit_before_error);
            assert_eq!(data.len(), if commit_before_error { 2 } else { 1 });
            source.assert_importer_clean(&plan);
        }
    }

    #[test]
    fn test_repeated_task_uses_fresh_target_file_ids() {
        let first_source = ExternalLegacySstFixture::new();
        let (first_plan, _) = first_source.download_plan();
        let second_source = ExternalLegacySstFixture::new();
        let (second_plan, _) = second_source.download_plan();
        let target = TargetFixture::new([9201, 9202, 9203, 9301, 9302, 9303]);

        let first = run_prepare(
            &first_source,
            &first_plan,
            &target,
            &CancellationToken::new(),
        )
        .unwrap();
        let second = run_prepare(
            &second_source,
            &second_plan,
            &target,
            &CancellationToken::new(),
        )
        .unwrap();

        let first_ids = first
            .outputs
            .iter()
            .map(|output| output.file_id)
            .collect::<HashSet<_>>();
        let second_ids = second
            .outputs
            .iter()
            .map(|output| output.file_id)
            .collect::<HashSet<_>>();
        assert_eq!(first_ids.len(), 3);
        assert_eq!(second_ids.len(), 3);
        assert!(first_ids.is_disjoint(&second_ids));
        assert_eq!(target.store.data().len(), 6);
        first_source.assert_importer_clean(&first_plan);
        second_source.assert_importer_clean(&second_plan);
    }

    #[test]
    fn test_output_cap_is_checked_before_next_file_id_allocation() {
        let source = LegacySstFixture::new();
        let (rewritten, _) = source.rewritten_ssts();
        let mut entries = RewrittenLegacyEntries::new(source.importer.clone(), rewritten).unwrap();
        let target = TargetFixture::new([9401, 9402]);
        let validated_target = target.validated_target();

        let error = tokio_runtime()
            .block_on(build_and_publish_outputs_with_limit(
                &mut entries,
                &validated_target,
                &CancellationToken::new(),
                1,
            ))
            .unwrap_err();

        assert!(matches!(error, PrepareExecutionError::ResultTooLarge));
        assert_eq!(
            target
                .events()
                .iter()
                .filter(|event| matches!(event, Event::Allocate(_)))
                .count(),
            1
        );
        assert_eq!(target.store.data().len(), 1);
    }

    #[test]
    fn test_result_size_limit_is_checked_before_sst_put() {
        let target = TargetFixture::new([]);
        let validated_target = target.validated_target();
        let mut result = PrepareTaskResultBuilder::new();
        let output = BuiltSst {
            file_id: 9451,
            smallest: b"a".to_vec(),
            biggest: vec![b'z'; MAX_BUILD_RESULT_BYTES],
            meta_offset: 1,
        };

        let error = tokio_runtime()
            .block_on(append_and_publish_output(
                &mut result,
                &validated_target,
                output,
                1,
                Bytes::from_static(b"must not be published"),
            ))
            .unwrap_err();

        assert!(matches!(error, PrepareExecutionError::ResultTooLarge));
        assert!(result.finish().outputs.is_empty());
        assert!(target.events().is_empty());
        assert!(target.store.data().is_empty());
    }

    #[test]
    fn test_cancellation_after_put_still_confirms_published_sst() {
        let source = ExternalLegacySstFixture::new();
        let (plan, _) = source.download_plan();
        let target = TargetFixture::new([9501]);
        let cancellation = CancellationToken::new();
        target.store.cancel_on_next_put_sst(cancellation.clone());

        let error = run_prepare(&source, &plan, &target, &cancellation).unwrap_err();

        assert!(matches!(error, PrepareExecutionError::Cancelled));
        assert_eq!(target.store.data().len(), 1);
        assert!(
            target
                .events()
                .iter()
                .any(|event| matches!(event, Event::SizeSst { file_id: 9501 }))
        );
        source.assert_importer_clean(&plan);
    }

    #[test]
    fn test_size_dependency_cleans_source_after_put() {
        let source = ExternalLegacySstFixture::new();
        let (plan, _) = source.download_plan();
        let target = TargetFixture::new([9601]);
        target.store.push_size_sst_actions([SizeAction::Dependency]);

        let error = run_prepare(&source, &plan, &target, &CancellationToken::new()).unwrap_err();

        assert!(matches!(error, PrepareExecutionError::Dependency { .. }));
        assert_eq!(target.store.data().len(), 1);
        source.assert_importer_clean(&plan);
    }
}
