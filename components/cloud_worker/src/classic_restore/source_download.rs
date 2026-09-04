// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{collections::HashSet, path::PathBuf, sync::Arc};

use engine_traits::{CF_DEFAULT, CF_WRITE};
use kvengine::{BuiltCseSst, CseSstKind, LegacyIngestFileBuildOptions, table::DataBound};
use kvproto::{
    brpb::{CipherInfo, StorageBackend},
    encryptionpb::EncryptionMethod,
    import_sstpb::{DownloadRequestType, Range, RewriteRule, SstMeta},
};
use slog_global::warn;
use sst_importer::{SstImporter, sst_importer::DownloadExt, sst_meta_to_path};
use tikv_util::{box_err, time::Limiter};
use tokio_util::sync::CancellationToken;

use super::{RewrittenLegacySsts, build_cse_ssts_from_rewritten_legacy};
use crate::metrics::CLASSIC_RESTORE_STAGING_CLEANUP_TOTAL;

/// Source settings shared by every legacy SST in one download plan.
pub struct LegacySourceContext {
    /// External storage containing the Classic backup SSTs.
    pub backend: StorageBackend,
    /// Optional Classic backup encryption settings.
    pub cipher: Option<CipherInfo>,
    /// Key encoding mode understood by `SstImporter::download_ext`.
    pub request_type: DownloadRequestType,
}

/// One external Classic backup SST and its already-decoded download metadata.
pub struct LegacySstDownloadInput {
    /// Fresh importer identity plus target Region crop and source file
    /// metadata. Its importer path must be unique among every in-flight
    /// invocation sharing the same importer.
    pub importer_meta: SstMeta,
    /// Object name relative to the shared source backend.
    pub object_name: String,
    /// Prefix and timestamp rewrite applied while downloading this SST.
    pub rewrite_rule: RewriteRule,
}

/// External legacy SSTs that together provide one Region's Write/Default input.
pub struct LegacySstDownloadPlan {
    /// Settings shared by all source objects in this plan.
    pub source: LegacySourceContext,
    /// Per-object metadata. Paths must be distinct and must not be reused by a
    /// concurrent or replayed invocation.
    pub ssts: Vec<LegacySstDownloadInput>,
}

/// Downloads, crops, and rewrites external legacy SSTs, then builds CSE SSTs.
///
/// This is the reusable download-and-build compatibility boundary. It reuses
/// `SstImporter::download_ext` and the existing CSE builder; it does not
/// contact PD or target DFS. All importer files attempted by this invocation
/// are deleted after the synchronous build callbacks return. A converter error
/// may occur after provisional `BuiltCseSst` values have been emitted, but the
/// final result remains an error and no success publication is performed here.
/// The caller must generate fresh importer identities for every invocation;
/// preflight checks are fail-fast validation, not a cross-request path lock.
pub async fn build_cse_ssts_from_external_legacy<AllocateFileId, SelectFileKind, EmitFile>(
    importer: Arc<SstImporter>,
    plan: &LegacySstDownloadPlan,
    speed_limiter: Limiter,
    options: &LegacyIngestFileBuildOptions,
    allocate_file_id: AllocateFileId,
    select_file_kind: SelectFileKind,
    emit_file: EmitFile,
) -> rfstore::Result<()>
where
    AllocateFileId: FnMut() -> kvengine::Result<u64>,
    SelectFileKind: FnMut(DataBound<'_>) -> CseSstKind,
    EmitFile: FnMut(BuiltCseSst) -> kvengine::Result<()>,
{
    let downloaded = download_rewritten_legacy_ssts(importer.clone(), plan, speed_limiter).await?;
    let (source, cleanup) = downloaded.into_source_and_cleanup();

    let build_result = build_cse_ssts_from_rewritten_legacy(
        importer,
        source,
        options,
        allocate_file_id,
        select_file_kind,
        emit_file,
    );
    let cleanup_result = cleanup.cleanup();
    finish_with_cleanup(build_result, cleanup_result)
}

/// Rewritten source metadata paired with ownership of its importer files.
pub(super) struct DownloadedLegacySsts {
    source: RewrittenLegacySsts,
    cleanup: ImporterFilesCleanup,
}

/// Failure returned by the cancellation-aware legacy SST download boundary.
pub(super) enum DownloadRewrittenLegacySstsError {
    /// Cooperative cancellation was observed around a source-object download.
    Cancelled,
    /// Source validation, download, rewrite, or importer cleanup failed.
    Source(rfstore::Error),
}

impl DownloadedLegacySsts {
    /// Separates the rewritten source from its importer-file cleanup owner.
    ///
    /// The returned cleanup guard must remain alive until all source consumers
    /// finish. It can then be cleaned explicitly, while drop remains the
    /// cancellation and unwind fallback.
    pub(super) fn into_source_and_cleanup(self) -> (RewrittenLegacySsts, ImporterFilesCleanup) {
        (self.source, self.cleanup)
    }
}

/// Downloads every planned source object and returns rewritten SST metadata
/// together with ownership of all attempted importer files.
pub(super) async fn download_rewritten_legacy_ssts(
    importer: Arc<SstImporter>,
    plan: &LegacySstDownloadPlan,
    speed_limiter: Limiter,
) -> rfstore::Result<DownloadedLegacySsts> {
    match download_rewritten_legacy_ssts_inner(importer, plan, speed_limiter, || false).await {
        Ok(downloaded) => Ok(downloaded),
        Err(DownloadRewrittenLegacySstsError::Source(error)) => Err(error),
        Err(DownloadRewrittenLegacySstsError::Cancelled) => {
            unreachable!("download without a cancellation token was cancelled")
        }
    }
}

/// Downloads rewritten legacy SSTs while observing cooperative cancellation.
///
/// Cancellation is checked before and after every source object. An in-flight
/// `download_ext` call is allowed to finish because that API does not promise
/// cancellation safety. Every importer path that may have been touched is
/// tracked before starting IO and cleaned before returning `Cancelled`; the
/// cleanup guard's drop fallback retries failed deletes.
pub(super) async fn download_rewritten_legacy_ssts_cancellable(
    importer: Arc<SstImporter>,
    plan: &LegacySstDownloadPlan,
    speed_limiter: Limiter,
    cancellation: &CancellationToken,
) -> Result<DownloadedLegacySsts, DownloadRewrittenLegacySstsError> {
    download_rewritten_legacy_ssts_inner(importer, plan, speed_limiter, || {
        cancellation.is_cancelled()
    })
    .await
}

async fn download_rewritten_legacy_ssts_inner<CheckCancelled>(
    importer: Arc<SstImporter>,
    plan: &LegacySstDownloadPlan,
    speed_limiter: Limiter,
    mut is_cancelled: CheckCancelled,
) -> Result<DownloadedLegacySsts, DownloadRewrittenLegacySstsError>
where
    CheckCancelled: FnMut() -> bool,
{
    if is_cancelled() {
        return Err(DownloadRewrittenLegacySstsError::Cancelled);
    }
    validate_download_plan(&importer, plan).map_err(DownloadRewrittenLegacySstsError::Source)?;

    let mut cleanup = ImporterFilesCleanup::new(importer.clone());
    let mut source = RewrittenLegacySsts {
        write_ssts: Vec::new(),
        default_ssts: Vec::new(),
    };
    let cipher = plan
        .source
        .cipher
        .clone()
        .filter(|cipher| cipher.cipher_type != EncryptionMethod::Plaintext);

    for input in &plan.ssts {
        if is_cancelled() {
            return cancel_download(cleanup);
        }

        cleanup.track(input.importer_meta.clone());
        let download = importer
            .download_ext(
                plan.source.request_type,
                &input.importer_meta,
                &plan.source.backend,
                &input.object_name,
                &input.rewrite_rule,
                cipher.clone(),
                speed_limiter.clone(),
                DownloadExt::default().redact_log_details(),
            )
            .await
            .map_err(rfstore::Error::from);

        if is_cancelled() {
            return cancel_download(cleanup);
        }

        let range = match download {
            Ok(range) => range,
            Err(error) => {
                return finish_failed_download(
                    DownloadRewrittenLegacySstsError::Source(error),
                    cleanup,
                );
            }
        };
        let Some(range) = range else {
            continue;
        };

        let mut meta = input.importer_meta.clone();
        meta.set_range(truncate_mvcc_timestamp(range));
        // The effective logical first/last keys are both inclusive.
        meta.set_end_key_exclusive(false);
        match meta.get_cf_name() {
            CF_WRITE => source.write_ssts.push(meta),
            CF_DEFAULT => source.default_ssts.push(meta),
            _ => unreachable!("download inputs are validated before IO"),
        }
    }

    Ok(DownloadedLegacySsts { source, cleanup })
}

fn cancel_download<T>(
    cleanup: ImporterFilesCleanup,
) -> Result<T, DownloadRewrittenLegacySstsError> {
    finish_failed_download(DownloadRewrittenLegacySstsError::Cancelled, cleanup)
}

fn finish_failed_download<T>(
    error: DownloadRewrittenLegacySstsError,
    cleanup: ImporterFilesCleanup,
) -> Result<T, DownloadRewrittenLegacySstsError> {
    if cleanup.cleanup().is_err() {
        warn!(
            "classic restore download and importer cleanup both failed";
            "download_error" => "redacted",
            "cleanup_error" => "redacted",
        );
    }
    Err(error)
}

fn truncate_mvcc_timestamp(mut range: Range) -> Range {
    let start = truncate_mvcc_timestamp_from_key(range.get_start());
    let end = truncate_mvcc_timestamp_from_key(range.get_end());
    range.set_start(start);
    range.set_end(end);
    range
}

fn truncate_mvcc_timestamp_from_key(key: &[u8]) -> Vec<u8> {
    if key.len() < std::mem::size_of::<u64>() {
        return key.to_vec();
    }
    key[..key.len() - std::mem::size_of::<u64>()].to_vec()
}

fn validate_download_plan(
    importer: &SstImporter,
    plan: &LegacySstDownloadPlan,
) -> rfstore::Result<()> {
    // Fresh per-invocation identities are the ownership boundary. These checks
    // catch local adapter bugs and completed leftovers; they do not coordinate
    // concurrent requests, so the caller must keep their importer paths unique.
    let mut paths = HashSet::<PathBuf>::with_capacity(plan.ssts.len());
    for input in &plan.ssts {
        let cf_name = input.importer_meta.get_cf_name();
        if cf_name != CF_WRITE && cf_name != CF_DEFAULT {
            return Err(rfstore::Error::Other(box_err!(
                "external legacy SST {} has unsupported CF {:?}",
                input.object_name,
                cf_name
            )));
        }

        let path = sst_meta_to_path(&input.importer_meta)?;
        if !paths.insert(path.clone()) {
            return Err(rfstore::Error::Other(box_err!(
                "external legacy SST plan has duplicate importer path {}",
                path.display()
            )));
        }
        if importer.exist(&input.importer_meta) {
            return Err(rfstore::Error::Other(box_err!(
                "external legacy SST importer path {} already exists",
                path.display()
            )));
        }
    }
    Ok(())
}

/// Owns transient importer files created by one classic restore execution.
pub(super) struct ImporterFilesCleanup {
    importer: Arc<SstImporter>,
    metas: Vec<SstMeta>,
    #[cfg(test)]
    delete_for_test: Option<Arc<dyn Fn(&SstMeta) -> bool + Send + Sync>>,
    #[cfg(test)]
    observe_drop_for_test: Option<Arc<dyn Fn(bool) + Send + Sync>>,
}

impl ImporterFilesCleanup {
    fn new(importer: Arc<SstImporter>) -> Self {
        Self {
            importer,
            metas: Vec::new(),
            #[cfg(test)]
            delete_for_test: None,
            #[cfg(test)]
            observe_drop_for_test: None,
        }
    }

    #[cfg(test)]
    fn new_for_test<Delete, Observe>(
        importer: Arc<SstImporter>,
        delete: Delete,
        observe_drop: Observe,
    ) -> Self
    where
        Delete: Fn(&SstMeta) -> bool + Send + Sync + 'static,
        Observe: Fn(bool) + Send + Sync + 'static,
    {
        Self {
            importer,
            metas: Vec::new(),
            delete_for_test: Some(Arc::new(delete)),
            observe_drop_for_test: Some(Arc::new(observe_drop)),
        }
    }

    fn track(&mut self, meta: SstMeta) {
        self.metas.push(meta);
    }

    /// Explicitly cleans every tracked importer file and consumes this guard.
    ///
    /// Failed deletes remain tracked until this method returns, so the guard's
    /// drop fallback retries them once before logging any remaining failure.
    pub(super) fn cleanup(mut self) -> rfstore::Result<()> {
        self.cleanup_tracked()
    }

    fn cleanup_tracked(&mut self) -> rfstore::Result<()> {
        let failed_count = self.delete_tracked_once();
        if failed_count == 0 {
            Ok(())
        } else {
            Err(rfstore::Error::Other(box_err!(
                "failed to clean {} classic restore importer files",
                failed_count
            )))
        }
    }

    fn delete_tracked_once(&mut self) -> usize {
        let mut failed_metas = Vec::new();
        for meta in std::mem::take(&mut self.metas) {
            if !self.delete(&meta) {
                failed_metas.push(meta);
            }
        }
        let failed_count = failed_metas.len();
        self.metas = failed_metas;
        failed_count
    }

    fn delete(&self, meta: &SstMeta) -> bool {
        #[cfg(test)]
        if let Some(delete) = &self.delete_for_test {
            return delete(meta);
        }
        self.importer.delete_redacted(meta).is_ok()
    }

    fn record_drop_outcome(&self, residue_free: bool) {
        if residue_free {
            CLASSIC_RESTORE_STAGING_CLEANUP_TOTAL.execution.ok.inc();
        } else {
            CLASSIC_RESTORE_STAGING_CLEANUP_TOTAL.execution.error.inc();
        }
        #[cfg(test)]
        if let Some(observe_drop) = &self.observe_drop_for_test {
            observe_drop(residue_free);
        }
    }
}

impl Drop for ImporterFilesCleanup {
    fn drop(&mut self) {
        // This is the single authoritative observation point for an execution
        // guard. Explicit cleanup may already have made one attempt; Drop then
        // performs the existing fallback retry on only the retained failures.
        // Cancellation and unwind arrive here without an explicit attempt.
        let failed_count = self.delete_tracked_once();
        self.record_drop_outcome(failed_count == 0);
        if failed_count > 0 {
            warn!(
                "failed to clean classic restore importer files";
                "failed_count" => failed_count,
            );
        }
    }
}

/// Returns the operation error in preference to a simultaneous cleanup error.
pub(super) fn finish_with_cleanup<T>(
    operation_result: rfstore::Result<T>,
    cleanup_result: rfstore::Result<()>,
) -> rfstore::Result<T> {
    match (operation_result, cleanup_result) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(error), Ok(())) => Err(error),
        (Ok(_), Err(cleanup_error)) => Err(cleanup_error),
        (Err(error), Err(_cleanup_error)) => {
            warn!(
                "classic restore operation and importer cleanup both failed";
                "operation_error" => "redacted",
                "cleanup_error" => "redacted",
            );
            Err(error)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        panic::{AssertUnwindSafe, catch_unwind},
        sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use kvengine::{WRITE_CF_BOTTOM_LEVEL, table::ChecksumType};

    use super::*;
    use crate::classic_restore::fixture::{
        ExternalLegacySstFixture, read_cse_rows, target_encoded_key,
    };

    fn build_options() -> LegacyIngestFileBuildOptions {
        LegacyIngestFileBuildOptions::new(4 * 1024, 0, 1, ChecksumType::Crc32c, None)
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    #[test]
    fn test_downloads_record_actual_inclusive_ranges() {
        let fixture = ExternalLegacySstFixture::new();
        let (plan, _) = fixture.download_plan();
        let runtime = runtime();

        let downloaded = runtime
            .block_on(download_rewritten_legacy_ssts(
                fixture.importer.clone(),
                &plan,
                Limiter::new(f64::INFINITY),
            ))
            .unwrap();
        let (source, cleanup) = downloaded.into_source_and_cleanup();

        assert_eq!(source.write_ssts.len(), 2);
        assert_eq!(source.default_ssts.len(), 2);
        assert_eq!(
            source.write_ssts[0].get_range().get_start(),
            target_encoded_key(b"c")
        );
        assert_eq!(
            source.write_ssts[0].get_range().get_end(),
            target_encoded_key(b"c2")
        );
        assert_eq!(
            source.write_ssts[1].get_range().get_start(),
            target_encoded_key(b"b")
        );
        assert_eq!(
            source.write_ssts[1].get_range().get_end(),
            target_encoded_key(b"b")
        );
        assert_eq!(
            source.default_ssts[0].get_range().get_start(),
            target_encoded_key(b"c2")
        );
        assert_eq!(
            source.default_ssts[1].get_range().get_start(),
            target_encoded_key(b"b")
        );
        assert!(
            source
                .write_ssts
                .iter()
                .chain(&source.default_ssts)
                .all(|meta| !meta.get_end_key_exclusive())
        );
        assert!(
            source
                .write_ssts
                .iter()
                .chain(&source.default_ssts)
                .all(|meta| fixture.importer.exist(meta))
        );

        // The guard remains the cancellation/unwind cleanup boundary after the
        // rewritten source has been moved to its next consumer.
        drop(cleanup);
        fixture.assert_importer_clean(&plan);
    }

    #[test]
    fn test_downloaded_files_support_one_explicit_cleanup() {
        let fixture = ExternalLegacySstFixture::new();
        let (plan, _) = fixture.download_plan();
        let runtime = runtime();

        let downloaded = runtime
            .block_on(download_rewritten_legacy_ssts(
                fixture.importer.clone(),
                &plan,
                Limiter::new(f64::INFINITY),
            ))
            .unwrap();
        let (source, cleanup) = downloaded.into_source_and_cleanup();
        assert!(
            source
                .write_ssts
                .iter()
                .chain(&source.default_ssts)
                .all(|meta| fixture.importer.exist(meta))
        );

        cleanup.cleanup().unwrap();
        fixture.assert_importer_clean(&plan);
    }

    #[test]
    fn test_pre_cancelled_download_returns_cancelled_without_source_io() {
        let fixture = ExternalLegacySstFixture::new();
        let (plan, _) = fixture.download_plan();
        let cancellation = CancellationToken::new();
        cancellation.cancel();

        let result = runtime().block_on(download_rewritten_legacy_ssts_cancellable(
            fixture.importer.clone(),
            &plan,
            Limiter::new(f64::INFINITY),
            &cancellation,
        ));

        assert!(matches!(
            result,
            Err(DownloadRewrittenLegacySstsError::Cancelled)
        ));
        fixture.assert_importer_clean(&plan);
    }

    #[test]
    fn test_cancellation_between_source_objects_stops_and_cleans() {
        let fixture = ExternalLegacySstFixture::new();
        let (mut plan, _) = fixture.download_plan();
        plan.ssts[1].object_name = "must-not-be-downloaded.sst".to_owned();
        let mut cancellation_checks = 0;

        let result = runtime().block_on(download_rewritten_legacy_ssts_inner(
            fixture.importer.clone(),
            &plan,
            Limiter::new(f64::INFINITY),
            || {
                cancellation_checks += 1;
                // Initial check, first-object pre-check, then its post-check.
                cancellation_checks == 3
            },
        ));

        assert!(matches!(
            result,
            Err(DownloadRewrittenLegacySstsError::Cancelled)
        ));
        assert_eq!(cancellation_checks, 3);
        fixture.assert_importer_clean(&plan);
    }

    #[test]
    fn test_cleanup_metric_uses_successful_drop_retry_as_final_outcome() {
        let fixture = ExternalLegacySstFixture::new();
        let delete_calls = Arc::new(AtomicUsize::new(0));
        let delete_calls_for_hook = delete_calls.clone();
        let drop_outcomes = Arc::new(Mutex::new(Vec::new()));
        let drop_outcomes_for_hook = drop_outcomes.clone();
        let mut cleanup = ImporterFilesCleanup::new_for_test(
            fixture.importer,
            move |_| delete_calls_for_hook.fetch_add(1, Ordering::SeqCst) > 0,
            move |residue_free| {
                drop_outcomes_for_hook.lock().unwrap().push(residue_free);
            },
        );
        cleanup.track(SstMeta::new());

        // Preserve the caller-visible first-attempt error. Drop performs the
        // existing retry and records its successful final residue outcome.
        assert!(cleanup.cleanup().is_err());
        assert_eq!(delete_calls.load(Ordering::SeqCst), 2);
        assert_eq!(*drop_outcomes.lock().unwrap(), vec![true]);
    }

    #[test]
    fn test_cleanup_metric_records_explicit_success_once() {
        let fixture = ExternalLegacySstFixture::new();
        let delete_calls = Arc::new(AtomicUsize::new(0));
        let delete_calls_for_hook = delete_calls.clone();
        let drop_outcomes = Arc::new(Mutex::new(Vec::new()));
        let drop_outcomes_for_hook = drop_outcomes.clone();
        let mut cleanup = ImporterFilesCleanup::new_for_test(
            fixture.importer,
            move |_| {
                delete_calls_for_hook.fetch_add(1, Ordering::SeqCst);
                true
            },
            move |residue_free| {
                drop_outcomes_for_hook.lock().unwrap().push(residue_free);
            },
        );
        cleanup.track(SstMeta::new());

        cleanup.cleanup().unwrap();
        assert_eq!(delete_calls.load(Ordering::SeqCst), 1);
        assert_eq!(*drop_outcomes.lock().unwrap(), vec![true]);
    }

    #[test]
    fn test_cleanup_metric_reports_residue_after_failed_drop_retry() {
        let fixture = ExternalLegacySstFixture::new();
        let delete_calls = Arc::new(AtomicUsize::new(0));
        let delete_calls_for_hook = delete_calls.clone();
        let drop_outcomes = Arc::new(Mutex::new(Vec::new()));
        let drop_outcomes_for_hook = drop_outcomes.clone();
        let mut cleanup = ImporterFilesCleanup::new_for_test(
            fixture.importer,
            move |_| {
                delete_calls_for_hook.fetch_add(1, Ordering::SeqCst);
                false
            },
            move |residue_free| {
                drop_outcomes_for_hook.lock().unwrap().push(residue_free);
            },
        );
        cleanup.track(SstMeta::new());

        assert!(cleanup.cleanup().is_err());
        assert_eq!(delete_calls.load(Ordering::SeqCst), 2);
        assert_eq!(*drop_outcomes.lock().unwrap(), vec![false]);
    }

    #[test]
    fn test_cleanup_metric_records_pure_drop_during_unwind_once() {
        let fixture = ExternalLegacySstFixture::new();
        let delete_calls = Arc::new(AtomicUsize::new(0));
        let delete_calls_for_hook = delete_calls.clone();
        let drop_outcomes = Arc::new(Mutex::new(Vec::new()));
        let drop_outcomes_for_hook = drop_outcomes.clone();

        let unwind = catch_unwind(AssertUnwindSafe(move || {
            let mut cleanup = ImporterFilesCleanup::new_for_test(
                fixture.importer,
                move |_| {
                    delete_calls_for_hook.fetch_add(1, Ordering::SeqCst);
                    true
                },
                move |residue_free| {
                    drop_outcomes_for_hook.lock().unwrap().push(residue_free);
                },
            );
            cleanup.track(SstMeta::new());
            panic!("exercise cleanup guard unwind");
        }));

        assert!(unwind.is_err());
        assert_eq!(delete_calls.load(Ordering::SeqCst), 1);
        assert_eq!(*drop_outcomes.lock().unwrap(), vec![true]);
    }

    #[test]
    fn test_downloads_crops_rewrites_builds_and_cleans_external_legacy_ssts() {
        let fixture = ExternalLegacySstFixture::new();
        let (plan, expected_rows) = fixture.download_plan();
        let runtime = runtime();
        let mut next_file_id = 9000;
        let mut outputs = Vec::new();

        runtime
            .block_on(build_cse_ssts_from_external_legacy(
                fixture.importer.clone(),
                &plan,
                Limiter::new(f64::INFINITY),
                &build_options(),
                || {
                    next_file_id += 1;
                    Ok(next_file_id)
                },
                |_| CseSstKind::Table {
                    level: WRITE_CF_BOTTOM_LEVEL,
                },
                |file| {
                    outputs.push(file);
                    Ok(())
                },
            ))
            .unwrap();

        fixture.assert_importer_clean(&plan);
        assert_eq!(outputs.len(), expected_rows.len());
        assert_eq!(
            outputs.first().unwrap().smallest.as_slice(),
            expected_rows.first().unwrap().key.as_slice()
        );
        assert_eq!(
            outputs.last().unwrap().biggest.as_slice(),
            expected_rows.last().unwrap().key.as_slice()
        );
        assert!(outputs.iter().all(|file| file.meta_offset > 0));
        assert_eq!(read_cse_rows(&outputs), expected_rows);
    }

    #[test]
    fn test_all_downloaded_ssts_empty_is_success() {
        let fixture = ExternalLegacySstFixture::new();
        let plan = fixture.all_empty_plan();
        let runtime = runtime();

        runtime
            .block_on(build_cse_ssts_from_external_legacy(
                fixture.importer.clone(),
                &plan,
                Limiter::new(f64::INFINITY),
                &build_options(),
                || -> kvengine::Result<u64> { panic!("empty input allocated a file ID") },
                |_| -> CseSstKind { panic!("empty input selected an output kind") },
                |_| -> kvengine::Result<()> { panic!("empty input emitted a file") },
            ))
            .unwrap();

        fixture.assert_importer_clean(&plan);
    }

    #[test]
    fn test_builds_and_cleans_encrypted_external_legacy_ssts() {
        let fixture = ExternalLegacySstFixture::new();
        let (plan, expected_rows) = fixture.encrypted_download_plan();
        let runtime = runtime();
        let mut next_file_id = 9200;
        let mut outputs = Vec::new();

        runtime
            .block_on(build_cse_ssts_from_external_legacy(
                fixture.importer.clone(),
                &plan,
                Limiter::new(f64::INFINITY),
                &build_options(),
                || {
                    next_file_id += 1;
                    Ok(next_file_id)
                },
                |_| CseSstKind::Table {
                    level: WRITE_CF_BOTTOM_LEVEL,
                },
                |file| {
                    outputs.push(file);
                    Ok(())
                },
            ))
            .unwrap();

        fixture.assert_importer_clean(&plan);
        assert_eq!(read_cse_rows(&outputs), expected_rows);
    }

    #[test]
    fn test_cleans_files_after_source_decryption_failure() {
        let fixture = ExternalLegacySstFixture::new();
        let (mut plan, _) = fixture.encrypted_download_plan();
        plan.ssts.truncate(1);
        let mut wrong_iv = plan.ssts[0].importer_meta.get_cipher_iv().to_vec();
        wrong_iv[0] ^= 0x01;
        plan.ssts[0].importer_meta.set_cipher_iv(wrong_iv);
        let runtime = runtime();

        let error = runtime
            .block_on(build_cse_ssts_from_external_legacy(
                fixture.importer.clone(),
                &plan,
                Limiter::new(f64::INFINITY),
                &build_options(),
                || -> kvengine::Result<u64> { panic!("decrypt failure reached builder") },
                |_| -> CseSstKind { panic!("decrypt failure reached builder") },
                |_| -> kvengine::Result<()> { panic!("decrypt failure reached builder") },
            ))
            .unwrap_err();

        let message = error.to_string().to_ascii_lowercase();
        assert!(message.contains("corrupt") || message.contains("checksum"));
        fixture.assert_importer_clean(&plan);
    }

    #[test]
    fn test_rejects_default_only_and_cleans_downloaded_files() {
        let fixture = ExternalLegacySstFixture::new();
        let plan = fixture.default_only_plan();
        let runtime = runtime();

        let error = runtime
            .block_on(build_cse_ssts_from_external_legacy(
                fixture.importer.clone(),
                &plan,
                Limiter::new(f64::INFINITY),
                &build_options(),
                || -> kvengine::Result<u64> { panic!("invalid input allocated a file ID") },
                |_| -> CseSstKind { panic!("invalid input selected an output kind") },
                |_| -> kvengine::Result<()> { panic!("invalid input emitted a file") },
            ))
            .unwrap_err();

        assert!(error.to_string().contains("Default SSTs but no Write SSTs"));
        fixture.assert_importer_clean(&plan);
    }

    #[test]
    fn test_cleans_files_after_internal_checksum_failure() {
        let fixture = ExternalLegacySstFixture::new();
        let (mut plan, _) = fixture.download_plan();
        plan.ssts.truncate(2);
        fixture.corrupt_object(&plan.ssts[1].object_name);
        let runtime = runtime();

        let error = runtime
            .block_on(build_cse_ssts_from_external_legacy(
                fixture.importer.clone(),
                &plan,
                Limiter::new(f64::INFINITY),
                &build_options(),
                || -> kvengine::Result<u64> { panic!("download failure reached builder") },
                |_| -> CseSstKind { panic!("download failure reached builder") },
                |_| -> kvengine::Result<()> { panic!("download failure reached builder") },
            ))
            .unwrap_err();

        let message = error.to_string().to_ascii_lowercase();
        assert!(message.contains("corrupt") || message.contains("checksum"));
        fixture.assert_importer_clean(&plan);
    }

    #[test]
    fn test_cleans_files_after_rewrite_failure() {
        let fixture = ExternalLegacySstFixture::new();
        let (mut plan, _) = fixture.download_plan();
        plan.ssts.truncate(1);
        let input = &mut plan.ssts[0];
        input.importer_meta.mut_range().clear_start();
        input.importer_meta.mut_range().clear_end();
        input.importer_meta.set_end_key_exclusive(false);
        input
            .rewrite_rule
            .set_old_key_prefix(b"wrong-prefix".to_vec());
        let runtime = runtime();

        let error = runtime
            .block_on(build_cse_ssts_from_external_legacy(
                fixture.importer.clone(),
                &plan,
                Limiter::new(f64::INFINITY),
                &build_options(),
                || -> kvengine::Result<u64> { panic!("rewrite failure reached builder") },
                |_| -> CseSstKind { panic!("rewrite failure reached builder") },
                |_| -> kvengine::Result<()> { panic!("rewrite failure reached builder") },
            ))
            .unwrap_err();

        assert!(error.to_string().contains("wrong prefix"));
        fixture.assert_importer_clean(&plan);
    }

    #[test]
    fn test_cleans_files_after_converter_failure() {
        let fixture = ExternalLegacySstFixture::new();
        let plan = fixture.missing_default_plan();
        let runtime = runtime();
        let mut allocated = 0;
        let mut emitted = 0;

        let error = runtime
            .block_on(build_cse_ssts_from_external_legacy(
                fixture.importer.clone(),
                &plan,
                Limiter::new(f64::INFINITY),
                &build_options(),
                || {
                    allocated += 1;
                    Ok(9100 + allocated)
                },
                |_| CseSstKind::Table {
                    level: WRITE_CF_BOTTOM_LEVEL,
                },
                |_| {
                    emitted += 1;
                    Ok(())
                },
            ))
            .unwrap_err();

        assert!(error.to_string().contains("default not found for key"));
        assert_eq!(allocated, 1);
        assert_eq!(emitted, 1);
        fixture.assert_importer_clean(&plan);
    }

    #[test]
    fn test_rejects_invalid_cf_and_duplicate_importer_path_before_download() {
        let fixture = ExternalLegacySstFixture::new();
        let (mut invalid_cf_plan, _) = fixture.download_plan();
        invalid_cf_plan.ssts[0]
            .importer_meta
            .set_cf_name("lock".to_owned());
        let runtime = runtime();

        let error = runtime
            .block_on(build_cse_ssts_from_external_legacy(
                fixture.importer.clone(),
                &invalid_cf_plan,
                Limiter::new(f64::INFINITY),
                &build_options(),
                || -> kvengine::Result<u64> { panic!("invalid plan reached builder") },
                |_| -> CseSstKind { panic!("invalid plan reached builder") },
                |_| -> kvengine::Result<()> { panic!("invalid plan reached builder") },
            ))
            .unwrap_err();
        assert!(error.to_string().contains("unsupported CF"));
        fixture.assert_importer_clean(&invalid_cf_plan);

        let (mut duplicate_plan, _) = fixture.download_plan();
        duplicate_plan.ssts[1].importer_meta = duplicate_plan.ssts[0].importer_meta.clone();
        let error = runtime
            .block_on(build_cse_ssts_from_external_legacy(
                fixture.importer.clone(),
                &duplicate_plan,
                Limiter::new(f64::INFINITY),
                &build_options(),
                || -> kvengine::Result<u64> { panic!("invalid plan reached builder") },
                |_| -> CseSstKind { panic!("invalid plan reached builder") },
                |_| -> kvengine::Result<()> { panic!("invalid plan reached builder") },
            ))
            .unwrap_err();
        assert!(error.to_string().contains("duplicate importer path"));
        fixture.assert_importer_clean(&duplicate_plan);
    }

    #[test]
    fn test_rejects_existing_importer_file_without_deleting_it() {
        let fixture = ExternalLegacySstFixture::new();
        let (mut plan, _) = fixture.download_plan();
        plan.ssts.truncate(1);
        let existing_path = fixture.importer.get_path(&plan.ssts[0].importer_meta);
        fs::write(&existing_path, b"owned by another invocation").unwrap();
        let runtime = runtime();

        let error = runtime
            .block_on(build_cse_ssts_from_external_legacy(
                fixture.importer.clone(),
                &plan,
                Limiter::new(f64::INFINITY),
                &build_options(),
                || -> kvengine::Result<u64> { panic!("invalid plan reached builder") },
                |_| -> CseSstKind { panic!("invalid plan reached builder") },
                |_| -> kvengine::Result<()> { panic!("invalid plan reached builder") },
            ))
            .unwrap_err();

        assert!(error.to_string().contains("already exists"));
        assert_eq!(
            fs::read(existing_path).unwrap(),
            b"owned by another invocation"
        );
    }
}
