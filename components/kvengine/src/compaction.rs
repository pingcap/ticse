// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    cmp::Ordering as CmpOrdering,
    collections::{HashMap, HashSet, hash_map::Entry},
    mem,
    ops::Deref,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant as StdInstant},
};

use api_version::ApiV2;
use bstr::ByteSlice;
use bytes::{Buf, Bytes, BytesMut};
use cloud_encryption::{
    EncryptionKey, EncryptionKeyManager, MasterKey, ToEncryptionState,
    current_data_key_from_encryption_meta_bytes,
};
use fail::fail_point;
use file_system::IoType;
use futures::future::try_join_all;
use http::StatusCode;
use itertools::{Either, Itertools};
use kvenginepb::{
    self as pb, ColumnarCreate,
    fts::{FtsFieldLayout, FtsTrackedIndexMeta, TableIndexId},
};
use pb::{BlobCreate, TableCreate, VectorIndexFile};
use protobuf::{Message, ProtobufEnum};
use security::{HttpClientOptions, SecurityManager};
use slog_global::{error, warn};
use table::{
    SchemaOutOfDateInfo,
    columnar::{ColumnarFile, ColumnarTableReader},
    schema_file::Schema,
};
use tidb_query_common::util::convert_to_prefix_next;
use tidb_query_datatype::{
    VECTOR_INDEX_SPEC_KEY_DISTANCE_METRIC,
    codec::table::{
        ID_LEN, TABLE_PREFIX_LEN, decode_common_handle, decode_table_id, encode_row_key,
        encode_row_key_prefix,
    },
};
use tikv_util::{
    HandyRwLock, backoff::ExponentialBackoff, box_err, sys::thread::ThreadBuildWrapper,
    time::Instant,
};
use tokio::sync::mpsc;
use txn_types::{ClusterGcStates, TimeStamp};

pub use crate::compactor::{RemoteCompactor, RemoteCompactors};
use crate::{
    EXTRA_CF,
    Error::{
        CompactionNotRetryable, FallbackLocalCompactorDisabled, IncompatibleRemoteCompactor,
        RemoteCompaction, RemoteCompactorIsBusy, RemoteCompactorRemoved,
        RemoteCompactorUnavailable, RemoteCompactorUnreachable, TableError,
    },
    Iterator, LOCK_CF, WRITE_CF,
    compaction::prefetch::StreamedInputs,
    compactor::{LOCAL_FALLBACK_AFTER, UNREACHABLE_LIMIT},
    dfs,
    dfs::FileType,
    engine::{GcStatesCache, WatchedGcState},
    metrics::{
        CompactionMetrics, ENGINE_COLUMNAR_SYNC_BYTES_BY_KEYSPACE_TOTAL,
        ENGINE_COLUMNAR_SYNC_BYTES_TOTAL, ENGINE_COMPACTION_PROCESS_BYTES_TOTAL,
        ENGINE_COMPACTION_PROCESS_ROWS_TOTAL, ENGINE_COMPACTION_RESULT_COUNTER,
        ENGINE_COMPACTION_TASK_HANDLED_BYTES_THROUGHPUT,
        ENGINE_COMPACTION_TASK_HANDLED_ROWS_THROUGHPUT, ENGINE_COMPACTION_TRIGGER_COUNTER,
    },
    shard::DeletePrefixes,
    table::{
        self, BoundedDataSet, ChecksumType, DataBound, InnerKey, OwnedInnerKey, SnapVersion,
        blobtable::{
            BlobTables,
            blobtable::BlobTable,
            builder::{BlobTableBuildOptions, BlobTableBuilder},
            validate_blob_id_map,
        },
        columnar::{
            Block, ColumnarCompactReader, ColumnarConcatReader, ColumnarFileBuilder,
            ColumnarFilterReader, ColumnarMergeReader, ColumnarMetaCache, ColumnarReader,
            ColumnarTableBuildOptions, ColumnarTableBuilder, ColumnarTruncateTsReader,
            GLOBAL_COMMON_HANDLE_END, RowToColumnarReader, decode_int_handle_range,
            is_virtual_generated_column,
        },
        file::{File, InMemFile, LocalFile},
        fts::{
            ColumnarToFtsL0Opts, DedicatedFile, DedicatedFileBuilderOptions, EDedicatedFile,
            FtsBuildOptions, FtsCache, FtsLevels, InplaceResult, InplaceSpec,
            KeyRange as FtsKeyRange, PackedFile, PackedFileBuilderOptions, PackedFileMergeOpt,
            columnar_to_fts_l0, merge_fts_l0_l1, merge_fts_l2_files, new_legacy_tracked_index_meta,
            rewrite_dedicated_file, rewrite_packed_file, tracked_index_layout_from_tracked_meta,
            tracked_index_meta_from_index_def,
        },
        get_local_dir,
        schema_file::SchemaFile,
        sstable::{self, BlockCache, L0Builder, SsTable, builder::TableBuilderOptions},
        vector_index::{VectorIndexBuildOptions, VectorIndexBuilder},
    },
    table_id::{get_table_id_from_data_bound, is_bound_overlap_with_table_ids},
    util::{
        append_fts_update, new_blob_create_pb, new_columnar_create_pb, new_table_create_pb,
        new_vector_index_file_pb, patch_remove_to_fts_update,
    },
    *,
};

pub mod prefetch;

const MAJOR_COMPACTION_MIN_REQUEST_VERSION: u32 = 3;

// Do not skip L1 tables if there are too many small L1 tables.
const MAX_SKIP_L1_TABLES: usize = 16;

/// Returns whether `tbl` is smaller than half of `max_table_size`. Blob bytes
/// referenced by the table count, as output SSTs rotate by that logical size.
fn is_small_table(tbl: &sstable::SsTable, max_table_size: usize) -> bool {
    tbl.size() + tbl.total_blob_size() < max_table_size as u64 / 2
}

const MAX_DELTA_VECTOR_SIZE_PERCENT: usize = 10; // 10% of the max_file_size

fn fulltext_index_from_schema(
    schema_file: &SchemaFile,
    table_id: i64,
    index_id: i64,
) -> Option<&pb::fts::FullTextIndexDef> {
    schema_file.get_table(table_id).and_then(|schema| {
        schema
            .fulltext_indexes
            .iter()
            .find(|index_def| index_def.get_index_id() == index_id)
    })
}

fn tracked_meta_from_schema_for_new_index(
    schema_file: &SchemaFile,
    table_id: i64,
    index_id: i64,
) -> Option<pb::fts::FtsTrackedIndexMeta> {
    fulltext_index_from_schema(schema_file, table_id, index_id).map(|index_def| {
        let field_layout = match index_def.get_initial_field_layout() {
            FtsFieldLayout::FtsFieldLayoutUnspecified
            | FtsFieldLayout::FtsFieldLayoutLegacyBody => FtsFieldLayout::FtsFieldLayoutLegacyBody,
            FtsFieldLayout::FtsFieldLayoutIndexFieldOrdinalString => {
                FtsFieldLayout::FtsFieldLayoutIndexFieldOrdinalString
            }
        };
        tracked_index_meta_from_index_def(table_id, index_def, field_layout)
    })
}

fn legacy_tracked_meta_from_schema(
    schema_file: &SchemaFile,
    table_id: i64,
    index_id: i64,
) -> pb::fts::FtsTrackedIndexMeta {
    fulltext_index_from_schema(schema_file, table_id, index_id)
        .map(|index_def| {
            tracked_index_meta_from_index_def(
                table_id,
                index_def,
                FtsFieldLayout::FtsFieldLayoutLegacyBody,
            )
        })
        .unwrap_or_else(|| new_legacy_tracked_index_meta(table_id, index_id))
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct TrackedFtsIndexMetaUpdate {
    table_id: i64,
    index_id: i64,
    #[serde(default, with = "tracked_index_fields_pb_serde")]
    index_fields_pb: Vec<pb::fts::FullTextIndexFieldDef>,
    field_layout: i32,
}

impl From<FtsTrackedIndexMeta> for TrackedFtsIndexMetaUpdate {
    fn from(meta: FtsTrackedIndexMeta) -> Self {
        Self {
            table_id: meta.get_table_id(),
            index_id: meta.get_index_id(),
            index_fields_pb: meta.get_index_fields().to_vec(),
            field_layout: meta.get_field_layout().value(),
        }
    }
}

impl From<&FtsTrackedIndexMeta> for TrackedFtsIndexMetaUpdate {
    fn from(meta: &FtsTrackedIndexMeta) -> Self {
        Self {
            table_id: meta.get_table_id(),
            index_id: meta.get_index_id(),
            index_fields_pb: meta.get_index_fields().to_vec(),
            field_layout: meta.get_field_layout().value(),
        }
    }
}

impl TrackedFtsIndexMetaUpdate {
    fn to_pb(&self) -> Result<FtsTrackedIndexMeta> {
        let field_layout = match self.field_layout {
            2 => FtsFieldLayout::FtsFieldLayoutIndexFieldOrdinalString,
            other => {
                FtsFieldLayout::from_i32(other).unwrap_or(FtsFieldLayout::FtsFieldLayoutUnspecified)
            }
        };
        let index_fields = self.index_fields_pb.clone();
        if index_fields.is_empty()
            && field_layout == FtsFieldLayout::FtsFieldLayoutIndexFieldOrdinalString
        {
            return Err(Error::Other(
                format!(
                    "missing tracked index fields for ({}, {})",
                    self.table_id, self.index_id
                )
                .into(),
            ));
        }
        Ok(crate::table::fts::new_tracked_index_meta(
            self.table_id,
            self.index_id,
            index_fields,
            field_layout,
        ))
    }
}

mod tracked_index_fields_pb_serde {
    use kvenginepb as pb;
    use protobuf::Message;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S>(
        index_fields: &[pb::fts::FullTextIndexFieldDef],
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let index_fields_pb = index_fields
            .iter()
            .map(|field| field.write_to_bytes().map_err(serde::ser::Error::custom))
            .collect::<Result<Vec<_>, _>>()?;
        index_fields_pb.serialize(serializer)
    }

    pub fn deserialize<'de, D>(
        deserializer: D,
    ) -> Result<Vec<pb::fts::FullTextIndexFieldDef>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let index_fields_pb = Vec::<Vec<u8>>::deserialize(deserializer)?;
        index_fields_pb
            .into_iter()
            .map(|field_pb| {
                protobuf::parse_from_bytes::<pb::fts::FullTextIndexFieldDef>(&field_pb)
                    .map_err(serde::de::Error::custom)
            })
            .collect()
    }
}

fn tracked_index_meta_update_from_request_or_legacy_schema(
    schema_file: &SchemaFile,
    updates: &HashMap<(i64, i64), &TrackedFtsIndexMetaUpdate>,
    table_id: i64,
    index_id: i64,
) -> Result<FtsTrackedIndexMeta> {
    Ok(updates
        .get(&(table_id, index_id))
        .map(|meta| meta.to_pb())
        .transpose()?
        .unwrap_or_else(|| legacy_tracked_meta_from_schema(schema_file, table_id, index_id)))
}

fn tracked_index_layouts_from_request_or_legacy_schema(
    schema_file: &SchemaFile,
    index_pairs: &[(i64, i64)],
    tracked_index_metas: &[TrackedFtsIndexMetaUpdate],
) -> Result<HashMap<(i64, i64), crate::table::fts::TrackedIndexLayout>> {
    let tracked_index_metas = tracked_index_metas
        .iter()
        .map(|meta| ((meta.table_id, meta.index_id), meta))
        .collect::<HashMap<_, _>>();
    index_pairs
        .iter()
        .map(|&(table_id, index_id)| {
            let pb_meta = tracked_index_meta_update_from_request_or_legacy_schema(
                schema_file,
                &tracked_index_metas,
                table_id,
                index_id,
            )?;
            let schema = schema_file.get_table(table_id).ok_or_else(|| {
                Error::Other(
                    format!(
                        "missing schema for tracked FTS index ({}, {})",
                        table_id, index_id
                    )
                    .into(),
                )
            })?;
            tracked_index_layout_from_tracked_meta(&pb_meta, &schema.columns)
                .map(|layout| ((table_id, index_id), layout))
                .map_err(|e| Error::Other(e.to_string().into()))
        })
        .collect()
}

/// Bounds everything before the request is sent, including name resolution.
/// The response has no limit, because a worker replies after the whole
/// compaction, which can take minutes.
const REMOTE_COMPACTOR_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Ends a request whose worker host vanished while it waits for the response.
const REMOTE_COMPACTOR_TCP_KEEPALIVE: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub struct CompactionClient {
    dfs: Arc<dyn dfs::Dfs>,
    id_allocator: Arc<dyn IdAllocator>,
    remote_compactors: Arc<Mutex<RemoteCompactors>>,
    client: Option<security::HttpClient>,
    compression_lvl: i32,
    pub(crate) checksum_type: ChecksumType,
    allow_fallback_local: bool,
    master_key: MasterKey,
    encryption_key_manager: Arc<EncryptionKeyManager>,
    local_dirs: Vec<PathBuf>,
    // Whether the compaction client is used during restore (trim over bound & truncate ts).
    for_restore: bool,
    columnar_meta_cache: ColumnarMetaCache,
}

/// Placement chosen at admission for a background compaction.
#[derive(Clone, Copy)]
enum CompactionDestination {
    /// Legacy calls can execute locally when no worker is available at
    /// dispatch.
    LegacyRemote,
    /// Runs compaction in the current process.
    Local,
    /// When local-first compaction is enabled, sends overflow to a remote
    /// compactor.
    Remote,
}

tokio::task_local! {
    // The runner chooses placement once for each attempt.
    static BACKGROUND_COMPACTION: CompactionDestination;
}

impl CompactionClient {
    pub(crate) fn new(
        dfs: Arc<dyn dfs::Dfs>,
        remote_url: String,
        compression_lvl: i32,
        checksum_type: ChecksumType,
        allow_fallback_local: bool,
        id_allocator: Arc<dyn IdAllocator>,
        master_key: MasterKey,
        encryption_key_manager: Arc<EncryptionKeyManager>,
        security_mgr: Arc<SecurityManager>,
        local_dirs: Vec<PathBuf>,
        for_restore: bool,
        columnar_meta_cache: ColumnarMetaCache,
    ) -> Self {
        let remote_compactors = RemoteCompactors::new(remote_url);
        let client = security_mgr
            .http_client_with_options(
                HttpClientOptions::default()
                    .pool_max_idle_per_host(0)
                    .connect_timeout(REMOTE_COMPACTOR_CONNECT_TIMEOUT)
                    .tcp_keepalive(REMOTE_COMPACTOR_TCP_KEEPALIVE),
            )
            .unwrap();
        Self {
            dfs,
            remote_compactors: Arc::new(Mutex::new(remote_compactors)),
            client: Some(client),
            compression_lvl,
            checksum_type,
            allow_fallback_local,
            id_allocator,
            master_key,
            encryption_key_manager,
            local_dirs,
            for_restore,
            columnar_meta_cache,
        }
    }

    pub fn add_remote_compactor(&self, remote_url: String) -> bool {
        self.remote_compactors.lock().unwrap().register(remote_url)
    }

    pub(crate) fn set_configured_compactor(&self, url: String) -> bool {
        self.remote_compactors.lock().unwrap().set_configured(url)
    }

    /// Removes the worker's registration without changing the configured URL.
    pub fn remove_registered_compactor(&self, url: &str) -> bool {
        self.remote_compactors.lock().unwrap().deregister(url)
    }

    pub fn get_remote_compactors(&self) -> Vec<String> {
        self.remote_compactors.lock().unwrap().urls()
    }

    pub fn get_remote_compactor(&self) -> RemoteCompactor {
        self.select_remote_compactor(None).unwrap_or_default()
    }

    fn select_remote_compactor(
        &self,
        preferred: Option<&RemoteCompactor>,
    ) -> Option<RemoteCompactor> {
        self.remote_compactors.lock().unwrap().select(preferred)
    }

    fn select_other_remote_compactor(&self, url: &str) -> Option<RemoteCompactor> {
        self.remote_compactors.lock().unwrap().select_other(url)
    }

    fn record_remote_contact(&self, url: &str) {
        self.remote_compactors.lock().unwrap().record_contact(url)
    }

    fn record_remote_unreachable(&self, url: &str, started: tokio::time::Instant) {
        self.remote_compactors
            .lock()
            .unwrap()
            .record_unreachable(url, started)
    }

    fn all_remote_unreachable_for(&self, duration: Duration) -> bool {
        self.remote_compactors
            .lock()
            .unwrap()
            .all_unreachable_for(duration)
    }

    /// Completes once neither the configured URL nor a registration provides
    /// `url`.
    async fn wait_compactor_removed(&self, url: &str) {
        // Subscribe before the check so that a removal in between still wakes the wait.
        let mut removals = self.remote_compactors.lock().unwrap().subscribe_removals();
        while self.remote_compactors.lock().unwrap().is_eligible(url) {
            removals
                .changed()
                .await
                .expect("self keeps the sender alive");
        }
    }

    fn has_remote_compactor(&self) -> bool {
        self.remote_compactors
            .lock()
            .unwrap()
            .has_eligible_compactor()
    }

    pub(crate) async fn compact(&self, req: CompactionRequest) -> Result<pb::ChangeSet> {
        #[cfg(debug_assertions)]
        req.debug_assert_input_files_match_inputs();
        let encryption_key = if !req.exported_encryption_meta.is_empty() {
            Some(
                current_data_key_from_encryption_meta_bytes(
                    self.encryption_key_manager.clone(),
                    &req.exported_encryption_meta,
                    Some(req.keyspace_id()),
                )
                .map_err(|e| -> Error { box_err!("invalid exported encryption meta: {}", e) })?,
            )
        } else if !req.exported_encryption_key.is_empty() {
            Some(
                self.master_key
                    .decrypt_encryption_key(&req.exported_encryption_key)
                    .unwrap(),
            )
        } else {
            None
        };
        let ctx = CompactionCtx {
            req: Arc::new(req),
            dfs: self.dfs.clone(),
            compression_lvl: self.compression_lvl,
            checksum_type: self.checksum_type,
            id_allocator: self.id_allocator.clone(),
            encryption_key,
            local_dirs: self.local_dirs.clone(),
            for_restore: self.for_restore,
            columnar_meta_cache: self.columnar_meta_cache.clone(),
            // The server-side local-compact fallback never reads its inputs by segment.
            streamed_inputs: None,
            // Uploads happen on this path too, and it is the most
            // OOM-sensitive one, so a 0 that serialized them would be worse
            // here than anywhere else.
            max_inflight_upload_size: DEFAULT_MAX_INFLIGHT_UPLOAD_SIZE,
        };
        let req = &ctx.req;
        let destination = if self.for_restore {
            CompactionDestination::Local
        } else {
            BACKGROUND_COMPACTION
                .try_with(|destination| *destination)
                .unwrap_or(CompactionDestination::LegacyRemote)
        };
        let mut remote_compactor = match destination {
            CompactionDestination::Local => return local_compact(&ctx).await,
            CompactionDestination::LegacyRemote | CompactionDestination::Remote => {
                self.get_remote_compactor()
            }
        };
        if remote_compactor.remote_url.is_empty() {
            if matches!(destination, CompactionDestination::Remote) {
                return Err(RemoteCompactorUnavailable);
            }
            local_compact(&ctx).await
        } else {
            let tag = ShardTag::from_comp_req(req.as_ref());
            let mut bo =
                ExponentialBackoff::new(Duration::from_secs(1), Duration::from_secs(10), 5);
            // Giving up without a local fallback drops the job until the next flush or
            // periodic check. An unreachable worker may come back, so time limits these
            // retries instead of `bo`. The time starts once per job, whatever other errors
            // it meets in between.
            let mut unreachable_bo = ExponentialBackoff::new(
                Duration::from_secs(1),
                Duration::from_secs(10),
                usize::MAX,
            );
            let mut unreachable_since = None;
            // Failures since the job last left an unreachable worker.
            let mut failures = 0_usize;
            loop {
                let started = tokio::time::Instant::now();
                match self.remote_compact(req, &remote_compactor.remote_url).await {
                    result @ Ok(_) => break result,
                    Err(e @ IncompatibleRemoteCompactor { .. }) => {
                        if self.allow_fallback_local {
                            warn!("{} fall back to local compact: {:?}", tag, e);
                            break local_compact(&ctx).await;
                        } else {
                            warn!("{} remote compactor is incompatible: {:?}", tag, e);
                            break Err(FallbackLocalCompactorDisabled);
                        }
                    }
                    Err(e @ RemoteCompactorRemoved(_)) => {
                        warn!("{} remote compaction not sent: {:?}", tag, e);
                        if let Some(next) = self.select_remote_compactor(None) {
                            remote_compactor = next;
                            continue;
                        }
                    }
                    Err(e) => {
                        if matches!(e, TableError(table::Error::SchemaOutOfDate(_))) {
                            error!(
                                "{} remote compaction failed without retry: {:?}", tag, e;
                                "req" => ?req,
                                "remote_compactor" => &remote_compactor.remote_url,
                            );
                            // No need retry in SchemaOutOfDate error, wait a new schema file
                            // install to shard.
                            break Err(e);
                        }
                        let retry = bo.current_attempts() + unreachable_bo.current_attempts();
                        if matches!(e, RemoteCompactorIsBusy(_)) {
                            warn!(
                                "{} remote compactor is busy: {:?}", tag, e;
                                "retry" => retry,
                                "remote_compactor" => &remote_compactor.remote_url,
                            );
                        } else {
                            error!(
                                "{} remote compaction failed: {:?}", tag, e;
                                "req" => ?req,
                                "retry" => retry,
                                "remote_compactor" => &remote_compactor.remote_url,
                            );
                        }

                        let unreachable = matches!(e, RemoteCompactorUnreachable(_));
                        if unreachable {
                            failures = 0;
                            self.record_remote_unreachable(&remote_compactor.remote_url, started);
                        } else {
                            failures += 1;
                        }
                        let give_up = unreachable
                            && if self.allow_fallback_local {
                                self.all_remote_unreachable_for(LOCAL_FALLBACK_AFTER)
                            } else {
                                unreachable_since.get_or_insert(started).elapsed()
                                    >= UNREACHABLE_LIMIT
                            };
                        let delay = if give_up {
                            None
                        } else if unreachable && !self.allow_fallback_local {
                            unreachable_bo.next_delay().ok()
                        } else {
                            bo.next_delay().ok()
                        };
                        if let Some(delay) = delay {
                            let preferred = if unreachable || matches!(e, RemoteCompactorIsBusy(_))
                            {
                                None
                            } else if !remote_compactor.permanent && failures.is_multiple_of(3) {
                                self.remote_compactors
                                    .lock()
                                    .unwrap()
                                    .evict(&remote_compactor.remote_url, started);
                                None
                            } else {
                                Some(&remote_compactor)
                            };
                            tokio::time::sleep(delay).await;
                            let next = if unreachable {
                                self.select_other_remote_compactor(&remote_compactor.remote_url)
                            } else {
                                self.select_remote_compactor(preferred)
                            };
                            if let Some(next) = next {
                                remote_compactor = next;
                                continue;
                            }
                        }
                    }
                }
                if self.allow_fallback_local {
                    break local_compact(&ctx).await;
                }
                warn!("{} no remote compactor available", tag);
                break Err(FallbackLocalCompactorDisabled);
            }
        }
    }

    async fn remote_compact(
        &self,
        comp_req: &CompactionRequest,
        remote_url: &str,
    ) -> Result<pb::ChangeSet> {
        let body_str = serde_json::to_string(&comp_req).unwrap();
        let req = hyper::Request::builder()
            .method(hyper::Method::POST)
            .uri(remote_url)
            .header("content-type", "application/json")
            .body(hyper::Body::from(body_str))?;
        let tag = ShardTag::from_comp_req(comp_req);
        debug!("{} send request to remote compactor", tag);
        let start_time = Instant::now_coarse();
        let cancelled = async {
            let removed = self.wait_compactor_removed(remote_url);
            match tokio::time::timeout(REMOTE_COMPACTOR_CONNECT_TIMEOUT, removed).await {
                Ok(()) => RemoteCompactorRemoved(remote_url.to_owned()),
                Err(_) => {
                    RemoteCompactorUnreachable(format!("connecting to {remote_url} timed out"))
                }
            }
        };
        let response = self
            .client
            .as_ref()
            .unwrap()
            .request_unless_cancelled(req, cancelled, || self.record_remote_contact(remote_url))
            .await??;
        let status = response.status();
        info!("{} got response from remote compactor", tag;
            "status" => ?status, "takes" => ?start_time.saturating_elapsed(), "url" => ?remote_url);
        let body = hyper::body::to_bytes(response.into_body()).await?;
        if !status.is_success() {
            let err_msg = String::from_utf8_lossy(body.chunk()).to_string();
            return Err(decode_remote_compaction_error(status, err_msg, remote_url));
        }
        let mut cs = pb::ChangeSet::new();
        if let Err(err) = cs.merge_from_bytes(&body) {
            return Err(RemoteCompaction(err.to_string()));
        }
        Ok(cs)
    }
}

/// `CURRENT_COMPACTOR_VERSION` is used for version compatibility checking of
/// remote compactor. Increase it when older compactors must reject new
/// requests.
pub const CURRENT_COMPACTOR_VERSION: u32 = 3;

pub const INCOMPATIBLE_COMPACTOR_ERROR_CODE: StatusCode = StatusCode::NOT_IMPLEMENTED;
pub const SCHEMA_OUT_OF_DATE_ERROR_CODE: StatusCode = StatusCode::CONFLICT;

fn decode_remote_compaction_error(
    status: StatusCode,
    err_msg: String,
    remote_url: &str,
) -> crate::Error {
    if status == INCOMPATIBLE_COMPACTOR_ERROR_CODE {
        IncompatibleRemoteCompactor {
            url: remote_url.to_string(),
            msg: err_msg,
        }
    } else if status == StatusCode::SERVICE_UNAVAILABLE {
        RemoteCompactorIsBusy(err_msg)
    } else if status == SCHEMA_OUT_OF_DATE_ERROR_CODE {
        let info = match serde_json::from_str::<SchemaOutOfDateInfo>(&err_msg) {
            Ok(info) => info,
            Err(_) => SchemaOutOfDateInfo {
                schema_ver: 0,
                table_id: 0,
                column_id: 0,
                detail: err_msg,
            },
        };
        TableError(table::Error::SchemaOutOfDate(info))
    } else {
        RemoteCompaction(err_msg)
    }
}

/// Decodes `input_files` one entry at a time. An entry this binary cannot
/// decode, such as one with a `FileType` added later, only steers reads, so it
/// drops out and its file reads whole instead of failing the whole request.
fn deserialize_input_files<'de, D>(
    deserializer: D,
) -> std::result::Result<HashMap<u64, FileMeta>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let entries: HashMap<u64, serde_json::Value> = serde::Deserialize::deserialize(deserializer)?;
    let mut input_files = HashMap::with_capacity(entries.len());
    for (id, value) in entries {
        match serde_json::from_value(value) {
            Ok(file_meta) => {
                input_files.insert(id, file_meta);
            }
            Err(err) => warn!("cannot decode input file meta, reading the file whole";
                "id" => id, "err" => %err),
        }
    }
    Ok(input_files)
}

#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct CompactionRequest {
    pub engine_id: u64,
    pub shard_id: u64,
    pub shard_ver: u64,

    #[serde(rename = "start")]
    pub outer_start: Vec<u8>,
    #[serde(rename = "end")]
    pub outer_end: Vec<u8>,
    pub inner_key_off: usize,

    pub file_ids: Vec<u64>,

    pub compaction_tp: CompactionType,
    /// Required version of remote compactor.
    /// Must be set to `CURRENT_COMPACTOR_VERSION`.
    pub compactor_version: u32,

    #[serde(rename = "safe-ts", alias = "gc-safe-point")]
    pub gc_safe_point: u64,
    pub exported_encryption_key: Vec<u8>,
    pub exported_encryption_meta: Vec<u8>,

    /// The size in bytes of input tables used as source of compaction.
    pub input_size: u64,

    /// Per-input-file metadata the worker uses to route each id between a
    /// streamed `PrefetchedFile` and a whole-file `InMemFile`. Empty from a
    /// server that does not send it, which degrades to whole-file reads.
    #[serde(deserialize_with = "deserialize_input_files")]
    pub input_files: HashMap<u64, FileMeta>,
    /// The threshold of the `blob_eligible_inline_size` property recorded in
    /// output WRITE_CF SSTs. `None` from older requesters leaves the property
    /// out, and readers fall back to estimating it.
    pub min_blob_size: Option<u32>,
    /// SST blob reference IDs mapped to physical input blob files.
    pub blob_id_map: HashMap<u64, u64>,
}

impl std::fmt::Debug for CompactionRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompactionRequest")
            .field("engine_id", &self.engine_id)
            .field("shard_id", &self.shard_id)
            .field("shard_ver", &self.shard_ver)
            .field("outer_start", &log_wrappers::Value::key(&self.outer_start))
            .field("outer_end", &log_wrappers::Value::key(&self.outer_end))
            .field("inner_key_off", &self.inner_key_off)
            .field("file_ids", &self.file_ids)
            .field("compaction_tp", &self.compaction_tp)
            .field("compactor_version", &self.compactor_version)
            .field("gc_safe_point", &self.gc_safe_point)
            .field(
                "exported_encryption_key",
                &hex::encode(&self.exported_encryption_key),
            )
            .field(
                "exported_encryption_meta",
                &hex::encode(&self.exported_encryption_meta),
            )
            .field("input_size", &self.input_size)
            // Length only: `execute_remote_compaction` logs the whole request on
            // an incompatible-version warning, and one `FileMeta` per input file
            // would add ~200 bytes each to that line.
            .field("input_files", &self.input_files.len())
            .field("min_blob_size", &self.min_blob_size)
            .finish()
    }
}

impl CompactionRequest {
    pub fn inner_start(&self) -> InnerKey<'_> {
        InnerKey::from_outer_key(&self.outer_start)
    }

    pub fn inner_end(&self) -> InnerKey<'_> {
        InnerKey::from_outer_end_key(&self.outer_end)
    }

    pub fn get_tag(&self) -> String {
        format!("[{}:{}:{}]", self.engine_id, self.shard_id, self.shard_ver)
    }

    pub fn prepend_keyspace_id(&self) -> Option<u32> {
        if self.inner_key_off > 0 {
            return None;
        }
        ApiV2::get_u32_keyspace_id_by_key(&self.outer_start)
    }

    pub fn keyspace_id(&self) -> u32 {
        ApiV2::get_u32_keyspace_id_by_key(&self.outer_start).unwrap_or_default()
    }

    /// Check every SST the row compactor will actually read, including L0.
    fn has_shard_local_row_inputs(&self, bound: DataBound<'_>) -> bool {
        let (first_level, other_levels) = match &self.compaction_tp {
            CompactionType::L0(c) => (&c.l0_tables, c.multi_cf_l1_tables.as_slice()),
            CompactionType::L1Plus(c) => (&c.upper_level, std::slice::from_ref(&c.lower_level)),
            _ => return false,
        };
        let mut ids = first_level
            .iter()
            .chain(other_levels.iter().flatten())
            .peekable();
        ids.peek().is_some()
            && ids.all(|id| {
                self.input_files
                    .get(id)
                    .is_some_and(|file| bound.contains_bound(file.data_bound()))
            })
    }

    /// Every input id the compactor may read by segment must carry a
    /// `FileMeta` with the table's real level. A request-building site that
    /// gets either wrong costs no error of its own — the file is silently read
    /// whole — so this runs under every debug build that compacts.
    #[cfg(debug_assertions)]
    fn debug_assert_input_files_match_inputs(&self) {
        // `None` for blob tables, which sit in no level.
        let mut expected: Vec<(u64, Option<u8>)> = vec![];
        let mut expect = |ids: &[u64], level: Option<u8>| {
            expected.extend(ids.iter().map(|id| (*id, level)));
        };
        match &self.compaction_tp {
            CompactionType::L0(c) => {
                expect(&c.l0_tables, Some(0));
                for ids in &c.multi_cf_l1_tables {
                    expect(ids, Some(1));
                }
            }
            CompactionType::L1Plus(c) => {
                // The output goes to `c.level + 1`, which is also where the
                // bottommost in-place rewrite puts its inputs.
                expect(&c.upper_level, Some(c.level as u8));
                expect(&c.lower_level, Some(c.level as u8 + 1));
            }
            CompactionType::Major(c) => {
                expect(&c.l0_tables, Some(0));
                expect(&c.blob_tables, None);
                for (level, ids) in c.ln_tables.values().flatten() {
                    expect(ids, Some(*level as u8));
                }
            }
            _ => return,
        }
        let missing: Vec<u64> = expected
            .iter()
            .filter(|(id, _)| !self.input_files.contains_key(id))
            .map(|(id, _)| *id)
            .collect();
        debug_assert!(
            missing.is_empty(),
            "{} compaction inputs have no FileMeta: {:?}. A request-building site is \
             missing its input_files entry.",
            self.get_tag(),
            missing
        );
        let mislabeled: Vec<(u64, u8, u8)> = expected
            .iter()
            .filter_map(|(id, level)| Some((*id, (*level)?, self.input_files.get(id)?.level)))
            .filter(|(_, want, got)| want != got)
            .collect();
        debug_assert!(
            mislabeled.is_empty(),
            "{} compaction inputs carry the wrong level (id, want, got): {:?}",
            self.get_tag(),
            mislabeled
        );
    }

    /// The inputs this compaction can read by segment, in the groups the merge
    /// reads them in. L0 tables are absent: they overlap in key range, so
    /// the merge does not read them in one forward pass. A repeated id is
    /// listed once.
    pub fn streamed_input_metas(&self) -> StreamedInputMetas {
        let mut sst_level_ids: Vec<&[u64]> = vec![];
        let mut blob_table_ids: &[u64] = &[];
        match &self.compaction_tp {
            CompactionType::L0(c) => {
                sst_level_ids.extend(c.multi_cf_l1_tables.iter().map(Vec::as_slice));
            }
            CompactionType::L1Plus(c) => {
                sst_level_ids.push(&c.upper_level);
                sst_level_ids.push(&c.lower_level);
            }
            CompactionType::Major(c) => {
                for cf_levels in c.ln_tables.values() {
                    sst_level_ids.extend(cf_levels.iter().map(|(_, ids)| ids.as_slice()));
                }
                blob_table_ids = &c.blob_tables;
            }
            _ => {}
        }
        let mut seen_ids = HashSet::new();
        let mut ids_without_meta = vec![];
        let mut streamed_metas = |ids: &[u64]| -> Vec<(u64, FileMeta)> {
            ids.iter()
                .filter(|id| seen_ids.insert(**id))
                .filter_map(|id| match self.input_files.get(id) {
                    Some(file_meta) => Some((*id, file_meta.clone())),
                    None => {
                        ids_without_meta.push(*id);
                        None
                    }
                })
                .filter(|(_, file_meta)| file_meta.can_stream_for_compaction())
                .collect()
        };
        let sst_levels = sst_level_ids
            .into_iter()
            .map(&mut streamed_metas)
            .filter(|files| !files.is_empty())
            .collect();
        let blob_tables = streamed_metas(blob_table_ids);
        StreamedInputMetas {
            sst_levels,
            blob_tables,
            ids_without_meta,
        }
    }

    /// The most memory this compaction holds at once; the worker reserves it
    /// from its memory limiter before running. `None` means every input is
    /// downloaded whole, which estimates `input_size * 2`. Before the streamed
    /// inputs are opened, `StreamedInputs::unmeasured()` gives a lower
    /// bound. The worker caps a streaming request's estimate at the limiter
    /// capacity.
    pub fn estimated_peak_memory(
        &self,
        max_inflight_upload_size: u64,
        streamed_inputs: Option<&StreamedInputs>,
    ) -> u64 {
        let Some(inputs) = streamed_inputs else {
            return self.input_size * 2;
        };
        // Only these shapes have streamed inputs, see `streamed_input_metas`.
        let (sst_config, bt_config) = match &self.compaction_tp {
            CompactionType::L0(c) => (&c.sst_config, c.bt_config.as_ref()),
            CompactionType::L1Plus(c) => (&c.sst_config, c.bt_config.as_ref()),
            CompactionType::Major(c) => (&c.sst_config, c.bt_config.as_ref()),
            _ => return self.input_size * 2,
        };
        let max_table_size = sst_config.max_table_size as u64;

        // The sum is a simple bound covering two cases. Without a key that has
        // many versions, an output SST is about `max_table_size` (16 MiB). With
        // one, its versions stay in one uncompressed block until the key ends,
        // so `max_sst_block_uncompressed` dominates (e.g. 1.6 GiB).
        let largest_output_sst = max_table_size.saturating_add(inputs.max_sst_block_uncompressed);
        // A blob table starts a new table between any two values, even of one
        // key, once it passes `max_blob_table_size` (64 MiB), so it holds that
        // much plus one value: the largest of each input table (`max_blob_block`).
        let largest_output_blob_table =
            bt_config.map_or(0, |c| c.max_blob_table_size as u64 + inputs.max_blob_block);

        // Inputs not read by segment are downloaded whole: once as the file,
        // once more in the output builder. Their old blocks are not sized from
        // `old_kv_size`: they are mostly L0 files, and an L0 holds at most one
        // mem-table, so its history of a key stays small.
        let whole_read_inputs = 2 * self
            .input_size
            .saturating_sub(self.streamed_input_metas().size());
        // The most segment bytes all read streams hold at once, computed in
        // `open_inputs` by `max_consecutive_segments_bytes`: each stream's
        // heaviest run of its read-ahead plus one consecutive segments, summed
        // over the streams.
        let prefetch_windows = inputs.max_prefetched_bytes;
        // The output SST is in memory twice: the builder's entries, and the
        // uncompressed block `compression_buf` builds from them to compress.
        // A many-version key has three more copies (the compressed block, the
        // upload buffer, the reader's decompressed input block), left to
        // `running_uploads` and the limiter's headroom.
        let output_sst_copies = 2 * largest_output_sst;
        // `finish` builds the filter while both copies above are still live:
        // `key_hashes` (up to 16 bytes per entry) plus ~25 bytes per entry in
        // `BinaryFuse8::try_from`. The entry count is the inputs' main-region
        // density over `max_table_size`, capped at one entry per 12 bytes, the
        // least an entry takes on disk.
        let output_sst_filter = if inputs.sst_data_size == 0 {
            0
        } else {
            let projected = (u128::from(max_table_size) * u128::from(inputs.sst_entries))
                .div_ceil(u128::from(inputs.sst_data_size));
            let ceiling = max_table_size / 12;
            (projected.min(u128::from(ceiling)) as u64).saturating_mul(16 + 25)
        };
        // Finished files still uploading. The first upload is always admitted,
        // so one file larger than `max_inflight_upload_size` still counts whole.
        let running_uploads =
            max_inflight_upload_size.max(largest_output_sst.max(largest_output_blob_table));

        let streamed_estimate = whole_read_inputs
            + prefetch_windows
            + output_sst_copies
            + output_sst_filter
            + largest_output_blob_table
            + running_uploads;
        // The streamed terms miss inlined blob values: the input blocks hold
        // only their refs. Both cases (blob output turned off, `min_blob_size`
        // raised) are rare and last one round of Majors, so taking at least the
        // whole read's 2x avoids the extra code that sizing them would need.
        if inputs.reads_blobs_back_inline {
            return streamed_estimate.max(self.input_size * 2);
        }
        streamed_estimate
    }
}

/// What `CompactionRequest::streamed_input_metas` returns.
pub struct StreamedInputMetas {
    /// One group per SST level. A level's files share one pair of prefetch
    /// buffers, so merging two groups would turn a forward read backward.
    pub sst_levels: Vec<Vec<(u64, FileMeta)>>,
    pub blob_tables: Vec<(u64, FileMeta)>,
    /// Ids that arrived with no `FileMeta`; they are read whole.
    pub ids_without_meta: Vec<u64>,
}

impl StreamedInputMetas {
    pub fn is_empty(&self) -> bool {
        self.sst_levels.is_empty() && self.blob_tables.is_empty()
    }

    /// Their share of `input_size`. Only their prefetch windows are resident.
    pub fn size(&self) -> u64 {
        self.sst_levels
            .iter()
            .flatten()
            .chain(&self.blob_tables)
            .map(|(_, file_meta)| file_meta.size_hint_for_download().unwrap_or(0))
            .sum()
    }
}

#[derive(Debug, Serialize, Deserialize, Default)]
pub struct MajorCompaction {
    #[serde(alias = "safe_ts", alias = "safe-ts", alias = "gc-safe-point")]
    gc_safe_point: u64,
    l0_tables: Vec<u64>,
    // L1 plus sstables of all cfs, map from cf id to sstables that are organized by level.
    ln_tables: HashMap<usize, Vec<(usize, Vec<u64>)>>,
    blob_tables: Vec<u64>,
    sst_config: TableBuilderOptions,
    bt_config: Option<BlobTableBuildOptions>,
}

#[derive(Debug, Serialize, Deserialize, Default)]
pub struct L0Compaction {
    #[serde(alias = "safe_ts", alias = "safe-ts", alias = "gc-safe-point")]
    gc_safe_point: u64,
    l0_tables: Vec<u64>,
    multi_cf_l1_tables: Vec<Vec<u64>>,
    sst_config: TableBuilderOptions,
    bt_config: Option<BlobTableBuildOptions>,
    /// Metrics `type` label for process/throughput counters; empty falls back
    /// to `l0` for requests from older compactors.
    #[serde(default)]
    metrics_type: String,
}

#[derive(Debug, Serialize, Deserialize, Default)]
pub struct L1PlusCompaction {
    cf: isize,
    level: usize,
    #[serde(alias = "safe_ts", alias = "safe-ts", alias = "gc-safe-point")]
    gc_safe_point: u64,
    // Whether to keep the latest tombstone before the safe ts.
    keep_latest_obsolete_tombstone: bool,
    upper_level: Vec<u64>,
    lower_level: Vec<u64>,
    sst_config: TableBuilderOptions,
    /// Metrics `type` label for process/throughput counters; empty falls back
    /// to `l1_plus` for requests from older compactors.
    #[serde(default)]
    metrics_type: String,
    /// Set to separate large values into blob tables. Older compactors ignore
    /// it and keep values inline.
    #[serde(default)]
    bt_config: Option<BlobTableBuildOptions>,
}

/// Builds an `L1Plus` payload for tests outside this crate (service contract
/// tests) that cannot name the private fields.
#[cfg(any(test, feature = "testexport"))]
pub fn l1_plus_compaction_for_test(
    upper_level: Vec<u64>,
    lower_level: Vec<u64>,
    level: usize,
) -> CompactionType {
    CompactionType::L1Plus(L1PlusCompaction {
        cf: WRITE_CF as isize,
        level,
        gc_safe_point: 0,
        keep_latest_obsolete_tombstone: false,
        upper_level,
        lower_level,
        sst_config: TableBuilderOptions::default(),
        metrics_type: String::new(),
        bt_config: None,
    })
}

/// Intra-columnar leveled compaction.
///
/// Merges columnar files across levels within the columnar LSM tree. Input
/// sources are mutually exclusive:
/// - `source_row_files` non-empty → row-to-columnar conversion via
///   `RowToColumnarReader`, output to level 0.
/// - `source_columnar_files` non-empty → columnar merge + GC via
///   `ColumnarMergeReader` + `ColumnarCompactReader`, with level progression:
///   - level = 0 → target level = 1
///   - level = 1 → target level = 2 (L1 + overlapping L2 → new L2)
///   - level = 2 → target level = 2 (all-level columnar major compaction)
///
/// Unlike `ColumnarMajorCompaction`, this operates on a single format and a
/// single source level — no cross-format full rebuild is involved.
#[derive(Debug, Serialize, Deserialize, Default)]
pub struct ColumnarCompaction {
    /// Source level in the columnar LSM tree (0 → 1 → 2).
    level: u32,
    #[serde(alias = "safe_ts", alias = "safe-ts", alias = "gc-safe-point")]
    gc_safe_point: u64,
    /// `snap_version` assigned to the newly created columnar files.
    snap_version: SnapVersion,
    /// Row-format source files (L0 only). Mutually exclusive with
    /// `source_columnar_files`.
    source_row_files: Vec<(u32, u64)>, // (level, id)
    /// Columnar-format source files. Mutually exclusive with
    /// `source_row_files`.
    source_columnar_files: Vec<(u32, u64)>, // (level, id)
    schema_file_id: u64,
    columnar_table_ids: Vec<i64>,
    columnar_config: ColumnarTableBuildOptions,
    /// Metrics `type` label for process/throughput counters; empty falls back
    /// to `columnar` for requests from older compactors.
    #[serde(default)]
    metrics_type: String,
}

/// Cross-format full columnar rebuild (Columnar Major Compaction).
///
/// Triggered by schema changes (ALTER TABLE add/remove tiflash replica) or
/// manual major compaction. Converts row-format SSTs, Ln SSTs, and Blob files
/// into columnar format in bulk, while optionally clearing columnar tables that
/// are no longer needed. The input is a mixed-format superset:
/// - `l0_tables` + `ln_tables` + `blob_tables`: row-format inputs, filtered by
///   `table_ids.0` to pick tables that need columnar addition, then
///   batch-converted via `transform_for_columnar`.
/// - `old_columnar_tables`: existing columnar files, filtered by `table_ids.1`
///   to identify tables to remove — remaining tables are rewritten in-place to
///   new columnar files.
///
/// When `snap_version.is_zero()`, it indicates a full columnar clear (the
/// `ColumnarClear` path): all old columnar files are deleted directly.
///
/// Unlike `ColumnarCompaction`, this handles mixed-format inputs for full
/// rebuild; `ColumnarCompaction` handles single-format, single-level merging.
#[derive(Debug, Serialize, Deserialize, Default)]
pub struct ColumnarMajorCompaction {
    #[serde(alias = "safe_ts", alias = "safe-ts", alias = "gc-safe-point")]
    gc_safe_point: u64,
    /// Row-format L0 SST file IDs.
    l0_tables: Vec<u64>,
    /// Row-format L1..Ln SST files.
    ln_tables: Vec<(usize /* level */, Vec<u64> /* file_ids */)>,
    /// Blob table file IDs.
    blob_tables: Vec<u64>,
    /// Existing columnar files to read from or clear.
    old_columnar_tables: Vec<(usize /* level */, u64 /* file_id */)>,
    schema_file_id: u64,
    /// `(table_ids to add columnar, table_ids to clear columnar)`.
    table_ids: (Vec<i64>, Vec<i64>),
    columnar_config: ColumnarTableBuildOptions,
    snap_version: SnapVersion,
    /// Target level for newly created columnar files. Typically 2; degrades to
    /// 1 when the to-add tables overlap with existing L2 columnar files.
    target_level: u32,
    /// Metrics `type` label for process/throughput counters; empty falls back
    /// to `columnar_major` for requests from older compactors.
    #[serde(default)]
    metrics_type: String,
}

#[derive(Debug, Serialize, Deserialize, Default)]
pub enum InPlaceCompaction {
    #[default]
    Unknown,
    TruncateTs(u64),
    TrimOverBound,
    DestroyRange(Vec<u8>),
}

#[derive(Debug, Serialize, Deserialize, Default)]
pub struct InPlaceCompactionCtx {
    file_ids: Vec<(u64, u32, i32)>,
    col_file_ids: Vec<(u64, u32)>,
    block_size: usize,
    columnar_build_opts: ColumnarTableBuildOptions,
    schema_file_id: Option<u64>,
    columnar_table_ids: Vec<i64>,
    #[serde(default)]
    fts_tasks: Vec<FtsInplaceTask>,
    #[serde(default)]
    fts_packed_build_opts: PackedFileBuilderOptions,
    #[serde(default)]
    fts_dedicated_build_opts: DedicatedFileBuilderOptions,
    spec: InPlaceCompaction,
}

#[derive(Debug, Serialize, Deserialize, Clone, Copy)]
pub enum FtsFileKind {
    L0,
    L1,
    L2,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct FtsInplaceTask {
    pub id: u64,
    pub kind: FtsFileKind,
}

impl FtsInplaceTask {
    pub fn l0(id: u64) -> Self {
        Self {
            id,
            kind: FtsFileKind::L0,
        }
    }

    pub fn l1(id: u64) -> Self {
        Self {
            id,
            kind: FtsFileKind::L1,
        }
    }

    pub fn l2(id: u64) -> Self {
        Self {
            id,
            kind: FtsFileKind::L2,
        }
    }
}

#[derive(Default)]
pub struct FtsPendingWork {
    pub tasks: Vec<FtsInplaceTask>,
    pub remove_l0: Vec<u64>,
    pub remove_l1: Vec<u64>,
    pub remove_l2: Vec<u64>,
    input_bytes: u64,
}

impl FtsPendingWork {
    pub fn has_tasks(&self) -> bool {
        !self.tasks.is_empty()
    }

    pub fn is_empty(&self) -> bool {
        !self.has_tasks()
            && self.remove_l0.is_empty()
            && self.remove_l1.is_empty()
            && self.remove_l2.is_empty()
    }

    pub fn has_removes(&self) -> bool {
        !self.remove_l0.is_empty() || !self.remove_l1.is_empty() || !self.remove_l2.is_empty()
    }

    pub fn push_task(&mut self, task: FtsInplaceTask, bytes: u64) {
        self.tasks.push(task);
        self.input_bytes = self.input_bytes.saturating_add(bytes);
    }

    pub fn total_removal(&self) -> usize {
        self.remove_l0.len() + self.remove_l1.len() + self.remove_l2.len()
    }
}

fn collect_fts_trim_overbound_tasks(
    levels: &FtsLevels,
    shard_bound: DataBound<'_>,
) -> FtsPendingWork {
    let mut pending = FtsPendingWork::default();
    for file in levels.l0() {
        let (lower, upper) = (
            InnerKey::from_inner_buf(file.props().get_smallest_key()),
            InnerKey::from_inner_buf(file.props().get_biggest_key()),
        );
        let file_bound = DataBound::new(lower, upper, true);
        if !shard_bound.overlap_bound(file_bound) {
            pending.remove_l0.push(file.id());
        } else if !shard_bound.contains_bound(file_bound) {
            pending.push_task(FtsInplaceTask::l0(file.id()), file.file().size());
        }
    }
    for file in levels.l1() {
        let (lower, upper) = (
            InnerKey::from_inner_buf(file.props().get_smallest_key()),
            InnerKey::from_inner_buf(file.props().get_biggest_key()),
        );
        let file_bound = DataBound::new(lower, upper, true);
        if !shard_bound.overlap_bound(file_bound) {
            pending.remove_l1.push(file.id());
        } else if !shard_bound.contains_bound(file_bound) {
            pending.push_task(FtsInplaceTask::l1(file.id()), file.file().size());
        }
    }
    for files in levels.l2().values() {
        for file in files {
            let props = file.props();
            let (lower, upper) = (
                InnerKey::from_inner_buf(props.get_smallest_key()),
                InnerKey::from_inner_buf(props.get_biggest_key()),
            );
            let file_bound = DataBound::new(lower, upper, true);
            debug!(
                "id: {}, collect_fts_trim_overbound_tasks, file_bound: {:?}, shard_bound: {:?}, overlap: {:?}",
                file.id(),
                file_bound,
                shard_bound,
                shard_bound.overlap_bound(file_bound)
            );
            if !shard_bound.overlap_bound(file_bound) {
                pending.remove_l2.push(file.id());
            } else if !shard_bound.contains_bound(file_bound) {
                pending.push_task(FtsInplaceTask::l2(file.id()), file.file().size());
            }
        }
    }
    pending
}

fn collect_fts_destroy_tasks(levels: &FtsLevels, del_prefixes: &DeletePrefixes) -> FtsPendingWork {
    let mut pending = FtsPendingWork::default();
    for file in levels.l0() {
        let (lower, upper) = (
            InnerKey::from_inner_buf(file.props().get_smallest_key()),
            InnerKey::from_inner_buf(file.props().get_biggest_key()),
        );
        let bound = DataBound::new(lower, upper, true);
        if del_prefixes.cover_range(lower, upper) {
            pending.remove_l0.push(file.id());
        } else if del_prefixes
            .inner_delete_bounds()
            .any(|range| range.overlap_bound(bound))
        {
            pending.push_task(FtsInplaceTask::l0(file.id()), file.file().size());
        }
    }
    for file in levels.l1() {
        let (lower, upper) = (
            InnerKey::from_inner_buf(file.props().get_smallest_key()),
            InnerKey::from_inner_buf(file.props().get_biggest_key()),
        );
        let bound = DataBound::new(lower, upper, true);
        if del_prefixes.cover_range(lower, upper) {
            pending.remove_l1.push(file.id());
        } else if del_prefixes
            .inner_delete_bounds()
            .any(|range| range.overlap_bound(bound))
        {
            pending.push_task(FtsInplaceTask::l1(file.id()), file.file().size());
        }
    }
    for files in levels.l2().values() {
        for file in files {
            let props = file.props();
            let (lower, upper) = (
                InnerKey::from_inner_buf(props.get_smallest_key()),
                InnerKey::from_inner_buf(props.get_biggest_key()),
            );
            let bound = DataBound::new(lower, upper, true);
            if del_prefixes.cover_range(lower, upper) {
                pending.remove_l2.push(file.id());
            } else if del_prefixes
                .inner_delete_bounds()
                .any(|range| range.overlap_bound(bound))
            {
                pending.push_task(FtsInplaceTask::l2(file.id()), file.file().size());
            }
        }
    }
    pending
}

fn collect_fts_truncate_tasks(levels: &FtsLevels) -> FtsPendingWork {
    let mut pending = FtsPendingWork::default();
    for file in levels.l0() {
        pending.push_task(FtsInplaceTask::l0(file.id()), file.file().size());
    }
    for file in levels.l1() {
        pending.push_task(FtsInplaceTask::l1(file.id()), file.file().size());
    }
    for files in levels.l2().values() {
        for file in files {
            pending.push_task(FtsInplaceTask::l2(file.id()), file.file().size());
        }
    }
    pending
}

#[derive(Debug, Serialize, Deserialize, Default)]
pub struct VectorIndexUpdate {
    table_id: i64,
    index_id: i64,
    col_id: i64,
    snap_version: SnapVersion,
    schema_file_id: u64,
    col_file_ids: Vec<(u64, u32)>,
    remove_file_ids: Vec<u64>,
    vector_index_build_opts: VectorIndexBuildOptions,
}

impl VectorIndexUpdate {
    /// `added` field should be set outside of this function if needed.
    pub fn to_pb_without_added(&self) -> pb::UpdateVectorIndex {
        let mut update = pb::UpdateVectorIndex::new();
        update.set_table_id(self.table_id);
        update.set_index_id(self.index_id);
        update.set_col_id(self.col_id);
        update.set_removed(self.remove_file_ids.clone());
        update.set_snap_version(self.snap_version.into_inner());
        update
    }
}

#[derive(Debug, Serialize, Deserialize, Default)]
pub struct FtsCreateL0Update {
    /// The effective indexes we should care about
    fts_indexes: Vec<(i64 /* table_id */, i64 /* index_id */)>,
    /// Physical layout metadata for each tracked index in `fts_indexes`.
    #[serde(default)]
    tracked_index_metas: Vec<TrackedFtsIndexMetaUpdate>,
    /// The schema file
    schema_file_id: u64,
    /// The source columnar L0 files to create FTS L0
    col_l0_file_ids: Vec<u64>,
    /// The target snap_version of the FTS L0 file, it should be the max
    /// snap_version of the source columnar files, means all data <= this
    /// snap_version is included in the FTS L0 file.
    snap_version: SnapVersion,
    /// Build options snapshot (includes L0 file split knobs).
    build_options: FtsBuildOptions,
}

#[derive(Debug, Serialize, Deserialize, Default)]
pub struct FtsAddIndexUpdate {
    /// New FTS indexes to build from historical data
    fts_indexes_to_add: Vec<(i64 /* table_id */, i64 /* index_id */)>,
    /// Physical layout metadata to install for the new tracked indexes.
    #[serde(default)]
    tracked_index_metas_to_add: Vec<TrackedFtsIndexMetaUpdate>,
    /// The schema file
    schema_file_id: u64,
    /// Columnar files to process: { L0 <= current_snap_version, L1, L2 }
    col_file_ids: Vec<(u64, u32)>, // (file_id, level)
    /// Current FTS snap_version (not updated by this operation)
    current_snap_version: SnapVersion,
    /// Build options snapshot (includes L0 file split knobs).
    build_options: FtsBuildOptions,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct FtsCompactL0Update {
    build_options: FtsBuildOptions,
    /// Active tracked indexes; LPs outside this set are dropped during merge.
    tracked_indexes: Vec<(i64, i64)>,

    /// L0 file ids to compact
    l0_file_ids: Vec<u64>,
    /// L1 file ids to compact (who are overlapped with L0 files)
    l1_file_ids: Vec<u64>,
    /// Existing L2 logical partition keys (so we keep them in L2).
    l2_lp_keys: Vec<Vec<u8>>,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
/// Request payload for intra-L2 compaction of a single logical partition.
pub struct FtsCompactL2Update {
    /// Logical partition key being compacted; all files belong to this LP.
    lp_key: Vec<u8>,
    /// Dedicated-file IDs to merge for this LP.
    l2_file_ids: Vec<u64>,
    /// Build options snapshot (includes L2 merge knobs).
    build_options: FtsBuildOptions,
    /// Whether to drop MVCC tombstones below `safe_ts`.
    ///
    /// This is only safe when the merge input covers all L2 files of the
    /// logical partition; otherwise a dropped tombstone can resurrect older
    /// live versions still present in remaining L2 files.
    #[serde(default)]
    drop_delete_below_safe_ts: bool,
}

/// Request payload for removing obsolete L1/L2 files that no longer correspond
/// to any tracked FTS index.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct FtsCleanupUpdate {
    l1_file_ids: Vec<u64>,
    l2_file_ids: Vec<u64>,
}

#[derive(Debug, Serialize, Deserialize, Default)]
pub enum CompactionType {
    #[default]
    Unknown,
    Major(MajorCompaction),
    L0(L0Compaction),
    L1Plus(L1PlusCompaction),
    InPlaceWithColumnar(InPlaceCompactionCtx),
    Columnar(ColumnarCompaction),
    ColumnarMajor(ColumnarMajorCompaction),
    VectorIndex(VectorIndexUpdate),
    FtsCreateL0(FtsCreateL0Update),
    FtsAddIndex(FtsAddIndexUpdate),
    FtsCompactL0(FtsCompactL0Update),
    FtsCompactL2(FtsCompactL2Update),
    FtsCleanup(FtsCleanupUpdate),
}

/// A safe wrapper to allocate file ids and assign the allocated ids
/// to the given request.
macro_rules! try_set_alloc_ids_for_request {
    ($req:expr, $allocator:expr, $cur_num_files:expr, $num_files_at_most:expr) => {
        match $allocator
            .alloc_id_async($num_files_at_most * 2 + 16 + $cur_num_files)
            .await
        {
            Err(e) => {
                // Failed to allocate ids for new files, return errors directly.
                return Some(Err(e));
            }
            Ok(ids) => {
                $req.file_ids = ids;
            }
        }
    };
}

const MAX_COMPACTION_EXPAND_SIZE: u64 = 256 * 1024 * 1024;

impl Engine {
    /// Selects legacy APIs within polling mode, returning the previous
    /// selection.
    pub fn set_fallback_to_legacy_gc_api(&self, fallback: bool) -> bool {
        let GcStatesCache::Polling {
            fallback_to_legacy, ..
        } = &self.cluster_gc_states
        else {
            panic!("legacy GC publication requires polling mode");
        };
        fallback_to_legacy.swap(fallback, Ordering::AcqRel)
    }

    /// Returns whether polling currently uses the legacy safe point APIs.
    pub fn fallback_to_legacy_gc_api(&self) -> bool {
        match &self.cluster_gc_states {
            GcStatesCache::Watch(_) => false,
            GcStatesCache::Polling {
                fallback_to_legacy, ..
            } => fallback_to_legacy.load(Ordering::Acquire),
        }
    }

    #[deprecated(note = "Legacy code kept for fallback.")]
    pub fn update_managed_safe_ts(&self, ts: u64) {
        loop {
            let old = load_u64(&self.managed_safe_ts);
            if old < ts
                && self
                    .managed_safe_ts
                    .compare_exchange(old, ts, Ordering::Release, Ordering::Relaxed)
                    .is_err()
            {
                continue;
            }
            break;
        }
    }

    #[deprecated(note = "Legacy code kept for fallback.")]
    pub fn get_managed_safe_ts(&self, keyspace_id: u32) -> u64 {
        let gc_safe_point_ts = load_u64(&self.managed_safe_ts);
        debug!(
            "Get gc safe point v1, keyspace_id:{:?}, gc safepoint:{}",
            keyspace_id, gc_safe_point_ts,
        );
        gc_safe_point_ts
    }

    #[allow(deprecated)]
    #[deprecated(note = "Legacy code kept for fallback.")]
    pub fn get_keyspace_gc_safepoint_v2(&self, keyspace_id: u32) -> u64 {
        match &self.ks_safepoint_v2 {
            Some(sp_map) => {
                if keyspace_id > 0 {
                    // Api v2 key.
                    let keyspace_sp_ts = sp_map.get(&keyspace_id);
                    match keyspace_sp_ts {
                        None => {
                            if self.opts.disable_safe_point_fallback_v1 {
                                debug!(
                                    "Can not get gc safe point v2, and refuse to get gc safe point v1, keyspace_id:{}",
                                    keyspace_id
                                );
                                return 0;
                            }
                            debug!(
                                "Can not get gc safe point v2, get gc safe point v1, keyspace_id:{}",
                                keyspace_id
                            );
                            // Api v1 key.
                            self.get_managed_safe_ts(keyspace_id)
                        }
                        Some(ks2sp) => {
                            let ks_gc_sp = *ks2sp.value();
                            debug!(
                                "Get gc safe point v2, keyspace_id:{}, gc safepoint:{}",
                                keyspace_id, ks_gc_sp
                            );
                            ks_gc_sp
                        }
                    }
                } else {
                    // Api v1 key.
                    self.get_managed_safe_ts(keyspace_id)
                }
            }
            None => {
                // Api v1 key.
                self.get_managed_safe_ts(keyspace_id)
            }
        }
    }

    /// Replaces the full view while retaining explicit legacy source selection.
    pub fn update_cluster_gc_states_cache(&self, gc_states: ClusterGcStates) {
        // Check if there's still any keyspaces configured to use unified GC. If any,
        // print an error log.
        // There are two ways to GC for a keyspace: keyspace level GC and unified GC,
        // the latter of which is not expected to be enabled anymore for user
        // keyspaces. But there are exceptions:
        // * The null keyspace: it's equivalent to not enabling keyspaces. The null
        //   keyspace is always considered using unified GC.
        // * The default keyspace: the keyspace that exists by default in a new cluster,
        //   which the keyspace_id == 0. For this keyspace, it may be configured using
        //   unified GC by default, and the user might not actually use this keyspace.
        //   Therefore, we do not log it.
        let mut unified_gc_keyspaces = gc_states
            .keyspace_gc_states
            .iter()
            .filter_map(|(&id, s)| {
                if id != txn_types::NULL_KEYSPACE_ID
                    && id != txn_types::DEFAULT_KEYSPACE_ID
                    && !s.is_keyspace_level_gc
                {
                    Some(id)
                } else {
                    None
                }
            })
            .peekable();
        if unified_gc_keyspaces.peek().is_some() {
            error!("some keyspaces are still using unified GC"; "keyspace_ids" => ?unified_gc_keyspaces.collect::<Vec<_>>());
        }
        let GcStatesCache::Polling { states, .. } = &self.cluster_gc_states else {
            panic!("complete GC state publication requires polling mode");
        };
        states.put(Arc::new(gc_states));
    }

    /// Applies ordered Watch changes to the affected scopes. Readers may
    /// observe a partially applied response. Later PD changes replace earlier
    /// values even when their safe points decrease.
    pub fn apply_gc_states_changes(&self, changes: Vec<txn_types::GcStateChange>) {
        use txn_types::GcStateChange::{Removed, Upsert};

        let GcStatesCache::Watch(states) = &self.cluster_gc_states else {
            panic!("GC state changes require Watch mode");
        };
        for change in changes {
            match change {
                Upsert(state) => {
                    if !state.is_keyspace_level_gc
                        && state.keyspace_id != txn_types::NULL_KEYSPACE_ID
                        && state.keyspace_id != txn_types::DEFAULT_KEYSPACE_ID
                    {
                        error!("changed keyspace is still using unified GC"; "keyspace_id" => state.keyspace_id);
                    }
                    states.insert(
                        state.keyspace_id,
                        WatchedGcState {
                            is_keyspace_level_gc: state.is_keyspace_level_gc,
                            gc_safe_point: state.gc_safe_point,
                        },
                    );
                }
                Removed(id) => {
                    states.remove(&id);
                }
            }
            // Test callbacks must run after every DashMap guard has been released.
            fail_point!("kvengine_gc_states_after_change");
        }
    }

    /// Copies requested raw scope safe points for bounded metrics reads.
    /// Missing scopes are omitted; cached zero values are retained. GC
    /// decisions must use `get_gc_safe_point` to resolve unified/default
    /// scopes.
    pub fn gc_safe_points_for_keyspaces(
        &self,
        keyspaces: impl IntoIterator<Item = u32>,
    ) -> Vec<(u32, u64)> {
        match &self.cluster_gc_states {
            GcStatesCache::Watch(states) => keyspaces
                .into_iter()
                .filter_map(|id| {
                    states
                        .get(&id)
                        .map(|state| (id, state.gc_safe_point.into_inner()))
                })
                .collect(),
            GcStatesCache::Polling { states, .. } => states.read(|snapshot| {
                keyspaces
                    .into_iter()
                    .filter_map(|id| {
                        snapshot
                            .keyspace_gc_states
                            .get(&id)
                            .map(|state| (id, state.gc_safe_point.into_inner()))
                    })
                    .collect()
            }),
        }
    }

    /// Copies raw scope safe points for metrics, stopping with `None` as soon
    /// as more than `max_keyspaces` non-NULL scopes are observed. Zero values
    /// count. Watch may refill during this read, after the caller's count
    /// check.
    pub fn try_collect_gc_safe_points(&self, max_keyspaces: usize) -> Option<Vec<(u32, u64)>> {
        let mut remaining = max_keyspaces;
        let mut take_point = |id, point: TimeStamp| {
            if id != txn_types::NULL_KEYSPACE_ID {
                remaining = remaining.checked_sub(1)?;
            }
            Some((id, point.into_inner()))
        };
        match &self.cluster_gc_states {
            GcStatesCache::Watch(states) => states
                .iter()
                .map(|state| take_point(*state.key(), state.gc_safe_point))
                .collect(),
            GcStatesCache::Polling { states, .. } => states.read(|snapshot| {
                snapshot
                    .keyspace_gc_states
                    .iter()
                    .map(|(&id, state)| take_point(id, state.gc_safe_point))
                    .collect()
            }),
        }
    }

    /// Counts cached GC keyspaces, excluding NULL only when present. Zero safe
    /// points still count. Watch's shard counts and NULL lookup are not atomic;
    /// this approximation is for selecting the metric reporting policy only.
    pub fn gc_keyspace_count(&self) -> usize {
        match &self.cluster_gc_states {
            GcStatesCache::Watch(states) => states.len().saturating_sub(usize::from(
                states.contains_key(&txn_types::NULL_KEYSPACE_ID),
            )),
            GcStatesCache::Polling { states, .. } => states.read(|snapshot| {
                snapshot.keyspace_gc_states.len()
                    - usize::from(
                        snapshot
                            .keyspace_gc_states
                            .contains_key(&txn_types::NULL_KEYSPACE_ID),
                    )
            }),
        }
    }

    /// Returns the cached scope count, including NULL; Watch's shard counts are
    /// not one atomic snapshot.
    pub fn gc_states_cache_len(&self) -> usize {
        match &self.cluster_gc_states {
            GcStatesCache::Watch(states) => states.len(),
            GcStatesCache::Polling { states, .. } => states.read(|s| s.keyspace_gc_states.len()),
        }
    }

    /// Resolves the effective GC boundary using the startup mode's scope rules.
    pub fn get_gc_safe_point(&self, keyspace_id: u32) -> TimeStamp {
        match &self.cluster_gc_states {
            GcStatesCache::Watch(states) => {
                // Copy scalars and release the shard guard before looking up null:
                // the two keys may share a shard, whose writer could be waiting.
                let scope = states
                    .get(&keyspace_id)
                    .map(|s| (s.is_keyspace_level_gc, s.gc_safe_point));
                match scope {
                    Some((false, point)) if keyspace_id != txn_types::NULL_KEYSPACE_ID => states
                        .get(&txn_types::NULL_KEYSPACE_ID)
                        .map_or(point, |s| s.gc_safe_point),
                    Some((_, point)) => point,
                    None => TimeStamp::zero(),
                }
            }
            GcStatesCache::Polling {
                states,
                fallback_to_legacy,
            } => {
                if fallback_to_legacy.load(Ordering::Acquire) {
                    #[allow(deprecated)]
                    return self.get_keyspace_gc_safepoint_v2(keyspace_id).into();
                }
                states.read(|snapshot| {
                    let null = snapshot
                        .keyspace_gc_states
                        .get(&txn_types::NULL_KEYSPACE_ID);
                    snapshot
                        .keyspace_gc_states
                        .get(&keyspace_id)
                        .map(|state| {
                            if keyspace_id != txn_types::NULL_KEYSPACE_ID
                                && !state.is_keyspace_level_gc
                            {
                                null.unwrap_or(state).gc_safe_point
                            } else {
                                state.gc_safe_point
                            }
                        })
                        .or_else(|| {
                            if keyspace_id == txn_types::DEFAULT_KEYSPACE_ID {
                                null.map(|state| state.gc_safe_point)
                            } else {
                                None
                            }
                        })
                        .unwrap_or_default()
                })
            }
        }
    }

    pub(crate) fn run_compaction(&self, compact_rx: tikv_util::mpsc::Receiver<CompactMsg>) {
        let mut runner = CompactRunner::new(self.clone(), compact_rx);
        runner.run();
    }

    #[cfg(test)]
    pub(crate) async fn compact(&self, shard: Arc<Shard>) -> Option<Result<pb::ChangeSet>> {
        self.compact_inner(shard).await.0
    }

    async fn compact_inner(
        &self,
        shard: Arc<Shard>,
    ) -> (Option<Result<pb::ChangeSet>>, Option<(i64, u64)>) {
        let tag = shard.tag();
        if !shard.ready_to_compact() {
            info!("Shard {} is not ready for compaction", tag;
                "active" => shard.is_active(),
                "initial_flushed" => shard.get_initial_flushed(),
            );
            return (None, None);
        }
        fail_point!("before_kvengine_compact");
        shard.set_compacting(true);
        let priority = shard.get_compaction_priority();
        let gc_data = matches!(priority, Some(CompactionPriority::ColumnarL2Gc { .. }))
            .then(|| shard.get_data());
        let columnar_gc_schema = gc_data
            .as_ref()
            .and_then(|data| data.schema_file_id().map(|id| (data.schema_version, id)));
        fail_point!("kvengine_compact", |_| (
            Some(Err(FallbackLocalCompactorDisabled)),
            columnar_gc_schema,
        ));
        let result = match priority {
            Some(CompactionPriority::L0 {
                file_candidate,
                size_triggered,
                ..
            }) => {
                let label = l0_compaction_metrics_type(file_candidate);
                ENGINE_COMPACTION_TRIGGER_COUNTER
                    .with_label_values(&[label])
                    .inc();
                self.trigger_l0_compaction(&shard, file_candidate, size_triggered)
                    .await
            }
            Some(CompactionPriority::L1Plus {
                cf, level, file_gc, ..
            }) => {
                let bottommost_level = shard
                    .get_data()
                    .get_cf(cf as usize)
                    .levels
                    .last()
                    .unwrap()
                    .level;
                let label = l1_plus_compaction_metrics_type(file_gc, level, bottommost_level);
                ENGINE_COMPACTION_TRIGGER_COUNTER
                    .with_label_values(&[label])
                    .inc();
                self.trigger_l1_plus_compaction(&shard, cf, level, file_gc)
                    .await
            }
            Some(CompactionPriority::Major { is_manual, .. }) => {
                ENGINE_COMPACTION_TRIGGER_COUNTER
                    .with_label_values(&[COMPACTION_TYPE_MAJOR])
                    .inc();
                self.trigger_major_compaction(&shard, is_manual).await
            }
            Some(CompactionPriority::DestroyRange) => {
                ENGINE_COMPACTION_TRIGGER_COUNTER
                    .with_label_values(&[COMPACTION_TYPE_DESTROY_RANGE])
                    .inc();
                self.destroy_range(&shard).await.transpose()
            }
            Some(CompactionPriority::TruncateTs) => {
                ENGINE_COMPACTION_TRIGGER_COUNTER
                    .with_label_values(&[COMPACTION_TYPE_TRUNCATE_TS])
                    .inc();
                self.truncate_ts(&shard).await.transpose()
            }
            Some(CompactionPriority::TrimOverBound) => {
                ENGINE_COMPACTION_TRIGGER_COUNTER
                    .with_label_values(&[COMPACTION_TYPE_TRIM_OVER_BOUND])
                    .inc();
                self.trim_over_bound(&shard).await.transpose()
            }
            Some(CompactionPriority::GcLockFile) => {
                ENGINE_COMPACTION_TRIGGER_COUNTER
                    .with_label_values(&["gc_lock_file"])
                    .inc();
                self.trigger_gc_lock_file(&shard).transpose()
            }
            Some(CompactionPriority::GcExtraFile) => self.trigger_gc_extra_file(&shard).transpose(),
            Some(CompactionPriority::L0ToColumnar) => {
                ENGINE_COMPACTION_TRIGGER_COUNTER
                    .with_label_values(&[COMPACTION_TYPE_L0_TO_COLUMNAR])
                    .inc();
                self.trigger_l0_to_columnar(&shard).await
            }
            Some(CompactionPriority::ColumnarL0 { .. }) => {
                ENGINE_COMPACTION_TRIGGER_COUNTER
                    .with_label_values(&[COMPACTION_TYPE_COLUMNAR_L0])
                    .inc();
                self.trigger_columnar_l0_compaction(&shard).await
            }
            Some(CompactionPriority::ColumnarL1 { .. }) => {
                ENGINE_COMPACTION_TRIGGER_COUNTER
                    .with_label_values(&[COMPACTION_TYPE_COLUMNAR_L1])
                    .inc();
                self.trigger_columnar_l1_compaction(&shard).await
            }
            Some(CompactionPriority::ColumnarL2Gc { schema_version }) => {
                ENGINE_COMPACTION_TRIGGER_COUNTER
                    .with_label_values(&[COMPACTION_TYPE_COLUMNAR_L2_GC])
                    .inc();
                let mut result = self
                    .trigger_columnar_major_compaction_from_col(&shard, schema_version, gc_data)
                    .await;
                if let Some(Ok(cs)) = &mut result {
                    // The level-2 worker marks every rewrite as manual. A GC result
                    // must never acknowledge a concurrent manual request.
                    cs.mut_columnar_compaction()
                        .set_is_manual_major_compaction(false);
                }
                result
            }
            Some(CompactionPriority::ColumnarMajor {
                table_ids_to_add,
                table_ids_to_clear,
                is_manual,
                schema_version,
            }) => {
                if is_manual {
                    ENGINE_COMPACTION_TRIGGER_COUNTER
                        .with_label_values(&[COMPACTION_TYPE_COLUMNAR_MAJOR_FROM_COL])
                        .inc();
                    self.trigger_columnar_major_compaction_from_col(&shard, schema_version, None)
                        .await
                } else {
                    ENGINE_COMPACTION_TRIGGER_COUNTER
                        .with_label_values(&[COMPACTION_TYPE_COLUMNAR_MAJOR_FROM_SST])
                        .inc();
                    self.trigger_columnar_major_compaction_from_sst(
                        &shard,
                        (table_ids_to_add, table_ids_to_clear),
                        schema_version,
                    )
                    .await
                }
            }
            Some(CompactionPriority::ColumnarClear) => {
                ENGINE_COMPACTION_TRIGGER_COUNTER
                    .with_label_values(&[COMPACTION_TYPE_COLUMNAR_CLEAR])
                    .inc();
                self.trigger_remove_columnar_compaction(&shard).await
            }
            Some(CompactionPriority::UpdateVectorIndex {
                table_id,
                index_id,
                col_id,
                rebuild,
                ..
            }) => {
                ENGINE_COMPACTION_TRIGGER_COUNTER
                    .with_label_values(&["update_vector_index"])
                    .inc();
                self.trigger_vector_index_update(&shard, table_id, index_id, col_id, rebuild)
                    .await
            }
            Some(CompactionPriority::FtsCreateL0 {
                col_file_ids,
                active_tracked_indexes,
                snap_version,
            }) => {
                self.trigger_fts_create_l0(
                    &shard,
                    col_file_ids,
                    active_tracked_indexes,
                    snap_version,
                )
                .await
            }
            Some(CompactionPriority::FtsCompactL0) => self.trigger_fts_l0_compact(&shard).await,
            Some(CompactionPriority::FtsCompactL2 { lp_key, file_ids }) => {
                self.trigger_fts_l2_compact(&shard, lp_key, file_ids).await
            }
            Some(CompactionPriority::FtsFullCompactL2 { lp_key, .. }) => {
                self.trigger_fts_l2_full_compact(&shard, lp_key).await
            }
            Some(CompactionPriority::FtsAddIndex { new_indexes }) => {
                self.trigger_fts_add_index(&shard, new_indexes).await
            }
            Some(CompactionPriority::FtsDropIndex { dropped_indexes }) => {
                self.trigger_fts_drop_index(&shard, dropped_indexes)
            }
            Some(CompactionPriority::FtsCleanup {
                l1_file_ids,
                l2_file_ids,
            }) => {
                self.trigger_fts_cleanup(&shard, l1_file_ids, l2_file_ids)
                    .await
            }
            None => {
                info!("Shard {} is not urgent for compaction", tag);
                shard.set_compacting(false);
                None
            }
        };
        (result, columnar_gc_schema)
    }

    pub(crate) fn new_compact_request_with_shard(&self, shard: &Shard) -> CompactionRequest {
        let exported_encryption_key = shard
            .properties
            .get(ENCRYPTION_KEY)
            .unwrap_or_default()
            .to_vec();
        let exported_encryption_meta = shard
            .properties
            .get(ENCRYPTION_META_KEY)
            .unwrap_or_default()
            .to_vec();
        let inner_key_off = shard.get_data().inner_key_off;
        self.new_compact_request(
            shard.engine_id,
            shard.id,
            shard.ver,
            shard.range.clone(),
            inner_key_off,
            exported_encryption_key,
            exported_encryption_meta,
        )
    }

    pub(crate) fn new_compact_request_with_meta(&self, meta: &ShardMeta) -> CompactionRequest {
        let exported_encryption_key = meta
            .properties
            .get(ENCRYPTION_KEY)
            .unwrap_or_default()
            .to_vec();
        let exported_encryption_meta = meta
            .properties
            .get(ENCRYPTION_META_KEY)
            .unwrap_or_default()
            .to_vec();
        self.new_compact_request(
            meta.engine_id,
            meta.id,
            meta.ver,
            meta.range.clone(),
            meta.inner_key_off,
            exported_encryption_key,
            exported_encryption_meta,
        )
    }

    fn new_compact_request(
        &self,
        engine_id: u64,
        shard_id: u64,
        shard_ver: u64,
        range: ShardRange,
        inner_key_off: usize,
        exported_encryption_key: Vec<u8>,
        exported_encryption_meta: Vec<u8>,
    ) -> CompactionRequest {
        CompactionRequest {
            engine_id,
            shard_id,
            shard_ver,
            outer_start: range.outer_start.to_vec(),
            outer_end: range.outer_end.to_vec(),
            inner_key_off,
            file_ids: vec![],
            compaction_tp: CompactionType::Unknown,
            compactor_version: self.opts.compaction_request_version,
            gc_safe_point: self.get_gc_safe_point(range.keyspace_id).into_inner(),
            exported_encryption_key,
            exported_encryption_meta,
            input_size: 0,
            input_files: HashMap::new(),
            min_blob_size: Some(self.opts.blob_table_build_options.min_blob_size),
            blob_id_map: HashMap::new(),
        }
    }

    async fn destroy_range(&self, shard: &Shard) -> Result<Option<pb::ChangeSet>> {
        let del_prefixes = shard.get_del_prefixes();
        if del_prefixes.is_empty() {
            info!(
                "{} Engine::destroy_range: del_prefixes is empty, skip",
                shard.tag()
            );
            return Ok(None);
        }
        let data = shard.get_data();
        let mut direct_destroy_stats = CompactionFileStats::default();
        // Tables that full covered by delete-prefixes.
        let mut deletes = vec![];
        // Tables that partially covered by delete-prefixes.
        let mut overlaps = vec![];
        let mut col_overlaps = vec![];
        let mut total_size = 0;
        for t in &data.l0_tbls {
            if del_prefixes.cover_range(t.smallest(), t.biggest()) {
                direct_destroy_stats.input_kv_from_sst += t.kv_size();
                direct_destroy_stats.input_rows_from_sst += t.entries();
                let mut delete = pb::TableDelete::default();
                delete.set_id(t.id());
                delete.set_level(0);
                delete.set_cf(-1);
                deletes.push(delete);
            } else {
                for bound in del_prefixes.inner_delete_bounds() {
                    if t.has_data_in_bound(bound)? {
                        overlaps.push((t.id(), 0, -1));
                        total_size += t.size();
                        break;
                    }
                }
            }
        }
        for cf in 0..NUM_CFS {
            let scf = data.get_cf(cf);
            for lh in &scf.levels {
                for t in lh.tables.as_slice() {
                    if del_prefixes.cover_range(t.smallest(), t.biggest()) {
                        direct_destroy_stats.input_kv_from_sst += t.kv_size;
                        direct_destroy_stats.input_rows_from_sst += t.entries as u64;
                        let mut delete = pb::TableDelete::default();
                        delete.set_id(t.id());
                        delete.set_level(lh.level as u32);
                        delete.set_cf(cf as i32);
                        deletes.push(delete);
                    } else if t
                        .has_any_overlap_async(del_prefixes.inner_delete_bounds())
                        .await?
                    {
                        overlaps.push((t.id(), lh.level as u32, cf as i32));
                        total_size += t.size();
                    }
                }
            }
        }

        let mut columnar_deletes = vec![];
        for cl in &data.col_levels.levels {
            for t in cl.files.iter() {
                if del_prefixes.cover_range(t.get_smallest(), t.get_biggest()) {
                    direct_destroy_stats.input_kv_from_columnar += t.get_estimated_kv_size() as u64;
                    direct_destroy_stats.input_rows_from_columnar += t.estimated_rows()? as u64;
                    let mut delete = pb::ColumnarDelete::default();
                    delete.set_id(t.id());
                    delete.set_level(cl.level as u32);
                    columnar_deletes.push(delete);
                } else if del_prefixes.inner_delete_bounds().any(|bound| {
                    let start = bound.lower_bound.deref();
                    match decode_table_id(start) {
                        Ok(table_id) => {
                            start.len() == TABLE_PREFIX_LEN + ID_LEN && t.has_table(table_id)
                        }
                        Err(_) => {
                            error!(
                                "{}, can not decode table_id from start key: {:?}",
                                shard.tag(),
                                start
                            );
                            false
                        }
                    }
                }) {
                    col_overlaps.push((t.id(), cl.level as u32));
                    total_size += t.size();
                }
            }
        }

        let fts_pending = collect_fts_destroy_tasks(&data.fts_levels, &del_prefixes);
        total_size += fts_pending.input_bytes;

        info!(
            "{} start destroying range: {:?}", shard.tag(), del_prefixes;
            "destroyed" => deletes.len(),
            "columnar_destroyed" => columnar_deletes.len(),
            "overlaps" => overlaps.len(),
            "columnar_overlaps" => col_overlaps.len(),
            "fts_overlaps" => fts_pending.tasks.len(),
            "fts_destroyed" => fts_pending.total_removal(),
            "input_size" => total_size,
        );

        let need_fts = fts_pending.has_tasks();
        let mut cs = if overlaps.is_empty() && col_overlaps.is_empty() && !need_fts {
            direct_destroy_stats.observe(COMPACTION_TYPE_DESTROY_RANGE);
            let mut cs = pb::ChangeSet::default();
            cs.mut_destroy_range().set_table_deletes(deletes.into());
            cs.mut_destroy_range()
                .set_columnar_deletes(columnar_deletes.into());
            cs
        } else {
            let mut req = self.new_compact_request_with_shard(shard);
            req.file_ids = self
                .id_allocator
                .alloc_id_async(overlaps.len() + col_overlaps.len() + fts_pending.tasks.len())
                .await?;
            let in_place_compaction_type = InPlaceCompaction::DestroyRange(del_prefixes.marshal());
            let in_place_compaction = InPlaceCompactionCtx {
                file_ids: overlaps,
                col_file_ids: col_overlaps,
                block_size: self.opts.table_builder_options.block_size,
                columnar_build_opts: self.opts.columnar_build_options,
                schema_file_id: data.schema_file.as_ref().map(|f| f.get_file_id()),
                columnar_table_ids: data.get_columnar_table_ids_in_schema(),
                fts_tasks: fts_pending.tasks.clone(),
                fts_packed_build_opts: PackedFileBuilderOptions::default(),
                fts_dedicated_build_opts: DedicatedFileBuilderOptions::default(),
                spec: in_place_compaction_type,
            };
            req.input_size = total_size;
            req.compaction_tp = CompactionType::InPlaceWithColumnar(in_place_compaction);
            let mut cs = self.comp_client.compact(req).await?;
            direct_destroy_stats.observe(COMPACTION_TYPE_DESTROY_RANGE);
            let dr = cs.mut_destroy_range();
            deletes.extend(dr.take_table_deletes().into_iter());
            columnar_deletes.extend(dr.take_columnar_deletes().into_iter());
            dr.set_table_deletes(deletes.into());
            dr.set_columnar_deletes(columnar_deletes.into());
            cs
        };
        patch_remove_to_fts_update(&mut cs, &fts_pending);

        cs.set_shard_id(shard.id);
        cs.set_shard_ver(shard.ver);
        cs.set_property_key(DEL_PREFIXES_KEY.to_string());
        cs.set_property_value(del_prefixes.marshal());
        cs.mut_destroy_range()
            .set_clear_keyspace(del_prefixes.covers_keyspace_shard(&shard.range));
        Ok(Some(cs))
    }

    pub(crate) async fn truncate_ts(&self, shard: &Shard) -> Result<Option<pb::ChangeSet>> {
        self.truncate_with_ts(shard, shard.get_truncate_ts().unwrap())
            .await
    }

    // Also used by keyspace restore
    pub async fn truncate_with_ts(
        &self,
        shard: &Shard,
        truncate_ts: u64,
    ) -> Result<Option<pb::ChangeSet>> {
        let data = shard.get_data();
        // TODO: record min_ts to directly delete a SSTable.

        let mut overlaps = vec![];
        let mut col_overlaps = vec![];
        let mut total_size = 0;
        for t in &data.l0_tbls {
            if truncate_ts < t.max_ts() {
                overlaps.push((t.id(), 0, -1));
                total_size += t.size();
            }
        }
        data.for_each_level(|cf, lh| {
            for t in lh.tables.iter() {
                if truncate_ts < t.max_ts {
                    overlaps.push((t.id(), lh.level as u32, cf as i32));
                    total_size += t.size();
                }
            }
            false
        });

        data.for_each_columnar_level(|cl| {
            for t in cl.files.iter() {
                if truncate_ts < t.get_max_version() {
                    col_overlaps.push((t.id(), cl.level as u32));
                    total_size += t.size();
                }
            }
            false
        });

        let fts_pending = collect_fts_truncate_tasks(&data.fts_levels);
        total_size += fts_pending.input_bytes;

        info!(
            "{} start truncate ts", shard.tag();
            "truncate_ts" => truncate_ts,
            "overlaps" => overlaps.len(),
            "col_overlaps" => col_overlaps.len(),
            "fts_overlaps" => fts_pending.tasks.len(),
            "input_size" => total_size,
        );

        let need_fts = fts_pending.has_tasks();
        let mut cs = if overlaps.is_empty() && col_overlaps.is_empty() && !need_fts {
            let mut cs = pb::ChangeSet::default();
            // Must `set_truncate_ts` for checking the type of ChangeSet properly.
            cs.set_truncate_ts(pb::TableChange::default());
            cs
        } else {
            let mut req = self.new_compact_request_with_shard(shard);
            req.file_ids = self
                .id_allocator
                .alloc_id_async(overlaps.len() + col_overlaps.len() + fts_pending.tasks.len())
                .await?;
            let in_place_compaction = InPlaceCompaction::TruncateTs(truncate_ts);
            let in_place_compaction_ctx = InPlaceCompactionCtx {
                file_ids: overlaps,
                col_file_ids: col_overlaps,
                block_size: self.opts.table_builder_options.block_size,
                columnar_build_opts: self.opts.columnar_build_options,
                schema_file_id: data.schema_file.as_ref().map(|f| f.get_file_id()),
                columnar_table_ids: data.get_columnar_table_ids_in_schema(),
                fts_tasks: fts_pending.tasks.clone(),
                fts_packed_build_opts: PackedFileBuilderOptions::default(),
                fts_dedicated_build_opts: DedicatedFileBuilderOptions::default(),
                spec: in_place_compaction,
            };
            req.input_size = total_size;
            req.compaction_tp = CompactionType::InPlaceWithColumnar(in_place_compaction_ctx);
            self.comp_client.compact(req).await?
        };
        patch_remove_to_fts_update(&mut cs, &fts_pending);

        cs.set_shard_id(shard.id);
        cs.set_shard_ver(shard.ver);
        Ok(Some(cs))
    }

    async fn trim_over_bound(&self, shard: &Shard) -> Result<Option<pb::ChangeSet>> {
        let data = shard.get_data();
        if !shard.get_trim_over_bound() {
            // `data.trim_over_bound is possible to be false.
            // See https://github.com/tidbcloud/cloud-storage-engine/issues/663.
            info!(
                "{} shard.data.trim_over_bound is false, skip trim_over_bound",
                shard.tag()
            );
            return Ok(None);
        }

        // Tables that are entirely over bound.
        let mut deletes = vec![];
        // Tables that are partially over bound.
        let mut overlaps = vec![];
        let mut col_overlaps = vec![];
        let mut total_size = 0;
        let mut direct_destroy_stats = CompactionFileStats::default();
        let shard_bound = shard.data_bound();
        for t in &data.l0_tbls {
            let table_bound = t.data_bound();
            if !shard_bound.overlap_bound(table_bound) {
                direct_destroy_stats.input_kv_from_sst += t.kv_size();
                direct_destroy_stats.input_rows_from_sst += t.entries();
                let mut delete = pb::TableDelete::default();
                delete.set_id(t.id());
                delete.set_level(0);
                delete.set_cf(-1);
                deletes.push(delete);
            } else if !shard_bound.contains_bound(table_bound) {
                overlaps.push((t.id(), 0, -1));
                total_size += t.size();
            }
        }
        data.for_each_level(|cf, lh| {
            for t in lh.tables.iter() {
                let table_bound = t.data_bound();
                if !shard_bound.overlap_bound(table_bound) {
                    direct_destroy_stats.input_kv_from_sst += t.kv_size;
                    direct_destroy_stats.input_rows_from_sst += t.entries as u64;
                    let mut delete = pb::TableDelete::default();
                    delete.set_id(t.id());
                    delete.set_level(lh.level as u32);
                    delete.set_cf(cf as i32);
                    deletes.push(delete);
                } else if !shard_bound.contains_bound(table_bound) {
                    overlaps.push((t.id(), lh.level as u32, cf as i32));
                    total_size += t.size();
                }
            }
            false
        });
        let mut columnar_deletes = vec![];
        for cl in &data.col_levels.levels {
            for t in cl.files.iter() {
                let table_bound = t.data_bound();
                if !shard_bound.overlap_bound(table_bound) {
                    // -----smallest-----biggest-----[start----------end)
                    // [start----------end)-----smallest-----biggest-----
                    direct_destroy_stats.input_kv_from_columnar += t.get_estimated_kv_size() as u64;
                    direct_destroy_stats.input_rows_from_columnar += t.estimated_rows()? as u64;
                    let mut delete = pb::ColumnarDelete::default();
                    delete.set_id(t.id());
                    delete.set_level(cl.level as u32);
                    columnar_deletes.push(delete);
                } else if !shard_bound.contains_bound(table_bound) {
                    col_overlaps.push((t.id(), cl.level as u32));
                    total_size += t.size();
                }
            }
        }

        let fts_pending = collect_fts_trim_overbound_tasks(&data.fts_levels, shard_bound);
        total_size += fts_pending.input_bytes;

        info!(
            "{} start trim_over_bound", shard.tag();
            "destroyed" => deletes.len(),
            "col_destroyed" => columnar_deletes.len(),
            "overlaps" => overlaps.len(),
            "col_overlaps" => col_overlaps.len(),
            "fts_overlaps" => fts_pending.tasks.len(),
            "fts_destroyed" => fts_pending.total_removal(),
            "input_size" => total_size,
        );

        let need_fts = fts_pending.has_tasks();
        let mut cs = if overlaps.is_empty() && col_overlaps.is_empty() && !need_fts {
            direct_destroy_stats.observe(COMPACTION_TYPE_TRIM_OVER_BOUND);
            let mut cs = pb::ChangeSet::default();
            cs.mut_trim_over_bound().set_table_deletes(deletes.into());
            cs.mut_trim_over_bound()
                .set_columnar_deletes(columnar_deletes.into());
            cs
        } else {
            let mut req = self.new_compact_request_with_shard(shard);
            req.file_ids = self
                .id_allocator
                .alloc_id_async(overlaps.len() + col_overlaps.len() + fts_pending.tasks.len())
                .await?;
            let inplace_compaction = InPlaceCompactionCtx {
                file_ids: overlaps,
                col_file_ids: col_overlaps,
                block_size: self.opts.table_builder_options.block_size,
                columnar_build_opts: self.opts.columnar_build_options,
                schema_file_id: data.schema_file.as_ref().map(|f| f.get_file_id()),
                columnar_table_ids: data.get_columnar_table_ids_in_schema(),
                fts_tasks: fts_pending.tasks.clone(),
                fts_packed_build_opts: PackedFileBuilderOptions::default(),
                fts_dedicated_build_opts: DedicatedFileBuilderOptions::default(),
                spec: InPlaceCompaction::TrimOverBound,
            };
            req.input_size = total_size;
            req.compaction_tp = CompactionType::InPlaceWithColumnar(inplace_compaction);
            let mut cs = self.comp_client.compact(req).await?;
            direct_destroy_stats.observe(COMPACTION_TYPE_TRIM_OVER_BOUND);
            let tc = cs.mut_trim_over_bound();
            deletes.extend(tc.take_table_deletes().into_iter());
            columnar_deletes.extend(tc.take_columnar_deletes().into_iter());
            tc.set_table_deletes(deletes.into());
            tc.set_columnar_deletes(columnar_deletes.into());
            cs
        };
        patch_remove_to_fts_update(&mut cs, &fts_pending);

        cs.set_shard_id(shard.id);
        cs.set_shard_ver(shard.ver);
        cs.set_property_key(TRIM_OVER_BOUND.to_string());
        cs.set_property_value(TRIM_OVER_BOUND_DISABLE.to_vec());

        Ok(Some(cs))
    }

    pub async fn trim_over_bound_by_meta(&self, meta: &ShardMeta) -> Result<pb::ChangeSet> {
        // Tables that are entirely over bound.
        let mut deletes = vec![];
        let mut columnar_deletes = vec![];
        // Tables that are partially over bound.
        let mut over_bounds = vec![];
        let mut col_over_bounds = vec![];
        let mut total_size = 0;
        for (&id, f) in &meta.files {
            let shard_bound = meta.range.data_bound();
            let file_bound = f.data_bound();
            if !shard_bound.overlap_bound(file_bound) {
                if f.is_columnar_file() {
                    let mut columnar_delete = pb::ColumnarDelete::default();
                    columnar_delete.set_id(id);
                    columnar_delete.set_level(f.level as u32);
                    columnar_deletes.push(columnar_delete);
                } else {
                    let mut delete = pb::TableDelete::default();
                    delete.set_id(id);
                    delete.set_level(f.level as u32);
                    delete.set_cf(f.cf as i32);
                    deletes.push(delete);
                }
            } else if !shard_bound.contains_bound(file_bound) {
                if f.is_columnar_file() {
                    col_over_bounds.push((id, f.level as u32));
                } else {
                    over_bounds.push((id, f.level as u32, f.cf as i32));
                }
                total_size += if f.is_l0_sst_with_size() {
                    f.l0_size
                } else {
                    debug_assert!(f.table_meta_off > 0, "f: {:?}", f);
                    f.table_meta_off
                } as u64;
            }
        }

        debug!(
            "{}:{} start trim_over_bound_by_meta", meta.id, meta.ver;
            "destroyed" => deletes.len(),
            "col_destroyed" => columnar_deletes.len(),
            "overlaps" => over_bounds.len(),
            "col_overlaps" => col_over_bounds.len(),
            "input_size" => total_size,
        );

        let mut res_cs = if over_bounds.is_empty() && col_over_bounds.is_empty() {
            let mut cs = pb::ChangeSet::default();
            if !deletes.is_empty() {
                cs.mut_trim_over_bound().set_table_deletes(deletes.into());
            }
            if !columnar_deletes.is_empty() {
                cs.mut_trim_over_bound()
                    .set_columnar_deletes(columnar_deletes.into());
            }
            cs
        } else {
            let mut req = self.new_compact_request_with_meta(meta);
            req.file_ids = self.id_allocator.alloc_id_async(over_bounds.len()).await?;
            let mut columnar_table_ids = meta.columnar_table_ids.clone();
            columnar_table_ids.sort();
            let in_place_compaction_ctx = InPlaceCompactionCtx {
                file_ids: over_bounds,
                col_file_ids: col_over_bounds,
                block_size: self.opts.table_builder_options.block_size,
                columnar_build_opts: self.opts.columnar_build_options,
                schema_file_id: Some(meta.schema.file_id()),
                columnar_table_ids,
                fts_tasks: Vec::new(),
                fts_packed_build_opts: PackedFileBuilderOptions::default(),
                fts_dedicated_build_opts: DedicatedFileBuilderOptions::default(),
                spec: InPlaceCompaction::TrimOverBound,
            };
            req.input_size = total_size;
            req.compaction_tp = CompactionType::InPlaceWithColumnar(in_place_compaction_ctx);
            let mut cs = self.comp_client.compact(req).await?;
            let tc = cs.mut_trim_over_bound();
            deletes.extend(tc.take_table_deletes().into_iter());
            columnar_deletes.extend(tc.take_columnar_deletes().into_iter());
            tc.set_table_deletes(deletes.into());
            tc.set_columnar_deletes(columnar_deletes.into());
            cs
        };
        res_cs.set_shard_id(meta.id);
        res_cs.set_shard_ver(meta.ver);
        res_cs.set_property_key(TRIM_OVER_BOUND.to_string());
        res_cs.set_property_value(TRIM_OVER_BOUND_DISABLE.to_vec());
        Ok(res_cs)
    }

    pub(crate) fn trigger_gc_lock_file(&self, shard: &Shard) -> Result<Option<pb::ChangeSet>> {
        if !shard.get_initial_flushed() {
            // For commit merge, the persisted_version may increased by source region and do
            // not ensure that all the commit entry for the lock files has been flushed.
            return Ok(None);
        }
        let safe_ts = self.get_gc_safe_point(shard.keyspace_id).into_inner();
        let data = shard.get_data();
        let lock_cf_files = data.get_cf(LOCK_CF);
        let mut pending_gc_lock_files = vec![];
        let lvl2 = lock_cf_files.get_level(2);
        for tbl in lvl2.tables.iter() {
            if tbl.get_max_lock_ts() < safe_ts {
                pending_gc_lock_files.push(tbl.id());
            }
        }
        if pending_gc_lock_files.len() == lvl2.tables.len() {
            // All level 2 lock files can be deleted, so we can safely check level 1.
            // otherwise, gc level 1 tombstone may cause some level 2 lock reappear.
            let lvl1 = lock_cf_files.get_level(1);
            for tbl in lvl1.tables.iter() {
                if tbl.get_max_lock_ts() < safe_ts {
                    pending_gc_lock_files.push(tbl.id());
                }
            }
        }
        let tag = shard.tag();
        let mut ready_gc_lock_files = vec![];
        if data.all_persisted() {
            ready_gc_lock_files = pending_gc_lock_files;
        } else {
            let mem_max_snap_ver = data
                .mem_tbls
                .iter()
                .map(|m| m.get_snap_version())
                .max()
                .unwrap_or_default();
            let new_snap_version = mem_max_snap_ver.max(data.persisted_version);
            let mut guard = shard.pending_ops.wl();
            for gc_lock_cf_file in pending_gc_lock_files {
                match guard.gc_lock_files.entry(gc_lock_cf_file) {
                    Entry::Occupied(old_file) => {
                        if *old_file.get() < data.persisted_version {
                            // The shard has been flushed after the lock file added to the pending
                            // gc list. It will not be used for recovery, so we can safely remove
                            // it.
                            ready_gc_lock_files.push(gc_lock_cf_file);
                            info!("{} add new ready {}", tag, gc_lock_cf_file);
                            old_file.remove();
                        }
                    }
                    Entry::Vacant(e) => {
                        info!("{} add new pending {}", tag, gc_lock_cf_file);
                        e.insert(new_snap_version);
                    }
                }
            }
        }
        if ready_gc_lock_files.is_empty() {
            return Ok(None);
        }
        let mut cs = new_change_set(shard.id, shard.ver);
        let comp = cs.mut_compaction();
        comp.cf = LOCK_CF as i32;
        comp.level = 1;
        let mut gc_count = 0;
        let lock_cf = &data.cfs[LOCK_CF];
        for lvl in &lock_cf.levels {
            for tbl in lvl.tables.iter() {
                if ready_gc_lock_files.contains(&tbl.id()) {
                    if lvl.level == 1 {
                        comp.mut_top_deletes().push(tbl.id());
                    } else {
                        comp.mut_bottom_deletes().push(tbl.id());
                    }
                    gc_count += 1;
                }
            }
        }
        if gc_count == 0 {
            return Ok(None);
        }
        info!("{} trigger gc lock file {:?}", tag, cs);
        Ok(Some(cs))
    }

    pub(crate) fn trigger_gc_extra_file(&self, shard: &Shard) -> Result<Option<pb::ChangeSet>> {
        let data = shard.get_data();
        let safe_ts = self.get_gc_safe_point(shard.keyspace_id).into_inner();
        let mut cs = new_change_set(shard.id, shard.ver);
        let comp = cs.mut_compaction();
        comp.cf = EXTRA_CF as i32;
        comp.level = 1;
        let extra_cf = &data.cfs[EXTRA_CF];
        let extra_level = extra_cf.get_level(1);
        for tbl in extra_level.tables.iter() {
            if tbl.max_ts < safe_ts {
                comp.mut_top_deletes().push(tbl.id());
            }
        }
        if comp.get_top_deletes().is_empty() {
            info!("{} no extra files to gc", shard.tag());
            return Ok(None);
        }
        Ok(Some(cs))
    }

    /// Pick the L0 input set for a file-level GC-driven L0 compaction: the
    /// candidate's transitive overlap set.
    /// Returns older-first indices, or `None` if the candidate
    /// disappeared, is unconverted, or an unconverted L0 overlaps the
    /// set (race-safe; a later tick retries after conversion).
    pub(crate) fn pick_candidate_l0_input_indices(
        data: &ShardData,
        candidate_id: u64,
        unconverted_l0s: &HashSet<u64>,
        tag: ShardTag,
    ) -> Option<Vec<usize>> {
        let candidate_idx = data.l0_tbls.iter().position(|l| l.id() == candidate_id)?;
        if unconverted_l0s.contains(&candidate_id) {
            info!(
                "{} file-level gc L0 candidate {} is unconverted, skip",
                tag, candidate_id
            );
            return None;
        }
        let in_set = Self::l0_transitive_overlap_set(data, candidate_idx, unconverted_l0s, tag)?;
        // Older tables must be compacted to L1 first.
        let mut indices: Vec<usize> = in_set.into_iter().collect();
        indices.sort_unstable();
        Some(indices)
    }

    /// Iteratively add any L0 overlapping the set's union bounds:
    /// over-includes, never under-includes. An unconverted L0 overlapping
    /// the bounds defers the pick (`None`) — leaving it out would strand
    /// its versions of shared keys in L0, where point reads hit them
    /// before the compacted output.
    fn l0_transitive_overlap_set(
        data: &ShardData,
        candidate_idx: usize,
        unconverted_l0s: &HashSet<u64>,
        tag: ShardTag,
    ) -> Option<HashSet<usize>> {
        let mut in_set: HashSet<usize> = HashSet::new();
        in_set.insert(candidate_idx);
        let mut lo: Vec<u8> = (*data.l0_tbls[candidate_idx].smallest()).to_vec();
        let mut hi: Vec<u8> = (*data.l0_tbls[candidate_idx].biggest()).to_vec();
        // Fixed-point over the L0 set: each pass adds >=1 file or stops, so it
        // runs at most l0_tbls.len() times (bounded by the L0 stall threshold),
        // each pass scanning all L0s -- O(n^2) on a small n.
        loop {
            let mut added = false;
            for (i, l0) in data.l0_tbls.iter().enumerate() {
                if in_set.contains(&i) {
                    continue;
                }
                let l0_lo: &[u8] = &l0.smallest();
                let l0_hi: &[u8] = &l0.biggest();
                if l0_hi < lo.as_slice() || l0_lo > hi.as_slice() {
                    continue;
                }
                if unconverted_l0s.contains(&l0.id()) {
                    info!(
                        "{} unconverted L0 {} overlaps candidate overlap set, defer until converted",
                        tag,
                        l0.id(),
                    );
                    return None;
                }
                in_set.insert(i);
                if l0_lo < lo.as_slice() {
                    lo = l0_lo.to_vec();
                }
                if l0_hi > hi.as_slice() {
                    hi = l0_hi.to_vec();
                }
                added = true;
            }
            if !added {
                break;
            }
        }
        Some(in_set)
    }

    /// Decide which L0 tables to compact: candidate-scoped for file-level GC
    /// triggers, otherwise the existing all-L0 path.
    fn select_l0_input_indices(
        data: &ShardData,
        candidate: Option<u64>,
        unconverted_l0s: &HashSet<u64>,
        tag: ShardTag,
    ) -> Option<Vec<usize>> {
        if let Some(candidate_id) = candidate {
            return Self::pick_candidate_l0_input_indices(data, candidate_id, unconverted_l0s, tag);
        }
        // Reversely iterate to ensure that older tables are compacted to L1 first.
        // When any L0 table will not be compacted, we should stop the iteration.
        // TODO: continue to choose newer L0 tables which have not overlapping with
        // older ones.
        let mut indices: Vec<usize> = Vec::with_capacity(data.l0_tbls.len());
        for (i, l0) in data.l0_tbls.iter().enumerate().rev() {
            // Skip unconverted l0s.
            // After region merge there may have l0s with l0.version() <
            // columnar_snap_version already converted exists and will not be added
            // to unconverted_l0s. So we need check the unconverted_l0s.
            if unconverted_l0s.contains(&l0.id()) {
                info!("{} skip unconverted l0 {}", tag, l0.id());
                break;
            }
            indices.push(i);
        }
        if indices.is_empty() {
            info!(
                "{} trigger_l0_compaction, none l0 table after filtering",
                tag
            );
            return None;
        }
        indices.reverse();
        Some(indices)
    }

    pub(crate) async fn trigger_l0_compaction(
        &self,
        shard: &Shard,
        candidate: Option<u64>,
        size_triggered: bool,
    ) -> Option<Result<pb::ChangeSet>> {
        let tag = shard.tag();
        let data = shard.get_data();
        if data.l0_tbls.is_empty() {
            info!("{} zero L0 tables", tag);
            return None;
        }
        // Adopt the metadata-only move-down for a size-driven trigger, or a
        // file-GC trigger whose candidate is in the moved set. Rewriting a
        // movable file is wasted: l0_compact keeps every tombstone either
        // way, and a deeper L1Plus compaction drops them, so take the move.
        if let Some(res) = self.try_move_down_l0(shard, &data) {
            let candidate_moved =
                candidate.is_none_or(|id| res.get_compaction().get_top_deletes().contains(&id));
            if candidate_moved {
                info!("{} move down l0", tag);
                return Some(Ok(res));
            }
            // Candidate not movable (multi-CF, older overlap below, or L1
            // overlap): discard the move-down and rewrite it instead.
        }
        let unconverted_l0s: HashSet<u64> = data.get_unconverted_l0s().iter().cloned().collect();
        let l0_input_indices =
            Self::select_l0_input_indices(&data, candidate, &unconverted_l0s, tag)?;

        let mut req = self.new_compact_request_with_shard(shard);
        let mut l0_tbls: Vec<u64> = Vec::with_capacity(l0_input_indices.len());
        let mut multi_cfs_l1_tbls = vec![];
        let mut total_size = 0u64;
        let mut estimated_blob_size = 0u64;
        let min_blob_size = self.opts.blob_table_build_options.min_blob_size;
        let first_input = &data.l0_tbls[l0_input_indices[0]];
        let mut smallest = first_input.smallest();
        let mut biggest = first_input.biggest();
        for &i in &l0_input_indices {
            let l0 = &data.l0_tbls[i];
            if smallest > l0.smallest() {
                smallest = l0.smallest();
            }
            if biggest < l0.biggest() {
                biggest = l0.biggest();
            }
            l0_tbls.push(l0.id());
            req.input_files
                .insert(l0.id(), FileMeta::from_l0_table(&l0.to_l0_create()));
            if let Some(tbl) = l0.get_cf(WRITE_CF) {
                estimated_blob_size += estimate_blob_size(tbl, min_blob_size);
            }
            total_size += l0.size();
        }

        let max_table_size = self.opts.table_builder_options.max_table_size;
        for cf in 0..NUM_CFS {
            let lh = data.get_cf(cf).get_level(1);
            let num_small_tables = lh
                .tables
                .iter()
                .filter(|t| is_small_table(t, max_table_size))
                .count();
            let mut l1_tbls = vec![];
            for tbl in lh.tables.as_slice() {
                let non_overlapping = tbl.biggest() < smallest || tbl.smallest() > biggest;
                // Do not skip if there are too many small L1 tables, so that they
                // are merged.
                if num_small_tables < MAX_SKIP_L1_TABLES && non_overlapping {
                    info!(
                        "{} skip L1 table {} for L0 compaction, tbl smallest {:?}, tbl biggest {:?}, L0 smallest {:?}, L0 biggest {:?}",
                        tag,
                        tbl.id(),
                        tbl.smallest(),
                        tbl.biggest(),
                        smallest,
                        biggest,
                    );
                    continue;
                }
                l1_tbls.push(tbl.id());
                req.input_files
                    .insert(tbl.id(), FileMeta::from_table(&tbl.to_table_create(cf, 1)));
                total_size += tbl.size();
                if cf == WRITE_CF {
                    estimated_blob_size += estimate_blob_size(tbl, min_blob_size);
                }
            }
            multi_cfs_l1_tbls.push(l1_tbls);
        }
        let sst_config = self.opts.table_builder_options;

        // Only opt-in users will use blob store.
        let bt_config = self.get_blob_table_build_options_for_inputs(shard, estimated_blob_size);
        let estimated_num_files = total_size as usize
            / bt_config.map_or(sst_config.max_table_size, |c| {
                std::cmp::min(c.max_blob_table_size, sst_config.max_table_size)
            });
        try_set_alloc_ids_for_request!(
            &mut req,
            self.id_allocator,
            l0_tbls.len() + multi_cfs_l1_tbls.len(),
            estimated_num_files
        );
        let l0_compaction = L0Compaction {
            gc_safe_point: self.get_gc_safe_point(shard.keyspace_id).into_inner(),
            l0_tables: l0_tbls,
            multi_cf_l1_tables: multi_cfs_l1_tbls,
            sst_config,
            bt_config,
            metrics_type: l0_compaction_metrics_type(candidate).to_string(),
        };
        req.input_size = total_size;
        req.compaction_tp = CompactionType::L0(l0_compaction);
        info!("{} start compact L0", tag; "input_size" => total_size);
        Some(self.compact_row_files(shard, req, size_triggered).await)
    }

    // A size-triggered job can still pick a file shared across a split boundary.
    // Raft IO fairness uses size_driven_rewrite to identify candidates for
    // cross-peer reordering. Set it only for physical rewrites within this shard.
    async fn compact_row_files(
        &self,
        shard: &Shard,
        req: CompactionRequest,
        size_triggered: bool,
    ) -> Result<pb::ChangeSet> {
        let independent = size_triggered && req.has_shard_local_row_inputs(shard.data_bound());
        let mut cs = self.comp_client.compact(req).await?;
        if cs.has_compaction() {
            cs.mut_compaction().set_size_driven_rewrite(independent);
        }
        Ok(cs)
    }

    fn try_move_down_l0(&self, shard: &Shard, shard_data: &ShardData) -> Option<pb::ChangeSet> {
        if !shard_data.l0_tbls.iter().any(|l0| l0.is_write_cf_only()) {
            return None;
        }
        let mut move_down_l0s = vec![];
        let tag = shard.tag();
        let bt_config = self.get_blob_table_build_options_or_none(shard);
        let unconverted_l0s: HashSet<u64> =
            shard_data.get_unconverted_l0s().iter().cloned().collect();
        for (i, l0_tbl) in shard_data.l0_tbls.iter().enumerate() {
            if !l0_tbl.is_write_cf_only() {
                continue;
            }
            // Avoid unconverted l0s compaction.
            if unconverted_l0s.contains(&l0_tbl.id()) {
                info!("{} skip unconverted l0 {}", tag, l0_tbl.id());
                continue;
            }
            let l0_write_cf_tbl = l0_tbl.get_cf(WRITE_CF).as_ref().unwrap();
            // A moved-down table keeps its large values inline until some L1+
            // compaction happens to rewrite it, so compact it now instead.
            if bt_config.is_some_and(|c| {
                estimate_blob_size(l0_write_cf_tbl, c.min_blob_size)
                    >= c.target_blob_table_size as u64
            }) {
                continue;
            }
            let l0_write_cf_bound = l0_write_cf_tbl.data_bound();
            let overlap_below_l0 = shard_data.l0_tbls[i + 1..].iter().any(|below_l0| {
                if let Some(below_write_cf) = below_l0.get_cf(WRITE_CF) {
                    return below_write_cf.data_bound().overlap_bound(l0_write_cf_bound);
                }
                false
            });
            if overlap_below_l0 {
                continue;
            }
            let l1 = shard_data.cfs[WRITE_CF].get_level(1);
            if l0_write_cf_bound
                .find_overlap(l1.tables.as_slice(), true)
                .is_some()
            {
                continue;
            }
            move_down_l0s.push(l0_write_cf_tbl.to_table_create(WRITE_CF, 1));
        }
        if move_down_l0s.is_empty() {
            info!("{} no l0 to move down", tag);
            return None;
        }
        let mut cs = new_change_set(shard.id, shard.ver);
        let comp = cs.mut_compaction();
        comp.set_cf(-1);
        comp.set_level(0);
        comp.set_top_deletes(
            move_down_l0s
                .iter()
                .map(|tbl_create| tbl_create.id)
                .collect(),
        );
        comp.set_table_creates(move_down_l0s.into());
        Some(cs)
    }

    async fn trigger_l1_plus_compaction(
        &self,
        shard: &Shard,
        cf: isize,
        level: usize,
        file_gc: bool,
    ) -> Option<Result<pb::ChangeSet>> {
        let tag = shard.tag();
        let data = shard.get_data();
        let scf = data.get_cf(cf as usize);
        let bottommost_level = scf.levels.last().unwrap().level;
        // A bottommost-level pick rewrites in place: there is no lower level, so
        // the pick runs against an empty lower set and the request routes
        // the picked files through the bottom slot (see the encoding below).
        let is_bottommost_level = level == bottommost_level;
        if is_bottommost_level && !file_gc {
            // Size-driven priorities never target the bottommost level; bail
            // instead of indexing past the level vector.
            error!(
                "{} skip size-driven L{} CF{} at bottommost level",
                tag, level, cf
            );
            return None;
        }
        let upper_level = &scf.levels[level - 1];
        if upper_level.tables.is_empty() {
            info!("{} no upper level {} table", tag, level - 1);
            return None;
        }
        let lower_tables = scf.next_level_tables(level);
        let shard_bound = shard.data_bound();
        let upper_level_bound = upper_level.get_data_bound().unwrap();
        let upper_level_candidates = if file_gc {
            // `find_file_gc_candidate_level` scans every table with no
            // shard-bound filter, so it can flag this level on an in-bound
            // interior file. Collapsing to the boundary file would hide that
            // candidate and leave it unreclaimed, so pass the full set on;
            // `pick_file_gc_l1_plus_input` then drops any file that does not qualify.
            upper_level.tables.clone()
        } else if !shard_bound.contains_bound(upper_level_bound) {
            if upper_level.tables.first().unwrap().smallest() < shard_bound.lower_bound {
                Arc::new(vec![upper_level.tables.first().unwrap().clone()])
            } else {
                Arc::new(vec![upper_level.tables.last().unwrap().clone()])
            }
        } else {
            upper_level.tables.clone()
        };

        // Fork on trigger source so the size-driven pick keeps its
        // max-ratio semantics.
        let (mut pick, expand_neighbors) = if file_gc {
            self.pick_file_gc_l1_plus_input(shard, scf, tag, cf, level)?
        } else {
            let pick =
                Self::pick_max_ratio_l1_plus_input(&upper_level_candidates, lower_tables, tag)?;
            (pick, true)
        };
        let trigger_kind = if file_gc { "file_gc" } else { "size" };
        // Skip the expansion for the in-place pick: with no lower tables its
        // ratio test degenerates and would swallow the whole level. One
        // reclaimable candidate per trigger is enough — the tick re-triggers.
        if !is_bottommost_level && expand_neighbors {
            Self::expand_l1_plus_input(
                &mut pick,
                &upper_level_candidates,
                lower_tables,
                file_gc,
                MAX_COMPACTION_EXPAND_SIZE,
            );
        }
        let L1PlusInputPick {
            upper_left_idx,
            upper_right_idx,
            upper_size,
            lower_left_idx,
            lower_right_idx,
            lower_size,
            ..
        } = pick;
        let upper_tables = &upper_level_candidates[upper_left_idx..upper_right_idx];
        let lower_tables = &lower_tables[lower_left_idx..lower_right_idx];
        let upper_level_table_ids: Vec<_> = upper_tables.iter().map(|t| t.id()).collect();
        let lower_level_table_ids: Vec<_> = lower_tables.iter().map(|t| t.id()).collect();
        // A file-level GC pick above `bottommost_level - 1` takes the
        // metadata-only move-down: the moved file stays inside the tick's
        // scan range and is re-picked one level lower on the next trigger.
        // From `bottommost_level - 1` down, move-down would only defer the drop
        // to a later bottommost-level in-place rewrite, so rewrite right away to
        // drop the reclaimable data in one pass.
        let move_down_allowed = level + 1 < bottommost_level;
        if lower_level_table_ids.is_empty()
            && cf as usize == WRITE_CF
            && (!file_gc || move_down_allowed)
        {
            info!("move down L{} CF{} for {}", level, cf, tag);
            // Move down. only write CF benefits from this optimization.
            let mut comp = pb::Compaction::new();
            comp.set_cf(cf as i32);
            comp.set_level(level as u32);
            comp.set_top_deletes(upper_level_table_ids);
            let tbl_creates = upper_tables
                .iter()
                .map(|top_tbl| top_tbl.to_table_create(cf as usize, level + 1))
                .collect::<Vec<_>>();
            comp.set_table_creates(tbl_creates.into());
            let mut cs = new_change_set(shard.id, shard.ver);
            cs.set_compaction(comp);
            return Some(Ok(cs));
        }
        let bt_config = if cf as usize == WRITE_CF {
            let min_blob_size = self.opts.blob_table_build_options.min_blob_size;
            let estimated_blob_size = upper_tables
                .iter()
                .chain(lower_tables)
                .map(|t| estimate_blob_size(t, min_blob_size))
                .sum();
            self.get_blob_table_build_options_for_inputs(shard, estimated_blob_size)
        } else {
            None
        };
        let mut req = self.new_compact_request_with_shard(shard);
        // Attach before the bottommost remap below: that remap only changes which
        // wire slot an id goes into, so `FileMeta.level` must stay the table's real
        // level, which is what `can_use_ia()` tests. `upper_level` is
        // `scf.levels[level - 1]`, which holds level `level`.
        for tbl in upper_tables {
            req.input_files.insert(
                tbl.id(),
                FileMeta::from_table(&tbl.to_table_create(cf as usize, level)),
            );
        }
        for tbl in lower_tables {
            req.input_files.insert(
                tbl.id(),
                FileMeta::from_table(&tbl.to_table_create(cf as usize, level + 1)),
            );
        }
        let sst_config = self.opts.table_builder_options;
        let estimated_num_files = (upper_size + lower_size) as usize / sst_config.max_table_size;
        try_set_alloc_ids_for_request!(
            &mut req,
            self.id_allocator,
            upper_level_table_ids.len() + lower_level_table_ids.len(),
            estimated_num_files
        );
        // The in-place rewrite reuses the plain L1Plus wire format: an empty
        // upper set merged with the picked files in the bottom slot makes
        // the compactor write the output back to the bottommost level
        // (`level - 1 + 1`) and the apply path delete the inputs from it —
        // no compactor, apply, or meta changes, and older remote compactors
        // handle the request as-is.
        let (req_level, req_upper_ids, req_lower_ids) = if is_bottommost_level {
            (level - 1, vec![], upper_level_table_ids)
        } else {
            (level, upper_level_table_ids, lower_level_table_ids)
        };
        let l1_plus: L1PlusCompaction = L1PlusCompaction {
            cf,
            level: req_level,
            gc_safe_point: self.get_gc_safe_point(shard.keyspace_id).into_inner(),
            keep_latest_obsolete_tombstone: scf.has_overlap_below_inputs(
                level,
                upper_tables,
                lower_tables,
            ),
            upper_level: req_upper_ids,
            lower_level: req_lower_ids,
            sst_config,
            metrics_type: l1_plus_compaction_metrics_type(file_gc, level, bottommost_level)
                .to_string(),
            bt_config,
        };
        shard.record_max_used_gc_safe_point(l1_plus.gc_safe_point.into());
        req.input_size = upper_size + lower_size;
        req.compaction_tp = CompactionType::L1Plus(l1_plus);
        info!(
            "{} start compact L{} CF{}",
            tag, level, cf;
            "num_ids" => req.file_ids.len(),
            "input_size" => upper_size + lower_size,
            "trigger" => trigger_kind,
            "in_place" => is_bottommost_level,
        );
        Some(self.compact_row_files(shard, req, !file_gc).await)
    }

    pub(crate) fn sum_tbl_size(tbls: &[sstable::SsTable]) -> u64 {
        tbls.iter().map(|tbl| tbl.size()).sum()
    }

    fn calc_ratio(upper_size: u64, lower_size: u64) -> f64 {
        // No lower data to write against (a free move-down): report the upper
        // size so an empty-lower pick outranks any real overlap.
        if lower_size == 0 {
            return upper_size as f64;
        }
        upper_size as f64 / lower_size as f64
    }

    /// File-level GC candidate pick for L1Plus. Re-checks the
    /// `find_file_gc_candidate_level` gates because the candidate may have
    /// been compacted away between tick and pick; on miss returns `None`
    /// instead of falling through to a low-value size pick.
    fn pick_file_gc_l1_plus_input(
        &self,
        shard: &Shard,
        scf: &ShardCf,
        tag: ShardTag,
        cf: isize,
        level: usize,
    ) -> Option<(L1PlusInputPick, bool)> {
        let candidates = &scf.get_level(level).tables;
        let gc_safe_point = self.get_gc_safe_point(shard.keyspace_id).into_inner();
        let lower_tables = scf.next_level_tables(level);
        let Some((candidate_idx, candidate)) =
            shard.pick_file_gc_candidate(scf, level, gc_safe_point)
        else {
            debug!(
                "{} file-gc candidate disappeared between tick and pick L{} CF{}",
                tag, level, cf;
                "candidate_count" => candidates.len(),
            );
            return None;
        };
        let tbl = &candidates[candidate_idx];
        let (left, right) = tbl.data_bound().get_overlap_data_sets(lower_tables);
        let upper_size = tbl.size();
        let lower_size = Self::sum_tbl_size(&lower_tables[left..right]);
        debug!(
            "{} pick file-gc candidate L{} CF{}",
            tag, level, cf;
            "candidate_id" => tbl.id(),
            "ratio" => candidate.reclaim_ratio,
        );
        let pick = L1PlusInputPick {
            upper_left_idx: candidate_idx,
            upper_right_idx: candidate_idx + 1,
            upper_size,
            lower_left_idx: left,
            lower_right_idx: right,
            lower_size,
            ratio: Self::calc_ratio(upper_size, lower_size),
        };
        Some((pick, candidate.expand_neighbors))
    }

    /// Size-driven seed pick for L1Plus: the upper-level table with max
    /// topSize/bottomSize ratio.
    fn pick_max_ratio_l1_plus_input(
        candidates: &[sstable::SsTable],
        lower_tables: &[sstable::SsTable],
        tag: ShardTag,
    ) -> Option<L1PlusInputPick> {
        let mut best_ratio = 0f64;
        let mut pick: Option<L1PlusInputPick> = None;
        for (i, tbl) in candidates.iter().enumerate() {
            let (left, right) = tbl.data_bound().get_overlap_data_sets(lower_tables);
            let new_lower_size: u64 = Self::sum_tbl_size(&lower_tables[left..right]);
            let ratio = Self::calc_ratio(tbl.size(), new_lower_size);
            if best_ratio < ratio {
                best_ratio = ratio;
                pick = Some(L1PlusInputPick {
                    upper_left_idx: i,
                    upper_right_idx: i + 1,
                    upper_size: tbl.size(),
                    lower_left_idx: left,
                    lower_right_idx: right,
                    lower_size: new_lower_size,
                    ratio,
                });
            }
        }
        if pick.is_none() {
            info!("{} no candidate for l1_plus_compaction", tag);
        }
        pick
    }

    /// Expand the pick left/right while the upper/lower ratio does not drop
    /// below the seed's. Only the rightward loop is capped by
    /// `MAX_COMPACTION_EXPAND_SIZE` (pre-existing asymmetry).
    fn expand_l1_plus_input(
        pick: &mut L1PlusInputPick,
        candidates: &[sstable::SsTable],
        lower_tables: &[sstable::SsTable],
        // File-GC only: refuse a neighbor that overlaps no lower file. With an
        // empty/disjoint lower the ratio degenerates to the upper size and would
        // rewrite unrelated clean files; size-driven keeps that behavior to batch
        // a free whole-level move-down.
        require_lower_overlap: bool,
        max_expand_size: u64,
    ) {
        // Expand to left to include more tops as long as the ratio doesn't decrease
        // and the total size stays under `max_expand_size`.
        let cur_upper_left_idx = pick.upper_left_idx;
        for i in (0..cur_upper_left_idx).rev() {
            let t = &candidates[i];
            let (left, right) = t.data_bound().get_overlap_data_sets(lower_tables);
            if require_lower_overlap && left >= right {
                // Shares no lower file with the merge: folding it in is pure
                // write amplification.
                break;
            }
            if right < pick.lower_left_idx {
                // A bottom table is skipped, we can compact in another run.
                break;
            }
            let new_upper_size = t.size() + pick.upper_size;
            let new_lower_size =
                Self::sum_tbl_size(&lower_tables[left..pick.lower_left_idx]) + pick.lower_size;
            let new_ratio = Self::calc_ratio(new_upper_size, new_lower_size);
            if new_ratio > pick.ratio && (new_upper_size + new_lower_size) < max_expand_size {
                pick.upper_left_idx -= 1;
                pick.lower_left_idx = left;
                pick.upper_size = new_upper_size;
                pick.lower_size = new_lower_size;
            } else {
                break;
            }
        }
        // Expand to right to include more tops as long as the ratio doesn't decrease
        // and the total size stays under `max_expand_size`.
        let cur_upper_right_idx = pick.upper_right_idx;
        for i in cur_upper_right_idx..candidates.len() {
            let t = &candidates[i];
            let (left, right) = t.data_bound().get_overlap_data_sets(lower_tables);
            if require_lower_overlap && left >= right {
                break;
            }
            if left > pick.lower_right_idx {
                // A bottom table is skipped, we can compact in another run.
                break;
            }
            let new_upper_size = t.size() + pick.upper_size;
            let new_lower_size =
                Self::sum_tbl_size(&lower_tables[pick.lower_right_idx..right]) + pick.lower_size;
            let new_ratio = Self::calc_ratio(new_upper_size, new_lower_size);
            if new_ratio > pick.ratio && (new_upper_size + new_lower_size) < max_expand_size {
                pick.upper_right_idx += 1;
                pick.lower_right_idx = right;
                pick.upper_size = new_upper_size;
                pick.lower_size = new_lower_size;
            } else {
                break;
            }
        }
    }

    pub(crate) async fn trigger_major_compaction(
        &self,
        shard: &Shard,
        is_manual: bool,
    ) -> Option<Result<pb::ChangeSet>> {
        if self.opts.compaction_request_version < MAJOR_COMPACTION_MIN_REQUEST_VERSION {
            return Some(Err(CompactionNotRetryable(format!(
                "trigger_major_compaction: compaction_request_version must >= {}",
                MAJOR_COMPACTION_MIN_REQUEST_VERSION
            ))));
        }
        let data = shard.get_data();
        // We checked the unconverted_l0s in `refresh_compaction_priority`, but new l0s
        // may be added after the check. The compact is running in the background, so we
        // need to check it again.
        if data.has_unconverted_l0s() {
            info!(
                "{} trigger_major_compaction skipped due to unconverted_l0s {:?}",
                shard.tag(),
                data.get_unconverted_l0s()
            );
            return None;
        }
        let mut req = self.new_compact_request_with_shard(shard);
        let mut ln_tables: HashMap<usize, Vec<(usize, Vec<u64>)>> = HashMap::new();
        let mut total_size = 0;
        let mut num_ln_files = 0;
        for (cf, shard_cf) in data.cfs.iter().enumerate() {
            let mut ssts_for_cf = vec![];
            for lh in &shard_cf.levels {
                if lh.tables.is_empty() {
                    continue;
                }
                num_ln_files += lh.tables.len();
                ssts_for_cf.push((lh.level, lh.tables.iter().map(|t| t.id()).collect()));
                total_size += lh.tables.iter().map(|t| t.size()).sum::<u64>();
                for tbl in lh.tables.as_slice() {
                    req.input_files.insert(
                        tbl.id(),
                        FileMeta::from_table(&tbl.to_table_create(cf, lh.level)),
                    );
                }
            }
            ln_tables.insert(cf, ssts_for_cf);
        }
        total_size += data.l0_tbls.iter().map(|t| t.size()).sum::<u64>();
        for l0 in data.l0_tbls.iter() {
            req.input_files
                .insert(l0.id(), FileMeta::from_l0_table(&l0.to_l0_create()));
        }
        total_size += data
            .blob_tbl_map
            .files
            .values()
            .map(|t| t.size())
            .sum::<u64>();
        for (&id, tbl) in data.blob_tbl_map.files.iter() {
            req.input_files
                .insert(id, FileMeta::from_blob_table(&tbl.to_blob_create()));
        }

        let no_skip = (|| {
            fail_point!("trigger_major_compaction_no_skip_on_empty", |_| true);
            false
        })();

        if total_size == 0 && !no_skip {
            info!(
                "{} trigger_major_compaction skipped, no tables to compact", shard.tag();
                "is_manual" => is_manual,
            );
            if is_manual {
                // Return empty change set to remove the manual compaction property.
                let mut cs = pb::ChangeSet::new();
                cs.set_shard_id(shard.id);
                cs.set_shard_ver(shard.ver);
                cs.set_major_compaction(pb::MajorCompaction::new());
                return Some(Ok(cs));
            } else {
                return None;
            }
        }

        let sst_config = self.opts.table_builder_options;
        let bt_config = self.get_blob_table_build_options_or_none(shard);
        let estimated_num_files = total_size as usize
            / std::cmp::min(
                bt_config.map_or(usize::MAX, |bt_config| bt_config.max_blob_table_size),
                sst_config.max_table_size,
            );
        try_set_alloc_ids_for_request!(
            &mut req,
            self.id_allocator,
            data.l0_tbls.len() + num_ln_files + data.blob_tbl_map.files.len(),
            estimated_num_files
        );
        req.blob_id_map = data.blob_tbl_map.id_map.clone();
        let major_compaction = MajorCompaction {
            gc_safe_point: self.get_gc_safe_point(shard.keyspace_id).into_inner(),
            l0_tables: data.l0_tbls.iter().map(|t| t.id()).collect(),
            ln_tables,
            blob_tables: data.blob_tbl_map.files.keys().copied().collect(),
            sst_config,
            bt_config,
        };
        shard.record_max_used_gc_safe_point(major_compaction.gc_safe_point.into());
        req.input_size = total_size;
        req.compaction_tp = CompactionType::Major(major_compaction);
        info!(
            "{} start major compact, num_ids: {}, input_size: {}",
            shard.tag(),
            req.file_ids.len(),
            total_size,
        );
        // Failpoint: pause after input files are determined but before compaction
        // execution. This allows ingest to complete before compaction starts,
        // creating a race condition for testing.
        fail_point!("major_compaction_after_input_determined");
        Some(self.comp_client.compact(req).await)
    }

    pub(crate) async fn trigger_remove_columnar_compaction(
        &self,
        shard: &Shard,
    ) -> Option<Result<pb::ChangeSet>> {
        let tag = shard.tag();
        let data = shard.get_data();
        let mut old_columnar_tables = vec![];
        data.col_levels.levels.iter().for_each(|l| {
            l.files.iter().for_each(|f| {
                old_columnar_tables.push((l.level, f.id()));
            })
        });
        let mut req = self.new_compact_request_with_shard(shard);
        let columnar_major_compaction = ColumnarMajorCompaction {
            gc_safe_point: 0,
            l0_tables: vec![],
            ln_tables: vec![],
            blob_tables: vec![],
            old_columnar_tables,
            schema_file_id: 0,
            table_ids: (vec![], vec![]),
            snap_version: SnapVersion::zero(),
            columnar_config: self.opts.columnar_build_options,
            target_level: 2, // Set target level to 2 for clear columnar to reset l2_snap_version.
            metrics_type: COMPACTION_TYPE_COLUMNAR_CLEAR.to_string(),
        };
        req.input_size = 1; // To help for detect that all `input_size` are set.
        req.compaction_tp = CompactionType::ColumnarMajor(columnar_major_compaction);
        info!("{} start remove columnar", tag);
        Some(self.comp_client.compact(req).await)
    }

    pub(crate) async fn trigger_l0_to_columnar(
        &self,
        shard: &Shard,
    ) -> Option<Result<pb::ChangeSet>> {
        let tag = shard.tag();
        let data = shard.get_data();
        if data.col_levels.unconverted_l0s.is_empty() {
            info!("{} no unconverted l0s to convert to columnar", tag);
            return None;
        }
        debug_assert!(!data.columnar_table_ids.is_empty());

        let schema_file = shard.get_schema_file()?;
        let mut req = self.new_compact_request_with_shard(shard);
        let mut source_row_tables = vec![];
        let mut snap_version = SnapVersion::zero();
        let mut total_size = 0;
        for l0 in &data.col_levels.unconverted_l0s {
            source_row_tables.push((0, l0.id()));
            snap_version = snap_version.max(l0.snap_version());
            total_size += l0.size();
        }

        // After merge, the target shard persisted snap version may be greater than the
        // snap_version of the unconverted l0s. We should use the greater one to
        // guarantee the columnar l0 file version monotonically increasing.
        snap_version = snap_version.max(data.fts_levels.l0_snap_version + 1);

        let num_l0s = source_row_tables.len();
        // columnar_table_ids is sorted.
        let columnar_table_ids = data.get_columnar_table_ids_in_schema();
        let columnar_compaction = ColumnarCompaction {
            level: 0,
            gc_safe_point: self.get_gc_safe_point(shard.keyspace_id).into_inner(),
            snap_version,
            source_row_files: source_row_tables,
            source_columnar_files: vec![],
            schema_file_id: schema_file.get_file_id(),
            columnar_table_ids,
            columnar_config: self.opts.columnar_build_options,
            metrics_type: COMPACTION_TYPE_L0_TO_COLUMNAR.to_string(),
        };
        shard.record_max_used_gc_safe_point(columnar_compaction.gc_safe_point.into());
        req.input_size = total_size;
        req.compaction_tp = CompactionType::Columnar(columnar_compaction);
        try_set_alloc_ids_for_request!(&mut req, self.id_allocator, num_l0s, num_l0s);
        info!(
            "{} start covert L0 to columnar, num_l0s {}, total size {}",
            tag, num_l0s, total_size
        );
        Some(self.comp_client.compact(req).await)
    }

    pub(crate) async fn trigger_fts_create_l0(
        &self,
        shard: &Shard,
        col_file_ids: Vec<u64>,
        active_tracked_indexes: Vec<(i64, i64)>,
        snap_version: SnapVersion,
    ) -> Option<Result<pb::ChangeSet>> {
        let tag = shard.tag();
        let data = shard.get_data();

        let schema_file = match shard.get_schema_file() {
            Some(sf) => sf,
            None => {
                info!("{} no schema file for FTSCreateL0", tag);
                return None;
            }
        };

        if col_file_ids.is_empty() {
            // This should not happen
            info!("{} no columnar files to process for FTSCreateL0", tag);
            return None;
        }

        // Collect columnar L0 files newer than the FTS watermark for incremental
        // processing
        let l0_watermark = data.fts_levels.l0_snap_version;
        let n_col_files = col_file_ids.len();
        let n_fts_indexes = active_tracked_indexes.len();
        let tracked_index_metas = active_tracked_indexes
            .iter()
            .map(|&(table_id, index_id)| {
                data.fts_levels
                    .tracked_index_meta(table_id, index_id)
                    .map(TrackedFtsIndexMetaUpdate::from)
                    .unwrap_or_else(|| {
                        TrackedFtsIndexMetaUpdate::from(new_legacy_tracked_index_meta(
                            table_id, index_id,
                        ))
                    })
            })
            .collect();
        let id_set: HashSet<u64> = col_file_ids.iter().copied().collect();
        let total_size: u64 = data.col_levels.levels[0]
            .files
            .iter()
            .filter(|file| id_set.contains(&file.id()))
            .map(|file| file.size())
            .sum();
        drop(data);

        // Create compaction request
        let mut req = self.new_compact_request_with_shard(shard);
        req.input_size = total_size;
        req.compaction_tp = CompactionType::FtsCreateL0(FtsCreateL0Update {
            fts_indexes: active_tracked_indexes,
            tracked_index_metas,
            schema_file_id: schema_file.get_file_id(),
            col_l0_file_ids: col_file_ids,
            snap_version,
            build_options: self.opts.fts_build_options,
        });

        info!(
            "{} trigger incremental FTS L0 indexing: {} indexes, {} L0 files, snap_version watermark: {} -> {}",
            tag,
            n_fts_indexes,
            n_col_files,
            l0_watermark,
            snap_version;
            "total_size" => total_size
        );

        Some(self.comp_client.compact(req).await)
    }

    pub(crate) async fn trigger_fts_add_index(
        &self,
        shard: &Shard,
        new_indexes: Vec<(i64, i64)>,
    ) -> Option<Result<pb::ChangeSet>> {
        let tag = shard.tag();
        let data = shard.get_data();
        let current_fts_snap_version = data.fts_levels.l0_snap_version;

        let schema_file = match shard.get_schema_file() {
            Some(sf) => sf,
            None => {
                info!("{} no schema file for FTSAddIndex", tag);
                return None;
            }
        };

        if new_indexes.is_empty() {
            // This should not happen
            info!("{} no new FTS indexes to add", tag);
            return None;
        }

        let valid_new_indexes = new_indexes
            .into_iter()
            .filter_map(|(table_id, index_id)| {
                tracked_meta_from_schema_for_new_index(&schema_file, table_id, index_id)
                    .map(|meta| ((table_id, index_id), meta))
                    .or_else(|| {
                        info!(
                            "{} skip stale FTS index add request for missing schema index ({}, {})",
                            tag, table_id, index_id
                        );
                        None
                    })
            })
            .collect::<Vec<_>>();
        if valid_new_indexes.is_empty() {
            info!("{} no valid new FTS indexes to add", tag);
            return None;
        }

        // Collect historical columnar files: { L0 <= current_snap_version, L1, L2 }
        let mut col_file_ids = Vec::new();
        let mut total_size = 0;

        for col_level in &data.col_levels.levels {
            for col_file in &col_level.files {
                let should_process = match col_level.level {
                    0 => {
                        // L0: Only files <= current FTS snap_version and not pending
                        let l0_version = col_file.get_snap_version().unwrap_or_default();
                        l0_version <= current_fts_snap_version
                            && !data
                                .fts_levels
                                .pending_columnar_l0_ids()
                                .contains(&col_file.id())
                    }
                    1 | 2 => {
                        // L1, L2: Process all files (historical data)
                        true
                    }
                    _ => false,
                };

                if should_process {
                    // Check if file contains any table that has new FTS indexes
                    let has_relevant_table = valid_new_indexes
                        .iter()
                        .any(|((table_id, _), _)| col_file.has_table(*table_id));

                    if has_relevant_table {
                        col_file_ids.push((col_file.get_file().id(), col_level.level as u32));
                        total_size += col_file.get_file().size();
                    }
                }
            }
        }

        if col_file_ids.is_empty() {
            info!("{} no historical data to process for FTS add index", tag);

            // Even though there's no historical data, we should still mark these indexes as
            // tracked, otherwise trigger_fts_add_index will be called repeatedly due to
            // the presence of new indexes.

            let mut fts_update = pb::FtsUpdate::new();

            // Mark all new indexes as tracked without creating actual FTS files
            for ((table_id, index_id), meta) in valid_new_indexes {
                let mut index_id_msg = TableIndexId::new();
                index_id_msg.set_table_id(table_id);
                index_id_msg.set_index_id(index_id);
                fts_update.mut_add_tracked_indexes().push(index_id_msg);
                fts_update.mut_add_tracked_index_metas().push(meta);
            }

            let num_indexes = fts_update.get_add_tracked_index_metas().len();

            // Updating tracked index is a small metadata update, so no need to go through
            // the full remote compaction path.
            let mut ret = pb::ChangeSet::new();
            ret.set_shard_id(shard.id);
            ret.set_shard_ver(shard.ver);
            ret.set_fts_update(fts_update);

            info!(
                "{} tracking {} new FTS indexes (no historical data)",
                tag, num_indexes
            );

            return Some(Ok(ret));
        }

        // Store count before moving col_file_ids
        let n_col_files = col_file_ids.len();
        let n_fts_indexes = valid_new_indexes.len();
        let fts_indexes_to_add = valid_new_indexes
            .iter()
            .map(|((table_id, index_id), _)| (*table_id, *index_id))
            .collect();
        let tracked_index_metas_to_add = valid_new_indexes
            .iter()
            .map(|(_, meta)| TrackedFtsIndexMetaUpdate::from(meta))
            .collect();

        // Create compaction request
        let mut req = self.new_compact_request_with_shard(shard);
        req.input_size = total_size;
        req.compaction_tp = CompactionType::FtsAddIndex(FtsAddIndexUpdate {
            fts_indexes_to_add,
            tracked_index_metas_to_add,
            schema_file_id: schema_file.get_file_id(),
            col_file_ids,
            current_snap_version: current_fts_snap_version,
            build_options: self.opts.fts_build_options,
        });

        info!(
            "{} trigger FTS add index: {} new indexes, {} columnar files, current_fts_snap_version: {}, total_size: {}",
            tag, n_fts_indexes, n_col_files, current_fts_snap_version, total_size,
        );

        Some(self.comp_client.compact(req).await)
    }

    pub(crate) fn trigger_fts_drop_index(
        &self,
        shard: &Shard,
        dropped_indexes: Vec<(i64, i64)>,
    ) -> Option<Result<pb::ChangeSet>> {
        let tag = shard.tag();
        let data = shard.get_data();
        if data.schema_file.is_none() {
            info!("{} no schema file for FtsDropIndex", tag);
            return None;
        };

        if dropped_indexes.is_empty() {
            // This should not happen
            info!("{} no FTS indexes to drop", tag);
            return None;
        }

        let mut update = pb::FtsUpdate::new();
        for (table_id, index_id) in dropped_indexes.iter().copied() {
            let mut tbl_idx_id = TableIndexId::new();
            tbl_idx_id.set_table_id(table_id);
            tbl_idx_id.set_index_id(index_id);
            update.mut_remove_tracked_indexes().push(tbl_idx_id);
        }

        let mut cs = pb::ChangeSet::default();
        cs.set_shard_id(shard.id);
        cs.set_shard_ver(shard.ver);
        cs.set_fts_update(update);

        info!(
            "{} drop {} tracked FTS indexes due to schema change",
            tag,
            dropped_indexes.len();
            "dropped_indexes" => ?dropped_indexes,
        );

        Some(Ok(cs))
    }

    pub(crate) async fn trigger_fts_l0_compact(
        &self,
        shard: &Shard,
    ) -> Option<Result<pb::ChangeSet>> {
        fn ranges_overlap(a_start: &[u8], a_end: &[u8], b_start: &[u8], b_end: &[u8]) -> bool {
            !(a_end < b_start || b_end < a_start)
        }
        let tag = shard.tag();

        let data = shard.get_data();
        let levels = &data.fts_levels;
        let has_overlapping_l1_files = levels
            .l1()
            .windows(2)
            .any(|w| w[0].props().get_largest_lp_key() >= w[1].props().get_smallest_lp_key());
        if levels.l0().is_empty() && !has_overlapping_l1_files {
            info!(
                "{} no FTS L0 files to compact and no overlapping L1 files, skip",
                tag
            );
            return None;
        }

        // We first collect the min/max lp keys from all L0 files,
        // Then, all L1 files overlapped with [min_lp, max_lp] will be compacted
        // together with L0 files to form new L1 files.

        // There maybe no L0 files to compact if the L1 files have overlapping lp keys.
        let mut min_lp = vec![];
        let mut max_lp = vec![];
        if !levels.l0().is_empty() {
            min_lp = levels.l0()[0].props().get_smallest_lp_key().to_vec();
            max_lp = levels.l0()[0].props().get_largest_lp_key().to_vec();
            for l0_file in levels.l0() {
                let l0_begin = l0_file.props().get_smallest_lp_key();
                let l0_end = l0_file.props().get_largest_lp_key();
                if l0_begin < min_lp.as_slice() {
                    min_lp.clear();
                    min_lp.extend_from_slice(l0_begin);
                }
                if l0_end > max_lp.as_slice() {
                    max_lp.clear();
                    max_lp.extend_from_slice(l0_end);
                }
            }

            assert!(!min_lp.is_empty());
            assert!(!max_lp.is_empty());
            assert!(min_lp <= max_lp);
        }

        let mut l1_file_ids: HashSet<u64> = HashSet::new();
        for l1_file in levels.l1() {
            if l1_file_ids.contains(&l1_file.id()) {
                continue;
            }
            let l1_begin = l1_file.props().get_smallest_lp_key();
            let l1_end = l1_file.props().get_largest_lp_key();
            if has_overlapping_l1_files || ranges_overlap(&min_lp, &max_lp, l1_begin, l1_end) {
                l1_file_ids.insert(l1_file.id());
            }
        }

        let tracked_indexes: Vec<(i64, i64)> = levels
            .iter_tracked_indexes()
            .flat_map(|(table_id, indexes)| {
                indexes.keys().map(move |index_id| (*table_id, *index_id))
            })
            .collect();

        let plan = FtsCompactL0Update {
            build_options: self.opts.fts_build_options,
            tracked_indexes,
            l0_file_ids: levels.l0().iter().map(|file| file.id()).collect(),
            l1_file_ids: l1_file_ids.into_iter().collect(),
            l2_lp_keys: levels.l2().keys().cloned().collect(),
        };

        let mut total_size: u64 = levels.l0().iter().map(|file| file.file().size()).sum();
        if !plan.l1_file_ids.is_empty() {
            let l1_set: HashSet<u64> = plan.l1_file_ids.iter().copied().collect();
            total_size += levels
                .l1()
                .iter()
                .filter(|file| l1_set.contains(&file.id()))
                .map(|file| file.file().size())
                .sum::<u64>();
        }

        let mut req = self.new_compact_request_with_shard(shard);
        req.input_size = total_size;

        info!(
            "{} trigger FTS L0 compact", tag;
            "lp_min" => ?hex::encode(min_lp),
            "lp_max" => ?hex::encode(max_lp),
            "l0_inputs" => ?plan.l0_file_ids,
            "l1_inputs" => ?plan.l1_file_ids,
            "tracked_indexes" => plan.tracked_indexes.len(),
            "total_size" => total_size,
        );

        req.compaction_tp = CompactionType::FtsCompactL0(plan);

        Some(self.comp_client.compact(req).await)
    }

    pub(crate) async fn trigger_fts_l2_compact(
        &self,
        shard: &Shard,
        lp_key: Vec<u8>,
        file_ids: Vec<u64>,
    ) -> Option<Result<pb::ChangeSet>> {
        if file_ids.len() < 2 {
            return None;
        }

        let file_id_set: HashSet<u64> = file_ids.iter().copied().collect();
        let shard_data = shard.get_data();
        let total_size = shard_data
            .fts_levels
            .l2()
            .get(&lp_key)
            .map(|files| {
                files
                    .iter()
                    .filter(|file| file_id_set.contains(&file.id()))
                    .map(|file| file.file().size())
                    .sum()
            })
            .unwrap_or(0);
        drop(shard_data);

        let plan = FtsCompactL2Update {
            lp_key,
            l2_file_ids: file_ids.clone(),
            build_options: self.opts.fts_build_options,
            drop_delete_below_safe_ts: false,
        };

        let mut req = self.new_compact_request_with_shard(shard);
        req.input_size = total_size;
        req.compaction_tp = CompactionType::FtsCompactL2(plan.clone());

        info!(
            "{} trigger FTS L2 compact", shard.tag();
            "lp_key" => ?hex::encode(&plan.lp_key),
            "file_ids" => ?file_ids,
            "total_size" => total_size,
        );

        Some(self.comp_client.compact(req).await)
    }

    pub(crate) async fn trigger_fts_l2_full_compact(
        &self,
        shard: &Shard,
        lp_key: Vec<u8>,
    ) -> Option<Result<pb::ChangeSet>> {
        let tag = shard.tag();

        let (file_ids, total_size) = {
            let shard_data = shard.get_data();
            let files = shard_data.fts_levels.l2().get(&lp_key)?;
            if files.is_empty() {
                return None;
            }

            // Best-effort guard: avoid compacting stale/untracked indexes.
            let (table_id, index_id) = (
                files[0].props().get_table_id(),
                files[0].props().get_index_id(),
            );
            if !shard_data.fts_levels.has_tracked_index(table_id, index_id) {
                return None;
            }

            let file_ids = files.iter().map(|f| f.id()).collect::<Vec<u64>>();
            let total_size = files.iter().map(|f| f.file().size()).sum::<u64>();
            (file_ids, total_size)
        };

        if file_ids.is_empty() {
            return None;
        }

        let plan = FtsCompactL2Update {
            lp_key: lp_key.clone(),
            l2_file_ids: file_ids.clone(),
            build_options: self.opts.fts_build_options,
            drop_delete_below_safe_ts: true,
        };

        let mut req = self.new_compact_request_with_shard(shard);
        req.input_size = total_size;
        req.compaction_tp = CompactionType::FtsCompactL2(plan.clone());

        info!(
            "{} trigger FTS L2 full compact", tag;
            "lp_key" => ?hex::encode(&lp_key),
            "file_ids" => ?file_ids,
            "total_size" => total_size,
        );

        let res = self.comp_client.compact(req).await;
        match res {
            Ok(cs) => {
                if !self.verify_fts_l2_full_compact_inputs(shard, &lp_key, &file_ids) {
                    self.cleanup_discarded_fts_l2_full_compact(shard, &cs).await;
                    warn!(
                        "{} discard stale FTS L2 full compact result", tag;
                        "lp_key" => ?hex::encode(&lp_key),
                        "file_ids" => ?file_ids,
                    );
                    return None;
                }
                Some(Ok(cs))
            }
            Err(e) => Some(Err(e)),
        }
    }

    fn verify_fts_l2_full_compact_inputs(
        &self,
        shard: &Shard,
        lp_key: &[u8],
        input_ids: &[u64],
    ) -> bool {
        let data = shard.get_data();
        let Some(files) = data.fts_levels.l2().get(lp_key) else {
            return false;
        };
        let mut current_ids = files.iter().map(|f| f.id()).collect::<Vec<u64>>();
        current_ids.sort_unstable();

        let mut expected = input_ids.to_vec();
        expected.sort_unstable();
        current_ids == expected
    }

    async fn cleanup_discarded_fts_l2_full_compact(&self, shard: &Shard, cs: &pb::ChangeSet) {
        let update = cs.get_fts_update();
        if update.get_l2_add_files().is_empty() {
            return;
        }

        let dfs_opts = dfs::Options::default()
            .with_shard(shard.id, shard.ver)
            .with_type(FileType::FtsDedicatedFile);
        for f in update.get_l2_add_files() {
            self.fs.remove(f.get_id(), None, dfs_opts).await;
        }
    }

    pub(crate) async fn trigger_fts_cleanup(
        &self,
        shard: &Shard,
        l1_file_ids: Vec<u64>,
        l2_file_ids: Vec<u64>,
    ) -> Option<Result<pb::ChangeSet>> {
        if l1_file_ids.is_empty() && l2_file_ids.is_empty() {
            return None;
        }
        let mut req = self.new_compact_request_with_shard(shard);
        let data = shard.get_data();
        let l1_set: HashSet<u64> = l1_file_ids.iter().copied().collect();
        let l2_set: HashSet<u64> = l2_file_ids.iter().copied().collect();
        let mut input_size: u64 = 0;
        for file in data.fts_levels.l1() {
            if l1_set.contains(&file.id()) {
                input_size = input_size.saturating_add(file.file().size());
            }
        }
        for files in data.fts_levels.l2().values() {
            for file in files {
                if l2_set.contains(&file.id()) {
                    input_size = input_size.saturating_add(file.file().size());
                }
            }
        }
        req.input_size = input_size;
        let plan = FtsCleanupUpdate {
            l1_file_ids,
            l2_file_ids,
        };
        info!(
            "{} trigger FTS cleanup", shard.tag();
            "l1_remove" => ?plan.l1_file_ids,
            "l2_remove" => ?plan.l2_file_ids,
        );
        req.compaction_tp = CompactionType::FtsCleanup(plan);
        Some(self.comp_client.compact(req).await)
    }

    pub(crate) async fn trigger_columnar_major_compaction_from_sst(
        &self,
        shard: &Shard,
        table_ids: (Vec<i64>, Vec<i64>),
        schema_version: i64,
    ) -> Option<Result<pb::ChangeSet>> {
        let (tables_to_add, tables_to_clear) = table_ids;
        let mut req = self.new_compact_request_with_shard(shard);
        let data = shard.get_data();
        if !shard.opt.build_columnar() || data.schema_file.is_none() {
            warn!(
                "{} trigger_columnar_major_compaction: disabled or no schema, skip",
                shard.tag()
            );
            return None;
        }
        // Check if the schema file changed. Schema file may be updated since
        // refresh_compaction_priority.
        let schema_file = data.schema_file.as_ref().unwrap();
        if schema_version != schema_file.get_version() {
            warn!(
                "{} trigger_columnar_major_compaction: schema_version mismatch, schema_version: {}, schema_file_version: {}",
                shard.tag(),
                schema_version,
                schema_file.get_version()
            );
            return None;
        }
        let schema_file_id = data.schema_file.as_ref().unwrap().get_file_id();
        info!(
            "{} trigger_columnar_major_compaction, table_ids_to_add: {:?}, table_ids_to_clear: {:?}",
            shard.tag(),
            tables_to_add,
            tables_to_clear,
        );
        let mut total_size = 0;
        let shard_cf = data.get_cf(WRITE_CF);
        let mut ln_tables: Vec<(usize, Vec<u64>)> = vec![];
        for lh in &shard_cf.levels {
            if lh.tables.is_empty() {
                continue;
            }
            ln_tables.push((
                lh.level,
                lh.tables
                    .iter()
                    .filter_map(|t| {
                        let data_bound = t.data_bound();
                        let (min_table_id, max_table_id) = get_table_id_from_data_bound(data_bound);
                        if tables_to_add
                            .iter()
                            .any(|&id| id >= min_table_id && id <= max_table_id)
                        {
                            total_size += t.size();
                            Some(t.id())
                        } else {
                            None
                        }
                    })
                    .collect(),
            ));
        }

        // Check if columnar file in level 2 overlaps with the tables to add.
        let has_columnar_file_overlap = data.col_levels.levels[2].files.iter().any(|col| {
            let data_bound = col.data_bound();
            is_bound_overlap_with_table_ids(data_bound, &tables_to_add)
        });
        // NOTE: add the columnar table to old_columnar_tables if the columnar file
        // contains the table.
        let mut old_columnar_tables = vec![];
        data.col_levels.levels.iter().for_each(|col_level| {
            col_level
                .files
                .iter()
                .filter(|col| tables_to_clear.iter().any(|&id| col.has_table(id)))
                .for_each(|table| {
                    old_columnar_tables.push((col_level.level, table.get_file().id()));
                });
        });

        let l0_tbls = data
            .l0_tbls
            .iter()
            .filter(|t| {
                let data_bound = t.data_bound();
                let (min_table_id, max_table_id) = get_table_id_from_data_bound(data_bound);
                tables_to_add
                    .iter()
                    .any(|&id| id >= min_table_id && id <= max_table_id)
                    && !data.get_unconverted_l0s().contains(&t.id())
            })
            .collect::<Vec<_>>();

        let mut snap_version = shard.get_columnar_l2_snap_version();
        let target_level = if !has_columnar_file_overlap {
            // If target_level is 2 and snap_version is 0, snap_version should be updated.
            if snap_version.is_zero() {
                snap_version = l0_tbls
                    .iter()
                    .map(|t| t.snap_version())
                    .max()
                    .unwrap_or(data.persisted_version);
            }
            2
        } else {
            1
        };

        let blob_tbls = data
            .blob_tbl_map
            .files
            .values()
            .filter(|t| {
                let data_bound = t.data_bound();
                let (min_table_id, max_table_id) = get_table_id_from_data_bound(data_bound);
                tables_to_add
                    .iter()
                    .any(|&id| id >= min_table_id && id <= max_table_id)
            })
            .collect::<Vec<_>>();

        total_size += l0_tbls.iter().map(|t| t.size()).sum::<u64>();
        total_size += blob_tbls.iter().map(|t| t.size()).sum::<u64>();
        let columnar_config = self.opts.columnar_build_options;
        let estimated_num_files = total_size as usize / columnar_config.max_columnar_table_size;
        let num_ln_files = ln_tables
            .iter()
            .map(|(_, files)| files.len())
            .sum::<usize>();
        try_set_alloc_ids_for_request!(
            &mut req,
            self.id_allocator,
            l0_tbls.len() + num_ln_files + blob_tbls.len(),
            estimated_num_files
        );
        if !data.blob_tbl_map.id_map.is_empty() {
            let blob_ids: HashSet<_> = blob_tbls.iter().map(|t| t.id()).collect();
            req.blob_id_map = data
                .blob_tbl_map
                .id_map
                .iter()
                .filter(|(_, id)| blob_ids.contains(id))
                .map(|(&reference_id, &physical_id)| (reference_id, physical_id))
                .collect();
        }
        let major_compaction = ColumnarMajorCompaction {
            gc_safe_point: self.get_gc_safe_point(shard.keyspace_id).into_inner(),
            l0_tables: l0_tbls.iter().map(|t| t.id()).collect(),
            ln_tables,
            blob_tables: blob_tbls.iter().map(|t| t.id()).collect(),
            old_columnar_tables,
            schema_file_id,
            table_ids: (tables_to_add, tables_to_clear),
            columnar_config,
            snap_version,
            target_level,
            metrics_type: COMPACTION_TYPE_COLUMNAR_MAJOR_FROM_SST.to_string(),
        };
        shard.record_max_used_gc_safe_point(major_compaction.gc_safe_point.into());
        req.input_size = total_size;
        req.compaction_tp = CompactionType::ColumnarMajor(major_compaction);
        info!(
            "{} start columnar major compact from sst, num_ids: {}, input_size: {}",
            shard.tag(),
            req.file_ids.len(),
            total_size,
        );

        Some(self.comp_client.compact(req).await)
    }

    async fn trigger_columnar_major_compaction_from_col(
        &self,
        shard: &Shard,
        schema_version: i64,
        gc_data: Option<ShardData>,
    ) -> Option<Result<pb::ChangeSet>> {
        let mut req = self.new_compact_request_with_shard(shard);
        let l2_only = gc_data.is_some();
        let data = gc_data.unwrap_or_else(|| shard.get_data());
        if !shard.opt.build_columnar() || data.schema_file.is_none() {
            warn!(
                "{} trigger_columnar_major_compaction_from_col: disabled or no schema, skip",
                shard.tag()
            );
            return None;
        }
        // Check if the schema file changed. Schema file may be updated since
        // refresh_compaction_priority.
        let schema_file = data.schema_file.as_ref().unwrap();
        if schema_version != schema_file.get_version() {
            warn!(
                "{} trigger_columnar_major_compaction_from_col: schema_version mismatch, schema_version: {}, schema_file_version: {}",
                shard.tag(),
                schema_version,
                schema_file.get_version()
            );
            return None;
        }
        let schema_file_id = data.schema_file.as_ref().unwrap().get_file_id();
        info!(
            "{} trigger_columnar_major_compaction_from_col, schema_version: {}",
            shard.tag(),
            schema_version
        );
        let mut snap_version = data.col_levels.l2_snap_version;
        if l2_only && !shard.needs_columnar_l2_gc(&data, req.gc_safe_point) {
            return None;
        }
        let mut total_size = 0;
        let mut all_columnar_ids = vec![];
        let (vec_ver, fts_ver) = if l2_only {
            (SnapVersion::zero(), SnapVersion::zero())
        } else {
            data.upper_columnar_selectable_watermarks()
        };
        for (level, files) in data.col_levels.levels.iter().enumerate() {
            if l2_only && level != 2 {
                continue;
            }
            for file in &files.files {
                if level < 2 {
                    let version = file.get_snap_version().unwrap();
                    if !crate::shard::ShardDataCore::is_upper_columnar_file_selectable(
                        version, vec_ver, fts_ver,
                    ) {
                        continue;
                    }
                    snap_version = snap_version.max(version);
                }
                all_columnar_ids.push((level as u32, file.get_file().id()));
                total_size += file.get_file().size();
            }
        }
        // columnar_table_ids is sorted.
        let columnar_table_ids = data.get_columnar_table_ids_in_schema();
        if all_columnar_ids.is_empty() {
            info!(
                "{} no columnar files to compact, skip trigger_columnar_major_compaction_from_col",
                shard.tag()
            );
            return None;
        }
        let num_col_files = all_columnar_ids.len();
        let metrics_type = if l2_only {
            shard.record_max_used_gc_safe_point(req.gc_safe_point.into());
            COMPACTION_TYPE_COLUMNAR_L2_GC
        } else {
            COMPACTION_TYPE_COLUMNAR_MAJOR_FROM_COL
        };
        let columnar_compaction = ColumnarCompaction {
            level: 2,
            gc_safe_point: req.gc_safe_point,
            snap_version,
            source_row_files: vec![],
            source_columnar_files: all_columnar_ids,
            schema_file_id,
            columnar_table_ids,
            columnar_config: self.opts.columnar_build_options,
            metrics_type: metrics_type.to_string(),
        };
        req.input_size = total_size;
        req.compaction_tp = CompactionType::Columnar(columnar_compaction);
        try_set_alloc_ids_for_request!(&mut req, self.id_allocator, num_col_files, num_col_files);
        info!(
            "{} start columnar major compact from col, num_ids: {}, input_size: {}",
            shard.tag(),
            req.file_ids.len(),
            total_size,
        );
        let result = self.comp_client.compact(req).await;
        if l2_only {
            if let Ok(cs) = &result {
                let cur = shard.get_data();
                if cur.schema_version != schema_version
                    || cur.schema_file_id() != Some(schema_file_id)
                    || cur.columnar_table_ids != data.columnar_table_ids
                    || !shard.matches_columnar_gc(
                        None,
                        cs.get_columnar_compaction(),
                        self.get_gc_safe_point(shard.keyspace_id).into_inner(),
                    )
                {
                    return None;
                }
            }
        }
        Some(result)
    }

    pub(crate) async fn trigger_columnar_l0_compaction(
        &self,
        shard: &Shard,
    ) -> Option<Result<pb::ChangeSet>> {
        let tag = shard.tag();
        let data = shard.get_data();
        let l0_tbls = &data.col_levels.levels[0].files;
        if l0_tbls.is_empty() {
            info!(
                "{} no columnar base level tables, skip trigger_columnar_l0_compaction",
                tag
            );
            return None;
        }
        let Some(schema_file) = data.schema_file.as_ref() else {
            info!(
                "{} no schema file found, skip trigger_columnar_l0_compaction",
                tag
            );
            return None;
        };

        // FTS incremental indexing only consumes columnar L0 files. If we compact away
        // columnar L0s that are not covered by the current FTS watermark (or
        // explicitly pending after merge), those changes can become invisible
        // to both:
        // - the incremental indexer (which only scans L0); and
        // - the read fallback path (which uses L0 when the index is not ready).
        //
        // Therefore, keep such L0s at level 0 until they are considered tracked by FTS.
        let should_respect_fts =
            shard.opt.build_fts_index() && !data.fts_levels.tracked_indexes_ref().is_empty();

        let mut req = self.new_compact_request_with_shard(shard);
        let mut total_size = 0;
        let mut l0_tbl_ids = Vec::with_capacity(l0_tbls.len());
        let mut snap_version = SnapVersion::zero();

        for col in l0_tbls {
            let col_snap_version = col.get_snap_version().unwrap_or_default();

            if should_respect_fts
                && !data
                    .fts_levels
                    .is_columnar_l0_tracked(col.id(), col_snap_version)
            {
                continue;
            }

            snap_version = snap_version.max(col_snap_version);
            l0_tbl_ids.push((0, col.get_file().id()));
            total_size += col.get_file().size();
        }

        if l0_tbl_ids.is_empty() {
            info!(
                "{} no eligible columnar L0 tables, skip trigger_columnar_l0_compaction",
                tag
            );
            return None;
        }

        let schema_file_id = schema_file.get_file_id();
        let columnar_config = self.opts.columnar_build_options;
        let estimated_num_files = total_size as usize / columnar_config.max_columnar_table_size;
        try_set_alloc_ids_for_request!(
            &mut req,
            self.id_allocator,
            l0_tbl_ids.len(),
            estimated_num_files
        );
        // columnar_table_ids is sorted.
        let columnar_table_ids = data.get_columnar_table_ids_in_schema();
        let col_compaction = ColumnarCompaction {
            level: 0,
            gc_safe_point: self.get_gc_safe_point(shard.keyspace_id).into_inner(),
            snap_version,
            source_row_files: vec![],
            source_columnar_files: l0_tbl_ids,
            schema_file_id,
            columnar_table_ids,
            columnar_config,
            metrics_type: COMPACTION_TYPE_COLUMNAR_L0.to_string(),
        };
        shard.record_max_used_gc_safe_point(col_compaction.gc_safe_point.into());
        req.input_size = total_size;
        req.compaction_tp = CompactionType::Columnar(col_compaction);
        info!("{} start columnar compact L0", tag; "total_size" => total_size);
        Some(self.comp_client.compact(req).await)
    }

    pub(crate) async fn trigger_columnar_l1_compaction(
        &self,
        shard: &Shard,
    ) -> Option<Result<pb::ChangeSet>> {
        let tag = shard.tag();
        let data = shard.get_data();
        let level = 1;
        let l1_tbls = &data.col_levels.levels[1].files;
        if l1_tbls.is_empty() {
            info!(
                "{} no columnar level 1 tables, skip trigger_columnar_l1_compaction",
                tag
            );
            return None;
        }
        let Some(schema_file) = data.schema_file.as_ref() else {
            info!(
                "{} no schema file found, skip trigger_columnar_l1_compaction",
                tag
            );
            return None;
        };

        let mut total_size = 0;

        let mut smallest = l1_tbls[0].get_smallest();
        let mut biggest = l1_tbls[0].get_biggest();
        let mut l1_tbl_ids = Vec::with_capacity(l1_tbls.len());
        let mut snap_version = SnapVersion::zero();
        for col in l1_tbls {
            if smallest > col.get_smallest() {
                smallest = col.get_smallest();
            }
            if biggest < col.get_biggest() {
                biggest = col.get_biggest();
            }
            let col_snap_version = col.get_snap_version().unwrap();
            snap_version = snap_version.max(col_snap_version);
            l1_tbl_ids.push((1, col.get_file().id()));
            total_size += col.get_file().size();
        }

        let mut l2_tbl_ids = vec![];
        let l2_tbls = &data.col_levels.levels[2].files;
        for tbl in l2_tbls {
            if tbl.get_biggest() < smallest || tbl.get_smallest() > biggest {
                info!(
                    "{} skip columnar table {} for compaction, level {}, tbl smallest {:?}, tbl biggest {:?}, base smallest {:?}, base biggest {:?}",
                    tag,
                    tbl.get_file().id(),
                    level,
                    tbl.get_smallest(),
                    tbl.get_biggest(),
                    smallest,
                    biggest,
                );
                continue;
            }
            l2_tbl_ids.push((2, tbl.get_file().id()));
            total_size += tbl.get_file().size();
        }

        let mut req = self.new_compact_request_with_shard(shard);

        let columnar_config = self.opts.columnar_build_options;
        let estimated_num_files = total_size as usize / columnar_config.max_columnar_table_size;
        try_set_alloc_ids_for_request!(
            &mut req,
            self.id_allocator,
            l1_tbl_ids.len() + l2_tbl_ids.len(),
            estimated_num_files
        );
        let schema_file_id = schema_file.get_file_id();
        // columnar_table_ids is sorted.
        let columnar_table_ids = data.get_columnar_table_ids_in_schema();
        let columnar_compaction = ColumnarCompaction {
            level,
            gc_safe_point: self.get_gc_safe_point(shard.keyspace_id).into_inner(),
            snap_version,
            source_row_files: vec![],
            source_columnar_files: [l1_tbl_ids, l2_tbl_ids].concat(),
            schema_file_id,
            columnar_table_ids,
            columnar_config,
            metrics_type: COMPACTION_TYPE_COLUMNAR_L1.to_string(),
        };
        shard.record_max_used_gc_safe_point(columnar_compaction.gc_safe_point.into());
        req.input_size = total_size;
        req.compaction_tp = CompactionType::Columnar(columnar_compaction);
        info!(
            "{} start compact columnar L{}, num_ids: {}, input_size: {}",
            tag,
            level,
            req.file_ids.len(),
            total_size,
        );
        Some(self.comp_client.compact(req).await)
    }

    pub(crate) async fn trigger_vector_index_update(
        &self,
        shard: &Shard,
        table_id: i64,
        index_id: i64,
        col_id: i64,
        rebuild: bool,
    ) -> Option<Result<pb::ChangeSet>> {
        let tag = shard.tag();
        let data = shard.get_data();
        // `Shard::get_columnar_snap_version` may not monotonically increase after
        // split, so we need to use the max of the vector index snap version and
        // the columnar snap version to avoid vector snap version rollback.
        let mut snap_version = std::cmp::max(
            shard
                .get_vector_index(table_id, index_id, col_id)
                .map(|v| v.snap_version())
                .unwrap_or_default(),
            shard.get_columnar_snap_version(),
        );
        let Some(schema_file) = data.schema_file.as_ref() else {
            warn!(
                "{} no schema file found, skip trigger_vector_index_update",
                tag
            );
            return None;
        };
        let vector_index_removed = if let Some(table_schema) = schema_file.get_table(table_id) {
            !table_schema
                .vector_indexes
                .iter()
                .any(|idx| idx.index_id == index_id && idx.col_id == col_id)
        } else {
            true
        };
        let mut col_file_ids = vec![];
        let mut total_size = 0;
        let mut req = self.new_compact_request_with_shard(shard);
        let mut remove_file_ids = vec![];
        // If the vector index is not in the schema, we need to remove the vector index.
        if vector_index_removed {
            if let Some(old_vec_idx) = data.vector_indexes.get(table_id, index_id, col_id) {
                for file in &old_vec_idx.files {
                    // The vector index will be removed from vector_indexes if all files of the
                    // vector index are removed.
                    remove_file_ids.push(file.file_id());
                }
            }
            // Use `snap_version == 0` as a deletion marker so the vector index entry can be
            // physically removed from metadata when it becomes empty.
            //
            // Note: the index is already removed from schema, so we don't need the
            // watermark.
            snap_version = SnapVersion::zero();
        } else {
            let old_idx_snap_ver =
                if let Some(old_vec_idx) = data.vector_indexes.get(table_id, index_id, col_id) {
                    if rebuild {
                        for file in &old_vec_idx.files {
                            remove_file_ids.push(file.file_id());
                        }
                        SnapVersion::zero()
                    } else {
                        old_vec_idx.snap_version()
                    }
                } else {
                    SnapVersion::zero()
                };
            for col_lvl in &data.col_levels.levels {
                for col_file in &col_lvl.files {
                    let col_snap_version = col_file.get_snap_version().unwrap_or(1.into());
                    if col_file.has_table(table_id) && col_snap_version > old_idx_snap_ver {
                        let f = col_file.get_file();
                        col_file_ids.push((f.id(), col_lvl.level as u32));
                        total_size += f.size();
                    }
                }
            }
        }
        let vector_index_update = VectorIndexUpdate {
            table_id,
            index_id,
            col_id,
            snap_version,
            schema_file_id: schema_file.get_file_id(),
            col_file_ids,
            remove_file_ids,
            vector_index_build_opts: self.opts.vector_index_build_options,
        };
        if vector_index_removed {
            info!(
                "{} trigger vector index removed in local, table_id: {}, index_id: {}, col_id: {}",
                tag, table_id, index_id, col_id
            );
            let mut cs = pb::ChangeSet::default();
            cs.set_shard_id(shard.id);
            cs.set_shard_ver(shard.ver);
            cs.set_update_vector_index(vector_index_update.to_pb_without_added());
            return Some(Ok(cs));
        }
        req.compaction_tp = CompactionType::VectorIndex(vector_index_update);
        req.input_size = total_size;
        info!("{} trigger vector index update", tag; "total_size" => total_size);
        Some(self.comp_client.compact(req).await)
    }

    pub(crate) fn handle_compact_response(&self, cs: pb::ChangeSet) {
        self.meta_change_listener.on_change_set(cs);
    }

    #[cfg(any(test, feature = "testexport"))]
    pub fn get_max_used_gc_safe_point(&self, region_id: u64) -> TimeStamp {
        use tikv_util::HandyRwLock;

        self.get_shard(region_id)
            .map_or(0.into(), |shard| *shard.max_used_gc_safe_point.rl())
    }
}

/// L1Plus input window: upper-level candidate range + lower-level overlap
/// range, with sizes and the seed's upper/lower ratio.
struct L1PlusInputPick {
    upper_left_idx: usize,
    upper_right_idx: usize,
    upper_size: u64,
    lower_left_idx: usize,
    lower_right_idx: usize,
    lower_size: u64,
    ratio: f64,
}

/// Overlap ratio of a file-GC candidate against `lower_tables`:
/// `overlap-size / candidate-size`. Counts each intersecting SST in full.
pub(crate) fn file_gc_overlap_ratio(
    bound: DataBound<'_>,
    candidate_size: u64,
    lower_tables: &[SsTable],
) -> f64 {
    let (left, right) = bound.get_overlap_data_sets(lower_tables);
    file_gc_overlap_byte_ratio(
        candidate_size,
        Engine::sum_tbl_size(&lower_tables[left..right]),
    )
}

/// Shared byte ratio for candidate selection and obsolete-file diagnostics.
pub(crate) fn file_gc_overlap_byte_ratio(candidate_size: u64, overlap_bytes: u64) -> f64 {
    overlap_bytes as f64 / candidate_size.max(1) as f64
}

/// File-level reclaimable ratio of an L1+ SSTable: the share of physical
/// entries a GC compaction can reclaim — tombstones (delete entry + tombstone)
/// plus old versions. `None` only for an empty file (folds in the
/// divide-by-zero guard).
pub(crate) fn file_gc_ratio(tbl: &SsTable) -> Option<f64> {
    let denom = tbl.entries as u64 + tbl.old_entries as u64;
    (denom != 0).then(|| (tbl.tombs as u64 + tbl.old_entries as u64) as f64 / denom as f64)
}

/// File-level reclaimable ratio of an L0 file, WRITE_CF only — the L0
/// counterpart of `file_gc_ratio`. `None` only for an empty WRITE_CF (folds in
/// the divide-by-zero guard).
pub(crate) fn l0_file_gc_ratio(tbl: &sstable::L0Table) -> Option<f64> {
    let denom = tbl.entries_write_cf() + tbl.old_entries_write_cf();
    (denom != 0).then(|| (tbl.tombs() + tbl.old_entries_write_cf()) as f64 / denom as f64)
}

/// Scheduling score for a file-level GC compaction, strictly below foreground
/// L0/L1 (score > 1.0): with ratio in [0.3, 1.0] this lands in [0.69, 0.90].
pub(crate) fn file_gc_priority_score(ratio: f64) -> f64 {
    // Legacy SSTs can count a historical deletion in both tombs and old entries.
    0.6 + 0.3 * ratio.min(1.0)
}

/// Per-node rate limiter for file-level GC compaction triggers. One bucket for
/// the whole node: it allows at most one trigger per `interval_ns`, bounding
/// how many reclaim compactions pile into the shared compactor budget.
pub(crate) struct FileGcCompactionTriggerLimiter {
    last_trigger_ns: AtomicU64,
}

impl FileGcCompactionTriggerLimiter {
    pub(crate) fn new() -> Self {
        Self {
            last_trigger_ns: AtomicU64::new(0),
        }
    }

    /// Claim the window and return true when at least `interval_ns` has elapsed
    /// since the last claimed trigger. `interval_ns == 0` disables limiting.
    /// `now_ns` / `interval_ns` are passed in so the logic is clock-free and
    /// unit-testable; concurrent callers race via CAS so only one wins per
    /// window.
    pub(crate) fn try_trigger(&self, now_ns: u64, interval_ns: u64) -> bool {
        if interval_ns == 0 {
            return true;
        }
        let last = self.last_trigger_ns.load(Ordering::Acquire);
        // last == 0 means never triggered: always allow the first trigger, even
        // when node uptime (now_ns) is still below interval_ns.
        if last != 0 && now_ns < last.saturating_add(interval_ns) {
            return false;
        }
        self.last_trigger_ns
            .compare_exchange(last, now_ns, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    /// Peek whether a trigger is within the rate-limit window without claiming
    /// it, so callers can skip the candidate scan when a trigger could not run
    /// anyway. `interval_ns == 0` disables limiting (never limited).
    pub(crate) fn is_rate_limited(&self, now_ns: u64, interval_ns: u64) -> bool {
        if interval_ns == 0 {
            return false;
        }
        let last = self.last_trigger_ns.load(Ordering::Acquire);
        // Never triggered (last == 0) is never rate-limited; mirror try_trigger.
        last != 0 && now_ns < last.saturating_add(interval_ns)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum CompactionPriority {
    L0 {
        score: f64,
        /// Only a normal size/count trigger can grant the row-rewrite
        /// permission. Split-boundary work and file GC keep Store
        /// ordering.
        #[serde(default)]
        size_triggered: bool,
        /// Candidate L0 file `pick_candidate_l0_input_indices` scopes input
        /// from. `None` runs the existing all-L0 path.
        #[serde(default)]
        file_candidate: Option<u64>,
    },
    L1Plus {
        cf: isize,
        score: f64,
        level: usize,
        /// Set by the file-level GC tick: `true` runs the file-GC candidate
        /// search, `false` is the size-driven path.
        #[serde(default)]
        file_gc: bool,
    },
    Major {
        score: f64,
        is_manual: bool,
    },
    DestroyRange,
    TruncateTs,
    TrimOverBound,
    GcLockFile,
    GcExtraFile,
    L0ToColumnar,
    ColumnarL0 {
        score: f64,
    },
    ColumnarL1 {
        score: f64,
    },
    ColumnarL2Gc {
        schema_version: i64,
    },
    ColumnarMajor {
        table_ids_to_add: Vec<i64>,
        table_ids_to_clear: Vec<i64>,
        is_manual: bool,
        schema_version: i64,
    },
    ColumnarClear,
    UpdateVectorIndex {
        score: f64,
        table_id: i64,
        index_id: i64,
        col_id: i64,
        rebuild: bool,
    },
    FtsCreateL0 {
        col_file_ids: Vec<u64>,
        active_tracked_indexes: Vec<(i64, i64)>, /* Only these indexes within tracked index will
                                                  * be built */
        snap_version: SnapVersion,
    },
    FtsAddIndex {
        new_indexes: Vec<(i64, i64)>,
    },
    FtsDropIndex {
        dropped_indexes: Vec<(i64, i64)>,
    },
    FtsCompactL0,
    FtsCompactL2 {
        lp_key: Vec<u8>,
        file_ids: Vec<u64>,
    },
    /// Full-L2 compaction of a single logical partition, used to reclaim
    /// tombstones below `safe_ts`.
    FtsFullCompactL2 {
        score: f64,
        lp_key: Vec<u8>,
    },
    FtsCleanup {
        l1_file_ids: Vec<u64>,
        l2_file_ids: Vec<u64>,
    },
}

impl CompactionPriority {
    pub(crate) fn score(&self) -> f64 {
        match self {
            CompactionPriority::L0 { score, .. } => *score,
            CompactionPriority::L1Plus { score, .. } => *score,
            CompactionPriority::Major { score, .. } => *score,
            CompactionPriority::DestroyRange => f64::MAX,
            CompactionPriority::TruncateTs => f64::MAX,
            CompactionPriority::TrimOverBound => f64::MAX,
            CompactionPriority::GcLockFile => 1.5,
            CompactionPriority::GcExtraFile => 1.5,
            CompactionPriority::L0ToColumnar => 2.0,
            CompactionPriority::ColumnarL0 { score } => *score,
            CompactionPriority::ColumnarL1 { score } => *score,
            CompactionPriority::ColumnarL2Gc { .. } => 0.0,
            CompactionPriority::ColumnarMajor { .. } => 1.5,
            CompactionPriority::ColumnarClear => f64::MAX,
            CompactionPriority::UpdateVectorIndex { score, .. } => *score,
            CompactionPriority::FtsCreateL0 { .. } => 2.1,
            CompactionPriority::FtsAddIndex { .. } => 2.2,
            CompactionPriority::FtsDropIndex { .. } => 2.3,
            CompactionPriority::FtsCompactL0 => 1.9,
            CompactionPriority::FtsCompactL2 { .. } => 1.8,
            CompactionPriority::FtsFullCompactL2 { score, .. } => *score,
            CompactionPriority::FtsCleanup { .. } => 1.7,
        }
    }

    pub(crate) fn level(&self) -> isize {
        match self {
            CompactionPriority::L0 { .. } => 0,
            CompactionPriority::L1Plus { level, .. } => *level as isize,
            CompactionPriority::Major { .. } => -1,
            CompactionPriority::DestroyRange => -1,
            CompactionPriority::TruncateTs => -1,
            CompactionPriority::TrimOverBound => -1,
            CompactionPriority::GcLockFile => -1,
            CompactionPriority::GcExtraFile => -1,
            CompactionPriority::L0ToColumnar => 0,
            CompactionPriority::ColumnarL0 { .. } => 0,
            CompactionPriority::ColumnarL1 { .. } => 1,
            CompactionPriority::ColumnarL2Gc { .. } => 2,
            CompactionPriority::ColumnarMajor { .. } => -1,
            CompactionPriority::ColumnarClear => -1,
            CompactionPriority::UpdateVectorIndex { .. } => -1,
            CompactionPriority::FtsCreateL0 { .. } => 0,
            CompactionPriority::FtsAddIndex { .. } => 0,
            CompactionPriority::FtsDropIndex { .. } => 0,
            CompactionPriority::FtsCompactL0 => 0,
            CompactionPriority::FtsCompactL2 { .. } => 0,
            CompactionPriority::FtsFullCompactL2 { .. } => 0,
            CompactionPriority::FtsCleanup { .. } => 0,
        }
    }

    pub(crate) fn cf(&self) -> isize {
        match self {
            CompactionPriority::L0 { .. } => -1,
            CompactionPriority::L1Plus { cf, .. } => *cf,
            CompactionPriority::Major { .. } => -1,
            CompactionPriority::DestroyRange => -1,
            CompactionPriority::TruncateTs => -1,
            CompactionPriority::TrimOverBound => -1,
            CompactionPriority::GcLockFile => 1,
            CompactionPriority::GcExtraFile => 2,
            CompactionPriority::L0ToColumnar => 0,
            CompactionPriority::ColumnarL0 { .. } => -1,
            CompactionPriority::ColumnarL1 { .. } => -1,
            CompactionPriority::ColumnarL2Gc { .. } => -1,
            CompactionPriority::ColumnarMajor { .. } => -1,
            CompactionPriority::ColumnarClear => -1,
            CompactionPriority::UpdateVectorIndex { .. } => -1,
            CompactionPriority::FtsCreateL0 { .. } => -1,
            CompactionPriority::FtsAddIndex { .. } => -1,
            CompactionPriority::FtsDropIndex { .. } => -1,
            CompactionPriority::FtsCompactL0 => -1,
            CompactionPriority::FtsCompactL2 { .. } => -1,
            CompactionPriority::FtsFullCompactL2 { .. } => -1,
            CompactionPriority::FtsCleanup { .. } => -1,
        }
    }
}

impl Ord for CompactionPriority {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        self.score()
            .partial_cmp(&other.score())
            .unwrap_or(CmpOrdering::Equal)
    }
}

impl PartialOrd for CompactionPriority {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        self.score().partial_cmp(&other.score())
    }
}

impl PartialEq for CompactionPriority {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == CmpOrdering::Equal
    }
}

impl Eq for CompactionPriority {}

/// `streamed_inputs` is `Some` only when `tbl_ids` form ONE SST level in key
/// order, the group `open_inputs` opened them as. Ids it did not open, and
/// every id when it is `None`, are read whole into an `InMemFile`.
async fn load_table_files(
    ctx: &CompactionCtx,
    tbl_ids: &[u64],
    opts: dfs::Options,
    for_restore: bool,
    streamed_inputs: Option<&StreamedInputs>,
) -> Result<Vec<Arc<dyn File>>> {
    if ctx.local_dirs.is_empty() {
        return load_table_files_from_dfs(tbl_ids, ctx.dfs.clone(), opts, streamed_inputs).await;
    }

    let (mut files_loaded, files_failed) =
        load_table_files_from_local(tbl_ids, &ctx.local_dirs, for_restore, opts);
    if !files_failed.is_empty() {
        files_loaded
            .extend(load_table_files_from_dfs(&files_failed, ctx.dfs.clone(), opts, None).await?);
    }
    Ok(files_loaded)
}

fn load_table_files_from_local(
    tbl_ids: &[u64],
    local_dirs: &[PathBuf],
    for_restore: bool,
    opts: dfs::Options,
) -> (
    Vec<Arc<dyn File>>, // files_loaded
    Vec<u64>,           // files_failed
) {
    let mut files_loaded: Vec<Arc<dyn File>> = vec![];
    let mut files_failed: Vec<u64> = vec![];
    for &id in tbl_ids {
        let file_name = match opts.file_type {
            FileType::Sst => new_sst_filename(id),
            FileType::Schema => new_schema_filename(id),
            FileType::Columnar => new_columnar_filename(id),
            FileType::TxnChunk => unreachable!("txn chunk should not be loaded from local"),
            FileType::VectorIndex => new_vector_index_filename(id),
            FileType::Blob => new_blob_filename(id),
            FileType::FtsPackedFile => new_fts_packed_filename(id),
            FileType::FtsDedicatedFile => new_fts_dedicated_filename(id),
            FileType::EncryptionDict => new_encryption_dict_filename(id),
            FileType::RaftLogSegmentMeta | FileType::RaftLogSegment => {
                unreachable!("Raft log segment is not a table file")
            }
        };
        let local_dir = get_local_dir(local_dirs, id);
        let file_path = local_dir.join(file_name);
        match LocalFile::open(id, file_path) {
            Ok(f) => files_loaded.push(Arc::new(f)),
            Err(e) => {
                files_failed.push(id);
                if !for_restore {
                    warn!(
                        "load_table_files_from_local: failed to open {}: {:?}",
                        id, e
                    );
                    metrics::ENGINE_LOAD_TABLE_FILES_ERROR
                        .with_label_values(&["compaction"])
                        .inc();
                }
            }
        }
    }
    (files_loaded, files_failed)
}

async fn load_table_files_from_dfs(
    tbl_ids: &[u64],
    fs: Arc<dyn dfs::Dfs>,
    opts: dfs::Options,
    streamed_inputs: Option<&StreamedInputs>,
) -> Result<Vec<Arc<dyn File>>> {
    // Route per id: `open_inputs` already decided which ids are streamed inputs, so
    // an id it holds is served from there and the rest are downloaded whole.
    let streamed_file = |id: u64| streamed_inputs.and_then(|inputs| inputs.file(id));
    let whole_file_ids: Vec<u64> = tbl_ids
        .iter()
        .copied()
        .filter(|id| streamed_file(*id).is_none())
        .collect();

    let mut tasks = Vec::with_capacity(whole_file_ids.len());
    for &id in &whole_file_ids {
        let afs = fs.clone();
        let task = fs.get_runtime().spawn(async move {
            afs.read_file(id, opts)
                .await
                .map(|data| (id, data))
                .map_err(|e| Error::DfsError(e))
        });
        tasks.push(task);
    }
    let results: Vec<(u64, Bytes)> = try_join_all(tasks)
        .await
        .map_err(|e| -> Error { box_err!("load_table_files_from_dfs: {:?}", e) })?
        .into_iter()
        .collect::<Result<Vec<_>>>()?;

    let downloaded: HashMap<u64, Arc<dyn File>> = results
        .into_iter()
        .map(|(id, data)| (id, Arc::new(InMemFile::new(id, data)) as Arc<dyn File>))
        .collect();

    // Reassemble in `tbl_ids` order: `files_to_tables` is positional, so a
    // repeated id gets the same file again. A miss is a routing bug between
    // here and `open_inputs`, so name the id instead of panicking on it.
    tbl_ids
        .iter()
        .map(|id| {
            streamed_file(*id)
                .or_else(|| downloaded.get(id))
                .cloned()
                .ok_or_else(|| box_err!("compaction input {} was not loaded", id))
        })
        .collect()
}

fn files_to_l0_tables(
    files: Vec<Arc<dyn File>>,
    encryption_key: Option<EncryptionKey>,
) -> Vec<sstable::L0Table> {
    files
        .into_iter()
        .map(|f| {
            let encryption_state = encryption_key.to_encryption_state();
            sstable::L0Table::new(f, BlockCache::None, false, encryption_state)
                .unwrap()
                .unwrap()
        })
        .collect()
}

fn files_to_tables(
    files: Vec<Arc<dyn File>>,
    encryption_key: Option<EncryptionKey>,
) -> Vec<sstable::SsTable> {
    files
        .into_iter()
        .map(|f| {
            let encryption_state = encryption_key.to_encryption_state();
            sstable::SsTable::new(f, BlockCache::None, encryption_state).unwrap()
        })
        .collect()
}

fn files_to_columnar_tables(
    files: Vec<Arc<dyn File>>,
    columnar_meta_cache: ColumnarMetaCache,
) -> table::Result<Vec<ColumnarFile>> {
    files
        .into_iter()
        .map(|f| ColumnarFile::open(f, None, columnar_meta_cache.clone()))
        .collect()
}

/// Estimates the bytes of inline values at least `min_blob_size` long in `tbl`,
/// the bytes a compaction would separate into blob tables.
///
/// Tables without the `blob_eligible_inline_size` property fall back to the
/// uncompressed KV size beyond `min_blob_size` per latest version, which nets
/// small values against large ones and counts values already in blob tables.
fn estimate_blob_size(tbl: &sstable::SsTable, min_blob_size: u32) -> u64 {
    tbl.blob_eligible_inline_size.unwrap_or_else(|| {
        tbl.kv_size
            .saturating_sub(tbl.entries as u64 * min_blob_size as u64)
    })
}

/// Loads blob tables the same way as SSTs: local files first, then DFS. A
/// local file that fails to open as a blob table is also loaded from DFS.
async fn load_blob_tables(
    ctx: &CompactionCtx,
    blob_table_ids: &[u64],
    opts: dfs::Options,
    streamed_inputs: Option<&StreamedInputs>,
) -> Result<BlobTables> {
    let opts = opts.with_type(FileType::Blob);
    // Streamed inputs come back from `streamed_inputs`; the rest are loaded as
    // before.
    let files =
        load_table_files(ctx, blob_table_ids, opts, ctx.for_restore, streamed_inputs).await?;
    let mut blob_tables = HashMap::with_capacity(files.len());
    let mut corrupted_local_ids = vec![];
    for file in files {
        match BlobTable::new(file.clone()) {
            Ok(blob_table) => {
                blob_tables.insert(file.id(), blob_table);
            }
            Err(err) if file.path().is_some() => {
                warn!("load_blob_tables: local blob file {} is corrupted, load it from DFS", file.id();
                    "err" => ?err);
                corrupted_local_ids.push(file.id());
            }
            Err(err) => return Err(err.into()),
        }
    }
    for file in load_table_files_from_dfs(&corrupted_local_ids, ctx.dfs.clone(), opts, None).await?
    {
        blob_tables.insert(file.id(), BlobTable::new(file)?);
    }
    debug_assert_eq!(blob_tables.len(), blob_table_ids.len());
    validate_blob_id_map(&ctx.req.blob_id_map, blob_table_ids.iter().copied())?;
    Ok(BlobTables {
        files: blob_tables,
        id_map: ctx.req.blob_id_map.clone(),
    })
}

impl EngineCore {
    /// Returns the blob table build options if blob storage is enabled for the
    /// shard's keyspace.
    fn get_blob_table_build_options_or_none(&self, shard: &Shard) -> Option<BlobTableBuildOptions> {
        if shard.keyspace_id > 0 {
            let conf = self.per_keyspace_configs.get(&shard.keyspace_id)?;
            if conf.enable_blob {
                return Some(self.opts.blob_table_build_options);
            }
        }
        None
    }

    /// Schedules a major compaction for a shard that still holds blob tables
    /// while blob storage is disabled for its keyspace. Without blob build
    /// options, major compaction inlines every referenced value and drops the
    /// blob tables, which no other compaction does.
    pub fn schedule_blob_inline_compaction(&self, shard: &Shard) {
        if self.get_blob_table_build_options_or_none(shard).is_some() {
            return;
        }
        let data = shard.get_data();
        if data.blob_tbl_map.files.is_empty() || data.has_unconverted_l0s() {
            return;
        }
        let mut priority = shard.compaction_priority.write().unwrap();
        if priority.is_none() {
            *priority = Some(CompactionPriority::Major {
                score: 1.0,
                is_manual: false,
            });
        }
    }

    /// Returns the blob table build options for a compaction whose inputs hold
    /// `estimated_blob_size` bytes of large values, or `None` if blob storage
    /// is disabled or the inputs are too small to fill a blob table.
    fn get_blob_table_build_options_for_inputs(
        &self,
        shard: &Shard,
        estimated_blob_size: u64,
    ) -> Option<BlobTableBuildOptions> {
        let build_opts = self.get_blob_table_build_options_or_none(shard)?;
        if estimated_blob_size < build_opts.target_blob_table_size as u64 {
            return None;
        }
        info!(
            "{} build blob in compaction, estimated blob size {}, blob table build options {:?}",
            shard.tag(),
            estimated_blob_size,
            build_opts
        );
        Some(build_opts)
    }
}

pub struct CompactionCtx {
    pub req: Arc<CompactionRequest>,
    pub dfs: Arc<dyn dfs::Dfs>,
    pub compression_lvl: i32,
    pub checksum_type: ChecksumType,
    pub id_allocator: Arc<dyn IdAllocator>,
    pub encryption_key: Option<EncryptionKey>,
    pub local_dirs: Vec<PathBuf>,
    pub for_restore: bool,
    pub columnar_meta_cache: ColumnarMetaCache,

    /// The streamed inputs, opened by `open_inputs` before admission. `None`
    /// reads every input whole into an `InMemFile`; the worker decides it, so
    /// kvengine carries no threshold of its own.
    pub streamed_inputs: Option<StreamedInputs>,
    /// Output bytes one compaction may keep in flight. `compact_for_cf` has no
    /// route to the limiter config, so the cap rides here.
    pub max_inflight_upload_size: u64,
}

fn merge_table_change(
    mut row_tbl: pb::TableChange,
    mut col_tbl: pb::TableChange,
) -> pb::TableChange {
    let mut tb = pb::TableChange::new();
    tb.set_table_deletes(row_tbl.take_table_deletes());
    tb.set_table_creates(row_tbl.take_table_creates());
    tb.set_columnar_deletes(col_tbl.take_columnar_deletes());
    tb.set_columnar_creates(col_tbl.take_columnar_creates());
    tb.file_ids_map = row_tbl.file_ids_map;
    tb.file_ids_map.extend(col_tbl.file_ids_map);
    tb
}

struct LocalIdAllocator {
    id_allocator: Arc<dyn IdAllocator>,
    file_ids: Vec<u64>,
    num_files_quota: usize,
}

impl LocalIdAllocator {
    fn new(id_allocator: Arc<dyn IdAllocator>, file_ids: Vec<u64>) -> Self {
        let num_files_quota = 4096usize.saturating_sub(file_ids.len());
        Self {
            id_allocator,
            file_ids,
            num_files_quota,
        }
    }

    async fn alloc_id(&mut self) -> Result<u64> {
        if self.file_ids.is_empty() && self.num_files_quota > 0 {
            let allocated = self
                .id_allocator
                .alloc_id_async(std::cmp::min(64, self.num_files_quota))
                .await?;
            self.file_ids.extend_from_slice(&allocated);
            self.num_files_quota -= allocated.len();
        }
        self.file_ids
            .pop()
            .ok_or_else(|| Error::ErrAllocId("compaction runs out of file ids".to_string()))
    }
}

impl crate::table::fts::FtsDedSnapVersionAllocator for LocalIdAllocator {
    async fn alloc_snap_version(&mut self) -> anyhow::Result<u64> {
        Ok(self.alloc_id().await?)
    }
}

/// In-place compaction: rewrite row SSTs, columnar tables, and FTS files
/// to filter out data matching the operation spec (destroy range, truncate
/// timestamp, or trim over-bound). Each file is opened, filtered entry by
/// entry, and written back at the same level — no cross-file merging. Inputs
/// are read whole, never by segment.
async fn inplace_compact(
    ctx: &CompactionCtx,
    inplace: &InPlaceCompactionCtx,
    cs: &mut pb::ChangeSet,
    id_allocator: &mut LocalIdAllocator,
) -> Result<()> {
    let mut columnar_stats = CompactionFileStats::default();
    let result: Result<()> = async {
        match &inplace.spec {
            InPlaceCompaction::DestroyRange(del_prefix) => {
                let row_tb = if !inplace.file_ids.is_empty() {
                    compact_destroy_range(
                        ctx,
                        inplace.block_size,
                        &inplace.file_ids,
                        id_allocator,
                        del_prefix,
                        &mut columnar_stats,
                    )
                    .await?
                } else {
                    pb::TableChange::new()
                };
                let col_tb = if !inplace.col_file_ids.is_empty() {
                    compact_destroy_range_for_columnar(
                        ctx,
                        &inplace.columnar_build_opts,
                        &inplace.col_file_ids,
                        id_allocator,
                        inplace.schema_file_id,
                        &inplace.columnar_table_ids,
                        del_prefix,
                        &mut columnar_stats,
                    )
                    .await?
                } else {
                    pb::TableChange::new()
                };
                cs.set_destroy_range(merge_table_change(row_tb, col_tb));
                let update = compact_fts_inplace(
                    ctx,
                    &inplace.spec,
                    &inplace.fts_tasks,
                    &inplace.fts_packed_build_opts,
                    &inplace.fts_dedicated_build_opts,
                    id_allocator,
                )
                .await?;
                append_fts_update(cs, update);
            }
            InPlaceCompaction::TrimOverBound => {
                let row_tb = if !inplace.file_ids.is_empty() {
                    compact_trim_over_bound(
                        ctx,
                        inplace.block_size,
                        &inplace.file_ids,
                        id_allocator,
                        &mut columnar_stats,
                    )
                    .await?
                } else {
                    pb::TableChange::new()
                };
                let col_tb = if !inplace.col_file_ids.is_empty() {
                    compact_trim_over_bound_for_columnar(
                        ctx,
                        &inplace.columnar_build_opts,
                        &inplace.col_file_ids,
                        id_allocator,
                        inplace.schema_file_id,
                        &inplace.columnar_table_ids,
                        &mut columnar_stats,
                    )
                    .await?
                } else {
                    pb::TableChange::new()
                };
                cs.set_trim_over_bound(merge_table_change(row_tb, col_tb));
                let update = compact_fts_inplace(
                    ctx,
                    &inplace.spec,
                    &inplace.fts_tasks,
                    &inplace.fts_packed_build_opts,
                    &inplace.fts_dedicated_build_opts,
                    id_allocator,
                )
                .await?;
                append_fts_update(cs, update);
            }
            InPlaceCompaction::TruncateTs(truncate_ts) => {
                let row_tb = if !inplace.file_ids.is_empty() {
                    compact_truncate_ts(
                        ctx,
                        inplace.block_size,
                        &inplace.file_ids,
                        id_allocator,
                        *truncate_ts,
                        &mut columnar_stats,
                    )
                    .await?
                } else {
                    pb::TableChange::new()
                };
                let col_tb = if !inplace.col_file_ids.is_empty() {
                    compact_truncate_ts_for_columnar(
                        ctx,
                        &inplace.columnar_build_opts,
                        &inplace.col_file_ids,
                        id_allocator,
                        inplace.schema_file_id,
                        &inplace.columnar_table_ids,
                        *truncate_ts,
                        &mut columnar_stats,
                    )
                    .await?
                } else {
                    pb::TableChange::new()
                };
                cs.set_truncate_ts(merge_table_change(row_tb, col_tb));
                let update = compact_fts_inplace(
                    ctx,
                    &inplace.spec,
                    &inplace.fts_tasks,
                    &inplace.fts_packed_build_opts,
                    &inplace.fts_dedicated_build_opts,
                    id_allocator,
                )
                .await?;
                append_fts_update(cs, update);
            }
            InPlaceCompaction::Unknown => unreachable!(),
        }
        Ok(())
    }
    .await;

    match result {
        Ok(()) => {
            /// Map an `InPlaceCompaction` variant to its metric type label.
            fn inplace_spec_type(spec: &InPlaceCompaction) -> &'static str {
                match spec {
                    InPlaceCompaction::DestroyRange(_) => COMPACTION_TYPE_DESTROY_RANGE,
                    InPlaceCompaction::TruncateTs(_) => COMPACTION_TYPE_TRUNCATE_TS,
                    InPlaceCompaction::TrimOverBound => COMPACTION_TYPE_TRIM_OVER_BOUND,
                    InPlaceCompaction::Unknown => unreachable!(),
                }
            }
            columnar_stats.observe(inplace_spec_type(&inplace.spec));
            Ok(())
        }
        Err(e) => Err(e),
    }
}

pub async fn local_compact(ctx: &CompactionCtx) -> Result<pb::ChangeSet> {
    let req = &ctx.req;
    if req.compactor_version != CURRENT_COMPACTOR_VERSION {
        return Err(CompactionNotRetryable(format!(
            "invalid compactor_version {}",
            req.compactor_version
        )));
    }
    let mut cs = pb::ChangeSet::new();
    cs.set_shard_id(req.shard_id);
    cs.set_shard_ver(req.shard_ver);
    let tag = ShardTag::from_comp_req(req);
    info!("start compaction for {}, req {:?}", tag, req);
    let mut id_allocator = LocalIdAllocator::new(ctx.id_allocator.clone(), req.file_ids.clone());
    match &req.compaction_tp {
        CompactionType::InPlaceWithColumnar(inplace) => {
            inplace_compact(ctx, inplace, &mut cs, &mut id_allocator).await?;
        }
        CompactionType::L0(l0_compaction) => {
            cs.set_compaction(l0_compact(ctx, l0_compaction, &mut id_allocator).await?);
        }
        CompactionType::L1Plus(l1_plus_compaction) => {
            cs.set_compaction(l1_plus_compact(ctx, l1_plus_compaction, &mut id_allocator).await?);
        }
        CompactionType::Major(major_compaction) => {
            cs.set_major_compaction(major_compact(ctx, major_compaction, &mut id_allocator).await?);
        }
        CompactionType::Columnar(columnar_compaction) => {
            cs.set_columnar_compaction(
                columnar_compact(ctx, columnar_compaction, &mut id_allocator).await?,
            );
        }
        CompactionType::ColumnarMajor(columnar_major_compaction) => {
            cs.set_columnar_compaction(
                columnar_major_compact(ctx, columnar_major_compaction, &mut id_allocator).await?,
            );
        }
        CompactionType::VectorIndex(update_vec_idx) => {
            cs.set_update_vector_index(
                update_vector_index(ctx, update_vec_idx, &mut id_allocator).await?,
            );
        }
        CompactionType::FtsCreateL0(fts_create_l0_req) => {
            cs.set_fts_update(
                fts_create_l0_update(ctx, fts_create_l0_req, &mut id_allocator).await?,
            );
        }
        CompactionType::FtsAddIndex(fts_add_index_req) => {
            cs.set_fts_update(
                fts_add_index_update(ctx, fts_add_index_req, &mut id_allocator).await?,
            );
        }
        CompactionType::FtsCompactL0(fts_l0_compact_req) => {
            cs.set_fts_update(fts_l0_compact(ctx, fts_l0_compact_req, &mut id_allocator).await?);
        }
        CompactionType::FtsCompactL2(fts_l2_compact_req) => {
            cs.set_fts_update(fts_l2_compact(ctx, fts_l2_compact_req, &mut id_allocator).await?);
        }
        CompactionType::FtsCleanup(fts_cleanup_req) => {
            cs.set_fts_update(fts_cleanup(ctx, fts_cleanup_req).await?);
        }
        CompactionType::Unknown => unreachable!(),
    }
    Ok(cs)
}

pub fn build_inplace_spec_from_ctx(
    spec: &InPlaceCompaction,
    req: &CompactionRequest,
) -> Result<InplaceSpec> {
    match spec {
        InPlaceCompaction::TrimOverBound => {
            let start = req.inner_start().deref().to_vec();
            let end = req.inner_end().deref().to_vec();
            Ok(InplaceSpec::TrimOverbound(FtsKeyRange {
                start: Some(start),
                end: Some(end),
            }))
        }
        InPlaceCompaction::TruncateTs(ts) => Ok(InplaceSpec::TruncateTs { truncate_ts: *ts }),
        InPlaceCompaction::DestroyRange(data) => {
            let prefixes = DeletePrefixes::unmarshal(data, req.keyspace_id())
                .prefixes
                .into_iter()
                .map(|p| OwnedInnerKey::new(Bytes::from(p)).to_vec())
                .collect();
            Ok(InplaceSpec::DestroyRange { prefixes })
        }
        InPlaceCompaction::Unknown => Err(box_err!("unknown inplace compaction spec")),
    }
}

async fn compact_fts_inplace(
    ctx: &CompactionCtx,
    spec: &InPlaceCompaction,
    tasks: &[FtsInplaceTask],
    fts_packed_build_opts: &PackedFileBuilderOptions,
    fts_dedicated_build_opts: &DedicatedFileBuilderOptions,
    id_allocator: &mut LocalIdAllocator,
) -> Result<pb::FtsUpdate> {
    if tasks.is_empty() {
        return Ok(pb::FtsUpdate::default());
    }
    let inplace_spec = build_inplace_spec_from_ctx(spec, &ctx.req)?;
    let mut update = pb::FtsUpdate::default();

    let mut packed_ids = Vec::new();
    let mut dedicated_ids = Vec::new();
    for task in tasks {
        match task.kind {
            FtsFileKind::L0 | FtsFileKind::L1 => packed_ids.push(task.id),
            FtsFileKind::L2 => dedicated_ids.push(task.id),
        }
    }

    let mut packed_files = HashMap::new();
    if !packed_ids.is_empty() {
        let opts = dfs::Options::default()
            .with_shard(ctx.req.shard_id, ctx.req.shard_ver)
            .with_type(FileType::FtsPackedFile);
        let files = load_table_files(ctx, &packed_ids, opts, ctx.for_restore, None).await?;
        for file in files {
            let file_id = file.id();
            let packed = PackedFile::new(file, FtsCache::disabled()).map_err(|e| -> Error {
                box_err!("Failed to open FTS packed file {}: {}", file_id, e)
            })?;
            packed_files.insert(file_id, packed);
        }
    }

    let mut dedicated_files = HashMap::new();
    if !dedicated_ids.is_empty() {
        let opts = dfs::Options::default()
            .with_shard(ctx.req.shard_id, ctx.req.shard_ver)
            .with_type(FileType::FtsDedicatedFile);
        let files = load_table_files(ctx, &dedicated_ids, opts, ctx.for_restore, None).await?;
        for file in files {
            let file_id = file.id();
            let dedicated =
                EDedicatedFile::new(file, FtsCache::disabled()).map_err(|e| -> Error {
                    box_err!("Failed to open FTS dedicated file {}: {}", file_id, e)
                })?;
            dedicated_files.insert(file_id, dedicated);
        }
    }

    let packed_dfs_opts = dfs::Options::default()
        .with_shard(ctx.req.shard_id, ctx.req.shard_ver)
        .with_type(FileType::FtsPackedFile);
    let dedicated_dfs_opts = dfs::Options::default()
        .with_shard(ctx.req.shard_id, ctx.req.shard_ver)
        .with_type(FileType::FtsDedicatedFile);

    for task in tasks {
        match task.kind {
            FtsFileKind::L0 => {
                let file = packed_files.get(&task.id).ok_or_else(|| -> Error {
                    box_err!("missing packed file {} for FTS compaction", task.id)
                })?;
                match rewrite_packed_file(file, &inplace_spec, fts_packed_build_opts)
                    .await
                    .map_err(|e| -> Error {
                        box_err!("Failed to rewrite FTS packed file {}: {}", task.id, e)
                    })? {
                    InplaceResult::NoChange => {}
                    InplaceResult::Removed => {
                        update.mut_l0_remove_files().push(task.id);
                    }
                    InplaceResult::Rewritten { data, summary } => {
                        let new_id = id_allocator.alloc_id().await?;
                        ctx.dfs
                            .create(new_id, data, packed_dfs_opts)
                            .await
                            .map_err(Error::DfsError)?;
                        let info = PackedFile::info(new_id, summary.meta_offset, summary.props);
                        update.mut_l0_add_files().push(info);
                        update.mut_l0_remove_files().push(task.id);
                    }
                }
            }
            FtsFileKind::L1 => {
                let file = packed_files.get(&task.id).ok_or_else(|| -> Error {
                    box_err!("missing packed file {} for FTS compaction", task.id)
                })?;
                match rewrite_packed_file(file, &inplace_spec, fts_packed_build_opts)
                    .await
                    .map_err(|e| -> Error {
                        box_err!("Failed to rewrite FTS packed file {}: {}", task.id, e)
                    })? {
                    InplaceResult::NoChange => {}
                    InplaceResult::Removed => {
                        update.mut_l1_remove_files().push(task.id);
                    }
                    InplaceResult::Rewritten { data, summary } => {
                        let new_id = id_allocator.alloc_id().await?;
                        ctx.dfs
                            .create(new_id, data, packed_dfs_opts)
                            .await
                            .map_err(Error::DfsError)?;
                        let info = PackedFile::info(new_id, summary.meta_offset, summary.props);
                        update.mut_l1_add_files().push(info);
                        update.mut_l1_remove_files().push(task.id);
                    }
                }
            }
            FtsFileKind::L2 => {
                let file = dedicated_files.get(&task.id).ok_or_else(|| -> Error {
                    box_err!("missing dedicated file {} for FTS compaction", task.id)
                })?;
                match rewrite_dedicated_file(file, &inplace_spec, fts_dedicated_build_opts)
                    .await
                    .map_err(|e| -> Error {
                        box_err!("Failed to rewrite FTS dedicated file {}: {}", task.id, e)
                    })? {
                    InplaceResult::NoChange => {}
                    InplaceResult::Removed => {
                        update.mut_l2_remove_files().push(task.id);
                    }
                    InplaceResult::Rewritten { data, summary } => {
                        let new_id = id_allocator.alloc_id().await?;
                        ctx.dfs
                            .create(new_id, data, dedicated_dfs_opts)
                            .await
                            .map_err(Error::DfsError)?;
                        let info = DedicatedFile::info(new_id, summary.meta_offset, summary.props);
                        update.mut_l2_add_files().push(info);
                        update.mut_l2_remove_files().push(task.id);
                    }
                }
            }
        }
    }

    Ok(update)
}

/// Compact files in place to remove data covered by delete prefixes.
async fn compact_destroy_range(
    ctx: &CompactionCtx,
    block_size: usize,
    files: &[(u64, u32, i32)],
    id_allocator: &mut LocalIdAllocator,
    del_prefix: &[u8],
    stats: &mut CompactionFileStats,
) -> Result<pb::TableChange> {
    let req = &ctx.req;
    let dfs = &ctx.dfs;
    let compression_lvl = ctx.compression_lvl;
    let checksum_type = ctx.checksum_type;
    assert!(!del_prefix.is_empty() && !files.is_empty());
    assert!(files.len() <= req.file_ids.len());

    let opts = dfs::Options::default().with_shard(req.shard_id, req.shard_ver);
    let mut table_files: HashMap<u64, Arc<dyn File>> = load_table_files(
        ctx,
        &files.iter().map(|(id, ..)| *id).collect::<Vec<_>>(),
        opts,
        ctx.for_restore,
        None,
    )
    .await?
    .into_iter()
    .map(|file| (file.id(), file))
    .collect();

    let mut destroy = pb::TableChange::new();
    let mut deletes = vec![];
    let mut creates = vec![];
    let del_prefixes = DeletePrefixes::unmarshal(del_prefix, req.keyspace_id());
    let mut tasks = Vec::with_capacity(req.file_ids.len());
    for &(id, level, cf) in files.iter() {
        let mut output_rows: u64 = 0;
        let new_id = id_allocator.alloc_id().await?;
        let mut delete = pb::TableDelete::new();
        delete.set_id(id);
        delete.set_level(level);
        delete.set_cf(cf);
        deletes.push(delete);
        let file = table_files.remove(&id).unwrap();
        let (data, smallest, biggest, meta_offset) = if level == 0 {
            let encryption_state = ctx.encryption_key.to_encryption_state();
            let t = sstable::L0Table::new(file, BlockCache::None, false, encryption_state)
                .unwrap()
                .unwrap();
            stats.input_kv_from_sst += t.kv_size();
            stats.input_rows_from_sst += t.entries() as u64;
            let mut builder = L0Builder::new(
                new_id,
                block_size,
                t.snap_version(),
                checksum_type,
                ctx.encryption_key.clone(),
            );
            if let Some(min_blob_size) = req.min_blob_size {
                builder.set_min_blob_size(min_blob_size);
            }
            for cf in 0..NUM_CFS {
                if let Some(cf_t) = t.get_cf(cf) {
                    let mut iter = cf_t.new_iterator(false, false);
                    iter.seek(req.inner_start())?;
                    while iter.valid() {
                        let key = iter.key();
                        if key >= req.inner_end() {
                            break;
                        }
                        if !del_prefixes.cover_prefix(key) {
                            builder.add(cf, key, &iter.value(), None)?;
                            output_rows += 1;
                        }
                        iter.next_all_version()?;
                    }
                }
            }
            if builder.is_empty() {
                continue;
            }
            let (mut l0_create, data) = builder.finish()?;
            (data, l0_create.take_smallest(), l0_create.take_biggest(), 0)
        } else {
            let encryption_state = ctx.encryption_key.to_encryption_state();
            let t = sstable::SsTable::new(file, BlockCache::None, encryption_state).unwrap();
            stats.input_kv_from_sst += t.kv_size;
            stats.input_rows_from_sst += t.entries as u64;
            let mut builder = sstable::Builder::new(
                new_id,
                block_size,
                t.compression_type(),
                compression_lvl,
                ctx.checksum_type,
                ctx.encryption_key.clone(),
            );
            if let (WRITE_CF, Some(min_blob_size)) = (cf as usize, req.min_blob_size) {
                builder.set_min_blob_size(min_blob_size);
            }
            let mut iter = t.new_iterator(false, false);
            iter.seek(req.inner_start())?;
            while iter.valid() {
                let key = iter.key();
                if key >= req.inner_end() {
                    break;
                }
                if !del_prefixes.cover_prefix(key) {
                    builder.add(key, &iter.value(), None)?;
                    output_rows += 1;
                }
                iter.next_all_version()?;
            }
            if builder.is_empty() {
                continue;
            }
            let mut buf = Vec::with_capacity(builder.estimated_size());
            let res = builder.finish(0, &mut buf)?;
            (buf.into(), res.smallest, res.biggest, res.meta_offset)
        };
        stats.output_compressed_from_sst += data.len() as u64;
        stats.output_rows_from_sst += output_rows;
        let dfs_clone = dfs.clone();
        let task = dfs.get_runtime().spawn(async move {
            dfs_clone
                .create(new_id, data, opts)
                .await
                .map_err(|e| Error::DfsError(e))
        });
        tasks.push(task);
        let create = new_table_create_pb(new_id, level, cf, smallest, biggest, meta_offset);
        creates.push(create);

        destroy.mut_file_ids_map().push(id);
        destroy.mut_file_ids_map().push(new_id);
    }
    let results: Vec<()> = try_join_all(tasks)
        .await
        .map_err(|e| -> Error { box_err!("compact_destroy_range: {:?}", e) })?
        .into_iter()
        .collect::<Result<Vec<_>>>()?;
    debug_assert_eq!(creates.len(), results.len());

    destroy.set_table_deletes(deletes.into());
    destroy.set_table_creates(creates.into());
    Ok(destroy)
}

fn clear_all_columnar_files(files: &[(u64, u32)]) -> pb::TableChange {
    let mut deletes = vec![];
    for &(id, level) in files.iter() {
        let mut delete = pb::ColumnarDelete::new();
        delete.set_id(id);
        delete.set_level(level);
        deletes.push(delete);
    }
    let mut tc = pb::TableChange::new();
    tc.set_columnar_deletes(deletes.into());
    tc
}

async fn compact_destroy_range_for_columnar(
    ctx: &CompactionCtx,
    columnar_build_opts: &ColumnarTableBuildOptions,
    files: &[(u64, u32)],
    id_allocator: &mut LocalIdAllocator,
    schema_file_id: Option<u64>,
    columnar_table_ids: &[i64],
    del_prefix: &[u8],
    stats: &mut CompactionFileStats,
) -> Result<pb::TableChange> {
    let req = &ctx.req;
    assert!(!del_prefix.is_empty() && !files.is_empty());

    if schema_file_id.is_none() || schema_file_id.unwrap() == 0 {
        return Ok(clear_all_columnar_files(files));
    }

    let opts = dfs::Options::default()
        .with_shard(req.shard_id, req.shard_ver)
        .with_type(FileType::Columnar);
    let mut columnar_files: HashMap<u64, Arc<dyn File>> = load_table_files(
        ctx,
        &files.iter().map(|(id, ..)| *id).collect::<Vec<_>>(),
        opts,
        ctx.for_restore,
        None,
    )
    .await?
    .into_iter()
    .map(|file| (file.id(), file))
    .collect();

    let schema_file = {
        let file = load_table_files(
            ctx,
            &[schema_file_id.unwrap()],
            dfs::Options::default().with_type(FileType::Schema),
            false,
            None,
        )
        .await?
        .pop()
        .unwrap();
        SchemaFile::open(file).unwrap()
    };

    let mut deletes = vec![];
    let mut creates = vec![];
    let del_prefixes = Arc::new(DeletePrefixes::unmarshal(del_prefix, req.keyspace_id()));
    let (tx, mut rx) = mpsc::channel(req.file_ids.len());
    let mut cnt = 0;
    let keyspace_id = ApiV2::get_u32_keyspace_id_by_key(&req.outer_start).unwrap_or_default();
    // TODO: remove the sort here after tikv-server upgraded.
    let mut columnar_table_ids = columnar_table_ids.to_vec();
    columnar_table_ids.sort();
    for &(id, level) in files.iter() {
        let file = columnar_files.remove(&id).unwrap();
        let columnar_file = ColumnarFile::open(file, None, ctx.columnar_meta_cache.clone())?;
        stats.input_kv_from_columnar += columnar_file.get_estimated_kv_size() as u64;
        stats.input_rows_from_columnar += columnar_file.estimated_rows()? as u64;
        let mut delete = pb::ColumnarDelete::new();
        delete.set_id(id);
        delete.set_level(level);
        deletes.push(delete);
        if columnar_table_ids.is_empty() {
            continue;
        }
        let mut file_builder = ColumnarFileBuilder::new(
            id_allocator.alloc_id().await?,
            columnar_file.get_snap_version(),
            ctx.encryption_key.clone(),
        );
        for &table_id in &columnar_table_ids {
            let table_row_key_prefix = [
                api_version::ApiV2::get_txn_keyspace_prefix(keyspace_id),
                encode_row_key(table_id, 0),
            ]
            .concat();
            // destroy range used by drop table in TiDB, if the row key be covered by delete
            // prefixes, it means the table is dropped.
            let inner_key = InnerKey::from_outer_key(&table_row_key_prefix);
            if del_prefixes.cover_prefix(inner_key) {
                continue;
            }
            if !columnar_file.has_table(table_id) {
                continue;
            }
            let schema = schema_file.get_table(table_id).unwrap();
            let reader = ColumnarTableReader::new(
                &columnar_file,
                schema.clone(),
                None,
                ctx.encryption_key.clone(),
            )?;
            let mut compact_reader =
                ColumnarCompactReader::new(Box::new(reader), level, schema, req.gc_safe_point);
            compact_reader.set_unbounded_handle_range().await?;
            compact_table_for_columnar(
                ctx,
                &mut compact_reader,
                &mut file_builder,
                schema,
                level,
                &mut cnt,
                tx.clone(),
                columnar_build_opts,
                id_allocator,
                stats,
                CompactionBytesSource::Columnar,
            )
            .await?;
        }
        if file_builder.num_tables() > 0 {
            cnt += 1;
            persist_columnar_file(
                level,
                &mut file_builder,
                tx.clone(),
                ctx.dfs.clone(),
                opts,
                stats,
                CompactionBytesSource::Columnar,
            );
        }
    }
    let mut errors = vec![];
    for _ in 0..cnt {
        match rx.recv().await.unwrap() {
            Err(err) => errors.push(err),
            Ok(create) => {
                creates.push(create);
            }
        }
    }
    if !errors.is_empty() {
        return Err(errors.pop().unwrap().into());
    }
    let mut destroy = pb::TableChange::new();
    destroy.set_columnar_deletes(deletes.into());
    destroy.set_columnar_creates(creates.into());
    Ok(destroy)
}

async fn compact_truncate_ts(
    ctx: &CompactionCtx,
    block_size: usize,
    files: &[(u64, u32, i32)],
    id_allocator: &mut LocalIdAllocator,
    truncate_ts: u64,
    stats: &mut CompactionFileStats,
) -> Result<pb::TableChange> {
    let req = &ctx.req;
    let dfs = &ctx.dfs;
    let compression_lvl = ctx.compression_lvl;
    let checksum_type = ctx.checksum_type;
    assert!(!files.is_empty());

    let opts = dfs::Options::default().with_shard(req.shard_id, req.shard_ver);
    let mut table_files: HashMap<u64, Arc<dyn File>> = load_table_files(
        ctx,
        &files.iter().map(|(id, ..)| *id).collect::<Vec<_>>(),
        opts,
        ctx.for_restore,
        None,
    )
    .await?
    .into_iter()
    .map(|file| (file.id(), file))
    .collect();

    let mut table_change = pb::TableChange::new();
    let mut deletes = vec![];
    let mut creates = vec![];
    let mut tasks = Vec::with_capacity(req.file_ids.len());
    for &(id, level, cf) in files.iter() {
        let mut output_rows: u64 = 0;
        let new_id = id_allocator.alloc_id().await?;
        let file = table_files.remove(&id).unwrap();
        let mut delete = pb::TableDelete::new();
        delete.set_id(id);
        delete.set_level(level);
        delete.set_cf(cf);
        deletes.push(delete);

        let (data, smallest, biggest, meta_offset) = if level == 0 {
            let encryption_state = ctx.encryption_key.to_encryption_state();
            let t = sstable::L0Table::new(file, BlockCache::None, false, encryption_state)
                .unwrap()
                .unwrap();
            stats.input_kv_from_sst += t.kv_size();
            stats.input_rows_from_sst += t.entries() as u64;
            let mut builder = L0Builder::new(
                new_id,
                block_size,
                t.snap_version(),
                checksum_type,
                ctx.encryption_key.clone(),
            );
            if let Some(min_blob_size) = req.min_blob_size {
                builder.set_min_blob_size(min_blob_size);
            }
            for cf in 0..NUM_CFS {
                if let Some(cf_t) = t.get_cf(cf) {
                    let mut iter = cf_t.new_iterator(false, false);
                    iter.rewind()?;
                    while iter.valid() {
                        let key = iter.key();
                        // Keep data in LOCK_CF. Locks would be resolved by TiDB.
                        // TODO: handle async commit
                        if cf == LOCK_CF || iter.version() <= truncate_ts {
                            let value = iter.value();
                            builder.add(cf, key, &value, None)?;
                            output_rows += 1;
                        }
                        iter.next_all_version()?;
                    }
                }
            }
            if builder.is_empty() {
                continue;
            }
            let (mut l0_create, data) = builder.finish()?;
            (data, l0_create.take_smallest(), l0_create.take_biggest(), 0)
        } else {
            let encryption_state = ctx.encryption_key.to_encryption_state();
            let t = sstable::SsTable::new(file, BlockCache::None, encryption_state).unwrap();
            stats.input_kv_from_sst += t.kv_size;
            stats.input_rows_from_sst += t.entries as u64;
            let mut builder = sstable::Builder::new(
                new_id,
                block_size,
                t.compression_type(),
                compression_lvl,
                checksum_type,
                ctx.encryption_key.clone(),
            );
            if let (WRITE_CF, Some(min_blob_size)) = (cf as usize, req.min_blob_size) {
                builder.set_min_blob_size(min_blob_size);
            }
            let mut iter = t.new_iterator(false, false);
            iter.rewind()?;
            while iter.valid() {
                let key = iter.key();
                // Keep data in LOCK_CF. Locks would be resolved by TiDB.
                // TODO: handle async commit
                if cf as usize == LOCK_CF || iter.version() <= truncate_ts {
                    let value = iter.value();
                    builder.add(key, &value, None)?;
                    output_rows += 1;
                }
                iter.next_all_version()?;
            }
            if builder.is_empty() {
                continue;
            }
            let mut buf = Vec::with_capacity(builder.estimated_size());
            let res = builder.finish(0, &mut buf)?;
            (buf.into(), res.smallest, res.biggest, res.meta_offset)
        };
        stats.output_compressed_from_sst += data.len() as u64;
        stats.output_rows_from_sst += output_rows;
        let dfs_clone = dfs.clone();
        let task = dfs.get_runtime().spawn(async move {
            dfs_clone
                .create(new_id, data, opts)
                .await
                .map_err(|e| Error::DfsError(e))
        });
        tasks.push(task);

        let create = new_table_create_pb(new_id, level, cf, smallest, biggest, meta_offset);
        creates.push(create);

        table_change.mut_file_ids_map().push(id);
        table_change.mut_file_ids_map().push(new_id);
    }

    let results: Vec<()> = try_join_all(tasks)
        .await
        .map_err(|e| -> Error { box_err!("compact_truncate_ts: {:?}", e) })?
        .into_iter()
        .collect::<Result<Vec<_>>>()?;
    debug_assert_eq!(creates.len(), results.len());

    table_change.set_table_deletes(deletes.into());
    table_change.set_table_creates(creates.into());
    Ok(table_change)
}

async fn compact_truncate_ts_for_columnar(
    ctx: &CompactionCtx,
    columnar_build_opts: &ColumnarTableBuildOptions,
    files: &[(u64, u32)],
    id_allocator: &mut LocalIdAllocator,
    schema_file_id: Option<u64>,
    columnar_table_ids: &[i64],
    truncate_ts: u64,
    stats: &mut CompactionFileStats,
) -> Result<pb::TableChange> {
    let req = &ctx.req;
    assert!(!files.is_empty());

    if schema_file_id.is_none() || schema_file_id.unwrap() == 0 {
        return Ok(clear_all_columnar_files(files));
    }

    let opts = dfs::Options::default()
        .with_shard(req.shard_id, req.shard_ver)
        .with_type(FileType::Columnar);
    let mut columnar_files: HashMap<u64, Arc<dyn File>> = load_table_files(
        ctx,
        &files.iter().map(|(id, ..)| *id).collect::<Vec<_>>(),
        opts,
        ctx.for_restore,
        None,
    )
    .await?
    .into_iter()
    .map(|file| (file.id(), file))
    .collect();

    let schema_file = {
        let file = load_table_files(
            ctx,
            &[schema_file_id.unwrap()],
            dfs::Options::default().with_type(FileType::Schema),
            false,
            None,
        )
        .await?
        .pop()
        .unwrap();
        SchemaFile::open(file).unwrap()
    };

    let mut deletes = vec![];
    let mut creates = vec![];
    let (tx, mut rx) = mpsc::channel(req.file_ids.len());
    let mut cnt = 0;
    // TODO: remove the sort here after tikv-server upgraded.
    let mut columnar_table_ids = columnar_table_ids.to_vec();
    columnar_table_ids.sort();
    for &(id, level) in files.iter() {
        let file = columnar_files.remove(&id).unwrap();
        let columnar_file = ColumnarFile::open(file, None, ctx.columnar_meta_cache.clone())?;
        stats.input_kv_from_columnar += columnar_file.get_estimated_kv_size() as u64;
        stats.input_rows_from_columnar += columnar_file.estimated_rows()? as u64;
        let mut delete = pb::ColumnarDelete::new();
        delete.set_id(id);
        delete.set_level(level);
        deletes.push(delete);

        if columnar_table_ids.is_empty() {
            continue;
        }
        let mut file_builder = ColumnarFileBuilder::new(
            id_allocator.alloc_id().await?,
            columnar_file.get_snap_version(),
            ctx.encryption_key.clone(),
        );
        for &table_id in &columnar_table_ids {
            let schema = schema_file.get_table(table_id).unwrap();
            if !columnar_file.has_table(table_id) {
                continue;
            }
            let reader = ColumnarTableReader::new(
                &columnar_file,
                schema.clone(),
                None,
                ctx.encryption_key.clone(),
            )?;
            let mut truncate_ts_reader =
                ColumnarTruncateTsReader::new(Box::new(reader), schema, truncate_ts);
            truncate_ts_reader.set_unbounded_handle_range().await?;
            compact_table_for_columnar(
                ctx,
                &mut truncate_ts_reader,
                &mut file_builder,
                schema,
                level,
                &mut cnt,
                tx.clone(),
                columnar_build_opts,
                id_allocator,
                stats,
                CompactionBytesSource::Columnar,
            )
            .await?;
        }
        if file_builder.num_tables() > 0 {
            cnt += 1;
            persist_columnar_file(
                level,
                &mut file_builder,
                tx.clone(),
                ctx.dfs.clone(),
                opts,
                stats,
                CompactionBytesSource::Columnar,
            );
        }
    }
    let mut errors = vec![];
    for _ in 0..cnt {
        match rx.recv().await.unwrap() {
            Err(err) => errors.push(err),
            Ok(create) => {
                creates.push(create);
            }
        }
    }
    if !errors.is_empty() {
        return Err(errors.pop().unwrap().into());
    }
    let mut table_change = pb::TableChange::new();
    table_change.set_columnar_deletes(deletes.into());
    table_change.set_columnar_creates(creates.into());
    info!(
        "finish columnar truncate_ts compaction, table_change {:?}",
        table_change
    );
    Ok(table_change)
}

/// Compact files in place to remove data out of shard bound.
async fn compact_trim_over_bound(
    ctx: &CompactionCtx,
    block_size: usize,
    files: &[(u64, u32, i32)],
    id_allocator: &mut LocalIdAllocator,
    stats: &mut CompactionFileStats,
) -> Result<pb::TableChange> {
    let req = &ctx.req;
    let dfs = &ctx.dfs;
    let compression_lvl = ctx.compression_lvl;
    let checksum_tp = ctx.checksum_type;
    assert!(!files.is_empty());
    assert!(files.len() <= req.file_ids.len());

    let opts = dfs::Options::default().with_shard(req.shard_id, req.shard_ver);
    let mut table_files: HashMap<u64, Arc<dyn File>> = load_table_files(
        ctx,
        &files.iter().map(|(id, ..)| *id).collect::<Vec<_>>(),
        opts,
        ctx.for_restore,
        None,
    )
    .await?
    .into_iter()
    .map(|file| (file.id(), file))
    .collect();

    let mut table_change = pb::TableChange::new();
    let mut deletes = vec![];
    let mut creates = vec![];
    let mut tasks = Vec::with_capacity(req.file_ids.len());
    for &(id, level, cf) in files.iter() {
        let mut output_rows: u64 = 0;
        let new_id = id_allocator.alloc_id().await?;
        let file = table_files.remove(&id).unwrap();

        let mut delete = pb::TableDelete::new();
        delete.set_id(id);
        delete.set_level(level);
        delete.set_cf(cf);
        deletes.push(delete);

        let (data, smallest, biggest, meta_offset) = if level == 0 {
            let encryption_state = ctx.encryption_key.to_encryption_state();
            let t = sstable::L0Table::new(file, BlockCache::None, false, encryption_state)
                .unwrap()
                .unwrap();
            stats.input_kv_from_sst += t.kv_size();
            stats.input_rows_from_sst += t.entries() as u64;
            let mut builder = L0Builder::new(
                new_id,
                block_size,
                t.snap_version(),
                checksum_tp,
                ctx.encryption_key.clone(),
            );
            if let Some(min_blob_size) = req.min_blob_size {
                builder.set_min_blob_size(min_blob_size);
            }
            for cf in 0..NUM_CFS {
                if let Some(cf_t) = t.get_cf(cf) {
                    let mut iter = cf_t.new_iterator(false, false);
                    iter.seek(req.inner_start())?;
                    while iter.valid() {
                        let key = iter.key();
                        if key >= req.inner_end() {
                            break;
                        }
                        builder.add(cf, key, &iter.value(), None)?;
                        output_rows += 1;
                        iter.next_all_version()?;
                    }
                }
            }
            if builder.is_empty() {
                continue;
            }
            let (mut l0_create, data) = builder.finish()?;
            (data, l0_create.take_smallest(), l0_create.take_biggest(), 0)
        } else {
            let encryption_state = ctx.encryption_key.to_encryption_state();
            let t = sstable::SsTable::new(file, BlockCache::None, encryption_state).unwrap();
            stats.input_kv_from_sst += t.kv_size;
            stats.input_rows_from_sst += t.entries as u64;
            let mut builder = sstable::Builder::new(
                new_id,
                block_size,
                t.compression_type(),
                compression_lvl,
                checksum_tp,
                ctx.encryption_key.clone(),
            );
            if let (WRITE_CF, Some(min_blob_size)) = (cf as usize, req.min_blob_size) {
                builder.set_min_blob_size(min_blob_size);
            }
            let mut iter = t.new_iterator(false, false);
            iter.seek(req.inner_start())?;
            while iter.valid() {
                let key = iter.key();
                if key >= req.inner_end() {
                    break;
                }
                builder.add(key, &iter.value(), None)?;
                output_rows += 1;
                iter.next_all_version()?;
            }
            if builder.is_empty() {
                continue;
            }
            let mut buf = Vec::with_capacity(builder.estimated_size());
            let res = builder.finish(0, &mut buf)?;
            (buf.into(), res.smallest, res.biggest, res.meta_offset)
        };
        stats.output_compressed_from_sst += data.len() as u64;
        stats.output_rows_from_sst += output_rows;
        let dfs_clone = dfs.clone();
        let task = dfs.get_runtime().spawn(async move {
            dfs_clone
                .create(new_id, data, opts)
                .await
                .map_err(|e| Error::DfsError(e))
        });
        tasks.push(task);

        let create = new_table_create_pb(new_id, level, cf, smallest, biggest, meta_offset);
        creates.push(create);

        table_change.mut_file_ids_map().push(id);
        table_change.mut_file_ids_map().push(new_id);
    }

    let results: Vec<()> = try_join_all(tasks)
        .await
        .map_err(|e| -> Error { box_err!("compact_trim_over_bound: {:?}", e) })?
        .into_iter()
        .collect::<Result<Vec<_>>>()?;
    debug_assert_eq!(creates.len(), results.len());

    table_change.set_table_deletes(deletes.into());
    table_change.set_table_creates(creates.into());
    Ok(table_change)
}

async fn compact_trim_over_bound_for_columnar(
    ctx: &CompactionCtx,
    columnar_build_opts: &ColumnarTableBuildOptions,
    files: &[(u64, u32)],
    id_allocator: &mut LocalIdAllocator,
    schema_file_id: Option<u64>,
    columnar_table_ids: &[i64],
    stats: &mut CompactionFileStats,
) -> Result<pb::TableChange> {
    let req = &ctx.req;
    assert!(!files.is_empty());
    assert!(files.len() <= req.file_ids.len());

    if schema_file_id.is_none() || schema_file_id.unwrap() == 0 {
        return Ok(clear_all_columnar_files(files));
    }

    let opts = dfs::Options::default()
        .with_shard(req.shard_id, req.shard_ver)
        .with_type(FileType::Columnar);
    let mut columnar_files: HashMap<u64, Arc<dyn File>> = load_table_files(
        ctx,
        &files.iter().map(|(id, ..)| *id).collect::<Vec<_>>(),
        opts,
        ctx.for_restore,
        None,
    )
    .await?
    .into_iter()
    .map(|file| (file.id(), file))
    .collect();

    let schema_file = {
        let file = load_table_files(
            ctx,
            &[schema_file_id.unwrap()],
            dfs::Options::default().with_type(FileType::Schema),
            false,
            None,
        )
        .await?
        .pop()
        .unwrap();
        SchemaFile::open(file).unwrap()
    };

    let mut deletes = vec![];
    let mut creates = vec![];
    let (tx, mut rx) = mpsc::channel(req.file_ids.len());
    let mut cnt = 0;
    // TODO: remove the sort here after tikv-server upgraded.
    let mut columnar_table_ids = columnar_table_ids.to_vec();
    columnar_table_ids.sort();
    for &(id, level) in files.iter() {
        let file = columnar_files.remove(&id).unwrap();
        let columnar_file = ColumnarFile::open(file, None, ctx.columnar_meta_cache.clone())?;
        stats.input_kv_from_columnar += columnar_file.get_estimated_kv_size() as u64;
        stats.input_rows_from_columnar += columnar_file.estimated_rows()? as u64;
        let mut delete = pb::ColumnarDelete::new();
        delete.set_id(id);
        delete.set_level(level);
        deletes.push(delete);
        if columnar_table_ids.is_empty() {
            continue;
        }
        let mut file_builder = ColumnarFileBuilder::new(
            id_allocator.alloc_id().await?,
            columnar_file.get_snap_version(),
            ctx.encryption_key.clone(),
        );
        for &table_id in &columnar_table_ids {
            if !columnar_file.has_table(table_id) {
                continue;
            }
            let schema = schema_file.get_table(table_id).unwrap();
            let reader = ColumnarTableReader::new(
                &columnar_file,
                schema.clone(),
                None,
                ctx.encryption_key.clone(),
            )?;
            let mut compact_reader =
                ColumnarCompactReader::new(Box::new(reader), level, schema, req.gc_safe_point);
            if !set_columnar_reader_handle_range(&mut compact_reader, req, table_id).await? {
                continue;
            }
            compact_table_for_columnar(
                ctx,
                &mut compact_reader,
                &mut file_builder,
                schema,
                level,
                &mut cnt,
                tx.clone(),
                columnar_build_opts,
                id_allocator,
                stats,
                CompactionBytesSource::Columnar,
            )
            .await?;
        }
        if file_builder.num_tables() > 0 {
            cnt += 1;
            persist_columnar_file(
                level,
                &mut file_builder,
                tx.clone(),
                ctx.dfs.clone(),
                opts,
                stats,
                CompactionBytesSource::Columnar,
            );
        }
    }

    let mut errors = vec![];
    for _ in 0..cnt {
        match rx.recv().await.unwrap() {
            Err(err) => errors.push(err),
            Ok(create) => {
                creates.push(create);
            }
        }
    }
    if !errors.is_empty() {
        return Err(errors.pop().unwrap().into());
    }
    let mut table_change = pb::TableChange::new();
    table_change.set_columnar_deletes(deletes.into());
    table_change.set_columnar_creates(creates.into());
    info!(
        "finish columnar trim over bound compaction, table_change: {:?}",
        table_change
    );
    Ok(table_change)
}

#[derive(Debug)]
enum FilePersistResult {
    TableCreate(pb::TableCreate),
    BlobTableCreate(pb::BlobCreate),
}

/// Output bytes one compaction may keep in flight. A single file of any size is
/// admitted on its own, so this only bounds several small ones uploading at
/// once. Raising it means re-checking the admission reservation against the pod
/// budget.
pub const DEFAULT_MAX_INFLIGHT_UPLOAD_SIZE: u64 = 64 * 1024 * 1024;

/// Depth of the completion queue the merge always drains. An upload that finds
/// it full waits, holding only its result: the buffer is already gone by then.
const OUTPUT_UPLOAD_CHANNEL_CAP: usize = 16;

/// Output uploads of one compaction: throttles how many bytes may sit in memory
/// while their uploads run, and collects what they produced. Owning the channel
/// is what keeps an upload's buffer from outliving the request.
struct OutputUploads {
    tx: mpsc::Sender<(u64, dfs::Result<FilePersistResult>)>,
    rx: mpsc::Receiver<(u64, dfs::Result<FilePersistResult>)>,
    inflight_bytes: u64,
    max_inflight_bytes: u64,
    sst_creates: Vec<pb::TableCreate>,
    blob_creates: Vec<pb::BlobCreate>,
}

impl OutputUploads {
    fn new(max_inflight_bytes: u64) -> Self {
        let (tx, rx) = mpsc::channel(OUTPUT_UPLOAD_CHANNEL_CAP);
        Self {
            tx,
            rx,
            inflight_bytes: 0,
            max_inflight_bytes,
            sst_creates: vec![],
            blob_creates: vec![],
        }
    }

    /// Receives completions until `bytes` more fit under the cap, then charges
    /// them. Always lets the first one through, so an output larger than the
    /// cap cannot wait for itself.
    async fn acquire(&mut self, bytes: u64) -> Result<()> {
        while self.inflight_bytes > 0 && self.inflight_bytes + bytes > self.max_inflight_bytes {
            self.recv_one().await?;
        }
        self.inflight_bytes += bytes;
        Ok(())
    }

    /// Receives every outstanding completion and returns what they produced,
    /// including what `acquire` collected mid-merge. Called on the success and
    /// the error path alike, so it drains before reporting the first error.
    async fn finish(&mut self) -> Result<(Vec<pb::TableCreate>, Vec<pb::BlobCreate>)> {
        let mut first_err = None;
        while self.inflight_bytes > 0 {
            if let Err(err) = self.recv_one().await {
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
        }
        match first_err {
            Some(err) => Err(err),
            None => Ok((
                std::mem::take(&mut self.sst_creates),
                std::mem::take(&mut self.blob_creates),
            )),
        }
    }

    /// Releases the completion's bytes whether its upload succeeded or not: the
    /// cap is on bytes held, and a failed upload has dropped its buffer too.
    async fn recv_one(&mut self) -> Result<()> {
        // `self` holds a sender, so the channel never closes. `inflight_bytes`
        // is the only thing that says a completion is still coming.
        let (bytes, res) = self.rx.recv().await.unwrap();
        self.inflight_bytes -= bytes;
        match res? {
            FilePersistResult::TableCreate(tbl_create) => self.sst_creates.push(tbl_create),
            FilePersistResult::BlobTableCreate(blob_create) => self.blob_creates.push(blob_create),
        }
        Ok(())
    }
}

/// Builds the SST and hands its upload to `uploads`, waiting first until the
/// buffer fits under the in-flight cap. The build runs before the wait: a build
/// failure returns without charging anything, which is what lets `finish`
/// terminate.
async fn persist_sst(
    id: u64,
    cf: usize,
    target_lvl: u32,
    builder: &mut sstable::Builder,
    uploads: &mut OutputUploads,
    fs: Arc<dyn dfs::Dfs>,
    opts: dfs::Options,
    output_compressed_bytes: &mut u64,
) -> Result<()> {
    let mut buf = Vec::with_capacity(builder.estimated_size());
    let res = builder.finish(0, &mut buf).map_err(|err| -> Error {
        box_err!(
            "persist_sst build failed: id={}, cf={}, level={}: {}",
            id,
            cf,
            target_lvl,
            err
        )
    })?;
    *output_compressed_bytes += buf.len() as u64;
    // The capacity was sized for the last block uncompressed, so a large block
    // that compresses well leaves most of it unused. The upload holds the whole
    // allocation while it is charged only `len`; drop the excess first.
    buf.shrink_to_fit();
    let tbl_create = new_table_create_pb(
        id,
        target_lvl,
        cf as i32,
        res.smallest,
        res.biggest,
        res.meta_offset,
    );

    let bytes = buf.len() as u64;
    uploads.acquire(bytes).await?;
    let tx = uploads.tx.clone();
    let fs_clone = fs.clone();
    fs.get_runtime().spawn(async move {
        let res = fs_clone
            .create(id, buf.into(), opts)
            .await
            .map(|_| FilePersistResult::TableCreate(tbl_create));
        let _ = tx
            .send((bytes, res))
            .await
            .map_err(|e| warn!("{} persist_sst: {:?}", id, e));
    });
    Ok(())
}

async fn persist_blob_table(
    builder: &mut BlobTableBuilder,
    uploads: &mut OutputUploads,
    fs: Arc<dyn dfs::Dfs>,
    mut opts: dfs::Options,
) -> Result<()> {
    let id = builder.get_fid();
    let buf = builder.finish();
    let (smallest, biggest) = builder.smallest_biggest_key();
    let meta_off = builder.meta_offset() as u32;
    let blob_table_create = new_blob_create_pb(id, smallest.to_vec(), biggest.to_vec(), meta_off);

    let bytes = buf.len() as u64;
    uploads.acquire(bytes).await?;
    let tx = uploads.tx.clone();
    let fs_clone = fs.clone();
    opts.file_type = FileType::Blob;
    fs.get_runtime().spawn(async move {
        let res = fs_clone
            .create(id, buf, opts)
            .await
            .map(|_| FilePersistResult::BlobTableCreate(blob_table_create));
        let _ = tx
            .send((bytes, res))
            .await
            .map_err(|e| warn!("{} persist_blob_table: {:?}", id, e));
    });
    Ok(())
}

const COMPACTION_TYPE_L0: &str = "l0";
const COMPACTION_TYPE_L0_FILE_GC: &str = "l0_file_gc";
const COMPACTION_TYPE_L1_PLUS: &str = "l1_plus";
const COMPACTION_TYPE_L1_PLUS_FILE_GC: &str = "l1_plus_file_gc";
const COMPACTION_TYPE_L1_PLUS_FILE_GC_L3: &str = "l1_plus_file_gc_l3";
const COMPACTION_TYPE_MAJOR: &str = "major";
const COMPACTION_TYPE_COLUMNAR_MAJOR: &str = "columnar_major";
const COMPACTION_TYPE_COLUMNAR: &str = "columnar";
const COMPACTION_TYPE_L0_TO_COLUMNAR: &str = "l0_to_columnar";
const COMPACTION_TYPE_COLUMNAR_L0: &str = "columnar_l0";
const COMPACTION_TYPE_COLUMNAR_L1: &str = "columnar_l1";
const COMPACTION_TYPE_COLUMNAR_MAJOR_FROM_COL: &str = "columnar_major_from_col";
const COMPACTION_TYPE_COLUMNAR_L2_GC: &str = "columnar_l2_gc";
const COMPACTION_TYPE_COLUMNAR_MAJOR_FROM_SST: &str = "columnar_major_from_sst";
const COMPACTION_TYPE_COLUMNAR_CLEAR: &str = "columnar_clear";
const COMPACTION_TYPE_DESTROY_RANGE: &str = "destroy_range";
const COMPACTION_TYPE_TRUNCATE_TS: &str = "truncate_ts";
const COMPACTION_TYPE_TRIM_OVER_BOUND: &str = "trim_over_bound";

fn l0_compaction_metrics_type(file_candidate: Option<u64>) -> &'static str {
    if file_candidate.is_some() {
        COMPACTION_TYPE_L0_FILE_GC
    } else {
        COMPACTION_TYPE_L0
    }
}

fn l1_plus_compaction_metrics_type(
    file_gc: bool,
    level: usize,
    bottommost_level: usize,
) -> &'static str {
    if file_gc {
        if level == bottommost_level {
            COMPACTION_TYPE_L1_PLUS_FILE_GC_L3
        } else {
            COMPACTION_TYPE_L1_PLUS_FILE_GC
        }
    } else {
        COMPACTION_TYPE_L1_PLUS
    }
}

/// Per-task compaction I/O statistics.
///
/// Accumulates input KV size and output compressed size, split by source
/// (SST row-format vs columnar-format).
struct CompactionFileStats {
    /// Wall-clock instant when this stats accumulator was created.
    start: Instant,
    /// Sum of `kv_size` from source SST (row-format) tables.
    input_kv_from_sst: u64,
    /// Sum of estimated KV size from source columnar tables.
    input_kv_from_columnar: u64,
    /// Compressed bytes of output files produced from SST-sourced data.
    output_compressed_from_sst: u64,
    /// Compressed bytes of output files produced from columnar-sourced data.
    output_compressed_from_columnar: u64,
    /// Sum of `entries` from source SST (row-format) tables.
    input_rows_from_sst: u64,
    /// Sum of estimated rows from source columnar tables.
    input_rows_from_columnar: u64,
    /// Rows written to output SST files.
    output_rows_from_sst: u64,
    /// Rows written to output columnar files.
    output_rows_from_columnar: u64,
    /// Original SST KV bytes of entries converted to columnar.
    converted_kv_bytes: u64,
}

impl Default for CompactionFileStats {
    fn default() -> Self {
        Self {
            // sets `start` to `Instant::now()` so that elapsed is captured
            // automatically without the caller managing a separate timer.
            start: Instant::now(),
            input_kv_from_sst: 0,
            input_kv_from_columnar: 0,
            output_compressed_from_sst: 0,
            output_compressed_from_columnar: 0,
            input_rows_from_sst: 0,
            input_rows_from_columnar: 0,
            output_rows_from_sst: 0,
            output_rows_from_columnar: 0,
            converted_kv_bytes: 0,
        }
    }
}

/// Which input format a particular output file originated from.
///
/// Used by `CompactionFileStats::record_source` so that compressed output
/// bytes are attributed to the correct `format` label in
/// `ENGINE_COMPACTION_PROCESS_BYTES_TOTAL`.
#[derive(Clone, Copy)]
enum CompactionBytesSource {
    /// Output was produced from row-format SST tables.
    Sst,
    /// Output was produced from columnar-format tables.
    Columnar,
}

impl CompactionFileStats {
    /// Accumulate compressed output bytes, tagged with the input source they
    /// originated from.
    fn record_source(&mut self, source: CompactionBytesSource, bytes: u64) {
        match source {
            CompactionBytesSource::Sst => self.output_compressed_from_sst += bytes,
            CompactionBytesSource::Columnar => self.output_compressed_from_columnar += bytes,
        }
    }

    /// Report accumulated input/output bytes and task throughput to the global
    /// metrics. Elapsed time is computed from `self.start` automatically.
    fn observe(&self, compaction_type: &str) {
        if self.input_kv_from_sst > 0 {
            ENGINE_COMPACTION_PROCESS_BYTES_TOTAL
                .with_label_values(&[compaction_type, "input_kv", "sst"])
                .inc_by(self.input_kv_from_sst);
        }
        if self.input_kv_from_columnar > 0 {
            ENGINE_COMPACTION_PROCESS_BYTES_TOTAL
                .with_label_values(&[compaction_type, "input_kv", "columnar"])
                .inc_by(self.input_kv_from_columnar);
        }
        if self.output_compressed_from_sst > 0 {
            ENGINE_COMPACTION_PROCESS_BYTES_TOTAL
                .with_label_values(&[compaction_type, "output_compressed", "sst"])
                .inc_by(self.output_compressed_from_sst);
        }
        if self.output_compressed_from_columnar > 0 {
            ENGINE_COMPACTION_PROCESS_BYTES_TOTAL
                .with_label_values(&[compaction_type, "output_compressed", "columnar"])
                .inc_by(self.output_compressed_from_columnar);
        }

        if self.input_rows_from_sst > 0 {
            ENGINE_COMPACTION_PROCESS_ROWS_TOTAL
                .with_label_values(&[compaction_type, "input_row", "sst"])
                .inc_by(self.input_rows_from_sst);
        }
        if self.input_rows_from_columnar > 0 {
            ENGINE_COMPACTION_PROCESS_ROWS_TOTAL
                .with_label_values(&[compaction_type, "input_row", "columnar"])
                .inc_by(self.input_rows_from_columnar);
        }
        if self.output_rows_from_sst > 0 {
            ENGINE_COMPACTION_PROCESS_ROWS_TOTAL
                .with_label_values(&[compaction_type, "output_row", "sst"])
                .inc_by(self.output_rows_from_sst);
        }
        if self.output_rows_from_columnar > 0 {
            ENGINE_COMPACTION_PROCESS_ROWS_TOTAL
                .with_label_values(&[compaction_type, "output_row", "columnar"])
                .inc_by(self.output_rows_from_columnar);
        }

        // input bytes (uncompressed)
        let input_kv_bytes = self.input_kv_from_sst + self.input_kv_from_columnar;
        if input_kv_bytes == 0 {
            return;
        }
        let elapsed = self.start.saturating_elapsed();
        if elapsed.is_zero() {
            return;
        }
        let throughput = input_kv_bytes as f64 / elapsed.as_secs_f64();
        ENGINE_COMPACTION_TASK_HANDLED_BYTES_THROUGHPUT
            .with_label_values(&[compaction_type])
            .observe(throughput);

        let input_rows = self.input_rows_from_sst + self.input_rows_from_columnar;
        if input_rows > 0 {
            let throughput = input_rows as f64 / elapsed.as_secs_f64();
            ENGINE_COMPACTION_TASK_HANDLED_ROWS_THROUGHPUT
                .with_label_values(&[compaction_type])
                .observe(throughput);
        }
    }
}

fn persist_columnar_file(
    target_lvl: u32,
    builder: &mut ColumnarFileBuilder,
    tx: mpsc::Sender<dfs::Result<pb::ColumnarCreate>>,
    fs: Arc<dyn dfs::Dfs>,
    opts: dfs::Options,
    output_stats: &mut CompactionFileStats,
    bytes_source: CompactionBytesSource,
) {
    let id = builder.file_id;
    let (buf, meta_offset) = builder.build();
    output_stats.record_source(bytes_source, buf.len() as u64);
    let columnar_create = new_columnar_create_pb(
        id,
        target_lvl,
        builder.smallest.clone(),
        builder.biggest.clone(),
        meta_offset as u32,
        builder.get_snap_version(),
    );
    let fs_clone = fs.clone();
    fs.get_runtime().spawn(async move {
        let _ = tx
            .send(
                fs_clone
                    .create(id, buf.into(), opts.with_type(FileType::Columnar))
                    .await
                    .map(|_| columnar_create),
            )
            .await
            .map_err(|e| warn!("{} persist_columnar_file: {:?}", id, e));
    });
}

/// Wraps `compact_for_cf_internal` so `finish` also runs when the merge fails:
/// a spawned upload holds its buffer until it completes, so the request may not
/// return while one is still running.
async fn compact_for_cf(
    ctx: &CompactionCtx,
    iter: &mut Box<dyn table::Iterator>,
    gc_safe_point: u64,
    opts: dfs::Options,
    cf: usize,
    target_lvl: u32,
    sst_config: &TableBuilderOptions,
    bt_config: Option<BlobTableBuildOptions>,
    keep_latest_obsolete_tombstone: bool,
    blob_tables: &BlobTables,
    id_allocator: &mut LocalIdAllocator,
    stats: &mut CompactionFileStats,
) -> Result<(Vec<TableCreate>, Vec<BlobCreate>)> {
    let mut uploads = OutputUploads::new(ctx.max_inflight_upload_size);
    let merged = compact_for_cf_internal(
        ctx,
        iter,
        gc_safe_point,
        opts,
        cf,
        target_lvl,
        sst_config,
        bt_config,
        keep_latest_obsolete_tombstone,
        blob_tables,
        id_allocator,
        stats,
        &mut uploads,
    )
    .await;
    // The merge error wins over an upload error, but both paths drain first.
    merged.and(uploads.finish().await)
}

async fn compact_for_cf_internal(
    ctx: &CompactionCtx,
    iter: &mut Box<dyn table::Iterator>,
    gc_safe_point: u64,
    opts: dfs::Options,
    cf: usize,
    target_lvl: u32,
    sst_config: &TableBuilderOptions,
    bt_config: Option<BlobTableBuildOptions>,
    keep_latest_obsolete_tombstone: bool,
    blob_tables: &BlobTables,
    id_allocator: &mut LocalIdAllocator,
    stats: &mut CompactionFileStats,
    uploads: &mut OutputUploads,
) -> Result<()> {
    let shard_id = ctx.req.shard_id;
    let start = ctx.req.inner_start();
    let end = ctx.req.inner_end();
    let fs = &ctx.dfs;
    let compression_lvl = ctx.compression_lvl;
    let checksum_tp = ctx.checksum_type;
    let mut cur_sst_id = id_allocator.alloc_id().await?;

    let mut sst_builder = sstable::Builder::new(
        cur_sst_id,
        sst_config.block_size,
        sst_config.compression_tps[target_lvl as usize - 1],
        compression_lvl,
        checksum_tp,
        ctx.encryption_key.clone(),
    );
    if cf == LOCK_CF {
        sst_builder.set_is_lock_cf();
    }
    if let (WRITE_CF, Some(min_blob_size)) = (cf, ctx.req.min_blob_size) {
        sst_builder.set_min_blob_size(min_blob_size);
    }
    // Own the blob record read from the original blob table and its decoded
    // value. `Value::fill_in_blob` only keeps a pointer, so they must outlive
    // the `sst_builder.add` call of the entry.
    let mut blob_entry: Bytes;
    let mut decompressed_blob_buf = vec![];
    let mut decryption_buf = vec![];
    let effective_bt_config = if cf == WRITE_CF { bt_config } else { None };
    let mut blob_table_builder = if let Some(config) = effective_bt_config {
        let blob_table_id = id_allocator.alloc_id().await?;
        Some((
            config,
            BlobTableBuilder::new_with_checksum_type(
                blob_table_id,
                config.compression_type,
                compression_lvl,
                config.min_blob_size,
                config.block_size,
                ctx.encryption_key.clone(),
                checksum_tp,
            ),
        ))
    } else {
        None
    };
    let mut output_compressed_bytes: u64 = 0;
    let mut output_rows: u64 = 0;
    let mut last_key = BytesMut::new();
    // Whether to skip the entry if it has the same key as the last entry iterated.
    // This will be set to true when:
    //   * The last entry is the latest version of a key that is before the GC safe
    //     point.
    //   * Or this function is iterating the LOCK CF.
    let mut skip_same_key = false;
    table::with_not_ready_retry(|| iter.seek(start)).await?;
    while iter.valid() && iter.key() < end {
        let key = iter.key();
        // See if we need to skip this key.
        if key.deref() == last_key {
            if skip_same_key {
                table::next_all_version_async(iter.as_mut()).await?;
                continue;
            }
        } else {
            // A new key is met.
            if !last_key.is_empty() {
                // Check if we need to rotate to a new SST. Blob bytes referenced
                // by the SST count toward its size, because split keys and
                // buckets are sampled at SST boundaries.
                let sst_logical_size =
                    sst_builder.estimated_size() as u64 + sst_builder.get_total_blob_size();
                if sst_logical_size > sst_config.max_table_size as u64 {
                    // Rotation happens only here, in the new-key branch, so the
                    // persisted SST's biggest key (`last_key`) never equals the
                    // next SST's smallest (`key`): a key's versions stay in one
                    // file.
                    debug_assert!(
                        key.deref() != last_key,
                        "compaction split a user key's versions across two output SSTs"
                    );
                    persist_sst(
                        cur_sst_id,
                        cf,
                        target_lvl,
                        &mut sst_builder,
                        uploads,
                        fs.clone(),
                        opts,
                        &mut output_compressed_bytes,
                    )
                    .await?;
                    cur_sst_id = id_allocator.alloc_id().await?;
                    sst_builder.reset(cur_sst_id);
                }
            }
            last_key.clear();
            last_key.extend_from_slice(key.deref());
            skip_same_key = false;
        }

        let mut val = iter.value();
        // Only consider the versions which are below the minReadTs, otherwise, we might
        // end up discarding the only valid version for a running transaction.
        if cf == LOCK_CF || val.version <= gc_safe_point {
            // key is the latest readable version of this key, so we simply discard all the
            // rest of the versions.

            skip_same_key = true;

            if val.is_deleted() {
                if !keep_latest_obsolete_tombstone {
                    table::next_all_version_async(iter.as_mut()).await?;
                    continue;
                }
            } else {
                let user_meta = val.user_meta();
                if user_meta.len() == USER_META_SIZE {
                    let um = UserMeta::from_slice(user_meta);
                    if cf == WRITE_CF && um.commit_ts < gc_safe_point && val.is_value_empty() {
                        if keep_latest_obsolete_tombstone {
                            sst_builder.add(
                                key,
                                &table::Value::new_tombstone(val.version),
                                None,
                            )?;
                            output_rows += 1;
                        }
                        table::next_all_version_async(iter.as_mut()).await?;
                        continue;
                    }
                    if cf == EXTRA_CF && um.start_ts < gc_safe_point {
                        table::next_all_version_async(iter.as_mut()).await?;
                        continue;
                    }
                }
            }
        }
        if let Some((bt_config, bt_builder)) = &mut blob_table_builder {
            // Unlike SSTs, blob tables rotate between the versions of a key
            // too: a key can retain any number of large versions, and a blob
            // table must stay below 4GiB.
            if bt_builder.total_blob_size() as usize > bt_config.max_blob_table_size {
                persist_blob_table(
                    bt_builder,
                    uploads,
                    fs.clone(),
                    opts.with_type(FileType::Blob),
                )
                .await?;
                bt_builder.reset(id_allocator.alloc_id().await?);
            }
            let mut need_recompress_blob = false;
            if val.is_blob_ref() {
                if blob_tables.files.is_empty() {
                    sst_builder.add(key, &val, None)?;
                    output_rows += 1;
                } else {
                    // If it is a blob link, we need to deref it and may need to decompress it as
                    // well.
                    let blob_ref = val.get_blob_ref();
                    let blob_table = blob_tables.get_by_ref(&blob_ref).unwrap_or_else(|| {
                        panic!(
                            "[{}] blob table {} not found for key {:?}",
                            shard_id, blob_ref.fid, key,
                        )
                    });
                    if blob_table.compression_tp() != bt_config.compression_type
                        || blob_table.min_blob_size() != bt_config.min_blob_size
                    {
                        need_recompress_blob = true;
                    }
                    // The blob value is either the original blob value or the compressed blob
                    // depending on whether need_recompress_blob is true.
                    blob_entry = blob_table.read_entry_async(&blob_ref).await?;
                    let blob_or_compressed_blob = blob_table.decode_entry(
                        &blob_ref,
                        &blob_entry,
                        need_recompress_blob,
                        &mut decompressed_blob_buf,
                        &mut decryption_buf,
                        ctx.encryption_key.clone(),
                    )?;
                    // The value needs to be added to the blob table, if:
                    //   1. need_recompress_blob is false, which means the val was already in the
                    //      blob table, and it is guaranteed that the blob size is larger than
                    //      min_blob_size.
                    //   2. need_recompress_blob is true, but the blob size is larger than
                    //      min_blob_size.
                    if !need_recompress_blob
                        || blob_or_compressed_blob.len() >= bt_config.min_blob_size as usize
                    {
                        let already_compressed = if need_recompress_blob {
                            None
                        } else {
                            Some(blob_ref.original_len)
                        };
                        let new_blob_ref = bt_builder.add_blob(
                            key,
                            val.version,
                            blob_or_compressed_blob,
                            already_compressed,
                        )?;
                        sst_builder.add(key, &val, Some(new_blob_ref))?;
                        output_rows += 1;
                    } else {
                        val.fill_in_blob(blob_or_compressed_blob);
                        sst_builder.add(key, &val, None)?;
                        output_rows += 1;
                    }
                }
            } else if val.value_len() >= bt_config.min_blob_size as usize {
                let blob_ref = bt_builder.add(key, &val)?;
                val.set_blob_ref();
                sst_builder.add(key, &val, Some(blob_ref))?;
                output_rows += 1;
            } else {
                sst_builder.add(key, &val, None)?;
                output_rows += 1;
            }
        } else {
            // If we are not building blob tables, we can still convert blob refs to inline
            // values when the caller provides the referenced blob tables (e.g.
            // blob enabled -> disabled).
            if val.is_blob_ref() && !blob_tables.files.is_empty() {
                let blob_ref = val.get_blob_ref();
                let blob_table = blob_tables.get_by_ref(&blob_ref).unwrap_or_else(|| {
                    panic!(
                        "[{}] blob table {} not found for key {:?}",
                        shard_id, blob_ref.fid, key,
                    )
                });
                blob_entry = blob_table.read_entry_async(&blob_ref).await?;
                let blob = blob_table.decode_entry(
                    &blob_ref,
                    &blob_entry,
                    true,
                    &mut decompressed_blob_buf,
                    &mut decryption_buf,
                    ctx.encryption_key.clone(),
                )?;
                val.fill_in_blob(blob);
            }
            sst_builder.add(key, &val, None)?;
            output_rows += 1;
        }
        table::next_all_version_async(iter.as_mut()).await?;
    }
    if !sst_builder.is_empty() {
        persist_sst(
            cur_sst_id,
            cf,
            target_lvl,
            &mut sst_builder,
            uploads,
            fs.clone(),
            opts,
            &mut output_compressed_bytes,
        )
        .await?;
    }
    if let Some((_, bt_builder)) = &mut blob_table_builder {
        if !bt_builder.is_empty() {
            persist_blob_table(
                bt_builder,
                uploads,
                fs.clone(),
                opts.with_type(FileType::Blob),
            )
            .await?;
        }
    }
    stats.output_compressed_from_sst += output_compressed_bytes;
    stats.output_rows_from_sst += output_rows;
    Ok(())
}

async fn l0_compact(
    ctx: &CompactionCtx,
    l0_compaction: &L0Compaction,
    id_allocator: &mut LocalIdAllocator,
) -> Result<pb::Compaction> {
    let mut stats = CompactionFileStats::default();
    let req = &ctx.req;
    let opts = dfs::Options::default().with_shard(req.shard_id, req.shard_ver);
    let streamed_inputs = ctx.streamed_inputs.as_ref();
    // L0 tables overlap in key range, so the merge does not read them in one
    // forward pass and a prefetch window would thrash. Read them whole.
    let l0_files =
        load_table_files(ctx, &l0_compaction.l0_tables, opts, ctx.for_restore, None).await?;
    let mut l0_tbls = files_to_l0_tables(l0_files, ctx.encryption_key.clone());
    l0_tbls.sort_by(|a, b| b.snap_version().cmp(&a.snap_version()));
    // Track input kv_size from source L0 tables.
    for l0_tbl in &l0_tbls {
        for cf in 0..NUM_CFS {
            if let Some(tbl) = l0_tbl.get_cf(cf) {
                stats.input_kv_from_sst += tbl.kv_size;
                stats.input_rows_from_sst += tbl.entries as u64;
            }
        }
    }
    let mut comp = pb::Compaction::new();
    comp.set_top_deletes(l0_compaction.l0_tables.clone());
    comp.set_level(0_u32);
    comp.set_bottom_deletes(
        l0_compaction
            .multi_cf_l1_tables
            .clone()
            .into_iter()
            .flatten()
            .collect(),
    );
    let mut all_sst_creates = vec![];
    let mut all_bt_creates = vec![];
    for cf in 0..NUM_CFS {
        let l1_ids = &l0_compaction.multi_cf_l1_tables[cf];
        let l1_files =
            load_table_files(ctx, l1_ids, opts, ctx.for_restore, streamed_inputs).await?;
        let mut l1_tbls = files_to_tables(l1_files, ctx.encryption_key.clone());
        l1_tbls.sort_by(|a, b| a.smallest().cmp(&b.smallest()));
        // Track input from L1 tables that participate in the merge.
        for t in &l1_tbls {
            stats.input_kv_from_sst += t.kv_size;
            stats.input_rows_from_sst += t.entries as u64;
        }
        let mut iters: Vec<Box<dyn table::Iterator>> = vec![];
        for l0_tbl in &l0_tbls {
            if let Some(tbl) = l0_tbl.get_cf(cf) {
                let iter = tbl.new_iterator(false, false);
                iters.push(iter);
            }
        }
        if !l1_tbls.is_empty() {
            let iter = ConcatIterator::new_with_tables(l1_tbls, false, false);
            iters.push(Box::new(iter));
        }
        let mut iter = table::new_merge_iterator(iters, false);
        let (sst_creates, bt_creates) = compact_for_cf(
            ctx,
            &mut iter,
            l0_compaction.gc_safe_point,
            opts,
            cf,
            1,
            &l0_compaction.sst_config,
            l0_compaction.bt_config,
            //&None,
            true,
            &BlobTables::default(),
            id_allocator,
            &mut stats,
        )
        .await?;
        all_sst_creates.extend(sst_creates);
        all_bt_creates.extend(bt_creates);
    }
    comp.set_table_creates(all_sst_creates.into());
    comp.set_blob_tables(all_bt_creates.into());
    let metrics_type = if l0_compaction.metrics_type.is_empty() {
        COMPACTION_TYPE_L0
    } else {
        l0_compaction.metrics_type.as_str()
    };
    stats.observe(metrics_type);
    Ok(comp)
}

async fn l1_plus_compact(
    ctx: &CompactionCtx,
    l1_plus_compaction: &L1PlusCompaction,
    id_allocator: &mut LocalIdAllocator,
) -> Result<pb::Compaction> {
    let mut stats = CompactionFileStats::default();
    let req = &ctx.req;
    let opts = dfs::Options::default().with_shard(req.shard_id, req.shard_ver);
    let streamed_inputs = ctx.streamed_inputs.as_ref();
    let upper_files = load_table_files(
        ctx,
        &l1_plus_compaction.upper_level,
        opts,
        ctx.for_restore,
        streamed_inputs,
    )
    .await?;
    let mut upper_tables = files_to_tables(upper_files, ctx.encryption_key.clone());
    upper_tables.sort_by(|a, b| a.smallest().cmp(&b.smallest()));
    let lower_files = load_table_files(
        ctx,
        &l1_plus_compaction.lower_level,
        opts,
        ctx.for_restore,
        streamed_inputs,
    )
    .await?;
    let mut lower_tables = files_to_tables(lower_files, ctx.encryption_key.clone());
    lower_tables.sort_by(|a, b| a.smallest().cmp(&b.smallest()));
    // Track input kv_size from source tables.
    stats.input_kv_from_sst = upper_tables.iter().map(|t| t.kv_size).sum::<u64>()
        + lower_tables.iter().map(|t| t.kv_size).sum::<u64>();
    stats.input_rows_from_sst = upper_tables.iter().map(|t| t.entries as u64).sum::<u64>()
        + lower_tables.iter().map(|t| t.entries as u64).sum::<u64>();
    let upper_iter = Box::new(ConcatIterator::new_with_tables(upper_tables, false, false));
    let lower_iter = Box::new(ConcatIterator::new_with_tables(lower_tables, false, false));
    let mut iter = table::new_merge_iterator(vec![upper_iter, lower_iter], false);

    let (sst_creates, bt_creates) = compact_for_cf(
        ctx,
        &mut iter,
        l1_plus_compaction.gc_safe_point,
        opts,
        l1_plus_compaction.cf as usize,
        l1_plus_compaction.level as u32 + 1,
        &l1_plus_compaction.sst_config,
        l1_plus_compaction.bt_config,
        l1_plus_compaction.keep_latest_obsolete_tombstone,
        &BlobTables::default(),
        id_allocator,
        &mut stats,
    )
    .await?;
    let mut comp = pb::Compaction::new();
    comp.set_top_deletes(l1_plus_compaction.upper_level.clone());
    comp.set_cf(l1_plus_compaction.cf as i32);
    comp.set_level(l1_plus_compaction.level as u32);
    comp.set_table_creates(sst_creates.into());
    comp.set_blob_tables(bt_creates.into());
    comp.set_bottom_deletes(l1_plus_compaction.lower_level.clone());
    let metrics_type = if l1_plus_compaction.metrics_type.is_empty() {
        COMPACTION_TYPE_L1_PLUS
    } else {
        l1_plus_compaction.metrics_type.as_str()
    };
    stats.observe(metrics_type);
    Ok(comp)
}

async fn major_compact(
    ctx: &CompactionCtx,
    major_compaction: &MajorCompaction,
    id_allocator: &mut LocalIdAllocator,
) -> Result<pb::MajorCompaction> {
    let mut stats = CompactionFileStats::default();
    let req = &ctx.req;
    let opts = dfs::Options::default().with_shard(req.shard_id, req.shard_ver);
    let streamed_inputs = ctx.streamed_inputs.as_ref();
    let mut ret = pb::MajorCompaction::new();
    // Always load existing blob tables so we can dereference blob refs during
    // compaction. When `bt_config` is None (blob disabled), `compact_for_cf`
    // will expand BlobRef into inline values, so it's safe to delete old blob
    // tables.
    ret.mut_old_blob_tables()
        .extend_from_slice(&major_compaction.blob_tables);
    let blob_tables =
        load_blob_tables(ctx, &major_compaction.blob_tables, opts, streamed_inputs).await?;
    // Whole-file for the same reason as in `l0_compact`.
    let l0_files = load_table_files(
        ctx,
        &major_compaction.l0_tables,
        opts,
        ctx.for_restore,
        None,
    )
    .await?;
    let mut l0_tbls = files_to_l0_tables(l0_files, ctx.encryption_key.clone());
    l0_tbls.sort_by(|a, b| b.snap_version().cmp(&a.snap_version()));
    // Track input kv_size from source L0 tables (sum across all CFs).
    for l0_tbl in &l0_tbls {
        for cf in 0..NUM_CFS {
            if let Some(tbl) = l0_tbl.get_cf(cf) {
                stats.input_kv_from_sst += tbl.kv_size;
                stats.input_rows_from_sst += tbl.entries as u64;
            }
        }
    }
    l0_tbls.iter().for_each(|tbl| {
        let mut tbl_delete = pb::TableDelete::new();
        tbl_delete.set_id(tbl.id());
        ret.mut_sstable_change()
            .mut_table_deletes()
            .push(tbl_delete);
    });
    for cf in 0..NUM_CFS {
        let mut iters: Vec<Box<dyn table::Iterator>> = vec![];
        for l0_tbl in &l0_tbls {
            if let Some(tbl) = l0_tbl.get_cf(cf) {
                let iter = tbl.new_iterator(false, false);
                iters.push(iter);
            }
        }
        if let Some(sstables) = major_compaction.ln_tables.get(&cf) {
            for (level, table_ids) in sstables.iter() {
                table_ids.iter().for_each(|t| {
                    let mut tbl_delete = pb::TableDelete::new();
                    tbl_delete.set_cf(cf as i32);
                    tbl_delete.set_level(*level as u32);
                    tbl_delete.set_id(*t);
                    ret.mut_sstable_change()
                        .mut_table_deletes()
                        .push(tbl_delete);
                });
                let files =
                    load_table_files(ctx, table_ids, opts, ctx.for_restore, streamed_inputs)
                        .await?;
                let mut tables = files_to_tables(files, ctx.encryption_key.clone());
                // Track input kv_size from source Ln tables.
                stats.input_kv_from_sst += tables.iter().map(|t| t.kv_size).sum::<u64>();
                stats.input_rows_from_sst += tables.iter().map(|t| t.entries as u64).sum::<u64>();
                tables.sort_by(|a, b| a.smallest().cmp(&b.smallest()));
                let level_concat_iter =
                    Box::new(ConcatIterator::new_with_tables(tables, false, false));
                iters.push(level_concat_iter);
            }
        }
        if iters.is_empty() {
            continue;
        }
        let mut iter = table::new_merge_iterator(iters, false);
        let (sst_creates, blob_table_creates) = compact_for_cf(
            ctx,
            &mut iter,
            major_compaction.gc_safe_point,
            opts,
            cf,
            CF_LEVELS[cf] as u32,
            &major_compaction.sst_config,
            major_compaction.bt_config,
            false,
            &blob_tables,
            id_allocator,
            &mut stats,
        )
        .await?;
        for sst_create in sst_creates {
            ret.mut_sstable_change()
                .mut_table_creates()
                .push(sst_create);
        }
        for blob_table_create in blob_table_creates {
            ret.mut_new_blob_tables().push(blob_table_create);
        }
    }
    stats.observe(COMPACTION_TYPE_MAJOR);
    Ok(ret)
}

async fn compact_table_for_columnar(
    ctx: &CompactionCtx,
    reader: &mut dyn ColumnarFilterReader,
    file_builder: &mut ColumnarFileBuilder,
    schema: &Schema,
    target_lvl: u32,
    cnt: &mut usize,
    tx: mpsc::Sender<dfs::Result<pb::ColumnarCreate>>,
    columnar_config: &ColumnarTableBuildOptions,
    id_allocator: &mut LocalIdAllocator,
    output_stats: &mut CompactionFileStats,
    bytes_source: CompactionBytesSource,
) -> Result<()> {
    let fs = &ctx.dfs;
    let opts = dfs::Options::default()
        .with_type(FileType::Columnar)
        .with_shard(ctx.req.shard_id, ctx.req.shard_ver);
    let mut block = Block::new(schema);
    let mut res = reader
        .read_block(&mut block, columnar_config.pack_max_row_count)
        .await?;
    let mut tbl_builder = ColumnarTableBuilder::new(
        schema.clone(),
        *columnar_config,
        ctx.encryption_key.clone(),
        file_builder.file_id,
        target_lvl,
    );
    let mut block_offset = 0;
    while res > 0 {
        block_offset = tbl_builder.append_block(&block, block_offset);
        let estimated_size = tbl_builder.get_estimated_size() + file_builder.estimated_size;
        if estimated_size > columnar_config.max_columnar_table_size {
            output_stats.output_rows_from_columnar += tbl_builder.row_count() as u64;
            file_builder.add_table(tbl_builder);
            *cnt += 1;
            persist_columnar_file(
                target_lvl,
                file_builder,
                tx.clone(),
                fs.clone(),
                opts,
                output_stats,
                bytes_source,
            );
            file_builder.reset(id_allocator.alloc_id().await?);
            tbl_builder = ColumnarTableBuilder::new(
                schema.clone(),
                *columnar_config,
                ctx.encryption_key.clone(),
                file_builder.file_id,
                target_lvl,
            );
        }
        if block_offset < block.length() {
            res = block.length() - block_offset;
        } else {
            block.reset();
            block_offset = 0;
            res = reader
                .read_block(&mut block, columnar_config.pack_max_row_count)
                .await?;
        }
    }
    if !tbl_builder.is_empty() {
        output_stats.output_rows_from_columnar += tbl_builder.row_count() as u64;
        file_builder.add_table(tbl_builder);
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
enum TableHandleRange {
    Common { start: Vec<u8>, end: Vec<u8> },
    Int { start: i64, end: Option<i64> },
}

/// Returns the handle range owned by this shard for one table, if the table
/// overlaps the shard at all. SSTs can be shared by adjacent shards after a
/// split, so row-to-columnar conversion must not scan the whole table in them.
fn shard_table_handle_range(
    table_id: i64,
    outer_start: &[u8],
    outer_end: &[u8],
    is_common_handle: bool,
) -> Option<TableHandleRange> {
    let bound_start = if let Some(keyspace_prefix) = ApiV2::get_keyspace_prefix(outer_start) {
        &outer_start[keyspace_prefix.len()..]
    } else {
        outer_start
    };
    let bound_end = if let Some(keyspace_prefix) = ApiV2::get_keyspace_prefix(outer_end) {
        if outer_end.len() == keyspace_prefix.len() {
            GLOBAL_SHARD_END_KEY
        } else {
            &outer_end[keyspace_prefix.len()..]
        }
    } else {
        outer_end
    };
    let row_key_prefix = encode_row_key_prefix(table_id);
    let mut row_key_prefix_next = row_key_prefix.clone();
    convert_to_prefix_next(&mut row_key_prefix_next);
    if bound_start >= row_key_prefix_next.as_slice() || bound_end <= row_key_prefix.as_slice() {
        return None;
    }

    if is_common_handle {
        let start = if bound_start > row_key_prefix.as_slice() {
            decode_common_handle(bound_start).unwrap().to_vec()
        } else {
            vec![]
        };
        let end = if bound_end < row_key_prefix_next.as_slice() {
            decode_common_handle(bound_end).unwrap().to_vec()
        } else {
            GLOBAL_COMMON_HANDLE_END.to_vec()
        };
        Some(TableHandleRange::Common { start, end })
    } else {
        let (start, end) = decode_int_handle_range(
            bound_start.max(row_key_prefix.as_slice()),
            bound_end.min(row_key_prefix_next.as_slice()),
        );
        if end.is_some_and(|end| start >= end) {
            return None;
        }
        Some(TableHandleRange::Int { start, end })
    }
}

async fn set_columnar_reader_handle_range(
    reader: &mut dyn ColumnarFilterReader,
    req: &CompactionRequest,
    table_id: i64,
) -> Result<bool> {
    let Some(handle_range) = shard_table_handle_range(
        table_id,
        &req.outer_start,
        &req.outer_end,
        reader.get_schema().is_common_handle(),
    ) else {
        return Ok(false);
    };
    match handle_range {
        TableHandleRange::Common { start, end } => reader.set_handle_range(&start, &end).await?,
        TableHandleRange::Int { start, end } => reader.set_int_handle_range(start, end).await?,
    }
    Ok(true)
}

async fn transform_for_columnar(
    ctx: &CompactionCtx,
    tbls: &Vec<SsTable>,
    blob_tbls: Option<Arc<BlobTables>>,
    table_ids: Vec<i64>,
    schema_file: &SchemaFile,
    target_lvl: u32,
    snap_version: Option<SnapVersion>,
    columnar_config: &ColumnarTableBuildOptions,
    id_allocator: &mut LocalIdAllocator,
    stats: &mut CompactionFileStats,
) -> Result<Vec<ColumnarCreate>> {
    let fs = &ctx.dfs;
    let opts = dfs::Options::default()
        .with_shard(ctx.req.shard_id, ctx.req.shard_ver)
        .with_type(FileType::Columnar);
    let (tx, mut rx) = mpsc::channel(ctx.req.file_ids.len());
    let mut file_builder = ColumnarFileBuilder::new(
        id_allocator.alloc_id().await?,
        snap_version,
        ctx.encryption_key.clone(),
    );
    let mut cnt = 0;
    // Please ensure table_ids is sorted.
    for &table_id in &table_ids {
        let schema = schema_file.get_table(table_id).unwrap();
        // Virtual generated columns are not persisted in row data; building them into
        // columnar files would store all-NULL packs and waste space.
        let schema: Schema = schema
            .retain_columns(|col| !is_virtual_generated_column(col))
            .into();
        let mut iters: Vec<Box<dyn Iterator>> = Vec::with_capacity(tbls.len());
        for tbl in tbls {
            iters.push(tbl.new_iterator(false, false));
        }
        let mut compact_reader = RowToColumnarReader::new(
            schema.clone(),
            iters,
            blob_tbls.clone(),
            true,
            ctx.encryption_key.clone(),
            schema_file.get_version(),
            ctx.req.gc_safe_point,
            target_lvl,
        )?;
        if !set_columnar_reader_handle_range(&mut compact_reader, &ctx.req, table_id).await? {
            continue;
        }
        compact_table_for_columnar(
            ctx,
            &mut compact_reader,
            &mut file_builder,
            &schema,
            target_lvl,
            &mut cnt,
            tx.clone(),
            columnar_config,
            id_allocator,
            stats,
            CompactionBytesSource::Sst,
        )
        .await?;
        stats.converted_kv_bytes += compact_reader.converted_kv_bytes();
    }
    if file_builder.num_tables() > 0 {
        cnt += 1;
        persist_columnar_file(
            target_lvl,
            &mut file_builder,
            tx,
            fs.clone(),
            opts,
            stats,
            CompactionBytesSource::Sst,
        );
    }
    let mut errors = vec![];
    let mut columnar_creates = Vec::with_capacity(cnt);
    for _ in 0..cnt {
        match rx.recv().await.unwrap() {
            Err(err) => errors.push(err),
            Ok(tbl_create) => {
                columnar_creates.push(tbl_create);
            }
        }
    }
    if !errors.is_empty() {
        return Err(errors.pop().unwrap().into());
    }

    Ok(columnar_creates)
}

// NOTE: For tables that need to add columnar, the table should not exist in the
// shard columnar files, so the old_columnar_tables should be empty.
async fn columnar_major_compact_for_add_tables(
    ctx: &CompactionCtx,
    major_compaction: &ColumnarMajorCompaction,
    id_allocator: &mut LocalIdAllocator,
    schema_file: SchemaFile,
    stats: &mut CompactionFileStats,
) -> Result<pb::TableChange> {
    let mut table_changes = pb::TableChange::new();
    let opts = dfs::Options::default().with_shard(ctx.req.shard_id, ctx.req.shard_ver);
    let blob_tbls = load_blob_tables(ctx, &major_compaction.blob_tables, opts, None).await?;
    let opts = opts.with_type(FileType::Sst);
    let l0_files = load_table_files(
        ctx,
        &major_compaction.l0_tables,
        opts,
        ctx.for_restore,
        None,
    )
    .await?;
    let mut l0_tbls = files_to_l0_tables(l0_files, ctx.encryption_key.clone());
    l0_tbls.sort_by(|a, b| b.snap_version().cmp(&a.snap_version()));
    let mut tbls = vec![];
    for l0_tbl in &l0_tbls {
        if let Some(tbl) = l0_tbl.get_cf(WRITE_CF) {
            tbls.push(tbl.clone());
        }
    }
    for (_, table_ids) in major_compaction.ln_tables.iter() {
        let files = load_table_files(ctx, table_ids, opts, ctx.for_restore, None).await?;
        let mut tables = files_to_tables(files, ctx.encryption_key.clone());
        tables.sort_by(|a, b| a.smallest().cmp(&b.smallest()));
        tables.iter().for_each(|tbl| {
            tbls.push(tbl.clone());
        });
    }
    if tbls.is_empty() {
        return Ok(table_changes);
    }
    stats.input_kv_from_sst = tbls.iter().map(|t| t.kv_size).sum();
    stats.input_rows_from_sst = tbls.iter().map(|t| t.entries as u64).sum();
    let snap_version = if major_compaction.target_level == 2 {
        None
    } else {
        // Level 1 columnar file need sort by snap_version. Use the shard's
        // l2_snap_version as the new columnar file snap_version.
        Some(major_compaction.snap_version)
    };
    // TODO: remove the sort here after tikv-server upgraded.
    let mut table_ids = major_compaction.table_ids.0.clone();
    table_ids.sort();
    let columnar_creates = transform_for_columnar(
        ctx,
        &tbls,
        Some(Arc::new(blob_tbls)),
        table_ids,
        &schema_file,
        major_compaction.target_level,
        snap_version,
        &major_compaction.columnar_config,
        id_allocator,
        stats,
    )
    .await?;
    for columnar_create in columnar_creates {
        table_changes.mut_columnar_creates().push(columnar_create);
    }
    Ok(table_changes)
}

async fn columnar_major_compact_for_clear_tables(
    ctx: &CompactionCtx,
    major_compaction: &ColumnarMajorCompaction,
    id_allocator: &mut LocalIdAllocator,
    schema_file: SchemaFile,
    stats: &mut CompactionFileStats,
) -> Result<pb::TableChange> {
    let mut table_changes = pb::TableChange::new();
    let opts = dfs::Options::default()
        .with_shard(ctx.req.shard_id, ctx.req.shard_ver)
        .with_type(FileType::Columnar);
    let file_ids = major_compaction
        .old_columnar_tables
        .iter()
        .map(|(_, id)| *id)
        .collect::<Vec<_>>();
    let columnar_files = load_table_files(ctx, &file_ids, opts, ctx.for_restore, None).await?;
    let mut columnar_files = columnar_files
        .into_iter()
        .map(|f| (f.id(), f))
        .collect::<HashMap<_, _>>();
    let mut creates = vec![];
    let mut deletes = vec![];
    let (tx, mut rx) = mpsc::channel(major_compaction.old_columnar_tables.len());
    let schema_file = &schema_file;
    let mut cnt = 0;
    // Inplace compact the columnar tables.
    for &(level, file_id) in major_compaction.old_columnar_tables.iter() {
        let mut tbl_delete = pb::ColumnarDelete::new();
        tbl_delete.set_level(level as u32);
        tbl_delete.set_id(file_id);
        deletes.push(tbl_delete);

        let file = columnar_files.remove(&file_id).unwrap();
        let columnar_table = ColumnarFile::open(file, None, ctx.columnar_meta_cache.clone())?;
        stats.input_kv_from_columnar += columnar_table.get_estimated_kv_size() as u64;
        stats.input_rows_from_columnar += columnar_table.estimated_rows()? as u64;
        let mut overlap_tables = schema_file
            .overlap_columnar_tables(columnar_table.get_smallest(), columnar_table.get_biggest());
        if overlap_tables.is_empty() {
            continue;
        }
        overlap_tables.sort();
        let mut file_builder = ColumnarFileBuilder::new(
            id_allocator.alloc_id().await?,
            columnar_table.get_snap_version(),
            ctx.encryption_key.clone(),
        );
        // The table_ids_to_clear not exist in overlap_tables, so after the compaction,
        // the table_ids_to_clear will be deleted.
        for table_id in overlap_tables {
            let schema = schema_file.get_table(table_id).unwrap();
            if !columnar_table.has_table(table_id) {
                continue;
            }
            let reader = ColumnarTableReader::new(
                &columnar_table,
                schema.clone(),
                None,
                ctx.encryption_key.clone(),
            )?;
            let mut compact_reader = ColumnarCompactReader::new(
                Box::new(reader),
                level as u32,
                schema,
                ctx.req.gc_safe_point,
            );
            compact_reader.set_unbounded_handle_range().await?;
            compact_table_for_columnar(
                ctx,
                &mut compact_reader,
                &mut file_builder,
                schema,
                level as u32,
                &mut cnt,
                tx.clone(),
                &major_compaction.columnar_config,
                id_allocator,
                stats,
                CompactionBytesSource::Columnar,
            )
            .await?;
        }
        if file_builder.num_tables() > 0 {
            cnt += 1;
            persist_columnar_file(
                level as u32,
                &mut file_builder,
                tx.clone(),
                ctx.dfs.clone(),
                opts,
                stats,
                CompactionBytesSource::Columnar,
            );
        }
    }
    let mut errors = vec![];
    for _ in 0..cnt {
        match rx.recv().await.unwrap() {
            Err(err) => errors.push(err),
            Ok(create) => {
                creates.push(create);
            }
        }
    }
    if !errors.is_empty() {
        return Err(errors.pop().unwrap().into());
    }
    table_changes.set_columnar_creates(creates.into());
    table_changes.set_columnar_deletes(deletes.into());

    Ok(table_changes)
}

async fn columnar_major_compact(
    ctx: &CompactionCtx,
    major_compaction: &ColumnarMajorCompaction,
    id_allocator: &mut LocalIdAllocator,
) -> Result<pb::ColumnarCompaction> {
    let mut stats = CompactionFileStats::default();
    let mut ret = pb::ColumnarCompaction::new();
    ret.set_snap_version(major_compaction.snap_version.into_inner());
    ret.set_target_level(major_compaction.target_level);
    // Clear all columnar tables.
    if major_compaction.snap_version.is_zero() {
        let columnar_changes = ret.mut_columnar_change();
        for &(level, file_id) in major_compaction.old_columnar_tables.iter() {
            let mut tbl_delete = pb::ColumnarDelete::new();
            tbl_delete.set_level(level as u32);
            tbl_delete.set_id(file_id);
            columnar_changes.mut_columnar_deletes().push(tbl_delete);
        }
        return Ok(ret);
    }
    // Set row l0s for filter the new flushed l0 tables during apply major
    // compaction
    ret.set_row_l0s(major_compaction.l0_tables.clone());
    let req = &ctx.req;
    let tag = req.get_tag();
    let schema_file_data = load_table_files(
        ctx,
        &[major_compaction.schema_file_id],
        dfs::Options::default().with_type(FileType::Schema),
        false,
        None,
    )
    .await?
    .pop()
    .unwrap();
    let schema_file = SchemaFile::open(schema_file_data)?;
    let (table_ids_to_add, table_ids_to_clear) = &major_compaction.table_ids;
    ret.set_columnar_table_ids(table_ids_to_add.clone());
    ret.set_columnar_table_ids_to_clear(table_ids_to_clear.clone());
    // TiDB table ids that need to add or clear columnar. For table ids needed to
    // add columnar, we filter out the sst tables overlapped with the table range
    // and create new columnar tables. For table ids needed to clear columnar, we
    // delete the existing columnar tables through columnar inplace compaction.
    let mut add_table_changes = if !table_ids_to_add.is_empty() {
        columnar_major_compact_for_add_tables(
            ctx,
            major_compaction,
            id_allocator,
            schema_file.clone(),
            &mut stats,
        )
        .await?
    } else {
        pb::TableChange::new()
    };
    let mut clear_table_changes =
        if !table_ids_to_clear.is_empty() && !major_compaction.old_columnar_tables.is_empty() {
            columnar_major_compact_for_clear_tables(
                ctx,
                major_compaction,
                id_allocator,
                schema_file,
                &mut stats,
            )
            .await?
        } else {
            pb::TableChange::new()
        };

    ret.converted_kv_bytes = stats.converted_kv_bytes;
    let columnar_changes = ret.mut_columnar_change();
    columnar_changes.set_columnar_creates(add_table_changes.take_columnar_creates());
    clear_table_changes
        .take_columnar_creates()
        .into_iter()
        .for_each(|c| columnar_changes.mut_columnar_creates().push(c));
    columnar_changes.set_columnar_deletes(clear_table_changes.take_columnar_deletes());
    info!(
        "{} columnar_major_compaction, tbl_changes: {:?}",
        tag, columnar_changes
    );
    stats.observe(if major_compaction.metrics_type.is_empty() {
        COMPACTION_TYPE_COLUMNAR_MAJOR
    } else {
        major_compaction.metrics_type.as_str()
    });
    Ok(ret)
}

async fn columnar_compact(
    ctx: &CompactionCtx,
    columnar_compaction: &ColumnarCompaction,
    id_allocator: &mut LocalIdAllocator,
) -> Result<pb::ColumnarCompaction> {
    let mut stats = CompactionFileStats::default();
    let result = async {
        if !columnar_compaction.source_row_files.is_empty() {
            convert_row_file_to_columnar_file(ctx, columnar_compaction, id_allocator, &mut stats)
                .await
        } else {
            compact_columnar_files(ctx, columnar_compaction, id_allocator, &mut stats).await
        }
    }
    .await;
    match result {
        Ok(ret) => {
            let metrics_type = if columnar_compaction.metrics_type.is_empty() {
                COMPACTION_TYPE_COLUMNAR
            } else {
                columnar_compaction.metrics_type.as_str()
            };
            stats.observe(metrics_type);
            Ok(ret)
        }
        Err(e) => Err(e),
    }
}

async fn convert_row_file_to_columnar_file(
    ctx: &CompactionCtx,
    columnar_compaction: &ColumnarCompaction,
    id_allocator: &mut LocalIdAllocator,
    stats: &mut CompactionFileStats,
) -> Result<pb::ColumnarCompaction> {
    let mut ret = pb::ColumnarCompaction::new();
    ret.set_snap_version(columnar_compaction.snap_version.into_inner());
    ret.set_target_level(columnar_compaction.level);
    let row_l0s: Vec<u64> = columnar_compaction
        .source_row_files
        .iter()
        .filter(|(lvl, _)| *lvl == 0)
        .map(|(_, id)| *id)
        .collect();
    ret.set_row_l0s(row_l0s);

    let opts = dfs::Options::default()
        .with_type(FileType::Schema)
        .with_shard(ctx.req.shard_id, ctx.req.shard_ver);
    let schema_file_id = columnar_compaction.schema_file_id;
    let schema_file_data = {
        let dfs = ctx.dfs.clone();
        ctx.dfs
            .get_runtime()
            .spawn(async move { dfs.read_file(schema_file_id, opts).await })
            .await
            .map_err(|e| -> Error { box_err!("read schema file: {:?}", e) })??
    };
    let schema_file = SchemaFile::open(Arc::new(InMemFile::new(schema_file_id, schema_file_data)))?;
    let l0_ids: Vec<u64> = columnar_compaction
        .source_row_files
        .iter()
        .map(|(_, id)| *id)
        .collect();
    let opts = dfs::Options::default().with_shard(ctx.req.shard_id, ctx.req.shard_ver);
    let l0_files = load_table_files(ctx, &l0_ids, opts, ctx.for_restore, None).await?;
    let l0_tbls = files_to_l0_tables(l0_files, ctx.encryption_key.clone());
    for l0_tbl in &l0_tbls {
        if let Some(tbl) = l0_tbl.get_cf(WRITE_CF) {
            stats.input_kv_from_sst += tbl.kv_size;
            stats.input_rows_from_sst += tbl.entries as u64;
        }
    }
    if columnar_compaction.columnar_table_ids.is_empty() {
        return Ok(ret);
    }
    let mut file_builder = ColumnarFileBuilder::new(
        id_allocator.alloc_id().await?,
        Some(columnar_compaction.snap_version),
        ctx.encryption_key.clone(),
    );
    let mut cnt = 0;
    let (tx, mut rx) = mpsc::channel(ctx.req.file_ids.len());
    // TODO: remove the sort here after tikv-server upgraded.
    let mut columnar_table_ids = columnar_compaction.columnar_table_ids.to_vec();
    columnar_table_ids.sort();
    for table_id in columnar_table_ids {
        let schema = schema_file.get_table(table_id).unwrap();
        // Virtual generated columns are not persisted in row data; building them into
        // columnar files would store all-NULL packs and waste space.
        let schema: Schema = schema
            .retain_columns(|col| !is_virtual_generated_column(col))
            .into();
        let mut iters: Vec<Box<dyn crate::table::Iterator>> = vec![];
        for l0_tbl in &l0_tbls {
            if let Some(tbl) = l0_tbl.get_cf(WRITE_CF) {
                iters.push(tbl.new_iterator(false, false));
            }
        }
        if iters.is_empty() {
            continue;
        }
        let mut compact_reader = RowToColumnarReader::new(
            schema.clone(),
            iters,
            None,
            true,
            ctx.encryption_key.clone(),
            schema_file.get_version(),
            ctx.req.gc_safe_point,
            0,
        )?;
        if !set_columnar_reader_handle_range(&mut compact_reader, &ctx.req, table_id).await? {
            continue;
        }
        compact_table_for_columnar(
            ctx,
            &mut compact_reader,
            &mut file_builder,
            &schema,
            0,
            &mut cnt,
            tx.clone(),
            &columnar_compaction.columnar_config,
            id_allocator,
            stats,
            CompactionBytesSource::Sst,
        )
        .await?;
        stats.converted_kv_bytes += compact_reader.converted_kv_bytes();
    }
    if file_builder.num_tables() > 0 {
        cnt += 1;
        persist_columnar_file(
            0,
            &mut file_builder,
            tx,
            ctx.dfs.clone(),
            opts,
            stats,
            CompactionBytesSource::Sst,
        );
    }
    let change = ret.mut_columnar_change();
    let mut errors = vec![];
    for _ in 0..cnt {
        match rx.recv().await.unwrap() {
            Err(err) => errors.push(err),
            Ok(col_create) => {
                change.mut_columnar_creates().push(col_create);
            }
        }
    }
    if !errors.is_empty() {
        return Err(errors.pop().unwrap().into());
    }
    ret.converted_kv_bytes = stats.converted_kv_bytes;
    Ok(ret)
}

async fn compact_columnar_files(
    ctx: &CompactionCtx,
    columnar_compaction: &ColumnarCompaction,
    id_allocator: &mut LocalIdAllocator,
    stats: &mut CompactionFileStats,
) -> Result<pb::ColumnarCompaction> {
    match columnar_compaction.level {
        0 => compact_columnar_l0_files(ctx, columnar_compaction, id_allocator, stats).await,
        1 => compact_columnar_l1_files(ctx, columnar_compaction, id_allocator, stats).await,
        2 => compact_all_columnar_files(ctx, columnar_compaction, id_allocator, stats).await,
        _ => unreachable!(),
    }
}

async fn compact_columnar_l0_files(
    ctx: &CompactionCtx,
    columnar_compaction: &ColumnarCompaction,
    id_allocator: &mut LocalIdAllocator,
    stats: &mut CompactionFileStats,
) -> Result<pb::ColumnarCompaction> {
    let mut ret = pb::ColumnarCompaction::default();
    ret.set_snap_version(columnar_compaction.snap_version.into_inner());
    ret.set_target_level(1);
    let tag = ctx.req.get_tag();
    let schema_file_data = load_table_files(
        ctx,
        &[columnar_compaction.schema_file_id],
        dfs::Options::default().with_type(FileType::Schema),
        false,
        None,
    )
    .await?
    .pop()
    .unwrap();
    let schema_file = SchemaFile::open(schema_file_data)?;
    let opts = dfs::Options::default()
        .with_type(FileType::Columnar)
        .with_shard(ctx.req.shard_id, ctx.req.shard_ver);

    let col_file_ids: Vec<u64> = columnar_compaction
        .source_columnar_files
        .iter()
        .map(|f| {
            assert_eq!(f.0, 0);
            f.1
        })
        .collect();
    {
        let tbl_changes = ret.mut_columnar_change();
        for id in &col_file_ids {
            let mut col_delete = pb::ColumnarDelete::default();
            col_delete.set_id(*id);
            col_delete.set_level(0);
            tbl_changes.mut_columnar_deletes().push(col_delete);
        }
    }
    let col_files = load_table_files(ctx, &col_file_ids, opts, false, None).await?;
    let col_tbls = files_to_columnar_tables(col_files, ctx.columnar_meta_cache.clone())?;
    for col_tbl in &col_tbls {
        stats.input_kv_from_columnar += col_tbl.get_estimated_kv_size() as u64;
        stats.input_rows_from_columnar += col_tbl.estimated_rows()? as u64;
    }
    let snap_version = col_tbls
        .iter()
        .map(|f| f.get_snap_version().unwrap())
        .max()
        .unwrap();

    let columnar_table_ids = columnar_compaction.columnar_table_ids.as_slice();
    if columnar_table_ids.is_empty() {
        return Ok(ret);
    }
    let mut file_builder = ColumnarFileBuilder::new(
        id_allocator.alloc_id().await?,
        Some(snap_version),
        ctx.encryption_key.clone(),
    );
    let (tx, mut rx) = mpsc::channel(ctx.req.file_ids.len());
    let mut cnt = 0;
    // TODO: remove the sort here after tikv-server upgraded.
    let mut columnar_table_ids = columnar_table_ids.to_vec();
    columnar_table_ids.sort();
    for table_id in columnar_table_ids {
        let schema = schema_file.get_table(table_id).unwrap();
        let mut readers: Vec<Box<dyn ColumnarReader>> = vec![];
        for columnar_file in &col_tbls {
            if !columnar_file.has_table(table_id) {
                continue;
            }
            let reader = ColumnarTableReader::new(
                columnar_file,
                schema.clone(),
                None,
                ctx.encryption_key.clone(),
            )?;
            readers.push(Box::new(reader));
        }
        if readers.is_empty() {
            continue;
        }
        let merge_reader = ColumnarMergeReader::new(schema.clone(), readers);
        let mut compact_reader =
            ColumnarCompactReader::new(Box::new(merge_reader), 1, schema, ctx.req.gc_safe_point);
        compact_reader.set_unbounded_handle_range().await?;
        compact_table_for_columnar(
            ctx,
            &mut compact_reader,
            &mut file_builder,
            schema,
            1,
            &mut cnt,
            tx.clone(),
            &columnar_compaction.columnar_config,
            id_allocator,
            stats,
            CompactionBytesSource::Columnar,
        )
        .await?;
    }
    if file_builder.num_tables() > 0 {
        cnt += 1;
        persist_columnar_file(
            1,
            &mut file_builder,
            tx,
            ctx.dfs.clone(),
            opts,
            stats,
            CompactionBytesSource::Columnar,
        );
    }
    let tbl_changes = ret.mut_columnar_change();
    let mut errors = vec![];
    for _ in 0..cnt {
        match rx.recv().await.unwrap() {
            Err(err) => errors.push(err),
            Ok(col_create) => {
                tbl_changes.mut_columnar_creates().push(col_create);
            }
        }
    }
    if !errors.is_empty() {
        return Err(errors.pop().unwrap().into());
    }
    info!(
        "{} compact_columnar_l0_files done, tbl_changes: {:?}",
        tag, tbl_changes
    );
    Ok(ret)
}

async fn compact_columnar_l1_files(
    ctx: &CompactionCtx,
    columnar_compaction: &ColumnarCompaction,
    id_allocator: &mut LocalIdAllocator,
    stats: &mut CompactionFileStats,
) -> Result<pb::ColumnarCompaction> {
    let mut ret = pb::ColumnarCompaction::default();
    ret.set_snap_version(columnar_compaction.snap_version.into_inner());
    ret.set_target_level(2);
    let tag = ctx.req.get_tag();
    let schema_file_data = load_table_files(
        ctx,
        &[columnar_compaction.schema_file_id],
        dfs::Options::default().with_type(FileType::Schema),
        false,
        None,
    )
    .await?
    .pop()
    .unwrap();
    let schema_file = SchemaFile::open(schema_file_data)?;
    let opts = dfs::Options::default()
        .with_type(FileType::Columnar)
        .with_shard(ctx.req.shard_id, ctx.req.shard_ver);
    let tbl_changes = ret.mut_columnar_change();
    let (l1_col_file_ids, l2_col_file_ids): (Vec<u64>, Vec<u64>) = columnar_compaction
        .source_columnar_files
        .iter()
        .partition_map(|f| {
            if f.0 == 1 {
                Either::Left(f.1)
            } else if f.0 == 2 {
                Either::Right(f.1)
            } else {
                panic!("invalid file level {}", f.0);
            }
        });
    let l1_tbl_files = load_table_files(ctx, &l1_col_file_ids, opts, false, None).await?;
    if l1_tbl_files.is_empty() {
        return Ok(ret);
    }
    let l1_tbls = files_to_columnar_tables(l1_tbl_files, ctx.columnar_meta_cache.clone())?;
    let mut smallest = l1_tbls.iter().map(|f| f.get_smallest()).min().unwrap();
    let mut biggest = l1_tbls.iter().map(|f| f.get_biggest()).max().unwrap();
    for tbl in &l1_tbls {
        let mut col_delete = pb::ColumnarDelete::default();
        col_delete.set_id(tbl.get_file().id());
        col_delete.set_level(1);
        tbl_changes.mut_columnar_deletes().push(col_delete);
    }

    let l2_tbl_files = load_table_files(ctx, &l2_col_file_ids, opts, false, None).await?;
    let mut l2_tbls = files_to_columnar_tables(l2_tbl_files, ctx.columnar_meta_cache.clone())?;
    l2_tbls.sort_by(|a, b| a.get_smallest().cmp(&b.get_smallest()));
    for col_tbl in l1_tbls.iter().chain(l2_tbls.iter()) {
        stats.input_kv_from_columnar += col_tbl.get_estimated_kv_size() as u64;
        stats.input_rows_from_columnar += col_tbl.estimated_rows()? as u64;
    }
    for tbl in &l2_tbls {
        smallest = smallest.min(tbl.get_smallest());
        biggest = biggest.max(tbl.get_biggest());
        let mut col_delete = pb::ColumnarDelete::default();
        col_delete.set_id(tbl.get_file().id());
        col_delete.set_level(2);
        tbl_changes.mut_columnar_deletes().push(col_delete);
    }

    let mut overlap_tables = schema_file.overlap_columnar_tables(smallest, biggest);
    overlap_tables.sort();
    // TODO: use columnar_table_ids in compaction directly after tikv-worker
    // upgraded.
    let columnar_table_ids = if !columnar_compaction.columnar_table_ids.is_empty() {
        columnar_compaction.columnar_table_ids.as_slice()
    } else {
        overlap_tables.as_slice()
    };
    if columnar_table_ids.is_empty() {
        return Ok(ret);
    }

    let mut file_builder = ColumnarFileBuilder::new(
        id_allocator.alloc_id().await?,
        None,
        ctx.encryption_key.clone(),
    );
    let (tx, mut rx) = mpsc::channel(ctx.req.file_ids.len());
    let mut cnt = 0;
    // TODO: remove the sort here after tikv-server upgraded.
    let mut columnar_table_ids = columnar_table_ids.to_vec();
    columnar_table_ids.sort();
    for table_id in columnar_table_ids {
        let schema = schema_file.get_table(table_id).unwrap();
        let mut readers: Vec<Box<dyn ColumnarReader>> = vec![];
        for columnar_file in &l1_tbls {
            if !columnar_file.has_table(table_id) {
                continue;
            }
            let reader = ColumnarTableReader::new(
                columnar_file,
                schema.clone(),
                None,
                ctx.encryption_key.clone(),
            )?;
            readers.push(Box::new(reader));
        }
        let concat_reader =
            ColumnarConcatReader::new(&l2_tbls, schema.clone(), None, ctx.encryption_key.clone());
        readers.push(Box::new(concat_reader));
        let merge_reader = ColumnarMergeReader::new(schema.clone(), readers);
        let mut compact_reader =
            ColumnarCompactReader::new(Box::new(merge_reader), 2, schema, ctx.req.gc_safe_point);
        compact_reader.set_unbounded_handle_range().await?;
        compact_table_for_columnar(
            ctx,
            &mut compact_reader,
            &mut file_builder,
            schema,
            2,
            &mut cnt,
            tx.clone(),
            &columnar_compaction.columnar_config,
            id_allocator,
            stats,
            CompactionBytesSource::Columnar,
        )
        .await?;
    }
    if file_builder.num_tables() > 0 {
        cnt += 1;
        persist_columnar_file(
            2,
            &mut file_builder,
            tx,
            ctx.dfs.clone(),
            opts,
            stats,
            CompactionBytesSource::Columnar,
        );
    }
    let tbl_changes = ret.mut_columnar_change();
    let mut errors = vec![];
    for _ in 0..cnt {
        match rx.recv().await.unwrap() {
            Err(err) => errors.push(err),
            Ok(col_create) => {
                tbl_changes.mut_columnar_creates().push(col_create);
            }
        }
    }
    if !errors.is_empty() {
        return Err(errors.pop().unwrap().into());
    }
    info!(
        "{} compact_columnar_l1_files done, tbl_changes: {:?}",
        tag, tbl_changes
    );

    Ok(ret)
}

async fn compact_all_columnar_files(
    ctx: &CompactionCtx,
    columnar_compaction: &ColumnarCompaction,
    id_allocator: &mut LocalIdAllocator,
    stats: &mut CompactionFileStats,
) -> Result<pb::ColumnarCompaction> {
    let mut ret = pb::ColumnarCompaction::default();
    ret.set_snap_version(columnar_compaction.snap_version.into_inner());
    ret.set_target_level(2);
    ret.set_is_manual_major_compaction(true);
    let tag = ctx.req.get_tag();
    let schema_file_data = load_table_files(
        ctx,
        &[columnar_compaction.schema_file_id],
        dfs::Options::default().with_type(FileType::Schema),
        false,
        None,
    )
    .await?
    .pop()
    .unwrap();
    let schema_file = SchemaFile::open(schema_file_data)?;
    let opts = dfs::Options::default()
        .with_type(FileType::Columnar)
        .with_shard(ctx.req.shard_id, ctx.req.shard_ver);
    let tbl_changes = ret.mut_columnar_change();
    let mut col_file_ids: HashMap<u32, Vec<u64>> = HashMap::new();
    for (level, file_id) in &columnar_compaction.source_columnar_files {
        col_file_ids.entry(*level).or_default().push(*file_id);
    }
    if columnar_compaction.columnar_table_ids.is_empty() {
        return Ok(ret);
    }

    let mut file_builder = ColumnarFileBuilder::new(
        id_allocator.alloc_id().await?,
        None,
        ctx.encryption_key.clone(),
    );
    let (tx, mut rx) = mpsc::channel(ctx.req.file_ids.len());
    let mut cnt = 0;
    let mut all_col_tbls = HashMap::new();
    for (&level, tbl_ids) in &col_file_ids {
        let tbl_files = load_table_files(ctx, tbl_ids, opts, false, None).await?;
        let mut tbls = files_to_columnar_tables(tbl_files, ctx.columnar_meta_cache.clone())?;
        if level == 2 {
            tbls.sort_by(|a, b| a.get_smallest().cmp(&b.get_smallest()));
        }
        for tbl in &tbls {
            let mut col_delete = pb::ColumnarDelete::default();
            col_delete.set_id(tbl.get_file().id());
            col_delete.set_level(level);
            tbl_changes.mut_columnar_deletes().push(col_delete);
        }
        all_col_tbls.insert(level, tbls);
    }
    for tbls in all_col_tbls.values() {
        for col_tbl in tbls {
            stats.input_kv_from_columnar += col_tbl.get_estimated_kv_size() as u64;
            stats.input_rows_from_columnar += col_tbl.estimated_rows()? as u64;
        }
    }
    // TODO: remove the sort here after tikv-server upgraded.
    let mut columnar_table_ids = columnar_compaction.columnar_table_ids.to_vec();
    columnar_table_ids.sort();
    for &table_id in &columnar_table_ids {
        let Some(schema) = schema_file.get_table(table_id) else {
            continue;
        };
        let mut readers: Vec<Box<dyn ColumnarReader>> = vec![];
        for (&level, tbls) in &all_col_tbls {
            if level < 2 {
                for tbl in tbls {
                    if tbl.has_table(table_id) {
                        let reader = ColumnarTableReader::new(
                            tbl,
                            schema.clone(),
                            None,
                            ctx.encryption_key.clone(),
                        )?;
                        readers.push(Box::new(reader));
                    }
                }
            } else {
                let reader = ColumnarConcatReader::new(
                    tbls,
                    schema.clone(),
                    None,
                    ctx.encryption_key.clone(),
                );
                readers.push(Box::new(reader));
            }
        }
        let merge_reader = ColumnarMergeReader::new(schema.clone(), readers);
        let mut compact_reader =
            ColumnarCompactReader::new(Box::new(merge_reader), 2, schema, ctx.req.gc_safe_point);
        compact_reader.set_unbounded_handle_range().await?;
        compact_table_for_columnar(
            ctx,
            &mut compact_reader,
            &mut file_builder,
            schema,
            2,
            &mut cnt,
            tx.clone(),
            &columnar_compaction.columnar_config,
            id_allocator,
            stats,
            CompactionBytesSource::Columnar,
        )
        .await?;
    }
    if file_builder.num_tables() > 0 {
        cnt += 1;
        persist_columnar_file(
            2,
            &mut file_builder,
            tx,
            ctx.dfs.clone(),
            opts,
            stats,
            CompactionBytesSource::Columnar,
        );
    }

    let tbl_changes = ret.mut_columnar_change();
    let mut errors = vec![];
    for _ in 0..cnt {
        match rx.recv().await.unwrap() {
            Err(err) => errors.push(err),
            Ok(col_create) => {
                tbl_changes.mut_columnar_creates().push(col_create);
            }
        }
    }
    if !errors.is_empty() {
        return Err(errors.pop().unwrap().into());
    }
    info!(
        "{} compact_all_columnar_files done, tbl_changes: {:?}",
        tag, tbl_changes
    );

    Ok(ret)
}

async fn update_vector_index(
    ctx: &CompactionCtx,
    update_vec_idx: &VectorIndexUpdate,
    id_allocator: &mut LocalIdAllocator,
) -> Result<pb::UpdateVectorIndex> {
    let schema_file_data = load_table_files(
        ctx,
        &[update_vec_idx.schema_file_id],
        dfs::Options::default().with_type(FileType::Schema),
        false,
        None,
    )
    .await?
    .pop()
    .unwrap();
    let schema_file = SchemaFile::open(schema_file_data)?;
    let full_schema = schema_file.get_table(update_vec_idx.table_id).unwrap();
    let mut ret = update_vec_idx.to_pb_without_added();
    let vec_idx_def = full_schema
        .vector_indexes
        .iter()
        .find(|idx| idx.index_id == update_vec_idx.index_id)
        .unwrap();
    let schema_buf = full_schema
        .to_schema_buf()
        .retain_columns(|c| c.get_column_id() == vec_idx_def.col_id);
    let vector_col_schema = Schema::new(schema_buf);
    let dimension = vector_col_schema.columns[0].get_column_len() as usize;
    let metric = vec_idx_def
        .specs
        .get(VECTOR_INDEX_SPEC_KEY_DISTANCE_METRIC)
        .unwrap()
        .to_str_lossy();
    let opts = dfs::Options::default()
        .with_type(FileType::Columnar)
        .with_shard(ctx.req.shard_id, ctx.req.shard_ver);
    let col_file_ids: Vec<u64> = update_vec_idx
        .col_file_ids
        .iter()
        .map(|&(id, _)| id)
        .collect();
    let files = load_table_files(ctx, &col_file_ids, opts, false, None).await?;
    let mut columnar_files = vec![];
    for file in files {
        let columnar_file = ColumnarFile::open(file, None, ctx.columnar_meta_cache.clone())?;
        columnar_files.push(columnar_file);
    }
    let mut readers: Vec<Box<dyn ColumnarReader>> = vec![];
    for columnar_file in &columnar_files {
        // NOTE: columnar_file must have the table, already checked in
        // trigger_update_vector_index.
        let reader = ColumnarTableReader::new(
            columnar_file,
            vector_col_schema.clone(),
            None,
            ctx.encryption_key.clone(),
        )?;
        readers.push(Box::new(reader));
    }
    if readers.is_empty() {
        info!("update vector index result {:?}", ret);
        return Ok(ret);
    }

    let build_opts = update_vec_idx.vector_index_build_opts;
    let is_common_handle = vector_col_schema.is_common_handle();
    let mut vec_builder = VectorIndexBuilder::new(
        dimension,
        metric.as_ref(),
        update_vec_idx.snap_version,
        update_vec_idx.table_id,
        update_vec_idx.index_id,
        update_vec_idx.col_id,
        is_common_handle,
    )?;
    let mut block = Block::new(&vector_col_schema);
    let mut merge_reader = ColumnarMergeReader::new(vector_col_schema, readers);
    merge_reader.seek(&[]).await?;
    let mut vector_index_files = vec![];
    let mut res = merge_reader.read(&mut block, 1024).await?;
    let mut delta_vector_size = 0;
    while res > 0 {
        vec_builder.add_block(&block, 0)?;
        delta_vector_size += block.length() * dimension * std::mem::size_of::<f32>();
        block.reset();
        if should_build_vector_index(&vec_builder, &build_opts, delta_vector_size) {
            let vec_idx_file =
                build_vector_index_file(ctx, &mut vec_builder, id_allocator, update_vec_idx, &opts)
                    .await?;
            vector_index_files.push(vec_idx_file);
            delta_vector_size = 0;
            vec_builder = VectorIndexBuilder::new(
                dimension,
                metric.as_ref(),
                update_vec_idx.snap_version,
                update_vec_idx.table_id,
                update_vec_idx.index_id,
                update_vec_idx.col_id,
                is_common_handle,
            )?;
        }
        res = merge_reader.read(&mut block, 1024).await?;
    }
    if vec_builder.entry_count() > 0 {
        let vec_idx_file =
            build_vector_index_file(ctx, &mut vec_builder, id_allocator, update_vec_idx, &opts)
                .await?;
        vector_index_files.push(vec_idx_file);
    }
    ret.set_added(vector_index_files.into());
    info!("update vector index result {:?}", ret);
    Ok(ret)
}

/// The Compaction Workload: Create FTS L0 from columnar files (typically L0).
async fn fts_create_l0_update(
    ctx: &CompactionCtx,
    req: &FtsCreateL0Update,
    id_allocator: &mut LocalIdAllocator,
) -> Result<pb::FtsUpdate> {
    let fs = &ctx.dfs;

    // Load schema file
    let schema_file_data = load_table_files(
        ctx,
        &[req.schema_file_id],
        dfs::Options::default().with_type(FileType::Schema),
        false,
        None,
    )
    .await?
    .pop()
    .unwrap();
    let schema_file = SchemaFile::open(schema_file_data)?;
    let index_layouts = tracked_index_layouts_from_request_or_legacy_schema(
        &schema_file,
        &req.fts_indexes,
        &req.tracked_index_metas,
    )?;

    // Load columnar files
    let opts = dfs::Options::default()
        .with_type(FileType::Columnar)
        .with_shard(ctx.req.shard_id, ctx.req.shard_ver);
    let files = load_table_files(ctx, &req.col_l0_file_ids, opts, false, None).await?;
    let mut columnar_files = Vec::with_capacity(files.len());
    for file in files {
        let columnar_file = ColumnarFile::open(file, None, ctx.columnar_meta_cache.clone())?;
        columnar_files.push(columnar_file);
    }

    // Convert columnar files to FTS L0
    // Pass the specific (table_id, index_id) pairs to ensure only tracked indexes
    // are processed for incremental updates.
    let conversion_opts = ColumnarToFtsL0Opts {
        columnar_files: &columnar_files,
        schema_file,
        index_pairs: &req.fts_indexes,
        index_layouts: &index_layouts,
        encryption_key: ctx.encryption_key.clone(),
        snap_version: req.snap_version,
        l0_file_max_size: req.build_options.l0_file_max_size.0,
    };

    let convert_outputs = columnar_to_fts_l0(conversion_opts)
        .await
        .map_err(|e| -> Error { box_err!("Failed to convert columnar L0 to FTS: {:?}", e) })?;

    // Create result protobuf message
    let mut ret = pb::FtsUpdate::default();
    ret.mut_pending_columnar_l0_remove_files()
        .extend_from_slice(&req.col_l0_file_ids);
    ret.set_set_snap_version(req.snap_version.into_inner());

    if convert_outputs.is_empty() {
        info!("FTS L0 update result: no data generated");
        return Ok(ret);
    }

    let dfs_opts = dfs::Options::default()
        .with_shard(ctx.req.shard_id, ctx.req.shard_ver)
        .with_type(dfs::FileType::FtsPackedFile);

    for f in convert_outputs {
        // Allocate file ID for the new FTS L0 file
        let file_id = id_allocator.alloc_id().await?;

        // Create FTS L0 file in DFS
        fs.create(file_id, f.data, dfs_opts).await?;

        // Create FtsPackedFileInfo for the new FTS file
        let info = PackedFile::info(file_id, f.summary.meta_offset, f.summary.props);
        ret.mut_l0_add_files().push(info);
        info!("FTS L0 update result: created file {}", file_id);
    }

    Ok(ret)
}

/// The Compaction Workload: Create FTS L0 for new indexes from historical
/// columnar files.
async fn fts_add_index_update(
    ctx: &CompactionCtx,
    req: &FtsAddIndexUpdate,
    id_allocator: &mut LocalIdAllocator,
) -> Result<pb::FtsUpdate> {
    let fs = &ctx.dfs;

    // Load schema file
    let schema_file_data = load_table_files(
        ctx,
        &[req.schema_file_id],
        dfs::Options::default().with_type(FileType::Schema),
        false,
        None,
    )
    .await?
    .pop()
    .unwrap();
    let schema_file = SchemaFile::open(schema_file_data)?;
    let index_layouts = tracked_index_layouts_from_request_or_legacy_schema(
        &schema_file,
        &req.fts_indexes_to_add,
        &req.tracked_index_metas_to_add,
    )?;

    // Load columnar files
    let opts = dfs::Options::default()
        .with_type(FileType::Columnar)
        .with_shard(ctx.req.shard_id, ctx.req.shard_ver);

    let col_file_ids: Vec<u64> = req.col_file_ids.iter().map(|(id, _)| *id).collect();
    let files = load_table_files(ctx, &col_file_ids, opts, false, None).await?;

    let mut columnar_files = Vec::with_capacity(files.len());
    for file in files {
        let columnar_file = ColumnarFile::open(file, None, ctx.columnar_meta_cache.clone())?;
        columnar_files.push(columnar_file);
    }

    // Convert historical columnar files to FTS L0 for new indexes
    // Process each new index separately to ensure proper partitioning
    let conversion_opts = ColumnarToFtsL0Opts {
        columnar_files: &columnar_files,
        schema_file: schema_file.clone(),
        index_pairs: &req.fts_indexes_to_add,
        index_layouts: &index_layouts,
        encryption_key: ctx.encryption_key.clone(),
        snap_version: req.current_snap_version,
        l0_file_max_size: req.build_options.l0_file_max_size.0,
    };

    let convert_outputs = columnar_to_fts_l0(conversion_opts)
        .await
        .map_err(|e| -> Error {
            box_err!("Failed to convert historical columnar to FTS: {:?}", e)
        })?;

    // Create result protobuf message.
    let mut ret = pb::FtsUpdate::default();
    // NOTE: Do NOT touch `pending_columnar_l0_ids` here.
    //
    // `pending_columnar_l0_ids` is a shard-global marker for columnar L0 files that
    // are <= the FTS watermark but are *not* guaranteed to be indexed for all
    // currently tracked indexes (typically after shard merge when the watermark
    // advances).
    //
    // FtsAddIndex only builds indexes for `req.fts_indexes_to_add` (new indexes).
    // It does not guarantee those columnar L0s are indexed for existing tracked
    // indexes, so emitting `pending_columnar_l0_remove_files` here can
    // incorrectly clear pending work and permanently hide unindexed data from
    // reads.
    let tracked_index_meta_updates = req
        .tracked_index_metas_to_add
        .iter()
        .map(|meta| ((meta.table_id, meta.index_id), meta))
        .collect::<HashMap<_, _>>();
    for &(table_id, index_id) in &req.fts_indexes_to_add {
        let mut table_index_id = TableIndexId::new();
        table_index_id.set_table_id(table_id);
        table_index_id.set_index_id(index_id);
        ret.mut_add_tracked_indexes().push(table_index_id);
        ret.mut_add_tracked_index_metas().push(
            tracked_index_meta_update_from_request_or_legacy_schema(
                &schema_file,
                &tracked_index_meta_updates,
                table_id,
                index_id,
            )?,
        );
    }

    if convert_outputs.is_empty() {
        info!("FTS add index result: no data generated");
        return Ok(ret);
    }

    let dfs_opts = dfs::Options::default()
        .with_shard(ctx.req.shard_id, ctx.req.shard_ver)
        .with_type(dfs::FileType::FtsPackedFile);

    for f in convert_outputs {
        // Allocate file ID for the new FTS L0 file
        let file_id = id_allocator.alloc_id().await?;

        // Create FTS L0 file in DFS
        fs.create(file_id, f.data, dfs_opts).await?;

        // Create FtsPackedFileInfo for the new FTS file
        let info = PackedFile::info(file_id, f.summary.meta_offset, f.summary.props);
        ret.mut_l0_add_files().push(info);

        info!(
            "FTS add index result: created file {} for {} new indexes",
            file_id,
            req.fts_indexes_to_add.len()
        );
    }
    Ok(ret)
}

async fn fts_l0_compact(
    ctx: &CompactionCtx,
    req: &FtsCompactL0Update,
    id_allocator: &mut LocalIdAllocator,
) -> Result<pb::FtsUpdate> {
    let mut ret = pb::FtsUpdate::default();

    if req.l0_file_ids.is_empty() && req.l1_file_ids.is_empty() {
        return Ok(ret);
    }

    ret.mut_l0_remove_files()
        .extend_from_slice(&req.l0_file_ids);
    ret.mut_l1_remove_files()
        .extend_from_slice(&req.l1_file_ids);

    let mut source_ids = Vec::with_capacity(req.l0_file_ids.len() + req.l1_file_ids.len());
    source_ids.extend(req.l0_file_ids.iter().copied());
    source_ids.extend(req.l1_file_ids.iter().copied());

    let opts = dfs::Options::default()
        .with_shard(ctx.req.shard_id, ctx.req.shard_ver)
        .with_type(FileType::FtsPackedFile);

    let files = load_table_files(ctx, &source_ids, opts, false, None).await?;

    let mut packed_files = Vec::with_capacity(files.len());
    for file in files {
        let packed = PackedFile::new(file, FtsCache::disabled())
            .map_err(|e| -> Error { box_err!("Failed to open FTS packed file: {}", e) })?;
        packed_files.push(packed);
    }

    let existing_l2_lp_keys: HashSet<Vec<u8>> = req.l2_lp_keys.iter().cloned().collect();
    let tracked_indexes: HashSet<(i64, i64)> = req.tracked_indexes.iter().copied().collect();
    let build_opts = &req.build_options;
    let merge_opt = PackedFileMergeOpt {
        max_pack_file_size: build_opts.l1_file_max_size.0,
        min_l2_lp_size: build_opts.min_l2_lp_size.0,
        pack_opt: PackedFileBuilderOptions::default(),
        ded_opt: DedicatedFileBuilderOptions::default(),
    };
    let mut snap_version_allocator = LocalIdAllocator::new(ctx.id_allocator.clone(), Vec::new());
    let merge_outputs = merge_fts_l0_l1(
        packed_files.as_slice(),
        merge_opt,
        ctx.req.gc_safe_point,
        &existing_l2_lp_keys,
        &tracked_indexes,
        &mut snap_version_allocator,
    )
    .await
    .map_err(|e| -> Error { box_err!("Failed to merge FTS packed files: {}", e) })?;

    if merge_outputs.l1_files.is_empty() && merge_outputs.l2_files.is_empty() {
        return Ok(ret);
    }

    let dfs_opts = dfs::Options::default()
        .with_shard(ctx.req.shard_id, ctx.req.shard_ver)
        .with_type(FileType::FtsPackedFile);
    let dfs_opts_ded = dfs::Options::default()
        .with_shard(ctx.req.shard_id, ctx.req.shard_ver)
        .with_type(FileType::FtsDedicatedFile);

    for f in merge_outputs.l1_files.into_iter() {
        let file_id = id_allocator.alloc_id().await?;

        ctx.dfs.create(file_id, f.data.clone(), dfs_opts).await?;

        let info = PackedFile::info(file_id, f.summary.meta_offset, f.summary.props);
        ret.mut_l1_add_files().push(info);
    }

    for f in merge_outputs.l2_files.into_iter() {
        let file_id = id_allocator.alloc_id().await?;
        ctx.dfs
            .create(file_id, f.data.clone(), dfs_opts_ded)
            .await?;

        let info = DedicatedFile::info(file_id, f.summary.meta_offset, f.summary.props);
        ret.mut_l2_add_files().push(info);
    }

    Ok(ret)
}

async fn fts_l2_compact(
    ctx: &CompactionCtx,
    req: &FtsCompactL2Update,
    id_allocator: &mut LocalIdAllocator,
) -> Result<pb::FtsUpdate> {
    let mut ret = pb::FtsUpdate::default();
    if req.l2_file_ids.is_empty() {
        return Ok(ret);
    }

    let dfs_opts = dfs::Options::default()
        .with_shard(ctx.req.shard_id, ctx.req.shard_ver)
        .with_type(FileType::FtsDedicatedFile);
    let files = load_table_files(ctx, &req.l2_file_ids, dfs_opts, ctx.for_restore, None).await?;

    let mut dedicated_files = Vec::with_capacity(files.len());
    for file in files {
        let dedicated = EDedicatedFile::new(file, FtsCache::disabled())
            .map_err(|e| -> Error { box_err!("Failed to open dedicated file: {}", e) })?;
        dedicated_files.push(dedicated);
    }

    if !req.drop_delete_below_safe_ts && dedicated_files.len() < 2 {
        return Ok(ret);
    }

    let mut snap_version_allocator = LocalIdAllocator::new(ctx.id_allocator.clone(), Vec::new());
    let merged = merge_fts_l2_files(
        dedicated_files.as_slice(),
        ctx.req.gc_safe_point,
        DedicatedFileBuilderOptions::default(),
        req.drop_delete_below_safe_ts,
        &mut snap_version_allocator,
    )
    .await
    .map_err(|e| -> Error { box_err!("Failed to merge dedicated files: {}", e) })?;

    ret.mut_l2_remove_files()
        .extend_from_slice(&req.l2_file_ids);

    let Some(output) = merged else {
        return Ok(ret);
    };

    let dfs_opts = dfs::Options::default()
        .with_shard(ctx.req.shard_id, ctx.req.shard_ver)
        .with_type(FileType::FtsDedicatedFile);
    let file_id = id_allocator.alloc_id().await?;
    ctx.dfs
        .create(file_id, output.data.clone(), dfs_opts)
        .await?;

    let summary = output.summary;
    if !req.lp_key.is_empty() && summary.props.get_lp_key() != req.lp_key.as_slice() {
        return Err(box_err!(
            "Merged L2 file lp_key mismatch, expect {}, got {}",
            hex::encode(&req.lp_key),
            hex::encode(summary.props.get_lp_key())
        ));
    }

    let info = DedicatedFile::info(file_id, summary.meta_offset, summary.props);
    ret.mut_l2_add_files().push(info);

    Ok(ret)
}

async fn fts_cleanup(_ctx: &CompactionCtx, req: &FtsCleanupUpdate) -> Result<pb::FtsUpdate> {
    let mut ret = pb::FtsUpdate::default();
    if !req.l1_file_ids.is_empty() {
        ret.mut_l1_remove_files()
            .extend_from_slice(&req.l1_file_ids);
    }
    if !req.l2_file_ids.is_empty() {
        ret.mut_l2_remove_files()
            .extend_from_slice(&req.l2_file_ids);
    }
    Ok(ret)
}

// NOTE: Call `estimated_size` to avoid expensive calculation of the vector
// index size.
fn should_build_vector_index(
    builder: &VectorIndexBuilder,
    build_opts: &VectorIndexBuildOptions,
    delta_vector_size: usize,
) -> bool {
    // Split vector index feature is disabled.
    if build_opts.max_file_size == 0 {
        return false;
    }
    if delta_vector_size < build_opts.max_file_size / 100 * MAX_DELTA_VECTOR_SIZE_PERCENT {
        return false;
    }

    builder.estimated_size() >= build_opts.max_file_size
}

async fn build_vector_index_file(
    ctx: &CompactionCtx,
    vec_builder: &mut VectorIndexBuilder,
    id_allocator: &mut LocalIdAllocator,
    update_vec_idx: &VectorIndexUpdate,
    opts: &dfs::Options,
) -> Result<VectorIndexFile> {
    let buf = vec_builder.build()?;
    let file_id = id_allocator.alloc_id().await?;
    let fs = ctx.dfs.clone();
    let opts = opts.with_type(FileType::VectorIndex);
    let runtime = fs.get_runtime().handle().clone();
    runtime
        .spawn(async move { fs.create(file_id, buf.into(), opts).await })
        .await
        .map_err(|err| Error::Other(Box::new(err)))??;
    let vec_idx_file = new_vector_index_file_pb(
        file_id,
        update_vec_idx.snap_version,
        vec_builder.smallest.clone(),
        vec_builder.biggest.clone(),
        vec_builder.meta_offset,
    );
    Ok(vec_idx_file)
}

pub(crate) enum CompactMsg {
    /// The shard is ready to be compacted / destroyed range / truncated ts.
    Compact(IdVer),

    /// Recheck pending work after the compaction routes change.
    RouteChanged,

    /// Compaction finished.
    Finish {
        task_id: u64,
        id_ver: IdVer,
        // This variant is too large(256 bytes). Box it to reduce size.
        outcome: Box<CompactionOutcome>,
    },

    /// The compaction change set is applied to the engine, so the shard is
    /// ready for next compaction.
    Applied(IdVer),

    /// Clear message is sent when a shard changed its version or set to
    /// inactive. Then all the previous tasks will be discarded.
    /// This simplifies the logic, avoid race condition.
    Clear(IdVer),

    /// Pause message is used to pause compaction when a shard becomes leader
    /// but there are scheduled compactions.
    ///
    /// In this scene, we need to prevent new compaction tasks. Otherwise,
    /// compaction based on stale shard meta may be conflict with scheduled
    /// compactions.
    ///
    /// `seq` is the maximum log index sequence of scheduled compactions.
    Pause { id_ver: IdVer, seq: u64 },

    /// Resume compaction for previously blocked keyspace shards.
    UnblockKeyspace,

    /// Stop background compact thread.
    Stop,
}

#[derive(Debug)]
pub(crate) enum CompactionOutcome {
    Completed {
        result: Option<Result<pb::ChangeSet>>,
        // The published priority may change while the worker is running.
        columnar_gc_schema: Option<(i64, u64)>,
    },
    Aborted,
}

struct FinishGuard {
    tx: tikv_util::mpsc::Sender<CompactMsg>,
    task_id: u64,
    id_ver: IdVer,
    outcome: CompactionOutcome,
}

impl Drop for FinishGuard {
    fn drop(&mut self) {
        let outcome = mem::replace(&mut self.outcome, CompactionOutcome::Aborted);
        // The runner may have closed its receiver during shutdown.
        let _ = self.tx.send(CompactMsg::Finish {
            task_id: self.task_id,
            id_ver: self.id_ver,
            outcome: Box::new(outcome),
        });
    }
}

async fn run_compaction_attempt(
    engine: Engine,
    shard: Arc<Shard>,
    destination: CompactionDestination,
    mut finish: FinishGuard,
) {
    tikv_util::set_current_region(shard.id);
    let (result, columnar_gc_schema) = BACKGROUND_COMPACTION
        .scope(destination, engine.compact_inner(shard))
        .await;
    finish.outcome = CompactionOutcome::Completed {
        result,
        columnar_gc_schema,
    };
}

struct RunningCompaction {
    task_id: u64,
    obsolete: bool,
    destination: CompactionDestination,
}

pub(crate) struct CompactRunner {
    engine: Engine,
    rx: tikv_util::mpsc::Receiver<CompactMsg>,
    /// task_id is the identity of each compaction job.
    ///
    /// When a shard is set to inactive, all the compaction jobs of this shard
    /// should be discarded, then when it is set to active again, old result
    /// may arrive and conflict with the new tasks. So we use task_id to
    /// detect and discard obsolete tasks.
    task_id: u64,
    /// `running` contains spawned compaction tasks that still occupy compaction
    /// concurrency. A task can become obsolete after `Clear`, but it must keep
    /// its slot until `Finish` because the spawned future is still executing.
    running: HashMap<IdVer, RunningCompaction>,
    /// Limit on tasks assigned to local execution. A remote job that falls back
    /// locally keeps its original total slot and destination.
    local_limit: Option<usize>,
    /// `notified` contains shards that have finished a compaction job and been
    /// notified to apply it.
    notified: HashSet<IdVer>,
    /// `pending` contains shards waiting for admission.
    pending: HashMap<IdVer, StdInstant>,
    oldest_pending: Option<(IdVer, StdInstant)>,
    /// `paused_seq` is used to indicate that compaction should be paused until
    /// `Shard::meta_seq >= paused_seq`.
    paused_seq: HashMap<IdVer, u64>,

    /// blocked contains the keyspace shards that are blocked for compaction.
    blocked: HashMap<u32, HashSet<IdVer>>,

    thread_pool: tokio::runtime::Runtime,
}

impl CompactRunner {
    pub(crate) fn new(engine: Engine, rx: tikv_util::mpsc::Receiver<CompactMsg>) -> Self {
        let total_limit = engine.opts.num_compactors;
        let local_limit = engine.opts.num_local_compactors.map(|limit| {
            let requested = limit.get();
            if requested > total_limit {
                warn!("kvengine.num-local-compactors exceeds the total compaction limit";
                    "requested" => requested, "total" => total_limit);
            }
            requested.min(total_limit)
        });
        let thread_pool = tokio::runtime::Builder::new_multi_thread()
            .thread_name("compact-runner")
            .worker_threads(total_limit)
            .enable_all()
            .after_start_wrapper(|| {
                file_system::set_io_type(IoType::Compaction);
            })
            .before_stop_wrapper(|| {})
            .build()
            .unwrap();
        Self {
            engine,
            rx,
            task_id: 0,
            running: Default::default(),
            local_limit,
            notified: Default::default(),
            pending: Default::default(),
            oldest_pending: None,
            paused_seq: Default::default(),
            blocked: Default::default(),
            thread_pool,
        }
    }

    fn run(&mut self) {
        while let Ok(msg) = self.rx.recv() {
            match msg {
                CompactMsg::Compact(id_ver) => self.compact(id_ver),

                CompactMsg::RouteChanged => self.schedule_pending_compaction(),
                CompactMsg::Finish {
                    task_id,
                    id_ver,
                    outcome,
                } => self.compaction_finished(id_ver, task_id, *outcome),

                CompactMsg::Applied(id_ver) => self.compaction_applied(id_ver),

                CompactMsg::Clear(id_ver) => self.clear(id_ver),

                CompactMsg::Pause { id_ver, seq } => {
                    let old_seq = self.paused_seq.insert(id_ver, seq);

                    let tag = ShardTag::new(self.engine.get_engine_id(), id_ver);
                    info!("{} compaction paused", tag; "seq" => seq, "old_seq" => ?old_seq);
                    debug_assert!(
                        old_seq.is_none_or(|old| old <= seq),
                        "{}: compaction paused old_seq {:?} > seq {}",
                        tag,
                        old_seq,
                        seq
                    );
                }

                CompactMsg::UnblockKeyspace => self.schedule_unblocked_compaction(),

                CompactMsg::Stop => {
                    info!(
                        "Engine {} compaction worker receive stop msg and stop now",
                        self.engine.get_engine_id()
                    );
                    break;
                }
            }
            self.publish_metrics();
        }
        *self.engine.compaction_metrics.lock().unwrap() = CompactionMetrics::default();
    }

    fn enqueue(&mut self, id_ver: IdVer) {
        self.pending.entry(id_ver).or_insert_with(StdInstant::now);
    }

    fn publish_metrics(&mut self) {
        // Recompute the minimum only when the oldest entry has left the queue.
        if self
            .oldest_pending
            .is_none_or(|(id, since)| self.pending.get(&id) != Some(&since))
        {
            self.oldest_pending = self
                .pending
                .iter()
                .min_by_key(|(_, since)| *since)
                .map(|(&id, &since)| (id, since));
        }
        let mut metrics = self.engine.compaction_metrics.lock().unwrap();
        metrics.pending = self.pending.len();
        metrics.oldest_pending = self.oldest_pending.map(|(_, since)| since);
        metrics.running = self.running.len();
        metrics.assigned_remote = self
            .running
            .values()
            .filter(|task| {
                matches!(
                    &task.destination,
                    CompactionDestination::LegacyRemote | CompactionDestination::Remote
                )
            })
            .count();
    }

    fn compact(&mut self, id_ver: IdVer) {
        if self.running.get(&id_ver).is_some_and(|task| task.obsolete) {
            // The shard can regain leadership while the old task still owns a slot.
            self.enqueue(id_ver);
            return;
        }
        // Applying the current result will trigger the next compaction.
        if self.is_compacting(id_ver) {
            return;
        }
        if self.local_limit.is_some() {
            self.enqueue(id_ver);
            self.schedule_pending_compaction();
            return;
        }
        if self.is_full() {
            self.enqueue(id_ver);
            return;
        }

        self.start_compaction(id_ver, CompactionDestination::LegacyRemote);
    }

    fn start_compaction(&mut self, id_ver: IdVer, destination: CompactionDestination) {
        self.pending.remove(&id_ver);
        let shard = match self.engine.get_shard_with_ver(id_ver.id, id_ver.ver) {
            Ok(shard) => shard,
            Err(_) => return,
        };
        if is_compaction_blocked(shard.keyspace_id) {
            self.blocked
                .entry(shard.keyspace_id)
                .or_default()
                .insert(id_ver);
            let tag = ShardTag::new(self.engine.get_engine_id(), id_ver);
            info!("{} compaction blocked", tag);
            return;
        }
        if self.is_paused(id_ver, shard.get_meta_sequence()) {
            return;
        }

        self.task_id += 1;
        let task_id = self.task_id;
        let destination = match destination {
            CompactionDestination::LegacyRemote
                if !self.engine.comp_client.has_remote_compactor() =>
            {
                CompactionDestination::Local
            }
            destination => destination,
        };
        self.running.insert(
            id_ver,
            RunningCompaction {
                task_id,
                obsolete: false,
                destination,
            },
        );
        // The future owns completion even if it is dropped before its first poll.
        let finish = FinishGuard {
            tx: self.engine.compact_tx.clone(),
            task_id,
            id_ver,
            outcome: CompactionOutcome::Aborted,
        };
        self.thread_pool
            .spawn(tikv_util::init_task_local(run_compaction_attempt(
                self.engine.clone(),
                shard,
                destination,
                finish,
            )));
    }

    fn compaction_finished(&mut self, id_ver: IdVer, task_id: u64, outcome: CompactionOutcome) {
        let tag = ShardTag::new(self.engine.get_engine_id(), id_ver);
        let obsolete = match self.running.get(&id_ver) {
            Some(running) if running.task_id == task_id => running.obsolete,
            _ => {
                info!(
                    "shard {} discard old term compaction outcome {:?}",
                    tag, outcome
                );
                return;
            }
        };
        self.running.remove(&id_ver);
        let shard = self.engine.get_shard_with_ver(id_ver.id, id_ver.ver).ok();
        if obsolete || !shard.as_ref().is_some_and(|shard| shard.is_active()) {
            info!(
                "shard {} discard obsolete compaction outcome {:?}",
                tag, outcome
            );
            // Retry the published priority in case the reactivation request was lost.
            // Recomputing it here could overwrite a concurrent flush's decision.
            if let Some(shard) = shard {
                shard.set_compacting(false);
                self.engine.try_trigger_compact(&shard);
            }
            self.schedule_pending_compaction();
            return;
        }

        let CompactionOutcome::Completed {
            result,
            columnar_gc_schema,
        } = outcome
        else {
            ENGINE_COMPACTION_RESULT_COUNTER
                .with_label_values(&["failure"])
                .inc();
            warn!("shard {} compaction worker exited without a result", tag);
            if let Some(shard) = shard {
                let mut priority = shard.compaction_priority.wl();
                if matches!(*priority, Some(CompactionPriority::ColumnarL2Gc { .. })) {
                    *priority = None;
                }
                shard.set_compacting(false);
            }
            self.schedule_pending_compaction();
            return;
        };
        let is_columnar_l2_gc = columnar_gc_schema.is_some();
        let mut need_refresh = false;
        let need_reset_compacting = match result {
            Some(Ok(resp)) => {
                ENGINE_COMPACTION_RESULT_COUNTER
                    .with_label_values(&["success"])
                    .inc();
                if let Some((keyspace_id, converted_kv_bytes)) =
                    self.columnar_sync_bytes_to_report(id_ver, &resp)
                {
                    ENGINE_COLUMNAR_SYNC_BYTES_TOTAL.inc_by(converted_kv_bytes);
                    if self.engine.opts.enable_columnar_sync_keyspace_metrics {
                        ENGINE_COLUMNAR_SYNC_BYTES_BY_KEYSPACE_TOTAL
                            .with_label_values(&[&keyspace_id.to_string()])
                            .inc_by(converted_kv_bytes);
                    }
                }
                self.notified.insert(id_ver);
                // A rejection can send Applied as soon as the peer sees the result.
                if let Some((version, file_id)) = columnar_gc_schema {
                    let shard = shard.as_ref().unwrap();
                    shard.set_pending_columnar_gc(Some((task_id, version, file_id)));
                    self.engine
                        .meta_change_listener
                        .on_columnar_gc(resp, task_id);
                } else {
                    self.engine.handle_compact_response(resp);
                }
                false
            }
            Some(Err(RemoteCompactorUnavailable)) => {
                self.enqueue(id_ver);
                true
            }
            Some(Err(FallbackLocalCompactorDisabled)) => {
                ENGINE_COMPACTION_RESULT_COUNTER
                    .with_label_values(&["local_compaction_disabled"])
                    .inc();
                error!("shard {} local compaction fallback is disabled", tag);
                need_refresh = is_columnar_l2_gc;
                true
            }
            Some(Err(CompactionNotRetryable(e))) => {
                ENGINE_COMPACTION_RESULT_COUNTER
                    .with_label_values(&["not_retryable"])
                    .inc();
                error!("shard {} compaction failed {}, not retryable", tag, e);
                need_refresh = is_columnar_l2_gc;
                true
            }
            Some(Err(TableError(table::Error::SchemaOutOfDate(info)))) => {
                ENGINE_COMPACTION_RESULT_COUNTER
                    .with_label_values(&["schema_out_of_date"])
                    .inc();
                error!("shard {} decode row to columnar failed {}", tag, info);
                if info.schema_ver > 0 {
                    if let Some(shard) = &shard {
                        shard.set_outdated_schema_ver(info.schema_ver);
                    }
                }
                need_refresh = info.schema_ver > 0 || is_columnar_l2_gc;
                true
            }
            Some(Err(e)) => {
                ENGINE_COMPACTION_RESULT_COUNTER
                    .with_label_values(&["failure"])
                    .inc();
                if is_columnar_l2_gc {
                    warn!(
                        "shard {} columnar L2 GC failed {}, retry on next GC tick",
                        tag, e
                    );
                    need_refresh = true;
                    true
                } else {
                    error!("shard {} compaction failed {}, retrying", tag, e);
                    if self.local_limit.is_some() {
                        self.enqueue(id_ver);
                        true
                    } else {
                        self.compact(id_ver);
                        false
                    }
                }
            }
            None => {
                ENGINE_COMPACTION_RESULT_COUNTER
                    .with_label_values(&["empty"])
                    .inc();
                info!("shard {} got empty compaction result", tag);
                // The compaction result can be none under complex situations. To avoid
                // compaction not making progress, we trigger it actively.
                need_refresh = true;
                true
            }
        };
        if let Some(shard) = shard {
            if need_refresh {
                self.engine.refresh_shard_states(&shard);
            }
            if need_reset_compacting {
                shard.set_compacting(false);
            }
        }
        self.schedule_pending_compaction();
    }

    fn columnar_sync_bytes_to_report(
        &self,
        id_ver: IdVer,
        result: &pb::ChangeSet,
    ) -> Option<(u32, u64)> {
        let bytes = result.get_columnar_compaction().converted_kv_bytes;
        if bytes == 0 {
            return None;
        }
        let shard = self.engine.get_shard_with_ver(id_ver.id, id_ver.ver).ok()?;
        shard.is_active().then_some((shard.keyspace_id, bytes))
    }

    fn compaction_applied(&mut self, id_ver: IdVer) {
        // It's possible the shard is not being pending applied, because it may apply a
        // compaction from the former leader, so we use both `running` and
        // `notified` to detect whether it's compacting. It can avoid spawning
        // more compaction jobs, e.g., a new leader spawns one but not yet
        // finished, and it applies the compaction from the former leader, then the
        // new leader spawns another one. However, it's possible the new compaction is
        // finished and not yet applied, it can result in duplicated compaction
        // but no exceeding compaction jobs.
        self.notified.remove(&id_ver);
    }

    fn clear(&mut self, id_ver: IdVer) {
        if let Some(running) = self.running.get_mut(&id_ver) {
            running.obsolete = true;
        }
        self.notified.remove(&id_ver);
        self.pending.remove(&id_ver);
        self.blocked.retain(|_, shards| {
            shards.remove(&id_ver);
            !shards.is_empty()
        });
        self.schedule_pending_compaction()
    }

    fn schedule_pending_compaction(&mut self) {
        while !self.is_full() && !self.pending.is_empty() {
            let Some(destination) = self.next_destination() else {
                break;
            };
            let Some(id_ver) = self.pick_highest_pri_pending_shard() else {
                break;
            };
            self.start_compaction(id_ver, destination);
        }
    }

    fn next_destination(&self) -> Option<CompactionDestination> {
        let Some(limit) = self.local_limit else {
            return Some(CompactionDestination::LegacyRemote);
        };
        let running_locally = self
            .running
            .values()
            .filter(|task| matches!(&task.destination, CompactionDestination::Local))
            .count();
        if running_locally < limit {
            Some(CompactionDestination::Local)
        } else {
            self.engine
                .comp_client
                .has_remote_compactor()
                .then_some(CompactionDestination::Remote)
        }
    }

    fn pick_highest_pri_pending_shard(&mut self) -> Option<IdVer> {
        let engine = self.engine.clone();
        self.pending
            .retain(|id_ver, _| engine.get_shard_with_ver(id_ver.id, id_ver.ver).is_ok());

        // Find the shard with highest compaction priority.
        self.pending
            .keys()
            .filter(|&&id_ver| !self.is_compacting(id_ver))
            .max_by_key(|&&id_ver| {
                self.engine
                    .get_shard_with_ver(id_ver.id, id_ver.ver)
                    .ok()
                    .and_then(|shard| shard.get_compaction_priority())
            })
            .copied()
    }

    fn is_full(&self) -> bool {
        self.running.len() >= self.engine.opts.num_compactors
    }

    fn is_compacting(&self, id_ver: IdVer) -> bool {
        self.running.contains_key(&id_ver) || self.notified.contains(&id_ver)
    }

    fn is_paused(&mut self, id_ver: IdVer, meta_seq: u64) -> bool {
        match self.paused_seq.entry(id_ver) {
            Entry::Occupied(entry) => {
                let paused_seq = *entry.get();
                if meta_seq < paused_seq {
                    true
                } else {
                    entry.remove();
                    let tag = ShardTag::new(self.engine.get_engine_id(), id_ver);
                    info!("{} compaction resumed", tag; "meta_seq" => meta_seq, "paused_seq" => paused_seq);
                    false
                }
            }
            Entry::Vacant(_) => false,
        }
    }

    fn schedule_unblocked_compaction(&mut self) {
        if self.blocked.is_empty() {
            return;
        }
        for (_, blocked_ids) in self
            .blocked
            .extract_if(|keyspace_id, _| !is_compaction_blocked(*keyspace_id))
        {
            for id_ver in blocked_ids {
                let tag = ShardTag::new(self.engine.get_engine_id(), id_ver);
                info!("{} compaction unblocked", tag);
                self.pending.entry(id_ver).or_insert_with(StdInstant::now);
            }
        }
        self.schedule_pending_compaction();
    }
}

fn is_compaction_blocked(keyspace_id: u32) -> bool {
    recovery::is_in_recovery_mode() && !recovery::in_white_list(keyspace_id)
}

#[cfg(test)]
mod tests {
    use std::{ops::Deref, sync::Arc};

    use async_trait::async_trait;
    use cloud_encryption::EncryptionState;
    use kvenginepb::fts::{
        FtsFieldLayout, FullTextAnalyzerType, FullTextIndexDef, FullTextIndexFieldDef,
    };
    use protobuf::Message;
    use rstest::rstest;
    use tidb_query_datatype::FieldTypeTp;
    use tikv_util::config::ReadableSize;

    use super::*;
    use crate::{
        compaction::prefetch::{metrics_test_lock, new_segment_fetcher_for_test, open_inputs},
        dfs::InMemFs,
        metrics::ENGINE_COMPACTION_STREAMING_META_SECONDS,
        table::{
            LZ4_COMPRESSION, NO_COMPRESSION, Value,
            blobtable::BlobRef,
            fts::{
                IntPk, new_tracked_index_meta,
                test_util::{SchemaBuilder, new_schema_file},
            },
        },
    };

    fn completed(result: Option<Result<pb::ChangeSet>>) -> CompactionOutcome {
        CompactionOutcome::Completed {
            result,
            columnar_gc_schema: None,
        }
    }

    fn add_fulltext_index_field(index_def: &mut FullTextIndexDef, col_id: i64) {
        let mut field = FullTextIndexFieldDef::new();
        field.set_col_id(col_id);
        index_def.mut_index_fields().push(field);
    }

    #[test]
    fn test_destroy_range_cleanup_uses_recorded_prefixes() {
        let (engine, _) = crate::test_engine::new_test_engine_api_v2();
        engine.set_shard_active(1, false);
        let shard = engine.get_shard(1).unwrap();
        let prefix = shard.outer_start.to_vec();
        let partial_prefix = [prefix.as_slice(), b"t"].concat();
        // Only property handling is under test; there are no encrypted files.
        shard.set_property(ENCRYPTION_KEY, b"old-key");
        for cleanup_keyspace in [false, true] {
            let recorded = if cleanup_keyspace {
                &prefix
            } else {
                &partial_prefix
            };
            shard.set_property(
                DEL_PREFIXES_KEY,
                &DeletePrefixes::new_with_keyspace_id(shard.keyspace_id)
                    .merge_prefix(recorded)
                    .marshal(),
            );
            let mut cs = futures::executor::block_on(engine.destroy_range(&shard))
                .unwrap()
                .unwrap();
            assert_eq!(cs.get_destroy_range().clear_keyspace, cleanup_keyspace);
            cs.set_sequence(shard.get_meta_sequence() + 1);
            let pending = if cleanup_keyspace {
                &partial_prefix
            } else {
                &prefix
            };
            shard.set_property(
                DEL_PREFIXES_KEY,
                &DeletePrefixes::new_with_keyspace_id(shard.keyspace_id)
                    .merge_prefix(pending)
                    .marshal(),
            );
            engine
                .apply_change_set(&crate::apply::ChangeSet::new(cs))
                .unwrap();
            assert_eq!(
                shard.get_property(ENCRYPTION_KEY).is_none(),
                cleanup_keyspace
            );
        }
    }

    #[test]
    fn test_shard_table_handle_range_limits_table_at_shard_end() {
        let table_id = 20892;
        let outer_start = encode_row_key(20677, 4_473_260);
        let outer_end = encode_row_key(table_id, 1_890_042);

        assert_eq!(
            shard_table_handle_range(table_id, &outer_start, &outer_end, false),
            Some(TableHandleRange::Int {
                start: i64::MIN,
                end: Some(1_890_042),
            })
        );
    }

    #[test]
    fn test_columnar_split_after_int_handle_owns_row_on_left_only() {
        let table_id = 33;
        let mut split = ApiV2::get_txn_keyspace_prefix(1);
        split.extend_from_slice(&encode_row_key(table_id, 10));
        split.push(0);

        let prefix = ApiV2::get_txn_keyspace_prefix(1);
        let next_prefix = ApiV2::get_txn_keyspace_prefix(2);
        assert_eq!(
            shard_table_handle_range(table_id, &prefix, &split, false),
            Some(TableHandleRange::Int {
                start: i64::MIN,
                end: Some(11),
            })
        );
        assert_eq!(
            shard_table_handle_range(table_id, &split, &next_prefix, false),
            Some(TableHandleRange::Int {
                start: 11,
                end: None,
            })
        );
    }

    fn tracked_field(col_id: i64) -> FullTextIndexFieldDef {
        let mut field = FullTextIndexFieldDef::new();
        field.set_col_id(col_id);
        field
            .mut_index_field_option()
            .set_analyzer_type(FullTextAnalyzerType::FtsAnalyzerStandardV1);
        field.mut_index_field_option().set_enable_bm25(true);
        field
    }

    // The leftward expansion must stop once folding in the next same-level
    // neighbor would push the merge past `max_expand_size`, mirroring the
    // rightward cap. With no lower tables the ratio equals the growing upper
    // size, so the size cap is the only thing that can halt the leftward walk.
    #[test]
    fn test_expand_l1_plus_input_left_respects_max_expand_size() {
        use crate::table::sstable::test_util::build_test_table_with_kvs;

        // Three candidates with ascending, disjoint key ranges, each a few KB.
        let payload = "v".repeat(1024);
        let kvs = |prefix: char| -> Vec<(String, String)> {
            (0..8)
                .map(|i| (format!("{prefix}{i:04}"), payload.clone()))
                .collect()
        };
        let c0 = build_test_table_with_kvs(&kvs('a'));
        let c1 = build_test_table_with_kvs(&kvs('b'));
        let c2 = build_test_table_with_kvs(&kvs('c'));
        let (s0, s1, s2) = (c0.size(), c1.size(), c2.size());
        let candidates = vec![c0, c1, c2];

        // Seed on the rightmost candidate; the leftward walk visits c1 then c0.
        let mut pick = L1PlusInputPick {
            upper_left_idx: 2,
            upper_right_idx: 3,
            upper_size: s2,
            lower_left_idx: 0,
            lower_right_idx: 0,
            lower_size: 0,
            ratio: Engine::calc_ratio(s2, 0),
        };
        // Cap admits c1 (s2 + s1) but not c0 (s2 + s1 + s0): stop after one step.
        let cap = s2 + s1 + s0 / 2;
        Engine::expand_l1_plus_input(&mut pick, &candidates, &candidates[0..0], false, cap);

        assert_eq!(
            pick.upper_left_idx, 1,
            "left expansion must stop at the size cap; got {}",
            pick.upper_left_idx
        );
    }

    #[test]
    fn test_l0_compaction_metrics_type() {
        assert_eq!(l0_compaction_metrics_type(None), COMPACTION_TYPE_L0);
        assert_eq!(
            l0_compaction_metrics_type(Some(42)),
            COMPACTION_TYPE_L0_FILE_GC
        );
    }

    #[test]
    fn test_l1_plus_compaction_metrics_type() {
        assert_eq!(
            l1_plus_compaction_metrics_type(false, 2, 3),
            COMPACTION_TYPE_L1_PLUS
        );
        assert_eq!(
            l1_plus_compaction_metrics_type(true, 2, 3),
            COMPACTION_TYPE_L1_PLUS_FILE_GC
        );
        assert_eq!(
            l1_plus_compaction_metrics_type(true, 3, 3),
            COMPACTION_TYPE_L1_PLUS_FILE_GC_L3
        );
    }

    #[test]
    fn test_l0_compaction_metrics_type_serde() {
        let with_type = L0Compaction {
            metrics_type: COMPACTION_TYPE_L0_FILE_GC.to_string(),
            ..Default::default()
        };
        let json = serde_json::to_string(&with_type).unwrap();
        let decoded: L0Compaction = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded.metrics_type, COMPACTION_TYPE_L0_FILE_GC);

        let without_type: L0Compaction =
            serde_json::from_str(r#"{"gc_safe_point":0,"l0_tables":[],"multi_cf_l1_tables":[],"sst_config":{"block_size":0,"max_table_size":0,"compression_tps":[0,0,0],"compression_lvl":0,"flush_split_l0":false},"bt_config":null}"#).unwrap();
        assert!(without_type.metrics_type.is_empty());
    }

    #[test]
    fn test_l1_plus_compaction_metrics_type_serde() {
        let with_type = L1PlusCompaction {
            metrics_type: COMPACTION_TYPE_L1_PLUS_FILE_GC_L3.to_string(),
            ..Default::default()
        };
        let json = serde_json::to_string(&with_type).unwrap();
        let decoded: L1PlusCompaction = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded.metrics_type, COMPACTION_TYPE_L1_PLUS_FILE_GC_L3);

        let without_type: L1PlusCompaction = serde_json::from_str(
            r#"{"cf":0,"level":0,"gc_safe_point":0,"keep_latest_obsolete_tombstone":false,"upper_level":[],"lower_level":[],"sst_config":{"block_size":0,"max_table_size":0,"compression_tps":[0,0,0],"compression_lvl":0,"flush_split_l0":false}}"#,
        )
        .unwrap();
        assert!(without_type.metrics_type.is_empty());
    }

    #[test]
    fn test_columnar_compaction_metrics_type_serde() {
        let with_type = ColumnarCompaction {
            metrics_type: COMPACTION_TYPE_COLUMNAR_L0.to_string(),
            ..Default::default()
        };
        let json = serde_json::to_string(&with_type).unwrap();
        let decoded: ColumnarCompaction = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded.metrics_type, COMPACTION_TYPE_COLUMNAR_L0);

        let without_type: ColumnarCompaction = serde_json::from_str(
            r#"{"level":0,"gc_safe_point":0,"snap_version":0,"source_row_files":[],"source_columnar_files":[],"schema_file_id":0,"columnar_table_ids":[],"columnar_config":{"max_columnar_table_size":0,"pack_max_row_count":0,"pack_max_size":0}}"#,
        )
        .unwrap();
        assert!(without_type.metrics_type.is_empty());
    }

    #[test]
    fn test_columnar_major_compaction_metrics_type_serde() {
        let with_type = ColumnarMajorCompaction {
            metrics_type: COMPACTION_TYPE_COLUMNAR_MAJOR_FROM_SST.to_string(),
            ..Default::default()
        };
        let json = serde_json::to_string(&with_type).unwrap();
        let decoded: ColumnarMajorCompaction = serde_json::from_str(&json).unwrap();
        assert_eq!(
            decoded.metrics_type,
            COMPACTION_TYPE_COLUMNAR_MAJOR_FROM_SST
        );

        let without_type: ColumnarMajorCompaction = serde_json::from_str(
            r#"{"gc_safe_point":0,"l0_tables":[],"ln_tables":[],"blob_tables":[],"old_columnar_tables":[],"schema_file_id":0,"table_ids":[[],[]],"columnar_config":{"max_columnar_table_size":0,"pack_max_row_count":0,"pack_max_size":0},"snap_version":0,"target_level":2}"#,
        )
        .unwrap();
        assert!(without_type.metrics_type.is_empty());
    }

    #[test]
    fn test_file_gc_compaction_trigger_limiter() {
        let limiter = FileGcCompactionTriggerLimiter::new();
        let interval = 5_000_000_000; // 5s in ns.

        // First trigger is allowed; an immediate retry within the window is not.
        assert!(limiter.try_trigger(1_000, interval));
        assert!(!limiter.try_trigger(1_000 + interval - 1, interval));
        // A trigger at exactly one interval later is allowed again.
        assert!(limiter.try_trigger(1_000 + interval, interval));
        // One shared bucket: a second trigger within the new window is rejected.
        assert!(!limiter.try_trigger(1_000 + interval + 1, interval));

        // interval_ns == 0 disables limiting.
        assert!(limiter.try_trigger(1_000 + interval, 0));
        assert!(limiter.try_trigger(1_000 + interval, 0));
    }

    struct FailingIdAllocator;

    #[async_trait]
    impl IdAllocator for FailingIdAllocator {
        fn alloc_id(&self, _count: usize) -> Result<Vec<u64>> {
            Err(Error::ErrAllocId("test: alloc id timeout".to_string()))
        }

        async fn alloc_id_async(&self, _count: usize) -> Result<Vec<u64>> {
            Err(Error::ErrAllocId("test: alloc id timeout".to_string()))
        }
    }

    // Verify LocalIdAllocator::alloc_id returns an error (not panic) when
    // alloc_id_async fails. This is the same class of bug as issue #3370 /
    // PR #3433, but in the compaction execution path.
    #[tokio::test]
    async fn test_local_id_allocator_returns_error_on_alloc_failure() {
        let allocator = Arc::new(FailingIdAllocator);
        // Empty initial file_ids forces alloc_id to call alloc_id_async.
        let mut local = LocalIdAllocator::new(allocator, vec![]);
        let result = local.alloc_id().await;
        assert!(result.is_err());
        let err_msg = format!("{}", result.unwrap_err());
        assert!(
            err_msg.contains("alloc id"),
            "unexpected error: {}",
            err_msg
        );
    }

    #[rstest]
    #[case::active(true)]
    #[case::inactive(false)]
    fn test_clear_keeps_running_slot_until_finish(#[case] active: bool) {
        let (engine, _) =
            crate::test_engine::new_test_engine_opt_with_custom_options(false, 4096, "", |opts| {
                opts.num_compactors = 1;
                opts.for_restore = true;
            });
        let (_tx, rx) = tikv_util::mpsc::unbounded();
        let mut runner = CompactRunner::new(engine.engine.clone(), rx);
        let shard = engine.get_shard(1).unwrap();
        let id_ver = shard.id_ver();
        shard.set_active(active);
        let task_id = 2;

        runner.running.insert(
            id_ver,
            RunningCompaction {
                task_id,
                obsolete: false,
                destination: CompactionDestination::Local,
            },
        );
        assert!(runner.is_full());

        runner.clear(id_ver);
        assert!(runner.is_full());
        assert!(runner.running.get(&id_ver).unwrap().obsolete);

        // The old worker can set this flag after the shard's activity changes.
        shard.set_compacting(true);
        runner.compaction_finished(id_ver, 1, completed(None));
        assert!(runner.is_full());
        assert!(shard.is_compacting());

        runner.compaction_finished(id_ver, task_id, completed(Some(Ok(pb::ChangeSet::new()))));
        assert!(!runner.is_full());
        assert!(!runner.running.contains_key(&id_ver));
        assert!(!runner.notified.contains(&id_ver));
        assert!(!shard.is_compacting());
    }

    #[test]
    fn test_obsolete_completion_preserves_published_priority() {
        let (engine, _) =
            crate::test_engine::new_test_engine_opt_with_custom_options(false, 4096, "", |opts| {
                // Drive completion directly without a background runner consuming the priority.
                opts.for_restore = true;
            });
        let shard = engine.get_shard(1).unwrap();
        let id_ver = shard.id_ver();
        let (_tx, rx) = tikv_util::mpsc::unbounded();
        let mut runner = CompactRunner::new(engine.engine.clone(), rx);
        runner.running.insert(
            id_ver,
            RunningCompaction {
                task_id: 1,
                obsolete: true,
                destination: CompactionDestination::Local,
            },
        );

        // Like a concurrent flush, publish work independently of Finish.
        // Refreshing the empty shard would erase this file-GC candidate.
        assert!(shard.try_set_file_gc_triggered_l0_priority(42, 0.5));
        runner.compaction_finished(id_ver, 1, completed(None));
        assert!(matches!(
            shard.get_compaction_priority(),
            Some(CompactionPriority::L0 {
                file_candidate: Some(42),
                ..
            })
        ));
    }

    #[test]
    fn test_legacy_compaction_discards_inactive_shard_finish_before_clear() {
        let (engine, _) =
            crate::test_engine::new_test_engine_opt_with_custom_options(false, 4096, "", |opts| {
                opts.num_compactors = 1;
                opts.num_local_compactors = None;
                opts.for_restore = true;
            });
        let (_tx, rx) = tikv_util::mpsc::unbounded();
        let mut runner = CompactRunner::new(engine.engine.clone(), rx);
        let shard = engine.get_shard(1).unwrap();
        let id_ver = shard.id_ver();
        runner.running.insert(
            id_ver,
            RunningCompaction {
                task_id: 1,
                obsolete: false,
                destination: CompactionDestination::LegacyRemote,
            },
        );
        assert!(runner.is_full());

        // The worker sets the flag after deactivation, before the runner processes
        // Clear.
        shard.set_active(false);
        shard.set_compacting(true);
        let mut result = pb::ChangeSet::new();
        result.set_shard_id(id_ver.id);
        result.set_shard_ver(id_ver.ver);
        runner.compaction_finished(id_ver, 1, completed(Some(Ok(result))));

        assert!(!runner.is_full());
        assert!(!runner.notified.contains(&id_ver));
        assert!(!shard.is_compacting());
    }

    #[rstest]
    #[case::before_first_poll(false)]
    #[case::panic(true)]
    fn test_aborted_compaction_releases_running_slot(#[case] panic_in_task: bool) {
        let (engine, _) =
            crate::test_engine::new_test_engine_opt_with_custom_options(false, 4096, "", |opts| {
                opts.num_compactors = 1;
            });
        let (tx, rx) = tikv_util::mpsc::unbounded();
        let mut runner = CompactRunner::new(engine.engine.clone(), rx);
        let shard = engine.get_shard(1).unwrap();
        let id_ver = shard.id_ver();
        let task_id = 1;

        shard.set_compacting(true);
        *shard.compaction_priority.wl() =
            Some(CompactionPriority::ColumnarL2Gc { schema_version: 1 });
        runner.running.insert(
            id_ver,
            RunningCompaction {
                task_id,
                obsolete: false,
                destination: CompactionDestination::Local,
            },
        );
        assert!(runner.is_full());

        let finish = FinishGuard {
            tx: tx.clone(),
            task_id,
            id_ver,
            outcome: CompactionOutcome::Aborted,
        };
        if panic_in_task {
            let task = runner.thread_pool.spawn(async move {
                let _finish = finish;
                panic!("compaction worker panicked");
            });
            assert!(runner.thread_pool.block_on(task).unwrap_err().is_panic());
        } else {
            drop(tikv_util::init_task_local(run_compaction_attempt(
                engine.engine.clone(),
                shard.clone(),
                CompactionDestination::Local,
                finish,
            )));
        }

        let CompactMsg::Finish {
            task_id: finished_task_id,
            id_ver: finished_shard,
            outcome,
        } = runner.rx.try_recv().unwrap()
        else {
            panic!("expected a compaction finish message");
        };
        assert_eq!(finished_task_id, task_id);
        assert_eq!(finished_shard, id_ver);
        assert!(matches!(&*outcome, CompactionOutcome::Aborted));
        runner.compaction_finished(finished_shard, finished_task_id, *outcome);
        assert!(runner.rx.is_empty());
        assert!(!runner.is_full());
        assert!(!runner.running.contains_key(&id_ver));
        assert!(!runner.notified.contains(&id_ver));
        assert_eq!(engine.is_shard_compacting(id_ver.id), Some(false));
        assert!(!shard.has_compaction_priority());
    }

    #[rstest]
    #[case::legacy(None)]
    #[case::local_first(std::num::NonZeroUsize::new(1))]
    fn test_columnar_l2_gc_failure_waits_for_next_tick(
        #[case] local_limit: Option<std::num::NonZeroUsize>,
    ) {
        let (engine, _) =
            crate::test_engine::new_test_engine_opt_with_custom_options(false, 4096, "", |opts| {
                opts.num_local_compactors = local_limit;
                opts.for_restore = true;
            });
        let (_tx, rx) = tikv_util::mpsc::unbounded();
        let mut runner = CompactRunner::new(engine.engine.clone(), rx);
        let shard = engine.get_shard(1).unwrap();
        let id_ver = shard.id_ver();
        shard.set_active(true);
        shard.set_compacting(true);
        *shard.compaction_priority.wl() =
            Some(CompactionPriority::ColumnarL2Gc { schema_version: 1 });
        runner.running.insert(
            id_ver,
            RunningCompaction {
                task_id: 1,
                obsolete: false,
                destination: CompactionDestination::Local,
            },
        );

        runner.compaction_finished(
            id_ver,
            1,
            CompactionOutcome::Completed {
                result: Some(Err(Error::ErrAllocId("allocation timed out".into()))),
                columnar_gc_schema: Some((1, 1)),
            },
        );
        assert!(!runner.is_compacting(id_ver));
        assert!(!runner.pending.contains_key(&id_ver));
        assert!(!shard.is_compacting());
        assert!(!shard.has_compaction_priority());
    }

    #[test]
    fn test_local_first_empty_compaction_refreshes_shard_and_releases_slot() {
        let (engine, _) =
            crate::test_engine::new_test_engine_opt_with_custom_options(false, 4096, "", |opts| {
                opts.num_compactors = 1;
                opts.num_local_compactors = std::num::NonZeroUsize::new(1);
            });
        let shard = engine.get_shard(1).unwrap();
        assert!(shard.is_active());
        // The task will return no ChangeSet while the initial flush is pending.
        store_bool(&shard.initial_flushed, false);
        assert!(shard.set_manual_major_compaction(MANUAL_MAJOR_COMPACTION_ENABLE));
        assert!(!shard.has_compaction_priority());

        engine.trigger_compact(shard.id_ver());

        engine.fs.get_runtime().block_on(async {
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let priority = shard.get_compaction_priority();
                    let running = engine.compaction_metrics.lock().unwrap().running;
                    if running == 0
                        && matches!(
                            priority,
                            Some(CompactionPriority::Major {
                                is_manual: true,
                                ..
                            })
                        )
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("an empty compaction should release its slot and refresh shard priority");
        });
        assert!(!shard.is_compacting());
    }

    #[test]
    fn test_local_first_compaction_admits_overflow_with_registered_compactors() {
        use std::num::NonZeroUsize;

        for local_limit in [None, NonZeroUsize::new(1)] {
            let (engine, _) = crate::test_engine::new_test_engine_opt_with_custom_options(
                false,
                4096,
                "",
                |opts| {
                    opts.num_compactors = 4;
                    opts.num_local_compactors = local_limit;
                    // This test drives its own runner and metrics snapshots.
                    opts.for_restore = true;
                },
            );
            let (_tx, rx) = tikv_util::mpsc::unbounded();
            let mut runner = CompactRunner::new(engine.engine.clone(), rx);
            for id in 2..=6 {
                let mut props = pb::Properties::new();
                props.shard_id = id;
                let shard = Arc::new(Shard::new(
                    engine.get_engine_id(),
                    &props,
                    1,
                    ShardRange::new(&[], GLOBAL_SHARD_END_KEY),
                    0,
                    engine.opts.clone(),
                    &engine.get_master_key(),
                    engine.get_encryption_key_manager(),
                ));
                shard.set_active(true);
                store_bool(&shard.initial_flushed, true);
                // An empty manual major compaction assembles a ChangeSet without file I/O.
                *shard.compaction_priority.wl() = Some(CompactionPriority::Major {
                    score: id as f64,
                    is_manual: true,
                });
                engine.insert_shard(shard);
                runner.compact(IdVer::new(id, 1));
            }
            runner.publish_metrics();
            let (pending, running) = {
                let metrics = engine.compaction_metrics.lock().unwrap();
                (metrics.pending, metrics.running_by_location())
            };
            if local_limit.is_none() {
                assert_eq!(pending, 1);
                assert_eq!(running, (4, 0));
                assert_eq!(runner.running.len(), 4);
                assert_eq!(
                    runner.pending.keys().copied().collect::<HashSet<_>>(),
                    HashSet::from([IdVer::new(6, 1)])
                );
                let registered = "http://registered/compact";
                engine
                    .comp_client
                    .set_configured_compactor("http://configured/compact".into());
                engine.comp_client.add_remote_compactor(registered.into());
                let local_shard = IdVer::new(2, 1);
                let task_id = runner.running[&local_shard].task_id;
                runner.clear(local_shard);
                runner.compaction_finished(local_shard, task_id, completed(None));
                let overflow = IdVer::new(6, 1);
                assert!(matches!(
                    runner.running[&overflow].destination,
                    CompactionDestination::LegacyRemote
                ));
                runner.publish_metrics();
                assert_eq!(
                    engine
                        .compaction_metrics
                        .lock()
                        .unwrap()
                        .running_by_location(),
                    (3, 1)
                );
                // This metadata-only task was admitted without rotating the endpoints.
                assert_eq!(
                    engine.comp_client.get_remote_compactor().remote_url,
                    registered
                );
                continue;
            }
            assert_eq!(runner.running.len(), 1);
            assert_eq!(runner.pending.len(), 4);
            assert_eq!(pending, 4);
            assert_eq!(running, (1, 0));
            let registered = "http://registered/compact";
            assert!(engine.comp_client.add_remote_compactor(registered.into()));
            runner.schedule_pending_compaction();
            assert_eq!(runner.running.len(), 4);
            runner.publish_metrics();
            {
                let metrics = engine.compaction_metrics.lock().unwrap();
                assert_eq!(metrics.pending, 1);
                assert_eq!(metrics.running_by_location(), (1, 3));
            }
            assert_eq!(
                runner.pending.keys().copied().collect::<HashSet<_>>(),
                HashSet::from([IdVer::new(3, 1)])
            );
            assert!(matches!(
                runner.running[&IdVer::new(2, 1)].destination,
                CompactionDestination::Local
            ));
            for id in 4..=6 {
                assert!(matches!(
                    runner.running[&IdVer::new(id, 1)].destination,
                    CompactionDestination::Remote
                ));
            }

            let overflow = IdVer::new(4, 1);
            let task_id = runner.running[&overflow].task_id;
            assert!(engine.comp_client.remove_registered_compactor(registered));
            runner.compaction_finished(
                overflow,
                task_id,
                completed(Some(Err(RemoteCompactorUnavailable))),
            );
            assert!(runner.pending.contains_key(&overflow));
            assert!(!runner.running.contains_key(&overflow));

            assert!(engine.comp_client.add_remote_compactor(registered.into()));
            runner.schedule_pending_compaction();
            assert!(matches!(
                runner.running[&overflow].destination,
                CompactionDestination::Remote
            ));
            assert_ne!(runner.running[&overflow].task_id, task_id);
            assert!(!runner.pending.contains_key(&overflow));

            let local_shard = IdVer::new(2, 1);
            let task_id = runner.running[&local_shard].task_id;
            runner.clear(local_shard);
            runner.compact(local_shard);
            assert!(runner.pending.contains_key(&local_shard));
            runner.compaction_finished(
                local_shard,
                task_id,
                completed(Some(Ok(pb::ChangeSet::new()))),
            );
            assert!(runner.pending.contains_key(&local_shard));
            assert!(matches!(
                runner.running[&IdVer::new(3, 1)].destination,
                CompactionDestination::Local
            ));
            let remote_shard = IdVer::new(4, 1);
            let preparation_id = runner.running[&remote_shard].task_id;
            runner.compaction_finished(
                remote_shard,
                preparation_id,
                completed(Some(Err(Error::ErrAllocId("preparation failure".into())))),
            );
            let remote_id = runner.running[&remote_shard].task_id;
            assert_ne!(preparation_id, remote_id);

            runner.compaction_finished(
                remote_shard,
                remote_id,
                completed(Some(Err(FallbackLocalCompactorDisabled))),
            );
            assert!(!runner.pending.contains_key(&remote_shard));
            assert!(!runner.running.contains_key(&remote_shard));
            assert_ne!(runner.running[&local_shard].task_id, task_id);
            runner.compaction_finished(local_shard, task_id, completed(None));
            assert!(runner.is_full());
        }
    }

    #[rstest]
    #[case(4, 4)]
    #[case(8, 5)]
    fn test_local_compactor_limit_is_resolved_against_store_capacity(
        #[case] total: usize,
        #[case] expected_local: usize,
    ) {
        let requested = std::num::NonZeroUsize::new(5);
        let (engine, _) =
            crate::test_engine::new_test_engine_opt_with_custom_options(false, 4096, "", |opts| {
                opts.num_compactors = total;
                opts.num_local_compactors = requested;
            });
        let (_tx, rx) = tikv_util::mpsc::unbounded();
        let runner = CompactRunner::new(engine.engine.clone(), rx);
        assert_eq!(runner.local_limit, Some(expected_local));
        assert_eq!(engine.opts.num_local_compactors, requested);
    }

    #[test]
    fn test_columnar_sync_metrics_gate_keyspace_breakdown() {
        let total_before = ENGINE_COLUMNAR_SYNC_BYTES_TOTAL.get();
        for enable_keyspace_metrics in [false, true] {
            let (engine, _) = crate::test_engine::new_test_engine_opt_with_custom_options(
                true,
                4096,
                "",
                |opts| {
                    opts.enable_columnar_sync_keyspace_metrics = enable_keyspace_metrics;
                },
            );
            let shard = engine.get_shard(1).unwrap();
            let id_ver = shard.id_ver();
            let (_tx, rx) = tikv_util::mpsc::unbounded();
            let mut runner = CompactRunner::new(engine.engine.clone(), rx);
            let mut result = pb::ChangeSet::new();
            result.shard_id = id_ver.id;
            result.shard_ver = id_ver.ver;
            result.mut_columnar_compaction().converted_kv_bytes = 123;
            assert_eq!(
                runner
                    .columnar_sync_bytes_to_report(IdVer::new(id_ver.id, id_ver.ver + 1), &result),
                None
            );
            shard.set_active(false);
            assert_eq!(runner.columnar_sync_bytes_to_report(id_ver, &result), None);
            shard.set_active(true);
            for (task_id, obsolete) in [(1, true), (2, false)] {
                runner.running.insert(
                    id_ver,
                    RunningCompaction {
                        task_id,
                        obsolete,
                        destination: CompactionDestination::Local,
                    },
                );
                runner.compaction_finished(id_ver, task_id, completed(Some(Ok(result.clone()))));
                let family = prometheus::gather().into_iter().find(|family| {
                    family.get_name() == "kv_engine_columnar_sync_bytes_by_keyspace_total"
                });
                if enable_keyspace_metrics && !obsolete {
                    let family = family.unwrap();
                    let [metric] = family.get_metric() else {
                        panic!("expected one keyspace series, got {:?}", family);
                    };
                    let label = &metric.get_label()[0];
                    assert_eq!(label.get_name(), "keyspace_id");
                    assert_eq!(label.get_value(), shard.keyspace_id.to_string());
                    assert_eq!(metric.get_counter().get_value(), 123.0);
                } else {
                    assert!(family.is_none());
                }
            }
        }
        assert!(ENGINE_COLUMNAR_SYNC_BYTES_TOTAL.get() >= total_before + 246);
    }

    #[test]
    fn test_compaction_metrics_report_oldest_pending_shard() {
        let (engine, _) =
            crate::test_engine::new_test_engine_opt_with_custom_options(false, 4096, "", |opts| {
                opts.num_compactors = 1
            });
        let (_tx, rx) = tikv_util::mpsc::unbounded();
        let mut runner = CompactRunner::new(engine.engine.clone(), rx);
        let first = IdVer::new(41, 1);
        let second = IdVer::new(42, 1);
        let first_since = StdInstant::now() - Duration::from_secs(61);
        runner.pending.insert(first, first_since);
        runner.publish_metrics();
        runner.enqueue(second);
        runner.enqueue(first);
        runner.publish_metrics();

        {
            let sample = engine.compaction_metrics.lock().unwrap();
            assert_eq!(sample.pending, 2);
            assert_eq!(sample.oldest_pending, Some(first_since));
        }
        let second_since = runner.pending[&second];
        runner.pending.remove(&first);
        runner.publish_metrics();
        {
            let sample = engine.compaction_metrics.lock().unwrap();
            assert_eq!(sample.pending, 1);
            assert_eq!(sample.oldest_pending, Some(second_since));
        }
        runner.pending.remove(&second);
        runner.publish_metrics();
        {
            let sample = engine.compaction_metrics.lock().unwrap();
            assert_eq!(sample.pending, 0);
            assert_eq!(sample.oldest_pending, None);
        }
    }

    #[rstest]
    #[case(None, Some(StatusCode::SERVICE_UNAVAILABLE))]
    #[case(Some(1), Some(StatusCode::INTERNAL_SERVER_ERROR))]
    #[case(Some(1), None)]
    fn test_compaction_metrics_keep_destination_through_backoff(
        #[case] local_limit: Option<usize>,
        #[case] retry_status: Option<StatusCode>,
    ) {
        use hyper::{
            Body, Response, Server,
            service::{make_service_fn, service_fn},
        };

        let (engine, _) =
            crate::test_engine::new_test_engine_opt_with_custom_options(false, 4096, "", |opts| {
                opts.num_local_compactors = local_limit.and_then(std::num::NonZeroUsize::new);
                opts.allow_fallback_local = true;
                // The test drives the runner and publishes its snapshots explicitly.
                opts.for_restore = true;
            });
        let (_tx, rx) = tikv_util::mpsc::unbounded();
        let mut runner = CompactRunner::new(engine.engine.clone(), rx);
        let runtime = engine.fs.get_runtime();
        runtime.block_on(async {
            let (arrived_tx, mut arrived_rx) = mpsc::unbounded_channel();
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            let url = format!("http://{}/compact", listener.local_addr().unwrap());
            let worker = runtime.spawn(Server::from_tcp(listener).unwrap().serve(make_service_fn(
                move |_| {
                    let arrived_tx = arrived_tx.clone();
                    async move {
                        Ok::<_, hyper::Error>(service_fn(move |req: hyper::Request<Body>| {
                            assert_eq!(req.uri().path(), "/compact");
                            let arrived_tx = arrived_tx.clone();
                            async move {
                                let (reply_tx, reply_rx) =
                                    tokio::sync::oneshot::channel::<Option<StatusCode>>();
                                arrived_tx.send(reply_tx).unwrap();
                                let mut response = Response::new(Body::empty());
                                *response.status_mut() =
                                    reply_rx.await.unwrap().ok_or_else(|| {
                                        std::io::Error::other("close the test worker connection")
                                    })?;
                                Ok::<_, std::io::Error>(response)
                            }
                        }))
                    }
                },
            )));
            if local_limit.is_some() {
                assert!(engine.comp_client.add_remote_compactor(url.clone()));
            } else {
                assert!(
                    engine
                        .comp_client
                        .set_configured_compactor(format!("{url}/old"))
                );
            }
            let snapshot = || {
                let metrics = engine.compaction_metrics.lock().unwrap();
                (metrics.pending, metrics.running_by_location())
            };
            let id = IdVer::new(42, 1);
            let destination = if local_limit.is_some() {
                CompactionDestination::Remote
            } else {
                CompactionDestination::LegacyRemote
            };
            runner.running.insert(
                id,
                RunningCompaction {
                    task_id: 1,
                    obsolete: false,
                    destination,
                },
            );
            runner.publish_metrics();
            assert_eq!(snapshot(), (0, (0, 1)));
            if local_limit.is_none() {
                // The admitted legacy task selects this route when it sends.
                assert!(engine.comp_client.set_configured_compactor(url.clone()));
            }
            let mut req = empty_compaction_request();
            req.compaction_tp = CompactionType::FtsCleanup(FtsCleanupUpdate {
                l1_file_ids: vec![123],
                l2_file_ids: vec![],
            });
            let mut client = engine.comp_client.clone();
            client.for_restore = false;
            let task = runtime.spawn(
                BACKGROUND_COMPACTION.scope(destination, async move { client.compact(req).await }),
            );
            let first = tokio::time::timeout(Duration::from_secs(10), arrived_rx.recv())
                .await
                .unwrap()
                .unwrap();
            // The runner has neither processed a message nor republished the snapshot.
            assert!(runner.rx.is_empty());
            assert_eq!(snapshot(), (0, (0, 1)));
            first.send(retry_status).unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(snapshot(), (0, (0, 1)));

            if retry_status == Some(StatusCode::SERVICE_UNAVAILABLE) {
                let retry = tokio::time::timeout(Duration::from_secs(10), arrived_rx.recv())
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(snapshot(), (0, (0, 1)));
                assert!(engine.comp_client.set_configured_compactor(String::new()));
                retry.send(Some(StatusCode::NOT_IMPLEMENTED)).unwrap();
            } else {
                // The next decision at the retry deadline sees an empty worker pool.
                assert!(engine.comp_client.remove_registered_compactor(&url));
            }
            let cs = tokio::time::timeout(Duration::from_secs(10), task)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(cs.get_fts_update().get_l1_remove_files(), &[123]);
            // The runner retains the destination until it handles the matching finish.
            runner.publish_metrics();
            assert_eq!(snapshot(), (0, (0, 1)));
            runner.compaction_finished(id, 1, completed(None));
            runner.publish_metrics();
            assert_eq!(snapshot(), (0, (0, 0)));
            worker.abort();
        });
    }

    #[rstest]
    #[case(false, true)]
    #[case(true, true)]
    #[case(true, false)]
    fn test_remote_compaction_retries_on_replacement_and_honors_fallback(
        #[case] local_first: bool,
        #[case] allow_fallback_local: bool,
    ) {
        use hyper::{
            Body, Response, Server,
            service::{make_service_fn, service_fn},
        };

        let (engine, _apply_tx) =
            crate::test_engine::new_test_engine_opt_with_custom_options(false, 4096, "", |opts| {
                opts.allow_fallback_local = allow_fallback_local
            });
        let runtime = engine.fs.get_runtime();
        runtime.block_on(async {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            let addr = listener.local_addr().unwrap();
            let server = Server::from_tcp(listener).unwrap();
            let routes = engine.comp_client.clone();
            let worker = server.serve(make_service_fn(move |_| {
                let routes = routes.clone();
                async move {
                    Ok::<_, hyper::Error>(service_fn(move |req| {
                        let routes = routes.clone();
                        async move {
                            let path = req.uri().path().to_owned();
                            hyper::body::to_bytes(req.into_body()).await?;
                            let mut response = Response::new(Body::empty());
                            match path.as_str() {
                                "/old/compact" => {
                                    assert!(routes.set_configured_compactor(String::new()));
                                    assert!(routes.add_remote_compactor(format!(
                                        "http://{addr}/new/compact"
                                    )));
                                    *response.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
                                }
                                "/new/compact" => {
                                    // The accepted retry completes even after its worker
                                    // deregisters.
                                    assert!(routes.remove_registered_compactor(&format!(
                                        "http://{addr}/new/compact"
                                    )));
                                    let mut cs = pb::ChangeSet::new();
                                    cs.set_shard_id(42);
                                    *response.body_mut() = Body::from(cs.write_to_bytes().unwrap());
                                }
                                "/incompatible/compact" => {
                                    *response.status_mut() = INCOMPATIBLE_COMPACTOR_ERROR_CODE;
                                }
                                other => panic!("unexpected compaction path: {}", other),
                            }
                            Ok::<_, hyper::Error>(response)
                        }
                    }))
                }
            }));
            let worker = runtime.spawn(worker);
            let client = &engine.comp_client;
            let compact = |req| async move {
                if local_first {
                    BACKGROUND_COMPACTION
                        .scope(CompactionDestination::Remote, client.compact(req))
                        .await
                } else {
                    client.compact(req).await
                }
            };
            let fts_cleanup_request = || {
                let mut req = empty_compaction_request();
                req.compaction_tp = CompactionType::FtsCleanup(FtsCleanupUpdate {
                    l1_file_ids: vec![123],
                    l2_file_ids: vec![],
                });
                req
            };

            let configured_url = format!("http://{addr}/new/compact");
            engine.set_remote_compactor_addr(configured_url.clone());
            let result = tokio::time::timeout(
                Duration::from_secs(10),
                BACKGROUND_COMPACTION.scope(
                    CompactionDestination::Local,
                    client.compact(fts_cleanup_request()),
                ),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(result.get_fts_update().get_l1_remove_files(), &[123]);
            assert_eq!(client.get_remote_compactors(), [configured_url.as_str()]);

            let mut restore_client = engine.comp_client.clone();
            restore_client.for_restore = true;
            let result = tokio::time::timeout(
                Duration::from_secs(10),
                BACKGROUND_COMPACTION.scope(
                    CompactionDestination::Remote,
                    restore_client.compact(fts_cleanup_request()),
                ),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(result.get_fts_update().get_l1_remove_files(), &[123]);
            assert_eq!(client.get_remote_compactors(), [configured_url.as_str()]);

            assert!(client.set_configured_compactor(String::new()));
            let result = BACKGROUND_COMPACTION
                .scope(
                    CompactionDestination::LegacyRemote,
                    client.compact(fts_cleanup_request()),
                )
                .await
                .unwrap();
            assert_eq!(result.get_fts_update().get_l1_remove_files(), &[123]);

            let result = BACKGROUND_COMPACTION
                .scope(
                    CompactionDestination::Remote,
                    client.compact(fts_cleanup_request()),
                )
                .await;
            assert!(matches!(result, Err(RemoteCompactorUnavailable)));

            let initial_url = format!("http://{addr}/old/compact");
            engine.set_remote_compactor_addr(initial_url);
            let result =
                tokio::time::timeout(Duration::from_secs(10), compact(empty_compaction_request()))
                    .await
                    .unwrap()
                    .unwrap();
            assert_eq!(result.shard_id, 42);
            assert!(client.get_remote_compactors().is_empty());

            let fallback_url = format!("http://{addr}/incompatible/compact");
            engine.set_remote_compactor_addr(fallback_url);
            let result =
                tokio::time::timeout(Duration::from_secs(10), compact(fts_cleanup_request()))
                    .await
                    .unwrap();
            if allow_fallback_local {
                assert_eq!(
                    result.unwrap().get_fts_update().get_l1_remove_files(),
                    &[123]
                );
            } else {
                assert!(matches!(result, Err(FallbackLocalCompactorDisabled)));
            }
            worker.abort();
        });
    }

    // Fills the accept queue so that the kernel leaves further connects pending.
    async fn stalled_listener() -> (tokio::net::TcpListener, Vec<tokio::net::TcpStream>) {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = socket.listen(1).unwrap();
        let addr = listener.local_addr().unwrap();
        let mut queued = vec![];
        while let Ok(stream) = tokio::time::timeout(
            Duration::from_millis(200),
            tokio::net::TcpStream::connect(addr),
        )
        .await
        {
            queued.push(stream.unwrap());
        }
        (listener, queued)
    }

    // Runs `task` on a paused clock. The automatic advance of a paused clock
    // ignores sockets that are ready, so this lets them settle before each
    // step.
    async fn run_with_paused_clock<F: std::future::Future>(task: F) -> F::Output {
        tokio::pin!(task);
        let started = tokio::time::Instant::now();
        while started.elapsed() < UNREACHABLE_LIMIT * 3 {
            for _ in 0..50 {
                tokio::select! {
                    biased;
                    output = &mut task => return output,
                    _ = tokio::task::yield_now() => {}
                }
            }
            tokio::time::advance(Duration::from_millis(250)).await;
        }
        panic!("still running after {:?}", started.elapsed());
    }

    // Serves `listener`. The first `failures` requests get an internal error, and
    // the others a change set of shard 42. Returns the number of requests.
    fn spawn_compactor(
        listener: tokio::net::TcpListener,
        failures: usize,
    ) -> Arc<std::sync::atomic::AtomicUsize> {
        use hyper::{
            Body, Response, Server,
            service::{make_service_fn, service_fn},
        };

        let received = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let requests = received.clone();
        let server = Server::from_tcp(listener.into_std().unwrap()).unwrap();
        tokio::spawn(server.serve(make_service_fn(move |_| {
            let requests = requests.clone();
            async move {
                Ok::<_, hyper::Error>(service_fn(move |req: hyper::Request<Body>| {
                    let request = requests.fetch_add(1, Ordering::Relaxed);
                    async move {
                        hyper::body::to_bytes(req.into_body()).await?;
                        let mut cs = pb::ChangeSet::new();
                        cs.set_shard_id(42);
                        let mut response = Response::new(Body::from(cs.write_to_bytes().unwrap()));
                        if request < failures {
                            *response.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
                        }
                        Ok::<_, hyper::Error>(response)
                    }
                }))
            }
        })));
        received
    }

    // Runs `test` on a paused clock with a compaction client and a registered
    // worker that is unreachable until its listener is served.
    fn with_unreachable_compactor<F: std::future::Future>(
        allow_fallback_local: bool,
        test: impl FnOnce(CompactionClient, String, tokio::net::TcpListener) -> F,
    ) {
        let (engine, _apply_tx) =
            crate::test_engine::new_test_engine_opt_with_custom_options(false, 4096, "", |opts| {
                opts.allow_fallback_local = allow_fallback_local
            });
        let client = engine.comp_client.clone();
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(run_with_paused_clock(async {
                let (listener, _queued) = stalled_listener().await;
                let url = format!("http://{}/compact", listener.local_addr().unwrap());
                assert!(client.add_remote_compactor(url.clone()));
                test(client, url, listener).await
            }));
    }

    // Returns the result and how long the compaction took.
    async fn timed_compact(client: &CompactionClient) -> (Result<pb::ChangeSet>, Duration) {
        let mut req = empty_compaction_request();
        req.compaction_tp = CompactionType::FtsCleanup(FtsCleanupUpdate {
            l1_file_ids: vec![123],
            l2_file_ids: vec![],
        });
        let started = tokio::time::Instant::now();
        (client.compact(req).await, started.elapsed())
    }

    fn assert_between(elapsed: Duration, min_secs: u64, max_secs: u64) {
        let range = Duration::from_secs(min_secs)..=Duration::from_secs(max_secs);
        assert!(range.contains(&elapsed), "{:?}", elapsed);
    }

    #[rstest]
    #[case::short_outage(true, 30)]
    #[case::outage_beyond_usual_retries_without_fallback(false, 120)]
    fn test_compaction_uses_worker_again_after_outage(
        #[case] allow_fallback_local: bool,
        #[case] outage_secs: u64,
    ) {
        with_unreachable_compactor(allow_fallback_local, |client, url, listener| async move {
            let (result, elapsed) = tokio::join!(timed_compact(&client), async {
                tokio::time::sleep(Duration::from_secs(outage_secs)).await;
                assert_eq!(client.get_remote_compactors(), [url.as_str()]);
                spawn_compactor(listener, 0);
            })
            .0;
            assert_eq!(result.unwrap().shard_id, 42);
            // A failing attempt and its backoff can still be under way.
            assert_between(elapsed, outage_secs, outage_secs + 21);
            assert_eq!(client.get_remote_compactors(), [url]);
        });
    }

    // Runs jobs one after another until `done`, and returns the start of those
    // that first tried an unreachable worker.
    async fn compact_until(
        client: &CompactionClient,
        done: impl Fn() -> bool,
    ) -> Vec<tokio::time::Instant> {
        let mut delayed = vec![];
        while !done() {
            let started = tokio::time::Instant::now();
            let (result, elapsed) = timed_compact(client).await;
            assert_eq!(result.unwrap().shard_id, 42);
            if elapsed >= REMOTE_COMPACTOR_CONNECT_TIMEOUT {
                // The next attempt used the other worker.
                assert_between(elapsed, 11, 13);
                delayed.push(started);
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        delayed
    }

    #[rstest]
    fn test_only_probes_try_unreachable_worker_while_another_is_available(
        #[values(1, 8)] parallel_jobs: usize,
        #[values(false, true)] recovers: bool,
    ) {
        with_unreachable_compactor(true, |client, url, listener| async move {
            let worker = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let worker_url = format!("http://{}/compact", worker.local_addr().unwrap());
            assert!(client.add_remote_compactor(worker_url.clone()));
            spawn_compactor(worker, 0);
            let run_jobs = async |done: &dyn Fn() -> bool| {
                let jobs = (0..parallel_jobs).map(|_| compact_until(&client, done));
                let mut delayed = futures::future::join_all(jobs).await.concat();
                delayed.sort();
                delayed
            };

            let outage = tokio::time::Instant::now();
            let outage_limit = if recovers {
                Duration::from_secs(200)
            } else {
                UNREACHABLE_LIMIT + Duration::from_secs(60)
            };
            let delayed = run_jobs(&|| {
                client.get_remote_compactors().len() == 1 || outage.elapsed() >= outage_limit
            })
            .await;
            // Jobs that start together before the first failure can all meet the worker.
            let probes: Vec<_> = delayed
                .into_iter()
                .filter(|started| started.duration_since(outage) > Duration::from_secs(10))
                .collect();
            for pair in probes.windows(2) {
                assert_between(pair[1] - pair[0], 30, 45);
            }
            if !recovers {
                assert!(outage.elapsed() >= UNREACHABLE_LIMIT);
                assert!(probes.len() >= 9, "{:?}", probes);
                assert_eq!(client.get_remote_compactors(), [worker_url]);
                return;
            }

            // After a probe has reached the worker, it gets every second job again.
            assert!(probes.len() >= 4, "{:?}", probes);
            assert_eq!(client.get_remote_compactors(), [url, worker_url]);
            let requests = spawn_compactor(listener, 0);
            let recovery = tokio::time::Instant::now();
            run_jobs(&|| requests.load(Ordering::Relaxed) > 0).await;
            assert_between(recovery.elapsed(), 0, 45);
            requests.store(0, Ordering::Relaxed);
            for _ in 0..10 {
                assert_eq!(timed_compact(&client).await.0.unwrap().shard_id, 42);
            }
            assert_eq!(requests.load(Ordering::Relaxed), 5);
        });
    }

    #[rstest]
    #[case::dropped_packets(false, None)]
    #[case::dropped_packets_until_recovery(false, Some(200))]
    #[case::no_route(true, None)]
    fn test_compaction_falls_back_after_one_attempt_in_long_outage(
        #[case] no_route: bool,
        #[case] recovers_after_secs: Option<u64>,
    ) {
        with_unreachable_compactor(true, |client, url, listener| async move {
            // One attempt takes 10 s with dropped packets, and no time without a route.
            let (attempt_secs, first_job_secs) = if no_route {
                assert!(client.remove_registered_compactor(&url));
                assert!(client.add_remote_compactor(NO_ROUTE_URL.into()));
                (0, (17, 35))
            } else {
                (10, (77, 96))
            };
            let outage = tokio::time::Instant::now();
            let recovers_after = recovers_after_secs.map(Duration::from_secs);
            while !client.get_remote_compactors().is_empty()
                && recovers_after.is_none_or(|limit| outage.elapsed() < limit)
            {
                let started = outage.elapsed();
                let (result, elapsed) = timed_compact(&client).await;
                assert_eq!(
                    result.unwrap().get_fts_update().get_l1_remove_files(),
                    &[123]
                );
                if started.is_zero() {
                    assert_between(elapsed, first_job_secs.0, first_job_secs.1);
                } else if started >= LOCAL_FALLBACK_AFTER {
                    assert_between(elapsed, attempt_secs, attempt_secs + 1);
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            if recovers_after.is_some() {
                assert_eq!(client.get_remote_compactors(), [url]);
                spawn_compactor(listener, 0);
                // Lets the server empty the full accept queue.
                tokio::time::sleep(Duration::from_secs(1)).await;
                let (result, elapsed) = timed_compact(&client).await;
                assert_eq!(result.unwrap().shard_id, 42);
                assert_between(elapsed, 0, 1);
            } else {
                assert!(outage.elapsed() >= UNREACHABLE_LIMIT);
                drop(listener);
            }
        });
    }

    #[test]
    fn test_other_errors_do_not_extend_unreachable_limit() {
        with_unreachable_compactor(false, |client, url, _listener| async move {
            assert!(client.remove_registered_compactor(&url));
            assert!(client.set_configured_compactor(NO_ROUTE_URL.into()));
            let worker = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let worker_url = format!("http://{}/compact", worker.local_addr().unwrap());
            let requests = spawn_compactor(worker, usize::MAX);
            // Shortly before the limit, a worker registers and fails three times, which
            // removes it again.
            let ((result, elapsed), _) = tokio::join!(timed_compact(&client), async {
                tokio::time::sleep(Duration::from_secs(380)).await;
                assert!(client.add_remote_compactor(worker_url));
            });
            assert!(matches!(result, Err(FallbackLocalCompactorDisabled)));
            assert_eq!(requests.load(Ordering::Relaxed), 3);
            assert_eq!(client.get_remote_compactors(), [NO_ROUTE_URL]);
            assert_between(elapsed, 420, 441);
        });
    }

    #[test]
    fn test_unreachable_worker_does_not_count_against_next_worker() {
        with_unreachable_compactor(true, |client, url, listener| async move {
            // Refuses connections once dropped.
            let _listener = listener;
            let worker = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let worker_url = format!("http://{}/compact", worker.local_addr().unwrap());
            spawn_compactor(worker, 1);
            // The other worker registers during the second attempt, so that its only
            // failure is the third one of the job.
            let (result, _) = tokio::join!(timed_compact(&client), async {
                tokio::time::sleep(Duration::from_secs(15)).await;
                assert!(client.add_remote_compactor(worker_url.clone()));
            })
            .0;
            assert_eq!(result.unwrap().shard_id, 42);
            assert_eq!(client.get_remote_compactors(), [url, worker_url]);
        });
    }

    // Linux has no route for a TCP connect to a multicast address, so every attempt
    // fails at once and only the backoff takes time.
    const NO_ROUTE_URL: &str = "http://224.0.0.1:1/compact";

    #[rstest]
    #[case::fallback_after_usual_retries(true, 17, 35)]
    #[case::no_fallback_until_limit(false, 420, 431)]
    fn test_compaction_backs_off_when_worker_has_no_route(
        #[case] allow_fallback_local: bool,
        #[case] min_secs: u64,
        #[case] max_secs: u64,
    ) {
        with_unreachable_compactor(allow_fallback_local, |client, url, _listener| async move {
            assert!(client.remove_registered_compactor(&url));
            assert!(client.add_remote_compactor(NO_ROUTE_URL.into()));
            let (result, elapsed) = timed_compact(&client).await;
            assert_eq!(result.is_ok(), allow_fallback_local, "{:?}", result);
            assert_between(elapsed, min_secs, max_secs);
            assert_eq!(
                client.get_remote_compactors().is_empty(),
                !allow_fallback_local
            );
        });
    }

    #[rstest]
    fn test_compaction_without_fallback_stops_retrying_at_limit(
        #[values(false, true)] configured: bool,
    ) {
        with_unreachable_compactor(false, |client, url, listener| async move {
            // Refuses connections once dropped.
            let _listener = listener;
            if configured {
                assert!(client.set_configured_compactor(url.clone()));
            }
            let (result, elapsed) = timed_compact(&client).await;
            assert!(matches!(result, Err(FallbackLocalCompactorDisabled)));
            let limit = UNREACHABLE_LIMIT.as_secs();
            assert_between(elapsed, limit, limit + 21);
            // Only a registration ends together with the retries.
            assert_eq!(client.get_remote_compactors().len(), configured as usize);
        });
    }

    #[test]
    fn test_connected_request_restarts_unreachable_clock() {
        with_unreachable_compactor(true, |client, url, _listener| async move {
            let worker = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = {
                assert!(client.remove_registered_compactor(&url));
                format!("http://{}/compact", worker.local_addr().unwrap())
            };
            assert!(client.add_remote_compactor(url.clone()));
            let fail_attempt = || async {
                let started = tokio::time::Instant::now();
                tokio::time::sleep(REMOTE_COMPACTOR_CONNECT_TIMEOUT).await;
                client.record_remote_unreachable(&url, started);
            };
            fail_attempt().await;
            fail_attempt().await;
            tokio::time::sleep(UNREACHABLE_LIMIT).await;

            // The worker accepts a request and computes, while others fail to connect.
            let req = empty_compaction_request();
            tokio::select! {
                result = client.remote_compact(&req, &url) => panic!("{:?}", result),
                _ = async {
                    let _peer = worker.accept().await.unwrap();
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    fail_attempt().await;
                } => {}
            }
            assert_eq!(client.get_remote_compactors(), [url.as_str()]);
        });
    }

    #[test]
    fn test_remote_compact_limits_name_resolution() {
        let (engine, _apply_tx) = crate::test_engine::new_test_engine();
        let client = &engine.comp_client;
        let url = "http://localhost:1/compact";
        assert!(client.add_remote_compactor(url.to_owned()));

        // Occupy the only thread that can resolve names.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let (_release, blocked) = std::sync::mpsc::channel::<()>();
        runtime.spawn_blocking(move || blocked.recv());

        let result = runtime.block_on(async {
            tokio::time::timeout(
                REMOTE_COMPACTOR_CONNECT_TIMEOUT * 2,
                client.remote_compact(&empty_compaction_request(), url),
            )
            .await
            .unwrap()
        });
        // Unlike a removal, this error is retried with a backoff and counted.
        assert!(
            matches!(result, Err(RemoteCompactorUnreachable(_))),
            "{:?}",
            result
        );
    }

    #[test]
    fn test_compaction_client_sets_connection_options() {
        let (engine, _apply_tx) = crate::test_engine::new_test_engine();
        let client = &engine.comp_client;
        engine.fs.get_runtime().block_on(async {
            // Without the deadline of `remote_compact`, only the connector can end a
            // stalled connect.
            let (stalled, _queued) = stalled_listener().await;
            let uri = format!("http://{}/", stalled.local_addr().unwrap());
            tokio::time::timeout(
                REMOTE_COMPACTOR_CONNECT_TIMEOUT * 2,
                client.client.as_ref().unwrap().get(uri.parse().unwrap()),
            )
            .await
            .unwrap()
            .unwrap_err();

            // A connected request outlives the connect timeout and has TCP keepalive.
            let worker = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let worker_addr = worker.local_addr().unwrap();
            let url = format!("http://{worker_addr}/compact");
            assert!(client.add_remote_compactor(url.clone()));
            let req = empty_compaction_request();
            let request = tokio::time::timeout(
                REMOTE_COMPACTOR_CONNECT_TIMEOUT * 2,
                client.remote_compact(&req, &url),
            );
            let (result, accepted) = tokio::join!(request, async {
                let accepted = worker.accept().await.unwrap();
                #[cfg(target_os = "linux")]
                {
                    // The retransmission timer hides keepalive until all data is
                    // acknowledged.
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    let (local, remote) = (
                        format!(":{:04X}", accepted.1.port()),
                        format!(":{:04X}", worker_addr.port()),
                    );
                    let sockets = std::fs::read_to_string("/proc/net/tcp").unwrap();
                    let socket: Vec<_> = sockets
                        .lines()
                        .map(|line| line.split_whitespace().collect::<Vec<_>>())
                        .find(|socket| socket[1].ends_with(&local) && socket[2].ends_with(&remote))
                        .unwrap();
                    // Timer 2 is keepalive.
                    assert!(socket[5].starts_with("02:"), "{:?}", socket);
                }
                accepted
            });
            result.unwrap_err();
            drop(accepted);
        });
    }

    #[rstest]
    fn test_removed_compactor_stops_only_unconnected_requests(
        #[values(false, true)] registered: bool,
        #[values(false, true)] allow_fallback_local: bool,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // Shorter than both the first retry backoff and the connect timeout.
        const PROMPT: Duration = Duration::from_millis(900);
        const PENDING: Duration = Duration::from_millis(200);

        let (engine, _apply_tx) =
            crate::test_engine::new_test_engine_opt_with_custom_options(false, 4096, "", |opts| {
                opts.allow_fallback_local = allow_fallback_local
            });
        let runtime = engine.fs.get_runtime();
        runtime.block_on(async {
            let client = &engine.comp_client;
            let add = |url: &str| {
                if registered {
                    assert!(client.add_remote_compactor(url.to_owned()));
                } else {
                    assert!(client.set_configured_compactor(url.to_owned()));
                }
            };
            let remove = |url: &str| {
                if registered {
                    assert!(client.remove_registered_compactor(url));
                } else {
                    assert!(client.set_configured_compactor(String::new()));
                }
            };
            let compact = || {
                let mut req = empty_compaction_request();
                req.compaction_tp = CompactionType::FtsCleanup(FtsCleanupUpdate {
                    l1_file_ids: vec![123],
                    l2_file_ids: vec![],
                });
                Box::pin(client.compact(req))
            };

            let (stalled, _queued) = stalled_listener().await;
            let stalled_url = format!("http://{}/compact", stalled.local_addr().unwrap());

            let worker = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let worker_url = format!("http://{}/compact", worker.local_addr().unwrap());

            // Removing another address leaves the pending connect alone.
            add(&stalled_url);
            let mut task = compact();
            tokio::time::timeout(PENDING, &mut task).await.unwrap_err();
            let other = "http://other/compact";
            assert!(client.add_remote_compactor(other.to_owned()));
            assert!(client.remove_registered_compactor(other));
            tokio::time::timeout(PENDING, &mut task).await.unwrap_err();

            // Removing the last address ends the request without a backoff.
            remove(&stalled_url);
            let result = tokio::time::timeout(PROMPT, task).await.unwrap();
            if allow_fallback_local {
                let cs = result.unwrap();
                assert_eq!(cs.get_fts_update().get_l1_remove_files(), &[123]);
            } else {
                assert!(matches!(result, Err(FallbackLocalCompactorDisabled)));
            }

            // A removal between route selection and the connect is seen.
            let result = tokio::time::timeout(
                PROMPT,
                client.remote_compact(&empty_compaction_request(), &stalled_url),
            )
            .await
            .unwrap();
            assert!(matches!(result, Err(RemoteCompactorRemoved(_))));

            // The address works again once added back, and its removal reselects the
            // worker.
            add(&stalled_url);
            let mut task = compact();
            tokio::time::timeout(PENDING, &mut task).await.unwrap_err();
            remove(&stalled_url);
            add(&worker_url);
            let receive = async {
                let (mut peer, _) = worker.accept().await.unwrap();
                assert!(peer.read(&mut [0; 512]).await.unwrap() > 0);
                peer
            };
            let mut peer = tokio::time::timeout(PROMPT, async {
                tokio::select! {
                    peer = receive => peer,
                    result = &mut task => panic!("finished without the worker: {:?}", result),
                }
            })
            .await
            .unwrap();

            // Removing the address of a connected request lets the worker finish.
            remove(&worker_url);
            tokio::time::timeout(PENDING, &mut task).await.unwrap_err();
            let mut cs = pb::ChangeSet::new();
            cs.set_shard_id(42);
            let body = cs.write_to_bytes().unwrap();
            let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n", body.len());
            peer.write_all(head.as_bytes()).await.unwrap();
            peer.write_all(&body).await.unwrap();
            let cs = tokio::time::timeout(PROMPT, task).await.unwrap().unwrap();
            assert_eq!(cs.shard_id, 42);
        });
    }

    fn empty_compaction_request() -> CompactionRequest {
        CompactionRequest {
            engine_id: 1,
            shard_id: 1,
            shard_ver: 1,
            outer_start: vec![],
            outer_end: GLOBAL_SHARD_END_KEY.to_vec(),
            inner_key_off: 0,
            file_ids: (1000..1016).collect(),
            compaction_tp: CompactionType::Unknown,
            compactor_version: CURRENT_COMPACTOR_VERSION,
            gc_safe_point: 0,
            exported_encryption_key: vec![],
            exported_encryption_meta: vec![],
            input_size: 0,
            input_files: HashMap::new(),
            min_blob_size: None,
            blob_id_map: HashMap::new(),
        }
    }

    /// How a test input SST is written: compression and, optionally, the
    /// encryption key its data blocks are encrypted with.
    #[derive(Clone, Default)]
    struct SstInputFormat {
        compression: u8,
        encryption_key: Option<EncryptionKey>,
    }

    /// Builds one WRITE_CF SST on `fs` and attaches it to `req`. Keys are
    /// `(first_row + i) * 2 + key_base` for i in 0..2000, several blocks
    /// worth, so a segment read crosses segment boundaries. `versions > 1`
    /// adds older versions per key, which populates the old region.
    async fn build_sst_input(
        req: &mut CompactionRequest,
        fs: &Arc<dyn dfs::Dfs>,
        file_id: u64,
        level: usize,
        key_base: usize,
        first_row: usize,
        versions: u64,
        format: &SstInputFormat,
    ) {
        let mut builder = sstable::Builder::new(
            file_id,
            4096,
            format.compression,
            0,
            ChecksumType::default(),
            format.encryption_key.clone(),
        );
        for i in 0..2000 {
            let key = format!("{:08}", (first_row + i) * 2 + key_base);
            for version in (1..=versions).rev() {
                let payload = format!("{key}-{version}");
                let value_buf = Value::encode_buf(0u8, &[0], version, payload.as_bytes());
                let value = Value::decode(value_buf.as_slice());
                builder
                    .add(InnerKey::from_inner_buf(key.as_bytes()), &value, None)
                    .unwrap();
            }
        }
        let mut buf = Vec::with_capacity(builder.estimated_size());
        let res = builder.finish(0, &mut buf).unwrap();
        let data = Bytes::from(buf);
        req.input_size += data.len() as u64;
        fs.create(file_id, data, dfs::Options::default())
            .await
            .unwrap();
        req.input_files.insert(
            file_id,
            FileMeta {
                cf: WRITE_CF as i8,
                level: level as u8,
                file_type: FileType::Sst,
                smallest: Bytes::copy_from_slice(&res.smallest),
                biggest: Bytes::copy_from_slice(&res.biggest),
                l0_size: 0,
                table_meta_off: res.meta_offset,
                snap_version: None,
            },
        );
    }

    /// Builds `files_per_level` disjoint L1 and L2 SSTs on `fs` and returns an
    /// L1Plus request that merges them down to L2 with `input_files` attached.
    async fn l1_plus_request_over(
        fs: &Arc<dyn dfs::Dfs>,
        files_per_level: usize,
        versions: u64,
        format: &SstInputFormat,
    ) -> CompactionRequest {
        let mut req = empty_compaction_request();
        let mut upper = vec![];
        let mut lower = vec![];
        for file_index in 0..files_per_level {
            let first_row = file_index * 2000;
            // L1 holds even keys and L2 odd keys, so the two levels interleave.
            let upper_id = 11 + file_index as u64 * 2;
            let lower_id = upper_id + 1;
            build_sst_input(&mut req, fs, upper_id, 1, 0, first_row, versions, format).await;
            build_sst_input(&mut req, fs, lower_id, 2, 1, first_row, versions, format).await;
            upper.push(upper_id);
            lower.push(lower_id);
        }

        req.compaction_tp = CompactionType::L1Plus(L1PlusCompaction {
            cf: WRITE_CF as isize,
            level: 1,
            gc_safe_point: 0,
            keep_latest_obsolete_tombstone: false,
            upper_level: upper,
            lower_level: lower,
            sst_config: TableBuilderOptions::default(),
            metrics_type: "l1_plus".to_string(),
            bt_config: None,
        });
        req
    }

    struct SeqIdAllocator(AtomicU64);

    #[async_trait]
    impl IdAllocator for SeqIdAllocator {
        fn alloc_id(&self, count: usize) -> Result<Vec<u64>> {
            let start = self.0.fetch_add(count as u64, Ordering::SeqCst);
            Ok((start..start + count as u64).collect())
        }
        async fn alloc_id_async(&self, count: usize) -> Result<Vec<u64>> {
            self.alloc_id(count)
        }
    }

    /// Small enough that the fixtures span several segments per file.
    const TEST_SEGMENT_SIZE: u64 = 4096;

    /// Opens `req`'s streamed inputs the way the worker does, and asserts the
    /// open really downloaded meta tails. Without that the equivalence tests
    /// below could pass because both arms read whole files: a `FileMeta` that
    /// fails `can_use_ia` routes silently to `InMemFile`, and the entries would
    /// of course match.
    async fn open_inputs_for_test(
        fs: &Arc<dyn dfs::Dfs>,
        req: &CompactionRequest,
    ) -> StreamedInputs {
        let meta_downloads_before = ENGINE_COMPACTION_STREAMING_META_SECONDS.get_sample_count();
        let inputs = open_inputs(
            &new_segment_fetcher_for_test(fs.clone()),
            TEST_SEGMENT_SIZE,
            req,
            dfs::Options::default().with_shard(req.shard_id, req.shard_ver),
        )
        .await
        .unwrap()
        .expect("every input was just built with old_kv_size");
        assert!(
            ENGINE_COMPACTION_STREAMING_META_SECONDS.get_sample_count() > meta_downloads_before,
            "the streamed arm never downloaded a meta tail, so no segment read happened"
        );
        inputs
    }

    fn compaction_ctx(
        req: CompactionRequest,
        fs: Arc<dyn dfs::Dfs>,
        streamed_inputs: Option<StreamedInputs>,
    ) -> CompactionCtx {
        CompactionCtx {
            req: Arc::new(req),
            dfs: fs,
            compression_lvl: 0,
            checksum_type: ChecksumType::default(),
            // Output ids start above every input id the tests use.
            id_allocator: Arc::new(SeqIdAllocator(AtomicU64::new(5000))),
            encryption_key: None,
            local_dirs: vec![],
            for_restore: false,
            columnar_meta_cache: ColumnarMetaCache::new(0),
            streamed_inputs,
            max_inflight_upload_size: DEFAULT_MAX_INFLIGHT_UPLOAD_SIZE,
        }
    }

    /// One streamable lower-level input, so the per-level walk in
    /// `estimated_peak_memory` has a level to find. A `Default` payload has no
    /// levels at all and could never be streamed, which would make the
    /// comparison vacuous.
    fn l1_plus_request(input_size: u64, with_meta: bool) -> CompactionRequest {
        let mut req = CompactionRequest {
            input_size,
            compaction_tp: CompactionType::L1Plus(L1PlusCompaction {
                cf: WRITE_CF as isize,
                level: 2,
                lower_level: vec![1],
                ..Default::default()
            }),
            ..Default::default()
        };
        if with_meta {
            req.input_files.insert(
                1,
                FileMeta {
                    cf: WRITE_CF as i8,
                    level: 3,
                    table_meta_off: input_size as u32,
                    ..Default::default()
                },
            );
        }
        req
    }

    /// One `S` with nothing measured: the rotation target alone. The
    /// reservation counts two of these, the builder's and the copy waiting on
    /// upload room.
    fn sst_output_floor() -> u64 {
        TableBuilderOptions::default().max_table_size as u64
    }

    /// `B` with nothing measured.
    fn blob_output_floor() -> u64 {
        BlobTableBuildOptions::default().max_blob_table_size as u64
    }

    /// A request without streamed inputs reads every input whole, as before
    /// streaming, so it reserves what it always did. That 2x is also the
    /// slack that absorbs an old-version block far larger than its
    /// compressed input.
    #[test]
    fn test_estimated_peak_memory_without_streamed_inputs_reserves_double_input() {
        let cap = DEFAULT_MAX_INFLIGHT_UPLOAD_SIZE;
        for input in [1, ReadableSize::mb(8).0, ReadableSize::gb(1).0] {
            assert_eq!(
                l1_plus_request(input, true).estimated_peak_memory(cap, None),
                input * 2
            );
        }
    }

    /// One WRITE_CF SST on `fs` holding `versions` versions of a single key
    /// with `value_len`-byte values, attached to `req` at `level`. With
    /// `as_blob_refs` every version is a blob ref, so its old region is a blob
    /// history; otherwise it is an inline history of a compressible value.
    async fn build_one_key_history_input(
        req: &mut CompactionRequest,
        fs: &Arc<dyn dfs::Dfs>,
        file_id: u64,
        level: usize,
        versions: u64,
        value_len: usize,
        as_blob_refs: bool,
    ) {
        let key = format!("{:08}", file_id);
        let mut builder = sstable::Builder::new(
            file_id,
            4096,
            LZ4_COMPRESSION,
            0,
            ChecksumType::default(),
            None,
        );
        for version in (1..=versions).rev() {
            let value_buf = Value::encode_buf(0u8, &[0], version, &vec![b'x'; value_len]);
            let mut value = Value::decode(value_buf.as_slice());
            let blob_ref = as_blob_refs.then(|| {
                value.set_blob_ref();
                BlobRef::new(7, 0, value_len as u32, value_len as u32)
            });
            builder
                .add(InnerKey::from_inner_buf(key.as_bytes()), &value, blob_ref)
                .unwrap();
        }
        let mut buf = Vec::with_capacity(builder.estimated_size());
        let res = builder.finish(0, &mut buf).unwrap();
        let data = Bytes::from(buf);
        req.input_size += data.len() as u64;
        fs.create(file_id, data, dfs::Options::default())
            .await
            .unwrap();
        req.input_files.insert(
            file_id,
            FileMeta {
                cf: WRITE_CF as i8,
                level: level as u8,
                file_type: FileType::Sst,
                smallest: Bytes::copy_from_slice(&res.smallest),
                biggest: Bytes::copy_from_slice(&res.biggest),
                table_meta_off: res.meta_offset,
                ..Default::default()
            },
        );
    }

    /// With blob on, a large value lives in a blob table, but a hot row of
    /// small values, such as a counter, stays inline and piles up versions.
    /// Blob refs of other keys in the request must not cut what that history
    /// takes: the output builder holds it uncompressed. It compresses far
    /// below `input_size * 2`, so only its own figure covers it.
    #[test]
    fn test_estimated_peak_memory_keeps_an_inline_history_beside_blob_refs() {
        const BLOB_VERSIONS: u64 = 200;
        const BLOB_VALUE_LEN: usize = 64 * 1024;
        const HOT_ROW_VERSIONS: u64 = 50_000;
        const HOT_ROW_VALUE_LEN: usize = 256;
        let min_blob_size = BlobTableBuildOptions::default().min_blob_size as usize;
        assert!(BLOB_VALUE_LEN >= min_blob_size && HOT_ROW_VALUE_LEN < min_blob_size);
        let _serial = metrics_test_lock();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let fs: Arc<dyn dfs::Dfs> = Arc::new(InMemFs::new());
        rt.block_on(async {
            let mut req = empty_compaction_request();
            let (blob_versions, blob_len) = (BLOB_VERSIONS, BLOB_VALUE_LEN);
            build_one_key_history_input(&mut req, &fs, 21, 1, blob_versions, blob_len, true).await;
            let (hot_versions, hot_len) = (HOT_ROW_VERSIONS, HOT_ROW_VALUE_LEN);
            build_one_key_history_input(&mut req, &fs, 22, 2, hot_versions, hot_len, false).await;
            req.compaction_tp = CompactionType::L1Plus(L1PlusCompaction {
                cf: WRITE_CF as isize,
                level: 1,
                gc_safe_point: 0,
                keep_latest_obsolete_tombstone: false,
                upper_level: vec![21],
                lower_level: vec![22],
                sst_config: TableBuilderOptions::default(),
                metrics_type: "l1_plus".to_string(),
                bt_config: None,
            });
            let inline_history = (HOT_ROW_VERSIONS - 1) * HOT_ROW_VALUE_LEN as u64;
            assert!(
                req.input_size * 2 < inline_history,
                "the fixture must compress the history below 2x input"
            );

            let inputs = open_inputs_for_test(&fs, &req).await;
            let estimate =
                req.estimated_peak_memory(DEFAULT_MAX_INFLIGHT_UPLOAD_SIZE, Some(&inputs));
            // The builder's entries and the block built from them.
            assert!(
                estimate >= 2 * inline_history,
                "estimate {} does not cover the inline history {} twice",
                estimate,
                inline_history
            );
        });
    }

    /// Only the levels a compaction reads by segment leave the whole-read term,
    /// and an id with no `FileMeta` or an unstreamable one stays in it.
    /// Inputs read whole count twice: resident, and once more in the output
    /// builder, which holds a key's versions from every input until the key
    /// ends.
    #[test]
    fn test_estimated_peak_memory_charges_whole_read_inputs_twice() {
        let cap = DEFAULT_MAX_INFLIGHT_UPLOAD_SIZE;
        let input = ReadableSize::mb(256).0;
        let s = sst_output_floor();
        let sst_meta = |level: u8, data: u64| FileMeta {
            cf: WRITE_CF as i8,
            level,
            table_meta_off: data as u32,
            ..Default::default()
        };

        // L0: the L1 side is read by segment, the L0 tables are read whole.
        let l1_size = ReadableSize::mb(32).0;
        let mut req = CompactionRequest {
            input_size: input,
            compaction_tp: CompactionType::L0(L0Compaction {
                l0_tables: vec![1],
                multi_cf_l1_tables: vec![vec![2], vec![], vec![]],
                ..Default::default()
            }),
            ..Default::default()
        };
        req.input_files.insert(2, sst_meta(1, l1_size));
        let expected_l0 = 2 * (input - l1_size) + 2 * s + cap.max(s);
        assert_eq!(
            req.estimated_peak_memory(cap, Some(&StreamedInputs::unmeasured())),
            expected_l0
        );
        if let CompactionType::L0(c) = &mut req.compaction_tp {
            c.multi_cf_l1_tables[0].push(9);
            c.multi_cf_l1_tables[1].push(10);
        }
        // LOCK_CF is never streamed.
        req.input_files.insert(
            10,
            FileMeta {
                cf: LOCK_CF as i8,
                level: 1,
                table_meta_off: 64,
                ..Default::default()
            },
        );
        assert_eq!(
            req.estimated_peak_memory(cap, Some(&StreamedInputs::unmeasured())),
            expected_l0,
            "an id with no meta and an unstreamable one must subtract nothing"
        );

        // Major: the ln levels and the blob tables are streamed inputs, the L0 tables
        // are not.
        let mut req = CompactionRequest {
            input_size: input,
            compaction_tp: CompactionType::Major(MajorCompaction {
                l0_tables: vec![1],
                ln_tables: HashMap::from([(WRITE_CF, vec![(2, vec![3])])]),
                blob_tables: vec![4],
                bt_config: Some(BlobTableBuildOptions::default()),
                ..Default::default()
            }),
            ..Default::default()
        };
        req.input_files
            .insert(3, sst_meta(2, ReadableSize::mb(16).0));
        req.input_files.insert(
            4,
            FileMeta {
                cf: -1,
                file_type: FileType::Blob,
                table_meta_off: ReadableSize::mb(8).0 as u32,
                ..Default::default()
            },
        );
        let b = blob_output_floor();
        assert_eq!(
            req.estimated_peak_memory(cap, Some(&StreamedInputs::unmeasured())),
            2 * (input - ReadableSize::mb(24).0) + 2 * s + b + cap.max(s.max(b))
        );
    }

    /// The shapes with no `sst_config` have no source for `S` and `B`, keep
    /// their own upload channels, and `ColumnarMajor` sets `input_size = 1` as
    /// a sentinel that any formula would collapse to a constant.
    #[test]
    fn test_estimated_peak_memory_falls_back_to_double_input_without_sst_config() {
        let cap = DEFAULT_MAX_INFLIGHT_UPLOAD_SIZE;
        let input = ReadableSize::mb(64).0;
        for compaction_tp in shapes_without_sst_config() {
            let mut req = CompactionRequest {
                input_size: input,
                compaction_tp,
                ..Default::default()
            };
            // An input that would otherwise be a streamed input changes nothing here.
            req.input_files.insert(
                5,
                FileMeta {
                    cf: WRITE_CF as i8,
                    level: 1,
                    table_meta_off: ReadableSize::mb(32).0 as u32,
                    ..Default::default()
                },
            );
            assert_eq!(
                req.estimated_peak_memory(cap, Some(&StreamedInputs::unmeasured())),
                input * 2,
                "{:?}",
                req.compaction_tp
            );
        }
    }

    /// Every `CompactionType` that carries no `sst_config`.
    fn shapes_without_sst_config() -> Vec<CompactionType> {
        vec![
            CompactionType::Unknown,
            CompactionType::InPlaceWithColumnar(Default::default()),
            CompactionType::Columnar(Default::default()),
            CompactionType::ColumnarMajor(Default::default()),
            CompactionType::VectorIndex(Default::default()),
            CompactionType::FtsCreateL0(Default::default()),
            CompactionType::FtsAddIndex(Default::default()),
            CompactionType::FtsCompactL0(Default::default()),
            CompactionType::FtsCompactL2(Default::default()),
            CompactionType::FtsCleanup(Default::default()),
        ]
    }

    /// A streaming request has a constant floor: even a one-byte input reserves
    /// 96 MiB of output terms. A pod whose limiter cap sits below that floor
    /// 503s every streaming compaction forever, because `MemoryLimiter` refuses
    /// a request larger than its cap outright.
    #[test]
    fn test_estimated_peak_memory_floor_fits_the_smallest_pod_budget() {
        use tikv_util::memory::MemoryLimiter;

        let floor = l1_plus_request(1, true).estimated_peak_memory(
            DEFAULT_MAX_INFLIGHT_UPLOAD_SIZE,
            Some(&StreamedInputs::unmeasured()),
        );
        assert_eq!(
            floor,
            2 * sst_output_floor() + DEFAULT_MAX_INFLIGHT_UPLOAD_SIZE,
            "the one input byte is read by segment, so only the output terms are left"
        );
        assert_eq!(floor, ReadableSize::mb(96).0);
        // Well under the smallest worker pod we run.
        let limiter = MemoryLimiter::new(ReadableSize::gb(1).0, None);
        limiter
            .acquire(floor)
            .expect("a floor above the limiter cap rejects every compaction forever");
    }

    /// Reads every entry of an output SST, so two compactions can be compared
    /// on what they produced rather than on their bytes.
    async fn dump_sst(fs: &Arc<dyn dfs::Dfs>, id: u64) -> Vec<(Vec<u8>, u64, Vec<u8>)> {
        dump_encrypted_sst(fs, id, EncryptionState::Disabled).await
    }

    async fn dump_encrypted_sst(
        fs: &Arc<dyn dfs::Dfs>,
        id: u64,
        encryption: EncryptionState,
    ) -> Vec<(Vec<u8>, u64, Vec<u8>)> {
        let data = fs.read_file(id, dfs::Options::default()).await.unwrap();
        let file = Arc::new(InMemFile::new(id, data)) as Arc<dyn File>;
        let t = sstable::SsTable::new(file, BlockCache::None, encryption).unwrap();
        let mut it = t.new_iterator(false, false);
        let mut out = vec![];
        it.rewind().unwrap();
        while it.valid() {
            let v = it.value();
            out.push((it.key().deref().to_vec(), v.version, v.get_value().to_vec()));
            it.next_all_version().unwrap();
        }
        out
    }

    /// A file written before `old_kv_size` has no ratio for its old blocks, so
    /// the whole request falls back to whole reads and `input_size * 2`. The
    /// legacy file is built without the property: state-equivalent only.
    #[test]
    fn test_open_inputs_falls_back_to_whole_reads_without_old_kv_size() {
        use crate::table::sstable::test_util::new_table_builder_for_test;

        let _serial = metrics_test_lock();
        let rt = tokio::runtime::Runtime::new().unwrap();
        let fs: Arc<dyn dfs::Dfs> = Arc::new(InMemFs::new());
        rt.block_on(async {
            async fn open(
                fs: &Arc<dyn dfs::Dfs>,
                req: &CompactionRequest,
            ) -> Option<StreamedInputs> {
                let fetcher = new_segment_fetcher_for_test(fs.clone());
                open_inputs(&fetcher, TEST_SEGMENT_SIZE, req, dfs::Options::default())
                    .await
                    .unwrap()
            }
            let mut req = l1_plus_request_over(&fs, 1, 2, &SstInputFormat::default()).await;
            assert!(
                open(&fs, &req).await.is_some(),
                "inputs that carry old_kv_size are read by segment"
            );

            // Rewrite the lower input the way a binary older than the property did.
            let lower_id = 12;
            let mut builder = new_table_builder_for_test(lower_id);
            builder.skip_old_kv_size();
            for version in [2u64, 1] {
                let value_buf = Value::encode_buf(0u8, &[0], version, b"v");
                builder
                    .add(
                        InnerKey::from_inner_buf(b"00000001"),
                        &Value::decode(value_buf.as_slice()),
                        None,
                    )
                    .unwrap();
            }
            let mut buf = Vec::with_capacity(builder.estimated_size());
            let res = builder.finish(0, &mut buf).unwrap();
            fs.create(lower_id, Bytes::from(buf), dfs::Options::default())
                .await
                .unwrap();
            let lower_meta = req.input_files.get_mut(&lower_id).unwrap();
            lower_meta.table_meta_off = res.meta_offset;
            lower_meta.smallest = Bytes::copy_from_slice(&res.smallest);
            lower_meta.biggest = Bytes::copy_from_slice(&res.biggest);

            assert!(
                open(&fs, &req).await.is_none(),
                "an input without old_kv_size must send the request to whole reads"
            );
        });
    }

    // Compare entries, not bytes: an SST's filter is not byte-reproducible even
    // across two runs of the same whole-file path.
    #[rstest]
    #[case::one_file_per_level(1, 1, NO_COMPRESSION, false)]
    #[case::multi_file_level(2, 1, NO_COMPRESSION, false)]
    #[case::old_region(1, 2, NO_COMPRESSION, false)]
    // Production L1+ files are compressed, and their old regions span files.
    #[case::lz4_multi_file_old_region(2, 2, LZ4_COMPRESSION, false)]
    // Encrypted blocks are decrypted by their file offset, which a segment read
    // must hand back unchanged.
    #[case::encrypted_lz4_old_region(2, 2, LZ4_COMPRESSION, true)]
    fn test_streamed_l1_plus_compaction_matches_whole_read(
        #[case] files_per_level: usize,
        #[case] versions: u64,
        #[case] compression: u8,
        #[case] encrypted: bool,
    ) {
        let _serial = metrics_test_lock();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        // Owned by the test fn, not the async block: `InMemFs` owns a runtime
        // and dropping one inside `block_on` panics.
        let whole_read_fs: Arc<dyn dfs::Dfs> = Arc::new(InMemFs::new());
        let streamed_fs: Arc<dyn dfs::Dfs> = Arc::new(InMemFs::new());
        rt.block_on(async {
            let encryption_key = encrypted.then(|| {
                EncryptionKey::new(
                    b"cipher".to_vec(),
                    b"plain".to_vec(),
                    cloud_encryption::KEY_TYPE_AES_256_CTR_LEGACY,
                )
            });
            let format = SstInputFormat {
                compression,
                encryption_key: encryption_key.clone(),
            };
            let whole_read_req =
                l1_plus_request_over(&whole_read_fs, files_per_level, versions, &format).await;
            let streamed_req =
                l1_plus_request_over(&streamed_fs, files_per_level, versions, &format).await;

            let mut whole_read_ctx = compaction_ctx(whole_read_req, whole_read_fs.clone(), None);
            whole_read_ctx.encryption_key = encryption_key.clone();
            let whole_read_cs = local_compact(&whole_read_ctx).await.unwrap();
            let streamed_inputs = open_inputs_for_test(&streamed_fs, &streamed_req).await;
            let mut streamed_ctx =
                compaction_ctx(streamed_req, streamed_fs.clone(), Some(streamed_inputs));
            streamed_ctx.encryption_key = encryption_key.clone();
            let streamed_cs = local_compact(&streamed_ctx).await.unwrap();
            let encryption = || {
                encryption_key
                    .clone()
                    .map_or(EncryptionState::Disabled, EncryptionState::Ready)
            };

            let whole_read_creates = whole_read_cs.get_compaction().get_table_creates();
            let streamed_creates = streamed_cs.get_compaction().get_table_creates();
            assert!(
                !whole_read_creates.is_empty(),
                "compaction produced no output"
            );
            assert_eq!(
                whole_read_creates.len(),
                streamed_creates.len(),
                "different number of output ssts"
            );

            let mut total_entries = 0;
            for (whole_read_create, streamed_create) in
                whole_read_creates.iter().zip(streamed_creates)
            {
                assert_eq!(whole_read_create.get_id(), streamed_create.get_id());
                assert_eq!(whole_read_create.get_level(), streamed_create.get_level());
                assert_eq!(
                    whole_read_create.get_smallest(),
                    streamed_create.get_smallest()
                );
                assert_eq!(
                    whole_read_create.get_biggest(),
                    streamed_create.get_biggest()
                );
                let whole_read_entries =
                    dump_encrypted_sst(&whole_read_fs, whole_read_create.get_id(), encryption())
                        .await;
                let streamed_entries =
                    dump_encrypted_sst(&streamed_fs, streamed_create.get_id(), encryption()).await;
                assert_eq!(
                    whole_read_entries.len(),
                    streamed_entries.len(),
                    "sst {} entry count differs",
                    whole_read_create.get_id()
                );
                assert_eq!(
                    whole_read_entries,
                    streamed_entries,
                    "sst {} differs",
                    whole_read_create.get_id()
                );
                total_entries += whole_read_entries.len();
            }
            // Guard against the comparison passing because both sides read
            // nothing at all.
            assert_eq!(
                total_entries,
                files_per_level * 2 * 2000 * versions as usize,
                "expected every input entry in the output"
            );
        });
    }

    #[test]
    fn test_streamed_l0_compaction_with_mixed_inputs_matches_whole_read() {
        let _serial = metrics_test_lock();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let whole_read_fs: Arc<dyn dfs::Dfs> = Arc::new(InMemFs::new());
        let streamed_fs: Arc<dyn dfs::Dfs> = Arc::new(InMemFs::new());
        rt.block_on(async {
            let whole_read_req = l0_request_over(&whole_read_fs).await;
            let streamed_req = l0_request_over(&streamed_fs).await;

            let whole_read_cs =
                local_compact(&compaction_ctx(whole_read_req, whole_read_fs.clone(), None))
                    .await
                    .unwrap();
            let streamed_inputs = open_inputs_for_test(&streamed_fs, &streamed_req).await;
            let streamed_cs = local_compact(&compaction_ctx(
                streamed_req,
                streamed_fs.clone(),
                Some(streamed_inputs),
            ))
            .await
            .unwrap();

            let whole_read_creates = whole_read_cs.get_compaction().get_table_creates();
            let streamed_creates = streamed_cs.get_compaction().get_table_creates();
            assert!(
                !whole_read_creates.is_empty(),
                "compaction produced no output"
            );
            assert_eq!(whole_read_creates.len(), streamed_creates.len());
            for (whole_read_create, streamed_create) in
                whole_read_creates.iter().zip(streamed_creates)
            {
                assert_eq!(whole_read_create.get_id(), streamed_create.get_id());
                assert_eq!(
                    dump_sst(&whole_read_fs, whole_read_create.get_id()).await,
                    dump_sst(&streamed_fs, streamed_create.get_id()).await,
                    "sst {} differs",
                    whole_read_create.get_id()
                );
            }
        });
    }

    #[test]
    fn test_streamed_major_compaction_with_blob_tables_matches_whole_read() {
        let _serial = metrics_test_lock();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let whole_read_fs: Arc<dyn dfs::Dfs> = Arc::new(InMemFs::new());
        let streamed_fs: Arc<dyn dfs::Dfs> = Arc::new(InMemFs::new());
        rt.block_on(async {
            let whole_read_req = major_request_with_blobs(&whole_read_fs, NO_COMPRESSION).await;
            let streamed_req = major_request_with_blobs(&streamed_fs, NO_COMPRESSION).await;

            let whole_read_cs =
                local_compact(&compaction_ctx(whole_read_req, whole_read_fs.clone(), None))
                    .await
                    .unwrap();
            let streamed_inputs = open_inputs_for_test(&streamed_fs, &streamed_req).await;
            let streamed_cs = local_compact(&compaction_ctx(
                streamed_req,
                streamed_fs.clone(),
                Some(streamed_inputs),
            ))
            .await
            .unwrap();

            let whole_read_creates = whole_read_cs
                .get_major_compaction()
                .get_sstable_change()
                .get_table_creates();
            let streamed_creates = streamed_cs
                .get_major_compaction()
                .get_sstable_change()
                .get_table_creates();
            assert!(
                !whole_read_creates.is_empty(),
                "compaction produced no output"
            );
            assert_eq!(whole_read_creates.len(), streamed_creates.len());
            let mut total_entries = 0;
            for (whole_read_create, streamed_create) in
                whole_read_creates.iter().zip(streamed_creates)
            {
                assert_eq!(whole_read_create.get_id(), streamed_create.get_id());
                let whole_read_entries = dump_sst(&whole_read_fs, whole_read_create.get_id()).await;
                assert_eq!(
                    whole_read_entries,
                    dump_sst(&streamed_fs, streamed_create.get_id()).await,
                    "sst {} differs",
                    whole_read_create.get_id()
                );
                total_entries += whole_read_entries.len();
            }
            assert_eq!(
                total_entries, 1500,
                "expected every input entry in the output"
            );
        });
    }

    #[test]
    fn test_load_table_files_tolerates_a_repeated_id() {
        let _serial = metrics_test_lock();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let fs: Arc<dyn dfs::Dfs> = Arc::new(InMemFs::new());
        rt.block_on(async {
            let req = l1_plus_request_over(&fs, 1, 1, &SstInputFormat::default()).await;
            let opts = dfs::Options::default();

            let whole = load_table_files_from_dfs(&[11, 12, 11], fs.clone(), opts, None)
                .await
                .unwrap();
            let whole_ids: Vec<u64> = whole.iter().map(|f| f.id()).collect();
            assert_eq!(whole_ids, vec![11, 12, 11]);

            let streamed_inputs = open_inputs_for_test(&fs, &req).await;
            let streamed =
                load_table_files_from_dfs(&[11, 12, 11], fs.clone(), opts, Some(&streamed_inputs))
                    .await
                    .unwrap();
            let streamed_ids: Vec<u64> = streamed.iter().map(|f| f.id()).collect();
            assert_eq!(streamed_ids, vec![11, 12, 11]);
        });
    }

    /// The dedup that used to sit in `load_table_files_from_dfs` is now in
    /// `open_inputs`, where it has to hold across the whole request: two copies
    /// of one file's segments in a window strand the first copy where no read
    /// can reach it.
    #[test]
    fn test_open_inputs_opens_a_repeated_id_once() {
        let _serial = metrics_test_lock();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let fs: Arc<dyn dfs::Dfs> = Arc::new(InMemFs::new());
        rt.block_on(async {
            let mut req = l1_plus_request_over(&fs, 1, 1, &SstInputFormat::default()).await;
            let CompactionType::L1Plus(l1_plus) = &mut req.compaction_tp else {
                unreachable!("l1_plus_request_over builds an L1Plus request")
            };
            l1_plus.upper_level = vec![11, 11];

            let streamed_inputs = open_inputs_for_test(&fs, &req).await;
            let files = load_table_files_from_dfs(
                &[11, 11],
                fs.clone(),
                dfs::Options::default(),
                Some(&streamed_inputs),
            )
            .await
            .unwrap();
            assert!(
                Arc::ptr_eq(&files[0], &files[1]),
                "both reads must land on the one opened file"
            );
        });
    }

    /// One WRITE_CF SST of `rows` keys with `value_len`-byte values, attached
    /// to `req` at `level`. Value size is what moves the block and segment
    /// sizes the reservation measures, which the fixed-width `build_sst_input`
    /// cannot vary; the values are a single repeated byte, so `compression`
    /// moves the on-disk sizes without touching the content.
    async fn build_sst_input_sized(
        req: &mut CompactionRequest,
        fs: &Arc<dyn dfs::Dfs>,
        file_id: u64,
        level: usize,
        rows: usize,
        value_len: usize,
        compression: u8,
    ) {
        let mut builder = crate::table::sstable::Builder::new(
            file_id,
            4096,
            compression,
            0,
            ChecksumType::default(),
            None,
        );
        for i in 0..rows {
            let key = format!("{:08}", i);
            let value_buf = Value::encode_buf(0u8, &[0], 1, &vec![b'v'; value_len]);
            builder
                .add(
                    InnerKey::from_inner_buf(key.as_bytes()),
                    &Value::decode(value_buf.as_slice()),
                    None,
                )
                .unwrap();
        }
        let mut buf = Vec::with_capacity(builder.estimated_size());
        let res = builder.finish(0, &mut buf).unwrap();
        let data = Bytes::from(buf);
        req.input_size += data.len() as u64;
        fs.create(file_id, data, dfs::Options::default())
            .await
            .unwrap();
        req.input_files.insert(
            file_id,
            FileMeta {
                cf: WRITE_CF as i8,
                level: level as u8,
                file_type: FileType::Sst,
                smallest: Bytes::copy_from_slice(&res.smallest),
                biggest: Bytes::copy_from_slice(&res.biggest),
                table_meta_off: res.meta_offset,
                ..Default::default()
            },
        );
    }

    /// One blob table on `fs` of `rows` entries of `blob_len` bytes, attached
    /// to `req`.
    async fn build_blob_input(
        req: &mut CompactionRequest,
        fs: &Arc<dyn dfs::Dfs>,
        file_id: u64,
        rows: usize,
        blob_len: usize,
    ) {
        use crate::table::blobtable::{
            blobtable::BlobTable,
            builder::{BlobFooter, BlobTableBuilder},
        };

        let mut builder = BlobTableBuilder::new(file_id, NO_COMPRESSION, 0, 0, 4096, None);
        for i in 0..rows {
            let key = format!("{:08}", i);
            builder
                .add_blob(
                    InnerKey::from_inner_buf(key.as_bytes()),
                    0,
                    &vec![b'v'; blob_len],
                    None,
                )
                .unwrap();
        }
        let data = builder.finish();
        let mut footer = BlobFooter::default();
        footer.unmarshal(&data[data.len() - BlobTable::footer_size()..]);
        let table_meta_off = footer.index_offset;
        req.input_size += data.len() as u64;
        fs.create(
            file_id,
            data,
            dfs::Options::default().with_type(FileType::Blob),
        )
        .await
        .unwrap();
        req.input_files.insert(
            file_id,
            FileMeta {
                cf: -1,
                file_type: FileType::Blob,
                table_meta_off,
                ..Default::default()
            },
        );
    }

    /// `open_inputs` over an L1Plus request built from `input_files`. With one
    /// id in one level and no old region, what comes back is one buffer's
    /// figures, which is the ground truth the grouping tests compare against.
    async fn measure_sst_levels(
        fs: &Arc<dyn dfs::Dfs>,
        input_files: &HashMap<u64, FileMeta>,
        upper_level: Vec<u64>,
        lower_level: Vec<u64>,
    ) -> StreamedInputs {
        let mut req = empty_compaction_request();
        req.input_files = input_files.clone();
        req.compaction_tp = CompactionType::L1Plus(L1PlusCompaction {
            cf: WRITE_CF as isize,
            level: 2,
            upper_level,
            lower_level,
            ..Default::default()
        });
        open_inputs_for_test(fs, &req).await
    }

    /// A blob footer whose properties offset runs past the file must fail the
    /// request, as `BlobTable::new` and the online `IaFile` path do, not panic
    /// the worker while slicing the index out of the meta tail.
    #[test]
    fn test_open_inputs_rejects_a_corrupt_blob_footer() {
        use crate::table::blobtable::{blobtable::BlobTable, builder::BlobFooter};

        let _serial = metrics_test_lock();
        let rt = tokio::runtime::Runtime::new().unwrap();
        let fs: Arc<dyn dfs::Dfs> = Arc::new(InMemFs::new());
        rt.block_on(async {
            let mut req = empty_compaction_request();
            build_blob_input(&mut req, &fs, 21, 4, 1024).await;
            let blob_opts = dfs::Options::default().with_type(FileType::Blob);
            let data = fs.read_file(21, blob_opts).await.unwrap();
            let footer_off = data.len() - BlobTable::footer_size();
            let mut footer = BlobFooter::default();
            footer.unmarshal(&data[footer_off..]);
            footer.properties_offset = data.len() as u32 + (1 << 20);
            let mut corrupted = data[..footer_off].to_vec();
            footer.marshal(&mut corrupted);
            fs.create(21, Bytes::from(corrupted), blob_opts)
                .await
                .unwrap();
            req.compaction_tp = CompactionType::Major(MajorCompaction {
                blob_tables: vec![21],
                ..Default::default()
            });

            let fetcher = new_segment_fetcher_for_test(fs.clone());
            let result =
                open_inputs(&fetcher, TEST_SEGMENT_SIZE, &req, dfs::Options::default()).await;
            assert!(
                result.is_err(),
                "a corrupt blob footer must fail the request"
            );
        });
    }

    /// `open_inputs` over a major request carrying only `blob_tables`.
    async fn measure_blob_tables(
        fs: &Arc<dyn dfs::Dfs>,
        input_files: &HashMap<u64, FileMeta>,
        blob_tables: Vec<u64>,
    ) -> StreamedInputs {
        let mut req = empty_compaction_request();
        req.input_files = input_files.clone();
        req.compaction_tp = CompactionType::Major(MajorCompaction {
            blob_tables,
            ..Default::default()
        });
        open_inputs_for_test(fs, &req).await
    }

    /// The window and block figures are per buffer group: max within an SST
    /// level, summed across levels. The grouping is implicit in the call sites
    /// and the equivalence tests do not notice a wrong one, so it gets its own
    /// test. One version per key, so no file has an old region and a one-file
    /// level measures exactly one buffer.
    #[test]
    fn test_open_inputs_measures_each_sst_level_as_one_buffer() {
        let _serial = metrics_test_lock();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let fs: Arc<dyn dfs::Dfs> = Arc::new(InMemFs::new());
        rt.block_on(async {
            let mut req = empty_compaction_request();
            build_sst_input_sized(&mut req, &fs, 11, 2, 200, 100, NO_COMPRESSION).await;
            build_sst_input_sized(&mut req, &fs, 13, 2, 40, 20_000, NO_COMPRESSION).await;
            build_sst_input_sized(&mut req, &fs, 15, 3, 60, 8_000, NO_COMPRESSION).await;
            let files = req.input_files.clone();

            let small = measure_sst_levels(&fs, &files, vec![11], vec![]).await;
            let large = measure_sst_levels(&fs, &files, vec![13], vec![]).await;
            let lower = measure_sst_levels(&fs, &files, vec![15], vec![]).await;
            assert!(
                small.max_prefetched_bytes < large.max_prefetched_bytes,
                "the fixture must make the upper level's two files differ"
            );
            assert!(
                large.max_prefetched_bytes > TEST_SEGMENT_SIZE,
                "a 20 KiB value makes a real segment larger than the nominal one, \
                 which is what the window has to measure"
            );

            // Files 11 and 13 are one level and share one buffer, so the level
            // contributes its largest file's segment rather than both; file 15
            // is a second level with its own buffer.
            let all = measure_sst_levels(&fs, &files, vec![11, 13], vec![15]).await;
            assert_eq!(
                all.max_prefetched_bytes,
                large.max_prefetched_bytes + lower.max_prefetched_bytes
            );
            assert_eq!(
                all.max_sst_block_uncompressed,
                large.max_sst_block_uncompressed + lower.max_sst_block_uncompressed
            );
            // The entry density is over every file, not per buffer group, so
            // file 11 counts here where its window and block do not.
            assert_eq!(
                all.sst_entries,
                small.sst_entries + large.sst_entries + lower.sst_entries
            );
            assert!(small.sst_entries > 0, "the fixture measured no entries");
            assert_eq!(all.max_blob_block, 0, "no blob input");
        });
    }

    /// `max_blob_block` sums each table's largest entry: the blob builder
    /// rotates only at a key boundary, so one key's versions — which come from
    /// every input table — all land in it first.
    #[test]
    fn test_open_inputs_sums_the_blob_block_over_tables() {
        let _serial = metrics_test_lock();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let fs: Arc<dyn dfs::Dfs> = Arc::new(InMemFs::new());
        rt.block_on(async {
            let mut req = empty_compaction_request();
            build_blob_input(&mut req, &fs, 41, 200, 120).await;
            build_blob_input(&mut req, &fs, 43, 40, 20_000).await;
            let files = req.input_files.clone();

            let small = measure_blob_tables(&fs, &files, vec![41]).await;
            let large = measure_blob_tables(&fs, &files, vec![43]).await;
            assert!(
                small.max_blob_block < large.max_blob_block,
                "the fixture must make the two tables' largest entries differ"
            );

            let both = measure_blob_tables(&fs, &files, vec![41, 43]).await;
            assert_eq!(
                both.max_blob_block,
                small.max_blob_block + large.max_blob_block
            );
            assert_eq!(
                both.max_prefetched_bytes,
                small.max_prefetched_bytes + large.max_prefetched_bytes
            );
            assert_eq!(both.max_sst_block_uncompressed, 0, "no sst input");
            assert_eq!(both.sst_entries, 0, "no sst input");
            assert_eq!(both.sst_data_size, 0, "no sst input");
        });
    }

    /// The block term is in uncompressed bytes, measured from each input's own
    /// `kv_size`, so a file that compresses 4x on disk still measures a block
    /// several times its on-disk size — where a term in on-disk bytes would
    /// come out smaller by the whole compression ratio. Both files stay at or
    /// above the factor of two the term used to guess, which is the floor.
    #[test]
    fn test_open_inputs_measures_blocks_in_uncompressed_bytes() {
        let _serial = metrics_test_lock();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let fs: Arc<dyn dfs::Dfs> = Arc::new(InMemFs::new());
        rt.block_on(async {
            let mut req = empty_compaction_request();
            build_sst_input_sized(&mut req, &fs, 11, 2, 200, 1_000, NO_COMPRESSION).await;
            build_sst_input_sized(&mut req, &fs, 13, 2, 200, 1_000, LZ4_COMPRESSION).await;
            let files = req.input_files.clone();
            let on_disk = |id: u64| files[&id].table_meta_off as u64;
            assert!(
                on_disk(13) * 4 < on_disk(11),
                "the fixture must actually compress: {} vs {}",
                on_disk(13),
                on_disk(11)
            );

            let plain = measure_sst_levels(&fs, &files, vec![11], vec![]).await;
            let compressed = measure_sst_levels(&fs, &files, vec![13], vec![]).await;
            let plain_block = plain.max_sst_block_uncompressed;
            let compressed_block = compressed.max_sst_block_uncompressed;
            // On-disk, file 13's blocks are more than 4x smaller than file
            // 11's, so an on-disk term would measure it more than 4x smaller
            // too. Measured in uncompressed bytes the two land within 2x of
            // each other, because they hold the same content.
            assert!(
                compressed_block * 4 > plain_block,
                "an on-disk term would measure the compressed file 4x smaller: {} vs {}",
                compressed_block,
                plain_block
            );
            // The incompressible file measures a ratio just under one, because
            // `kv_size` leaves out the per-entry framing the block pays, so the
            // floor holds it at twice its on-disk block — never below the old
            // guess, for any file.
            assert!(
                plain_block >= compressed_block,
                "the floor must keep the incompressible file at or above the \
                 compressed one: {} vs {}",
                plain_block,
                compressed_block
            );

            // And the reservation counts that figure twice, outside the
            // in-flight term, which the cap still wins.
            let req = l1_plus_request(ReadableSize::mb(256).0, true);
            let block_only = |block| {
                let mut inputs = StreamedInputs::unmeasured();
                inputs.max_sst_block_uncompressed = block;
                inputs
            };
            let cap = DEFAULT_MAX_INFLIGHT_UPLOAD_SIZE;
            assert_eq!(
                req.estimated_peak_memory(cap, Some(&block_only(compressed_block)))
                    - req.estimated_peak_memory(cap, Some(&block_only(0))),
                2 * compressed_block
            );
        });
    }

    /// The filter term is per entry, not per byte: `key_hashes` and the
    /// binary-fuse build both scale with the output table's entry count. Two
    /// inputs of about the same size and ten times the entry count apart have
    /// to reserve very different amounts for it.
    #[test]
    fn test_estimated_peak_memory_follows_the_inputs_entry_density() {
        let _serial = metrics_test_lock();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let fs: Arc<dyn dfs::Dfs> = Arc::new(InMemFs::new());
        rt.block_on(async {
            let mut req = empty_compaction_request();
            build_sst_input_sized(&mut req, &fs, 11, 2, 2_000, 100, NO_COMPRESSION).await;
            build_sst_input_sized(&mut req, &fs, 13, 2, 200, 1_000, NO_COMPRESSION).await;
            let files = req.input_files.clone();
            let many = measure_sst_levels(&fs, &files, vec![11], vec![]).await;
            let few = measure_sst_levels(&fs, &files, vec![13], vec![]).await;
            assert_eq!((many.sst_entries, few.sst_entries), (2_000, 200));
            assert!(
                many.sst_data_size * 4 < few.sst_data_size * 5
                    && few.sst_data_size * 4 < many.sst_data_size * 5,
                "the two inputs must be about the same size: {} vs {}",
                many.sst_data_size,
                few.sst_data_size
            );

            let req = l1_plus_request(ReadableSize::mb(256).0, true);
            let density_only = |inputs: &StreamedInputs| {
                let mut only = StreamedInputs::unmeasured();
                only.sst_entries = inputs.sst_entries;
                only.sst_data_size = inputs.sst_data_size;
                only
            };
            let cap = DEFAULT_MAX_INFLIGHT_UPLOAD_SIZE;
            let without = req.estimated_peak_memory(cap, Some(&StreamedInputs::unmeasured()));
            let dense = req.estimated_peak_memory(cap, Some(&density_only(&many))) - without;
            let sparse = req.estimated_peak_memory(cap, Some(&density_only(&few))) - without;
            assert!(
                dense > 4 * sparse && sparse > 0,
                "a per-byte term would reserve the same for both: {} vs {}",
                dense,
                sparse
            );
        });
    }

    // Not a deterministic reproducer: the freed buffer is usually still intact
    // when `sst_builder.add` copies it.
    #[test]
    fn test_inlined_lz4_blob_values_match_the_input() {
        let _serial = metrics_test_lock();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let whole_read_fs: Arc<dyn dfs::Dfs> = Arc::new(InMemFs::new());
        let streamed_fs: Arc<dyn dfs::Dfs> = Arc::new(InMemFs::new());
        rt.block_on(async {
            let whole_read_req = major_request_with_blobs(&whole_read_fs, LZ4_COMPRESSION).await;
            let streamed_req = major_request_with_blobs(&streamed_fs, LZ4_COMPRESSION).await;
            let whole_read_cs =
                local_compact(&compaction_ctx(whole_read_req, whole_read_fs.clone(), None))
                    .await
                    .unwrap();
            let streamed_inputs = open_inputs_for_test(&streamed_fs, &streamed_req).await;
            let streamed_cs = local_compact(&compaction_ctx(
                streamed_req,
                streamed_fs.clone(),
                Some(streamed_inputs),
            ))
            .await
            .unwrap();

            for (fs, cs) in [
                (&whole_read_fs, &whole_read_cs),
                (&streamed_fs, &streamed_cs),
            ] {
                let creates = cs
                    .get_major_compaction()
                    .get_sstable_change()
                    .get_table_creates();
                let mut total_entries = 0;
                for create in creates {
                    for (key, _, value) in dump_sst(fs, create.get_id()).await {
                        let i: usize = std::str::from_utf8(&key).unwrap().parse().unwrap();
                        let len = if i.is_multiple_of(100) { 6000 } else { 120 };
                        assert_eq!(value, vec![(i % 251) as u8; len], "key {i}");
                        total_entries += 1;
                    }
                }
                assert_eq!(
                    total_entries, 1500,
                    "expected every input entry in the output"
                );
            }
        });
    }

    /// One streamable L1 SST whose values live in one streamable blob table.
    /// `bt_config: None` makes the compaction inline every blob back into the
    /// output SSTs, so each entry exercises the streamed blob read.
    async fn major_request_with_blobs(
        fs: &Arc<dyn dfs::Dfs>,
        compression: u8,
    ) -> CompactionRequest {
        use crate::table::{
            blobtable::{
                blobtable::BlobTable,
                builder::{BlobFooter, BlobTableBuilder},
            },
            sstable::test_util::new_table_builder_for_test,
        };

        let mut req = empty_compaction_request();
        let sst_id = 31;
        let blob_id = 41;
        let mut bt_builder = BlobTableBuilder::new(blob_id, compression, 0, 0, 4096, None);
        let mut sst_builder = new_table_builder_for_test(sst_id);
        for i in 0..1500 {
            let key = format!("{:08}", i);
            // Every 100th blob spans more than one 4 KiB segment, so the
            // segment read has to stitch across segments.
            let blob = vec![(i % 251) as u8; if i % 100 == 0 { 6000 } else { 120 }];
            let blob_ref = bt_builder
                .add_blob(InnerKey::from_inner_buf(key.as_bytes()), 0, &blob, None)
                .unwrap();
            let mut value = Value::new_with_version(b"", 1);
            value.set_blob_ref();
            sst_builder
                .add(
                    InnerKey::from_inner_buf(key.as_bytes()),
                    &value,
                    Some(blob_ref),
                )
                .unwrap();
        }

        let blob_data = bt_builder.finish();
        let blob_meta_off = {
            let mut footer = BlobFooter::default();
            footer.unmarshal(&blob_data[blob_data.len() - BlobTable::footer_size()..]);
            footer.index_offset
        };
        req.input_size += blob_data.len() as u64;
        fs.create(
            blob_id,
            blob_data,
            dfs::Options::default().with_type(FileType::Blob),
        )
        .await
        .unwrap();
        req.input_files.insert(
            blob_id,
            FileMeta {
                cf: -1,
                level: 0,
                file_type: FileType::Blob,
                smallest: Bytes::new(),
                biggest: Bytes::new(),
                l0_size: 0,
                table_meta_off: blob_meta_off,
                snap_version: None,
            },
        );

        let mut buf = Vec::with_capacity(sst_builder.estimated_size());
        let res = sst_builder.finish(0, &mut buf).unwrap();
        let data = Bytes::from(buf);
        req.input_size += data.len() as u64;
        fs.create(sst_id, data, dfs::Options::default())
            .await
            .unwrap();
        req.input_files.insert(
            sst_id,
            FileMeta {
                cf: WRITE_CF as i8,
                level: 1,
                file_type: FileType::Sst,
                smallest: Bytes::copy_from_slice(&res.smallest),
                biggest: Bytes::copy_from_slice(&res.biggest),
                l0_size: 0,
                table_meta_off: res.meta_offset,
                snap_version: None,
            },
        );

        req.compaction_tp = CompactionType::Major(MajorCompaction {
            gc_safe_point: 0,
            l0_tables: vec![],
            ln_tables: HashMap::from([(WRITE_CF, vec![(1, vec![sst_id])])]),
            blob_tables: vec![blob_id],
            sst_config: TableBuilderOptions::default(),
            bt_config: None,
        });
        req
    }

    /// A Major that inlines blob values still streams its inputs but reserves
    /// at least `input_size * 2`: its input blocks hold only the refs.
    #[rstest]
    #[case::blob_output_disabled(None)]
    #[case::min_blob_size_raised(Some(BlobTableBuildOptions::default()))]
    fn test_estimated_peak_memory_reserves_at_least_double_input_when_a_major_inlines_blobs(
        #[case] bt_config: Option<BlobTableBuildOptions>,
    ) {
        let _serial = metrics_test_lock();
        let rt = tokio::runtime::Runtime::new().unwrap();
        let fs: Arc<dyn dfs::Dfs> = Arc::new(InMemFs::new());
        rt.block_on(async {
            let mut req = major_request_with_blobs(&fs, NO_COMPRESSION).await;
            if let CompactionType::Major(c) = &mut req.compaction_tp {
                c.bt_config = bt_config;
            }
            let mut inputs = open_inputs_for_test(&fs, &req).await;
            assert!(inputs.reads_blobs_back_inline);
            let estimate =
                req.estimated_peak_memory(DEFAULT_MAX_INFLIGHT_UPLOAD_SIZE, Some(&inputs));
            inputs.reads_blobs_back_inline = false;
            let streamed_estimate =
                req.estimated_peak_memory(DEFAULT_MAX_INFLIGHT_UPLOAD_SIZE, Some(&inputs));
            assert_eq!(estimate, streamed_estimate.max(req.input_size * 2));
        });
    }

    /// One L0 table (whole-file) overlapping two streamable L1 WRITE_CF
    /// tables.
    async fn l0_request_over(fs: &Arc<dyn dfs::Dfs>) -> CompactionRequest {
        let mut req = empty_compaction_request();
        let format = SstInputFormat::default();
        build_sst_input(&mut req, fs, 11, 1, 0, 0, 1, &format).await;
        build_sst_input(&mut req, fs, 13, 1, 0, 2000, 1, &format).await;

        let l0_id = 21;
        let mut l0_builder = L0Builder::new(l0_id, 4096, 3.into(), ChecksumType::default(), None);
        // Overwrite every fourth key of the L1 range with a newer version.
        for i in (0..4000).step_by(4) {
            let key = format!("{:08}", i * 2);
            l0_builder
                .add(
                    WRITE_CF,
                    InnerKey::from_inner_buf(key.as_bytes()),
                    &Value::new_with_version(b"l0-overwrite", 3),
                    None,
                )
                .unwrap();
        }
        let (l0_create, data) = l0_builder.finish().unwrap();
        req.input_size += data.len() as u64;
        fs.create(l0_id, data, dfs::Options::default())
            .await
            .unwrap();
        req.input_files
            .insert(l0_id, FileMeta::from_l0_table(&l0_create));

        req.compaction_tp = CompactionType::L0(L0Compaction {
            gc_safe_point: 0,
            l0_tables: vec![l0_id],
            multi_cf_l1_tables: vec![vec![11, 13], vec![], vec![]],
            sst_config: TableBuilderOptions::default(),
            bt_config: None,
            metrics_type: "l0".to_string(),
        });
        req
    }

    /// Every term on inputs whose block, entry and segment figures are
    /// measured, not assumed. A wrong composition — a term dropped, the factor
    /// on the wrong output, the in-flight term summed instead of maxed —
    /// compiles and passes every equivalence test, and shows up only as a pod
    /// OOM or a 503 storm.
    #[test]
    fn test_estimated_peak_memory_sums_the_measured_terms() {
        let _serial = metrics_test_lock();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let fs: Arc<dyn dfs::Dfs> = Arc::new(InMemFs::new());
        rt.block_on(async {
            let mut req = major_request_with_blobs(&fs, NO_COMPRESSION).await;
            // The fixture inlines its blobs; a blob output at the input tables'
            // `min_blob_size` keeps them refs and gives `B` a source.
            if let CompactionType::Major(c) = &mut req.compaction_tp {
                c.bt_config = Some(BlobTableBuildOptions {
                    min_blob_size: 0,
                    ..Default::default()
                });
            }
            let inputs = open_inputs_for_test(&fs, &req).await;
            assert!(
                inputs.max_sst_block_uncompressed > 0
                    && inputs.max_blob_block > 0
                    && inputs.max_sst_block_uncompressed != inputs.max_blob_block,
                "the fixture must measure two different non-zero block figures, \
                 or a swapped term would pass"
            );
            assert!(
                inputs.sst_entries > 0 && inputs.sst_data_size > 0,
                "the fixture must measure an entry density"
            );

            let streamed_input_size: u64 = req
                .input_files
                .values()
                .map(|meta| meta.size_hint_for_download().unwrap())
                .sum();
            let s = sst_output_floor() + inputs.max_sst_block_uncompressed;
            let b = blob_output_floor() + inputs.max_blob_block;
            // 41 bytes per entry of one output table, whose entry count is the
            // inputs' density over the rotation target.
            let f = 41 * (sst_output_floor() * inputs.sst_entries).div_ceil(inputs.sst_data_size);
            let windows = inputs.max_prefetched_bytes;
            let terms = |cap: u64| {
                2 * (req.input_size - streamed_input_size)
                    + windows
                    + 2 * s
                    + f
                    + b
                    + cap.max(s.max(b))
            };

            let cap = DEFAULT_MAX_INFLIGHT_UPLOAD_SIZE;
            assert_eq!(req.estimated_peak_memory(cap, Some(&inputs)), terms(cap));
            // A cap above both output figures takes over the in-flight term.
            let wide_cap = 4 * b;
            assert_eq!(
                req.estimated_peak_memory(wide_cap, Some(&inputs)),
                terms(wide_cap)
            );
            assert_eq!(terms(wide_cap) - terms(cap), wide_cap - b);
        });
    }

    /// The worker acquires the pre-open lower bound, capped at `input_size *
    /// 2`, first and only the difference once the inputs are measured, so
    /// `exact - lower_bound` underflows the moment a shape can shrink when it
    /// is measured. Every variant is here because the subtraction is
    /// shared.
    #[test]
    fn test_estimated_peak_memory_is_monotonic_in_the_measured_inputs() {
        let _serial = metrics_test_lock();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let cap = DEFAULT_MAX_INFLIGHT_UPLOAD_SIZE;
        // One file system per fixture: they reuse file ids and `InMemFs`
        // overwrites silently, so a shared one pairs one request's metas with
        // another's files and the meta offset lands past the end. They are built
        // out here because `InMemFs` owns a runtime, which cannot be dropped
        // inside `block_on`.
        let fs_l1: Arc<dyn dfs::Dfs> = Arc::new(InMemFs::new());
        let fs_l0: Arc<dyn dfs::Dfs> = Arc::new(InMemFs::new());
        let fs_major: Arc<dyn dfs::Dfs> = Arc::new(InMemFs::new());
        rt.block_on(async {
            let mut measured = StreamedInputs::unmeasured();
            for (fs, req) in [
                (
                    &fs_l1,
                    l1_plus_request_over(&fs_l1, 2, 2, &SstInputFormat::default()).await,
                ),
                (&fs_l0, l0_request_over(&fs_l0).await),
                (
                    &fs_major,
                    major_request_with_blobs(&fs_major, NO_COMPRESSION).await,
                ),
            ] {
                measured = open_inputs_for_test(fs, &req).await;
                assert!(
                    measured.max_prefetched_bytes > 0,
                    "{:?} measured nothing, so the comparison is vacuous",
                    req.compaction_tp
                );
                assert!(
                    req.estimated_peak_memory(cap, Some(&StreamedInputs::unmeasured()))
                        .min(req.input_size * 2)
                        <= req.estimated_peak_memory(cap, Some(&measured)),
                    "{:?}",
                    req.compaction_tp
                );
            }
            // The remaining shapes reserve `input_size * 2`, which the last
            // measurement must not move either.
            for compaction_tp in shapes_without_sst_config() {
                let req = CompactionRequest {
                    input_size: ReadableSize::mb(64).0,
                    compaction_tp,
                    ..Default::default()
                };
                assert!(
                    req.estimated_peak_memory(cap, Some(&StreamedInputs::unmeasured()))
                        <= req.estimated_peak_memory(cap, Some(&measured)),
                    "{:?}",
                    req.compaction_tp
                );
            }
        });
    }

    #[test]
    fn test_row_rewrite_requires_every_input_sst_inside_shard() {
        let bound = DataBound::new(
            InnerKey::from_inner_buf(b"20"),
            InnerKey::from_inner_buf(b"80"),
            false,
        );
        for compaction_tp in [
            CompactionType::L0(L0Compaction {
                l0_tables: vec![1],
                multi_cf_l1_tables: vec![vec![], vec![2]],
                ..Default::default()
            }),
            CompactionType::L1Plus(L1PlusCompaction {
                level: 2,
                upper_level: vec![1],
                lower_level: vec![2],
                ..Default::default()
            }),
        ] {
            let mut req = CompactionRequest {
                compaction_tp,
                input_files: [
                    (
                        1,
                        FileMeta {
                            smallest: Bytes::from_static(b"40"),
                            biggest: Bytes::from_static(b"69"),
                            ..Default::default()
                        },
                    ),
                    (
                        2,
                        FileMeta {
                            smallest: Bytes::from_static(b"50"),
                            biggest: Bytes::from_static(b"79"),
                            ..Default::default()
                        },
                    ),
                ]
                .into(),
                ..Default::default()
            };
            assert!(req.has_shard_local_row_inputs(bound));
            req.input_files.get_mut(&2).unwrap().biggest = Bytes::from_static(b"80");
            assert!(!req.has_shard_local_row_inputs(bound));
            req.input_files.remove(&2);
            assert!(!req.has_shard_local_row_inputs(bound));
        }
    }

    /// The level is what `can_stream_for_compaction` tests, so a wrong one
    /// silently reads an eligible input whole.
    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "wrong level")]
    fn test_input_files_check_panics_on_a_wrong_level() {
        let mut req = CompactionRequest {
            compaction_tp: CompactionType::L1Plus(L1PlusCompaction {
                cf: WRITE_CF as isize,
                level: 1,
                upper_level: vec![1],
                lower_level: vec![2],
                ..Default::default()
            }),
            ..Default::default()
        };
        for (id, level) in [(1, 0), (2, 1)] {
            req.input_files.insert(
                id,
                FileMeta {
                    cf: WRITE_CF as i8,
                    level,
                    table_meta_off: 64,
                    ..Default::default()
                },
            );
        }
        req.debug_assert_input_files_match_inputs();
    }

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "no FileMeta")]
    fn test_input_files_check_panics_on_a_missed_site() {
        let req = CompactionRequest {
            compaction_tp: CompactionType::L1Plus(L1PlusCompaction {
                cf: WRITE_CF as isize,
                level: 2,
                gc_safe_point: 0,
                keep_latest_obsolete_tombstone: false,
                upper_level: vec![1],
                lower_level: vec![2],
                sst_config: TableBuilderOptions::default(),
                metrics_type: String::new(),
                bt_config: None,
            }),
            ..Default::default()
        };
        req.debug_assert_input_files_match_inputs();
    }

    #[test]
    fn test_compaction_request_without_input_files_decodes_to_empty_map() {
        let req: CompactionRequest = serde_json::from_str(r#"{ "safe-ts": 1 }"#).unwrap();
        assert!(req.input_files.is_empty());

        let mut req = CompactionRequest::default();
        req.input_files.insert(
            7,
            FileMeta {
                cf: WRITE_CF as i8,
                level: 2,
                table_meta_off: 64,
                ..Default::default()
            },
        );
        let decoded: CompactionRequest =
            serde_json::from_str(&serde_json::to_string(&req).unwrap()).unwrap();
        let meta = decoded.input_files.get(&7).unwrap();
        assert_eq!(meta.get_cf(), WRITE_CF as i32);
        assert_eq!(meta.get_level(), 2);
        assert_eq!(meta.table_meta_off, 64);
    }

    /// A later TiKV may send a `FileMeta` this binary cannot decode, such as a
    /// new `FileType`. Only that entry drops out, so its file reads whole and
    /// the request still runs.
    #[test]
    fn test_compaction_request_drops_an_input_file_it_cannot_decode() {
        let mut req = CompactionRequest::default();
        let meta = FileMeta {
            cf: WRITE_CF as i8,
            level: 2,
            table_meta_off: 64,
            ..Default::default()
        };
        req.input_files.insert(7, meta.clone());
        req.input_files.insert(8, meta);
        let mut json = serde_json::to_value(&req).unwrap();
        json["input-files"]["8"]["file-type"] = serde_json::json!("FileTypeFromTheFuture");

        let decoded: CompactionRequest = serde_json::from_value(json).unwrap();
        assert_eq!(decoded.input_files.len(), 1);
        assert_eq!(decoded.input_files.get(&7).unwrap().table_meta_off, 64);
    }

    #[test]
    fn test_compaction_request_gc_safe_point_serde_compatibility() {
        let mut req = CompactionRequest::default();
        req.gc_safe_point = 100;
        req.compaction_tp = CompactionType::Major(Default::default());
        let json = serde_json::to_string(&req).unwrap();
        let parsed_json: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(
            parsed_json.get("safe-ts").and_then(|v| v.as_u64()),
            Some(100)
        );
        assert_eq!(parsed_json.get("gc-safe-point"), None);

        let req: CompactionRequest = serde_json::from_str(r#"{ "gc-safe-point": 123 }"#).unwrap();
        assert_eq!(req.gc_safe_point, 123);
        let req: CompactionRequest = serde_json::from_str(r#"{ "safe-ts": 456 }"#).unwrap();
        assert_eq!(req.gc_safe_point, 456);

        macro_rules! test_compaction_type {
            ($type_enum:ident, $inner_type:ident, $json_template:expr $(, $extra_args:expr)*) => {
                // Wrap in a closure so that if the test fails, the stack trace can include
                // the line number.
                #[allow(clippy::redundant_closure_call)]
                (|| {
                    let mut req = CompactionRequest::default();
                    let mut inner = $inner_type::default();
                    inner.gc_safe_point = 100;
                    req.compaction_tp = CompactionType::$type_enum(inner);
                    let json = serde_json::to_string(&req).unwrap();
                    let parsed_json: serde_json::Value = serde_json::from_str(&json).unwrap();
                    // Be careful that the inner types are not renamed to kebab-case.
                    assert_eq!(
                        parsed_json["compaction-tp"][stringify!($type_enum)]
                            .get("gc_safe_point")
                            .and_then(|v| v.as_u64()),
                        Some(100)
                    );
                    assert_eq!(
                        parsed_json["compaction-tp"][stringify!($type_enum)].get("safe_ts"),
                        None
                    );

                    // Tolerate both default snake_case and kebab-case field names.
                    for json_field_name in ["gc_safe_point", "safe_ts", "gc-safe-point", "safe-ts"] {
                        let json = format!(
                            $json_template,
                            json_field_name,
                            123
                            $(, $extra_args)*
                        );
                        let req = serde_json::from_str::<CompactionRequest>(&json);
                        let req = match req {
                            Ok(r) => r,
                            Err(e) => panic!("parsing failed. type: {}, field_name: {}, error: {}, json: {}",
                                stringify!($type_enum),
                                json_field_name,
                                e,
                                json
                            )
                        };
                        match req.compaction_tp {
                            CompactionType::$type_enum(inner) => {
                                assert_eq!(
                                    inner.gc_safe_point,
                                    123,
                                    "failed to parse field {} from {}",
                                    json_field_name,
                                    stringify!($inner_type)
                                );
                            }
                            _ => panic!(
                                "compaction_type mismatches after parsing field {}",
                                json_field_name
                            ),
                        }
                    }
                })()};
        }

        // The inner compaction types didn't specify #[serde(default)], and as a result
        // it cannot tolerate missing fields. We have to manually give them a
        // value to make the test work.
        let empty_sst_config = r#"{ "block_size": 0, "max_table_size": 0, "compression_tps": [0, 0, 0], "compression_lvl": 0, "flush_split_l0": false }"#;
        test_compaction_type!(
            Major,
            MajorCompaction,
            r#"{{ "compaction-tp": {{ "Major": {{
                "{}": {},
                "l0_tables": [],
                "ln_tables": {{}},
                "blob_tables": [],
                "sst_config": {},
                "bt_config": null
            }} }} }}"#,
            empty_sst_config
        );
        test_compaction_type!(
            L0,
            L0Compaction,
            r#"{{ "compaction-tp": {{ "L0": {{
                "{}": {},
                "l0_tables": [],
                "multi_cf_l1_tables": [],
                "sst_config": {},
                "bt_config": null
            }} }} }}"#,
            empty_sst_config
        );
        test_compaction_type!(
            L1Plus,
            L1PlusCompaction,
            r#"{{ "compaction-tp": {{ "L1Plus": {{
                "{}": {},
                "cf": 0,
                "level": 0,
                "keep_latest_obsolete_tombstone": false,
                "upper_level": [],
                "lower_level": [],
                "sst_config": {}
            }} }} }}"#,
            empty_sst_config
        );
        test_compaction_type!(
            Columnar,
            ColumnarCompaction,
            r#"{{ "compaction-tp": {{ "Columnar": {{
                "{}": {},
                "level": 0,
                "snap_version": 0,
                "source_row_files": [],
                "source_columnar_files": [],
                "schema_file_id": 0,
                "columnar_table_ids": [],
                "columnar_config": {{}}
            }} }} }}"#
        );
        test_compaction_type!(
            ColumnarMajor,
            ColumnarMajorCompaction,
            r#"{{ "compaction-tp": {{ "ColumnarMajor": {{
                "{}": {},
                "l0_tables": [],
                "ln_tables": [],
                "blob_tables": [],
                "old_columnar_tables": [],
                "schema_file_id": 0,
                "table_ids": [[], []],
                "columnar_config": {{}},
                "snap_version": 0,
                "target_level": 0
            }} }} }}"#
        );
    }

    #[test]
    fn test_inplace_compaction_ctx_fts_fields_serde_backward_compatibility() {
        let mut req = CompactionRequest::default();
        req.compaction_tp = CompactionType::InPlaceWithColumnar(InPlaceCompactionCtx::default());

        let mut json_value = serde_json::to_value(&req).unwrap();
        let inplace_obj = json_value
            .get_mut("compaction-tp")
            .and_then(|v| v.get_mut("InPlaceWithColumnar"))
            .and_then(|v| v.as_object_mut())
            .expect("InPlaceWithColumnar JSON object");

        // Simulate an older request payload by dropping newly-added fields.
        assert!(inplace_obj.contains_key("fts_tasks"));
        assert!(inplace_obj.contains_key("fts_packed_build_opts"));
        assert!(inplace_obj.contains_key("fts_dedicated_build_opts"));
        inplace_obj.remove("fts_tasks");
        inplace_obj.remove("fts_packed_build_opts");
        inplace_obj.remove("fts_dedicated_build_opts");

        let json = serde_json::to_string(&json_value).unwrap();
        let parsed_req: CompactionRequest = serde_json::from_str(&json).unwrap();
        match parsed_req.compaction_tp {
            CompactionType::InPlaceWithColumnar(ctx) => {
                assert!(ctx.fts_tasks.is_empty());
                assert_eq!(
                    ctx.fts_packed_build_opts,
                    PackedFileBuilderOptions::default()
                );
                assert_eq!(
                    ctx.fts_dedicated_build_opts,
                    DedicatedFileBuilderOptions::default()
                );
            }
            other => panic!("unexpected compaction type: {:?}", other),
        }
    }

    #[test]
    fn test_decode_remote_compaction_error() {
        let encoded = serde_json::to_string(&SchemaOutOfDateInfo {
            schema_ver: 148,
            table_id: 119,
            column_id: 5,
            detail: "null_in_not_null".to_owned(),
        })
        .unwrap();
        let err =
            decode_remote_compaction_error(SCHEMA_OUT_OF_DATE_ERROR_CODE, encoded, "http://worker");
        assert!(matches!(
            err,
            TableError(table::Error::SchemaOutOfDate(SchemaOutOfDateInfo {
                schema_ver: 148,
                table_id: 119,
                column_id: 5,
                ref detail,
            })) if detail == "null_in_not_null"
        ));

        let err = decode_remote_compaction_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "busy".to_owned(),
            "http://worker",
        );
        assert!(matches!(err, RemoteCompactorIsBusy(ref msg) if msg == "busy"));
    }

    #[test]
    fn test_decode_remote_compaction_error_legacy_payload() {
        let err = decode_remote_compaction_error(
            SCHEMA_OUT_OF_DATE_ERROR_CODE,
            "tbl:119 col:5".to_owned(),
            "http://worker",
        );
        assert!(matches!(
            err,
            TableError(table::Error::SchemaOutOfDate(SchemaOutOfDateInfo {
                schema_ver: 0,
                table_id: 0,
                column_id: 0,
                ref detail,
            })) if detail == "tbl:119 col:5"
        ));
    }

    #[test]
    fn test_fts_request_layout_fields_serde_backward_compatibility() {
        let mut req = CompactionRequest::default();
        req.compaction_tp = CompactionType::FtsCreateL0(FtsCreateL0Update::default());

        let mut json_value = serde_json::to_value(&req).unwrap();
        let create_l0_obj = json_value
            .get_mut("compaction-tp")
            .and_then(|v| v.get_mut("FtsCreateL0"))
            .and_then(|v| v.as_object_mut())
            .expect("FtsCreateL0 JSON object");

        assert!(create_l0_obj.contains_key("tracked_index_metas"));
        create_l0_obj.remove("tracked_index_metas");

        let json = serde_json::to_string(&json_value).unwrap();
        let parsed_req: CompactionRequest = serde_json::from_str(&json).unwrap();
        match parsed_req.compaction_tp {
            CompactionType::FtsCreateL0(ctx) => {
                assert!(ctx.tracked_index_metas.is_empty());
            }
            other => panic!("unexpected compaction type: {:?}", other),
        }

        let mut req = CompactionRequest::default();
        req.compaction_tp = CompactionType::FtsAddIndex(FtsAddIndexUpdate::default());

        let mut json_value = serde_json::to_value(&req).unwrap();
        let add_index_obj = json_value
            .get_mut("compaction-tp")
            .and_then(|v| v.get_mut("FtsAddIndex"))
            .and_then(|v| v.as_object_mut())
            .expect("FtsAddIndex JSON object");

        assert!(add_index_obj.contains_key("tracked_index_metas_to_add"));
        add_index_obj.remove("tracked_index_metas_to_add");

        let json = serde_json::to_string(&json_value).unwrap();
        let parsed_req: CompactionRequest = serde_json::from_str(&json).unwrap();
        match parsed_req.compaction_tp {
            CompactionType::FtsAddIndex(ctx) => {
                assert!(ctx.tracked_index_metas_to_add.is_empty());
            }
            other => panic!("unexpected compaction type: {:?}", other),
        }
    }

    #[test]
    fn test_tracked_fts_index_meta_update_index_fields_pb_serde_backward_compatibility() {
        let update = TrackedFtsIndexMetaUpdate::from(new_tracked_index_meta(
            11,
            8,
            vec![tracked_field(101), tracked_field(202)],
            FtsFieldLayout::FtsFieldLayoutIndexFieldOrdinalString,
        ));
        let old_index_fields_pb = update
            .index_fields_pb
            .iter()
            .map(|field| field.write_to_bytes().unwrap())
            .collect::<Vec<_>>();

        let serialized = serde_json::to_value(&update).unwrap();
        assert_eq!(
            serialized.get("index_fields_pb").unwrap(),
            &serde_json::to_value(&old_index_fields_pb).unwrap()
        );

        let decoded: TrackedFtsIndexMetaUpdate = serde_json::from_value(serde_json::json!({
            "table_id": 11,
            "index_id": 8,
            "index_fields_pb": old_index_fields_pb,
            "field_layout": FtsFieldLayout::FtsFieldLayoutIndexFieldOrdinalString.value(),
        }))
        .unwrap();
        assert_eq!(
            decoded
                .index_fields_pb
                .iter()
                .map(|field| field.get_col_id())
                .collect::<Vec<_>>(),
            vec![101, 202]
        );
    }

    #[test]
    fn test_tracked_meta_from_schema_for_new_index_uses_initial_layout() {
        let mut legacy_index = FullTextIndexDef::new();
        legacy_index.set_index_id(7);
        legacy_index.set_col_id(101);
        add_fulltext_index_field(&mut legacy_index, 101);
        legacy_index.set_initial_field_layout(FtsFieldLayout::FtsFieldLayoutLegacyBody);

        let mut ordinal_single_col_index = legacy_index.clone();
        ordinal_single_col_index.set_index_id(8);
        ordinal_single_col_index
            .set_initial_field_layout(FtsFieldLayout::FtsFieldLayoutIndexFieldOrdinalString);

        let mut ordinal_multi_col_index = FullTextIndexDef::new();
        ordinal_multi_col_index.set_index_id(9);
        ordinal_multi_col_index.set_col_id(101);
        add_fulltext_index_field(&mut ordinal_multi_col_index, 101);
        add_fulltext_index_field(&mut ordinal_multi_col_index, 202);
        ordinal_multi_col_index
            .set_initial_field_layout(FtsFieldLayout::FtsFieldLayoutIndexFieldOrdinalString);

        let schema = SchemaBuilder::<IntPk>::new(11)
            .column(101, FieldTypeTp::String)
            .column(202, FieldTypeTp::String)
            .fts_index(legacy_index)
            .fts_index(ordinal_single_col_index)
            .fts_index(ordinal_multi_col_index)
            .schema();
        let schema_file = new_schema_file(&[&schema]);

        let legacy_meta = tracked_meta_from_schema_for_new_index(&schema_file, 11, 7).unwrap();
        assert_eq!(legacy_meta.get_index_fields()[0].get_col_id(), 101);
        assert_eq!(
            legacy_meta.get_field_layout(),
            FtsFieldLayout::FtsFieldLayoutLegacyBody
        );

        let ordinal_single_col_meta =
            tracked_meta_from_schema_for_new_index(&schema_file, 11, 8).unwrap();
        assert_eq!(
            ordinal_single_col_meta.get_index_fields()[0].get_col_id(),
            101
        );
        assert_eq!(
            ordinal_single_col_meta.get_field_layout(),
            FtsFieldLayout::FtsFieldLayoutIndexFieldOrdinalString
        );

        let ordinal_multi_col_meta =
            tracked_meta_from_schema_for_new_index(&schema_file, 11, 9).unwrap();
        assert_eq!(
            ordinal_multi_col_meta
                .get_index_fields()
                .iter()
                .map(|field| field.get_col_id())
                .collect::<Vec<_>>(),
            vec![101, 202]
        );
        assert_eq!(
            ordinal_multi_col_meta.get_field_layout(),
            FtsFieldLayout::FtsFieldLayoutIndexFieldOrdinalString
        );
    }

    #[test]
    fn test_tracked_meta_from_schema_for_new_index_defaults_unspecified_layout_to_legacy() {
        let mut index = FullTextIndexDef::new();
        index.set_index_id(7);
        index.set_col_id(101);
        add_fulltext_index_field(&mut index, 101);
        assert_eq!(
            index.get_initial_field_layout(),
            FtsFieldLayout::FtsFieldLayoutUnspecified
        );

        let schema = SchemaBuilder::<IntPk>::new(11)
            .column(101, FieldTypeTp::String)
            .fts_index(index)
            .schema();
        // `new_schema_file` writes and reopens schema bytes. Old files omit field 21,
        // so the opened definition must stay UNSPECIFIED until tracking maps it.
        let schema_file = new_schema_file(&[&schema]);
        assert_eq!(
            schema_file.get_table(11).unwrap().fulltext_indexes[0].get_initial_field_layout(),
            FtsFieldLayout::FtsFieldLayoutUnspecified
        );

        let meta = tracked_meta_from_schema_for_new_index(&schema_file, 11, 7).unwrap();
        assert_eq!(
            meta.get_field_layout(),
            FtsFieldLayout::FtsFieldLayoutLegacyBody
        );
        assert_eq!(meta.get_index_fields()[0].get_col_id(), 101);
    }

    #[test]
    fn test_tracked_meta_from_schema_for_new_index_returns_none_when_index_missing() {
        let schema = SchemaBuilder::<IntPk>::new(11)
            .column(101, FieldTypeTp::String)
            .schema();
        let schema_file = new_schema_file(&[&schema]);

        assert!(tracked_meta_from_schema_for_new_index(&schema_file, 11, 7).is_none());
        assert!(tracked_meta_from_schema_for_new_index(&schema_file, 99, 7).is_none());
    }

    #[test]
    fn test_tracked_index_layouts_from_request_or_legacy_schema_falls_back_to_legacy() {
        let mut index = FullTextIndexDef::new();
        index.set_index_id(8);
        index.set_col_id(101);
        add_fulltext_index_field(&mut index, 101);
        add_fulltext_index_field(&mut index, 202);

        let schema = SchemaBuilder::<IntPk>::new(11)
            .column(101, FieldTypeTp::String)
            .column(202, FieldTypeTp::String)
            .fts_index(index)
            .schema();
        let schema_file = new_schema_file(&[&schema]);

        let layouts =
            tracked_index_layouts_from_request_or_legacy_schema(&schema_file, &[(11, 8)], &[])
                .unwrap();
        let legacy_layout = layouts.get(&(11, 8)).unwrap();
        assert_eq!(
            legacy_layout.select_field_layout(101).unwrap().field_name(),
            "body"
        );

        let request_meta = TrackedFtsIndexMetaUpdate::from(new_tracked_index_meta(
            11,
            8,
            vec![tracked_field(101), tracked_field(202)],
            FtsFieldLayout::FtsFieldLayoutIndexFieldOrdinalString,
        ));
        let layouts = tracked_index_layouts_from_request_or_legacy_schema(
            &schema_file,
            &[(11, 8)],
            &[request_meta],
        )
        .unwrap();
        let col_id_layout = layouts.get(&(11, 8)).unwrap();
        assert_eq!(
            col_id_layout.select_field_layout(202).unwrap().field_name(),
            "1"
        );
    }

    fn sst_completion(id: u64, bytes: u64) -> (u64, dfs::Result<FilePersistResult>) {
        let tbl_create = new_table_create_pb(id, 1, WRITE_CF as i32, vec![], vec![], 0);
        (bytes, Ok(FilePersistResult::TableCreate(tbl_create)))
    }

    fn blob_completion(id: u64, bytes: u64) -> (u64, dfs::Result<FilePersistResult>) {
        let blob_create = new_blob_create_pb(id, vec![], vec![], 0);
        (bytes, Ok(FilePersistResult::BlobTableCreate(blob_create)))
    }

    fn failed_completion(bytes: u64) -> (u64, dfs::Result<FilePersistResult>) {
        (bytes, Err(dfs::Error::Other("upload failed".to_string())))
    }

    // An output larger than the cap cannot wait for itself, so with nothing in
    // flight `acquire` charges whatever it is asked for.
    #[tokio::test]
    async fn test_output_uploads_admits_the_first_upload_at_cap_zero() {
        let mut uploads = OutputUploads::new(0);
        uploads.acquire(8 << 20).await.unwrap();
        assert_eq!(uploads.inflight_bytes, 8 << 20);
    }

    #[tokio::test]
    async fn test_output_uploads_acquire_waits_while_the_cap_is_full() {
        let mut uploads = OutputUploads::new(100);
        uploads.acquire(100).await.unwrap();
        tokio::time::timeout(Duration::from_millis(50), uploads.acquire(100))
            .await
            .expect_err("acquire admitted a second output over the cap");

        uploads.tx.send(sst_completion(7, 100)).await.unwrap();
        uploads.acquire(100).await.unwrap();
        assert_eq!(uploads.inflight_bytes, 100);
        // The completion `acquire` consumed is kept, not dropped.
        assert_eq!(uploads.sst_creates.len(), 1);
    }

    // The cap is on bytes held, so a failed upload releases them too. Otherwise
    // `inflight_bytes` never returns to zero.
    #[tokio::test]
    async fn test_output_uploads_failed_upload_releases_its_bytes() {
        let mut uploads = OutputUploads::new(100);
        uploads.acquire(100).await.unwrap();
        uploads.tx.send(failed_completion(100)).await.unwrap();

        uploads.acquire(100).await.unwrap_err();
        assert_eq!(uploads.inflight_bytes, 0);
    }

    #[tokio::test]
    async fn test_output_uploads_finish_reports_a_failed_upload() {
        let mut uploads = OutputUploads::new(100);
        uploads.acquire(100).await.unwrap();
        uploads.tx.send(failed_completion(100)).await.unwrap();

        // The struct still holds a sender, so a drain loop that kept waiting
        // after the last completion would never end.
        let err = tokio::time::timeout(Duration::from_secs(5), uploads.finish())
            .await
            .expect("finish kept waiting on a drained channel")
            .unwrap_err();
        assert!(format!("{}", err).contains("upload failed"), "{}", err);
    }

    #[tokio::test]
    async fn test_output_uploads_finish_without_uploads_returns_empty() {
        let mut uploads = OutputUploads::new(100);
        let (sst_creates, blob_creates) =
            tokio::time::timeout(Duration::from_secs(5), uploads.finish())
                .await
                .expect("finish waited although nothing was in flight")
                .unwrap();
        assert!(sst_creates.is_empty());
        assert!(blob_creates.is_empty());
    }

    #[tokio::test]
    async fn test_output_uploads_finish_returns_what_acquire_collected() {
        let mut uploads = OutputUploads::new(100);
        // The first output fills the cap, so the second output's `acquire` is
        // where the first completion gets collected.
        uploads.acquire(100).await.unwrap();
        uploads.tx.send(sst_completion(1, 100)).await.unwrap();
        uploads.acquire(100).await.unwrap();
        // The tail output is a blob table, so a `finish` returning only what it
        // drained itself would lose the SST.
        uploads.tx.send(blob_completion(2, 100)).await.unwrap();

        let (sst_creates, blob_creates) = uploads.finish().await.unwrap();
        assert_eq!(
            sst_creates.iter().map(|c| c.get_id()).collect::<Vec<_>>(),
            vec![1]
        );
        assert_eq!(
            blob_creates.iter().map(|c| c.get_id()).collect::<Vec<_>>(),
            vec![2]
        );
    }
    /// Rotates at 16 KiB against the ~80 KiB `l1_plus_request_over` writes,
    /// with compression off so `estimated_size` reaches it. Every other
    /// fixture leaves the 16 MiB default and produces a single output.
    fn set_rotating_sst_config(req: &mut CompactionRequest) {
        assert!(
            matches!(req.compaction_tp, CompactionType::L1Plus(_)),
            "the rotation fixture needs an L1Plus request"
        );
        if let CompactionType::L1Plus(compaction) = &mut req.compaction_tp {
            compaction.sst_config = TableBuilderOptions {
                max_table_size: 16 * 1024,
                compression_tps: [NO_COMPRESSION; 3],
                ..Default::default()
            };
        }
    }

    /// Holds every upload long enough that a test can tell whether the
    /// compaction returned before they finished, and counts both ends.
    struct SlowCreateFs {
        inner: InMemFs,
        started: AtomicU64,
        completed: AtomicU64,
    }

    #[async_trait]
    impl dfs::Dfs for SlowCreateFs {
        async fn exists(&self, file_id: u64, opts: dfs::Options) -> dfs::Result<bool> {
            self.inner.exists(file_id, opts).await
        }

        async fn size(&self, file_id: u64, opts: dfs::Options) -> dfs::Result<u64> {
            self.inner.size(file_id, opts).await
        }

        async fn read_file(&self, file_id: u64, opts: dfs::Options) -> dfs::Result<Bytes> {
            self.inner.read_file(file_id, opts).await
        }

        async fn create(&self, file_id: u64, data: Bytes, opts: dfs::Options) -> dfs::Result<()> {
            self.started.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(200)).await;
            let res = self.inner.create(file_id, data, opts).await;
            self.completed.fetch_add(1, Ordering::SeqCst);
            res
        }

        async fn remove(&self, file_id: u64, file_len: Option<u64>, opts: dfs::Options) {
            self.inner.remove(file_id, file_len, opts).await;
        }

        async fn permanently_remove(&self, file_id: u64, opts: dfs::Options) -> dfs::Result<()> {
            self.inner.permanently_remove(file_id, opts).await
        }

        fn get_runtime(&self) -> &tokio::runtime::Runtime {
            self.inner.get_runtime()
        }

        fn get_prefix(&self) -> String {
            self.inner.get_prefix()
        }
    }

    /// Hands out one id per call and then fails. One per call so the merge
    /// fails at a chosen rotation instead of after the 64 a batch would cover.
    struct IdAllocatorFailingAfter {
        remaining: AtomicU64,
        next_id: AtomicU64,
    }

    #[async_trait]
    impl IdAllocator for IdAllocatorFailingAfter {
        fn alloc_id(&self, _count: usize) -> Result<Vec<u64>> {
            if self
                .remaining
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_err()
            {
                return Err(Error::ErrAllocId("injected alloc id failure".to_string()));
            }
            Ok(vec![self.next_id.fetch_add(1, Ordering::SeqCst)])
        }

        async fn alloc_id_async(&self, count: usize) -> Result<Vec<u64>> {
            self.alloc_id(count)
        }
    }

    // `acquire` is charged the size of the buffer the build produced, so it
    // cannot run before the build. That ordering is the whole reason a build
    // failure returns with nothing charged, which is what lets `finish`
    // terminate instead of waiting on a completion that never comes.
    #[test]
    fn test_persist_sst_charges_what_the_build_produced() {
        use crate::table::sstable::test_util::new_table_builder_for_test;

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let fs: Arc<dyn dfs::Dfs> = Arc::new(InMemFs::new());
        rt.block_on(async {
            let mut builder = new_table_builder_for_test(5000);
            for i in 0..100 {
                let key = format!("{:08}", i);
                let value_buf = Value::encode_buf(0u8, &[0], 1, key.as_bytes());
                builder
                    .add(
                        InnerKey::from_inner_buf(key.as_bytes()),
                        &Value::decode(value_buf.as_slice()),
                        None,
                    )
                    .unwrap();
            }
            let mut uploads = OutputUploads::new(DEFAULT_MAX_INFLIGHT_UPLOAD_SIZE);
            let mut output_compressed_bytes = 0;
            persist_sst(
                5000,
                WRITE_CF,
                1,
                &mut builder,
                &mut uploads,
                fs.clone(),
                dfs::Options::default(),
                &mut output_compressed_bytes,
            )
            .await
            .unwrap();
            let charged = uploads.inflight_bytes;

            let (sst_creates, _) = uploads.finish().await.unwrap();
            assert_eq!(sst_creates.len(), 1);
            let uploaded = fs.read_file(5000, dfs::Options::default()).await.unwrap();
            assert_eq!(
                charged,
                uploaded.len() as u64,
                "the charge did not match the file that was uploaded"
            );
            assert_eq!(uploads.inflight_bytes, 0);
        });
    }

    // Every other compaction fixture builds ~80 KiB against a 16 MiB
    // `max_table_size`, so `compact_for_cf` has never rotated and
    // `OutputUploads::acquire` has never had a second output to throttle. A
    // 1-byte cap makes each output after the first wait for the one before it.
    #[test]
    fn test_compact_for_cf_rotates_outputs_under_a_full_upload_cap() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        // Owned by the test fn, not the async block: `InMemFs` owns a runtime
        // and dropping one inside `block_on` panics.
        let fs: Arc<dyn dfs::Dfs> = Arc::new(InMemFs::new());
        rt.block_on(async {
            let mut req = l1_plus_request_over(&fs, 1, 1, &SstInputFormat::default()).await;
            set_rotating_sst_config(&mut req);
            let mut ctx = compaction_ctx(req, fs.clone(), None);
            ctx.max_inflight_upload_size = 1;

            let cs = local_compact(&ctx).await.unwrap();
            let creates = cs.get_compaction().get_table_creates();
            assert!(
                creates.len() > 1,
                "the fixture produced {} output sst(s), so it never rotated",
                creates.len()
            );
            let mut entries = 0;
            for create in creates {
                entries += dump_sst(&fs, create.get_id()).await.len();
            }
            assert_eq!(entries, 2 * 2000, "rotation lost entries");
        });
    }

    // An upload holds its buffer until it completes, so a compaction that fails
    // mid-merge must not return before its uploads drain.
    #[test]
    fn test_compact_for_cf_drains_uploads_when_the_merge_fails() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let slow = Arc::new(SlowCreateFs {
            inner: InMemFs::new(),
            started: AtomicU64::new(0),
            completed: AtomicU64::new(0),
        });
        let fs: Arc<dyn dfs::Dfs> = slow.clone();
        rt.block_on(async {
            let mut req = l1_plus_request_over(&fs, 1, 1, &SstInputFormat::default()).await;
            set_rotating_sst_config(&mut req);
            // The merge has to run out of ids a few rotations in, so none may
            // come preallocated on the request.
            req.file_ids = vec![];
            let mut ctx = compaction_ctx(req, fs.clone(), None);
            ctx.id_allocator = Arc::new(IdAllocatorFailingAfter {
                remaining: AtomicU64::new(3),
                next_id: AtomicU64::new(5000),
            });
            // Writing the inputs went through `create` too.
            slow.started.store(0, Ordering::SeqCst);
            slow.completed.store(0, Ordering::SeqCst);

            local_compact(&ctx).await.unwrap_err();
            let started = slow.started.load(Ordering::SeqCst);
            let completed = slow.completed.load(Ordering::SeqCst);
            assert!(started > 0, "the merge failed before it spawned an upload");
            assert_eq!(
                completed,
                started,
                "the compaction returned while {} upload(s) were still running",
                started - completed
            );
        });
    }
}
