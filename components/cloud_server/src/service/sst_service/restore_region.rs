// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Region-scoped Classic Restore orchestration on the importer runtime.

use std::{sync::Arc, time::Duration};

use grpcio::{RpcStatus, RpcStatusCode};
use hyper::{Body, Request, StatusCode, Uri, body::HttpBody};
use kvengine::CompactionClient;
use kvproto::{
    encryptionpb::EncryptionMethod,
    import_sstpb::{IngestResponse, RestoreRegionRequest},
    kvrpcpb::ApiVersion,
};
use protobuf::Message;
use rfstore::{
    router::RaftStoreRouter,
    store::{
        Callback, CasualMessage,
        classic_restore::{build_ingest_change_set, worker_protocol as protocol},
    },
};
use security::HttpClient;
use tikv_util::{backoff::ExponentialBackoff, future::paired_future_callback};
use tokio::sync::Semaphore;
use trace_event::types::TraceContext;

use super::{ImportSstService, make_request_header};

type Result<T> = std::result::Result<T, RpcStatus>;

/// Store-local dependencies and admission for Region-scoped Classic Restore.
#[derive(Clone)]
pub struct RestoreRegionService {
    cluster_id: u64,
    api_version: ApiVersion,
    compaction_client: CompactionClient,
    http_client: HttpClient,
    pub(super) slots: Arc<Semaphore>,
}

impl RestoreRegionService {
    /// Uses the engine's shared Worker registry, without compaction retries or
    /// fallback.
    pub fn new(
        cluster_id: u64,
        api_version: ApiVersion,
        concurrency: usize,
        compaction_client: CompactionClient,
        http_client: HttpClient,
    ) -> Self {
        Self {
            cluster_id,
            api_version,
            compaction_client,
            http_client,
            slots: Arc::new(Semaphore::new(concurrency)),
        }
    }

    async fn prepare(
        &self,
        request: protocol::PrepareTaskRequest,
    ) -> Result<protocol::PrepareTaskResult> {
        // A disjoint prefix domain proves there are no target write records.
        // No Worker execution or ingest is needed for that range.
        if !request
            .task_spec
            .source_ssts
            .iter()
            .any(|source| source.cf == protocol::SourceCf::Write)
        {
            return Ok(protocol::PrepareTaskResult {
                outputs: vec![],
                max_ts: 0,
            });
        }
        let body = hyper::body::Bytes::from(
            protocol::encode_prepare_task_request(&request).map_err(request_protocol_error)?,
        );
        drop(request);
        let mut backoff =
            ExponentialBackoff::new(Duration::from_secs(1), Duration::from_secs(10), 5);
        let mut previous = String::new();
        let mut retried_internal = false;
        for attempt in 1..=6 {
            let worker = self.next_worker(&previous);
            let result = if worker.is_empty() {
                Err(PrepareError::Unavailable)
            } else {
                self.prepare_once(&worker, body.clone()).await
            };
            match result {
                Ok(result) => return Ok(result),
                Err(error) => {
                    let retry = error.retryable(&mut retried_internal);
                    if !retry || attempt == 6 {
                        return Err(error.into_status());
                    }
                    // This loop owns only Prepare. Once it returns a result, neither
                    // an Ingest error nor a lost callback can re-enter it.
                    info!("retry Classic Restore Worker Prepare";
                        "attempt" => attempt, "reason" => ?error);
                    previous = worker;
                    tokio::time::sleep(backoff.next_delay().unwrap()).await;
                }
            }
        }
        unreachable!("the final Prepare attempt always returns")
    }

    fn next_worker(&self, previous: &str) -> String {
        if !previous.is_empty() {
            let workers = self.compaction_client.get_remote_compactors();
            if let Some(index) = workers.iter().position(|url| url == previous) {
                return workers[(index + 1) % workers.len()].clone();
            }
        }
        self.compaction_client
            .get_remote_compactor()
            .remote_url()
            .to_owned()
    }

    async fn prepare_once(
        &self,
        worker: &str,
        body: hyper::body::Bytes,
    ) -> std::result::Result<protocol::PrepareTaskResult, PrepareError> {
        let uri = prepare_uri(worker).map_err(|_| PrepareError::Protocol)?;
        let req = Request::builder()
            .method(hyper::Method::POST)
            .uri(uri)
            .header(hyper::header::CONTENT_TYPE, "application/json")
            .body(Body::from(body))
            .map_err(|_| PrepareError::Protocol)?;
        let response = self
            .http_client
            .request(req)
            .await
            .map_err(PrepareError::from_http)?;
        let response_status = response.status();
        let json = response
            .headers()
            .get(hyper::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| {
                matches!(
                    value,
                    "application/json" | "application/json; charset=utf-8"
                )
            });
        // Authentication and missing-route responses may not use Worker JSON.
        if matches!(
            response_status,
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
        ) {
            return Err(PrepareError::Worker(
                protocol::ErrorReason::PermissionDenied,
            ));
        }
        if !json {
            return Err(
                if matches!(
                    response_status,
                    StatusCode::NOT_FOUND | StatusCode::NOT_IMPLEMENTED
                ) {
                    PrepareError::Incompatible
                } else {
                    PrepareError::Protocol
                },
            );
        }
        let limit = if response_status.is_success() {
            protocol::MAX_BUILD_RESULT_BYTES
        } else {
            protocol::MAX_ERROR_RESPONSE_BYTES
        };
        let mut body = response.into_body();
        let mut bytes = Vec::new();
        while let Some(chunk) = body.data().await {
            let chunk = chunk.map_err(|_| PrepareError::Unavailable)?;
            if chunk.len() > limit.saturating_sub(bytes.len()) {
                return Err(PrepareError::Protocol);
            }
            bytes.extend_from_slice(&chunk);
        }
        if !response_status.is_success() {
            let error =
                protocol::decode_error_response(&bytes).map_err(|_| PrepareError::Protocol)?;
            let reason = error.reason().ok_or(PrepareError::Incompatible)?;
            if reason.http_status() != response_status.as_u16()
                && !(reason == protocol::ErrorReason::EndpointUnavailable
                    && response_status == StatusCode::NOT_FOUND)
            {
                return Err(PrepareError::Protocol);
            }
            return Err(PrepareError::Worker(reason));
        }
        protocol::decode_prepare_task_result(&bytes).map_err(|_| PrepareError::Protocol)
    }
}

/// Errors are local to Prepare; they never describe Raft submission state.
#[derive(Debug)]
enum PrepareError {
    Worker(protocol::ErrorReason),
    Unavailable,
    Incompatible,
    Protocol,
}

impl PrepareError {
    fn retryable(&self, retried_internal: &mut bool) -> bool {
        match self {
            Self::Unavailable => true,
            Self::Worker(protocol::ErrorReason::Internal) => {
                !std::mem::replace(retried_internal, true)
            }
            Self::Worker(reason) => matches!(
                reason.code(),
                protocol::ErrorCode::Busy | protocol::ErrorCode::Unavailable
            ),
            _ => false,
        }
    }

    fn from_http(error: security::HttpClientError) -> Self {
        // Inspect typed nested errors before treating a failed connection as
        // transient; TLS failures must not consume repeated Prepare work.
        use std::error::Error;

        use security::HttpClientError;
        let mut cause: &dyn Error = &error;
        loop {
            if let Some(io) = cause.downcast_ref::<std::io::Error>() {
                if matches!(
                    io.kind(),
                    std::io::ErrorKind::PermissionDenied
                        | std::io::ErrorKind::InvalidInput
                        | std::io::ErrorKind::InvalidData
                ) {
                    return Self::Protocol;
                }
            }
            let Some(next) = cause.source() else {
                break;
            };
            cause = next;
        }
        match error {
            HttpClientError::Hyper(_)
            | HttpClientError::HyperUtil(_)
            | HttpClientError::Timeout(_)
            | HttpClientError::Io(_) => Self::Unavailable,
            _ => Self::Protocol,
        }
    }

    fn into_status(self) -> RpcStatus {
        use protocol::ErrorReason::*;
        let code = match &self {
            Self::Unavailable => RpcStatusCode::UNAVAILABLE,
            Self::Incompatible => RpcStatusCode::UNIMPLEMENTED,
            Self::Protocol => RpcStatusCode::FAILED_PRECONDITION,
            Self::Worker(reason) => match reason {
                AdmissionFull | DependencyUnavailable | Cancelled => RpcStatusCode::UNAVAILABLE,
                Internal => RpcStatusCode::INTERNAL,
                InvalidArgument => RpcStatusCode::INVALID_ARGUMENT,
                PermissionDenied => RpcStatusCode::PERMISSION_DENIED,
                SourceNotFound => RpcStatusCode::NOT_FOUND,
                Corruption => RpcStatusCode::DATA_LOSS,
                ProtocolVersion | EndpointUnavailable | Unsupported => RpcStatusCode::UNIMPLEMENTED,
                TargetMismatch | OutputConflict | LimitExceeded => {
                    RpcStatusCode::FAILED_PRECONDITION
                }
            },
        };
        // Only locally defined enum variants appear here, never remote messages.
        RpcStatus::with_message(code, format!("Classic Restore Prepare failed: {self:?}"))
    }
}

impl<Router: 'static + RaftStoreRouter> ImportSstService<Router> {
    pub(super) async fn restore_region_task(
        self,
        mut request: RestoreRegionRequest,
    ) -> Result<IngestResponse> {
        if !matches!(request.get_restore_task_id().len(), 0 | 32) {
            return Err(status(
                RpcStatusCode::INVALID_ARGUMENT,
                "RestoreRegion task ID must be empty or exactly 32 bytes",
            ));
        }
        if request.compute_size() as usize > protocol::MAX_PREPARE_REQUEST_BYTES
            || request.get_sources().len() > protocol::MAX_SOURCE_SSTS
        {
            return Err(status(
                RpcStatusCode::FAILED_PRECONDITION,
                "RestoreRegion request is too large",
            ));
        }
        if request.get_context().get_api_version() != self.restore.api_version {
            return Err(status(
                RpcStatusCode::INVALID_ARGUMENT,
                "RestoreRegion API version differs from Store",
            ));
        }
        let context = request.get_context();
        let trace_ctx =
            TraceContext::from_proto(context.get_trace_id(), context.get_trace_control_flags());
        let snapshot = match Self::async_snapshot(
            trace_ctx,
            self.router.clone(),
            make_request_header(context.clone()),
        )
        .await
        {
            Ok(snapshot) => snapshot,
            Err(error) => {
                let mut response = IngestResponse::default();
                response.set_error(error);
                return Ok(response);
            }
        };
        let range = snapshot_range(
            snapshot.snapshot.get_start_key(),
            snapshot.snapshot.get_end_key(),
        );
        let restore_task_id = request.take_restore_task_id();
        let worker_request = map_request(self.restore.cluster_id, request, &range)?;
        drop(snapshot);
        let region_id = worker_request.task_spec.region_id;
        let region_version = worker_request.task_spec.region_epoch.version;
        let result = self.restore.prepare(worker_request).await?;
        let Some(cs) = build_ingest_change_set(region_id, region_version, restore_task_id, result)
        else {
            return Ok(IngestResponse::default());
        };
        if u64::from(cs.compute_size()) > self.raft_entry_max_size.0 {
            return Err(status(
                RpcStatusCode::FAILED_PRECONDITION,
                "RestoreRegion ingest exceeds Raft entry limit",
            ));
        }
        let (callback, future) = paired_future_callback();
        self.router.send_casual_msg(
            region_id,
            CasualMessage::IngestFiles {
                cs,
                callback: Callback::write(callback),
            },
        );
        let mut result = future.await.map_err(|_| {
            status(
                RpcStatusCode::UNAVAILABLE,
                "RestoreRegion Apply result unavailable",
            )
        })?;
        let mut response = IngestResponse::default();
        if result.response.get_header().has_error() {
            response.set_error(result.response.mut_header().take_error());
        }
        Ok(response)
    }
}

fn status(code: RpcStatusCode, message: &'static str) -> RpcStatus {
    RpcStatus::with_message(code, message.to_owned())
}

fn request_protocol_error(error: protocol::WorkerProtocolError) -> RpcStatus {
    let code = match error.kind() {
        protocol::WorkerProtocolErrorKind::Malformed => RpcStatusCode::INVALID_ARGUMENT,
        protocol::WorkerProtocolErrorKind::TooLarge => RpcStatusCode::FAILED_PRECONDITION,
        protocol::WorkerProtocolErrorKind::Unsupported => RpcStatusCode::UNIMPLEMENTED,
        protocol::WorkerProtocolErrorKind::Internal => RpcStatusCode::INTERNAL,
    };
    status(code, error.safe_message())
}

fn prepare_uri(worker_url: &str) -> Result<Uri> {
    let uri: Uri = worker_url
        .parse()
        .map_err(|_| status(RpcStatusCode::INTERNAL, "invalid registered Worker URI"))?;
    if !matches!(uri.scheme_str(), Some("http" | "https")) || uri.authority().is_none() {
        return Err(status(
            RpcStatusCode::INTERNAL,
            "invalid registered Worker URI",
        ));
    }
    let mut parts = uri.into_parts();
    parts.path_and_query = Some(hyper::http::uri::PathAndQuery::from_static(
        "/classic-restore/v1/prepare",
    ));
    Uri::from_parts(parts)
        .map_err(|_| status(RpcStatusCode::INTERNAL, "invalid registered Worker URI"))
}

fn nonempty(bytes: Vec<u8>) -> Option<Vec<u8>> {
    (!bytes.is_empty()).then_some(bytes)
}

// SnapAccess already exposes logical outer keys, including API V2 keyspace
// prefixes. Its global upper sentinel represents an unbounded Region end.
// The snapshot read validates the requested version before these bounds are
// used.
fn snapshot_range(outer_start: &[u8], outer_end: &[u8]) -> protocol::KeyRange {
    protocol::KeyRange {
        start: nonempty(outer_start.to_vec()),
        end: if outer_end == kvengine::GLOBAL_SHARD_END_KEY {
            None
        } else {
            nonempty(outer_end.to_vec())
        },
    }
}

fn crop_range(region: &protocol::KeyRange, prefix: &[u8]) -> Option<protocol::KeyRange> {
    let start = match &region.start {
        Some(start) if start.as_slice() > prefix => Some(start.clone()),
        _ => nonempty(prefix.to_vec()),
    };
    let prefix_end = nonempty(keys::next_key(prefix));
    let end = match (&region.end, prefix_end) {
        (Some(region_end), Some(prefix_end)) => Some(region_end.clone().min(prefix_end)),
        (Some(region_end), None) => Some(region_end.clone()),
        (None, prefix_end) => prefix_end,
    };
    if matches!((&start, &end), (Some(start), Some(end)) if start >= end) {
        return None;
    }
    Some(protocol::KeyRange { start, end })
}

fn map_request(
    cluster_id: u64,
    mut request: RestoreRegionRequest,
    range: &protocol::KeyRange,
) -> Result<protocol::PrepareTaskRequest> {
    let context = request.take_context();
    let api_version = match context.get_api_version() {
        ApiVersion::V1 => protocol::ApiVersion::V1,
        ApiVersion::V2 => protocol::ApiVersion::V2,
        _ => {
            return Err(status(
                RpcStatusCode::UNIMPLEMENTED,
                "unsupported RestoreRegion API version",
            ));
        }
    };
    let backend = request.take_storage_backend();
    if !backend.has_s3() {
        return Err(status(
            RpcStatusCode::UNIMPLEMENTED,
            "RestoreRegion requires S3 source storage",
        ));
    }
    let s3 = backend.get_s3();
    if !s3.get_storage_class().is_empty()
        || !s3.get_sse().is_empty()
        || !s3.get_acl().is_empty()
        || !s3.get_sse_kms_key_id().is_empty()
        || !s3.get_role_arn().is_empty()
        || !s3.get_external_id().is_empty()
        || s3.get_object_lock_enabled()
        || !matches!(s3.get_provider(), "" | "aws")
        || !s3.get_profile().is_empty()
    {
        return Err(status(
            RpcStatusCode::UNIMPLEMENTED,
            "unsupported RestoreRegion S3 options",
        ));
    }
    let optional_string = |value: &str| (!value.is_empty()).then(|| value.to_owned());
    let credentials = if s3.get_access_key().is_empty()
        && s3.get_secret_access_key().is_empty()
        && s3.get_session_token().is_empty()
    {
        None
    } else {
        Some(protocol::S3Credentials {
            access_key: s3.get_access_key().to_owned(),
            secret_access_key: s3.get_secret_access_key().to_owned(),
            session_token: optional_string(s3.get_session_token()),
        })
    };
    let cipher = if request.has_cipher_info() {
        let cipher = request.get_cipher_info();
        let cipher_type = match cipher.get_cipher_type() {
            EncryptionMethod::Aes128Ctr => protocol::CipherType::Aes128Ctr,
            EncryptionMethod::Aes192Ctr => protocol::CipherType::Aes192Ctr,
            EncryptionMethod::Aes256Ctr => protocol::CipherType::Aes256Ctr,
            EncryptionMethod::Sm4Ctr => protocol::CipherType::Sm4Ctr,
            _ => {
                return Err(status(
                    RpcStatusCode::UNIMPLEMENTED,
                    "unsupported RestoreRegion cipher",
                ));
            }
        };
        Some(protocol::Cipher {
            cipher_type,
            key: cipher.get_cipher_key().to_vec(),
        })
    } else {
        None
    };
    let full_range = protocol::KeyRange {
        start: None,
        end: None,
    };
    let mut sources = Vec::with_capacity(request.get_sources().len());
    for mut source in request.take_sources().into_iter() {
        let rewrite = source.take_rewrite_rule();
        if rewrite.get_ignore_after_timestamp() != 0 || rewrite.get_ignore_before_timestamp() != 0 {
            return Err(status(
                RpcStatusCode::UNIMPLEMENTED,
                "RestoreRegion timestamp filtering is unsupported",
            ));
        }
        let cf = match source.get_cf() {
            "write" => protocol::SourceCf::Write,
            "default" => protocol::SourceCf::Default,
            _ => {
                return Err(status(
                    RpcStatusCode::INVALID_ARGUMENT,
                    "RestoreRegion source CF must be write or default",
                ));
            }
        };
        // Unlike Download's legacy mode, this RPC always accepts logical outer
        // prefixes.
        let range = crop_range(&full_range, rewrite.get_new_key_prefix()).unwrap();
        sources.push(protocol::SourceSst {
            name: source.take_name(),
            length: source.get_length(),
            cf,
            range,
            cipher_iv: nonempty(source.take_cipher_iv()),
            rewrite_rule: protocol::RewriteRule {
                old_key_prefix: rewrite.get_old_key_prefix().to_vec(),
                new_key_prefix: rewrite.get_new_key_prefix().to_vec(),
                new_timestamp: rewrite.get_new_timestamp(),
            },
        });
    }
    let mut worker_request = protocol::PrepareTaskRequest {
        task_spec: protocol::TaskSpec {
            target_cluster_id: cluster_id,
            region_id: context.get_region_id(),
            region_epoch: protocol::RegionEpoch {
                version: context.get_region_epoch().get_version(),
                conf_ver: context.get_region_epoch().get_conf_ver(),
            },
            api_version,
            source_backend: protocol::SourceBackend::S3 {
                endpoint: optional_string(s3.get_endpoint()),
                region: optional_string(s3.get_region()),
                bucket: s3.get_bucket().to_owned(),
                prefix: optional_string(s3.get_prefix()),
                force_path_style: Some(s3.get_force_path_style()),
            },
            source_ssts: sources,
        },
        runtime_access: protocol::RuntimeAccess {
            source_credentials: credentials,
            cipher,
        },
    };
    // Validate even sources outside this Region before removing their work.
    worker_request
        .validate(protocol::PrepareRequestDecodePolicy::production())
        .map_err(request_protocol_error)?;
    worker_request.task_spec.source_ssts.retain_mut(|source| {
        if let Some(crop) = crop_range(range, &source.rewrite_rule.new_key_prefix) {
            source.range = crop;
            true
        } else {
            false
        }
    });
    Ok(worker_request)
}

#[cfg(test)]
mod tests {
    use kvproto::import_sstpb::RestoreRegionSource;

    use super::*;

    fn request(prefixes: &[&[u8]]) -> RestoreRegionRequest {
        let mut request = RestoreRegionRequest::default();
        request.mut_context().set_region_id(42);
        request.mut_context().mut_region_epoch().set_version(7);
        request.mut_context().mut_region_epoch().set_conf_ver(3);
        request
            .mut_storage_backend()
            .mut_s3()
            .set_bucket("backup".to_owned());
        request
            .mut_storage_backend()
            .mut_s3()
            .set_provider("aws".to_owned());
        for (index, prefix) in prefixes.iter().enumerate() {
            let mut source = RestoreRegionSource::default();
            source.set_name(format!("write-{index}.sst"));
            source.set_length(100);
            source.set_cf("write".to_owned());
            source
                .mut_rewrite_rule()
                .set_old_key_prefix(b"old/".to_vec());
            source
                .mut_rewrite_rule()
                .set_new_key_prefix(prefix.to_vec());
            request.mut_sources().push(source);
        }
        request
    }

    fn region(start: &[u8], end: &[u8]) -> protocol::KeyRange {
        snapshot_range(
            start,
            if end.is_empty() {
                kvengine::GLOBAL_SHARD_END_KEY
            } else {
                end
            },
        )
    }

    #[test]
    fn test_maps_region_outer_keys_and_crops_each_rewrite_domain() {
        let mapped =
            map_request(12, request(&[b"a/", b"b/", b"c/"]), &region(b"a/m", b"b/t")).unwrap();
        assert_eq!(mapped.task_spec.region_epoch.version, 7);
        assert_eq!(mapped.task_spec.source_ssts.len(), 2);
        let sources = &mapped.task_spec.source_ssts;
        assert_eq!(sources[0].range.start.as_deref(), Some(b"a/m".as_slice()));
        assert_eq!(sources[0].range.end.as_deref(), Some(b"a0".as_slice()));
        assert_eq!(sources[1].range.start.as_deref(), Some(b"b/".as_slice()));
        assert_eq!(sources[1].range.end.as_deref(), Some(b"b/t".as_slice()));
        assert_eq!(sources[0].rewrite_rule.old_key_prefix, b"old/");
        protocol::encode_prepare_task_request(&mapped).unwrap();
    }

    #[test]
    fn test_maps_unbounded_and_api_v2_region_bounds() {
        let global = snapshot_range(b"", kvengine::GLOBAL_SHARD_END_KEY);
        assert!(global.start.is_none());
        assert!(global.end.is_none());
        let keyspace = snapshot_range(b"x\0\0\x01", b"x\0\0\x02");
        assert_eq!(keyspace.start.as_deref(), Some(b"x\0\0\x01".as_slice()));
        assert_eq!(keyspace.end.as_deref(), Some(b"x\0\0\x02".as_slice()));
        let mapped = map_request(12, request(&[b"new/"]), &region(b"", b"")).unwrap();
        assert_eq!(
            mapped.task_spec.source_ssts[0].range.start.as_deref(),
            Some(b"new/".as_slice())
        );
        assert_eq!(
            mapped.task_spec.source_ssts[0].range.end.as_deref(),
            Some(b"new0".as_slice())
        );

        let mut req = request(&[b"x\0\0\x01t"]);
        req.mut_context().set_api_version(ApiVersion::V2);
        let mapped = map_request(12, req, &region(b"x\0\0\x01ta", b"x\0\0\x01tz")).unwrap();
        assert_eq!(mapped.task_spec.api_version, protocol::ApiVersion::V2);
        assert_eq!(
            mapped.task_spec.source_ssts[0].range.start.as_deref(),
            Some(b"x\0\0\x01ta".as_slice())
        );
        protocol::encode_prepare_task_request(&mapped).unwrap();
    }

    #[test]
    fn test_validates_sources_before_discarding_disjoint_domains() {
        let target = region(b"z/", b"z0");
        let mapped = map_request(12, request(&[b"a/"]), &target).unwrap();
        assert!(mapped.task_spec.source_ssts.is_empty());
        let mut invalid = request(&[b"a/"]);
        invalid.mut_sources()[0].set_length(0);
        assert_eq!(
            map_request(12, invalid, &target).unwrap_err().code(),
            RpcStatusCode::INVALID_ARGUMENT
        );
        let mut unsupported = request(&[b"a/"]);
        unsupported.mut_sources()[0]
            .mut_rewrite_rule()
            .set_ignore_after_timestamp(100);
        assert_eq!(
            map_request(12, unsupported, &target).unwrap_err().code(),
            RpcStatusCode::UNIMPLEMENTED
        );
        let mut unsupported = request(&[b"a/"]);
        unsupported
            .mut_storage_backend()
            .mut_s3()
            .set_role_arn("unsupported-role".to_owned());
        assert_eq!(
            map_request(12, unsupported, &target).unwrap_err().code(),
            RpcStatusCode::UNIMPLEMENTED
        );
    }

    #[test]
    fn test_prepare_uri_preserves_transport_and_replaces_compaction_path() {
        assert_eq!(
            prepare_uri("https://worker:9090/compact?old=true")
                .unwrap()
                .to_string(),
            "https://worker:9090/classic-restore/v1/prepare"
        );
        assert_eq!(
            prepare_uri("http://[::1]:9090/compact")
                .unwrap()
                .to_string(),
            "http://[::1]:9090/classic-restore/v1/prepare"
        );
        assert_eq!(
            prepare_uri("/compact").unwrap_err().code(),
            RpcStatusCode::INTERNAL
        );
    }
}
