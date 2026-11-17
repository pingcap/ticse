// Copyright 2024 PingCAP, Inc.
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

use std::{collections::HashMap, convert::TryFrom, sync::Arc};

use bytes::Buf;
use cloud_encryption::EncryptionKey;
use http::{Request, Response, StatusCode, header, request::Parts};
use hyper::{Body, body::HttpBody};
use kvengine::{
    dfs::{self, Dfs},
    table::{
        ChecksumType, InnerKey, OP_CHECK_NOT_EXIST, OP_DELETE, OP_INSERT, OP_LOCK, OP_PUT,
        PessimisticAction, TXN_FILE_FORMAT_V1, TXN_FILE_FORMAT_V2, txn_file::TxnChunkBuilder,
    },
};
use tikv_util::math::checked_sum;

use crate::{
    common::{UploadMemoryReservation, get_param, make_response, reject_upload},
    encryption,
    error::Result,
    metrics::UPLOAD_REJECTIONS_COUNTER_VEC,
    server::Context,
    worker_limiter::{Permit, WorkerLimiter},
};
pub(crate) const TARGET_BLOCK_SIZE_DEF: usize = 65536; // 64KB

// the initial API version. Use the same value as `TXN_FILE_FORMAT` value.
const TXN_CHUNK_API_V1: u32 = 1;
// version 2, change the entry format from (op, key, value) to (op,
// pessimistic_action(1byte), key, value); the extra 1 byte "pessimistic_action"
// is used for pessimistic txn mutation.
const TXN_CHUNK_API_V2: u32 = 2;

pub fn is_valid_txn_chunk_api_version(v: u32) -> bool {
    matches!(v, TXN_CHUNK_API_V1 | TXN_CHUNK_API_V2)
}

fn api_version_to_txn_file_format_version(v: u32) -> u16 {
    match v {
        TXN_CHUNK_API_V1 => TXN_FILE_FORMAT_V1,
        TXN_CHUNK_API_V2 => TXN_FILE_FORMAT_V2,
        _ => unreachable!(),
    }
}

/// Txn Chunk API
///
/// * GET /txn_chunk?keyspace_id=<keyspace_id>: query txn file is available for
///   this keyspace or not
///
///   Return: { "available": true/false }
///
/// * POST /txn_chunk?keyspace_id=<keyspace_id>&api_version=<version>: submit
///   data for creating txn chunk.
///
///   Return: { "chunk_id": <chunk_id> }
pub(crate) async fn handle_txn_chunk(
    ctx: Arc<Context>,
    req: Request<Body>,
) -> hyper::Result<Response<Body>> {
    let (parts, body) = req.into_parts();
    let (keyspace_id, api_version) = match parse_request(&parts) {
        Ok(params) => params,
        Err(response) => return Ok(response),
    };
    let _permit = match acquire_permit(&ctx.txn_chunk_limiter, keyspace_id).await {
        Ok(permit) => permit,
        Err(response) => return Ok(response),
    };

    // The spawned worker owns admission through metadata lookup and the DFS PUT,
    // even if the HTTP waiter disconnects. Legacy GET never polls its body.
    if parts.method == http::Method::GET {
        drop(body);
        return handle_availability(ctx, keyspace_id).await;
    }
    let mut memory = match UploadMemoryReservation::new(&ctx.memory_limiter, "txn_chunk") {
        Ok(memory) => memory,
        Err(response) => return Ok(response),
    };
    fail::fail_point!("worker_txn_chunk_before_keyspace_info");
    let keyspace_info = match ctx
        .txn_chunk_handler
        .acquire_keyspace_info(ctx.clone(), keyspace_id)
        .await
    {
        Ok(keyspace_info) => keyspace_info,
        Err(err) => {
            return Ok(make_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("failed to acquire keyspace info {:?}", err),
            ));
        }
    };

    let chunk_id = match ctx.pd.get_tso().await {
        Ok(tso) => tso.into_inner(),
        Err(err) => {
            return Ok(make_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("failed to create txn chunk file {:?}", err),
            ));
        }
    };
    let body = match receive_body(body, &mut memory).await {
        Ok(body) => body,
        Err(response) => return Ok(response),
    };
    create_txn_chunk(
        chunk_id,
        ctx.dfs.clone(),
        parts,
        body,
        &keyspace_info,
        ctx.txn_chunk_handler.target_block_size,
        api_version,
        ctx.txn_chunk_handler.builder_memory_estimate_factor,
        &mut memory,
    )
    .await
}

async fn handle_availability(ctx: Arc<Context>, keyspace_id: u32) -> hyper::Result<Response<Body>> {
    fail::fail_point!("worker_txn_chunk_before_keyspace_info");
    if let Err(err) = ctx
        .txn_chunk_handler
        .acquire_keyspace_info(ctx.clone(), keyspace_id)
        .await
    {
        return Ok(make_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("failed to acquire keyspace info {:?}", err),
        ));
    }
    let json = serde_json::to_string(&GetAvailabilityResp { available: true }).unwrap();
    Ok(Response::builder()
        .header(header::CONTENT_TYPE, "application/json")
        .body(json.into())
        .unwrap())
}

/// Validate without admission, body polling, or metadata work.
fn parse_request(parts: &Parts) -> std::result::Result<(u32, u32), Response<Body>> {
    if parts.method != http::Method::GET && parts.method != http::Method::POST {
        return Err(make_response(StatusCode::BAD_REQUEST, "invalid method"));
    }
    let query = parts.uri.query().unwrap_or("");
    let query_pairs: HashMap<_, _> = url::form_urlencoded::parse(query.as_bytes()).collect();

    let keyspace_id = match get_param::<u32>(&query_pairs, "keyspace_id") {
        None => {
            return Err(make_response(
                StatusCode::BAD_REQUEST,
                "missing keyspace id",
            ));
        }
        Some(keyspace_id) => keyspace_id,
    };
    let api_version = if query_pairs.contains_key("api_version") {
        get_param::<u32>(&query_pairs, "api_version").unwrap_or(0)
    } else {
        TXN_CHUNK_API_V1
    };
    if !is_valid_txn_chunk_api_version(api_version) {
        return Err(make_response(
            StatusCode::BAD_REQUEST,
            format!("invalid api_version '{}'", api_version),
        ));
    }

    Ok((keyspace_id, api_version))
}

async fn acquire_permit(
    limiter: &WorkerLimiter,
    keyspace_id: u32,
) -> std::result::Result<Permit, Response<Body>> {
    let reason =
        match tokio::time::timeout(limiter.wait_timeout(), limiter.acquire_permit(keyspace_id))
            .await
        {
            Ok(Some(permit)) => return Ok(permit),
            Ok(None) => "queue_full",
            Err(_) => "wait_timeout",
        };
    UPLOAD_REJECTIONS_COUNTER_VEC
        .with_label_values(&["txn_chunk", reason])
        .inc();
    Err(make_response(StatusCode::SERVICE_UNAVAILABLE, reason))
}

#[derive(Default, Serialize, Deserialize, Debug)]
#[serde(default)]
pub struct GetAvailabilityResp {
    pub available: bool,
}

#[derive(Default, Serialize, Deserialize, Debug)]
#[serde(default)]
pub struct CreateTxnChunkResp {
    pub chunk_id: u64,
}

pub(crate) async fn create_txn_chunk(
    chunk_id: u64,
    dfs: Arc<dyn Dfs>,
    parts: Parts,
    body: Vec<u8>,
    keyspace_info: &KeyspaceInfo,
    target_block_size: usize,
    api_version: u32,
    builder_memory_estimate_factor: f64,
    memory: &mut UploadMemoryReservation,
) -> hyper::Result<Response<Body>> {
    if parts.method != http::Method::POST {
        return Ok(make_response(StatusCode::BAD_REQUEST, "invalid method"));
    }
    if body.len() < 4 {
        return Ok(reject_upload(
            "txn_chunk",
            "malformed_input",
            "body is invalid",
        ));
    }
    let data_len = body.len() - 4;
    let checksum = (&body[data_len..]).get_u32_le();
    let mut body_buf = &body[..data_len];
    if ChecksumType::Crc32.checksum(body_buf) != checksum {
        return Ok(reject_upload(
            "txn_chunk",
            "malformed_input",
            "checksum mismatch",
        ));
    }
    if let Err(response) = reserve_build_memory(
        body.len(),
        body.capacity(),
        builder_memory_estimate_factor,
        memory,
    ) {
        return Ok(response);
    }
    let file_format = api_version_to_txn_file_format_version(api_version);
    let mut txn_chunk_builder = TxnChunkBuilder::new(
        chunk_id,
        target_block_size,
        keyspace_info.encryption_key.clone(),
        file_format,
    );
    let mut previous_key = None;
    while !body_buf.is_empty() {
        let entry = match decode_entry(&mut body_buf, api_version) {
            Ok(entry) => entry,
            Err(e) => return Ok(reject_upload("txn_chunk", "malformed_input", e)),
        };
        let inner_key = InnerKey::from_outer_key(entry.key);
        // Prefix encoding and block indexes require sorted inner keys. Each
        // transaction key must have exactly one mutation.
        if previous_key.is_some_and(|key| key >= inner_key) {
            return Ok(reject_upload(
                "txn_chunk",
                "malformed_input",
                "out-of-order transaction keys",
            ));
        }
        if let Err(e) = txn_chunk_builder.add_entry(inner_key, entry.op, entry.action, entry.value)
        {
            return Ok(reject_upload("txn_chunk", "format_limit", e.to_string()));
        }
        previous_key = Some(inner_key);
    }
    drop(body);
    // Retain the existing reservation through finalization and output overlap.
    let mut txn_chunk_buf = vec![];
    if let Err(e) = txn_chunk_builder.finish(&mut txn_chunk_buf) {
        return Ok(reject_upload("txn_chunk", "format_limit", e.to_string()));
    }
    drop(txn_chunk_builder);
    // Small chunks and index-heavy output can exceed the heuristic. Charge only
    // the output allocation after the request and builder storage have dropped.
    if let Err(response) = memory.try_resize_to(txn_chunk_buf.capacity(), "memory_finish") {
        return Ok(response);
    }
    let opts = dfs::Options::default().with_type(dfs::FileType::TxnChunk);
    fail::fail_point!("worker_txn_chunk_before_upload");
    if let Err(err) = dfs.create(chunk_id, txn_chunk_buf.into(), opts).await {
        return Ok(make_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("failed to create txn chunk file {:?}", err),
        ));
    }
    let resp = CreateTxnChunkResp { chunk_id };
    let json = serde_json::to_string(&resp).unwrap();
    Ok(Response::builder()
        .header(header::CONTENT_TYPE, "application/json")
        .body(json.into())
        .unwrap())
}

struct Entry<'a> {
    key: &'a [u8],
    op: u8,
    action: PessimisticAction,
    value: &'a [u8],
}

fn take_field<'a>(buf: &mut &'a [u8], len: usize) -> std::result::Result<&'a [u8], String> {
    let (field, rest) = buf
        .split_at_checked(len)
        .ok_or_else(|| "truncated txn entry".to_owned())?;
    *buf = rest;
    Ok(field)
}

fn decode_entry<'a>(
    buf: &mut &'a [u8],
    api_version: u32,
) -> std::result::Result<Entry<'a>, String> {
    let key_len = take_field(buf, 2)?.get_u16_le() as usize;
    let key = take_field(buf, key_len)?;
    let op = take_field(buf, 1)?[0];
    if !matches!(
        op,
        OP_PUT | OP_DELETE | OP_LOCK | OP_INSERT | OP_CHECK_NOT_EXIST
    ) {
        return Err(format!("invalid transaction operation '{}'", op));
    }
    let action = if api_version >= TXN_CHUNK_API_V2 {
        PessimisticAction::try_from(take_field(buf, 1)?[0])?
    } else {
        PessimisticAction::SkipCheck
    };
    let val_len = take_field(buf, 4)?.get_u32_le() as usize;
    let value = take_field(buf, val_len)?;
    Ok(Entry {
        key,
        op,
        action,
        value,
    })
}

#[derive(Clone)]
pub(crate) struct KeyspaceInfo {
    encryption_key: Option<EncryptionKey>,
}

pub(crate) struct TxnChunkHandler {
    target_block_size: usize,
    builder_memory_estimate_factor: f64,
}

impl TxnChunkHandler {
    pub(crate) fn new(target_block_size: usize, builder_memory_estimate_factor: f64) -> Self {
        Self {
            target_block_size,
            builder_memory_estimate_factor,
        }
    }

    async fn acquire_keyspace_info(
        &self,
        ctx: Arc<Context>,
        keyspace_id: u32,
    ) -> Result<KeyspaceInfo> {
        let encryption_key = encryption::load_encryption_key_for_keyspace(
            &ctx.keyspace_encryption_info_cache,
            keyspace_id,
            ctx.pd.clone(),
            ctx.dfs.clone(),
            ctx.encryption_key_manager.clone(),
            &ctx.master_key,
        )
        .await?;

        Ok(KeyspaceInfo { encryption_key })
    }
}

/// Collect the whole request before validating or building any entries. Length
/// hints check framing only; memory admission follows actual received bytes.
async fn receive_body<B>(
    mut body: B,
    memory: &mut UploadMemoryReservation,
) -> std::result::Result<Vec<u8>, Response<Body>>
where
    B: HttpBody<Data = bytes::Bytes> + Unpin,
    B::Error: std::fmt::Display,
{
    let expected = body.size_hint().exact();
    let mut buffer = Vec::new();
    fail::fail_point!("worker_txn_chunk_before_body_read");
    while let Some(fragment) = body.data().await {
        let fragment = fragment.map_err(|err| {
            reject_upload(
                "txn_chunk",
                "malformed_input",
                format!("body read failed: {err}"),
            )
        })?;
        let received = buffer
            .len()
            .checked_add(fragment.len())
            .ok_or_else(|| reject_upload("txn_chunk", "malformed_input", "body length overflow"))?;
        if expected.is_some_and(|len| received as u64 > len) {
            return Err(reject_upload(
                "txn_chunk",
                "malformed_input",
                "body length mismatch",
            ));
        }
        reserve_receive_storage(&mut buffer, fragment.len(), memory)?;
        buffer.extend_from_slice(&fragment);
        fail::fail_point!("worker_txn_chunk_after_body_fragment");
    }
    if expected.is_some_and(|len| buffer.len() as u64 != len) {
        return Err(reject_upload(
            "txn_chunk",
            "malformed_input",
            "body length mismatch",
        ));
    }
    Ok(buffer)
}

/// Charge the fragment and receive storage before copying, including old/new
/// allocation overlap on growth. Grow geometrically for small HTTP fragments.
fn reserve_receive_storage(
    buffer: &mut Vec<u8>,
    fragment_len: usize,
    memory: &mut UploadMemoryReservation,
) -> std::result::Result<(), Response<Body>> {
    let receive_error = || UploadMemoryReservation::reject("txn_chunk", "memory_receive");
    let required_len = buffer
        .len()
        .checked_add(fragment_len)
        .ok_or_else(receive_error)?;
    let growing = required_len > buffer.capacity();
    let planned_capacity = if growing {
        required_len.max(buffer.capacity().saturating_mul(2))
    } else {
        buffer.capacity()
    };
    let old_capacity = if growing { buffer.capacity() } else { 0 };
    let required_memory =
        checked_sum(&[old_capacity, planned_capacity, fragment_len]).ok_or_else(receive_error)?;
    memory.try_grow_to(required_memory, "memory_receive")?;
    if growing {
        buffer
            .try_reserve_exact(planned_capacity - buffer.len())
            .map_err(|_| UploadMemoryReservation::reject("txn_chunk", "memory_receive"))?;
    }
    Ok(())
}

fn reserve_build_memory(
    body_len: usize,
    body_capacity: usize,
    factor: f64,
    memory: &mut UploadMemoryReservation,
) -> std::result::Result<(), Response<Body>> {
    let build_error = || UploadMemoryReservation::reject("txn_chunk", "memory_build");
    let builder_memory = (body_len as f64 * factor).ceil();
    // Reject before the float-to-integer cast, which would otherwise saturate.
    if !builder_memory.is_finite() || builder_memory >= usize::MAX as f64 {
        return Err(build_error());
    }
    let required_memory =
        checked_sum(&[body_capacity, builder_memory as usize]).ok_or_else(build_error)?;
    memory.try_grow_to(required_memory, "memory_build")
}

#[cfg(test)]
mod tests {
    use std::{convert::TryInto, ops::Deref, sync::Arc};

    use bytes::{Buf, BufMut};
    use cloud_encryption::EncryptionState;
    use futures::{FutureExt, StreamExt, executor::block_on};
    use http::Method;
    use kvengine::{
        GLOBAL_SHARD_END_KEY, Iterator, UserMeta, dfs,
        dfs::{Dfs, FileType, InMemFs},
        table::{
            InnerKey, TxnChunk, TxnCtx, TxnFile, TxnFileId, TxnFileIterator, file::InMemFile,
            sstable::BlockCache,
        },
    };

    use super::upload_tests::create_txn_chunk;
    use crate::{
        txn_chunk::{CreateTxnChunkResp, KeyspaceInfo, TARGET_BLOCK_SIZE_DEF},
        worker_limiter::{WorkerLimiter, WorkerType},
    };

    #[tokio::test(start_paused = true)]
    async fn test_txn_chunk_permit_deadline_covers_keyspace_and_global_waits() {
        use std::{task::Poll, time::Duration};

        use tikv_util::sys::SysQuota;

        let quota = SysQuota::cpu_cores_quota();
        let limiter = WorkerLimiter::new(
            4.5 / quota,
            2.5 / quota,
            1.0,
            Duration::from_secs(10),
            8,
            WorkerType::TxnChunk,
        );
        let acquire = |keyspace_id| {
            limiter
                .acquire_permit(keyspace_id)
                .now_or_never()
                .flatten()
                .expect("configured capacity must be immediately available")
        };
        let first = acquire(1);
        let second = acquire(1);
        let third = acquire(2);
        let fourth = acquire(2);

        // Queue a global waiter first, so it takes the next released global slot.
        let mut global_waiter = Box::pin(limiter.acquire_permit(3));
        assert!(futures::poll!(&mut global_waiter).is_pending());
        let start = tokio::time::Instant::now();
        let mut waiter = Box::pin(super::acquire_permit(&limiter, 1));
        assert!(futures::poll!(&mut waiter).is_pending());

        // The txn request spends six seconds waiting for its keyspace permit.
        tokio::time::advance(Duration::from_secs(6)).await;
        drop(first);
        let global_holder = match futures::poll!(&mut global_waiter) {
            Poll::Ready(Some(permit)) => permit,
            _ => panic!("the earlier global waiter must receive the released slot"),
        };
        assert!(futures::poll!(&mut waiter).is_pending());

        // Its global wait gets only the remaining four seconds, not a new timeout.
        tokio::time::advance(Duration::from_secs(4)).await;
        let response = match futures::poll!(&mut waiter) {
            Poll::Ready(Err(response)) => response,
            _ => panic!("the original deadline must cover both semaphore waits"),
        };
        assert_eq!(tokio::time::Instant::now() - start, Duration::from_secs(10));
        assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            hyper::body::to_bytes(response.into_body()).await.unwrap(),
            "wait_timeout"
        );
        drop((second, third, fourth, global_holder));

        // Both keyspace slots and all global slots must be usable after timeout.
        let mut recovered = Vec::new();
        for keyspace_id in [1, 1, 3, 3] {
            let mut acquire = Box::pin(limiter.acquire_permit(keyspace_id));
            match futures::poll!(&mut acquire) {
                Poll::Ready(Some(permit)) => recovered.push(permit),
                _ => panic!("timeout must return every partially acquired permit"),
            }
        }
    }

    pub(super) fn txn_chunk_format_version(chunk_data: &[u8]) -> u16 {
        // Footer layout:
        // u32 index_offset, u32 hash_index_offset, u32 properties_offset, u8 reserved,
        // u8 checksum_type, u16 format_version, u32 magic.
        assert!(chunk_data.len() >= 6);
        u16::from_le_bytes(
            chunk_data[chunk_data.len() - 6..chunk_data.len() - 4]
                .try_into()
                .unwrap(),
        )
    }

    fn assert_rejected_without_file(mut data: Vec<u8>, api_version: u32) {
        data.put_u32_le(crc32fast::hash(&data));
        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
        let (parts, _) = http::Request::builder()
            .method(Method::POST)
            .body(())
            .unwrap()
            .into_parts();
        let response = dfs
            .get_runtime()
            .block_on(create_txn_chunk(
                155,
                dfs.clone(),
                parts,
                data.into(),
                &KeyspaceInfo {
                    encryption_key: None,
                },
                TARGET_BLOCK_SIZE_DEF,
                api_version,
            ))
            .unwrap();
        assert_eq!(response.status(), http::StatusCode::BAD_REQUEST);
        assert!(
            !dfs.get_runtime()
                .block_on(dfs.exists(155, dfs::Options::default().with_type(FileType::TxnChunk)))
                .unwrap()
        );
    }

    #[test]
    fn test_crc_valid_truncated_txn_entries_are_rejected() {
        for version in [super::TXN_CHUNK_API_V1, super::TXN_CHUNK_API_V2] {
            let mut entry = vec![];
            entry.put_u16_le(3);
            entry.extend_from_slice(b"key");
            entry.put_u8(kvengine::table::OP_PUT);
            if version == super::TXN_CHUNK_API_V2 {
                entry.put_u8(0);
            }
            entry.put_u32_le(3);
            entry.extend_from_slice(b"val");
            // A valid first entry ensures rejection never publishes partial output.
            for cut in 1..entry.len() {
                let mut data = entry.clone();
                data.extend_from_slice(&entry[..cut]);
                assert_rejected_without_file(data, version);
            }
            for op in [3, 5, 7, 255] {
                let mut invalid_op = entry.clone();
                invalid_op[5] = op;
                assert_rejected_without_file(invalid_op, version);
            }
            if version == super::TXN_CHUNK_API_V2 {
                entry[6] = 3;
                assert_rejected_without_file(entry, version);
            }
            let mut oversized_value = vec![0, 0, kvengine::table::OP_PUT];
            if version == super::TXN_CHUNK_API_V2 {
                oversized_value.push(0);
            }
            oversized_value.put_u32_le(u32::MAX);
            assert_rejected_without_file(oversized_value, version);
        }
    }

    #[test]
    fn test_unordered_txn_keys_cannot_break_prefix_encoding() {
        for version in [super::TXN_CHUNK_API_V1, super::TXN_CHUNK_API_V2] {
            let mut data = vec![];
            // Comparing only the first and last keys would produce a two-byte
            // prefix, which cannot be sliced from the middle one-byte key.
            for key in [b"aa".as_slice(), b"b", b"aaa"] {
                data.put_u16_le(key.len() as u16);
                data.extend_from_slice(key);
                data.push(kvengine::table::OP_PUT);
                if version == super::TXN_CHUNK_API_V2 {
                    data.push(0);
                }
                data.put_u32_le(0);
            }
            assert_rejected_without_file(data, version);
        }
    }

    #[test]
    fn test_txn_address_overflow_does_not_publish() {
        let mut data = vec![];
        for i in 0..=u32::from(u16::MAX) + 1 {
            data.put_u16_le(4);
            data.extend_from_slice(&i.to_be_bytes());
            data.push(kvengine::table::OP_PUT);
            data.put_u32_le(0);
        }
        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
        data.put_u32_le(crc32fast::hash(&data));
        // One entry per block exhausts block addresses; one huge block exhausts
        // key addresses. Neither case depends on a large allocation or budget.
        for block_size in [1, usize::MAX] {
            let (parts, _) = http::Request::builder()
                .method(Method::POST)
                .body(())
                .unwrap()
                .into_parts();
            let response = dfs
                .get_runtime()
                .block_on(create_txn_chunk(
                    155,
                    dfs.clone(),
                    parts,
                    data.clone().into(),
                    &KeyspaceInfo {
                        encryption_key: None,
                    },
                    block_size,
                    super::TXN_CHUNK_API_V1,
                ))
                .unwrap();
            assert_eq!(response.status(), http::StatusCode::BAD_REQUEST);
            let error = dfs
                .get_runtime()
                .block_on(hyper::body::to_bytes(response.into_body()))
                .unwrap();
            assert_eq!(
                error,
                "contents exceed file-format length, count or offset limits"
            );
            assert!(
                !dfs.get_runtime()
                    .block_on(dfs.exists(155, dfs::Options::default()))
                    .unwrap()
            );
        }
    }

    #[test]
    fn test_txn_chunk_request_validation() {
        for (method, query) in [
            (Method::PUT, "keyspace_id=42"),
            (Method::DELETE, "keyspace_id=42"),
            (Method::POST, ""),
            (Method::GET, "keyspace_id=invalid"),
            (Method::POST, "keyspace_id=4294967296"),
            (Method::POST, "keyspace_id=42&api_version=invalid"),
            (Method::POST, "keyspace_id=42&api_version=3"),
        ] {
            let (parts, _) = http::Request::builder()
                .method(method)
                .uri(format!("/txn_chunk?{query}"))
                .body(())
                .unwrap()
                .into_parts();
            assert_eq!(
                super::parse_request(&parts).unwrap_err().status(),
                http::StatusCode::BAD_REQUEST
            );
        }
        for (method, query, expected) in [
            (Method::GET, "keyspace_id=42", (42, 1)),
            (Method::POST, "keyspace_id=0", (0, 1)),
            (Method::POST, "keyspace_id=42&api_version=2", (42, 2)),
        ] {
            let (parts, _) = http::Request::builder()
                .method(method)
                .uri(format!("/txn_chunk?{query}"))
                .body(())
                .unwrap()
                .into_parts();
            assert_eq!(super::parse_request(&parts).unwrap(), expected);
        }
    }

    #[test]
    fn test_create_txn_chunk() {
        let mut req_body = vec![];
        let buf = &mut req_body;
        for i in 0..100 {
            let key = format!("key{:03}", i);
            let val = format!("val{:03}", i);
            buf.put_u16_le(key.len() as u16);
            buf.extend_from_slice(key.as_bytes());
            buf.put_u8(1);
            buf.put_u32_le(val.len() as u32);
            buf.extend_from_slice(val.as_bytes());
        }
        let check_sum = crc32fast::hash(buf);
        buf.put_u32_le(check_sum);
        let chunk_id = 155;
        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
        let req = http::Request::builder()
            .method(Method::POST)
            .body(hyper::Body::from(req_body))
            .unwrap();
        let keyspace_info = KeyspaceInfo {
            encryption_key: None,
        };
        let (parts, body) = req.into_parts();
        let body = block_on(hyper::body::to_bytes(body)).unwrap();
        let mut res = dfs
            .get_runtime()
            .block_on(create_txn_chunk(
                chunk_id,
                dfs.clone(),
                parts,
                body,
                &keyspace_info,
                TARGET_BLOCK_SIZE_DEF,
                super::TXN_CHUNK_API_V1,
            ))
            .unwrap();
        assert!(res.status().is_success());
        let body = dfs
            .get_runtime()
            .block_on(res.body_mut().next())
            .unwrap()
            .unwrap();
        let resp: CreateTxnChunkResp = serde_json::from_slice(body.chunk()).unwrap();
        assert_eq!(resp.chunk_id, 155);
        let opts = dfs::Options::default().with_type(FileType::TxnChunk);
        let chunk_data = dfs
            .get_runtime()
            .block_on(dfs.read_file(chunk_id, opts))
            .unwrap();
        assert!(!chunk_data.is_empty());
        assert_eq!(
            txn_chunk_format_version(&chunk_data),
            kvengine::table::TXN_FILE_FORMAT_V1
        );
        let txn_chunk = TxnChunk::new(
            Arc::new(InMemFile::new(155, chunk_data)),
            BlockCache::None,
            EncryptionState::Disabled,
        )
        .unwrap();
        let user_meta = UserMeta::new(1, 2).to_array().to_vec();
        let lower_bound = InnerKey::from_inner_buf(b"");
        let upper_bound = InnerKey::from_inner_buf(GLOBAL_SHARD_END_KEY);
        let txn_ctx = TxnCtx::new(user_meta.into(), vec![].into(), 2, lower_bound, upper_bound);
        let txn_file = TxnFile::new(TxnFileId::new(1, 1, 1), vec![txn_chunk], txn_ctx).unwrap();
        let mut iter = TxnFileIterator::new(txn_file, false);
        iter.rewind();
        let mut i = 0;
        while iter.valid() {
            assert_eq!(iter.key().deref(), format!("key{:03}", i).as_bytes());
            assert_eq!(iter.value().get_value(), format!("val{:03}", i).as_bytes());
            assert_eq!(iter.get_op(), 1);
            iter.next();
            i += 1;
        }
        assert_eq!(i, 100);
    }

    #[test]
    fn test_create_txn_chunk_v1() {
        let mut req_body = vec![];
        let buf = &mut req_body;
        for i in 0..100 {
            let key = format!("key{:03}", i);
            let val = format!("val{:03}", i);
            buf.put_u16_le(key.len() as u16);
            buf.extend_from_slice(key.as_bytes());
            buf.put_u8(1);
            // pessimistic_action
            buf.put_u8(0);
            buf.put_u32_le(val.len() as u32);
            buf.extend_from_slice(val.as_bytes());
        }
        let check_sum = crc32fast::hash(buf);
        buf.put_u32_le(check_sum);
        let chunk_id = 155;
        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
        let req = http::Request::builder()
            .method(Method::POST)
            .body(hyper::Body::from(req_body))
            .unwrap();
        let keyspace_info = KeyspaceInfo {
            encryption_key: None,
        };
        let (parts, body) = req.into_parts();
        let body = block_on(hyper::body::to_bytes(body)).unwrap();
        let mut res = dfs
            .get_runtime()
            .block_on(create_txn_chunk(
                chunk_id,
                dfs.clone(),
                parts,
                body,
                &keyspace_info,
                TARGET_BLOCK_SIZE_DEF,
                super::TXN_CHUNK_API_V2,
            ))
            .unwrap();
        assert!(res.status().is_success());
        let body = dfs
            .get_runtime()
            .block_on(res.body_mut().next())
            .unwrap()
            .unwrap();
        let resp: CreateTxnChunkResp = serde_json::from_slice(body.chunk()).unwrap();
        assert_eq!(resp.chunk_id, 155);
        let opts = dfs::Options::default().with_type(FileType::TxnChunk);
        let chunk_data = dfs
            .get_runtime()
            .block_on(dfs.read_file(chunk_id, opts))
            .unwrap();
        assert!(!chunk_data.is_empty());
        assert_eq!(
            txn_chunk_format_version(&chunk_data),
            kvengine::table::TXN_FILE_FORMAT_V2
        );
        let txn_chunk = TxnChunk::new(
            Arc::new(InMemFile::new(155, chunk_data)),
            BlockCache::None,
            EncryptionState::Disabled,
        )
        .unwrap();
        let user_meta = UserMeta::new(1, 2).to_array().to_vec();
        let lower_bound = InnerKey::from_inner_buf(b"");
        let upper_bound = InnerKey::from_inner_buf(GLOBAL_SHARD_END_KEY);
        let txn_ctx = TxnCtx::new(user_meta.into(), vec![].into(), 2, lower_bound, upper_bound);
        let txn_file = TxnFile::new(TxnFileId::new(1, 1, 1), vec![txn_chunk], txn_ctx).unwrap();
        let mut iter = TxnFileIterator::new(txn_file, false);
        iter.rewind();
        let mut i = 0;
        while iter.valid() {
            assert_eq!(iter.key().deref(), format!("key{:03}", i).as_bytes());
            assert_eq!(iter.value().get_value(), format!("val{:03}", i).as_bytes());
            assert_eq!(iter.get_op(), 1);
            iter.next();
            i += 1;
        }
        assert_eq!(i, 100);
    }
}

#[cfg(test)]
mod upload_tests;
