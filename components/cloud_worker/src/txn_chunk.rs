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

// Estimate total memory from input capacity, like compaction.
// This multiplier is a heuristic, not a guaranteed peak heap bound.
const TXN_CHUNK_MEMORY_ESTIMATE_FACTOR: usize = 2;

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
    fail::fail_point!("worker_txn_chunk_before_body_read");
    let body = match read_body(body, &mut memory).await {
        Ok(body) => body,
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
    create_txn_chunk(
        chunk_id,
        ctx.dfs.clone(),
        body,
        &keyspace_info,
        ctx.txn_chunk_handler.target_block_size,
        api_version,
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

/// Collect with explicitly controlled capacity, never trusting a length hint to
/// authorize allocation. Reject growth before copying, and drop rather than
/// drain the remaining stream on error.
async fn read_body(
    mut body: Body,
    memory: &mut UploadMemoryReservation,
) -> std::result::Result<Vec<u8>, Response<Body>> {
    let expected = body.size_hint().exact();
    let mut buf = Vec::new();
    if let Some(len) = expected {
        let len = usize::try_from(len)
            .map_err(|_| UploadMemoryReservation::reject("txn_chunk", "memory_receive"))?;
        memory.try_grow_to(len, "memory_receive")?;
        if buf.try_reserve_exact(len).is_err() {
            return Err(UploadMemoryReservation::reject(
                "txn_chunk",
                "memory_receive",
            ));
        }
    }
    while let Some(fragment) = body.data().await {
        let fragment = fragment.map_err(|err| {
            reject_upload(
                "txn_chunk",
                "malformed_input",
                format!("body read failed: {err}"),
            )
        })?;
        let needed = buf
            .len()
            .checked_add(fragment.len())
            .ok_or_else(|| UploadMemoryReservation::reject("txn_chunk", "memory_receive"))?;
        let target = if needed > buf.capacity() {
            let doubled = buf
                .capacity()
                .checked_mul(2)
                .ok_or_else(|| UploadMemoryReservation::reject("txn_chunk", "memory_receive"))?;
            needed.max(doubled).max(8)
        } else {
            buf.capacity()
        };
        let overlap = if target > buf.capacity() { target } else { 0 };
        let peak = buf
            .capacity()
            .checked_add(overlap)
            .and_then(|peak| peak.checked_add(fragment.len()))
            .ok_or_else(|| UploadMemoryReservation::reject("txn_chunk", "memory_receive"))?;
        memory.try_grow_to(peak, "memory_receive")?;
        if target > buf.capacity() && buf.try_reserve_exact(target - buf.len()).is_err() {
            return Err(UploadMemoryReservation::reject(
                "txn_chunk",
                "memory_receive",
            ));
        }
        buf.extend_from_slice(&fragment);
    }
    if expected.is_some_and(|len| len != buf.len() as u64) {
        return Err(reject_upload(
            "txn_chunk",
            "malformed_input",
            "body length mismatch",
        ));
    }
    Ok(buf)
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
    body: Vec<u8>,
    keyspace_info: &KeyspaceInfo,
    target_block_size: usize,
    api_version: u32,
    memory: &mut UploadMemoryReservation,
) -> hyper::Result<Response<Body>> {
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
    // Use capacity to include receive-buffer slack.
    let estimated_memory = match body
        .capacity()
        .checked_mul(TXN_CHUNK_MEMORY_ESTIMATE_FACTOR)
    {
        Some(size) => size,
        None => return Ok(UploadMemoryReservation::reject("txn_chunk", "memory_build")),
    };
    if let Err(response) = memory.try_grow_to(estimated_memory, "memory_build") {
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
        // Prefix encoding and block indexes require sorted inner keys. Checking
        // before mutation also prevents a later prefix from exceeding an earlier
        // entry's key length on malformed, unordered input.
        if previous_key.is_some_and(|key| key > inner_key) {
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
    let mut txn_chunk_buf = vec![];
    if let Err(e) = txn_chunk_builder.finish(&mut txn_chunk_buf) {
        return Ok(reject_upload("txn_chunk", "format_limit", e.to_string()));
    }
    drop(txn_chunk_builder);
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
}

impl TxnChunkHandler {
    pub(crate) fn new(target_block_size: usize) -> Self {
        Self { target_block_size }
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

    use crate::{
        txn_chunk::{CreateTxnChunkResp, KeyspaceInfo, TARGET_BLOCK_SIZE_DEF},
        worker_limiter::{WorkerLimiter, WorkerType},
    };

    // Preserve the buffered test entry point while exercising the production
    // receive accounting before construction.
    async fn create_txn_chunk(
        chunk_id: u64,
        dfs: Arc<dyn Dfs>,
        _parts: http::request::Parts,
        body: bytes::Bytes,
        keyspace_info: &KeyspaceInfo,
        target_block_size: usize,
        api_version: u32,
    ) -> hyper::Result<http::Response<hyper::Body>> {
        let limiter = tikv_util::memory::MemoryLimiter::new(u64::MAX, None);
        let mut memory =
            crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
        let body = super::read_body(body.into(), &mut memory).await.unwrap();
        super::create_txn_chunk(
            chunk_id,
            dfs,
            body,
            keyspace_info,
            target_block_size,
            api_version,
            &mut memory,
        )
        .await
    }

    #[tokio::test]
    async fn test_txn_body_capacity_control_accepts_lengths_and_fragments() {
        for fragment_size in [0, 1, 31, 4096] {
            let data = vec![42; 8193];
            let body = if fragment_size == 0 {
                hyper::Body::from(data.clone())
            } else {
                let fragments: Vec<_> = data
                    .chunks(fragment_size)
                    .map(|fragment| {
                        Ok::<_, std::io::Error>(bytes::Bytes::copy_from_slice(fragment))
                    })
                    .collect();
                hyper::Body::wrap_stream(futures::stream::iter(fragments))
            };
            let limiter = tikv_util::memory::MemoryLimiter::new(65536, None);
            let mut memory =
                crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
            let received = super::read_body(body, &mut memory).await.unwrap();
            assert_eq!(received, data);
            assert!(limiter.used() >= received.capacity() as u64);
            drop(received);
            assert!(limiter.used() > 0);
            drop(memory);
            assert_eq!(limiter.used(), 0);
        }
    }

    #[tokio::test]
    async fn test_txn_body_memory_rejection_stops_polling_and_releases_quota() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        for known_length in [false, true] {
            let polls = Arc::new(AtomicUsize::new(0));
            let count = polls.clone();
            let body = if known_length {
                hyper::Body::from(vec![0; 1024])
            } else {
                hyper::Body::wrap_stream(futures::stream::repeat_with(move || {
                    count.fetch_add(1, Ordering::SeqCst);
                    Ok::<_, std::io::Error>(bytes::Bytes::from_static(&[0; 32]))
                }))
            };
            let limiter = tikv_util::memory::MemoryLimiter::new(100, None);
            let mut memory =
                crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
            let response = super::read_body(body, &mut memory).await.unwrap_err();
            assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(
                polls.load(Ordering::SeqCst),
                if known_length { 0 } else { 2 }
            );
            drop(memory);
            assert_eq!(limiter.used(), 0);
        }
    }

    #[tokio::test]
    async fn test_txn_body_framing_error_releases_partial_receive() {
        let body = hyper::Body::wrap_stream(futures::stream::iter([
            Ok(bytes::Bytes::from_static(b"partial")),
            Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "truncated body",
            )),
        ]));
        let limiter = tikv_util::memory::MemoryLimiter::new(1024, None);
        let mut memory =
            crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
        let response = super::read_body(body, &mut memory).await.unwrap_err();
        assert_eq!(response.status(), http::StatusCode::BAD_REQUEST);
        assert!(limiter.used() > 0);
        drop(memory);
        assert_eq!(limiter.used(), 0);
    }

    fn request_data(api_version: u32) -> Vec<u8> {
        let mut data = vec![];
        data.put_u16_le(8);
        data.extend_from_slice(b"key00001");
        data.push(kvengine::table::OP_PUT);
        if api_version == super::TXN_CHUNK_API_V2 {
            data.push(0);
        }
        data.put_u32_le(100);
        data.extend_from_slice(&[42; 100]);
        data.put_u32_le(crc32fast::hash(&data));
        data
    }

    #[test]
    fn test_txn_upload_build_memory_rejection_never_publishes_and_budget_recovers() {
        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
        dfs.get_runtime().block_on(async {
            for api_version in [super::TXN_CHUNK_API_V1, super::TXN_CHUNK_API_V2] {
                let body = request_data(api_version);
                let budget = (body.capacity() * 2 - 1) as u64;
                let reason = "memory_build";
                let counter = crate::metrics::UPLOAD_REJECTIONS_COUNTER_VEC
                    .with_label_values(&["txn_chunk", reason]);
                let before = counter.get();
                let limiter = tikv_util::memory::MemoryLimiter::new(budget, None);
                let mut memory =
                    crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
                // Isolate build admission: the input fits, but twice its
                // capacity exceeds the budget by one byte.
                memory
                    .try_grow_to(body.capacity(), "memory_receive")
                    .unwrap();
                let response = super::create_txn_chunk(
                    155,
                    dfs.clone(),
                    body,
                    &KeyspaceInfo {
                        encryption_key: None,
                    },
                    TARGET_BLOCK_SIZE_DEF,
                    api_version,
                    &mut memory,
                )
                .await
                .unwrap();
                assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
                assert!(counter.get() > before);
                assert_eq!(
                    hyper::body::to_bytes(response.into_body()).await.unwrap(),
                    reason
                );
                assert!(
                    !dfs.exists(155, dfs::Options::default().with_type(FileType::TxnChunk))
                        .await
                        .unwrap()
                );
                drop(memory);
                assert_eq!(limiter.used(), 0);
                let entire_budget = limiter.acquire(budget).unwrap();
                drop(entire_budget);
            }
        });
    }

    #[test]
    fn test_txn_upload_reserves_twice_input_capacity_or_receive_high_water() {
        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
        dfs.get_runtime().block_on(async {
            for api_version in [super::TXN_CHUNK_API_V1, super::TXN_CHUNK_API_V2] {
                for encrypted in [false, true] {
                    for receive_charge in [1024, 4096] {
                        let encryption_key = encrypted.then(|| {
                            cloud_encryption::MasterKey::new(&[42; 32]).generate_encryption_key()
                        });
                        let mut body = Vec::with_capacity(1024);
                        body.extend_from_slice(&request_data(api_version));
                        assert!(body.capacity() > body.len());
                        let expected = (body.capacity() * 2).max(receive_charge) as u64;
                        // The exact estimate must suffice; it is a total charge,
                        // not extra quota on top of the retained input.
                        let limiter = tikv_util::memory::MemoryLimiter::new(expected, None);
                        let mut memory =
                            crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk")
                                .unwrap();
                        memory
                            .try_grow_to(receive_charge, "memory_receive")
                            .unwrap();
                        let response = super::create_txn_chunk(
                            155,
                            dfs.clone(),
                            body,
                            &KeyspaceInfo { encryption_key },
                            TARGET_BLOCK_SIZE_DEF,
                            api_version,
                            &mut memory,
                        )
                        .await
                        .unwrap();
                        assert_eq!(response.status(), http::StatusCode::OK);
                        assert_eq!(limiter.used(), expected);
                        drop(memory);
                        assert_eq!(limiter.used(), 0);
                    }
                }
            }
        });
    }

    #[test]
    fn test_txn_upload_unknown_length_and_one_byte_fragments() {
        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
        dfs.get_runtime().block_on(async {
            for (api_version, encrypted) in [(1, false), (2, false), (1, true), (2, true)] {
                let encryption_key = encrypted
                    .then(|| cloud_encryption::MasterKey::new(&[42; 32]).generate_encryption_key());
                let data = request_data(api_version);
                let body = hyper::Body::wrap_stream(futures::stream::iter(
                    data.into_iter()
                        .map(|byte| Ok::<_, std::io::Error>(bytes::Bytes::from(vec![byte]))),
                ));
                assert_eq!(hyper::body::HttpBody::size_hint(&body).exact(), None);
                let limiter = tikv_util::memory::MemoryLimiter::new(65536, None);
                let mut memory =
                    crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
                let body = super::read_body(body, &mut memory).await.unwrap();
                let response = super::create_txn_chunk(
                    155,
                    dfs.clone(),
                    body,
                    &KeyspaceInfo {
                        encryption_key: encryption_key.clone(),
                    },
                    TARGET_BLOCK_SIZE_DEF,
                    api_version,
                    &mut memory,
                )
                .await
                .unwrap();
                assert_eq!(response.status(), http::StatusCode::OK);
                assert!(limiter.used() > 0);
                drop(memory);
                assert_eq!(limiter.used(), 0);
                let data = dfs
                    .read_file(155, dfs::Options::default().with_type(FileType::TxnChunk))
                    .await
                    .unwrap();
                let chunk = TxnChunk::new(
                    Arc::new(InMemFile::new(155, data)),
                    BlockCache::None,
                    encryption_key.map_or(EncryptionState::Disabled, EncryptionState::Ready),
                )
                .unwrap();
                let mut iter = kvengine::table::txn_file::TxnChunkIterator::new(chunk, false);
                iter.rewind();
                assert!(iter.valid());
                assert_eq!(iter.key().deref(), b"key00001");
                assert_eq!(iter.get_value(), &[42; 100]);
                iter.next();
                assert!(!iter.valid());
            }
        });
    }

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

    fn txn_chunk_format_version(chunk_data: &[u8]) -> u16 {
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
        for _ in 0..=u16::MAX as usize + 1 {
            data.put_u16_le(1);
            data.push(b'k');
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
