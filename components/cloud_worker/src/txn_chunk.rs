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
        InnerKey, OP_CHECK_NOT_EXIST, OP_DELETE, OP_INSERT, OP_LOCK, OP_PUT, PessimisticAction,
        TXN_FILE_FORMAT_V1, TXN_FILE_FORMAT_V2, txn_file::TxnChunkBuilder,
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

const TXN_CHUNK_RECEIVE_WINDOW: usize = 64 * 1024;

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
    create_txn_chunk(
        chunk_id,
        ctx.dfs.clone(),
        body,
        &keyspace_info,
        &ctx.txn_chunk_handler,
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
    body: Body,
    keyspace_info: &KeyspaceInfo,
    handler: &TxnChunkHandler,
    api_version: u32,
    memory: &mut UploadMemoryReservation,
) -> hyper::Result<Response<Body>> {
    let file_format = api_version_to_txn_file_format_version(api_version);
    let builder = TxnChunkBuilder::new(
        chunk_id,
        handler.target_block_size,
        keyspace_info.encryption_key.clone(),
        file_format,
    );
    let mut stream =
        TxnChunkStream::new(builder, api_version, handler.builder_memory_estimate_factor);
    if let Err(response) = stream.receive(body, memory).await {
        return Ok(response);
    }
    let txn_chunk_buf = match stream.finish(memory) {
        Ok(output) => output,
        Err(response) => return Ok(response),
    };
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
    encoded_len: usize,
}

/// A speculative in-memory build. Only a successful EOF checksum permits
/// finalization and publication. Buffer reuse must not invalidate ordering
/// state.
struct TxnChunkStream {
    builder: TxnChunkBuilder,
    api_version: u32,
    builder_memory_estimate_factor: f64,
    buffer: Vec<u8>,
    previous_key: Option<Vec<u8>>,
    // Cumulative encoded length of entries added to the builder.
    encoded_entry_bytes: usize,
    crc: crc32fast::Hasher,
}

impl TxnChunkStream {
    fn new(
        builder: TxnChunkBuilder,
        api_version: u32,
        builder_memory_estimate_factor: f64,
    ) -> Self {
        Self {
            builder,
            api_version,
            builder_memory_estimate_factor,
            buffer: Vec::new(),
            previous_key: None,
            encoded_entry_bytes: 0,
            crc: crc32fast::Hasher::new(),
        }
    }

    fn into_builder(self) -> TxnChunkBuilder {
        self.builder
    }

    /// Drop receive storage, retain the batch reservation through finalization,
    /// then charge only the output allocation through upload.
    fn finish(
        self,
        memory: &mut UploadMemoryReservation,
    ) -> std::result::Result<Vec<u8>, Response<Body>> {
        let mut builder = self.into_builder();
        // Retaining the batch reservation over-reserves freed receive storage,
        // but avoids a separate finalization estimate and quota resize.
        let mut output = Vec::new();
        builder
            .finish(&mut output)
            .map_err(|err| reject_upload("txn_chunk", "format_limit", err.to_string()))?;
        drop(builder);
        // The heuristic may underestimate small chunks or index-heavy output.
        // Reconcile with actual output capacity before handing it to DFS.
        memory.try_resize_to(output.capacity(), "memory_finish")?;
        Ok(output)
    }

    async fn receive<B>(
        &mut self,
        mut body: B,
        memory: &mut UploadMemoryReservation,
    ) -> std::result::Result<(), Response<Body>>
    where
        B: HttpBody<Data = bytes::Bytes> + Unpin,
        B::Error: std::fmt::Display,
    {
        // Length hints check framing only; never preallocate or reserve a request.
        let expected = body.size_hint().exact();
        let mut received = 0u64;
        fail::fail_point!("worker_txn_chunk_before_body_read");
        while let Some(fragment) = body.data().await {
            let fragment = fragment.map_err(|err| {
                reject_upload(
                    "txn_chunk",
                    "malformed_input",
                    format!("body read failed: {err}"),
                )
            })?;
            received = received.checked_add(fragment.len() as u64).ok_or_else(|| {
                reject_upload("txn_chunk", "malformed_input", "body length overflow")
            })?;
            if expected.is_some_and(|len| received > len) {
                return Err(reject_upload(
                    "txn_chunk",
                    "malformed_input",
                    "body length mismatch",
                ));
            }
            self.push_fragment(&fragment, memory)?;
        }
        if expected.is_some_and(|len| received != len) {
            return Err(reject_upload(
                "txn_chunk",
                "malformed_input",
                "body length mismatch",
            ));
        }
        self.validate_checksum()
    }

    fn push_fragment(
        &mut self,
        fragment: &[u8],
        memory: &mut UploadMemoryReservation,
    ) -> std::result::Result<(), Response<Body>> {
        // Charge the entire current transport fragment, but copy and parse only
        // bounded slices. Large advertised values do not authorize allocation.
        for batch in fragment.chunks(TXN_CHUNK_RECEIVE_WINDOW) {
            reserve_batch_storage(
                &mut self.buffer,
                self.encoded_entry_bytes,
                fragment.len(),
                batch.len(),
                self.builder_memory_estimate_factor,
                memory,
            )?;
            self.buffer.extend_from_slice(batch);
            self.parse_buffer()?;
        }
        Ok(())
    }

    fn parse_buffer(&mut self) -> std::result::Result<(), Response<Body>> {
        // Keep the trailing 4-byte CRC32 checksum out of entry parsing until EOF.
        let parseable_len = self.buffer.len().saturating_sub(4);
        let mut consumed = 0;
        while let Some(entry) =
            decode_entry(&self.buffer[consumed..parseable_len], self.api_version)
                .map_err(|err| reject_upload("txn_chunk", "malformed_input", err))?
        {
            let inner_key = InnerKey::from_outer_key(entry.key);
            // A transaction has one mutation per key, in strictly increasing order.
            if self
                .previous_key
                .as_deref()
                .is_some_and(|previous| previous >= &inner_key[..])
            {
                return Err(reject_upload(
                    "txn_chunk",
                    "malformed_input",
                    "out-of-order transaction keys",
                ));
            }
            let build_error = || UploadMemoryReservation::reject("txn_chunk", "memory_build");
            let encoded_entry_bytes = self
                .encoded_entry_bytes
                .checked_add(entry.encoded_len)
                .ok_or_else(build_error)?;
            self.builder
                .add_entry(inner_key, entry.op, entry.action, entry.value)
                .map_err(|err| reject_upload("txn_chunk", "format_limit", err.to_string()))?;
            let previous_key = self.previous_key.get_or_insert_with(Vec::new);
            previous_key.clear();
            previous_key.extend_from_slice(&inner_key);
            self.crc
                .update(&self.buffer[consumed..consumed + entry.encoded_len]);
            self.encoded_entry_bytes = encoded_entry_bytes;
            consumed += entry.encoded_len;
        }
        // Compact once per batch, not once per entry.
        if consumed != 0 {
            self.buffer.copy_within(consumed.., 0);
            self.buffer.truncate(self.buffer.len() - consumed);
            fail::fail_point!("worker_txn_chunk_after_parse_batch");
        }
        Ok(())
    }

    fn validate_checksum(&self) -> std::result::Result<(), Response<Body>> {
        let error = if self.buffer.len() < 4 {
            Some("missing or truncated checksum")
        } else if self.buffer.len() > 4 {
            Some("incomplete transaction entry")
        } else if (&self.buffer[..]).get_u32_le() != self.crc.clone().finalize() {
            Some("checksum mismatch")
        } else {
            None
        };
        match error {
            Some(error) => Err(reject_upload("txn_chunk", "malformed_input", error)),
            None => Ok(()),
        }
    }
}

/// Admit an entire batch before allocating receive storage, appending or
/// parsing. Retain the high-water charge through finalization until the builder
/// drops.
fn reserve_batch_storage(
    buffer: &mut Vec<u8>,
    encoded_entry_bytes: usize,
    fragment_len: usize,
    batch_len: usize,
    builder_memory_estimate_factor: f64,
    memory: &mut UploadMemoryReservation,
) -> std::result::Result<(), Response<Body>> {
    let receive_error = || UploadMemoryReservation::reject("txn_chunk", "memory_receive");
    let required_buffer_len = buffer
        .len()
        .checked_add(batch_len)
        .ok_or_else(receive_error)?;
    let planned_capacity = if required_buffer_len > buffer.capacity() {
        required_buffer_len
            .max(buffer.capacity().checked_mul(2).ok_or_else(receive_error)?)
            .max(8)
    } else {
        buffer.capacity()
    };
    // Include buffered bytes as potential builder growth, even across batches.
    // The same estimate allows for builder/output overlap during finalization.
    // Buffered bytes also cover old receive storage during reallocation.
    let build_error = || UploadMemoryReservation::reject("txn_chunk", "memory_build");
    let builder_bytes =
        checked_sum(&[encoded_entry_bytes, required_buffer_len]).ok_or_else(build_error)?;
    let builder_memory = (builder_bytes as f64 * builder_memory_estimate_factor).ceil();
    // Reject before the float-to-integer cast, which would otherwise saturate.
    if !builder_memory.is_finite() || builder_memory >= usize::MAX as f64 {
        return Err(build_error());
    }
    let required_memory = checked_sum(&[builder_memory as usize, fragment_len, planned_capacity])
        .ok_or_else(build_error)?;
    memory.try_grow_to(required_memory, "memory_build")?;
    reserve_receive_storage(buffer, planned_capacity)
}

/// Allocate receive capacity after memory admission, without changing the
/// charge.
fn reserve_receive_storage(
    buffer: &mut Vec<u8>,
    planned_capacity: usize,
) -> std::result::Result<(), Response<Body>> {
    if planned_capacity > buffer.capacity() {
        // Allocator excess capacity is uncharged until the next batch, if any.
        // Together with uncharged builder overhead, this is not a heap/RSS bound.
        buffer
            .try_reserve_exact(planned_capacity - buffer.len())
            .map_err(|_| UploadMemoryReservation::reject("txn_chunk", "memory_receive"))?;
    }
    Ok(())
}

fn take_field<'a>(
    buf: &'a [u8],
    cursor: &mut usize,
    len: usize,
) -> std::result::Result<Option<&'a [u8]>, String> {
    let end = cursor
        .checked_add(len)
        .ok_or_else(|| "txn entry length overflow".to_owned())?;
    let field = buf.get(*cursor..end);
    *cursor = end;
    Ok(field)
}

/// Decode without consuming input. A missing field is incomplete, not invalid;
/// operation/action errors are rejected as soon as those bytes are available.
fn decode_entry(buf: &[u8], api_version: u32) -> std::result::Result<Option<Entry<'_>>, String> {
    let mut cursor = 0;
    let Some(mut key_len) = take_field(buf, &mut cursor, 2)? else {
        return Ok(None);
    };
    let key_len = key_len.get_u16_le() as usize;
    let Some(key) = take_field(buf, &mut cursor, key_len)? else {
        return Ok(None);
    };
    let Some(op) = take_field(buf, &mut cursor, 1)? else {
        return Ok(None);
    };
    let op = op[0];
    if !matches!(
        op,
        OP_PUT | OP_DELETE | OP_LOCK | OP_INSERT | OP_CHECK_NOT_EXIST
    ) {
        return Err(format!("invalid transaction operation '{}'", op));
    }
    let action = if api_version >= TXN_CHUNK_API_V2 {
        let Some(action) = take_field(buf, &mut cursor, 1)? else {
            return Ok(None);
        };
        PessimisticAction::try_from(action[0])?
    } else {
        PessimisticAction::SkipCheck
    };
    let Some(mut val_len) = take_field(buf, &mut cursor, 4)? else {
        return Ok(None);
    };
    let val_len = usize::try_from(val_len.get_u32_le())
        .map_err(|_| "txn value length overflow".to_owned())?;
    let Some(value) = take_field(buf, &mut cursor, val_len)? else {
        return Ok(None);
    };
    Ok(Some(Entry {
        key,
        op,
        action,
        value,
        encoded_len: cursor,
    }))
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

#[cfg(test)]
mod tests {
    use std::{
        convert::{TryFrom, TryInto},
        ops::Deref,
        sync::Arc,
    };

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

    // Preserve the older fixture helpers while exercising streaming construction.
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
        let response = super::create_txn_chunk(
            chunk_id,
            dfs,
            body.into(),
            keyspace_info,
            &new_handler(target_block_size),
            api_version,
            &mut memory,
        )
        .await;
        drop(memory);
        assert_eq!(limiter.used(), 0);
        response
    }

    fn new_handler(target_block_size: usize) -> super::TxnChunkHandler {
        super::TxnChunkHandler::new(target_block_size, 4.0)
    }

    fn new_stream(api_version: u32) -> super::TxnChunkStream {
        super::TxnChunkStream::new(
            kvengine::table::txn_file::TxnChunkBuilder::new(
                155,
                TARGET_BLOCK_SIZE_DEF,
                None,
                super::api_version_to_txn_file_format_version(api_version),
            ),
            api_version,
            4.0,
        )
    }

    #[test]
    fn test_txn_memory_rejection_stops_polling_and_never_publishes() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
        dfs.get_runtime().block_on(async {
            for budget in [100, 300] {
                let polls = Arc::new(AtomicUsize::new(0));
                let count = polls.clone();
                let data = bytes::Bytes::from(request_data(1));
                let body = hyper::Body::wrap_stream(futures::stream::repeat_with(move || {
                    count.fetch_add(1, Ordering::SeqCst);
                    Ok::<_, std::io::Error>(data.clone())
                }));
                let limiter = tikv_util::memory::MemoryLimiter::new(budget, None);
                let mut memory =
                    crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
                let response = super::create_txn_chunk(
                    155,
                    dfs.clone(),
                    body,
                    &KeyspaceInfo {
                        encryption_key: None,
                    },
                    &new_handler(TARGET_BLOCK_SIZE_DEF),
                    1,
                    &mut memory,
                )
                .await
                .unwrap();
                assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
                assert_eq!(
                    hyper::body::to_bytes(response.into_body()).await.unwrap(),
                    "memory_build"
                );
                assert_eq!(polls.load(Ordering::SeqCst), 1);
                assert!(
                    !dfs.exists(155, dfs::Options::default().with_type(FileType::TxnChunk))
                        .await
                        .unwrap()
                );
                drop(memory);
                assert_eq!(limiter.used(), 0);
                drop(limiter.acquire(budget).unwrap());
            }
        });
    }

    #[tokio::test]
    async fn test_txn_body_framing_error_releases_partial_receive() {
        let data = bytes::Bytes::from(request_data(1));
        let body = hyper::Body::wrap_stream(futures::stream::iter([
            Ok(data),
            Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "truncated body",
            )),
        ]));
        let limiter = tikv_util::memory::MemoryLimiter::new(1024, None);
        let mut memory =
            crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
        let mut stream = new_stream(1);
        let response = stream.receive(body, &mut memory).await.unwrap_err();
        assert_eq!(response.status(), http::StatusCode::BAD_REQUEST);
        assert!(stream.previous_key.is_some());
        assert!(limiter.used() > 0);
        drop(stream);
        drop(memory);
        assert_eq!(limiter.used(), 0);
    }

    #[test]
    fn test_txn_stream_error_after_entry_never_publishes() {
        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
        dfs.get_runtime().block_on(async {
            let body = hyper::Body::wrap_stream(futures::stream::iter([
                Ok(bytes::Bytes::from(request_data(1))),
                Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "body failed",
                )),
            ]));
            let limiter = tikv_util::memory::MemoryLimiter::new(1024, None);
            let mut memory =
                crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
            let response = super::create_txn_chunk(
                155,
                dfs.clone(),
                body,
                &KeyspaceInfo {
                    encryption_key: None,
                },
                &new_handler(TARGET_BLOCK_SIZE_DEF),
                1,
                &mut memory,
            )
            .await
            .unwrap();
            assert_eq!(response.status(), http::StatusCode::BAD_REQUEST);
            assert!(
                !dfs.exists(155, dfs::Options::default().with_type(FileType::TxnChunk))
                    .await
                    .unwrap()
            );
            drop(memory);
            assert_eq!(limiter.used(), 0);
        });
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

    fn encode_entry(
        data: &mut Vec<u8>,
        key: &[u8],
        op: u8,
        action: u8,
        value: &[u8],
        version: u32,
    ) {
        data.put_u16_le(key.len() as u16);
        data.extend_from_slice(key);
        data.push(op);
        if version == super::TXN_CHUNK_API_V2 {
            data.push(action);
        }
        data.put_u32_le(value.len() as u32);
        data.extend_from_slice(value);
    }

    #[test]
    fn test_txn_fields_and_checksum_split_at_every_boundary_preserve_file_format() {
        use kvengine::table::{PessimisticAction, txn_file::TxnChunkBuilder};

        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
        dfs.get_runtime().block_on(async {
            for version in [1, 2] {
                for encrypted in [false, true] {
                    let encryption_key = encrypted.then(|| {
                        cloud_encryption::MasterKey::new(&[42; 32]).generate_encryption_key()
                    });
                    let mut data = Vec::new();
                    let mut expected_builder = TxnChunkBuilder::new(
                        155,
                        32,
                        encryption_key.clone(),
                        super::api_version_to_txn_file_format_version(version),
                    );
                    // Cover every operation and action with unique keys,
                    // stripping outer keyspace prefixes before ordering.
                    let ops = [
                        super::OP_PUT,
                        super::OP_DELETE,
                        super::OP_LOCK,
                        super::OP_INSERT,
                        super::OP_CHECK_NOT_EXIST,
                    ];
                    for (i, op) in ops.iter().copied().enumerate() {
                        let key = [b'x', 0, 0, 1, b'a' + i as u8];
                        let action = if version == 2 { (i % 3) as u8 } else { 0 };
                        encode_entry(&mut data, &key, op, action, b"val", version);
                        expected_builder
                            .add_entry(
                                InnerKey::from_outer_key(&key),
                                op,
                                PessimisticAction::try_from(action).unwrap(),
                                b"val",
                            )
                            .unwrap();
                    }
                    data.put_u32_le(crc32fast::hash(&data));
                    let mut expected = Vec::new();
                    expected_builder.finish(&mut expected).unwrap();
                    for cut in 0..=data.len() {
                        let body = hyper::Body::wrap_stream(futures::stream::iter([
                            Ok::<_, std::io::Error>(bytes::Bytes::copy_from_slice(&data[..cut])),
                            Ok(bytes::Bytes::new()),
                            Ok(bytes::Bytes::copy_from_slice(&data[cut..])),
                        ]));
                        let limiter = tikv_util::memory::MemoryLimiter::new(65536, None);
                        let mut memory =
                            crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk")
                                .unwrap();
                        let response = super::create_txn_chunk(
                            155,
                            dfs.clone(),
                            body,
                            &KeyspaceInfo {
                                encryption_key: encryption_key.clone(),
                            },
                            &new_handler(32),
                            version,
                            &mut memory,
                        )
                        .await
                        .unwrap();
                        assert_eq!(response.status(), http::StatusCode::OK, "cut={cut}");
                        drop(memory);
                        assert_eq!(limiter.used(), 0);
                        let output = dfs
                            .read_file(155, dfs::Options::default().with_type(FileType::TxnChunk))
                            .await
                            .unwrap();
                        assert_eq!(output.as_ref(), expected.as_slice());
                        assert_eq!(txn_chunk_format_version(&output), version as u16);
                        let chunk = TxnChunk::new(
                            Arc::new(InMemFile::new(155, output)),
                            BlockCache::None,
                            encryption_key
                                .clone()
                                .map_or(EncryptionState::Disabled, EncryptionState::Ready),
                        )
                        .unwrap();
                        let mut iter =
                            kvengine::table::txn_file::TxnChunkIterator::new(chunk, false);
                        iter.rewind();
                        for i in 0usize..5 {
                            assert!(iter.valid());
                            assert_eq!(&iter.key()[..], &[b'a' + i as u8]);
                            assert_eq!(iter.get_value(), b"val");
                            iter.next();
                        }
                        assert!(!iter.valid());
                    }
                }
            }
        });
    }

    #[tokio::test]
    async fn test_txn_entries_reach_builder_before_eof() {
        let body = hyper::Body::wrap_stream(
            futures::stream::iter([Ok::<_, std::io::Error>(bytes::Bytes::from(request_data(1)))])
                .chain(futures::stream::pending()),
        );
        let limiter = tikv_util::memory::MemoryLimiter::new(65536, None);
        let mut memory =
            crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
        let mut stream = new_stream(1);
        {
            let receive = stream.receive(body, &mut memory);
            tokio::pin!(receive);
            assert!(futures::poll!(&mut receive).is_pending());
        }
        assert_eq!(stream.encoded_entry_bytes, request_data(1).len() - 4);
        assert!(limiter.used() as usize >= stream.encoded_entry_bytes * 4);
        assert_eq!(stream.buffer.len(), 4);
        stream.validate_checksum().unwrap();
        let mut output = Vec::new();
        stream.into_builder().finish(&mut output).unwrap();
        assert!(!output.is_empty());
        drop(memory);
        assert_eq!(limiter.used(), 0);
    }

    #[test]
    fn test_txn_receive_reserves_finalization_headroom_across_batches() {
        for version in [1, 2] {
            let mut data = Vec::new();
            for i in 0..100 {
                encode_entry(
                    &mut data,
                    format!("key{i:08}").as_bytes(),
                    super::OP_PUT,
                    0,
                    &[42; 100],
                    version,
                );
            }
            let encoded_len = data.len();
            data.put_u32_le(crc32fast::hash(&data));
            let body = hyper::Body::wrap_stream(futures::stream::iter(
                data.chunks(128)
                    .map(|chunk| Ok::<_, std::io::Error>(bytes::Bytes::copy_from_slice(chunk)))
                    .collect::<Vec<_>>(),
            ));
            let limiter = tikv_util::memory::MemoryLimiter::new(65536, None);
            let mut memory =
                crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
            let mut stream = new_stream(version);
            block_on(stream.receive(body, &mut memory)).unwrap();
            assert_eq!(stream.encoded_entry_bytes, encoded_len);
            assert!(limiter.used() >= (encoded_len * 4) as u64);

            // Finalization uses the existing reservation even when other work
            // holds all remaining quota.
            let other_charge = limiter.capacity() - limiter.used();
            let other = limiter.acquire(other_charge).unwrap();
            let output = stream.finish(&mut memory).unwrap();
            assert_eq!(limiter.used(), other_charge + output.capacity() as u64);
            drop(output);
            drop(memory);
            assert_eq!(limiter.used(), other_charge);
            drop(other);
            assert_eq!(limiter.used(), 0);
        }
    }

    #[test]
    fn test_txn_receive_capacity_is_independent_of_total_small_entry_bytes() {
        let limiter = tikv_util::memory::MemoryLimiter::new(u64::MAX, None);
        let mut memory =
            crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
        let mut stream = new_stream(1);
        let mut entry = Vec::new();
        let mut crc = crc32fast::Hasher::new();
        let mut high_water = 0;
        // Lazily produce ~11 MiB without retaining the request in the fixture.
        for i in 0..100_000 {
            entry.clear();
            let key = format!("key{i:08}");
            encode_entry(&mut entry, key.as_bytes(), super::OP_PUT, 0, &[42; 100], 1);
            stream.push_fragment(&entry, &mut memory).unwrap();
            crc.update(&entry);
            high_water = high_water.max(stream.buffer.capacity());
        }
        stream
            .push_fragment(&crc.finalize().to_le_bytes(), &mut memory)
            .unwrap();
        stream.validate_checksum().unwrap();
        assert!(stream.encoded_entry_bytes > 10 * 1024 * 1024);
        assert!(high_water <= 4 * entry.len());
        drop(stream);
        drop(memory);
        assert_eq!(limiter.used(), 0);
    }

    #[test]
    fn test_txn_last_entry_waits_for_four_checksum_bytes() {
        for version in [1, 2] {
            let limiter = tikv_util::memory::MemoryLimiter::new(65536, None);
            let mut memory =
                crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
            let mut stream = new_stream(version);
            let data = request_data(version);
            let entry_len = data.len() - 4;
            stream
                .push_fragment(&data[..entry_len], &mut memory)
                .unwrap();
            assert!(stream.previous_key.is_none());
            assert_eq!(stream.encoded_entry_bytes, 0);
            for (i, byte) in data[entry_len..].iter().enumerate() {
                stream.push_fragment(&[*byte], &mut memory).unwrap();
                assert_eq!(stream.previous_key.is_some(), i == 3);
                assert_eq!(
                    stream.encoded_entry_bytes,
                    if i == 3 { entry_len } else { 0 }
                );
            }
            assert_eq!(stream.buffer.len(), 4);
            stream.validate_checksum().unwrap();
            drop(stream);
            drop(memory);
            assert_eq!(limiter.used(), 0);
        }
    }

    #[test]
    fn test_txn_large_fragments_are_processed_in_bounded_windows() {
        let limiter = tikv_util::memory::MemoryLimiter::new(u64::MAX, None);
        let mut memory =
            crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
        let mut stream = new_stream(1);
        let mut data = Vec::new();
        for i in 0..10_000 {
            let key = format!("key{i:08}");
            encode_entry(&mut data, key.as_bytes(), super::OP_PUT, 0, &[42; 100], 1);
        }
        data.put_u32_le(crc32fast::hash(&data));
        stream.push_fragment(&data, &mut memory).unwrap();
        stream.validate_checksum().unwrap();
        assert!(stream.buffer.capacity() <= 3 * super::TXN_CHUNK_RECEIVE_WINDOW);
        assert_eq!(stream.buffer.len(), 4);
    }

    #[tokio::test]
    async fn test_txn_receive_charges_buffered_bytes_before_parsing() {
        let limiter = tikv_util::memory::MemoryLimiter::new(65536, None);
        let mut memory =
            crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
        let mut stream = new_stream(1);
        let data = request_data(1);
        let fragment_len = data.len();
        stream
            .receive(hyper::Body::from(data), &mut memory)
            .await
            .unwrap();
        assert!(stream.previous_key.is_some());
        assert_eq!(
            limiter.used() as usize,
            (stream.encoded_entry_bytes + stream.buffer.len()) * 4
                + stream.buffer.capacity()
                + fragment_len
        );
        drop(stream);
        drop(memory);
        assert_eq!(limiter.used(), 0);
    }

    #[test]
    fn test_txn_batch_reservation_covers_build_and_finish_with_receive_storage() {
        for grow_buffer in [false, true] {
            let mut buffer = vec![0; 32];
            buffer.truncate(31);
            let batch_len = if grow_buffer { 2 } else { 1 };
            let required_buffer_len = buffer.len() + batch_len;
            let expected_capacity = if grow_buffer {
                buffer.capacity() * 2
            } else {
                buffer.capacity()
            };
            let encoded_entry_bytes = 96;
            let fragment_len = 32;
            let parse_peak_bytes =
                (encoded_entry_bytes + required_buffer_len) * 4 + fragment_len + expected_capacity;
            let limiter = tikv_util::memory::MemoryLimiter::new(parse_peak_bytes as u64, None);
            let mut memory =
                crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
            super::reserve_batch_storage(
                &mut buffer,
                encoded_entry_bytes,
                fragment_len,
                batch_len,
                4.0,
                &mut memory,
            )
            .unwrap();
            assert_eq!(limiter.used() as usize, parse_peak_bytes);
            assert!(buffer.capacity() >= required_buffer_len);
            assert_eq!(buffer.len(), 31);
            drop(buffer);
            drop(memory);
            assert_eq!(limiter.used(), 0);
        }
    }

    #[test]
    fn test_txn_batch_fractional_memory_estimate_rounds_up_before_admission() {
        for (factor, expected_charge) in [(1.0, 14), (2.5, 22), (4.0, 29)] {
            for budget in [expected_charge - 1, expected_charge] {
                let mut buffer = Vec::new();
                let limiter = tikv_util::memory::MemoryLimiter::new(budget, None);
                let mut memory =
                    crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
                // ceil((4 encoded bytes + 1 pending byte) * factor),
                // plus a 1-byte fragment and the minimum 8-byte receive capacity.
                let result =
                    super::reserve_batch_storage(&mut buffer, 4, 1, 1, factor, &mut memory);
                if budget < expected_charge {
                    let response = result.unwrap_err();
                    assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
                    assert_eq!(
                        block_on(hyper::body::to_bytes(response.into_body())).unwrap(),
                        "memory_build"
                    );
                    assert_eq!(buffer.capacity(), 0);
                    assert_eq!(limiter.used(), 0);
                } else {
                    result.unwrap();
                    assert!(buffer.capacity() >= 1);
                    assert_eq!(limiter.used(), expected_charge);
                }
                assert!(buffer.is_empty());
                drop(buffer);
                drop(memory);
                assert_eq!(limiter.used(), 0);
            }
        }
    }

    #[test]
    fn test_txn_batch_scaled_estimate_overflow_rejects_before_allocation() {
        for factor in [f64::MAX, usize::MAX as f64] {
            let mut buffer = vec![0; 8];
            let capacity = buffer.capacity();
            let limiter = tikv_util::memory::MemoryLimiter::new(u64::MAX, None);
            let mut memory =
                crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
            let response = super::reserve_batch_storage(&mut buffer, 0, 1, 1, factor, &mut memory)
                .unwrap_err();
            assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(
                block_on(hyper::body::to_bytes(response.into_body())).unwrap(),
                "memory_build"
            );
            assert_eq!(buffer.len(), 8);
            assert_eq!(buffer.capacity(), capacity);
            assert_eq!(limiter.used(), 0);
        }
    }

    #[test]
    fn test_txn_chunk_builder_memory_factor_controls_upload_admission() {
        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
        dfs.get_runtime().block_on(async {
            for version in [1, 2] {
                for (factor, status, chunk_id) in [
                    (2.5, http::StatusCode::OK, 155),
                    (4.0, http::StatusCode::SERVICE_UNAVAILABLE, 156),
                ] {
                    let data = request_data(version);
                    let limiter =
                        tikv_util::memory::MemoryLimiter::new((data.len() * 5) as u64, None);
                    let mut memory =
                        crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
                    let handler = super::TxnChunkHandler::new(TARGET_BLOCK_SIZE_DEF, factor);
                    let response = super::create_txn_chunk(
                        chunk_id,
                        dfs.clone(),
                        data.into(),
                        &KeyspaceInfo {
                            encryption_key: None,
                        },
                        &handler,
                        version,
                        &mut memory,
                    )
                    .await
                    .unwrap();
                    assert_eq!(response.status(), status);
                    if status != http::StatusCode::OK {
                        assert_eq!(
                            hyper::body::to_bytes(response.into_body()).await.unwrap(),
                            "memory_build"
                        );
                    }
                    assert_eq!(
                        dfs.exists(
                            chunk_id,
                            dfs::Options::default().with_type(FileType::TxnChunk)
                        )
                        .await
                        .unwrap(),
                        status == http::StatusCode::OK
                    );
                    drop(memory);
                    assert_eq!(limiter.used(), 0);
                }
            }
        });
    }

    #[test]
    fn test_txn_batch_reservation_includes_existing_capacity_and_retains_high_water() {
        let mut buffer = Vec::with_capacity(256);
        buffer.extend_from_slice(&[0; 8]);
        let limiter = tikv_util::memory::MemoryLimiter::new(1024, None);
        let mut memory =
            crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
        // Existing capacity includes any excess returned by an earlier allocation.
        let expected_charge = (96 + buffer.len() + 8) * 4 + 32 + buffer.capacity();
        super::reserve_batch_storage(&mut buffer, 96, 32, 8, 4.0, &mut memory).unwrap();
        assert_eq!(limiter.used() as usize, expected_charge);
        assert_eq!(buffer.len(), 8);

        buffer.clear();
        super::reserve_batch_storage(&mut buffer, 96, 1, 1, 4.0, &mut memory).unwrap();
        assert_eq!(limiter.used() as usize, expected_charge);
        drop(buffer);
        drop(memory);
        assert_eq!(limiter.used(), 0);
    }

    #[test]
    fn test_txn_batch_length_overflow_rejects_before_allocation() {
        for (encoded_entry_bytes, fragment_len, batch_len, reason) in [
            (0, usize::MAX, usize::MAX, "memory_receive"),
            (usize::MAX, 1, 1, "memory_build"),
            (usize::MAX / 4, 0, 1, "memory_build"),
            (0, usize::MAX, 1, "memory_build"),
            (0, 0, usize::MAX - 8, "memory_build"),
        ] {
            let mut buffer = vec![0; 8];
            let capacity = buffer.capacity();
            let limiter = tikv_util::memory::MemoryLimiter::new(u64::MAX, None);
            let mut memory =
                crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
            let response = super::reserve_batch_storage(
                &mut buffer,
                encoded_entry_bytes,
                fragment_len,
                batch_len,
                4.0,
                &mut memory,
            )
            .unwrap_err();
            assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(
                block_on(hyper::body::to_bytes(response.into_body())).unwrap(),
                reason
            );
            assert_eq!(buffer.len(), 8);
            assert_eq!(buffer.capacity(), capacity);
            assert_eq!(limiter.used(), 0);
        }
    }

    #[test]
    fn test_txn_batch_memory_rejection_precedes_all_builder_insertions() {
        for version in [1, 2] {
            let mut data = Vec::new();
            for key in [b"key00001", b"key00002"] {
                encode_entry(&mut data, key, super::OP_PUT, 0, &[42; 100], version);
            }
            data.put_u32_le(crc32fast::hash(&data));
            // Receive storage alone would fit, but the full batch estimate does
            // not. Neither allocation nor builder insertion may precede admission.
            let required_memory = data.len() * 6;
            let limiter = tikv_util::memory::MemoryLimiter::new((required_memory - 1) as u64, None);
            let mut memory =
                crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
            let mut stream = new_stream(version);
            let response = stream.push_fragment(&data, &mut memory).unwrap_err();
            assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(
                block_on(hyper::body::to_bytes(response.into_body())).unwrap(),
                "memory_build"
            );
            assert_eq!(stream.encoded_entry_bytes, 0);
            assert!(stream.previous_key.is_none());
            assert!(stream.buffer.is_empty());
            assert_eq!(stream.buffer.capacity(), 0);
            drop(stream);
            drop(memory);
            assert_eq!(limiter.used(), 0);
        }
    }

    #[tokio::test]
    async fn test_txn_finish_releases_receive_and_builder_charges() {
        for version in [1, 2] {
            for encrypted in [false, true] {
                for empty in [false, true] {
                    let encryption_key = encrypted.then(|| {
                        cloud_encryption::MasterKey::new(&[42; 32]).generate_encryption_key()
                    });
                    let limiter = tikv_util::memory::MemoryLimiter::new(65536, None);
                    let mut memory =
                        crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
                    let builder = kvengine::table::txn_file::TxnChunkBuilder::new(
                        155,
                        TARGET_BLOCK_SIZE_DEF,
                        encryption_key,
                        super::api_version_to_txn_file_format_version(version),
                    );
                    let mut stream = super::TxnChunkStream::new(builder, version, 4.0);
                    let data = if empty {
                        vec![0; 4]
                    } else {
                        request_data(version)
                    };
                    stream
                        .receive(hyper::Body::from(data), &mut memory)
                        .await
                        .unwrap();
                    // Receive/reallocation high water is retained through
                    // finalization, but must not survive into the DFS upload.
                    memory.try_grow_to(32768, "memory_receive").unwrap();
                    let output = stream.finish(&mut memory).unwrap();
                    assert_eq!(limiter.used() as usize, output.capacity());
                    let available = limiter.capacity() - limiter.used();
                    drop(limiter.acquire(available).unwrap());
                    drop(output);
                    memory.try_resize_to(0, "memory_finish").unwrap();
                    assert_eq!(limiter.used(), 0);
                }
            }
        }
    }

    #[test]
    fn test_txn_finish_memory_rejection_never_publishes_and_budget_recovers() {
        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
        dfs.get_runtime().block_on(async {
            for version in [1, 2] {
                // An empty request fits reception exactly, but its output exceeds
                // the retained reservation. Reconciliation must not publish a file.
                let data = vec![0; 4];
                let budget = (data.len() * 5 + 8) as u64;
                let limiter = tikv_util::memory::MemoryLimiter::new(budget, None);
                let mut memory =
                    crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
                let response = super::create_txn_chunk(
                    155,
                    dfs.clone(),
                    data.into(),
                    &KeyspaceInfo {
                        encryption_key: None,
                    },
                    &new_handler(TARGET_BLOCK_SIZE_DEF),
                    version,
                    &mut memory,
                )
                .await
                .unwrap();
                assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
                assert_eq!(
                    hyper::body::to_bytes(response.into_body()).await.unwrap(),
                    "memory_finish"
                );
                // Failed output growth preserves the full batch reservation;
                // no receive-storage quota was released before finalization.
                assert_eq!(limiter.used(), budget);
                assert!(
                    !dfs.exists(155, dfs::Options::default().with_type(FileType::TxnChunk))
                        .await
                        .unwrap()
                );
                drop(memory);
                assert_eq!(limiter.used(), 0);
                drop(limiter.acquire(budget).unwrap());
            }
        });
    }

    #[tokio::test]
    async fn test_txn_advertised_value_length_does_not_allocate_until_bytes_arrive() {
        for version in [1, 2] {
            let mut data = Vec::new();
            encode_entry(&mut data, b"key", super::OP_PUT, 0, b"", version);
            let end = data.len();
            data[end - 4..].copy_from_slice(&u32::MAX.to_le_bytes());
            data.extend_from_slice(&[0; 4]);
            let limiter = tikv_util::memory::MemoryLimiter::new(128, None);
            let mut memory =
                crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
            let mut stream = new_stream(version);
            let response = stream
                .receive(hyper::Body::from(data), &mut memory)
                .await
                .unwrap_err();
            assert_eq!(response.status(), http::StatusCode::BAD_REQUEST);
            assert!(stream.buffer.capacity() < 32);
            assert!(stream.previous_key.is_none());
            assert_eq!(stream.encoded_entry_bytes, 0);
            drop(stream);
            drop(memory);
            assert_eq!(limiter.used(), 0);
        }
    }

    #[test]
    fn test_txn_large_values_span_fragments_with_and_without_encryption() {
        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
        dfs.get_runtime().block_on(async {
            for version in [1, 2] {
                for encrypted in [false, true] {
                    let encryption_key = encrypted.then(|| {
                        cloud_encryption::MasterKey::new(&[42; 32]).generate_encryption_key()
                    });
                    let value = vec![42; 256 * 1024 + 7];
                    let mut data = Vec::new();
                    encode_entry(&mut data, b"key", super::OP_PUT, 0, &value, version);
                    data.put_u32_le(crc32fast::hash(&data));
                    for fragment_size in [0, 1, 4096, 65536] {
                        let body = if fragment_size == 0 {
                            hyper::Body::from(data.clone())
                        } else {
                            let data = bytes::Bytes::copy_from_slice(&data);
                            let fragments =
                                (0..data.len()).step_by(fragment_size).map(move |start| {
                                    Ok::<_, std::io::Error>(
                                        data.slice(start..(start + fragment_size).min(data.len())),
                                    )
                                });
                            hyper::Body::wrap_stream(futures::stream::iter(fragments))
                        };
                        let limiter = tikv_util::memory::MemoryLimiter::new(4 * 1024 * 1024, None);
                        let mut memory =
                            crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk")
                                .unwrap();
                        let response = super::create_txn_chunk(
                            155,
                            dfs.clone(),
                            body,
                            &KeyspaceInfo {
                                encryption_key: encryption_key.clone(),
                            },
                            &new_handler(TARGET_BLOCK_SIZE_DEF),
                            version,
                            &mut memory,
                        )
                        .await
                        .unwrap();
                        assert_eq!(response.status(), http::StatusCode::OK);
                        drop(memory);
                        assert_eq!(limiter.used(), 0);
                        let output = dfs
                            .read_file(155, dfs::Options::default().with_type(FileType::TxnChunk))
                            .await
                            .unwrap();
                        let chunk = TxnChunk::new(
                            Arc::new(InMemFile::new(155, output)),
                            BlockCache::None,
                            encryption_key
                                .clone()
                                .map_or(EncryptionState::Disabled, EncryptionState::Ready),
                        )
                        .unwrap();
                        let mut iter =
                            kvengine::table::txn_file::TxnChunkIterator::new(chunk, false);
                        iter.rewind();
                        assert_eq!(&iter.key()[..], b"key");
                        assert_eq!(iter.get_value(), value);
                        iter.next();
                        assert!(!iter.valid());
                    }
                }
            }
        });
    }

    #[tokio::test]
    async fn test_txn_declared_length_mismatch_releases_quota() {
        use std::{
            pin::Pin,
            task::{Context, Poll},
        };

        struct DeclaredBody {
            data: Option<bytes::Bytes>,
            len: u64,
        }

        impl hyper::body::HttpBody for DeclaredBody {
            type Data = bytes::Bytes;
            type Error = std::io::Error;

            fn poll_data(
                mut self: Pin<&mut Self>,
                _: &mut Context<'_>,
            ) -> Poll<Option<std::io::Result<Self::Data>>> {
                Poll::Ready(self.data.take().map(Ok))
            }

            fn poll_trailers(
                self: Pin<&mut Self>,
                _: &mut Context<'_>,
            ) -> Poll<std::io::Result<Option<http::HeaderMap>>> {
                Poll::Ready(Ok(None))
            }

            fn size_hint(&self) -> hyper::body::SizeHint {
                hyper::body::SizeHint::with_exact(self.len)
            }
        }

        let data = bytes::Bytes::from(request_data(1));
        for len in [data.len() as u64 - 1, data.len() as u64 + 1, u64::MAX] {
            let body = DeclaredBody {
                data: Some(data.clone()),
                len,
            };
            let limiter = tikv_util::memory::MemoryLimiter::new(1024, None);
            let mut memory =
                crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
            let mut stream = new_stream(1);
            let response = stream.receive(body, &mut memory).await.unwrap_err();
            assert_eq!(response.status(), http::StatusCode::BAD_REQUEST);
            assert_eq!(
                hyper::body::to_bytes(response.into_body()).await.unwrap(),
                "body length mismatch"
            );
            drop(stream);
            drop(memory);
            assert_eq!(limiter.used(), 0);
        }
    }

    #[tokio::test]
    async fn test_txn_invalid_fields_and_non_increasing_keys_stop_polling() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        for version in [1, 2] {
            let mut descending = Vec::new();
            encode_entry(&mut descending, b"b", super::OP_PUT, 0, b"", version);
            encode_entry(&mut descending, b"a", super::OP_PUT, 0, b"", version);
            let mut duplicate = Vec::new();
            encode_entry(&mut duplicate, b"a", super::OP_PUT, 0, b"", version);
            encode_entry(&mut duplicate, b"a", super::OP_DELETE, 0, b"", version);
            let mut invalid_op = Vec::new();
            encode_entry(&mut invalid_op, b"k", 255, 0, b"", version);
            let mut cases = vec![descending, duplicate, invalid_op];
            if version == 2 {
                let mut invalid_action = Vec::new();
                encode_entry(&mut invalid_action, b"k", super::OP_PUT, 255, b"", version);
                cases.push(invalid_action);
            }
            for mut data in cases {
                data.extend_from_slice(&[0; 4]);
                let len = data.len();
                let polls = Arc::new(AtomicUsize::new(0));
                let count = polls.clone();
                let body = hyper::Body::wrap_stream(
                    futures::stream::iter(data.into_iter().map(move |byte| {
                        count.fetch_add(1, Ordering::SeqCst);
                        Ok::<_, std::io::Error>(bytes::Bytes::from(vec![byte]))
                    }))
                    .chain(futures::stream::pending()),
                );
                let limiter = tikv_util::memory::MemoryLimiter::new(1024, None);
                let mut memory =
                    crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
                let mut stream = new_stream(version);
                let response = stream.receive(body, &mut memory).await.unwrap_err();
                assert_eq!(response.status(), http::StatusCode::BAD_REQUEST);
                assert!(polls.load(Ordering::SeqCst) <= len);
                drop(stream);
                drop(memory);
                assert_eq!(limiter.used(), 0);
            }
        }
    }

    #[test]
    fn test_txn_empty_previous_key_is_present_and_rejects_duplicates() {
        for version in [1, 2] {
            for duplicate in [false, true] {
                let mut data = Vec::new();
                encode_entry(&mut data, b"", super::OP_PUT, 0, b"", version);
                if duplicate {
                    encode_entry(&mut data, b"", super::OP_DELETE, 0, b"", version);
                }
                data.put_u32_le(crc32fast::hash(&data));
                let limiter = tikv_util::memory::MemoryLimiter::new(1024, None);
                let mut memory =
                    crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
                let mut stream = new_stream(version);
                assert!(stream.previous_key.is_none());
                let result = stream.push_fragment(&data, &mut memory);
                assert_eq!(stream.previous_key.as_deref(), Some(b"".as_slice()));
                if duplicate {
                    let response = result.unwrap_err();
                    assert_eq!(response.status(), http::StatusCode::BAD_REQUEST);
                    assert_eq!(
                        block_on(hyper::body::to_bytes(response.into_body())).unwrap(),
                        "out-of-order transaction keys"
                    );
                } else {
                    result.unwrap();
                    stream.validate_checksum().unwrap();
                }
                drop(stream);
                drop(memory);
                assert_eq!(limiter.used(), 0);
            }
        }
    }

    #[test]
    fn test_txn_duplicate_keys_across_fragments_never_publish_and_release_memory() {
        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
        dfs.get_runtime().block_on(async {
            for version in [1, 2] {
                let key = [b'x', 0, 0, 1, b'a'];
                let mut data = Vec::new();
                encode_entry(&mut data, &key, super::OP_PUT, 0, b"val", version);
                encode_entry(&mut data, &key, super::OP_DELETE, 0, b"", version);
                data.put_u32_le(crc32fast::hash(&data));
                // Splits after the first entry plus four bytes force compaction
                // before the duplicate arrives. Pending EOF verifies early rejection.
                for cut in 0..=data.len() {
                    let body = hyper::Body::wrap_stream(
                        futures::stream::iter([
                            Ok::<_, std::io::Error>(bytes::Bytes::copy_from_slice(&data[..cut])),
                            Ok(bytes::Bytes::copy_from_slice(&data[cut..])),
                        ])
                        .chain(futures::stream::pending()),
                    );
                    let limiter = tikv_util::memory::MemoryLimiter::new(65536, None);
                    let mut memory =
                        crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
                    let response = super::create_txn_chunk(
                        155,
                        dfs.clone(),
                        body,
                        &KeyspaceInfo {
                            encryption_key: None,
                        },
                        &new_handler(TARGET_BLOCK_SIZE_DEF),
                        version,
                        &mut memory,
                    )
                    .await
                    .unwrap();
                    assert_eq!(
                        response.status(),
                        http::StatusCode::BAD_REQUEST,
                        "cut={cut}"
                    );
                    assert_eq!(
                        hyper::body::to_bytes(response.into_body()).await.unwrap(),
                        "out-of-order transaction keys"
                    );
                    assert!(
                        !dfs.exists(155, dfs::Options::default().with_type(FileType::TxnChunk))
                            .await
                            .unwrap()
                    );
                    drop(memory);
                    assert_eq!(limiter.used(), 0);
                    drop(limiter.acquire(65536).unwrap());
                }
            }
        });
    }

    #[test]
    fn test_txn_checksum_errors_and_empty_requests_never_publish_partial_files() {
        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
        dfs.get_runtime().block_on(async {
            for version in [1, 2] {
                let mut mismatch = request_data(version);
                *mismatch.last_mut().unwrap() ^= 1;
                let mut cases = vec![(mismatch, false), (vec![0; 4], true)];
                for len in 0..4 {
                    cases.push((vec![0; len], false));
                }
                for missing in 1..=4 {
                    let mut data = request_data(version);
                    data.truncate(data.len() - missing);
                    cases.push((data, false));
                }
                for (i, (data, valid)) in cases.into_iter().enumerate() {
                    let id = i as u64;
                    let limiter = tikv_util::memory::MemoryLimiter::new(65536, None);
                    let mut memory =
                        crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
                    let response = super::create_txn_chunk(
                        id,
                        dfs.clone(),
                        data.into(),
                        &KeyspaceInfo {
                            encryption_key: None,
                        },
                        &new_handler(TARGET_BLOCK_SIZE_DEF),
                        version,
                        &mut memory,
                    )
                    .await
                    .unwrap();
                    assert_eq!(
                        response.status(),
                        if valid {
                            http::StatusCode::OK
                        } else {
                            http::StatusCode::BAD_REQUEST
                        }
                    );
                    assert_eq!(
                        dfs.exists(id, dfs::Options::default().with_type(FileType::TxnChunk))
                            .await
                            .unwrap(),
                        valid
                    );
                    drop(memory);
                    assert_eq!(limiter.used(), 0);
                }
            }
        });
    }

    #[test]
    fn test_txn_upload_build_memory_rejection_never_publishes_and_budget_recovers() {
        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
        dfs.get_runtime().block_on(async {
            for api_version in [super::TXN_CHUNK_API_V1, super::TXN_CHUNK_API_V2] {
                let body = request_data(api_version);
                let budget = 300;
                let reason = "memory_build";
                let counter = crate::metrics::UPLOAD_REJECTIONS_COUNTER_VEC
                    .with_label_values(&["txn_chunk", reason]);
                let before = counter.get();
                let limiter = tikv_util::memory::MemoryLimiter::new(budget, None);
                let mut memory =
                    crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
                // The current fragment and receive allocation alone would fit,
                // but the full batch's builder-growth estimate does not.
                let response = super::create_txn_chunk(
                    155,
                    dfs.clone(),
                    body.into(),
                    &KeyspaceInfo {
                        encryption_key: None,
                    },
                    &new_handler(TARGET_BLOCK_SIZE_DEF),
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
    fn test_txn_upload_retains_output_instead_of_receive_high_water() {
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
                        let limiter = tikv_util::memory::MemoryLimiter::new(65536, None);
                        let mut memory =
                            crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk")
                                .unwrap();
                        memory
                            .try_grow_to(receive_charge, "memory_receive")
                            .unwrap();
                        let response = super::create_txn_chunk(
                            155,
                            dfs.clone(),
                            body.into(),
                            &KeyspaceInfo { encryption_key },
                            &new_handler(TARGET_BLOCK_SIZE_DEF),
                            api_version,
                            &mut memory,
                        )
                        .await
                        .unwrap();
                        assert_eq!(response.status(), http::StatusCode::OK);
                        let output = dfs
                            .read_file(155, dfs::Options::default().with_type(FileType::TxnChunk))
                            .await
                            .unwrap();
                        assert!(limiter.used() >= output.len() as u64);
                        assert!(limiter.used() < receive_charge as u64);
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
                let response = super::create_txn_chunk(
                    155,
                    dfs.clone(),
                    body,
                    &KeyspaceInfo {
                        encryption_key: encryption_key.clone(),
                    },
                    &new_handler(TARGET_BLOCK_SIZE_DEF),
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
        for i in 0..=u32::from(u16::MAX) + 1 {
            encode_entry(
                &mut data,
                &i.to_be_bytes(),
                super::OP_PUT,
                0,
                b"",
                super::TXN_CHUNK_API_V1,
            );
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
