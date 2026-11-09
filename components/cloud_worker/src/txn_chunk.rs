// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashMap, sync::Arc};

use bytes::{Buf, Bytes};
use cloud_encryption::EncryptionKey;
use http::{Request, Response, StatusCode, header, request::Parts};
use hyper::Body;
use kvengine::{
    dfs::{self, Dfs},
    table::{ChecksumType, InnerKey, txn_file::TxnChunkBuilder},
};

use crate::{
    common::{get_param, make_response},
    encryption,
    error::Result,
    metrics::UPLOAD_REJECTIONS_COUNTER_VEC,
    server::Context,
    worker_limiter::{Permit, WorkerLimiter},
};
pub(crate) const TARGET_BLOCK_SIZE_DEF: usize = 65536; // 64KB

/// Txn Chunk API
///
/// * GET /txn_chunk?keyspace_id=<keyspace_id>: query txn file is available for
///   this keyspace or not
///
///   Return: { "available": true/false }
///
/// * POST /txn_chunk?keyspace_id=<keyspace_id>: submit data for creating txn
///   chunk.
///
///   Return: { "chunk_id": <chunk_id> }
pub(crate) async fn handle_txn_chunk(
    ctx: Arc<Context>,
    req: Request<Body>,
) -> hyper::Result<Response<Body>> {
    let (parts, body) = req.into_parts();
    let keyspace_id = match parse_request(&parts) {
        Ok(params) => params,
        Err(response) => return Ok(response),
    };
    let _permit = match acquire_permit(&ctx.txn_chunk_limiter, keyspace_id).await {
        Ok(permit) => permit,
        Err(response) => return Ok(response),
    };

    // The spawned worker owns admission through metadata lookup and the DFS PUT,
    // even if the HTTP waiter disconnects. Legacy GET never polls its body.
    let body = if parts.method == http::Method::POST {
        fail::fail_point!("worker_txn_chunk_before_body_read");
        hyper::body::to_bytes(body).await?
    } else {
        drop(body);
        Bytes::new()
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

    // TODO: remove this API after client-go is updated.
    if parts.method == http::Method::GET {
        let resp = GetAvailabilityResp { available: true };
        let json = serde_json::to_string(&resp).unwrap();
        return Ok(Response::builder()
            .header(header::CONTENT_TYPE, "application/json")
            .body(json.into())
            .unwrap());
    }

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
        parts,
        body,
        &keyspace_info,
        ctx.txn_chunk_handler.target_block_size,
    )
    .await
}

/// Validate without admission, body polling, or metadata work.
fn parse_request(parts: &Parts) -> std::result::Result<u32, Response<Body>> {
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
    Ok(keyspace_id)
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
    body: Bytes,
    keyspace_info: &KeyspaceInfo,
    target_block_size: usize,
) -> hyper::Result<Response<Body>> {
    if parts.method != http::Method::POST {
        return Ok(make_response(StatusCode::BAD_REQUEST, "invalid method"));
    }
    if body.len() < 4 {
        return Ok(make_response(StatusCode::BAD_REQUEST, "body is invalid"));
    }
    let data_len = body.len() - 4;
    let checksum = (&body[data_len..]).get_u32_le();
    let mut body_buf = &body[..data_len];
    if ChecksumType::Crc32.checksum(body_buf) != checksum {
        return Ok(make_response(StatusCode::BAD_REQUEST, "checksum mismatch"));
    }
    let mut txn_chunk_builder = TxnChunkBuilder::new(
        chunk_id,
        target_block_size,
        keyspace_info.encryption_key.clone(),
    );
    while !body_buf.is_empty() {
        let key_len = body_buf.get_u16_le() as usize;
        let key = &body_buf[..key_len];
        body_buf.advance(key_len);
        let op = body_buf.get_u8();
        let val_len = body_buf.get_u32_le() as usize;
        let val = &body_buf[..val_len];
        body_buf.advance(val_len);
        txn_chunk_builder.add_entry(InnerKey::from_outer_key(key), op, val);
    }
    drop(body);
    let mut txn_chunk_buf = vec![];
    txn_chunk_builder.finish(&mut txn_chunk_buf);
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
    use std::{ops::Deref, sync::Arc};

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
        txn_chunk::{CreateTxnChunkResp, KeyspaceInfo, TARGET_BLOCK_SIZE_DEF, create_txn_chunk},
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

    #[test]
    fn test_txn_chunk_request_validation() {
        for (method, query) in [
            (Method::PUT, "keyspace_id=42"),
            (Method::DELETE, "keyspace_id=42"),
            (Method::POST, ""),
            (Method::GET, "keyspace_id=invalid"),
            (Method::POST, "keyspace_id=4294967296"),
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
            (Method::GET, "keyspace_id=42", 42),
            (Method::POST, "keyspace_id=0", 0),
            // This release has no API-version parameter; unknown parameters
            // remain ignored and do not enable a different file format.
            (Method::POST, "keyspace_id=42&api_version=2", 42),
            (Method::POST, "keyspace_id=42&api_version=invalid", 42),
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
