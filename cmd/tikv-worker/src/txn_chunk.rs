use std::{collections::HashMap, sync::Arc};

use bytes::Buf;
use http::{Request, Response, StatusCode};
use hyper::Body;
use kvengine::{
    dfs::Dfs,
    table::txn_file::{TxnChunkBuilder, TxnChunkId},
};

use crate::common::{get_body, get_param, make_response};

pub async fn handle_txn_chunk(
    dfs: Arc<dyn Dfs>,
    req: Request<Body>,
) -> hyper::Result<Response<Body>> {
    let query = req.uri().query().unwrap_or("");
    let query_pairs: HashMap<_, _> = url::form_urlencoded::parse(query.as_bytes()).collect();
    let start_ts = match get_param::<u64>(&query_pairs, "start_ts") {
        None => {
            return Ok(make_response(
                StatusCode::BAD_REQUEST,
                "start_ts is missing",
            ));
        }
        Some(ts) => ts,
    };
    let chunk_id = match get_param::<u32>(&query_pairs, "chunk_id") {
        None => {
            return Ok(make_response(
                StatusCode::BAD_REQUEST,
                "chunk_id is missing",
            ));
        }
        Some(id) => id,
    };
    if *req.method() != http::Method::PUT {
        return Ok(make_response(StatusCode::BAD_REQUEST, "invalid method"));
    }
    let body = get_body(req).await?;
    if body.len() < 4 {
        return Ok(make_response(
            StatusCode::BAD_REQUEST,
            "body is invalid",
        ));
    }
    let data_len = body.len() - 4;
    let checksum = (&body[data_len..]).get_u32_le();
    let mut body_buf = &body[..data_len];
    if crc32c::crc32c(body_buf) != checksum {
        return Ok(make_response(
            StatusCode::BAD_REQUEST,
            "checksum mismatch",
        ));
    }
    let mut txn_chunk_builder = TxnChunkBuilder::new(4096);
    while !body_buf.is_empty() {
        let key_len = body_buf.get_u16_le() as usize;
        let key = &body_buf[..key_len];
        body_buf.advance(key_len);
        let _lock_type = body_buf.get_u8();
        let val_len = body_buf.get_u32_le() as usize;
        let val = &body_buf[..val_len];
        body_buf.advance(val_len);
        txn_chunk_builder.add_entry(key, val);
    }
    drop(body);
    let mut txn_chunk_buf = vec![];
    txn_chunk_builder.finish(&mut txn_chunk_buf);
    let txn_chunk_id = TxnChunkId::new(start_ts, chunk_id);
    if let Err(err) = dfs
        .create_txn_chunk(txn_chunk_id, txn_chunk_buf.into())
        .await
    {
        return Ok(make_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("failed to create txn chunk file {:?}", err),
        ));
    }
    Ok(make_response(StatusCode::OK, ""))
}
