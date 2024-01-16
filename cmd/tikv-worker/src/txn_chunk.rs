use std::sync::Arc;

use bytes::Buf;
use http::{Request, Response, StatusCode};
use hyper::Body;
use kvengine::{dfs::Dfs, table::txn_file::TxnChunkBuilder};
use pd_client::PdClient;

use crate::{
    common::{get_body, make_response},
    server::Context,
};

pub(crate) async fn handle_txn_chunk(
    ctx: Arc<Context>,
    req: Request<Body>,
) -> hyper::Result<Response<Body>> {
    let chunk_id = match ctx.pd.get_tso().await {
        Ok(tso) => tso.into_inner(),
        Err(err) => {
            return Ok(make_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("failed to create txn chunk file {:?}", err),
            ));
        }
    };
    if *req.method() != http::Method::POST {
        return Ok(make_response(StatusCode::BAD_REQUEST, "invalid method"));
    }
    let body = get_body(req).await?;
    if body.len() < 4 {
        return Ok(make_response(StatusCode::BAD_REQUEST, "body is invalid"));
    }
    let data_len = body.len() - 4;
    let checksum = (&body[data_len..]).get_u32_le();
    let mut body_buf = &body[..data_len];
    if crc32c::crc32c(body_buf) != checksum {
        return Ok(make_response(StatusCode::BAD_REQUEST, "checksum mismatch"));
    }
    let mut txn_chunk_builder = TxnChunkBuilder::new(4096);
    while !body_buf.is_empty() {
        let key_len = body_buf.get_u16_le() as usize;
        let key = &body_buf[..key_len];
        body_buf.advance(key_len);
        let op = body_buf.get_u8();
        let val_len = body_buf.get_u32_le() as usize;
        let val = &body_buf[..val_len];
        body_buf.advance(val_len);
        txn_chunk_builder.add_entry(key, op, val);
    }
    drop(body);
    let mut txn_chunk_buf = vec![];
    txn_chunk_builder.finish(&mut txn_chunk_buf);
    if let Err(err) = ctx
        .s3fs
        .create_txn_chunk(chunk_id, txn_chunk_buf.into())
        .await
    {
        return Ok(make_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("failed to create txn chunk file {:?}", err),
        ));
    }
    Ok(make_response(StatusCode::OK, chunk_id.to_string()))
}
