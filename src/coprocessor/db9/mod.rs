// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use async_trait::async_trait;
use kvproto::{
    coprocessor::Response,
    db9_coprocessor::{Db9DagRequest, Db9SelectResponse},
};
use protobuf::Message;
use tikv_alloc::trace::MemoryTraceGuard;

use crate::{
    coprocessor::{Error, ReqContext, RequestHandler, Result},
    storage::Snapshot,
};

/// DB9 only has a unary response payload today, so streaming callers must be
/// rejected explicitly instead of falling through to the trait's panic default.
pub(crate) const STREAMING_DB9_DAG_UNSUPPORTED: &str =
    "streaming DB9 DAG requests are not supported";

/// Minimal DB9 cop handler stub for wiring a custom cop request type through
/// the standard transactional coprocessor path.
pub struct Db9DagHandler<S: Snapshot> {
    _req: Db9DagRequest,
    _snap: S,
    _req_ctx: ReqContext,
}

impl<S: Snapshot> Db9DagHandler<S> {
    pub fn new(req: Db9DagRequest, snap: S, req_ctx: &ReqContext) -> Result<Self> {
        Ok(Self {
            _req: req,
            _snap: snap,
            _req_ctx: req_ctx.clone(),
        })
    }
}

#[async_trait]
impl<S: Snapshot> RequestHandler for Db9DagHandler<S> {
    async fn handle_request(&mut self) -> Result<MemoryTraceGuard<Response>> {
        let mut out = Db9SelectResponse::default();
        out.mut_stats().set_returned_rows(0);

        let data = box_try!(out.write_to_bytes());
        let mut resp = Response::default();
        resp.set_data(data);
        Ok(resp.into())
    }

    async fn handle_streaming_request(&mut self) -> Result<(Option<Response>, bool)> {
        Err(Error::Other(STREAMING_DB9_DAG_UNSUPPORTED.to_owned()))
    }
}
