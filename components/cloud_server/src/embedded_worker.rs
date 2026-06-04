// Copyright 2026 PingCAP, Inc.

//! Embedded worker integration for `disable-tikv-worker` mode.
//!
//! When `TikvConfig::disable_tikv_worker = true`, tikv-server hosts the
//! subset of tikv-worker functionality that has no other fallback path on
//! tikv-server. This PR adds `/write_sst` only (called by vanilla TiDB for
//! `IMPORT INTO` and online `CREATE INDEX`). Other tikv-worker endpoints
//! (txn_chunk, schema-manager push loop, BR, CDC, LOAD DATA INTO) are out
//! of scope and continue to run on dedicated worker pods.
//!
//! The actual handler implementation lives in the `cloud_worker` crate.
//! `cloud_worker` already depends on `cloud_server`, so the dependency goes
//! one way: `cloud_server` defines the trait, `cloud_worker` implements it,
//! and the binary entry point (`cmd/tikv-server`) assembles the impl and
//! hands it to `TikvServer` via `set_embedded_worker` before `run()`.

use std::sync::Arc;

use hyper::{Body, Request, Response};

/// Pluggable implementation of the worker-side endpoints that tikv-server
/// hosts when `disable-tikv-worker` is on.
#[async_trait::async_trait]
pub trait EmbeddedWorker: Send + Sync + 'static {
    /// Handle a `PUT /write_sst?cluster_id=&commit_ts=&compression=` request.
    async fn handle_write_sst(&self, req: Request<Body>) -> hyper::Result<Response<Body>>;
}

/// Type-erased handle held by `TikvServer` and `StatusServer`.
pub type EmbeddedWorkerHandle = Arc<dyn EmbeddedWorker>;
