// Copyright 2026 PingCAP, Inc.

//! Embedded worker integration.
//!
//! tikv-server hosts in-process the subset of tikv-worker functionality that
//! has no other fallback path on tikv-server. Today this is:
//!
//! - `/write_sst` — called by vanilla TiDB for `IMPORT INTO` and online `CREATE
//!   INDEX`.
//! - `/txn_chunk` — called by `client-go-cse` for file-based txn (Starter /
//!   Essential tiers).
//! - `/load_data` — `LOAD DATA INTO` orchestration. The actual loading work
//!   still runs in load-data-worker StatefulSets that the embedded manager
//!   spawns via the Kubernetes API; only the orchestrator moves into
//!   tikv-server.
//! - The schema-manager push loop — broadcasts schema files to all TiKV stores.
//!
//! BR and CDC continue to run on their own pods and are not part of this
//! trait.
//!
//! The actual handler implementations live in the `cloud_worker` crate. To
//! avoid pulling `cloud_worker` (and its BR/CDC tree) into the `cloud_server`
//! crate, the binary entry point (`cmd/tikv-server`) builds an
//! `EmbeddedWorker` impl and hands it to `TikvServer` before `run()`.

use std::sync::Arc;

use bytes::Bytes;
use http::{Request, Response, request::Parts};
use hyper::Body;

/// A pluggable implementation of the worker-side endpoints that tikv-server
/// hosts in-process.
#[async_trait::async_trait]
pub trait EmbeddedWorker: Send + Sync + 'static {
    /// Handle a `PUT /write_sst?cluster_id=&commit_ts=&compression=` request.
    async fn handle_write_sst(&self, req: Request<Body>) -> hyper::Result<Response<Body>>;

    /// Handle a `POST/GET /txn_chunk?keyspace_id=&api_version=` request.
    async fn handle_txn_chunk(&self, parts: Parts, body: Bytes) -> hyper::Result<Response<Body>>;

    /// Handle a `LOAD DATA INTO` request on `/load_data` (POST creates a task,
    /// GET reports task state, DELETE cancels). May return 503 when the
    /// embedded worker was built without a Kubernetes-aware `WorkerScaler`
    /// (operator did not configure `[worker-scaler] run = true`), since
    /// LOAD DATA cannot make progress without worker pods.
    async fn handle_load_data(&self, parts: Parts, body: Bytes) -> hyper::Result<Response<Body>>;

    /// Start the schema-manager push loop on a long-lived runtime owned by
    /// tikv-server. Must be idempotent and tolerate being called once per
    /// process. Operator is expected to enable schema-manager on exactly one
    /// tikv-server replica (typically `tikv-server-0`); other replicas should
    /// build an `EmbeddedWorker` whose `start_schema_manager` is a no-op.
    fn start_schema_manager(&self);
}

/// Type-erased handle held by `TikvServer`.
pub type EmbeddedWorkerHandle = Arc<dyn EmbeddedWorker>;
