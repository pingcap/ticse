// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Shared protocol boundaries for Region-orchestrated Classic Restore.

mod ingest;
pub mod worker_protocol;

pub use ingest::build_ingest_change_set;
