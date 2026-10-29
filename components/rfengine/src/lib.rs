// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

#![feature(never_type)]
#![cfg_attr(test, feature(test))]
// Bytes as map key
#![allow(clippy::mutable_key_type)]
#![feature(assert_matches)]

#[cfg(test)]
extern crate test;
#[allow(unused_extern_crates)]
extern crate tikv_alloc;
#[macro_use]
extern crate serde_derive;

mod config;
mod config_manager;

pub use config::{Config as RfEngineConfig, WAL_BATCH_SIZE_LIMIT};
pub use config_manager::RfEngineConfigManager;

pub mod bg_service_worker;
mod budgeted_io;
pub mod compact;
pub mod dfs_worker;
pub mod disk_budget;
pub mod engine;
pub mod io_budget;
mod io_metadata;
mod io_recovery;
pub use io_recovery::IoAdmissionConfig;
pub mod iterator;
pub mod load;
mod log_batch;
pub mod manifest;
mod metrics;
#[cfg(feature = "testexport")]
pub use metrics::{
    RFENGINE_DFS_WORKER_BECOME_UNHEALTHY_COUNTER, RFENGINE_DFS_WORKER_HEALTHY_GAUGE,
};
pub mod peers;
pub mod reclamation;
pub mod service_worker;
pub mod utils;
mod write_batch;
pub mod writer;

use std::num::ParseIntError;

pub use bg_service_worker::*;
pub use dfs_worker::*;
pub use engine::*;
pub use io_budget::{
    LocalIoLayout, MAX_PREPAID_WAL_BATCH_SIZE, OwnerIoBundle, OwnerIoLimits, OwnerIoQuote,
    OwnerIoUsage,
};
use iterator::*;
pub use log_batch::RaftLogOp;
use metrics::*;
pub use reclamation::{
    DRAIN_OWNER_STATE_KEY, OwnerIoSession, OwnerIoToken, PendingReclamation, ReclamationBarrier,
    ReclamationProof,
};
use thiserror::Error as ThisError;
use tikv_util::errors::IoError;
pub use utils::*;
pub use write_batch::{LogicalWriteSet, WriteBatch};
pub use writer::*;

pub type Result<T> = std::result::Result<T, Error>;
type NotifyOnDrop = tokio::sync::oneshot::Sender<!>;

pub const RFENGINE_DFS_WORKER_UNHEALTHY_ERR_MSG: &str = "DFS worker unhealthy";
/// Default threshold for uploading snapshot rlog objects with multipart upload.
pub const DEFAULT_SNAPSHOT_RLOG_MULTIPART_UPLOAD_THRESHOLD: u64 = 128 * 1024 * 1024; // 128 MiB

/// Maximum part size accepted for snapshot rlog multipart uploads.
///
/// This is also the default size. It bounds the local part buffer while
/// remaining well below S3's 5 GiB per-part limit.
pub const MAX_SNAPSHOT_RLOG_MULTIPART_UPLOAD_PART_SIZE: u64 = 64 * 1024 * 1024; // 64 MiB

/// Default maximum snapshot rlog object size allowed before backup fails.
pub const MAX_SNAPSHOT_RLOG_OBJECT_SIZE: u64 = 10 * 1024 * 1024 * 1024; // 10 GiB

/// Information about an async fetch request that needs to be handled by upper
/// layer.
#[derive(Debug, Clone)]
pub struct AsyncFetchInfo {
    pub peer_id: u64,
    pub low: u64,
    pub high: u64,
    pub max_size: Option<usize>,
    pub region_id: u64,
}

impl std::fmt::Display for AsyncFetchInfo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "AsyncFetch(peer_id={}, region_id={}, range=[{},{}))",
            self.peer_id, self.region_id, self.low, self.high,
        )
    }
}

impl std::error::Error for AsyncFetchInfo {}

#[derive(Debug, ThisError)]
pub enum Error {
    #[error("IO error: {0}")]
    Io(#[from] IoError),
    #[error("EOF")]
    Eof,
    #[error("parse error")]
    ParseError,
    #[error("Open error: {0}")]
    Open(String),
    #[error("Corruption: {msg}, epoch_id {epoch_id}, offset {offset}")]
    Corruption {
        msg: String,
        epoch_id: u32,
        offset: u64,
        data: Vec<u8>,
    },
    #[error("WAL Epoch {epoch_id} is overwritten")]
    WalEpochOverwritten { epoch_id: u32 },
    #[error("Snapshot is oversize: {0}")]
    SnapshotOversize(u64),
    #[error("Memory limit exceed, request {request}, available {available}")]
    MemoryLimitExceed { request: usize, available: i64 },
    // Should contain `RFENGINE_DFS_WORKER_UNHEALTHY_ERR_MSG`.
    #[error("DFS worker unhealthy, store_id {store_id}, epoch_id {epoch_id}")]
    DfsWorkerUnhealthy { store_id: u64, epoch_id: u32 },
    #[error("Backup error: {0}")]
    Backup(String),
    #[error("Async writer disabled")]
    AsyncWriterDisabled,
    #[error("max batch size exceeded")]
    MaxBatchSizeExceeded,
    #[error("compact worker force stopped")]
    CompactWorkerForceStop,
    #[error("Async fetch required: {0}")]
    AsyncFetch(AsyncFetchInfo),
    #[error("The entries of region is unavailable")]
    EntriesUnavailable,
    #[error("The entries of region is compacted")]
    EntriesCompacted,
    #[error("disk admission error: {0}")]
    DiskBudget(#[from] disk_budget::BudgetError),
    #[error("Other error: {0}")]
    Other(String),
    #[error("dfs error: {0}")]
    Dfs(String),
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        if e.kind() == std::io::ErrorKind::UnexpectedEof {
            return Error::Eof;
        }
        Error::Io(IoError::new(e, "".to_string()))
    }
}

impl From<ParseIntError> for Error {
    fn from(_: ParseIntError) -> Self {
        Error::ParseError
    }
}

impl From<String> for Error {
    fn from(msg: String) -> Self {
        Error::Other(msg)
    }
}

impl From<Error> for raft::Error {
    fn from(e: Error) -> raft::Error {
        match e {
            Error::EntriesUnavailable => raft::Error::Store(raft::StorageError::Unavailable),
            Error::EntriesCompacted => raft::Error::Store(raft::StorageError::Compacted),
            Error::AsyncFetch(async_info) => {
                let boxed = Box::new(async_info) as Box<dyn std::error::Error + Sync + Send>;
                raft::Error::Store(raft::StorageError::Other(boxed))
            }
            e => {
                let boxed = Box::new(e) as Box<dyn std::error::Error + Sync + Send>;
                raft::Error::Store(raft::StorageError::Other(boxed))
            }
        }
    }
}
