// Copyright 2026 PingCAP, Inc.

//! Restricted TiDB table updates without a SQL server.
//!
//! The current independent API requires unchanged target schema from before the
//! first schema read until the transaction outcome is determined, as in
//! isolated branch initialization. Autonomous TiKV DML exposed to concurrent
//! TiDB DDL is unsafe: this adapter provides no MDL registration, DDL fence or
//! schema-version commit check. Snapshot reads, Public metadata and 1PC/2PC
//! cannot replace them.
//!
//! Future TiDB pushdown runs within the TiDB transaction registered with MDL
//! and relies on TiDB's DDL coordination, without an additional schema-freeze
//! requirement. A separate transaction opened by this adapter does not inherit
//! that protection merely because its request originated from TiDB.
//!
//! Independent callers must also exclude concurrent writes and confirm
//! new-collation encoding. An unknown commit must be resolved before releasing
//! schema protection. This crate does not integrate branch/pushdown execution,
//! refresh TiDB's privilege cache or manage TiDB's lifetime.

mod executor;
mod index;
mod row;
mod schema;
pub mod storage;
#[cfg(test)]
mod tests;

pub use executor::update_columns;

/// Codec and validation errors omit row values and authentication data.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("unsupported table mutation: {0}")]
    Unsupported(String),
    #[error("invalid table mutation data: {0}")]
    Invalid(String),
    #[error("target not found: {0}")]
    NotFound(String),
    #[error("duplicate key in table {table_id}, index {index_id}")]
    DuplicateKey { table_id: i64, index_id: i64 },
    #[error("table mutation exceeds its memory budget")]
    TooLarge,
    #[error("transaction commit outcome is unknown; do not replay the transform")]
    CommitUnknown,
    #[error("transaction RPC failed: {0}")]
    Rpc(#[from] tikv_client::Error),
    #[error("rollback failed after {original}: {rollback}")]
    Rollback {
        original: Box<Error>,
        rollback: Box<Error>,
    },
}

/// Result of a table mutation operation.
pub type Result<T> = std::result::Result<T, Error>;

/// One table and the columns to transform together from each original row.
#[derive(Debug, Clone)]
pub struct UpdateTarget {
    pub schema_name: String,
    pub table_name: String,
    pub column_names: Vec<String>,
}

/// Bounds for a single atomic operation; exceeding them never splits a commit.
#[derive(Debug, Clone)]
pub struct UpdateOptions {
    /// Maximum accounted read-cache and mutation-plan bytes, including
    /// overhead.
    pub max_bytes: usize,
    /// Maximum rows per scan RPC. All pages share the same transaction.
    pub scan_batch_size: u32,
}

impl Default for UpdateOptions {
    fn default() -> Self {
        Self {
            max_bytes: 16 * 1024 * 1024,
            scan_batch_size: 128,
        }
    }
}

/// Per-table summary, without row contents or account names.
#[derive(Debug, Default)]
pub struct TableOutcome {
    pub table_id: i64,
    pub scanned_rows: usize,
    pub changed_rows: usize,
    pub index_puts: usize,
    pub index_deletes: usize,
}

/// A successful, determined transaction result.
#[derive(Debug)]
pub struct UpdateOutcome {
    /// TSO of the commit, or None when every target was unchanged.
    pub commit_ts: Option<u64>,
    pub tables: Vec<TableOutcome>,
    pub mutation_bytes: usize,
}

fn invalid(message: impl Into<String>) -> Error {
    Error::Invalid(message.into())
}

fn unsupported(message: impl Into<String>) -> Error {
    Error::Unsupported(message.into())
}
