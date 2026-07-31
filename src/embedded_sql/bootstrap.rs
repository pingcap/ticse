// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Startup-only read capability for the fragment-zero catalog.

use std::{
    error::Error as StdError,
    fmt::{self, Debug, Display, Formatter},
    sync::Arc,
};

use futures::future::BoxFuture;

const MAX_BOOTSTRAP_ROWS: u32 = 129;

/// One bounded fragment-zero catalog scan issued during listener startup.
pub struct CatalogBootstrapRequest {
    start_key: Vec<u8>,
    end_key: Vec<u8>,
    limit: u32,
}

impl CatalogBootstrapRequest {
    /// Creates a forward-only bounded scan request.
    pub fn new(start_key: Vec<u8>, end_key: Vec<u8>, limit: u32) -> Option<Self> {
        (!start_key.is_empty() && start_key < end_key && limit > 0 && limit <= MAX_BOOTSTRAP_ROWS)
            .then_some(Self {
                start_key,
                end_key,
                limit,
            })
    }

    /// Returns the inclusive raw start key.
    pub fn start_key(&self) -> &[u8] {
        &self.start_key
    }

    /// Returns the exclusive raw end key.
    pub fn end_key(&self) -> &[u8] {
        &self.end_key
    }

    /// Returns the maximum number of rows accepted from the reader.
    pub fn limit(&self) -> u32 {
        self.limit
    }
}

impl Debug for CatalogBootstrapRequest {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CatalogBootstrapRequest")
            .field("keys", &"<redacted>")
            .field("limit", &self.limit)
            .finish()
    }
}

/// One raw catalog row returned by the startup-only reader.
pub struct CatalogBootstrapRow {
    key: Vec<u8>,
    value: Vec<u8>,
}

impl CatalogBootstrapRow {
    /// Creates one raw key/value row. Catalog decoding validates its contents.
    pub fn new(key: Vec<u8>, value: Vec<u8>) -> Self {
        Self { key, value }
    }

    pub(crate) fn into_parts(self) -> (Vec<u8>, Vec<u8>) {
        (self.key, self.value)
    }
}

impl Debug for CatalogBootstrapRow {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("CatalogBootstrapRow(<redacted>)")
    }
}

/// Fixed failure classes exposed by a catalog bootstrap reader.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CatalogBootstrapErrorKind {
    /// A transport or routing failure may succeed before the startup deadline.
    Retryable,
    /// The reader returned a shape outside the bounded scan contract.
    InvalidResponse,
}

/// A redacted startup reader failure.
pub struct CatalogBootstrapError {
    kind: CatalogBootstrapErrorKind,
}

impl CatalogBootstrapError {
    /// Creates one failure without retaining transport diagnostics or keys.
    pub fn new(kind: CatalogBootstrapErrorKind) -> Self {
        Self { kind }
    }

    /// Returns the fixed failure class.
    pub fn kind(&self) -> CatalogBootstrapErrorKind {
        self.kind
    }
}

impl Display for CatalogBootstrapError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        write!(formatter, "catalog bootstrap read failed: {:?}", self.kind)
    }
}

impl Debug for CatalogBootstrapError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        Display::fmt(self, formatter)
    }
}

impl StdError for CatalogBootstrapError {}

/// Read-only startup capability dropped before SQL listener readiness.
pub trait CatalogBootstrapReader: Send + Sync {
    /// Scans one exact fragment-zero catalog range without mutation or lock
    /// cleanup.
    fn read(
        &self,
        request: CatalogBootstrapRequest,
    ) -> BoxFuture<'_, Result<Vec<CatalogBootstrapRow>, CatalogBootstrapError>>;
}

/// Shared startup reader erased at the embedded-SQL boundary.
pub type CatalogBootstrapReaderHandle = Arc<dyn CatalogBootstrapReader>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_is_bounded_and_diagnostics_are_redacted() {
        assert!(CatalogBootstrapRequest::new(vec![1], vec![2], 1).is_some());
        assert!(CatalogBootstrapRequest::new(vec![1], vec![2], 130).is_none());
        assert!(CatalogBootstrapRequest::new(vec![2], vec![1], 1).is_none());

        let request = CatalogBootstrapRequest::new(vec![1], vec![2], 1).unwrap();
        assert!(!format!("{request:?}").contains("[1]"));
        let row = CatalogBootstrapRow::new(vec![3], vec![4]);
        assert!(!format!("{row:?}").contains("[3]"));
    }
}
