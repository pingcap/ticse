// Copyright 2026 PingCAP, Inc.

//! Fixed-snapshot storage and transactional commit boundary.

use api_version::ApiV2;
use async_trait::async_trait;
use tikv_client::{
    CheckLevel, Config, TimestampExt, Transaction, TransactionClient, TransactionOptions,
};

use crate::{Error, Result, invalid};

/// A logical TiDB mutation, without a keyspace prefix or MVCC suffix.
#[derive(Debug, PartialEq, Eq)]
pub enum Mutation {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}

/// Starts a session bound to exactly one keyspace and one read snapshot.
#[async_trait]
pub trait UpdateStorage: Send {
    type Session: UpdateSession;

    /// Opens a fresh attempt; sessions and plans cannot move between keyspaces.
    async fn begin(&mut self, keyspace_id: u32) -> Result<Self::Session>;
}

/// Reads and commits through a single transaction. Keys are logical TiDB keys.
///
/// `execute` must atomically apply the entire plan, using either 1PC or 2PC.
/// It must report an uncertain commit as `Error::CommitUnknown`; callers must
/// not rollback or replay such an operation. Scan results must be ordered and
/// bounded by the requested half-open range and limit.
#[async_trait]
pub trait UpdateSession: Send {
    /// Returns the visible value at this session's fixed read snapshot.
    async fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>>;
    /// Scans an ordered page of the half-open range at the same snapshot.
    async fn scan(
        &mut self,
        start: &[u8],
        end: &[u8],
        limit: u32,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>>;
    /// Commits a nonempty prepared plan and ends the session. Returns its TSO.
    async fn execute(&mut self, mutations: Vec<Mutation>) -> Result<u64>;
    /// Ends a read-only or known uncommitted attempt, undoing prewrites if any.
    async fn rollback(&mut self) -> Result<()>;
}

/// Rust-client adapter using API v2 and ordinary optimistic 2PC transactions.
pub struct RemoteStorage {
    client: TransactionClient,
}

impl RemoteStorage {
    /// Connects without name-based keyspace encoding. The adapter adds the
    /// requested numeric keyspace prefix exactly once on every operation.
    pub async fn connect(pd_endpoints: Vec<String>, config: Config) -> Result<Self> {
        Ok(Self {
            client: TransactionClient::new_with_config_api_v2_no_prefix(pd_endpoints, config)
                .await?,
        })
    }
}

/// A remote transaction owned by one update attempt.
pub struct RemoteSession {
    transaction: Transaction,
    prefix: Vec<u8>,
}

impl RemoteSession {
    fn key(&self, key: &[u8]) -> Vec<u8> {
        let mut encoded = Vec::with_capacity(self.prefix.len() + key.len());
        encoded.extend_from_slice(&self.prefix);
        encoded.extend_from_slice(key);
        encoded
    }
}

#[async_trait]
impl UpdateStorage for RemoteStorage {
    type Session = RemoteSession;

    async fn begin(&mut self, keyspace_id: u32) -> Result<Self::Session> {
        if keyspace_id > 0xff_ffff {
            return Err(invalid("keyspace ID exceeds API v2 range"));
        }
        // A caller may cancel snapshot reads or buffered writes. The client's
        // default drop check would panic when that active transaction is dropped.
        // Explicit failures still roll back; cancellation during commit remains
        // an unknown outcome and must not roll back or replay automatically.
        let options = TransactionOptions::new_optimistic().drop_check(CheckLevel::Warn);
        Ok(RemoteSession {
            transaction: self.client.begin_with_options(options).await?,
            prefix: ApiV2::get_txn_keyspace_prefix(keyspace_id).to_vec(),
        })
    }
}

#[async_trait]
impl UpdateSession for RemoteSession {
    async fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.transaction.get(self.key(key)).await?)
    }

    async fn scan(
        &mut self,
        start: &[u8],
        end: &[u8],
        limit: u32,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let range = self.key(start)..self.key(end);
        self.transaction
            .scan(range, limit)
            .await?
            .map(|pair| {
                let (key, value) = pair.into();
                let key: Vec<u8> = key.into();
                let logical = key
                    .strip_prefix(self.prefix.as_slice())
                    .ok_or_else(|| invalid("scan crossed keyspace boundary"))?;
                Ok((logical.to_vec(), value))
            })
            .collect()
    }

    async fn execute(&mut self, mutations: Vec<Mutation>) -> Result<u64> {
        for mutation in mutations {
            match mutation {
                Mutation::Put(key, value) => self.transaction.put(self.key(&key), value).await?,
                Mutation::Delete(key) => self.transaction.delete(self.key(&key)).await?,
            }
        }
        match self.transaction.commit().await {
            Ok(Some(timestamp)) => Ok(timestamp.version()),
            // A nonempty write plan cannot legitimately complete without a commit.
            Ok(None) | Err(tikv_client::Error::UndeterminedError(_)) => Err(Error::CommitUnknown),
            Err(error) => Err(error.into()),
        }
    }

    async fn rollback(&mut self) -> Result<()> {
        Ok(self.transaction.rollback().await?)
    }
}
