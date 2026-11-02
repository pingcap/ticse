// Copyright 2025 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use cdc::ConnId;
pub(crate) use native_br::error::Error as BrError;
use tikv_util::memory::MemoryQuotaExceeded;

use crate::{delegate::RequestId, ticdc_util::TiCdcError};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("cdc error {0}")]
    CdcError(#[from] cdc::Error),
    #[error("nix error {0}")]
    NixError(#[from] nix::Error),
    #[error("native_br error {0}")]
    BrError(#[from] BrError),
    #[error("merged engine error {0}")]
    MergedEngineError(#[from] merged_engine::Error),
    #[error("kube error {0}")]
    KubeError(#[from] kube::Error),
    #[error("pd client error {0}")]
    PdClientError(#[from] pd_client::Error),
    #[error("hyper error {0}")]
    HyperError(#[from] hyper::Error),
    #[error("security HTTP client error {0}")]
    SecurityHttpClientError(#[from] security::HttpClientError),
    #[error("rfengine error {0}")]
    RfEngineError(#[from] rfengine::Error),
    #[error("store timeout {0}")]
    StoreTimeout(String),
    #[error("pd timeout {0}")]
    PdTimeout(String),
    #[error(transparent)]
    TiCdcError(#[from] TiCdcError),
    #[error("request TiCDC timeout")]
    TiCdcTimeout,
    #[error("duplicated register, conn: {conn_id:?}, request: {request_id}")]
    DuplicatedRegister {
        conn_id: ConnId,
        request_id: RequestId,
    },
    #[error("register cancelled: {0}")]
    RegisterCancelled(String),
    #[error("no valid backup")]
    NoValidBackup,
    #[error("start_ts before safepoint ({start_ts} < {gc_safe_point})")]
    StartTsBeforeSafepoint { start_ts: u64, gc_safe_point: u64 },
    #[error("store unhealthy: {store_id}")]
    StoreUnhealthy { store_id: u64 },
    #[error("shard load timeout: region {region_id}")]
    ShardLoadTimeout { region_id: u64 },
    #[error("update stores errors: {0:?}")]
    UpdateStores(Vec<Error>),
    #[error("unsafe recover clear not found: {0}")]
    UnsafeRecoverClearNotFound(String),
    #[error("unsafe recover clear rejected: {0}")]
    UnsafeRecoverClearRejected(String),
    #[error("stopped: {0}")]
    Stopped(String /* cause */),
    #[error("other error {0}")]
    OtherError(#[from] Box<dyn std::error::Error + Sync + Send>),

    #[cfg(feature = "testexport")]
    #[error("replication worker force stopped")]
    ForceStopped,
}

pub type Result<T> = std::result::Result<T, Error>;

impl From<MemoryQuotaExceeded> for Error {
    fn from(err: MemoryQuotaExceeded) -> Self {
        Error::CdcError(cdc::Error::from(err))
    }
}

pub(crate) fn error_label(err: &Error) -> &'static str {
    match err {
        Error::StoreUnhealthy { .. } => "store_unhealthy",
        Error::BrError(BrError::WalChunkIntegrityError(_)) => "wal_integrity_error",
        _ => "error",
    }
}

pub(crate) fn error_is_force_advance_eligible(err: &Error) -> bool {
    matches!(err, Error::BrError(BrError::WalChunkIntegrityError(_)))
}
