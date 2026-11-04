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

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("Other error {0}")]
    Other(#[from] Box<dyn std::error::Error + Send + Sync>),
    #[error("KvEngine error {0}")]
    KvEngine(#[from] kvengine::Error),
    #[error("RfEngine error {0}")]
    RfEngine(#[from] rfengine::Error),
    #[error("Io error {0}")]
    IoError(#[from] std::io::Error),
    #[error("DFS error {0}")]
    DfsError(#[from] kvengine::dfs::Error),
    #[error("Br error {0}")]
    BrError(#[from] native_br::error::Error),
    #[error("store progress mismatch {0}")]
    StoreProgressMismatch(String),
    #[error("{0} store progress not found")]
    StoreProgressNotFound(u64),
    #[error("region {0} shard meta not ready")]
    ShardMetaNotReady(u64),

    #[cfg(feature = "testexport")]
    #[error("merged engine force stopped")]
    ForceStopped,
}

pub type Result<T> = std::result::Result<T, Error>;
