// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("Other error {0}")]
    Other(#[from] Box<dyn std::error::Error + Send + Sync>),
    #[error("KvEngine error {0}")]
    KvEngine(kvengine::Error),
    #[error("RfEngine error {0}")]
    RfEngine(rfengine::Error),
    #[error("Io error {0}")]
    IoError(std::io::Error),
    #[error("DFS error {0}")]
    DfsError(kvengine::dfs::Error),
    #[error("Br error {0}")]
    BrError(native_br::error::Error),
}

impl From<kvengine::Error> for Error {
    fn from(e: kvengine::Error) -> Self {
        Error::KvEngine(e)
    }
}

impl From<rfengine::Error> for Error {
    fn from(e: rfengine::Error) -> Self {
        Error::RfEngine(e)
    }
}

impl From<native_br::error::Error> for Error {
    fn from(e: native_br::error::Error) -> Self {
        Error::BrError(e)
    }
}

pub type Result<T> = std::result::Result<T, crate::Error>;
