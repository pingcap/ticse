// Copyright 2026 PingCAP, Inc.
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

use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use kvengine::dfs::{Dfs, EnumerateOptions, FileType, LocalFs, Options, Result};
use tempfile::TempDir;

// TempDirDfs is a wrapper of `LocalFs` with a temp dir.
// It's only used for integration/failpoints tests.
#[derive(Clone)]
pub struct TempDirFs {
    _dir: Arc<TempDir>,
    fs: LocalFs,
}

impl Default for TempDirFs {
    fn default() -> Self {
        let dir = TempDir::new().unwrap();
        let fs = LocalFs::new(dir.path());
        Self {
            _dir: Arc::new(dir),
            fs,
        }
    }
}

#[async_trait]
impl Dfs for TempDirFs {
    fn enumerate(&self, file_type: FileType, opts: EnumerateOptions) -> BoxStream<'_, Result<u64>> {
        self.fs.enumerate(file_type, opts)
    }

    async fn exists(&self, file_id: u64, opts: Options) -> Result<bool> {
        self.fs.exists(file_id, opts).await
    }

    async fn size(&self, file_id: u64, opts: Options) -> Result<u64> {
        self.fs.size(file_id, opts).await
    }

    async fn read_file(&self, file_id: u64, opts: Options) -> Result<Bytes> {
        self.fs.read_file(file_id, opts).await
    }

    async fn create(&self, file_id: u64, data: Bytes, opts: Options) -> Result<()> {
        self.fs.create(file_id, data, opts).await
    }

    async fn remove(&self, file_id: u64, file_len: Option<u64>, opts: Options) {
        self.fs.remove(file_id, file_len, opts).await
    }

    async fn permanently_remove(&self, file_id: u64, opts: Options) -> Result<()> {
        self.fs.permanently_remove(file_id, opts).await
    }

    fn get_runtime(&self) -> &tokio::runtime::Runtime {
        self.fs.get_runtime()
    }

    fn get_prefix(&self) -> String {
        self.fs.get_prefix()
    }
}
