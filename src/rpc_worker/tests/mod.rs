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

use std::{
    panic::AssertUnwindSafe,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use futures::FutureExt;
use tikv_util::yatp_pool::{
    KeyspaceInnerMetricsHandle, KeyspaceMetricsKey, RpcTaskMetricType, create_keyspace_metrics,
};
use tokio::sync::mpsc::{error::TryRecvError, unbounded_channel};

use super::{
    RpcTaskType, RpcWorkerError,
    codec::{
        CodecGuard, CodecSemaphore, KEYSPACE_SLOT_COUNT, KeyspaceContextRegistry,
        account_codec_bytes,
    },
    pool::tests::test_read_pool_config,
};

mod codec_guard;
mod codec_handle;
mod keyspace;
mod semaphore;

struct DropSpy(Arc<AtomicUsize>);

impl Drop for DropSpy {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}
