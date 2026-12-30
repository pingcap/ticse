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

//! RPC task dispatch and adaptive codec execution on the shared read pool.
//!
//! [`RpcWorkerPoolHandle`] strongly owns submission state, while
//! [`CodecHandle`] holds it weakly. Codec futures keep only independent
//! admission and metrics state across waits, upgrading the pool only for
//! submission. This avoids a strong back-reference from codec dispatch to its
//! own read-pool queue. The read-pool owner, rather than these handles,
//! controls worker shutdown.
//!
//! [`CodecMethod`] selects inline or worker execution. Stream offloads acquire
//! a per-keyspace backlog slot before submission; workers acquire a shared
//! execution permit before running the synchronous codec. The backlog slot ends
//! when execution capacity is acquired. Completed results do not consume either
//! limit. Stream results use an unbounded channel, and single-call results use
//! a oneshot collector. Inline and worker results may arrive out of order.
//! Only inline bytes drive the caller's checkpoints.
//!
//! Limit changes are observed on acquisition. Existing permit holders are not
//! cancelled by shrinking a limit. Receiver closure cancels worker-side waits
//! when those futures are polled; synchronous codec execution is not
//! interrupted. Executor shutdown alone does not guarantee that suspended
//! futures are dropped.

mod codec;
mod pool;

pub use codec::{
    CodecHandle, CodecMethod, CodecTaskMetering, codec_check_reschedule, use_async_codec,
};
pub use pool::{RpcTaskType, RpcWorkerError, RpcWorkerPool, RpcWorkerPoolHandle};
