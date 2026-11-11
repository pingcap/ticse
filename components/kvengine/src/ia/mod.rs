// Copyright 2024 PingCAP, Inc.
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
//! Infrequent Access File & Relevant Components.
//!
//! Used for the scene where the data is infrequently accessed. The files are
//! not always kept in local disk/memory, but used some limited capacity through
//! the S3-FIFO algorithm to improve the efficiency of the capacity.
//!
//! If the file is not exist in the local disk/memory, it will be downloaded
//! from the remote storage.
//!
//! It's a tradeoff between the latency and the cost of local disk/memory.
//!
//! See https://github.com/tidbcloud/cloud-storage-engine/issues/1710 for more details.

mod debug;
mod flow_control;
pub mod gc;
pub mod ia_auto_file;
pub mod ia_file;
pub mod manager;
mod memory;
pub use memory::abort_on_memory_limit;
mod queue;
pub mod transition;
pub mod types;
pub mod util;
