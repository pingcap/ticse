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

//! Export runtime for Raft-log backups.

mod requests;
mod state;
pub(crate) mod worker;

pub use requests::{BackupRange, BackupResults, FlushResults, Handler};
pub(crate) use state::into_region_meta;
pub use state::{is_export_enabled, new_initial_snapshot};
pub(crate) use worker::Scheduler;

type FileDependencyKey = (u32, u64);
