// Copyright 2023 PingCAP, Inc.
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

// The packed scan streams expand through async-stream 0.2 recursive macros.
#![recursion_limit = "400"]

#[macro_use]
extern crate serde_derive;

pub mod archive;
pub mod backup;
pub mod backup_worker;
pub mod common;
pub mod error;
pub mod gc;
pub mod limiter;
pub mod lock;
pub mod metrics;
pub mod online_snapshot;
pub mod packed_reader;
pub mod packing;
pub mod pd_meta;
pub mod raft_group_backup;
mod region_scan;
pub mod restore;
pub mod restore_keyspace;
mod tiflash;
mod tikv;
pub mod wal;

pub use error::Result;
