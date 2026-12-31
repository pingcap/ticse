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
// See the License for the specific language governing permissions and
// limitations under the License.

//! TiDB's goroutine scheduler, copied by `update.py`. Don't edit.
//! Source: ngaut/tidb 3aad8c0ccbd10c2872a739ce28827efad1b13d43

// TiCSE's compiler is older than TiDB's, which has it stable.
#![feature(atomic_try_update)]
#![deny(unsafe_code)]

mod block_profile;
mod cgroup;
#[allow(unsafe_code)]
pub mod chan;
#[allow(unsafe_code)]
mod golock;
pub mod notify;
#[allow(unsafe_code)]
pub mod proc;
mod sched_latency;
pub mod sync;
#[allow(unsafe_code)]
pub mod time;
