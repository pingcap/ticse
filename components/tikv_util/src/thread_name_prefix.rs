// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Centralized definitions of TiKV thread name prefixes.
//!
//! TiKV spawns many worker threads across subsystems (raftstore, scheduler,
//! CDC, backup, PD workers, etc.) via `std::thread::Builder`. Historically
//! these names were scattered as ad-hoc string literals, making it harder to:
//!   - audit all TiKV-owned threads,
//!   - keep naming consistent,
//!   - update names globally,
//!   - recognize threads easily in tools like `top`, GDB/LLDB, `perf`, etc.,
//!   - learn the DB internals for developers who are just getting started.
//!
//! This file gathers all TiKV-controlled thread name **prefixes** in a single
//! place. Components should reference these constants when spawning threads.
//!
//! Threads created by external libraries (e.g., RocksDB, gRPC, Prometheus) are
//! excluded since TiKV cannot rename them.
//!
//! Constants are ordered by when TiKV creates these threads during server
//! startup.
//!
//! Note on length: On Linux, the thread name (`comm`) is limited to 16 bytes.
//! We intentionally keep these prefixes short and stable so that the final
//! thread names (usually `"<prefix>-<N>"`, e.g. `"raftstore-1"`) remain
//! identifiable after truncation.

/// Thread prefix for gRPC server worker threads.
pub const GRPC_SERVER_THREAD: &str = "grpc-server";

/// Thread prefix for unified read pool worker threads.
pub const UNIFIED_READ_POOL_THREAD: &str = "unified-read-pool";
