// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Protocol resource limits shared by the HTTP codec and boundary validation.

/// Maximum encoded size of one Worker Prepare request.
pub const MAX_PREPARE_REQUEST_BYTES: usize = 16 * 1024 * 1024;
/// Maximum encoded size of one successful Worker response.
pub const MAX_BUILD_RESULT_BYTES: usize = 16 * 1024 * 1024;
/// Maximum encoded size of one Worker error response.
pub const MAX_ERROR_RESPONSE_BYTES: usize = 4 * 1024;
/// Maximum source descriptors accepted by one Prepare request.
pub const MAX_SOURCE_SSTS: usize = 16_384;
/// Maximum output descriptors returned by one Prepare request.
pub const MAX_BUILD_OUTPUTS: usize = 100_000;
