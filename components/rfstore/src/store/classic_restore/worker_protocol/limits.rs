// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Protocol resource limits shared by encoding and validation.

/// Maximum encoded size of one Worker Prepare request.
pub const MAX_PREPARE_REQUEST_BYTES: usize = 16 * 1024 * 1024;
/// Maximum encoded size of one successful Worker response.
pub const MAX_BUILD_RESULT_BYTES: usize = 16 * 1024 * 1024;
/// Maximum encoded size of one Worker error response.
pub const MAX_ERROR_RESPONSE_BYTES: usize = 4 * 1024;
/// Maximum decoded bytes held by request-scoped access material.
pub const MAX_RUNTIME_ACCESS_BYTES: usize = 256 * 1024;
/// Maximum source descriptors accepted by one Prepare request.
pub const MAX_SOURCE_SSTS: usize = 16_384;
/// Maximum output descriptors returned by one Prepare request.
pub const MAX_BUILD_OUTPUTS: usize = 100_000;

pub(super) const MAX_STRING_COMPONENT_BYTES: usize = 4 * 1024;
pub(super) const MAX_KEY_BYTES: usize = 8 * 1024;
pub(super) const MAX_BASE64_KEY_BYTES: usize = MAX_KEY_BYTES.div_ceil(3) * 4;
