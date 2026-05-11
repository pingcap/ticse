# `packed_to_iceberg` Maintainer Guide

## Async runtime boundary

All async APIs in this crate assume the caller is already executing inside a Tokio runtime. Do not add `tokio::runtime::Handle::try_current()` branches or call `Dfs::get_runtime().block_on(...)` from inside async functions as a fallback for non-Tokio callers.

Synchronous tests, helpers, and playgrounds must enter Tokio at their boundary before calling async crate APIs. Keep executor selection outside async methods so production code has one clear runtime model and cannot accidentally block or nest runtimes.
