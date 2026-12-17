# Contributing to Cloud Storage Engine

Thank you for contributing to Cloud Storage Engine (CSE), the storage engine for
the cloud-native, shared-storage architecture of TiDB X.

## Before You Start

- Start with the [README](README.md), relevant source, and tests. Before
  changing behavior, consult the relevant sections of the component's
  `MAINTAINER_GUIDE.md` when available. For changes that affect multiple
  components, check the [shared invariants](MAINTAINER_GUIDE.md#15-cross-component-invariants-and-ordering-rules).
- Use the templates in [`.github/ISSUE_TEMPLATE`](.github/ISSUE_TEMPLATE) and
  discuss non-trivial features or behavior changes in an issue before opening a
  pull request.
- Report security vulnerabilities through the
  [security policy](SECURITY.md), not through a public issue.

## Development Environment

The repository pins its Rust toolchain in
[`rust-toolchain.toml`](rust-toolchain.toml). `rustup` selects it automatically
when you work in this directory.

Common commands are:

```bash
make build     # Build the debug binary.
make release   # Build the optimized release binary.
make format    # Format Rust code.
make clippy    # Run the repository lint suite.
```

## Source File Headers

Use the following header for new CSE source files, with the file's creation
year. Use `//` for Rust, Go, and C-style files and `#` for shell and Python.
Place it immediately after any shebang, before the code. Preserve applicable
upstream notices in inherited and third-party files.

```rust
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
```

## Testing Changes

Run the narrowest tests that cover your change. Do not run the full workspace
suite unless it is necessary: it is intentionally expensive.

For cloud-engine integration tests, use the `testexport` feature:

```bash
cargo test --package tests --test cloud_engine --features testexport <test_name>
```

Add failpoint-based tests under `tests/cloud_engine_failpoints/`, rather than
ordinary unit or integration suites, because failpoints are global and standard
Rust tests run concurrently.

Before submitting Rust or Cargo changes, run `make format` and `make clippy`.
Update the relevant `MAINTAINER_GUIDE.md` when a change alters a durable
architectural concept, invariant, or critical flow.

### Performance expectations

The single-node write throughput target is over 30 MB/s. Read targets vary
by workload.

| Workload | QPS | P99 latency |
| --- | ---: | ---: |
| Point get | > 10,000 | < 30 ms |
| Vector search | > 1,000 | < 100 ms |
| Full-text search | > 5,000 | < 100 ms |

Typical datasets are 1 TB or larger. When comparing results, report
the hardware, dataset, concurrency, cache state, and workload so reviewers
can reproduce the comparison.

## Submitting a Pull Request

1. Use the [pull request template](.github/pull_request_template.md) and link
   the tracking issue in its `Issue Number:` field.
2. Describe the problem, the design, and the validation performed.
3. Include the targeted test coverage, or explain why no code test applies.
4. Sign off every commit for DCO compliance:

   ```bash
   git commit -s
   ```

5. Ensure the pull request passes the `DCO` and `license/cla` checks, along
   with the applicable CI checks. Contributors must complete the Contributor
   License Agreement when the CLA check requires it.

Thank you for helping keep CSE correct, reliable, and maintainable.
