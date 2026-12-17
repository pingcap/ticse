# Contributing to Cloud Storage Engine

Thank you for contributing to Cloud Storage Engine (CSE), the storage engine for
the cloud-native, shared-storage architecture of TiDB X.

## Before You Start

- Read the repository [README](README.md) and the relevant component
  `MAINTAINER_GUIDE.md` before changing a component. These guides describe the
  durable architecture, invariants, and critical flows that changes must
  preserve.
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
New source files must include the required PingCAP copyright header. Update the
relevant `MAINTAINER_GUIDE.md` when a change alters a durable architectural
concept, invariant, or critical flow.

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
