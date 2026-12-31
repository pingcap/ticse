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

## Working from a Fork

Use a fork for both internal and external contributions. Fork
[pingcap/ticse](https://github.com/pingcap/ticse) on GitHub, then clone your
fork and add the upstream repository once (replace `YOUR-USERNAME`):

```bash
git clone https://github.com/YOUR-USERNAME/ticse.git
cd ticse
git remote add upstream https://github.com/pingcap/ticse.git
```

For each change, fetch the latest upstream commits and create a new branch
from `cloud-engine`. Replace `my-change` with your branch name:

```bash
git fetch upstream
git switch -c my-change upstream/cloud-engine
```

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

### Building with Recent Toolchains

The bundled gRPC C++ sources do not build as is with CMake 4 or with recent GCC
versions such as GCC 16. If building `grpcio-sys` fails, set these variables
before running `make` or `cargo`:

```bash
export CMAKE_POLICY_VERSION_MINIMUM=3.5  # CMake 4: accept older CMakeLists.txt files.
export CXXFLAGS="-include cstdint"       # GCC 16: add an include missing in Abseil.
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

5. Push your branch to your fork with `git push -u origin my-change`. Open a
   pull request from that branch into `pingcap/ticse:cloud-engine`. Open it as
   a draft unless the [deep-review skill](.agents/skills/deep-review/SKILL.md)
   has returned `approved`. Paste the full approved report under **Deep Review**
   in the PR description before marking it ready for review.
6. Ensure the pull request passes the `DCO` and `license/cla` checks, along
   with the applicable CI checks. Contributors must complete the Contributor
   License Agreement when the CLA check requires it.

## CI and Review

If your pull request is waiting for authorization, a trusted reviewer can
comment `/ok-to-test` after reviewing the changes. Prow can then start the
applicable tests, including Jenkins jobs. Prow authorization carries over to
new commits on the same pull request, but GitHub Actions may still require
separate approval. If a run is waiting for approval, ask a maintainer to
review it.

Test authorization is not code approval. For `cloud-engine`, a pull request
needs two valid LGTM votes, approval from the owners of the affected files,
and a GitHub approval from the `cloud-engine-merge-approvers` team. A reviewer
can satisfy more than one requirement. Tide merges the pull request once the
review requirements and required checks are met and no blocking labels remain.

Thank you for helping keep CSE correct, reliable, and maintainable.
