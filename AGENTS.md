# Repository Guidelines

## Working with components

- Start with the relevant source and tests. For straightforward edits with no logic changes, you can skip the component's `MAINTAINER_GUIDE.md`.
- Before changing behavior, read the relevant sections of the component's `MAINTAINER_GUIDE.md` if available. For changes involving consistency, persistence, recovery, or cross-component behavior, trace the affected invariants across components. Read further as needed and verify assumptions against the code.
- Update a guide only to correct inaccurate guidance or explain a lasting design decision, invariant, or critical flow. Keep component details in the component guide and cross-component contracts in the root guide. Link to the source for implementation details. Replace outdated text and avoid change logs and exhaustive inventories.

## Making changes

- Preserve other people's changes. Never use Git to discard or revert someone else's work.
- Keep changes local to the task and follow existing patterns. Flag unrelated refactoring opportunities separately.
- Prefer clear names and simple functions. Share logic when callers have the same requirements. Avoid unnecessary allocations, copies, and conversions on hot paths.
- Reuse existing APIs. Choose visibility based on the callers that need access. Document public contracts and explain non-obvious constraints in the code.
- Use the [full PingCAP Apache 2.0 header](CONTRIBUTING.md#source-file-headers) for new CSE source files. Preserve upstream notices in inherited and third-party files.
- Change generated files through their generators.

## Building and testing

- Build with `make build` or `make release`. Run Cargo commands one at a time to avoid cache lock contention.
- Run targeted tests. Avoid the full workspace suite. For cloud-engine integration tests, use `cargo test --package tests --test cloud_engine --features testexport <test_name>`. Some tests require `testexport`.
- Put failpoint tests in `tests/cloud_engine_failpoints/`. Failpoints are global and ordinary tests run concurrently.
- Name tests for the behavior and expected result. In long integration tests, briefly explain each major step without numbering the comments.
- Keep files created during tests in temporary directories and isolate cluster and mock server ports. For panic debugging, set `CI=1 LOG_FILE=/tmp/test.log` because the panic hook may call `_exit(1)`.
- For Rust or Cargo workspace changes, run `make format` and `make clippy`. Treat Clippy warnings as failures. Skip both for read-only tasks and changes outside Rust and Cargo. Check for unrelated edits before formatting because `make format` rewrites files.
- After editing Grafana dashboard sources (including `metrics/grafana/*.dashboard.py` and `shared_resource_diagnosis.py`), run `./scripts/gen-tikv-details-dashboard`. Commit the source changes and the resulting tracked JSON and checksum files. Leave ignored serverless outputs untracked. `scripts/check-dashboards` checks their checksums when present.

## Commits and pull requests

- Sign off every commit with `git commit -s`. Use the [issue templates](.github/ISSUE_TEMPLATE/) and [pull request template](.github/pull_request_template.md).
- Open a PR as ready for review only if the `deep-review` skill returned `approved` for the proposed changes before creation. Otherwise open a draft.
- Paste the full report under `### Deep Review` in the PR description before opening a ready PR or marking an approved draft ready.
