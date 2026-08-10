# Pin the CSE-compatible kvproto branch Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use
> superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use
> checkbox (`- [ ]`) syntax for tracking.

**Goal:** Publish the CSE-compatible kvproto history and replace the committed
local path override with a remotely resolvable Cargo dependency.

**Architecture:** Keep the existing CSE kvproto baseline at `683dad8` and
publish the three shared-lock protocol commits through a dedicated remote
branch whose tip is `d04fa04`. Configure the existing Cargo patch to follow
that branch, and commit its resolved SHA to `Cargo.lock`.

**Tech Stack:** Git, GitHub, Cargo, Rust, and Make.

## Global constraints

This change must satisfy the following constraints.

- Create `feat/shared-lock-upgrade-cse-compatible` at the complete revision
  `d04fa040275306661d8123933445bd72f7feaf7f`.
- Push the branch only to the `wfxr/kvproto` fork configured as `origin` in the
  local kvproto checkout.
- Do not move or rewrite `feat/shared-lock-upgrade-next-gen`.
- Keep CSE's workspace kvproto baseline at `683dad8` and use its existing
  `[patch]` section for the temporary fork dependency.
- Remove the machine-local absolute path from the CSE manifest and lock
  `Cargo.lock` to `d04fa040275306661d8123933445bd72f7feaf7f`.
- Do not add APIV3 support or modify Rust production code.
- Run Cargo commands sequentially.
- Do not create a CSE commit unless the user requests one separately.

---

### Task 1: Publish the compatible kvproto branch

This task creates a stable remote reference for the existing compatible
kvproto commit without changing the checked-out kvproto worktree.

**Files:**

- Modify remote Git ref:
  `wfxr/kvproto:refs/heads/feat/shared-lock-upgrade-cse-compatible`
- Do not modify tracked files.

**Interfaces:**

- Consumes: kvproto commit
  `d04fa040275306661d8123933445bd72f7feaf7f`.
- Produces: remote branch
  `feat/shared-lock-upgrade-cse-compatible` at that exact commit.

- [x] **Step 1: Verify the source commit and repository state**

Run:

```bash
git -C /home/wenxuan/dev/pingcap/kvproto/.wt/feat/shared-lock-upgrade-next-gen \
  status --short --branch
git -C /home/wenxuan/dev/pingcap/kvproto/.wt/feat/shared-lock-upgrade-next-gen \
  show --no-patch --format='%H %P %s' \
  d04fa040275306661d8123933445bd72f7feaf7f
git ls-remote https://github.com/wfxr/kvproto.git \
  refs/heads/feat/shared-lock-upgrade-cse-compatible
```

Expected: the worktree has no tracked changes, the commit resolves to
`d04fa040275306661d8123933445bd72f7feaf7f`, and the remote branch is absent.

- [x] **Step 2: Create and push the branch**

Run:

```bash
git -C /home/wenxuan/dev/pingcap/kvproto/.wt/feat/shared-lock-upgrade-next-gen \
  branch feat/shared-lock-upgrade-cse-compatible \
  d04fa040275306661d8123933445bd72f7feaf7f
git -C /home/wenxuan/dev/pingcap/kvproto/.wt/feat/shared-lock-upgrade-next-gen \
  push origin \
  refs/heads/feat/shared-lock-upgrade-cse-compatible:refs/heads/feat/shared-lock-upgrade-cse-compatible
```

Expected: GitHub creates the branch without moving any existing branch.

- [x] **Step 3: Verify the local and remote branch tips**

Run:

```bash
git -C /home/wenxuan/dev/pingcap/kvproto/.wt/feat/shared-lock-upgrade-next-gen \
  rev-parse refs/heads/feat/shared-lock-upgrade-cse-compatible
git ls-remote https://github.com/wfxr/kvproto.git \
  refs/heads/feat/shared-lock-upgrade-cse-compatible
```

Expected: both commands report
`d04fa040275306661d8123933445bd72f7feaf7f`.

---

### Task 2: Reference the compatible branch from CSE

This task replaces the nonportable path patch and records the remote branch's
resolved commit in the lockfile.

**Files:**

- Modify: `Cargo.toml:239-240`
- Modify: `Cargo.lock:5614-5617`
- Verify: `components/sst_importer/src/sst_writer.rs`
- Verify: `components/pd_client/src/client.rs`

**Interfaces:**

- Consumes: the remote branch created by Task 1.
- Produces: a Cargo patch sourced from `wfxr/kvproto` and a lockfile entry
  resolved to `d04fa040275306661d8123933445bd72f7feaf7f`.

- [x] **Step 1: Confirm the existing dependency failure**

The failure was observed before this plan was written. The committed path
patch resolved to kvproto `1597e7b`, and these commands failed with APIV3
compatibility errors:

```bash
cargo check -p sst_importer
cargo check -p pd_client
```

Expected RED evidence:

- `sst_importer` reports that `ApiVersion::V3` is not covered.
- `pd_client` reports that `GcSafePointV2.keyspace_id` does not exist.

- [x] **Step 2: Replace the local path with the remote branch**

Change the Cargo patch to this exact content:

```toml
[patch.'https://github.com/pingcap/kvproto.git']
kvproto = { git = "https://github.com/wfxr/kvproto.git", branch = "feat/shared-lock-upgrade-cse-compatible" }
```

- [x] **Step 3: Resolve the dependency and update the lockfile**

Run:

```bash
cargo check -p sst_importer -p pd_client
```

Expected: the `kvproto` package source uses the compatibility branch and
resolves to `d04fa040275306661d8123933445bd72f7feaf7f`. A normal dependency
resolution is required because the old path package has no source package ID
that `cargo update -p kvproto` can select.

- [x] **Step 4: Verify the dependency and targeted compilation**

Run the Cargo commands sequentially:

```bash
cargo tree -p kvproto
cargo check --locked -p sst_importer -p pd_client
cargo test --locked -p tikv --lib pending_upgrader
cargo test --locked --package tests --test cloud_engine --features testexport \
  test_confirmed_holder_removal_returns_shared_lock_lost
```

Expected: Cargo reports kvproto revision `d04fa04`, both packages compile, the
seven matching pending-upgrader unit tests pass, and the confirmed-holder
integration test passes.

- [x] **Step 5: Run repository-required checks**

Run:

```bash
make format
make clippy
```

Expected: formatting produces no unintended changes, and clippy exits without
errors or warnings.

- [x] **Step 6: Review the final changes**

Run:

```bash
git diff --check
git diff -- Cargo.toml Cargo.lock
git status --short
```

Expected: the CSE diff contains the remote Cargo patch, the corresponding
lockfile source, and this implementation plan. No machine-local kvproto path
remains.
