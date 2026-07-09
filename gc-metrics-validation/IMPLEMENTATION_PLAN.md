# GC metrics 验证实现计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use
> `superpowers:subagent-driven-development` (recommended) or
> `superpowers:executing-plans` to implement this plan task-by-task. Steps use
> checkbox (`- [ ]`) syntax for tracking.

**Goal:** 构建 `gc-metrics-validation/` 下的本地 TiDB-X GC metrics 验证包，
一键启动集群、写入负载、推进 PD GC safe point，并断言 TiKV metrics 行为。

**Architecture:** 方案使用 shell 做进程编排，Go CLI 负责 PD GC API，Python
解析 Prometheus text metrics 并输出结构化报告。任务保持粗粒度：集群控制、
PD 工具、负载与 metrics 验证、主入口与文档、最终 smoke 验证。

**Tech Stack:** Bash, Go with local `github.com/tikv/pd` module replace,
Python 3 standard library, MySQL or MariaDB CLI, curl, TiDB-X binaries.

## Global constraints

这些约束适用于所有任务。实现时必须保持验证方案完全自包含在
`gc-metrics-validation/` 下。

- 只在 `gc-metrics-validation/` 下新增或修改验证文件。
- 不修改 `~/bin/start-tidb-x`；如需修改启动逻辑，复制后修改本地副本。
- 默认快速验证使用 `GC_METRICS_THRESHOLD=1MiB`。
- 默认写入 `keyspace1` 约 `256KiB`，写入 `keyspace2` 约 `2MiB`。
- 默认启动 1 个 PD、1 个 TiKV、2 个 TiDB。
- `keyspace1` TiDB 默认监听 `127.0.0.1:4001`。
- `keyspace2` TiDB 默认监听 `127.0.0.1:4002`。
- TiKV status 默认监听 `127.0.0.1:20180`。
- TiKV config 必须设置 `pd.report-store-size-with-keyspace-name = true`。
- TiKV config 必须设置 `gc.enable-safe-point-v2 = true`。
- 不启动 Prometheus 或 Grafana。
- 不运行全 workspace 测试。
- 不并发运行多个 `cargo` 命令。
- 本计划预计不修改 Rust 文件，因此不要求 `make clippy`。
- 所有 shell 脚本使用 `set -Eeuo pipefail`。
- 清理逻辑只能停止本验证流程启动的进程，不能使用宽泛的 `pkill`。
- 每轮 review 使用 1 个 reviewer agent，覆盖正确性、可维护性、脚本健壮性、
  用户操作体验，以及验证覆盖率。

---

## File structure

实现完成后，目录结构必须如下。`output/` 下只提交 `.gitignore`。

```text
gc-metrics-validation/
  DESIGN.md
  IMPLEMENTATION_PLAN.md
  README.md
  go.mod
  run-validation.sh
  start-gc-metrics-cluster.sh
  stop-cluster.sh
  config/
    pd.toml
    tikv.toml.tpl
  cmd/
    pd-gcctl/
      main.go
  scripts/
    load-keyspace.sh
    scrape-metrics.sh
    verify-metrics.py
    wait-http.sh
    wait-mysql.sh
  sql/
    prepare.sql
  output/
    .gitignore
```

`output/cluster.env` 是脚本之间的稳定接口。它必须包含这些变量：

```bash
DATA_DIR=/tmp/tidb-x-gc-metrics.example
PD_CLIENT_PORT=2379
PD_PEER_PORT=2380
PD_ADDR=127.0.0.1:2379
PD_URL=http://127.0.0.1:2379
TIKV_PORT=20160
TIKV_STATUS_PORT=20180
TIKV_METRICS_URL=http://127.0.0.1:20180/metrics
TIDB_KEYSPACE1_PORT=4001
TIDB_KEYSPACE1_STATUS_PORT=10081
TIDB_KEYSPACE2_PORT=4002
TIDB_KEYSPACE2_STATUS_PORT=10082
PD_PID=12345
TIKV_PID=12346
TIDB_KEYSPACE1_PID=12347
TIDB_KEYSPACE2_PID=12348
```

`pd-gcctl` 的 JSON 输出是稳定接口。`advance` 必须输出：

```json
{
  "keyspace_id": 1,
  "target": 4611686018427387904,
  "new_txn_safe_point": 4611686018427387904,
  "new_gc_safe_point": 4611686018427387904
}
```

`states` 必须输出：

```json
{
  "states": [
    {
      "keyspace_id": 1,
      "txn_safe_point": 4611686018427387904,
      "gc_safe_point": 4611686018427387904
    }
  ]
}
```

`verify-metrics.py` 必须输出 `output/report.json`，结构如下：

```json
{
  "threshold_bytes": 1048576,
  "keyspaces": {
    "small": {
      "name": "keyspace1",
      "size_bytes": 262144,
      "gc_metric_present": false
    },
    "large": {
      "name": "keyspace2",
      "size_bytes": 2097152,
      "gc_metric_present": true,
      "expected_gc_safe_point": 4611686018427387904,
      "observed_gc_safe_point": 4611686018427387904
    }
  },
  "legacy_null_keyspace_metric_present": true,
  "unknown_keyspace_labels": [],
  "stale_cleanup": "skipped",
  "passed": true
}
```

---

### Task 1: 集群控制和配置文件

**Files:**

- Create: `gc-metrics-validation/config/pd.toml`
- Create: `gc-metrics-validation/config/tikv.toml.tpl`
- Create: `gc-metrics-validation/output/.gitignore`
- Create: `gc-metrics-validation/scripts/wait-http.sh`
- Create: `gc-metrics-validation/scripts/wait-mysql.sh`
- Create: `gc-metrics-validation/start-gc-metrics-cluster.sh`
- Create: `gc-metrics-validation/stop-cluster.sh`

**Interfaces:**

- Consumes: local TiDB-X binaries from `TIDB_BIN`, `PD_BIN`, and `TIKV_BIN`.
- Produces: `gc-metrics-validation/output/cluster.env` with the variables
  listed in the file structure section.
- Produces: a live local cluster with PD, TiKV, and two TiDB instances.

此任务建立集群启动和停止能力。完成后，开发者能单独启动集群、检查端口，
并只停止本验证流程创建的进程。

- [ ] **Step 1: 创建配置和 output ignore 文件**

  Add `gc-metrics-validation/config/pd.toml` with this content:

  ```toml
  [keyspace]
  pre-alloc = ["keyspace1", "keyspace2"]
  ```

  Add `gc-metrics-validation/config/tikv.toml.tpl` with this content:

  ```toml
  [pd]
  report-store-size-with-keyspace-name = true

  [raftstore]
  pd-heartbeat-tick-interval = "2s"
  pd-store-heartbeat-tick-interval = "2s"
  update-gc-safe-point-interval = "2s"
  skip-storage-size-metrics-threshold = "__GC_METRICS_THRESHOLD__"

  [storage]
  reserve-space = 0
  api-version = 2
  enable-ttl = true

  [ia]
  enabled = true

  [gc]
  enable-safe-point-v2 = true
  ```

  Add `gc-metrics-validation/output/.gitignore` with this content:

  ```gitignore
  *
  !.gitignore
  ```

- [ ] **Step 2: 创建等待 helper**

  Add `gc-metrics-validation/scripts/wait-http.sh`. It accepts
  `<url> <name> <timeout_seconds>` and exits after the URL returns HTTP 2xx or
  3xx. It prints the last curl error before failing.

  Add `gc-metrics-validation/scripts/wait-mysql.sh`. It accepts
  `<host> <port> <name> <timeout_seconds>` and tries `SELECT 1` through
  `mysql` first, then `mariadb` if `mysql` is not installed.

  Both scripts must use `set -Eeuo pipefail` and must print one success line:

  ```text
  <name> is ready
  ```

- [ ] **Step 3: 创建启动脚本**

  Create `gc-metrics-validation/start-gc-metrics-cluster.sh` by copying the
  structure of `~/bin/start-tidb-x` and applying these validation-specific
  changes:

  - Use `gc-metrics-validation/config/pd.toml`.
  - Render `config/tikv.toml.tpl` into `${DATA_DIR}/config/tikv.toml` by
    replacing `__GC_METRICS_THRESHOLD__` with `GC_METRICS_THRESHOLD`.
  - Start two TiDB processes:
    - `--keyspace-name=keyspace1`, port `TIDB_KEYSPACE1_PORT`.
    - `--keyspace-name=keyspace2`, port `TIDB_KEYSPACE2_PORT`.
  - Write all PIDs and ports to `output/cluster.env`.
  - Keep the script in the foreground by default.
  - Support `DETACH=1` to return after all ports are ready.

  The default binary lookup must be:

  ```bash
  TIDB_REPO="${TIDB_REPO:-${HOME}/dev/pingcap/tidb}"
  PD_REPO="${PD_REPO:-${HOME}/dev/pingcap/pd}"
  TIKV_REPO="${TIKV_REPO:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
  TIDB_BIN="${TIDB_BIN:-${TIDB_REPO}/bin/tidb-server}"
  PD_BIN="${PD_BIN:-${PD_REPO}/bin/pd-server}"
  ```

  `TIKV_BIN` lookup must prefer `${TIKV_REPO}/target/release/tikv-server`,
  then `${TIKV_REPO}/bin/tikv-server`, unless `TIKV_BIN` is set.

- [ ] **Step 4: 创建停止脚本**

  Add `gc-metrics-validation/stop-cluster.sh`. It reads
  `output/cluster.env`, sends `TERM` to
  `TIDB_KEYSPACE2_PID`, `TIDB_KEYSPACE1_PID`, `TIKV_PID`, and `PD_PID` in that
  order, waits up to 10 seconds, then sends `KILL` only to remaining PIDs from
  the env file.

- [ ] **Step 5: 验证任务 1**

  Run syntax checks:

  ```bash
  bash -n gc-metrics-validation/start-gc-metrics-cluster.sh
  bash -n gc-metrics-validation/stop-cluster.sh
  bash -n gc-metrics-validation/scripts/wait-http.sh
  bash -n gc-metrics-validation/scripts/wait-mysql.sh
  ```

  Expected result: all commands exit with status `0`.

- [ ] **Step 6: 提交任务 1**

  Commit only task 1 files:

  ```bash
  git add gc-metrics-validation/config \
    gc-metrics-validation/output/.gitignore \
    gc-metrics-validation/scripts/wait-http.sh \
    gc-metrics-validation/scripts/wait-mysql.sh \
    gc-metrics-validation/start-gc-metrics-cluster.sh \
    gc-metrics-validation/stop-cluster.sh
  git commit -s -m "test(gc-metrics): add validation cluster controls"
  ```

- [ ] **Review checkpoint for task 1**

  Use one reviewer agent for all review dimensions. The reviewer checks that
  process cleanup is PID-scoped, config rendering is deterministic, binary
  checks match the original startup script, and `cluster.env` contains every
  required variable.

---

### Task 2: PD GC control CLI

**Files:**

- Create: `gc-metrics-validation/go.mod`
- Create: `gc-metrics-validation/cmd/pd-gcctl/main.go`

**Interfaces:**

- Consumes: `PD_ADDR`, keyspace name, keyspace ID, and optional safe point
  target from command-line flags.
- Produces: JSON for `keyspace-id`, `advance`, and `states`.
- Produces: an `advance --safe-point auto` mode that uses PD TSO to generate a
  safe target.

此任务实现唯一的 PD API 入口。后续 shell 脚本只调用这个 CLI，不直接调用 PD
GC gRPC。

- [ ] **Step 1: 创建 Go module**

  Add `gc-metrics-validation/go.mod` with this content:

  ```go
  module gc-metrics-validation

  go 1.25.10

  require github.com/tikv/pd v0.0.0

  replace github.com/tikv/pd => ../../../../../pd
  ```

  The relative replace path points from `gc-metrics-validation/` to the local
  PD repository at `/home/wenxuan/dev/pingcap/pd`.

- [ ] **Step 2: 实现 CLI 命令**

  Add `gc-metrics-validation/cmd/pd-gcctl/main.go`. It must implement:

  - `keyspace-id --name keyspace1`
  - `advance --keyspace-id 1 --safe-point auto`
  - `advance --keyspace-id 1 --safe-point 4611686018427387904`
  - `states`

  `--pd` defaults to `127.0.0.1:2379`.

  `advance --safe-point auto` must call `cli.GetTS(ctx)` and convert the
  returned physical and logical values to a TiDB timestamp with:

  ```go
  target := uint64(physical)<<18 | uint64(logical)
  ```

  `advance` must call:

  ```go
  controller := cli.GetGCInternalController(keyspaceID)
  txnResult, err := controller.AdvanceTxnSafePoint(ctx, target)
  gcResult, err := controller.AdvanceGCSafePoint(ctx, txnResult.NewTxnSafePoint)
  ```

  The output field `target` must be the target passed to
  `AdvanceTxnSafePoint`. The output field `new_gc_safe_point` must be
  `gcResult.NewGCSafePoint`.

  `states` must call:

  ```go
  states, err := cli.GetGCStatesClient(0).GetAllKeyspacesGCStates(ctx)
  ```

  and print a sorted JSON array by `keyspace_id`.

- [ ] **Step 3: 实现 keyspace name 查询**

  In `keyspace-id`, query the PD HTTP API:

  ```text
  http://127.0.0.1:2379/pd/api/v2/keyspaces/keyspace1
  ```

  Parse the response JSON and print:

  ```json
  {"name":"keyspace1","id":1}
  ```

  If the endpoint returns a non-2xx status or the JSON lacks an `id`, exit
  non-zero and print the response body to stderr.

- [ ] **Step 4: 验证任务 2**

  Compile the Go CLI:

  ```bash
  cd gc-metrics-validation
  go test ./cmd/pd-gcctl
  ```

  Expected result: command exits with status `0`. If the command fails because
  module dependencies are not present in the local Go cache, rerun with
  approved network access.

- [ ] **Step 5: 提交任务 2**

  Commit only task 2 files:

  ```bash
  git add gc-metrics-validation/go.mod \
    gc-metrics-validation/cmd/pd-gcctl/main.go
  git commit -s -m "test(gc-metrics): add PD GC control CLI"
  ```

- [ ] **Review checkpoint for task 2**

  Use one reviewer agent for all review dimensions. The reviewer checks PD
  client usage, TSO conversion, monotonic safe point handling, JSON stability,
  and clear error messages.

---

### Task 3: 负载、metrics 抓取和断言

**Files:**

- Create: `gc-metrics-validation/sql/prepare.sql`
- Create: `gc-metrics-validation/scripts/load-keyspace.sh`
- Create: `gc-metrics-validation/scripts/scrape-metrics.sh`
- Create: `gc-metrics-validation/scripts/verify-metrics.py`

**Interfaces:**

- Consumes: TiDB port, target byte count, metrics URL, PD states JSON, and
  expected GC safe point values.
- Produces: SQL load logs, `output/metrics.txt`, and `output/report.json`.
- Produces: exit status `0` only when all metric assertions pass.

此任务实现实际验证逻辑。完成后，可以手动写入两个 keyspace 的数据，抓取
metrics，并用 Python 断言 presence、absence、label，以及阈值关系。

- [ ] **Step 1: 创建 SQL 初始化文件**

  Add `gc-metrics-validation/sql/prepare.sql` with this content:

  ```sql
  CREATE DATABASE IF NOT EXISTS gc_metrics_validation;
  USE gc_metrics_validation;
  CREATE TABLE IF NOT EXISTS kv_payload (
      id BIGINT PRIMARY KEY,
      payload VARBINARY(16384) NOT NULL,
      updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
  );
  ```

- [ ] **Step 2: 创建负载脚本**

  Add `gc-metrics-validation/scripts/load-keyspace.sh`. It must accept:

  ```bash
  load-keyspace.sh --host 127.0.0.1 --port 4001 --bytes 262144 --tag keyspace1
  ```

  The script must:

  - Select `mysql` if available, otherwise `mariadb`.
  - Run `sql/prepare.sql`.
  - Generate deterministic `INSERT ... ON DUPLICATE KEY UPDATE` statements.
  - Use `ROW_PAYLOAD_BYTES`, default `8192`.
  - Compute row count as
    `(target_bytes + ROW_PAYLOAD_BYTES - 1) / ROW_PAYLOAD_BYTES`.
  - Write client output to `output/mysql-<tag>.log`.

- [ ] **Step 3: 创建 metrics 抓取脚本**

  Add `gc-metrics-validation/scripts/scrape-metrics.sh`. It must accept:

  ```bash
  scrape-metrics.sh http://127.0.0.1:20180/metrics output/metrics.txt
  ```

  The script must use `curl -fsSL`, write to a temporary file in the same
  directory, then atomically move it into place.

- [ ] **Step 4: 创建 Python verifier**

  Add `gc-metrics-validation/scripts/verify-metrics.py`. It must accept:

  ```bash
  python3 scripts/verify-metrics.py \
    --metrics output/metrics.txt \
    --pd-states output/pd-gc-states.json \
    --report output/report.json \
    --threshold-bytes 1048576 \
    --small-keyspace keyspace1 \
    --large-keyspace keyspace2 \
    --expected-large-gc-safe-point 4611686018427387904
  ```

  The parser must support Prometheus text lines in this form:

  ```text
  metric_name{label_a="value",label_b="value"} 123
  metric_name 123
  ```

  It must handle escaped `\"` and `\\` inside label values.

  It must compute keyspace storage size by summing
  `tikv_keyspace_size_bytes` samples for each keyspace name. It must treat
  missing samples as size `0`.

  It must fail when:

  - `keyspace2` size is below threshold.
  - `keyspace1` size is greater than or equal to threshold.
  - `tikv_raftstore_keyspace_gc_safe_points{keyspace_name="keyspace2"}` is
    missing.
  - `keyspace2` GC metric value differs from
    `--expected-large-gc-safe-point`.
  - `tikv_raftstore_keyspace_gc_safe_points{keyspace_name="keyspace1"}` is
    present.
  - `tikv_gcworker_autogc_safe_point` is missing.
  - Any `tikv_raftstore_keyspace_gc_safe_points` label value starts with
    `<unknown_` and `--allow-unknown-keyspace-label` is not set.

- [ ] **Step 5: 验证任务 3**

  Run static checks:

  ```bash
  bash -n gc-metrics-validation/scripts/load-keyspace.sh
  bash -n gc-metrics-validation/scripts/scrape-metrics.sh
  python3 -m py_compile gc-metrics-validation/scripts/verify-metrics.py
  ```

  Expected result: all commands exit with status `0`.

  Add a small fixture inside a temporary directory and run the verifier against
  it. The fixture must contain:

  ```text
  tikv_keyspace_size_bytes{type="used",keyspace_name="keyspace1",storage_class="standard"} 262144
  tikv_keyspace_size_bytes{type="used",keyspace_name="keyspace2",storage_class="standard"} 2097152
  tikv_raftstore_keyspace_gc_safe_points{keyspace_name="keyspace2"} 4611686018427387904
  tikv_gcworker_autogc_safe_point 0
  ```

  Expected result: verifier exits with status `0` and writes
  `"passed": true` in the report.

- [ ] **Step 6: 提交任务 3**

  Commit only task 3 files:

  ```bash
  git add gc-metrics-validation/sql/prepare.sql \
    gc-metrics-validation/scripts/load-keyspace.sh \
    gc-metrics-validation/scripts/scrape-metrics.sh \
    gc-metrics-validation/scripts/verify-metrics.py
  git commit -s -m "test(gc-metrics): add workload and metric verifier"
  ```

- [ ] **Review checkpoint for task 3**

  Use one reviewer agent for all review dimensions. The reviewer checks parser
  correctness, threshold math, negative assertions, deterministic SQL load, and
  report readability.

---

### Task 4: 主入口和用户文档

**Files:**

- Create: `gc-metrics-validation/run-validation.sh`
- Create: `gc-metrics-validation/README.md`
- Modify: `gc-metrics-validation/DESIGN.md`

**Interfaces:**

- Consumes: all scripts and `pd-gcctl` from tasks 1 through 3.
- Produces: one command, `./gc-metrics-validation/run-validation.sh`, that runs
  the default validation flow.
- Produces: documentation for dependencies, environment variables, outputs,
  failure handling, and cleanup.

此任务把前面组件接成一键验证流程，并补齐用户文档。完成后，用户可以直接
运行默认快速验证，也可以用环境变量切换到更高阈值。

- [ ] **Step 1: 创建主入口脚本**

  Add `gc-metrics-validation/run-validation.sh`. It must:

  - Set defaults for all variables listed in `DESIGN.md`.
  - Start the cluster with `DETACH=1`.
  - Source `output/cluster.env`.
  - Resolve `keyspace1` and `keyspace2` IDs with `pd-gcctl keyspace-id`.
  - Load `SMALL_BYTES` through `TIDB_KEYSPACE1_PORT`.
  - Load `LARGE_BYTES` through `TIDB_KEYSPACE2_PORT`.
  - Run `pd-gcctl advance --safe-point auto` for both keyspaces.
  - Save `pd-gcctl states` output to `output/pd-gc-states.json`.
  - Poll metrics until the large keyspace GC metric appears or a `60s`
    timeout expires.
  - Run `verify-metrics.py`.
  - Stop the cluster unless `KEEP_CLUSTER=1`.

  On failure, it must print:

  ```text
  Validation failed. Inspect:
    gc-metrics-validation/output/metrics.txt
    gc-metrics-validation/output/report.json
    ${DATA_DIR}/logs
  ```

- [ ] **Step 2: 写 README**

  Add `gc-metrics-validation/README.md`. It must document:

  - What the validation checks.
  - Required local tools: `bash`, `curl`, `go`, `python3`, and `mysql` or
    `mariadb`.
  - Required binaries: TiDB, PD, and TiKV.
  - Default command:

    ```bash
    ./gc-metrics-validation/run-validation.sh
    ```

  - `50MiB` mode:

    ```bash
    GC_METRICS_THRESHOLD=50MiB LARGE_BYTES=67108864 \
      ./gc-metrics-validation/run-validation.sh
    ```

  - `KEEP_CLUSTER=1` mode.
  - Where to find logs and reports.
  - How to stop a retained cluster:

    ```bash
    ./gc-metrics-validation/stop-cluster.sh
    ```

- [ ] **Step 3: 同步设计文档**

  Update `gc-metrics-validation/DESIGN.md` only if implementation choices
  differ from the approved design. Keep changes factual and limited to the
  validation package.

- [ ] **Step 4: 验证任务 4**

  Run syntax and compile checks:

  ```bash
  bash -n gc-metrics-validation/run-validation.sh
  cd gc-metrics-validation
  go test ./cmd/pd-gcctl
  python3 -m py_compile scripts/verify-metrics.py
  ```

  Expected result: all commands exit with status `0`.

- [ ] **Step 5: 提交任务 4**

  Commit only task 4 files:

  ```bash
  git add gc-metrics-validation/run-validation.sh \
    gc-metrics-validation/README.md \
    gc-metrics-validation/DESIGN.md
  git commit -s -m "test(gc-metrics): add validation entrypoint and docs"
  ```

- [ ] **Review checkpoint for task 4**

  Use one reviewer agent for all review dimensions. The reviewer checks
  end-to-end flow wiring, cleanup behavior, README accuracy, command examples,
  and whether the implementation still matches `DESIGN.md`.

---

### Task 5: 最终 smoke 验证和收尾

**Files:**

- Modify only if needed: files under `gc-metrics-validation/`

**Interfaces:**

- Consumes: the full validation package.
- Produces: a completed local smoke run or a clear blocker report with the
  exact failing command and artifact paths.

此任务跑真实本地验证并完成最终检查。它不增加新功能，只修正前面任务暴露的
集成问题。

- [ ] **Step 1: 运行静态检查**

  Run:

  ```bash
  bash -n gc-metrics-validation/*.sh
  bash -n gc-metrics-validation/scripts/*.sh
  python3 -m py_compile gc-metrics-validation/scripts/verify-metrics.py
  cd gc-metrics-validation
  go test ./cmd/pd-gcctl
  ```

  Expected result: all commands exit with status `0`.

- [ ] **Step 2: 运行默认真实集群验证**

  Run:

  ```bash
  ./gc-metrics-validation/run-validation.sh
  ```

  Expected result: command exits with status `0`, prints a pass summary, and
  writes `gc-metrics-validation/output/report.json` with `"passed": true`.

- [ ] **Step 3: 检查工作树**

  Run:

  ```bash
  git status --short
  git diff --stat
  ```

  Expected result: only intended files under `gc-metrics-validation/` are
  modified or untracked. Existing unrelated `docs/` remains untouched.

- [ ] **Step 4: 修正 smoke 暴露的问题**

  If the smoke run fails, make the smallest scoped fix under
  `gc-metrics-validation/`, rerun the failed command, then rerun the static
  checks from step 1.

- [ ] **Step 5: 提交最终修正**

  If task 5 changed files, commit only those files:

  ```bash
  git add gc-metrics-validation
  git commit -s -m "test(gc-metrics): stabilize validation smoke"
  ```

  If task 5 made no file changes, do not create an empty commit.

- [ ] **Final review checkpoint**

  Use one reviewer agent for all review dimensions. The reviewer checks final
  diffs, smoke evidence, documentation accuracy, cleanup safety, and whether
  any generated runtime output was accidentally staged.

---

## Self-review checklist

The implementer must run this checklist before claiming completion.

- Every requirement in `gc-metrics-validation/DESIGN.md` maps to tasks 1
  through 5.
- Every new file is under `gc-metrics-validation/`.
- `output/` contains only `.gitignore` in git.
- No script uses broad process killing.
- `pd-gcctl advance` uses PD TSO for `--safe-point auto`.
- The verifier asserts both presence and absence of GC safe point metrics.
- Default run uses `1MiB` threshold and small local workloads.
- `50MiB` mode is documented and parameterized.
- There are no unstaged changes outside `gc-metrics-validation/`, except
  pre-existing user files such as the untracked `docs/` directory.
