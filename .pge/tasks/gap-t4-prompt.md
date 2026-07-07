# Task: T4 — Exit Codes Finalization + Makefile + run.sh Managed Mode

你是 CSE 项目的开发者。需要完成混沌测试框架的最后集成工作。

注意：T1 已经在 main.go 中完成了退出码规范化的核心工作（log.Fatalf → os.Exit(2)）。T4 的重点是 **run.sh managed 子命令 + Makefile target + README 更新**。

## 现有状态

- `tests/chaos/main.go` 已有 `--managed` flag 和退出码规范化
- `tests/chaos/run.sh` 已有 check/degrade/cascade/cas/workload/all 子命令
- `Makefile` 已有 `chaos-test` 和 `chaos-check` target
- `tests/chaos/README.md` 已存在

## 目标

### 1. run.sh 添加 `managed` 子命令

在 `tests/chaos/run.sh` 中添加 `managed` 子命令：

```bash
cmd_managed() {
    local output="${CHAOS_OUTPUT:-report-managed.json}"

    # 检查必需的 binary 路径
    local missing=0
    for var in PD_BIN TIDB_BIN MINIO_BIN MC_BIN; do
        local val
        eval "val=\${$var:-}"
        if [ -z "$val" ] || [ ! -x "$val" ]; then
            echo "  [FAIL] $var not set or not executable: ${val:-<empty>}"
            missing=1
        fi
    done
    if [ "$missing" -eq 1 ]; then
        echo ""
        echo "  Required environment variables for managed mode:"
        echo "    PD_BIN     Path to pd-server"
        echo "    TIDB_BIN   Path to tidb-server"
        echo "    MINIO_BIN  Path to minio"
        echo "    MC_BIN     Path to mc (MinIO Client)"
        echo "    TIKV_BIN   Path to tikv-server (default: \$REPO_ROOT/target/debug/tikv-server)"
        exit 2
    fi

    # Build Go program if needed
    if [ ! -x "$SCRIPT_DIR/chaos-test" ]; then
        echo "Building chaos-test Go binary ..."
        (cd "$SCRIPT_DIR" && go build -o chaos-test .) || {
            echo "[FAIL] Go build failed."
            return 1
        }
    fi

    local args=(
        --managed
        --pd-bin "$PD_BIN"
        --tikv-bin "$TIKV_BIN"
        --tidb-bin "$TIDB_BIN"
        --minio-bin "$MINIO_BIN"
        --mc-bin "$MC_BIN"
        --workload "${CHAOS_WORKLOAD:-counter}"
        --nemesis "${CHAOS_NEMESIS:-none}"
        --time-limit "${CHAOS_TIME:-30s}"
        --concurrency "${CHAOS_CONCURRENCY:-4}"
        --output "$output"
    )

    echo "═══ Managed Chaos Test ═══"
    "$SCRIPT_DIR/chaos-test" "${args[@]}"
}
```

在 case 分发中添加 `managed)`：
```bash
case "$cmd" in
    check|degrade|cascade|cas|workload|all|setup|managed)
        ...
```

在 usage() 中添加 managed 说明。

### 2. Makefile 添加 target

在 Makefile 的 chaos-test target 后面添加：

```makefile
# Managed chaos test: starts its own cluster from scratch.
# Requires: PD_BIN, TIDB_BIN, MINIO_BIN, MC_BIN environment variables.
chaos-test-managed:
	./tests/chaos/run.sh managed
```

同时在 `.PHONY` 行添加 `chaos-test-managed`。

### 3. README 更新

更新 `tests/chaos/README.md`，添加：
- Managed 模式 vs Attach 模式说明
- `make chaos-test-managed` 使用方法
- 所需环境变量列表

## 参考文件

先读以下文件：
- `tests/chaos/run.sh` — 当前完整内容
- `Makefile` — 搜索 `chaos-test` 了解现有 target
- `tests/chaos/README.md` — 当前内容

## 约束

- run.sh 中不要破坏现有子命令
- Makefile 中不要修改现有 target
- README.md 保持简洁

## 完成后验证

```bash
# run.sh managed 应该在缺少 binary 时返回 exit 2
bash tests/chaos/run.sh managed 2>&1; echo "exit=$?"
# 预期 exit=2

# help 应显示 managed
bash tests/chaos/run.sh help 2>&1 | grep managed

# Makefile 有新 target
grep chaos-test-managed Makefile
```

完成后输出 DONE。