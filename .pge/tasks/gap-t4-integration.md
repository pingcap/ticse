# Task: T4 — Exit Codes + Makefile + run.sh Integration

## Outcome

规范化退出码，更新 Makefile 和 run.sh，实现真正的一键运行。

## Requirements

### 1. 退出码规范化 (main.go)

修改 main.go 的退出逻辑：
- 退出码 0 = PASS（所有 invariant 通过）
- 退出码 1 = FAIL（invariant 被违反）
- 退出码 2 = 环境错误（PD 不可达、binary 不存在、Go build 失败等）

具体：
- `log.Fatalf` 改为 `fmt.Fprintf(os.Stderr, ...) + os.Exit(2)` 用于环境错误
- 不变量 fail 保持 `os.Exit(1)`
- 所有通过保持 `os.Exit(0)`（Go 默认）

### 2. Makefile 更新

现有 `chaos-test` 和 `chaos-check` target 保留。新增：

```makefile
chaos-test-managed:
	./tests/chaos/run.sh managed
```

### 3. run.sh 更新

在 `tests/chaos/run.sh` 中添加 `managed` 子命令：
- 检查所有必需的 binary 路径（PD_BIN, TIKV_BIN, TIDB_BIN, MINIO_BIN, MC_BIN）
- 缺失时打印明确的错误信息 + 退出码 2
- 构建 Go binary（如不存在）
- 调用 `./chaos-test --managed --pd-bin <PD_BIN> --tikv-bin <TIKV_BIN> ...`
- 环境变量：`PD_BIN`, `TIDB_BIN`, `MINIO_BIN`, `MC_BIN`（TIKV_BIN 已有默认值）

### 4. README 更新

更新 `tests/chaos/README.md`，添加 managed 模式说明。

## Files to Modify

- `tests/chaos/main.go` — 退出码逻辑
- `tests/chaos/run.sh` — managed 子命令
- `Makefile` — chaos-test-managed target
- `tests/chaos/README.md` — managed 模式文档

## Verify

```bash
# Attach mode still works
make chaos-check

# Managed mode (requires all binaries)
PD_BIN=/path/to/pd-server TIDB_BIN=/path/to/tidb-server \
MINIO_BIN=/path/to/minio MC_BIN=/path/to/mc \
make chaos-test-managed

# Exit code check
./chaos-test --workload none --time-limit 1s --attach; echo "exit=$?"
# Should be 0 (no workload = no invariant to fail)

./chaos-test --workload none --pd-endpoints 127.0.0.1:9999 --attach 2>&1; echo "exit=$?"
# Should be 2 (PD unreachable)
```