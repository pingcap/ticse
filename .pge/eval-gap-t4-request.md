# Evaluation: T4 — Exit Codes + Makefile + run.sh Managed Mode

你是代码审查员。验证以下任务的完成质量。

## 验收标准

### run.sh managed 子命令
- [ ] `cmd_managed()` 函数存在
- [ ] 检查 PD_BIN, TIDB_BIN, MINIO_BIN, MC_BIN 四个环境变量
- [ ] 缺失时 exit 2 + 打印错误信息
- [ ] 构建 Go binary（如不存在）
- [ ] 调用 chaos-test --managed + 正确参数
- [ ] case 分发中有 `managed`
- [ ] usage/help 中有 managed 说明
- [ ] 现有子命令 (check/degrade/cascade/cas/workload/all/setup) 未被破坏

### Makefile
- [ ] `chaos-test-managed` target 存在
- [ ] 在 .PHONY 列表中
- [ ] 现有 chaos-test/chaos-check 未被修改

### README
- [ ] 有 managed 模式说明
- [ ] 有所需环境变量列表

### 退出码验证
- [ ] `env -u PD_BIN -u TIDB_BIN -u MINIO_BIN -u MC_BIN bash tests/chaos/run.sh managed; echo $?` 输出 2

## 操作步骤

1. 读 `tests/chaos/run.sh` — 重点看 cmd_managed 函数和 case 分发
2. 读 `Makefile` — 搜索 chaos-test-managed
3. 读 `tests/chaos/README.md`
4. 运行验证命令
5. 将评估报告写入 `/home/genius/project/cloud-storage-engine/.pge/eval-gap-t4.md`

## 评估报告格式

```markdown
# Eval: gap-t4 — Integration

## Verdict: PASS / FAIL

## Checklist
| Criterion | Status | Notes |
|-----------|--------|-------|
| ... | ✅/❌ | ... |

## Issues Found (if any)
```