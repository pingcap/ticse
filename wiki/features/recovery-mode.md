# Recovery Mode — 故障恢复模式

> Recovery Mode 是 CSE 在严重故障时的降级恢复机制。

## 核心路径

- `cmd/cse-ctl/src/recovery.rs` — cse-ctl 恢复操作
- `doc/features/recovery_mode.md` — 设计文档

## 关键操作

| 操作 | 描述 |
|------|------|
| Unsafe Recover | Region 多数副本丢失时的紧急恢复 |
| SST 文件修复 | 检测并修复损坏的 SST 文件 |
| MVCC 修复 | 修复 MVCC 不一致 |
| 锁清理 | 清理残留锁 |

## cse-ctl 工具

```bash
# Unsafe recover
./cse-ctl unsafe-recover --host <host>:<port>

# 检查 SST 文件
./cse-ctl show sst

# 扫描损坏文件
./cse-ctl show scan-bad-table-file

# MVCC 检查
./cse-ctl mvcc <key>

# 数据一致性检查
./cse-ctl check-table
./cse-ctl resolve-lock
```

参考文档：`doc/features/recovery_mode.md`、`doc/sop.md`