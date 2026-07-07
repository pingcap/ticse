# Spec: L3 Chaos Test Gap Fill

## Goal

将 `tests/chaos/` Go 程序从"散装 attach 模式工具"升级为设计文档要求的**自包含混沌测试框架**：一键 `make chaos-test` 在任意 Linux 机器上从零启动集群 → 注入故障 → 验证不变量 → 输出报告 → 清理。

## Design Reference

`docs/design/2f1a-test-design.md` §4.3 L3 混沌测试

## Acceptance Criteria

### AC1: 集群生命周期管理
- Go 程序能通过 `--managed` flag 自管理集群：启动 MinIO + PD + N×TiKV + TiDB → 配置 2F1A → 运行测试 → 清理
- 通过 `--attach` flag 连接已有集群（向后兼容）
- 所有 binary 路径通过 CLI 参数或环境变量指定，不硬编码
- 动态端口分配（`net.Listen(":0")`），不硬编码端口
- `--managed` 模式结束后自动 kill 所有子进程 + 清理临时数据目录
- 验证命令：`./chaos-test --managed --pd-bin <path> --tikv-bin <path> --tidb-bin <path> --time-limit 10s --workload counter`，退出码 0

### AC2: Set Workload
- 实现 Set workload（L3-W3）：并发 worker 各自写入唯一 key，最终验证所有已确认写入可读
- `--workload set` 可用
- 验证：运行后 report.json 中 `set_final` check 为 PASS

### AC3: Partition + Pause Nemesis
- PartitionNemesis：通过 iptables 对 TiKV 端口注入网络分区
- PauseNemesis：通过 SIGSTOP/SIGCONT 暂停/恢复 TiKV 进程
- 无 root 权限时优雅降级（打印 warning，不 crash）
- `--nemesis partition,pause,kill` 可组合使用
- 验证：`--nemesis pause` 不报错（partition 需要 root，验证降级行为即可）

### AC4: 退出码规范化
- 退出码 0 = PASS（所有不变量通过）
- 退出码 1 = FAIL（不变量被违反）
- 退出码 2 = 环境错误（PD 不可达、binary 不存在等）

### AC5: 一键运行
- `make chaos-test` 在已有集群时自动 attach 运行
- `make chaos-test-managed` 使用 managed 模式（需要额外 binary 路径参数）
- `tests/chaos/run.sh` 增加 `managed` 子命令

## Constraints

- **保留 TiDB SQL 方式**作为 workload 后端（client-go V2 与 api-version=2 不兼容，TiDB SQL 是设计文档认可的备选方案）
- **不重构已有目录结构**（不拆分为 workload/ nemesis/ checker/ 子目录）— flat 文件结构可工作，重构不在本次 scope
- **保持向后兼容**：现有 `--attach` 模式和 bash 脚本继续可用
- **Go 代码风格**：`gofmt -s -w` 通过
- **Linux only**：partition 需要 iptables（需要 root），其他 nemesis 不需要

## Out of Scope

- Heap workload（设计标注为高级，L3-W4）
- client-go KV API（api-version=2 不兼容，保持 TiDB SQL）
- 目录重构为 workload/ nemesis/ 子包
- L3-5 24h 稳定性测试
- L3-6 版本兼容性