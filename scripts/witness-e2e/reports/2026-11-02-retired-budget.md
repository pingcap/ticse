# Witness 退休 snapshot counter 回收验证

Runtime 源码：`8bfc99dd891b215de7233c5d8bba014e1e7e0c29`。
实现与测试先推送至 draft PR 6381，再运行验证。

Log Store 的周期 GC 仅投递去重后的维护消息。该消息等待 Store owner
退出，并确认 RFEngine 中不再有 durable owner marker，然后按 Store0 有序
key range 每轮清理最多 64 条 generation counter。清理独立申请普通 IO
额度，再 apply 和投递持久化；已有待处理写入或额度不足时延后。

Counter 不承载 DFS 引用，清理不会删除 snapshot roots。活跃或冻结的 owner
仍保留完整 lifetime count；在清理前新选出的 owner 会阻止这次维护。
该修改不新增 owner 额度，也不改变 log GC 的 SafeMax 或 snapshot ACK 条件。

| 验证范围 | 用例数 | 结果 |
| --- | ---: | --- |
| RFEngine 有界 state range | 1 | 通过 |
| DFS references / snapshot roots / generation budget | 20 | 通过 |
| Store worker / owner / prepaid IO | 53 | 通过 |
| PD 不可用的 log、snapshot、parent recovery | 5 | 通过 |
| Full 和 PD 故障后的本地 recovery owner 选择 | 1 | 通过 |
| 完整 `make clippy` / `make format` | — | 通过，零 warning |

合计 74 个目标单元测试、6 个本机集群端到端测试。新增检查包括跨页清理、
损坏记录拒绝、保留 snapshot roots、活跃/冻结 owner 不退款、重新选择 owner、
待处理 Store 写入，以及清理前、仅内存 apply 后和持久化后的进程退出恢复。
真实 owner 生命周期用例完成物理 seal 和 durable clear 后才允许回收，
并检查普通 IO task 和重开后的结果。

对应 [镜像构建 41377619686](https://github.com/tidbcloud/cloud-storage-engine/actions/runs/41377619686)
的 AMD64、ARM64 和 combined manifest 均成功，关闭共享 daily tag 更新。
独立 registry 核验得到 Linux/amd64 runtime leaf
`sha256:5bce86934860c5a418f3b5a470a994d75dabf5ced74af25a577405620aa93c12`。

测试工具 `ffd282d1ce` 的 179 项离线测试通过。提交前先检查汇总资源与队列
优先级，再用官方模拟器生成 Pod；native builder 会丢弃组件 affinity，因此
第二轮通过原始 Pod 接口恢复冻结的 TiKV affinity、node selector 和 Operator
标签，并清除第一轮的 nodeName。所有预期 Store 必须位于不同 host，才允许
创建 execution。保留的证据不包含 raw Pod 凭据，不给 plan 注入固定 hostname。

旧 runtime `9c4144b5` 的 8C Full 申请 8240913 因逐节点 CPU/fast-disk 不足已取消，
没有分配 testbed。按用户授权回退为 Full/W 均 4C/16GiB，最新 runtime 的
[8240920](https://tcms.pingcap.net/dashboard/executions/plan/8240920) 已通过完整
模拟与 TCMS dryrun，并分配一套 2:2:1 testbed。截图中的旧
testbed 均已释放；始终只保留这一套。该环境现已 READY，完成 discovery
与放置配置，但 smoke 暴露 recovery-only owner 未提交尾部阻塞交接的问题。
修复及后续验证见[交接验证报告](2026-11-02-follower-handoff.md)。尚未取得
该环境上的故障或资源测量结果。

历史 orphan roots 的安全退休、跨 Region topology 的完整物理报价、fresh-peer
压力准入、外围 rollout，以及资源池高密写压和匹配 3F 成本对照仍未完成。
本轮测试不证明较低 W CPU/RSS、5GiB 硬 quota 或实际账单节省。
