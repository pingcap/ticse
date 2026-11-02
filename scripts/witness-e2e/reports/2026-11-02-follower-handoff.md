# Witness follower owner 交接与 quorum 验证

Runtime 源码：`59be9d14dfb311df4d6851cca1efd765fa2d321e`。
实现及测试先推送至 draft PR 6381，再运行验证。

唯一保留的资源池环境为
[8240920](https://tcms.pingcap.net/dashboard/executions/plan/8240920)：
ksyun-benchbot、2:2:1、Full/W 均 4C/16GiB，W data 请求 5GiB。
8C Full 的逐节点资源模拟失败后，使用用户授权的等规格回退。
旧 8250122、8214217 已 RELEASED，RMS 均返回 404；8240913 已取消且没有
分配 testbed。本轮未申请第二套环境。

该环境以 `8bfc99dd89` 镜像完成 discovery、capability/磁盘/实际放置检查和
placement rule 安装，SQL 建库、建表和写入成功；随后 2F1W smoke 无法收敛。
W 的 Region 850 停在 control/commit 17、accepted-through 18；最后一条日志
未提交，不能等待 control apply 到 18。全 Store owner 因而无法退出，其他
Region 的 W 加副本也被阻塞。没有开始密度准备或故障注入。

本次修复允许 recovery-only owner 在跟随已知 Full voter、控制游标覆盖
live/queued commit、ShardMeta 已持久化时启动物理交接。保留全部日志、DFS
roots 和 topology 依赖，交由 Full 的正常 Raft 同步覆盖未提交尾部。
W 为 candidate/leader 时不能走该路径；Full-drain 的 accepted-prefix 和
GC 安全条件不变。物理 seal、完整下一轮额度和所有副本上的 durable clear
仍是退出前提，失败则保留原 owner 和累计额度。

初版修复暴露出一个关联回归：W 在 Full 新任期 no-op 提交前开始 seal，
Store worker 又丢弃会推进 commit 的 heartbeat，Full 因此失去 quorum。
现在 Store inbox 分发与 Peer 共用同一 heartbeat 准备逻辑：只有来自已知
Full voter leader 的同任期 heartbeat 可以进入，commit 先封顶到 W 当前
commit。ACK 仅证明活跃，不证明日志持久化；不生成新的持久化 Ready，也
不推进控制状态。Append、snapshot、投票和任期变化仍等待交接完成。

| 验证范围 | 用例数 | 结果 |
| --- | ---: | --- |
| Peer FSM / GC / 冻结 heartbeat | 145 | 通过 |
| Store owner / 有限额度 / 交接 | 22 | 通过 |
| Store worker / 分发 / 真实 IO seal 与清理 | 53 | 通过 |
| PD-down 日志、snapshot、父子 Region 恢复 | 5 | 通过 |
| Full 与 PD 故障后本地 recovery owner 选择 | 1 | 通过 |
| 完整 `make clippy` / `make format` | — | 通过，零 warning |

合计 220 个独立单元测试和 6 个本机集群端到端测试。前置单位测试通过但
PD-down 两条失败的中间版本已被后续分发修复替代；最终源码上的两条均
通过，未放宽原有写入可用性断言。冻结测试在不消费慢速 IO 任务和 Ready
回调的条件下核对即时 heartbeat ACK、commit/日志尾不变、IO 额度不增长，
并拒绝错误来源、错误任期和 Append。

已提交一次精确源码
[镜像构建 41387675097](https://github.com/tidbcloud/cloud-storage-engine/actions/runs/41387675097)，
关闭共享 daily tag 更新。该镜像已构建成功并完成 registry 平台核验，
仅 W 已升级，旧 Region 850 owner 已完成物理交接；随后 Region 61 暴露
配置落后引起的交接阻塞。Full/worker 尚为旧版，后续修复及精确源码验证
见[配置落后验证报告](2026-11-02-stale-configuration.md)。
本机通过不代表远端恢复链路已通过，也不证明较低 W CPU/RSS、5GiB 硬
quota 或实际成本节省。高密写压与匹配 3F 对照仍待执行。
