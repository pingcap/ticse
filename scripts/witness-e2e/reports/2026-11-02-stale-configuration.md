# Witness 配置落后时的恢复交接验证

Runtime 源码：`4b5d5e44471c65824de42ebbea50c3d59ab27c96`。
实现和测试均先推送至 draft PR 6381，再运行验证。

仍只使用 ksyun-benchbot 的
[8240920](https://tcms.pingcap.net/dashboard/executions/plan/8240920)：
2:2:1，四个 Full 与一个 W 均 4C/16GiB，W data 请求 5GiB、Raft 请求
20GiB。租约已续到 2026-11-02 17:26:57 +08:00，没有再创建 testbed。

资源池测试环境先仅将 W 从 `8bfc99dd89` 更新为 `59be9d14df`，核对实际
container digest、二进制 Git hash、Store ID 和 immutable capability。
旧 Region 850 owner 完成物理 seal 和 clear 后，Region 61 接管 owner，
从而证实前一轮未提交尾部修复已进入真实执行路径。

Region 61 又暴露了配置落后问题：本地 voters 为 `{157,62,1339}`，
conf_ver 为 5，control/commit/accepted-through 均为 12、data boundary
为 7；PD 中当前 Full leader 已是 peer 20201，conf_ver 为 8。
W 已通过 Raft heartbeat 跟随新 leader，但本地成员列表尚无它。仅靠本地
成员判断 Full 会使 owner 交接与补齐成员变更互相等待。126 个 Region
中有 118 个 W peer 等待同步；后续 Full/worker 升级尚未执行。

本轮修复包括三处相互关联的边界：

- Recovery-only follower 交接可使用当前 Raft leader 的缓存 Full voter
  信息。本地已知成员的角色优先，W/learner 信息不能授权交接；GC 和
  typed transfer 继续使用各自原有的成员与进度校验。
- 冻结期间只允许同任期、同 Region range version、配置版本不落后的
  已知 Full leader heartbeat，将 commit 封顶到 W 当前值。配置落后时
  仍可读取本地实际磁盘状态，但不能确认不匹配的压力 session/drain plan。
  这样物理资源恢复后可停止反复选取 owner，让普通复制补齐配置。
- 交接还要求一个选举超时内真正收到、并已交给 Raft 的当前 Full leader
  Append/Heartbeat。活动证据按 leader ID、任期和实际经过时间校验；
  物理 seal 暂停 tick 时仍会过期。旧 leader ID 或另一个落后 Full 的
  投票不能刷新它，避免 Full 已故障后反复 seal，饿死 W 自己的选举。

这些变化不增加持久化额度，不更改 owner/Store/protocol 格式，也不删除
未提交日志或 DFS/topology 引用。物理 seal、完整下一轮 funding 和
all-copy durable clear 仍是释放 owner 的前提。

| 验证范围 | 独立用例数 | 结果 |
| --- | ---: | --- |
| Peer FSM、冻结 heartbeat、配置/角色和采样边界 | 148 | 通过 |
| Pressure session 与 Full leader 活动期限 | 13 | 通过 |
| Store owner、预算和交接 | 22 | 通过 |
| Store worker、真实 IO seal/clear 和重启 | 53 | 通过 |
| PD-down 日志、snapshot、配置落后及父子 Region 恢复 | 6 | 通过 |
| Full 与 PD 故障后本地 owner 选择 | 1 | 通过 |
| 完整 `make clippy` / `make format` | — | 通过，零 warning |

合计 236 个单元测试、7 个本机集群端到端测试。新增四节点用例让 W 错过
Full 替换的日志，并跨 W 重启保持阻断；短暂 heartbeat 延迟通过正常选举
tick 选取本地 owner。随后令 PD 不可用并关闭另一 Full，检查新 Full 在 seal
期间保持同一任期，交接后 W 补齐配置，Full 恢复写入且数据核对正确，W
没有用户 Shard。
另有单测覆盖缓存角色不能覆盖本地角色、错误 term/range/W/learner 拒绝、
本地采样限流且不确认旧压力请求，以及活动证据的 leader/term/时间边界。

开发中暴露的测试过滤器重启丢失、未触发本地 owner、配置追赶饥饿和
snapshot 选举饥饿均已处理；最终源码上完整恢复回归通过。

[镜像构建 41395475640](https://github.com/tidbcloud/cloud-storage-engine/actions/runs/41395475640)
已完成双架构与 combined manifest 构建，关闭共享 daily tag 更新，独立
核对两个 runtime leaf。W 已更新为 `4b5d5e4447` 并验证实际二进制/digest；
Region 61 已追平配置。随后 61/126 个 Region 满足放置规则，剩余 65 个
未初始化 W 暴露首次 snapshot 的空日志采样边界。等待超时后流程退出，
Full/worker 仍为 `8bfc99dd89`，原 owner provenance 未改变。
该边界的后续修复与验证见
[新 W bootstrap 报告](2026-11-02-empty-witness-bootstrap.md)。

高密写压、低密故障的远端 RTO、匹配 3F 的 CPU/RSS/成本对照仍待执行。
当前两块挂载对应不同 NVMe 设备，但 `df` 显示实际文件系统均约 3.6TiB，
并未证明 5GiB/20GiB 硬 quota。等 4C 回退也不证明更小 W 计算规格或账单
节省；后续须分别报告实际目录用量、进程资源和配置请求。
