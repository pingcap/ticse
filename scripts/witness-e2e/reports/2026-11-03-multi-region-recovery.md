# 多 Region 共用 Log Store 的 PD 不可用恢复验证

本轮 runtime / 测试源码：`4bcceb37d0e1194e72d708b0d71558a9843d5f34`。
PD companion 保持 `9bea49fbb650d3f5722b34037b2b5e10baa12345`，本轮未修改。
本轮恢复用例使用 TestPdClient 明确模拟 PD 不可用，不代替真实 PD 进程验收。
所有实现及测试先签名提交并推送到 draft PR 6381，再执行验证。

## 压力统计与 GC 权限

新 split 子 Region 在首次数据 flush 前，可能已有初始化的 Raft 截断位点。
压力采样以 `max(truncated, min(data_persisted, control_applied))` 解释剩余
日志用量；这个边界只用于统计。GC 仍要求 initial-flushed 的持久化
ShardMeta checkpoint、控制进度和 parent / split / merge / snapshot 约束。
不能因为磁盘压力恢复 Normal 就删除 parent 引用或授权日志截断。

压力响应携带 peer 当前的实际截断位点；较旧的异步采样不再将其覆盖。
新增测试同时验证首次 flush 前的正常空间判定、未来位点样本拒绝、旧采样
与新截断并存，以及 parent 未释放时仍无法生成 GC batch。

## Ancestor 恢复与预算连续性

回归曾在 parent/child 场景失败：已完成第一轮物理清理的 child 又以稳定
candidate 状态取得下一份恢复 claim，但没有产生第一份 Ready，因此没有
持久化 owner marker；内存中仍有独占 claim。此时 parent W 已当选并修复 F
日志，后续 tick/transfer reply 却被挡住。单看 durable marker 为 None 不能
证明 Store 当前没有 owner，也不能据此绕过预算。

修复将原来单个 election 等待槽扩大为有身份约束的 recovery control 槽，
允许已验证的 temporary ancestor leader 保留一个 Tick，并优先请求依赖
owner 让渡。peer/term/epoch/incarnation 变化会使该请求失效。
未资助或发布任何 IO 的 claim 只通过既有 cancel_unpublished 证明归还
完整 idle bundle；预算继续保留，没有 refund / re-reserve 空档。已经
资助或持久化的 owner 继续执行原有物理 seal、完整 next-window 和 all-copy
clear，不走快速取消路径。

Campaign 或 temporary leader 会继续使用已持有的 idle recovery window，
即使新磁盘观测已经 Normal，也不会在等待 transfer reply 时让 dependent
抢回预算。正常跟随 Full 的健康 W 继续使用普通复制路径。

新增真实 IO selector 测试证明：Normal 空间下也必须先取得 held recovery
预算再 campaign；原有 worker 与 owner 用例覆盖 stale 身份、已发布 claim
不可取消、foreign/frozen 输入、物理 seal/clear 与重启。失败的 parent/child
端到端用例及完整 PD-down 组均在修复后通过，原失败与 trace 记录保留。

## 八 Region 故障用例

三个固定 capability Store 中，Full 为 1、3，LogOnly 为 2。一个批量 split
产生八个 Region，每个 Region 的 Full leader 位于 Store 1。先等待 W 的
split 依赖通过正常 initial flush / apply 清理，再阻断目标 F 的 Append
和 Snapshot，同时保留 heartbeat 与 election transport。

每个 Region 通过缓存的 Region / peer 写入 acknowledged 数据，读回原
leader，并用实际 data apply 位点绑定这次写入。持久化 RaftState 可能尚属
上一轮 Ready，不能拿它的旧 commit 位点代替已确认写入。测试逐个证明 F
日志落后，W 的独立控制游标已覆盖该位点。

关闭 PD 并停止原 Full leader 后，将 W 的测试磁盘观测设到压力水位。
W 必须自主选择本地 recovery owner，无 Full flush plan、PD operator 或
测试侧强制清空 owner。随后只释放原先保留的网络消息；测试不发起选主
或 leader transfer。每个 Region 都要观察到 W 发给目标 F 的真实 TimeoutNow，
F 当选且 data apply 追平，并核对 acknowledged 数据。

全部八个 Region 完成后才恢复健康磁盘观测。PD 和原 leader 仍不可用，
测试通过缓存的 Region / peer 再写入，并走普通 CSE snapshot-read 路径
验证新值、检查 W 没有用户 Shard。PD Region API 和 TSO 调用仍须失败。
这些测试使用的是正常读请求的内存 snapshot，不是绕过读安全检查直接取
本地引擎，也不是故障恢复使用的 DFS snapshot。

最终八 Region 用例通过，日志中记录了八次真实 typed transfer。
本机用例用时 29.69 秒，包含初始化与清理；这个时间不作为真实集群 RTO。
此用例验证共享 Store 的串行 recovery owner，不证明异构节点密度或成本。

## 失败记录与边界

之前的失败记录保留。短周期版本将采样周期设成 10ms，Normal 有效期仅
30ms，与多个 peer 的串行物理 seal 时长混淆，出现反复选择 owner；最终
多 Region 用例使用生产默认的 1 秒采样周期。当前版本尚未单独验收该短周期时序
压力，不能用生产默认周期的通过覆盖。

另一个失败来自 fixture 的 raw / encoded key 路由混用：按 encoded key
查 Region 的辅助接口收到 raw 长前缀 key，可能把写入发到另一个 Region。
原 leader 故障前的数据读回已复现这个问题。最终使用缓存 split 响应路由
所有后续写入，并用 CSE 正常 snapshot read 验证 raw storage key，保留
全部数据断言，没有将旧值当成可接受恢复结果。

## 验证结果

| 范围 | 独立用例数 | 结果 |
| --- | ---: | --- |
| Pressure/session 与压力统计 | 14 | 通过 |
| Checkpoint / parent / GC 边界 | 4 | 通过 |
| Worker、IO、身份 fence 与 held recovery | 54 | 通过 |
| Peer FSM 内部规则 | 12 | 通过 |
| Peer 事件及 witness consumer 矩阵 | 150 | 通过 |
| Store owner / 物理预算 | 22 | 通过 |
| 异步资源采样 | 3 | 通过 |
| 八 Region 共享 W、Full/PD 同时故障恢复 | 1 | 通过 |
| 既有 PD-down 日志、snapshot、配置与父子恢复 | 6 | 通过 |
| Full/PD 故障后的自主 owner 选择 | 1 | 通过 |
| Owner 回收后新 W 首次 bootstrap | 1 | 通过 |
| 完整 make clippy / make format | — | 通过，零 warning |

合计 **259 个独立单元测试、9 个独立本机 E2E**，其中 8 个覆盖 PD 不可用。
专门重跑的 held-recovery 和 parent-first 用例已包含在对应测试组，未重复
计数。完整验证于 2026-11-02 18:12:41 UTC 结束，全部代码/测试先推送 PR。


## 远端与剩余工作

8250669 初始化失败并于 2026-11-02 16:51:57 UTC 被系统释放，RMS 为 404。
申请过 Full 8C/32GiB、W 4C/16GiB、W data 5GiB；超时前发起的 Full
4C/16GiB 回退未形成可验收运行。截图中的 8250122、8214217 也已释放。
17:10 UTC 的 TCMS / RMS 审计确认零 owned testbed、零 owned pending。
18:17:59 UTC 再次核对资源池，仍为零 owned testbed、零 owned pending。
本轮验证期间没有创建新的 testbed。

精确源码的 [镜像构建 41498665159](https://github.com/tidbcloud/cloud-storage-engine/actions/runs/41498665159)
已认领并确认 head SHA 为本轮 runtime，仅提交一次，禁用共享 daily tag 更新。
双架构及合并 manifest 后续均成功，registry runtime leaf 也独立校验通过。
该版本已部署到唯一保留的 8215291；实际进程版本、digest、放置和基础
读写检查通过，但暂停落后 F 后的 SQL 准备超时，未进入原 leader/PD
同时故障阶段。后续修复与验证见
[Normal 选举报告](2026-11-03-normal-election.md)。

真实集群 PD-down 恢复、高密无故障写入、W 比 Full 更多 peer、更小计算
规格、5GiB data 的实际使用量和匹配 3F 的资源 / 成本比较仍待验证。
5GiB PVC 请求不代表底层文件系统有 5GiB 硬 quota，也不是账单节省证据。

物理压力下无 checkpoint 的新 peer / snapshot 准入、Full drain 的跨
Region topology 完整报价、历史 orphan roots 清理和外围组件 / mixed-version
验收仍是完整方案的后续工作，详见 consumer 矩阵和异构测试计划。
