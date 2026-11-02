# PD 不可用时的 Raft 地址解析与重连

本轮 runtime 源码为 `54892931c6323ce9791dcf88fd6da186c4a8fb1e`；
实现、测试和修正均先签名提交并推送 draft PR 6381，再执行验证。
PD companion 为 `9bea49fbb650d3f5722b34037b2b5e10baa12345`，本轮未修改。

## 真实故障与修复边界

唯一保留的 ksyun-benchbot 环境为
[8215291](https://tcms.pingcap.net/dashboard/executions/plan/8215291)，
shape `2:2:1`：四个 Full、一个 W，均为已授权的 4C/16GiB 回退规格；
W data 请求 5GiB，data/Raft 使用不同设备，无 TiFlash 或固定 hostname。

上一版 runtime `73a58bf33b` 已完成双架构构建、registry leaf 校验及原地升级，
实际 binary source 与 digest 均核对一致。测试已进入真实 Full/PD 故障窗口，
因此与更早停在 SQL fixture 准备阶段的失败不同。
目标 Region 8829 原 Full leader 为 Store1，W 为 Store116，落后 F 为 Store4088。
故障边界处 W 的 log/control index 为87，F 为76，term 均为15。
两者随后持续处于 PreCandidate，120秒内未完成自动恢复；截断日志后的
snapshot 用例未执行。这次结果保留为失败，没有计入恢复通过。

服务日志显示，暂停 F 导致 gRPC keepalive 超时；重连时地址缓存已超过60秒，
解析任务进入单个 worker，并同步等待不可用的 PD。即使其他 Store 的地址已
缓存，其解析回调也排在阻塞任务之后。投票回复直到 PD 恢复后才出现。
本轮修复针对这一传输依赖，不修改 Raft 投票、priority、SafeMax 或 recovery
transfer 的安全条件。

已确认地址由调用方与解析 worker 共享：命中即返回，过期只调度后台刷新，
同一 Store 同时最多一个刷新任务。成功刷新更新地址；临时 PD 错误保留地址并
限制重试频率。PD 返回 Tombstone 或空地址会清除缓存。回调在锁外执行，允许
重入。未知 Store 仍须从 PD 获取地址，缓存不授予成员身份或数据服务能力。

该实现保证已确认地址的重连不因 TTL 重新依赖 PD。尚未确认过的现有成员地址
仍需单独补齐发现/预热机制；不能由本轮测试推导出任意首次联系均可脱离 PD。

## 本机验证

| 范围 | 独立用例数 | 结果 |
| --- | ---: | --- |
| 地址解析、后台刷新、重入、失效和真实 gRPC 重连 | 11 | 通过 |
| Raft 发送队列 | 2 | 通过 |
| PD 不可用的日志、snapshot、父子和旧配置恢复 | 6 | 通过 |
| 多 Region 故障恢复 | 1 | 通过 |
| make clippy / make format | — | 通过，零 warning |

真实 gRPC 回归先建立 batch_raft stream，再令地址缓存过期，阻塞 PD 刷新，
主动断开第一条 stream，要求新 stream 上的 PreVoteResponse 在 PD 释放前到达。
另一个并发用例阻塞唯一 worker，验证两个已知 Store 的过期地址仍可用、刷新
不会按重复请求无限排队，而未知 Store 不会凭空得到地址。Tombstone/空地址
后的 PD 失败也不能复活已清除的地址。

合计13个独立单元测试、7个独立本机 E2E，全部门禁于2026-11-02 20:33:07 UTC结束。

上述本机 Raft 恢复 E2E 使用 MockTransport；新增 gRPC 测试独立覆盖真实传输，
二者均不能代替测试集群的整条恢复验收。

## 测试环境与后续验收

截图中的8250122、8214217经 TCMS/RMS 实时确认均已释放，RMS 返回404。
当前只有8215291且无额外待分配申请。上一轮故障及调度已恢复；本轮也已移除
进程测试包装并恢复 Operator 调谐。恢复前后5行数据的
`BIT_XOR(CRC32(v)) = 2140363820` 保持一致。

后续在同一环境原地升级，分别保留旧失败和新源码、digest、owner UID、
Store ID、capability 及数据校验的部署记录，再执行现有低密测试。
已为精确源码提交一次[构建41520352750](https://github.com/tidbcloud/cloud-storage-engine/actions/runs/41520352750)，禁用共享 daily tag 更新。真实 PD-down 日志和截断后 snapshot 恢复尚待本轮镜像验证。

完整方案仍需完成首次联系地址发现、压力下 fresh-peer/snapshot 准入、
Full-drain 跨 Region 清理报价、历史 orphan roots、外围组件/mixed-version 验收，
以及高密无故障写压、Full 极限校准、匹配3F的 CPU/RSS/磁盘与成本比较。
相同规格的 Full/W 及5GiB PVC请求不证明较小硬件 SKU 或底层硬 quota。
