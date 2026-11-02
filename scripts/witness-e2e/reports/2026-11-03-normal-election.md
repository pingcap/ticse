# Normal 空间下的选举与拓扑恢复预算

本轮已验证 runtime 为 `73a58bf33bae7d0aff973a8cc9d3a9610c7c35c7`，
PD companion 仍为 `9bea49fbb650d3f5722b34037b2b5e10baa12345`。
实现及测试均先签名提交、推送 draft PR 6381，再执行验证。

后续该 runtime 已完成原地升级，但真实 PD-down 回归暴露了地址解析依赖；
传输修复和验证见[后续报告](2026-11-03-transport-recovery.md)。

## 真实环境暴露的问题

[8215291](https://tcms.pingcap.net/dashboard/executions/plan/8215291) 是本轮唯一
保留的 testbed，位于 ksyun-benchbot。Full 8C/32GiB 的原生调度模拟因
单节点 CPU 余量不足而失败，未提交该规格的 execution。随后按已授权的
回退配置提交 `2:2:1`：四个 Full、一个 W，均为 4C/16GiB，W data 请求
5GiB，data/Raft 使用不同设备，无 TiFlash 或固定 hostname 约束。

该环境部署的是上一版 `4bcceb37d0`，其
[构建 41498665159](https://github.com/tidbcloud/cloud-storage-engine/actions/runs/41498665159)
的双架构及合并 manifest 均成功。独立 registry 校验和运行时发现核对了
实际 binary source、digest、固定 capability、组标签和五个不同物理节点。
AMD64 leaf 为
`sha256:705462d3c51ca0c4e5a53fcbcd3107388cdc85796f996400d169332473da4345`。
基础 SQL、放置和故障注入准备前后的数据校验通过。

暂停落后 F 后，native MVCC fixture 准备中的 SQL UPDATE 超过 60 秒。
当时原 Full leader 和 PD 尚未停止，因此这次失败不是 PD-down 恢复通过，
也没有进入后续 snapshot 故障阶段。TiDB 实际服务日志显示多个其他 Region
持续返回 no-data-leader / epoch backoff；同时 W 在不同 Region 间串行执行
owner seal/clear。候选在 Normal 空间下仍因 idle recovery bundle 被要求
取得 Store owner，会扩大这种串行化。新策略能否消除真实环境的超时，
仍须在修复版镜像上复验。

故障、调度参数及临时服务包装均已恢复。包装恢复前后表有 5 行，
`BIT_XOR(CRC32(v)) = 2140363820`，两次结果一致。旧失败和日志保留，
不被后续本机测试覆盖。

## 最终准入规则

| 本地条件 | 控制输入的路径 |
| --- | --- |
| 新鲜 Normal、无 parent/dependent 义务的候选或投票 | 普通预付 IO；idle bundle 保持保留，不新建 Store owner。 |
| 临时 W leader，且存在 held idle window | 先取得窗口，再继续修复/transfer；Normal 不代表可以回收仍有控制积压的窗口。 |
| 有拓扑依赖的选举输入 | 在进入 Raft 前取得窗口，包括收到 TimeoutNow 时仍为 follower 的情况。 |
| 资源 Unknown 或压力水位 | 继续使用原来的完整有限恢复报价与准入。 |
| 已有 active/frozen owner | 原有 foreign/frozen 输入 fence、物理 seal、完整 next-window funding 和 all-copy clear 保持生效。 |

只在角色变成 candidate/leader 后检查拓扑保护不够。TimeoutNow 可以先让
父 Region 发起选举；若 child 抢回 idle window，落后 Full 的投票回复可能
在父 Region 取得预算前到达。必须在这类输入改变角色之前预留窗口。
既有 parent-first E2E 对此提供了回归约束，没有放宽其时间或数据断言。

新用例通过真实 IO worker 验证 Normal 投票的 term/vote 持久化、普通
批次发布、idle bundle 保留、无 owner marker，以及拓扑 follower 接收
TimeoutNow 前的 owner 选择。临时 leader 的 canonical no-op 使用 held
窗口写入；控制 apply 尚未覆盖它时，测试明确要求 seal 被拒绝。

此改动没有放宽 SafeMax、snapshot roots、成员身份校验或物理预算，
没有新增 raft-rs / wire format / local format 变化。

## 验证结果

| 范围 | 独立用例数 | 结果 |
| --- | ---: | --- |
| Pressure/session | 14 | 通过 |
| Checkpoint / GC storage | 4 | 通过 |
| Worker / IO / selector | 57 | 通过 |
| Peer FSM 内部规则 | 12 | 通过 |
| Peer 事件及 consumer 矩阵 | 150 | 通过 |
| Owner / 物理预算 | 22 | 通过 |
| 异步资源采样 | 3 | 通过 |
| 本机 E2E：日志、snapshot、父子、多 Region、bootstrap | 9 | 通过，其中 8 个覆盖 PD 不可用 |
| make clippy / make format | — | 通过，零 warning，工作区干净 |

合计 **262 个独立单元测试、9 个独立本机 E2E**。先单独执行的 Normal、
temporary-leader、TimeoutNow 和 parent-first 用例已在对应组内，未重复
计数。完整门禁于 2026-11-02 19:28:14 UTC 结束。

仅为本轮精确 runtime 提交一次
[构建 41510598780](https://github.com/tidbcloud/cloud-storage-engine/actions/runs/41510598780)，
禁用共享 daily tag 更新。该镜像的双架构构建、registry 校验和8215291原地
升级已完成，SQL checksum保持一致；真实 PD-down 日志恢复失败，snapshot
阶段未执行。后续继续复用8215291，并保留不同源码的失败记录和部署证明。

## 尚未完成

真实进程故障下的 PD-down 日志/snapshot 恢复、所有受影响 Region 的恢复、
高密无故障写入、匹配 3F 的 CPU/RSS/磁盘与成本比较仍未完成。
当前 Full/W 相同 Pod 规格及同类 72 核宿主机不证明更小 W 计算 SKU；
5GiB 请求也不证明底层共享文件系统实施了硬 quota。

完整方案还需关闭压力下 fresh-peer/snapshot 准入、Full-drain 跨 Region
拓扑清理的完整报价、历史 orphan roots 回收及外围组件/mixed-version
验收。有限本机回归的通过不代替这些工作。
