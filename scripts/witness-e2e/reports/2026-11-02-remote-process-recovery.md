# Witness 真实进程故障与远端恢复记录

TiKV/worker runtime：`da3bb93bd0ad7570aa382fcb276a853ed78d653f`。
PD：`9bea49fbb650d3f5722b34037b2b5e10baa12345`，基于 master。
最新测试工具：`99c3747434d5e44246cc72254be8580d7c8317c5`。
所有实现和测试先推送至 draft PR 6381，再执行验证。

## 已验证与未通过的范围

8240920 的全部 TiKV 和 worker 已升级到同一 runtime。实际 digest、二进制
Git hash、Store ID、capability 和 data/Raft 不同设备均核验，126/126 Region
放置正确、无 pending W，升级前后基线数据一致，SQL smoke 通过。
这只证明健康集群的部署、首次 bootstrap 与读写。

真实 PD-down 日志恢复尚未通过。首次尝试发现容器中服务是 PID 1；Linux
没有按预期停止进程，PD 仍可访问，测试拒绝接受该故障。随后只对测试环境
安装保留原命令和资源的 shell init，使服务成为可独立停止的子进程。每次
SIGSTOP 都必须核验 Pod/container、进程身份和 `/proc` 的 T/t 状态。
这里只暂停 owned TiDBCluster 的 Operator reconcile，PD 调度和 DFS GC
继续运行；原命令、滚动策略和 paused 字段都保留恢复日志。

2026-11-02 07:49 UTC 使用工具 `04c4158ff1` 的尝试证明 Full leader 和 PD
子进程确实停止、PD API 不可用。Region 14183 的存活 F 为 store 1，W 为
store 4；故障前 F 日志末位 77，W/control/commit 88，W 截断位点 46。
但 W 和 F 在恢复观测中持续处于 PreCandidate；没有证明 W 当选、补日志或
typed transfer。随后一次空 HTTP exec 响应终止观测。故障于 07:51:44 UTC
恢复，之后才观测到 F 成为 leader；该选主不计入 PD-down 成功。

不能只将失败归因于空响应。选举停滞与此前 F 网络隔离/重连的关系尚无定论。
该环境于 09:33 UTC 释放，实时 TCMS 为 RELEASED，RMS 为 404。
进程和网络故障已在释放前恢复；测试 init 随 owned namespace 一并回收。

## 新工具与重测条件

`99c3747434` 的 197 项完整离线测试通过，`make format` 通过。该提交只改
测试工具，runtime 源码和镜像保持不变。新增行为包括：

- `--follower-process-pause` 用内核停止的 F 制造落后，保留 Raft transport；
  恢复时只先唤醒目标 F，原 leader 和 PD 仍保持停止。
- F 的日志上界包含暂停前 leader 已存在、可能在途的日志。snapshot 场景
  必须证明 W 实际截断位点超过该上界，不能只比 F 旧诊断位点大。
- 只对空的成功 JSON GET transport 响应做三次有界重试；不重放修改请求。
- 失败清理前尽力收集有界、脱敏的 W 文件日志，诊断失败不覆盖原始错误。

原有验收条件保持：W 的真实 election/repair/typed-transfer 日志、目标 F
恢复并 apply 到预期位置，以及 Full/PD 仍停止时 cached native client 的
Commit/Get。native 用例只验证故障前已 prewrite、预留真实 TSO 的普通事务，
不宣称 PD 不可用期间能取得新 SQL TSO。

后续仅申请的一套
[8250669](https://tcms.pingcap.net/dashboard/executions/plan/8250669) 初始化失败。
Full 8C/32GiB 的 Pod 未能完成调度，超时前发起的 4C/16GiB 回退也没有形成
可验收运行。该环境于 2026-11-02 16:51:57 UTC 被系统释放，RMS 返回 404。
18:17:59 UTC 再次核对：本任务零 owned testbed、零 owned pending execution。
这次申请不计入异构部署、故障恢复或成本验收，也没有重新标记旧窗口结果。

后续实现与本机验证见
[多 Region 与 ancestor 恢复报告](2026-11-03-multi-region-recovery.md)：
`4bcceb37d0` 通过 259 个独立单元测试、9 个本机 E2E（8 个 PD-down）、
零 warning 的完整 clippy 与格式检查。该结果尚未证明真实集群 PD-down
恢复通过；新镜像仍在构建，远端结果仍需独立验收。

高密写入压测、W/Full CPU 和 RSS、W 两倍或三倍 peer、匹配 3F 的资源与
成本比较仍未完成。5GiB 请求未证明硬 quota，也没有实际账单节省证据。
物理压力下首次 snapshot、Full 跨 Region topology 报价、历史 orphan roots
安全清理和外围/mixed-version rollout 仍是实现与验收缺口。
