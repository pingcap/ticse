# Witness data consumer 与 testbed 复用验证

已验证 runtime：`9c4144b511b0ee8982917b68c46e06973664f567`。
PD companion：`9bea49fbb650d3f5722b34037b2b5e10baa12345`，基于 master。
本轮所有实现和测试先推送到 draft PR 6381，再执行验证。

## 实现变化

- `ReadDelegate` 保存固定 peer capability。LocalReader 和 RaftContext 在打开用户
  snapshot 前必须找到当前 Full delegate；W、缺失 delegate，以及故意残留可读
  Shard 的情况均拒绝。Get、Snap、ReadIndex、replica/stale read 与 TxnExt 一并覆盖。
- data observer 的 role 和 leader ID 不再暴露 RecoveringLeader W。
  后续 Region metadata/bucket/Create/Destroy/UpdateLeader 通知也使用相同语义；
  实际 Raft role 保留，供 election、replication 和 recovery 使用。
- max-ts 的公共入口拒绝 W，Full follower 在 merge 后仍保留原有初始化 fence。
  CaptureChange 两阶段及直接 Apply 注册都拒绝 W；覆盖 CDC、resolved-ts 和 PiTR。
  lock reactivation tick 要求 data leadership。数据 API 的 NotLeader hint 只返回 Full。
- Log Store 的 RegionLeader/RegionDetail status 在 selector 等待、未确认 owner、
  frozen owner 三种状态下走独立只读分支。复用正常请求校验和响应，不执行 Raft
  step/Ready；测试核验 term、log tip、待 campaign 状态、write batch 和 owner IO
  用量保持原值。status 仍可显示真实 W Raft leader，供诊断使用。
- 新增 [applied-index 与 leadership consumer 矩阵](../../../doc/features/witness-consumers.md)，
  区分 Full KV apply、W control cursor、共享数据 checkpoint 与持续副作用。

## 本机验证

| 范围 | 唯一用例数 | 结果 |
| --- | ---: | --- |
| worker / selector / physical owner / status | 52 | 通过 |
| Peer FSM，包括 Full 正向对照与 W 负例 | 144 | 通过 |
| Applier 的 CDC/resolved-ts/PiTR capability | 1 | 通过 |
| LocalReader | 2 | 通过 |
| PD 不可用时的 log、snapshot、本地选举及 parent recovery | 6 | 通过 |
| 真实 PD + TiKV 的 Full/W 故障补副本 | 1 | 通过 |
| 固定 Store capability 与重启 | 1 | 通过 |
| 完整 `make clippy` / `make format` | — | 通过，零 warning |

合计 **199 项单元测试、8 项端到端测试**；单独先执行的 status 用例已包含在
52 项 worker 中，未重复计数。真实 PD 用例运行实际 companion binary，验证 Full
故障补 Full、W 故障补 W，并检查 Log Store 不产生用户 Shard。
这些是本机集群结果，不是资源池上的 RTO 或资源成本测量。

早期 `83bbd351d8` 的固定 Log Store 选举回归曾失败，RegionLeader 查询连续超时；
同版本单项 debug 复跑通过，未据此认定问题已解决。随后单独补齐只读 status
绕过等待队列的语义，并以三个阻塞状态的确定性用例验证；本表对应的最终整组
恢复回归通过。保留该失败记录，避免把复跑成功当作原始失败不存在。

## 单 testbed 的密度校准

测试工具版本 `101e315e09`，**174 项离线测试通过**；相对上述 runtime 只修改
Python 和文档。冻结的可执行工具 SHA-256 为
`a571048caf6625097bdbbda8e2938cf6b9227e470eb8ae814dff6d7c7515a5ac`。

`calibrate.py --stage RUN DENSITY_LABEL STEADY_LABEL` 支持同一 testbed 逐级冻结
密度、负载和结果。复用要求相同 namespace/owner UID、Pod/container 和进程身份，
测量窗口不重叠且按密度递增；数据、资源、image、policy 和 workload 仍必须匹配。
重复选择、重启、缺失 provenance、窗口重叠和数据变化会被拒绝。
报告明确标记相关样本，仍要求通过级与严格更高的失败级才能输出 K。
高密阶段继续禁止故障注入。

## 远端状态与剩余工作

镜像构建 [41371350764](https://github.com/tidbcloud/cloud-storage-engine/actions/runs/41371350764)
固定到已验证 runtime，关闭 daily-run tag 更新。构建期间不申请 testbed；
完成后还需验证 registry 的 runtime leaf digest 和实际部署 source。
截图中的 8250122、8214217 已 RELEASED，旧请求 8240909 已 CANCELLED。

仍需完成 owned Full-drain 的跨 Region topology cleanup 完整报价、fresh-peer/snapshot
压力准入、历史 orphan roots 清理及外围 rollout 验收。后续的
[counter 回收实现与验证](2026-11-02-retired-budget.md)已单独记录。
资源池上仍需验证当前镜像的低密故障恢复、高密写压、2:2:1/3:3:1 和匹配 3F
对照，并测量 CPU、RSS、peer density、data/Raft 使用量与成本差额。
5GiB PVC request 不代表已验证硬 quota；同宿主机上的较小 Pod request 也不能直接
换算为已实现的物理节点账单节省。整个目标保持未完成。
